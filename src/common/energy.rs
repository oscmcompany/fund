//! The joint objective: an energy over the book assembled at each decision from a closed set of term kinds, the
//! field each name's forecast sets, what moving from the book costs, and how holdings couple through their covariance.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::book::{Book, CASH_PER_DOLLAR, Cash, Position};
use crate::common::cost::PerShare;
use crate::common::cost::impact::Impact;
use crate::common::covariance::{Covariance, SQUARED_RETURN_SCALE, VarianceError};
use crate::common::decision::clears_reduction;
use crate::common::fold::timing::Horizon;
use crate::common::laboratory::sharpe::{
    DAILY_RETURN_TARGET_HUNDREDTHS, Passive, SESSIONS_PER_YEAR,
    SHARPE_MARGIN_OVER_INDEX_HUNDREDTHS, Sharpe, SharpeUnit,
};
use crate::common::market::{MAXIMUM_PRICE_TICKS, Symbol};
use crate::common::risk::{DollarLimit, DollarLimitRefusal};
use crate::common::strategy::{Decided, Holding, Target, Want};
use crate::common::time::{REGULAR_CLOSE, REGULAR_OPEN, SessionDate};

/// One name's field in an energy: a priced entry pulling up to `wanted`, a fixed holding at `wanted`, or a held name
/// scored live across flat to what the book holds; any other share is worth nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    /// A priced entry: each share toward `wanted` is worth `value` (its forecast along the entry's side), adding past
    /// the book pays the transition cost, and selling an already-held share below the book pays `reduction`.
    Priced {
        wanted: Holding,
        value: PerShare,
        reduction: PerShare,
    },
    /// Wanted at `wanted` with no price on it, as an unscored hold, a paper exercise or a nearest target's holding is,
    /// so a priced solve holds it as fixed exposure rather than read it as worth nothing.
    Held { wanted: Holding },
    /// A held name scored live: each share the book holds is worth `value`, negative when the forecast is against it,
    /// and each share sold costs `reduction`, the exit's priced cost and its error, so the name goes only once its
    /// field clears that, the mirror of an entry's admission.
    Kept {
        value: PerShare,
        reduction: PerShare,
    },
}

/// Where one name lands within its room on its own field alone, with no couplings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// At the room's end, because the field clears its transition, is held fixed, or keeps the book.
    RoomEnd,
    /// Where the book holds it within the room, because a priced entry's field does not clear its transition.
    Book,
    /// Flat, because a kept name's loss strictly clears its reduction cost.
    Flat,
}

/// The price of a book's variance in dollars per dollar squared, derived from the target Sharpe ratio, the daily
/// return target and the equity, so a book at the target's mean and variance is the one the energy prefers; held as
/// an exact ratio of `numerator` to `denominator` per millionth of a dollar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RiskPrice {
    numerator: u128,
    denominator: u128,
}

/// Why no risk price was derived, with the value that refused it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum RiskPriceRefusal {
    /// Journaled before the index's Sharpe was floored at cash's; a floored target is positive, so none refuses now.
    #[error("a target Sharpe of {hundredths} hundredths is not positive")]
    TargetNotPositive { hundredths: i64 },
    #[error("a target Sharpe of {hundredths} hundredths squares past the integer range")]
    TargetBeyondRange { hundredths: i64 },
    #[error("an equity of {} units is under a millionth of a dollar", .equity.units())]
    EquityNotPositive { equity: Cash },
    #[error("a risk price scaled to {seconds} seconds passes the integer range")]
    ScaledBeyondRange { seconds: u32 },
}

/// An annualized Sharpe in whole hundredths, as the index's is read and a risk price takes it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct SharpeHundredths(i64);

impl SharpeUnit for SharpeHundredths {
    const CASH: Self = Self(0);
}

impl SharpeHundredths {
    pub fn new(hundredths: i64) -> Self {
        Self(hundredths)
    }

    pub fn hundredths(self) -> i64 {
        self.0
    }
}

impl RiskPrice {
    /// The risk price at the target Sharpe, the margin over the better of `index_sharpe` and cash's, and `equity`: a
    /// mean `m` and variance `v` per dollar of equity at the target satisfy `m / v = S^2 / (252 m_daily)`, and a book
    /// `k` times the target's has energy `-k m + p k^2 v` at risk price `p`, least at `k = 1` when `p = m / (2 v)`, `m`
    /// and `v` read over one horizon.
    pub fn derived(index_sharpe: SharpeHundredths, equity: Cash) -> Result<Self, RiskPriceRefusal> {
        let SharpeHundredths(passive) = Passive::of(index_sharpe).sharpe(index_sharpe);
        let target = passive
            .checked_add(SHARPE_MARGIN_OVER_INDEX_HUNDREDTHS)
            .ok_or(RiskPriceRefusal::TargetBeyondRange {
                hundredths: passive,
            })?;
        let hundredths = u128::try_from(target)
            .expect("a Sharpe floored at cash's plus a positive margin is positive");
        let millionths = u128::try_from(equity.units() / 1_000_000)
            .ok()
            .filter(|millionths| *millionths > 0)
            .ok_or(RiskPriceRefusal::EquityNotPositive { equity })?;
        let sessions = SESSIONS_PER_YEAR as u128;
        let daily = u128::from(DAILY_RETURN_TARGET_HUNDREDTHS.unsigned_abs());
        // S^2 is hundredths^2 / 1e4 and m_daily is hundredths of a basis point, 1e-6; together a factor of 100.
        // Both terms fit `i128`, so a solve reads them without saturating.
        let numerator = hundredths
            .checked_mul(hundredths)
            .and_then(|squared| squared.checked_mul(100))
            .filter(|numerator| i128::try_from(*numerator).is_ok())
            .ok_or(RiskPriceRefusal::TargetBeyondRange { hundredths: target })?;
        Ok(Self::reduced(numerator, 2 * sessions * daily * millionths))
    }

    /// The ratio `numerator / denominator` in its lowest terms, so a scaled risk price carries no common factor into
    /// the solve's products.
    fn reduced(numerator: u128, denominator: u128) -> Self {
        let common = greatest_common_divisor(numerator, denominator).max(1);
        Self {
            numerator: numerator / common,
            denominator: denominator / common,
        }
    }

    /// This risk price over `horizon`'s share of the day in its lowest terms, which prices a one-day covariance's
    /// variance as the horizon's: at risk price `p`, `p x h x v` is `(p x h) x v`, so the covariance's integers are
    /// left as they are.
    pub fn over(self, horizon: HorizonScale) -> Result<Self, RiskPriceRefusal> {
        let (seconds, day) = (
            u128::from(horizon.seconds()),
            u128::from(HorizonScale::day().seconds()),
        );
        let (seconds, day) = {
            let common = greatest_common_divisor(seconds, day);
            (seconds / common, day / common)
        };
        // Cancelled across before multiplying, so a horizon coprime to the day grows the terms no more than it must.
        let (above, below) = (
            greatest_common_divisor(self.numerator, day).max(1),
            greatest_common_divisor(self.denominator, seconds).max(1),
        );
        let refused = RiskPriceRefusal::ScaledBeyondRange {
            seconds: horizon.seconds(),
        };
        let fits = |value: &u128| i128::try_from(*value).is_ok();
        let numerator = (self.numerator / above)
            .checked_mul(seconds / below)
            .filter(fits)
            .ok_or(refused)?;
        let denominator = (self.denominator / below)
            .checked_mul(day / above)
            .filter(fits)
            .ok_or(refused)?;
        Ok(Self::reduced(numerator, denominator))
    }

    pub fn numerator(self) -> u128 {
        self.numerator
    }

    pub fn denominator(self) -> u128 {
        self.denominator
    }
}

/// The index's annualized Sharpe in hundredths, read over the market's last sessions through the close of `through`,
/// which `RiskPrice::derived` floors at cash's before adding the margin.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IndexSharpe {
    hundredths: SharpeHundredths,
    /// Read as `bars` from a record journaled before the read named the close it was through.
    #[serde(alias = "bars")]
    through: DateTime<Utc>,
}

/// Why couplings were not priced at an index Sharpe, with both instants.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[error("the index read through {through} is older than the covariance known at {covariance}")]
pub struct StaleIndex {
    through: DateTime<Utc>,
    covariance: DateTime<Utc>,
}

impl IndexSharpe {
    /// `sharpe` rounded to the hundredth, read over the market's last sessions through `through`'s regular close.
    pub fn read(sharpe: Sharpe, through: SessionDate) -> Self {
        Self::of(
            SharpeHundredths((sharpe.annualized() * 100.0).round() as i64),
            through,
        )
    }

    /// The Sharpe `hundredths` read over the market's last sessions through `through`'s regular close.
    pub(crate) fn of(hundredths: SharpeHundredths, through: SessionDate) -> Self {
        Self {
            hundredths,
            through: through.regular_close(),
        }
    }

    pub fn hundredths(self) -> SharpeHundredths {
        self.hundredths
    }

    /// The hundredths to price couplings at beside a covariance known at `covariance`, refused when the read is through
    /// an earlier close than the covariance, so the risk price never reads an index older than the risk it prices.
    pub fn no_older_than(self, covariance: DateTime<Utc>) -> Result<SharpeHundredths, StaleIndex> {
        match self.through < covariance {
            true => Err(StaleIndex {
                through: self.through,
                covariance,
            }),
            false => Ok(self.hundredths),
        }
    }
}

/// The share of a regular session a decision forecasts over, in whole seconds of the session's, which scales a one-day
/// covariance's variance to the horizon its fields are forecast over.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "u32", into = "u32")]
pub struct HorizonScale(NonZeroU32);

/// A horizon scale of no seconds or longer than the regular session, with its seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{seconds} seconds is not a share of a {day}-second session")]
pub struct HorizonScaleRefusal {
    seconds: u32,
    day: u32,
}

impl TryFrom<u32> for HorizonScale {
    type Error = HorizonScaleRefusal;

    fn try_from(seconds: u32) -> Result<Self, Self::Error> {
        let day = Self::day().seconds();
        NonZeroU32::new(seconds)
            .filter(|seconds| seconds.get() <= day)
            .map(Self)
            .ok_or(HorizonScaleRefusal { seconds, day })
    }
}

impl From<HorizonScale> for u32 {
    fn from(scale: HorizonScale) -> Self {
        scale.0.get()
    }
}

impl HorizonScale {
    /// The whole regular session, 9:30 to 16:00.
    pub fn day() -> Self {
        let seconds = (REGULAR_CLOSE - REGULAR_OPEN).num_seconds();
        Self(
            u32::try_from(seconds)
                .ok()
                .and_then(NonZeroU32::new)
                .expect("the regular session lasts a positive number of seconds"),
        )
    }

    /// The scale of a decision forecasting over `horizon` with `until_close` left: a fixed horizon's seconds, the time
    /// to the close for one forecasting to it, and the whole day for one forecasting nothing; at least a second, at most
    /// a day.
    pub fn of(horizon: Option<Horizon>, until_close: TimeDelta) -> Self {
        let day = Self::day();
        let seconds = match horizon {
            Some(Horizon::After(seconds)) => i64::from(seconds.get()),
            Some(Horizon::Close) => until_close.num_seconds(),
            None => return day,
        };
        let bounded = seconds.clamp(1, i64::from(day.seconds()));
        Self(
            u32::try_from(bounded)
                .ok()
                .and_then(NonZeroU32::new)
                .expect("a clamped horizon lies within a day"),
        )
    }

    pub fn seconds(self) -> u32 {
        self.0.get()
    }
}

fn greatest_common_divisor(mut left: u128, mut right: u128) -> u128 {
    while right != 0 {
        (left, right) = (right, left % right);
    }
    left
}

/// The band on a priced book's net worth, derived from the daily loss limit and the covariance's error, never asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetBand(NetWidth);

/// How wide a derived net band is, read off it for matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NetWidth {
    /// The error is too small for the band to bind before the largest limit, so the couplings price the net and only
    /// the gross limit bounds it.
    Vanished,
    Bound(DollarLimit),
}

/// Why no net band was derived, with the values that refused it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[error("a daily loss of {} units under an error of {} leaves no whole dollar of net", .daily_loss.units(), .error.squared_millionths())]
pub struct NetBandRefusal {
    daily_loss: DollarLimit,
    error: VarianceError,
}

impl NetBand {
    /// The largest whole-dollar net worth `n` whose one-day variance under `error`, `n^2 x error / 10^12` with `10^12`
    /// the squared-millionths scale, is at most `daily_loss` squared, the loss floored to the dollar; it widens as the
    /// error shrinks and vanishes at zero.
    pub fn derived(daily_loss: DollarLimit, error: VarianceError) -> Result<Self, NetBandRefusal> {
        const DOLLAR: u128 = CASH_PER_DOLLAR.unsigned_abs();
        const SQUARED: u128 = SQUARED_RETURN_SCALE.unsigned_abs();
        let refused = NetBandRefusal { daily_loss, error };
        let Some(divisor) = std::num::NonZeroU128::new(u128::from(error.squared_millionths()))
        else {
            return Ok(Self(NetWidth::Vanished));
        };
        // A limit is at most `u128::MAX / 10^8` units, so its dollars square within `u128`, and `n^2 <= q` where
        // `q = floor(loss^2 x 10^12 / error)`; past `u128` the band is past the largest limit too.
        let loss = daily_loss.units() / DOLLAR;
        let squared = loss * loss;
        let whole = (squared / divisor).checked_mul(SQUARED);
        let part = squared % divisor * SQUARED / divisor;
        let Some(bound) = whole.and_then(|whole| whole.checked_add(part)) else {
            return Ok(Self(NetWidth::Vanished));
        };
        let net = i128::try_from(bound.isqrt() * DOLLAR).map(Cash::from_units);
        match net.map(DollarLimit::new) {
            Err(_) | Ok(Err(DollarLimitRefusal::BeyondRange { .. })) => {
                Ok(Self(NetWidth::Vanished))
            }
            Ok(Ok(limit)) => Ok(Self(NetWidth::Bound(limit))),
            Ok(Err(DollarLimitRefusal::NotPositive { .. })) => Err(refused),
        }
    }

    pub fn width(self) -> NetWidth {
        self.0
    }
}

/// How holdings couple: declared none by a strategy whose names it holds independent, or priced by a one-day covariance
/// at a risk price over the decision's horizon, with a band on the net worth as the backstop to the covariance's
/// error, which stays on the day since the daily loss limit derives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Couplings {
    /// A declaration that the strategy prices no risk between names, never a covariance left unmeasured.
    Declared,
    Priced {
        covariance: Covariance,
        risk_price: RiskPrice,
        horizon: HorizonScale,
        net: NetBand,
    },
}

/// One term of an energy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Term {
    Field {
        symbol: Symbol,
        field: Field,
    },
    /// What each share of exposure added beyond the book in `symbol` costs: the round-trip priced cost and the exit
    /// cost's error, so a leg whose field does not clear it is left where the book is.
    Transition {
        symbol: Symbol,
        cost: PerShare,
    },
    Couplings(Couplings),
}

/// Why terms did not assemble into an energy, with the name or value that refused them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AssemblyRefusal {
    #[error("{symbol} has two fields")]
    TwoFields { symbol: Symbol },
    #[error("{symbol} has two transition costs")]
    TwoTransitions { symbol: Symbol },
    #[error("the couplings were declared twice")]
    TwoCouplings,
    #[error("no couplings were declared, not even none")]
    NoCouplings,
    #[error("{symbol} has a negative {value}")]
    Negative { symbol: Symbol, value: PerShare },
    #[error("{symbol} has a transition cost and no field")]
    TransitionWithoutField { symbol: Symbol },
    #[error("{symbol} has a field the priced couplings do not cover")]
    Uncovered { symbol: Symbol },
}

/// An assembled energy: each name's field and transition cost, the impact a leg is charged at its size, and the
/// couplings declared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Energy {
    fields: BTreeMap<Symbol, Field>,
    transitions: BTreeMap<Symbol, PerShare>,
    impact: Impact,
    couplings: Couplings,
}

impl Energy {
    /// The energy `terms` assemble: one field and at most one transition per name, every transition on a field, an
    /// entry's value and every cost nonnegative, and couplings declared exactly once, covering every field when priced.
    /// It charges no impact, since no term carries one; outside tests a fitted impact reaches an energy only through
    /// `Energy::of`.
    pub fn assemble(terms: impl IntoIterator<Item = Term>) -> Result<Self, AssemblyRefusal> {
        let mut fields = BTreeMap::new();
        let mut transitions = BTreeMap::new();
        let mut couplings = None;
        for term in terms {
            match term {
                Term::Field { symbol, field } => {
                    match field {
                        Field::Priced { value, .. } if value < PerShare::ZERO => {
                            return Err(AssemblyRefusal::Negative { symbol, value });
                        }
                        Field::Priced { reduction, .. } | Field::Kept { reduction, .. }
                            if reduction < PerShare::ZERO =>
                        {
                            return Err(AssemblyRefusal::Negative {
                                symbol,
                                value: reduction,
                            });
                        }
                        Field::Priced { .. } | Field::Kept { .. } | Field::Held { .. } => {}
                    }
                    if fields.insert(symbol.clone(), field).is_some() {
                        return Err(AssemblyRefusal::TwoFields { symbol });
                    }
                }
                Term::Transition { symbol, cost } => {
                    if cost < PerShare::ZERO {
                        return Err(AssemblyRefusal::Negative {
                            symbol,
                            value: cost,
                        });
                    }
                    if transitions.insert(symbol.clone(), cost).is_some() {
                        return Err(AssemblyRefusal::TwoTransitions { symbol });
                    }
                }
                Term::Couplings(declared) => {
                    if couplings.replace(declared).is_some() {
                        return Err(AssemblyRefusal::TwoCouplings);
                    }
                }
            }
        }
        let couplings = couplings.ok_or(AssemblyRefusal::NoCouplings)?;
        if let Some(symbol) = transitions
            .keys()
            .find(|symbol| !fields.contains_key(*symbol))
        {
            return Err(AssemblyRefusal::TransitionWithoutField {
                symbol: symbol.clone(),
            });
        }
        match &couplings {
            Couplings::Declared => {}
            Couplings::Priced { covariance, .. } => {
                if let Some(symbol) = fields
                    .keys()
                    .find(|symbol| covariance.index(symbol).is_none())
                {
                    return Err(AssemblyRefusal::Uncovered {
                        symbol: symbol.clone(),
                    });
                }
            }
        }
        Ok(Self {
            fields,
            transitions,
            impact: Impact::default(),
            couplings,
        })
    }

    /// The energy a live decision's wants set under `couplings`: a priced entry's field is its forecast along its side
    /// with its exit cost and error as its reduction below the book and the round-trip cost plus error as its
    /// transition above the book, so the field clears the transition exactly when the net clears the floor; a held name
    /// scored live is kept at its forecast along its holding, selling only past its reduction cost; and an unscored
    /// hold or a paper exercise is held at its holding, with no transition. A net rebate floors a reduction or
    /// transition cost at zero, so selling a held share still requires a strictly negative forecast rather than selling
    /// for a rebate alone.
    pub fn of(decided: &Decided, couplings: Couplings, impact: Impact) -> Self {
        let mut fields = BTreeMap::new();
        let mut transitions = BTreeMap::new();
        for (symbol, want) in decided.wants() {
            let field = match want {
                Want::Keep(field) => Field::Kept {
                    value: field.forecast(),
                    reduction: field.non_negative_reduction(),
                },
                Want::Hold { holding, .. } | Want::Exercise { holding, .. } => {
                    Field::Held { wanted: *holding }
                }
                Want::Enter { holding, expected } => {
                    let entry = expected.entry();
                    let exit = expected.priced();
                    let value = expected
                        .edge()
                        .plus(entry)
                        .expect("an edge and its entry cost recover the forecast");
                    let reduction = non_negative_sum(&[exit.point(), exit.floor()]);
                    let cost = non_negative_sum(&[entry, exit.point(), exit.floor()]);
                    transitions.insert(symbol.clone(), cost);
                    Field::Priced {
                        wanted: *holding,
                        value,
                        reduction,
                    }
                }
            };
            fields.insert(symbol.clone(), field);
        }
        Self {
            fields,
            transitions,
            impact,
            couplings,
        }
    }

    /// The energy whose ground state, under no cut, is `target`: each holding held, no couplings.
    pub fn reaching(target: &Target) -> Self {
        Self {
            fields: target
                .holdings()
                .iter()
                .map(|(symbol, holding)| (symbol.clone(), Field::Held { wanted: *holding }))
                .collect(),
            transitions: BTreeMap::new(),
            impact: Impact::default(),
            couplings: Couplings::Declared,
        }
    }

    pub fn fields(&self) -> &BTreeMap<Symbol, Field> {
        &self.fields
    }

    /// The cost per share of exposure added in `symbol`, zero when it has no transition term.
    pub fn transition(&self, symbol: &Symbol) -> PerShare {
        self.transitions
            .get(symbol)
            .copied()
            .unwrap_or(PerShare::ZERO)
    }

    /// This energy charging `impact`, for a test of a fitted coefficient before any model fits one.
    #[cfg(test)]
    pub fn with_impact(self, impact: Impact) -> Self {
        Self { impact, ..self }
    }

    /// The impact a leg is charged at its size; the quadratic solver's step reads the transition alone, so a fitted
    /// impact is charged in admission and the book's net but only approximated in the solve.
    pub fn impact(&self) -> Impact {
        self.impact
    }

    /// Where `symbol` lands within its room on its own field alone: at its room's end when absent, held fixed, priced
    /// strictly above its transition (as `PricedCost::admit` admits a net strictly above its floor), or kept without
    /// clearing its reduction; at what the book holds when priced at or below its transition; and flat when a kept
    /// name's loss strictly clears its reduction.
    pub fn placement(&self, symbol: &Symbol) -> Placement {
        match self.fields.get(symbol) {
            None | Some(Field::Held { .. }) => Placement::RoomEnd,
            Some(Field::Kept { value, reduction }) => match clears_reduction(*value, *reduction) {
                true => Placement::Flat,
                false => Placement::RoomEnd,
            },
            Some(Field::Priced { value, .. }) => {
                match self.transitions.get(symbol).is_none_or(|cost| value > cost) {
                    true => Placement::RoomEnd,
                    false => Placement::Book,
                }
            }
        }
    }

    pub fn couplings(&self) -> &Couplings {
        &self.couplings
    }

    /// The holdings the fields want against `book`, each kept field resolved to what `book` holds on its side, which
    /// no solve exceeds.
    pub fn wanted(&self, book: &Book) -> Target {
        self.wanted_for(|symbol| book.position(symbol))
    }

    /// The holdings the fields want when each name is held at `held`, which no solve exceeds.
    pub(crate) fn wanted_for(&self, held: impl Fn(&Symbol) -> Position) -> Target {
        Target::new(
            self.fields
                .iter()
                .map(|(symbol, field)| {
                    let holding = match field {
                        Field::Priced { wanted, .. } | Field::Held { wanted } => *wanted,
                        Field::Kept { .. } => Holding::of_position(held(symbol)),
                    };
                    (symbol.clone(), holding)
                })
                .collect::<BTreeMap<_, _>>(),
        )
    }
}

/// The sum of `terms` clamped to `[0, MAXIMUM_PRICE_TICKS]`.
fn non_negative_sum(terms: &[PerShare]) -> PerShare {
    let sum: i128 = terms.iter().map(|term| i128::from(term.millionths())).sum();
    let clamped = sum.clamp(0, i128::from(MAXIMUM_PRICE_TICKS)) as i64;
    PerShare::from_millionths(clamped).expect("clamped within MAXIMUM_PRICE_TICKS")
}

#[cfg(test)]
pub(crate) mod fixtures {
    use super::{Cash, DollarLimit, Field, Holding, NetBand, PerShare, VarianceError};

    /// A band of exactly `dollars`, derived from a daily loss of `dollars` under an error of one squared return.
    pub fn band(dollars: i128) -> NetBand {
        let daily_loss = DollarLimit::new(Cash::from_units(dollars * 1_000_000_000_000)).unwrap();
        NetBand::derived(
            daily_loss,
            VarianceError::from_squared_millionths(1_000_000_000_000),
        )
        .unwrap()
    }

    pub fn field(wanted: Holding, value: i64) -> Field {
        Field::Priced {
            wanted,
            value: PerShare::from_millionths(value).unwrap(),
            reduction: PerShare::ZERO,
        }
    }

    pub fn held(wanted: Holding) -> Field {
        Field::Held { wanted }
    }

    pub fn kept(value: i64, reduction: i64) -> Field {
        Field::Kept {
            value: PerShare::from_millionths(value).unwrap(),
            reduction: PerShare::from_millionths(reduction).unwrap(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::field;
    use super::*;
    use crate::common::market::Shares;

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn long(count: u64) -> Holding {
        Holding::from(Shares::whole(count).unwrap())
    }

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    /// An S of 2.5 (an index at 0.5 plus the margin of 2), 8 basis points a day and $20,000: 6.25 / (2 x 252 x 0.0008
    /// x 20,000) is about 0.000775 per dollar, 7.75e-10 per millionth.
    #[test]
    fn test_the_risk_price_is_derived_from_the_targets_and_the_equity() {
        let equity = Cash::from_units(20_000 * 1_000_000_000_000);
        let risk_price = RiskPrice::derived(SharpeHundredths(50), equity).unwrap();
        assert_eq!(
            (risk_price.numerator(), risk_price.denominator()),
            (1, 1_290_240_000)
        );
        // An index below cash prices risk as cash's would, at 2.0, never sizing the book larger because the index fell.
        let cash = RiskPrice::derived(SharpeHundredths(0), equity).unwrap();
        assert_eq!((cash.numerator(), cash.denominator()), (1, 2_016_000_000));
        assert_eq!(SharpeHundredths::CASH, SharpeHundredths(0));
        for below in [-1, -200, -5_000] {
            assert_eq!(
                RiskPrice::derived(SharpeHundredths(below), equity),
                Ok(cash)
            );
        }
        assert_ne!(RiskPrice::derived(SharpeHundredths(1), equity), Ok(cash));
        assert_eq!(
            RiskPrice::derived(SharpeHundredths(i64::MAX - 200), equity),
            Err(RiskPriceRefusal::TargetBeyondRange {
                hundredths: i64::MAX
            })
        );
        assert_eq!(
            RiskPrice::derived(SharpeHundredths(50), Cash::from_units(999_999)),
            Err(RiskPriceRefusal::EquityNotPositive {
                equity: Cash::from_units(999_999)
            })
        );
    }

    #[test]
    fn test_terms_assemble_once_each_with_couplings_declared() {
        let terms = [
            Term::Field {
                symbol: symbol("AAA"),
                field: field(long(1), 10),
            },
            Term::Transition {
                symbol: symbol("AAA"),
                cost: per_share(4),
            },
            Term::Couplings(Couplings::Declared),
        ];
        let energy = Energy::assemble(terms.clone()).unwrap();
        assert_eq!(energy.transition(&symbol("AAA")), per_share(4));
        assert_eq!(energy.transition(&symbol("BBB")), PerShare::ZERO);
        let twice = terms.iter().cloned().chain([terms[0].clone()]);
        assert_eq!(
            Energy::assemble(twice),
            Err(AssemblyRefusal::TwoFields {
                symbol: symbol("AAA")
            })
        );
        assert_eq!(
            Energy::assemble(terms[..2].iter().cloned()),
            Err(AssemblyRefusal::NoCouplings)
        );
        assert_eq!(
            Energy::assemble([terms[1].clone(), terms[2].clone()]),
            Err(AssemblyRefusal::TransitionWithoutField {
                symbol: symbol("AAA")
            })
        );
        assert_eq!(
            Energy::assemble([
                Term::Transition {
                    symbol: symbol("AAA"),
                    cost: per_share(-1)
                },
                terms[2].clone()
            ]),
            Err(AssemblyRefusal::Negative {
                symbol: symbol("AAA"),
                value: per_share(-1)
            })
        );
        let negative = Field::Kept {
            value: per_share(-2),
            reduction: per_share(1),
        };
        let kept = Energy::assemble([
            Term::Field {
                symbol: symbol("AAA"),
                field: negative,
            },
            terms[2].clone(),
        ])
        .unwrap();
        assert_eq!(kept.fields()[&symbol("AAA")], negative);
        let negative_reduction = Field::Kept {
            value: per_share(1),
            reduction: per_share(-2),
        };
        let negative_priced_reduction = Field::Priced {
            wanted: long(1),
            value: per_share(1),
            reduction: per_share(-2),
        };
        for bad in [
            Field::Priced {
                wanted: long(1),
                value: per_share(-2),
                reduction: PerShare::ZERO,
            },
            negative_priced_reduction,
            negative_reduction,
        ] {
            assert_eq!(
                Energy::assemble([
                    Term::Field {
                        symbol: symbol("AAA"),
                        field: bad,
                    },
                    terms[2].clone()
                ]),
                Err(AssemblyRefusal::Negative {
                    symbol: symbol("AAA"),
                    value: per_share(-2)
                }),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn test_priced_couplings_must_cover_every_field() {
        let covariance = Covariance::new(vec![symbol("BBB")], vec![1]).unwrap();
        let risk_price =
            RiskPrice::derived(SharpeHundredths(50), Cash::from_units(1_000_000_000_000)).unwrap();
        let net = super::fixtures::band(1);
        assert_eq!(
            Energy::assemble([
                Term::Field {
                    symbol: symbol("AAA"),
                    field: field(long(1), 0)
                },
                Term::Couplings(Couplings::Priced {
                    covariance,
                    risk_price,
                    horizon: HorizonScale::day(),
                    net
                }),
            ]),
            Err(AssemblyRefusal::Uncovered {
                symbol: symbol("AAA")
            })
        );
    }

    fn dollars(count: u128) -> DollarLimit {
        DollarLimit::new(Cash::from_units(
            i128::try_from(count).unwrap() * 1_000_000_000_000,
        ))
        .unwrap()
    }

    /// A $1,000 daily loss under an error of 10^8 squared millionths, a deviation of 1%, bands $100,000 of net; under
    /// 3 it bands the floor of 10^9 / sqrt(3) dollars; a loss under a dollar leaves none.
    #[test]
    fn test_the_net_band_is_the_net_whose_error_variance_is_the_daily_loss_squared() {
        let band = |loss: u128, error: u64| {
            NetBand::derived(dollars(loss), VarianceError::from_squared_millionths(error))
                .map(NetBand::width)
        };
        assert_eq!(
            band(1_000, 100_000_000),
            Ok(NetWidth::Bound(dollars(100_000)))
        );
        assert_eq!(band(1_000, 3), Ok(NetWidth::Bound(dollars(577_350_269))));
        assert_eq!(band(1_000, 0), Ok(NetWidth::Vanished));
        let cents = DollarLimit::new(Cash::from_units(10_000_000_000)).unwrap();
        let error = VarianceError::from_squared_millionths(1);
        assert_eq!(
            NetBand::derived(cents, error),
            Err(NetBandRefusal {
                daily_loss: cents,
                error
            })
        );
        let largest = DollarLimit::new(Cash::from_units(i128::MAX / 100_000_000)).unwrap();
        assert_eq!(
            NetBand::derived(largest, VarianceError::from_squared_millionths(1))
                .map(NetBand::width),
            Ok(NetWidth::Vanished)
        );
        assert_eq!(
            NetBand::derived(
                largest,
                VarianceError::from_squared_millionths(100_000_000_000)
            )
            .map(NetBand::width),
            Ok(NetWidth::Vanished)
        );
    }

    /// A band's width in dollars, the vanished one widest and a refused one none.
    fn width(band: Result<NetWidth, NetBandRefusal>) -> u128 {
        match band {
            Ok(NetWidth::Vanished) => u128::MAX,
            Ok(NetWidth::Bound(limit)) => limit.units() / 1_000_000_000_000,
            Err(_) => 0,
        }
    }

    proptest::proptest! {
        /// The band never narrows as the error shrinks and vanishes at none, and a bound band is the widest whole-dollar
        /// net whose variance under the error stays within the loss squared.
        #[test]
        fn property_the_net_band_widens_as_the_error_shrinks(
            loss in 1_u128..=1_000_000,
            smaller in 0_u64..=u64::MAX,
            larger in 0_u64..=u64::MAX,
        ) {
            let (smaller, larger) = (smaller.min(larger), smaller.max(larger));
            let band = |error| {
                NetBand::derived(dollars(loss), VarianceError::from_squared_millionths(error)).map(NetBand::width)
            };
            proptest::prop_assert!(width(band(smaller)) >= width(band(larger)));
            proptest::prop_assert_eq!(band(0), Ok(NetWidth::Vanished));
            let within = |net: u128| {
                net.checked_mul(net)
                    .and_then(|squared| squared.checked_mul(u128::from(larger)))
                    .is_some_and(|variance| variance <= loss * loss * 1_000_000_000_000)
            };
            match band(larger) {
                Ok(NetWidth::Bound(limit)) => {
                    let net = limit.units() / 1_000_000_000_000;
                    proptest::prop_assert!(within(net));
                    proptest::prop_assert!(!within(net + 1));
                }
                // Within these losses only no error at all leaves the band past the largest limit.
                Ok(NetWidth::Vanished) => proptest::prop_assert_eq!(larger, 0),
                Err(_) => proptest::prop_assert!(!within(1)),
            }
        }
    }

    /// Couplings are priced at bars read through the covariance's own close or later, and refused at bars older than
    /// it, the refusal naming both instants.
    #[test]
    fn test_an_index_sharpe_older_than_the_covariance_is_refused() {
        let close: DateTime<Utc> = "2027-07-01T20:00:00Z".parse().unwrap();
        let read = IndexSharpe {
            hundredths: SharpeHundredths(123),
            through: close,
        };
        assert_eq!(read.hundredths(), SharpeHundredths(123));
        assert_eq!(read.no_older_than(close), Ok(SharpeHundredths(123)));
        assert_eq!(
            read.no_older_than(close - chrono::TimeDelta::seconds(1)),
            Ok(SharpeHundredths(123))
        );
        let newer = close + chrono::TimeDelta::seconds(1);
        assert_eq!(
            read.no_older_than(newer),
            Err(StaleIndex {
                through: close,
                covariance: newer
            })
        );
        let journaled: IndexSharpe =
            serde_json::from_str(r#"{"hundredths":123,"bars":"2027-07-01T20:00:00Z"}"#).unwrap();
        assert_eq!(journaled, read);
    }

    /// A two-minute forecast is 120 of the session's 23,400 seconds, one held to the close the time left, one
    /// forecasting nothing the whole day, and every scale lies within a second and a day.
    #[test]
    fn test_a_horizon_is_scaled_as_its_share_of_the_session() {
        let after = |seconds: u32| Some(Horizon::After(NonZeroU32::new(seconds).unwrap()));
        let left = TimeDelta::minutes(90);
        assert_eq!(HorizonScale::day().seconds(), 23_400);
        assert_eq!(
            [
                HorizonScale::of(after(120), left),
                HorizonScale::of(after(30_000), left),
                HorizonScale::of(Some(Horizon::Close), left),
                HorizonScale::of(Some(Horizon::Close), TimeDelta::seconds(-5)),
                HorizonScale::of(None, left),
            ]
            .map(HorizonScale::seconds),
            [120, 23_400, 5_400, 1, 23_400]
        );
        assert_eq!(
            HorizonScale::try_from(0),
            Err(HorizonScaleRefusal {
                seconds: 0,
                day: 23_400
            })
        );
        assert_eq!(
            HorizonScale::try_from(23_401),
            Err(HorizonScaleRefusal {
                seconds: 23_401,
                day: 23_400
            })
        );
        let scale = HorizonScale::try_from(120).unwrap();
        assert_eq!(serde_json::to_string(&scale).unwrap(), "120");
        assert_eq!(serde_json::from_str::<HorizonScale>("120").unwrap(), scale);
    }

    /// A risk price over 120 of 23,400 seconds is one 195th of the day's, in lowest terms, over the whole day it is
    /// itself, over seven seconds the seven cancels its own, over 1,367 seconds, coprime to the day, it grows only by
    /// the day's 23,400, and one scaled past the integer range is refused with its seconds.
    #[test]
    fn test_a_risk_price_over_a_horizon_is_its_share_of_the_day_s() {
        let equity = Cash::from_units(20_000 * 1_000_000_000_000);
        let risk_price = RiskPrice::derived(SharpeHundredths(50), equity).unwrap();
        let scaled = risk_price
            .over(HorizonScale::try_from(120).unwrap())
            .unwrap();
        assert_eq!(
            (scaled.numerator(), scaled.denominator()),
            (1, 251_596_800_000)
        );
        assert_eq!(risk_price.over(HorizonScale::day()), Ok(risk_price));
        let terms = |seconds: u32| {
            let scaled = risk_price
                .over(HorizonScale::try_from(seconds).unwrap())
                .unwrap();
            (scaled.numerator(), scaled.denominator())
        };
        assert_eq!(
            [terms(7), terms(1_367)],
            [(1, 4_313_088_000_000), (1_367, 30_191_616_000_000)]
        );
        let steepest = RiskPrice {
            numerator: i128::MAX as u128,
            denominator: 1,
        };
        assert_eq!(
            steepest.over(HorizonScale::try_from(7).unwrap()),
            Err(RiskPriceRefusal::ScaledBeyondRange { seconds: 7 })
        );
    }

    /// A net rebate that makes `exit.point + exit.floor` negative clamps `reduction` to zero on both kept and entered
    /// fields so selling still requires a strictly negative forecast rather than selling for a rebate alone.
    #[test]
    fn test_energy_of_clamps_negative_reduction_to_zero() {
        use crate::common::book::{Book, Position};
        use crate::common::cost::admission::expect;
        use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
        use crate::common::cost::model::{CostBasis, CostEstimate, CostModel, PricedCost};
        use crate::common::decision::HeldField;
        use crate::common::decision::fixtures::touch;
        use crate::common::market::quote_bars::Spread;
        use crate::common::market::{Dollars, Shares};
        use crate::common::monoid::Monoid;

        let book = Book::reported(
            Cash::default(),
            [(symbol("AAA"), Position::from_units(10_000_000))],
        );
        let rebated_field = |forecast: i64| {
            HeldField::new(
                per_share(forecast),
                PricedCost::of(per_share(-5_000), per_share(1_000)),
            )
            .unwrap()
        };
        let keep_at = |forecast: i64| {
            let decided = Decided::flat()
                .keep(&book, symbol("AAA"), long(10))
                .rescored(&book, &symbol("AAA"), |_| Ok(rebated_field(forecast)));
            Energy::of(&decided, Couplings::Declared, Impact::default())
        };
        let zero_energy = keep_at(0);
        assert_eq!(
            zero_energy.fields()[&symbol("AAA")],
            Field::Kept {
                value: PerShare::ZERO,
                reduction: PerShare::ZERO,
            }
        );
        assert_eq!(zero_energy.placement(&symbol("AAA")), Placement::RoomEnd);
        assert_eq!(keep_at(-1).placement(&symbol("AAA")), Placement::Flat);
        assert_eq!(
            zero_energy.wanted(&book),
            Target::new(BTreeMap::from([(symbol("AAA"), long(10))]))
        );
        assert_eq!(zero_energy.wanted(&Book::default()), Target::default());

        let rebate_estimate = (0..24)
            .map(|index| match index % 2 == 0 {
                true => CostEstimate::of(per_share(-6_000)),
                false => CostEstimate::of(per_share(-4_000)),
            })
            .fold(CostEstimate::empty(), CostEstimate::combine);
        let rebate_cost = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAA"), rebate_estimate)])),
            FeeRegime::CommissionFree {
                regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO)
                    .unwrap(),
            },
        );
        let expected = expect(
            &rebate_cost,
            &symbol("AAA"),
            &touch(),
            Spread::from_ticks(20_000),
            per_share(15_000),
        )
        .unwrap();
        let entered = Decided::flat()
            .enter(
                &Book::default(),
                symbol("AAA"),
                Shares::whole(10).unwrap(),
                expected,
            )
            .unwrap();
        let enter_energy = Energy::of(&entered, Couplings::Declared, Impact::default());
        assert_eq!(
            enter_energy.fields()[&symbol("AAA")],
            Field::Priced {
                wanted: long(10),
                value: per_share(15_000),
                reduction: PerShare::ZERO,
            }
        );
        // entry = 10_000, exit.point = -5_000, exit.floor = 214 => transition = 5_214.
        assert_eq!(enter_energy.transition(&symbol("AAA")), per_share(5_214));
        assert_eq!(enter_energy.placement(&symbol("AAA")), Placement::RoomEnd);
        assert_eq!(enter_energy.placement(&symbol("ZZZ")), Placement::RoomEnd);
        let blocked = Energy::assemble([
            Term::Field {
                symbol: symbol("AAA"),
                field: Field::Priced {
                    wanted: long(10),
                    value: per_share(5_214),
                    reduction: PerShare::ZERO,
                },
            },
            Term::Transition {
                symbol: symbol("AAA"),
                cost: per_share(5_214),
            },
            Term::Couplings(Couplings::Declared),
        ])
        .unwrap();
        assert_eq!(blocked.placement(&symbol("AAA")), Placement::Book);
    }
}
