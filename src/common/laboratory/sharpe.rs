//! A result's Sharpe on excess returns, the index's over exactly the same sessions beside it, and the targets a result
//! is gated on, so no Sharpe is read without the market's over the same days.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::common::journal::SinceSchema;
use crate::common::laboratory::READING_BOUND;
use crate::common::laboratory::score::{equal_up_to_rounding, within_rounding_of};
use crate::common::laboratory::series::{Series, SeriesRefusal};
use crate::common::market::record::{Partition, PartitionRefusal};
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{IndexName, Price, Symbol};
use crate::common::storage::Provider;
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

/// Sessions in a trading year, the scale an annualized Sharpe takes.
pub const SESSIONS_PER_YEAR: f64 = 252.0;

/// The fewest sessions a Sharpe is read over.
pub const MINIMUM_SESSIONS: usize = 60;

/// How far the Sharpe of a result's residual on the index must clear the better of the index's and cash's over the same
/// sessions, in hundredths.
pub const SHARPE_MARGIN_OVER_INDEX_HUNDREDTHS: i64 = 200;
const _: () = assert!(SHARPE_MARGIN_OVER_INDEX_HUNDREDTHS > 0);

/// `SHARPE_MARGIN_OVER_INDEX_HUNDREDTHS` as a Sharpe.
pub const SHARPE_MARGIN_OVER_INDEX: f64 = SHARPE_MARGIN_OVER_INDEX_HUNDREDTHS as f64 / 100.0;

/// The index the live record and the market fold set a result beside.
pub const INDEX: IndexName = IndexName::Spy;

/// The providers whose daily bars the index is read from, in the laboratory's order: Massive where it holds a session,
/// which it stopped writing on 2026-10-26.
pub const INDEX_PROVIDERS: [Provider; 2] = [Provider::Massive, Provider::Alpaca];

/// The mean daily net return on capital a result must reach, in hundredths of a basis point.
pub const DAILY_RETURN_TARGET_HUNDREDTHS: i64 = 800;
const _: () = assert!(DAILY_RETURN_TARGET_HUNDREDTHS > 0);

/// The mean daily net return on capital a result must reach, in basis points.
pub const DAILY_RETURN_TARGET_BASIS_POINTS: f64 = DAILY_RETURN_TARGET_HUNDREDTHS as f64 / 100.0;

/// An annualized Sharpe ratio with the sessions it was read over and how many of the result's sessions had no reading.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "SharpeFields")]
pub struct Sharpe {
    annualized: f64,
    mean_return: f64,
    sessions: usize,
    undefined: usize,
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    moments: SinceSchema<Moments>,
}

#[derive(Deserialize)]
struct SharpeFields {
    annualized: f64,
    mean_return: f64,
    sessions: usize,
    undefined: usize,
    #[serde(default)]
    moments: SinceSchema<Moments>,
}

/// The skewness and kurtosis of the excess returns a Sharpe was read from, each about the mean over the sample deviation
/// the Sharpe divides by; the kurtosis is the raw fourth standardized moment, near 3 for a normal.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "MomentsFields")]
pub struct Moments {
    skewness: f64,
    kurtosis: f64,
}

#[derive(Deserialize)]
struct MomentsFields {
    skewness: f64,
    kurtosis: f64,
}

impl TryFrom<MomentsFields> for Moments {
    type Error = Inadmissible;

    fn try_from(fields: MomentsFields) -> Result<Self, Self::Error> {
        match fields.skewness.is_finite() && fields.kurtosis.is_finite() {
            true => Ok(Self {
                skewness: fields.skewness,
                kurtosis: fields.kurtosis,
            }),
            false => Err(Inadmissible),
        }
    }
}

impl Moments {
    /// The moments of `excess` about its `mean` over its `deviation`, standardized before they are raised so no power
    /// underflows, and refused when one is not finite.
    fn of(excess: &[f64], mean: f64, deviation: f64) -> Result<Self, Inadmissible> {
        let count = excess.len() as f64;
        let standardized = || excess.iter().map(move |value| (value - mean) / deviation);
        Self::try_from(MomentsFields {
            skewness: standardized().map(|value| value.powi(3)).sum::<f64>() / count,
            kurtosis: standardized().map(|value| value.powi(4)).sum::<f64>() / count,
        })
    }

    pub fn skewness(self) -> f64 {
        self.skewness
    }

    pub fn kurtosis(self) -> f64 {
        self.kurtosis
    }
}

/// Why a stored Sharpe or reading beside the index was refused: it is not one `beside_index` could have produced.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("a stored Sharpe is not one beside_index could produce")]
pub struct Inadmissible;

impl TryFrom<SharpeFields> for Sharpe {
    type Error = Inadmissible;

    fn try_from(fields: SharpeFields) -> Result<Self, Self::Error> {
        match fields.annualized.is_finite()
            && within_reading_bound(fields.mean_return)
            && fields.sessions >= MINIMUM_SESSIONS
        {
            true => Ok(Self {
                annualized: fields.annualized,
                mean_return: fields.mean_return,
                sessions: fields.sessions,
                undefined: fields.undefined,
                moments: fields.moments,
            }),
            false => Err(Inadmissible),
        }
    }
}

/// Whether `mean` could average readings no larger than `READING_BOUND`, up to the rounding the averaging adds.
fn within_reading_bound(mean: f64) -> bool {
    mean.is_finite()
        && (mean.abs() <= READING_BOUND || equal_up_to_rounding(mean.abs(), READING_BOUND))
}

impl Sharpe {
    pub fn annualized(self) -> f64 {
        self.annualized
    }

    /// The mean daily return over the sessions read: the raw mean for a result or the index, before the risk-free rate
    /// is taken off; the alpha, already excess, for a residual.
    pub fn mean_return(self) -> f64 {
        self.mean_return
    }

    pub fn sessions(self) -> usize {
        self.sessions
    }

    pub fn undefined(self) -> usize {
        self.undefined
    }

    pub fn moments(self) -> SinceSchema<Moments> {
        self.moments
    }
}

/// Why a Sharpe could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum SharpeRefusal {
    #[error("{count} sessions is fewer than the {minimum} a Sharpe is read over")]
    TooFewSessions { count: usize, minimum: usize },
    /// No risk-free reading for a session with a return, so its excess cannot be taken.
    #[error("no risk-free rate for {session}")]
    RiskFreeMissing { session: SessionDate },
    #[error("the excess returns over {sessions} sessions do not vary")]
    NoDispersion { sessions: usize },
}

/// The Sharpe of `returns` over `risk_free`, both daily: the mean excess over its sample deviation, annualized; a
/// session whose return is unmeasured counts as undefined and is left out.
pub fn sharpe(returns: &Series, risk_free: &Series) -> Result<Sharpe, SharpeRefusal> {
    let mut excess = Vec::new();
    let mut total = 0.0;
    let mut undefined = 0;
    for (session, reading) in returns.readings() {
        let Some(value) = reading else {
            undefined += 1;
            continue;
        };
        match risk_free.readings().get(session).copied().flatten() {
            Some(rate) => {
                excess.push(value - rate);
                total += value;
            }
            None => return Err(SharpeRefusal::RiskFreeMissing { session: *session }),
        }
    }
    let mean_return = total / excess.len() as f64;
    sharpe_of_excess(&excess, mean_return, undefined)
}

/// The annualized Sharpe of daily `excess` returns, journaled with `mean_return` and the `undefined` sessions left out.
fn sharpe_of_excess(
    excess: &[f64],
    mean_return: f64,
    undefined: usize,
) -> Result<Sharpe, SharpeRefusal> {
    let sessions = excess.len();
    if sessions < MINIMUM_SESSIONS {
        return Err(SharpeRefusal::TooFewSessions {
            count: sessions,
            minimum: MINIMUM_SESSIONS,
        });
    }
    let count = sessions as f64;
    let mean = excess.iter().sum::<f64>() / count;
    let variance = excess
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (count - 1.0);
    // Returns that differ only by rounding have a deviation of noise, which would read as an enormous Sharpe.
    if excess
        .iter()
        .all(|value| equal_up_to_rounding(*value, excess[0]))
    {
        return Err(SharpeRefusal::NoDispersion { sessions });
    }
    let deviation = variance.sqrt();
    let annualized = mean / deviation * SESSIONS_PER_YEAR.sqrt();
    // A deviation that underflows to zero leaves no ratio, as a journaled Sharpe must be finite.
    if !annualized.is_finite() {
        return Err(SharpeRefusal::NoDispersion { sessions });
    }
    let moments = Moments::of(excess, mean, deviation)
        .map_err(|Inadmissible| SharpeRefusal::NoDispersion { sessions })?;
    Ok(Sharpe {
        annualized,
        mean_return,
        sessions,
        undefined,
        moments: SinceSchema::Recorded(moments),
    })
}

/// Each session's close-to-close return of `symbol` from daily trade bars; a price return, since dividends are not in
/// the bars, and a session has none unless `calendar` puts the previous entry of `bars` on the trading day before it
/// and both carry a close.
pub fn index_returns(
    bars: &BTreeMap<SessionDate, Partition<TradeBar>>,
    symbol: &Symbol,
    calendar: &TradingCalendar,
) -> Result<Series, SeriesRefusal> {
    let closes: Vec<(SessionDate, Option<Price>)> = bars
        .iter()
        .map(|(session, partition)| {
            let close = partition
                .rows()
                .iter()
                .find(|bar| bar.symbol() == symbol)
                .and_then(|bar| bar.sums().open_close())
                .map(|open_close| open_close.close().price());
            (*session, close)
        })
        .collect();
    Series::new(closes.windows(2).map(|pair| {
        let ((previous_session, previous), (session, close)) = (pair[0], pair[1]);
        let reading = previous
            .zip(close)
            .filter(|_| adjacent(calendar, previous_session, session))
            .map(|(previous, close)| close_to_close(previous, close));
        (session, reading)
    }))
}

/// Whether `calendar` puts `previous` on the trading day before `session`, so a return read across a missing
/// partition is never stretched over two sessions.
pub fn adjacent(calendar: &TradingCalendar, previous: SessionDate, session: SessionDate) -> bool {
    calendar.previous_trading_day(session) == Some(previous)
}

/// The simple return from the close `before` to the close `after`.
pub fn close_to_close(before: Price, after: Price) -> f64 {
    after.ticks() as f64 / before.ticks() as f64 - 1.0
}

/// Why the index's daily bars were not read from the archive, with the provider and session that refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum IndexReadRefusal {
    #[error("{provider}'s daily bars could not be listed")]
    Unlisted { provider: Provider },
    #[error("{provider}'s daily bars of {session} were listed but could not be read")]
    Unfetched {
        session: SessionDate,
        provider: Provider,
    },
    #[error("{provider}'s daily bars of {session} were listed but are gone")]
    Vanished {
        session: SessionDate,
        provider: Provider,
    },
    #[error("{provider}'s daily bars of {session} did not decode")]
    Undecoded {
        session: SessionDate,
        provider: Provider,
    },
}

/// Each of `sessions` with the trading day before it, since a session's return is read from the previous close.
pub fn index_sessions(sessions: &[SessionDate], calendar: &TradingCalendar) -> Vec<SessionDate> {
    let previous = sessions
        .iter()
        .filter_map(|session| calendar.previous_trading_day(*session));
    let wanted: BTreeSet<SessionDate> = sessions.iter().copied().chain(previous).collect();
    wanted.into_iter().collect()
}

/// Each of `sessions`' providers to fetch the daily bars of, in `listed`'s order, among those whose listing holds it;
/// a session no listing holds is left out, so no file the archive lacks is ever read.
pub fn index_files(
    sessions: &[SessionDate],
    listed: &[(Provider, BTreeSet<SessionDate>)],
) -> BTreeMap<SessionDate, Vec<Provider>> {
    sessions
        .iter()
        .filter_map(|session| {
            let providers: Vec<Provider> = listed
                .iter()
                .filter(|(_, held)| held.contains(session))
                .map(|(provider, _)| *provider)
                .collect();
            (!providers.is_empty()).then_some((*session, providers))
        })
        .collect()
}

/// Each session's bar of `symbol` from the first of its `fetched` files that holds one, in order; a file without the
/// bar leaves the session to the next, and a session none holds is left out. A refused file reached before the bar is
/// found refuses the whole, so a later provider's bar never stands in for a file that was not read.
pub fn index_bars(
    symbol: &Symbol,
    fetched: BTreeMap<SessionDate, Vec<Result<Partition<TradeBar>, IndexReadRefusal>>>,
) -> Result<BTreeMap<SessionDate, Partition<TradeBar>>, IndexReadRefusal> {
    let mut bars = BTreeMap::new();
    for (session, files) in fetched {
        for file in files {
            let held: Vec<TradeBar> = file?
                .into_rows()
                .into_iter()
                .filter(|bar| bar.symbol() == symbol)
                .collect();
            match Partition::try_from(held) {
                Ok(held) => {
                    bars.insert(session, held);
                    break;
                }
                Err(PartitionRefusal::Empty) => {}
            }
        }
    }
    Ok(bars)
}

/// A result's Sharpe and the index's over exactly the sessions the result was measured on, and the part of the
/// result's excess return the index's does not explain or why its Sharpe was not read, `Predated` on a reading
/// journaled before the residual was.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BesideIndexFields")]
pub struct BesideIndex {
    result: Sharpe,
    index: Sharpe,
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    residual: SinceSchema<ResidualReading>,
}

#[derive(Deserialize)]
struct BesideIndexFields {
    result: Sharpe,
    index: Sharpe,
    #[serde(default)]
    residual: SinceSchema<ResidualReading>,
}

impl TryFrom<BesideIndexFields> for BesideIndex {
    type Error = Inadmissible;

    /// The index and the residual are read over the result's measured sessions, so each has as many and none undefined.
    fn try_from(fields: BesideIndexFields) -> Result<Self, Self::Error> {
        let over_the_result =
            |sharpe: Sharpe| (sharpe.sessions, sharpe.undefined) == (fields.result.sessions, 0);
        let residual = match fields.residual {
            SinceSchema::Recorded(ResidualReading::Read(residual)) => {
                over_the_result(residual.sharpe) && residual.beta.is_finite()
            }
            SinceSchema::Recorded(ResidualReading::Refused { .. }) | SinceSchema::Predated => true,
        };
        match over_the_result(fields.index) && residual {
            true => Ok(Self {
                result: fields.result,
                index: fields.index,
                residual: fields.residual,
            }),
            false => Err(Inadmissible),
        }
    }
}

/// The result's daily excess return fit on the index's by least squares with an intercept over the matched sessions,
/// and the Sharpe of what is left, `y − beta · x`, whose mean is the alpha; the fit is read in sample, so the residual
/// lends it one degree of freedom its Sharpe does not take off. That Sharpe is Treynor and Black's (1973) appraisal
/// ratio, the alpha over the residual's own deviation.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Residual {
    beta: f64,
    sharpe: Sharpe,
}

impl Residual {
    pub fn beta(self) -> f64 {
        self.beta
    }

    /// The residual's Sharpe; its mean return is the alpha, already excess of the rate.
    pub fn sharpe(self) -> Sharpe {
        self.sharpe
    }
}

/// The fit on the index, or why its residual's Sharpe was not read, as when the index explains the whole result.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResidualReading {
    Read(Residual),
    Refused { cause: SharpeRefusal },
}

/// Why a reading beside the index has no residual margin.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum ResidualUnread {
    #[error("the reading was journaled before the residual beside the index was read")]
    Predated,
    #[error("the residual's Sharpe: {0}")]
    Refused(SharpeRefusal),
}

/// The passive alternative a residual's Sharpe is set against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Passive {
    Index,
    Cash,
}

/// A Sharpe in some unit, with cash's Sharpe in that unit.
pub trait SharpeUnit: Copy + PartialOrd {
    const CASH: Self;
}

/// An annualized Sharpe as a value to compare, without the sessions it was read over.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
struct AnnualizedSharpe(f64);

impl SharpeUnit for AnnualizedSharpe {
    const CASH: Self = Self(0.0);
}

impl Passive {
    /// The better passive alternative beside an index of Sharpe `index`: the index at or above cash's, else cash, so a
    /// falling index never lowers a bar below holding cash.
    pub fn of<U: SharpeUnit>(index: U) -> Self {
        match index >= U::CASH {
            true => Self::Index,
            false => Self::Cash,
        }
    }

    /// This alternative's Sharpe beside an index of Sharpe `index`, in the index's unit.
    pub fn sharpe<U: SharpeUnit>(self, index: U) -> U {
        match self {
            Self::Index => index,
            Self::Cash => U::CASH,
        }
    }
}

/// Why a result could not be set beside the index.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum BesideIndexRefusal {
    #[error("the result's Sharpe: {0}")]
    Result(SharpeRefusal),
    #[error("the index's Sharpe: {0}")]
    Index(SharpeRefusal),
    /// A session the result was measured on that the index has no return for, which would compare different days.
    #[error("the index has no return for {session}")]
    IndexMissing { session: SessionDate },
}

impl BesideIndex {
    pub fn result(self) -> Sharpe {
        self.result
    }

    pub fn index(self) -> Sharpe {
        self.index
    }

    /// The fit on the index or why its residual was not read, `Predated` on a reading journaled before it was.
    pub fn residual(self) -> SinceSchema<ResidualReading> {
        self.residual
    }

    /// The better passive alternative over the same sessions.
    pub fn passive_alternative(self) -> Passive {
        Passive::of(AnnualizedSharpe(self.index.annualized))
    }

    /// The Sharpe of the better passive alternative over the same sessions.
    pub fn passive(self) -> f64 {
        let AnnualizedSharpe(passive) = self
            .passive_alternative()
            .sharpe(AnnualizedSharpe(self.index.annualized));
        passive
    }

    /// The residual's Sharpe less the better of the index's and cash's, the margin the target reads, refused when the
    /// residual was not read rather than read as the raw margin. In a window where the index alone runs hot a real
    /// alpha can read short, as the raw margin read a book with no beta, so this is no stricter than the raw margin
    /// whenever the index's Sharpe is non-negative.
    pub fn margin(self) -> Result<f64, ResidualUnread> {
        match self.residual {
            SinceSchema::Recorded(ResidualReading::Read(residual)) => {
                Ok(residual.sharpe.annualized - self.passive())
            }
            SinceSchema::Recorded(ResidualReading::Refused { cause }) => {
                Err(ResidualUnread::Refused(cause))
            }
            SinceSchema::Predated => Err(ResidualUnread::Predated),
        }
    }

    /// The result's whole Sharpe less the index's, read beside the residual margin and gating nothing.
    pub fn raw_margin(self) -> f64 {
        self.result.annualized - self.index.annualized
    }
}

/// The result's Sharpe and the index's read over exactly the sessions where the result has a reading, and the result's
/// excess fit on the index's over those sessions and no others, its residual refused inside the reading when it
/// cannot be read.
pub fn beside_index(
    returns: &Series,
    index: &Series,
    risk_free: &Series,
) -> Result<BesideIndex, BesideIndexRefusal> {
    let result = sharpe(returns, risk_free).map_err(BesideIndexRefusal::Result)?;
    let mut matched = Vec::new();
    let mut paired = Vec::new();
    for (session, reading) in returns.readings() {
        let Some(reading) = reading else {
            continue;
        };
        match index.readings().get(session).copied().flatten() {
            Some(value) => {
                matched.push((*session, Some(value)));
                // The result's Sharpe was read, so every measured session has a rate.
                let rate = risk_free.readings()[session].expect("a measured session has a rate");
                paired.push((value - rate, reading - rate));
            }
            None => return Err(BesideIndexRefusal::IndexMissing { session: *session }),
        }
    }
    let matched = Series::new(matched).expect("each reading was admitted by the index's series");
    let index = sharpe(&matched, risk_free).map_err(BesideIndexRefusal::Index)?;
    let residual = match residual(&paired) {
        Ok(residual) => ResidualReading::Read(residual),
        Err(cause) => ResidualReading::Refused { cause },
    };
    Ok(BesideIndex {
        result,
        index,
        residual: SinceSchema::Recorded(residual),
    })
}

/// The least-squares fit with an intercept of each pair's result excess on its index excess, `(x, y)`, read by both the
/// residual margin and its block error.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Fit {
    pub(crate) beta: f64,
    pub(crate) mean_index: f64,
    pub(crate) mean_result: f64,
    /// `Σ(x − x̄)²`, nonzero wherever the index's Sharpe was read over the same pairs.
    pub(crate) index_variation: f64,
}

impl Fit {
    pub(crate) fn of(paired: &[(f64, f64)]) -> Self {
        let count = paired.len() as f64;
        let mean_index = paired.iter().map(|(index, _)| index).sum::<f64>() / count;
        let mean_result = paired.iter().map(|(_, result)| result).sum::<f64>() / count;
        let (covariance, index_variation) =
            paired
                .iter()
                .fold((0.0, 0.0), |(covariance, variation), (x, y)| {
                    let centered = x - mean_index;
                    (
                        covariance + centered * (y - mean_result),
                        variation + centered * centered,
                    )
                });
        Self {
            beta: covariance / index_variation,
            mean_index,
            mean_result,
            index_variation,
        }
    }
}

/// The fit of each pair's result excess on its index excess, `(x, y)`, and the Sharpe of `y − beta · x`; the index's
/// excess varies, as its Sharpe was read. A residual whose spread is within the rounding of the returns it was taken
/// from does not vary, as when the index explains the whole result.
fn residual(paired: &[(f64, f64)]) -> Result<Residual, SharpeRefusal> {
    let beta = Fit::of(paired).beta;
    let left: Vec<f64> = paired.iter().map(|(x, y)| y - beta * x).collect();
    let scale = paired
        .iter()
        .map(|(x, y)| y.abs().max((beta * x).abs()))
        .fold(0.0, f64::max);
    if left
        .iter()
        .all(|value| within_rounding_of(value - left[0], scale))
    {
        return Err(SharpeRefusal::NoDispersion {
            sessions: left.len(),
        });
    }
    let alpha = left.iter().sum::<f64>() / left.len() as f64;
    Ok(Residual {
        beta,
        sharpe: sharpe_of_excess(&left, alpha, 0)?,
    })
}

/// A result set beside the index, or why it could not be, in the form an experiment journals it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexReading {
    Read(BesideIndex),
    Refused { cause: BesideIndexRefusal },
}

impl From<Result<BesideIndex, BesideIndexRefusal>> for IndexReading {
    fn from(beside: Result<BesideIndex, BesideIndexRefusal>) -> Self {
        match beside {
            Ok(beside) => Self::Read(beside),
            Err(cause) => Self::Refused { cause },
        }
    }
}

/// Whether a reading reaches its target, and by how much it falls short when it does not.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Verdict {
    Clears,
    Short { by: f64 },
}

/// A reading beside the target it is gated on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Gate {
    reading: f64,
    target: f64,
}

impl Gate {
    fn of(reading: f64, target: f64) -> Self {
        Self { reading, target }
    }

    pub fn reading(self) -> f64 {
        self.reading
    }

    pub fn target(self) -> f64 {
        self.target
    }

    /// A reading exactly at its target clears it.
    pub fn verdict(self) -> Verdict {
        match self.reading >= self.target {
            true => Verdict::Clears,
            false => Verdict::Short {
                by: self.target - self.reading,
            },
        }
    }
}

/// A result against both targets; a target is a gate a result passes, never a quantity to search toward. The target
/// is the Sharpe level `RiskPrice::derived` sizes the whole book toward, while the residual measures what the book
/// earned independent of the index, so the two diverge either way: alpha above the aim, or a raw margin cleared on
/// beta alone. Both read the better of the index and cash, through `Passive::of`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Targets {
    sharpe_margin: Result<Gate, ResidualUnread>,
    daily_return: Gate,
}

impl Targets {
    /// The residual's annualized Sharpe less the better of the index's and cash's, against `SHARPE_MARGIN_OVER_INDEX`,
    /// so no margin is cleared on exposure to the index, nor on the index falling; refused when the residual was not
    /// read.
    pub fn sharpe_margin(self) -> Result<Gate, ResidualUnread> {
        self.sharpe_margin
    }

    /// The result's whole mean daily return on capital in basis points, against `DAILY_RETURN_TARGET_BASIS_POINTS`:
    /// the cash goal, where the dollars earned include whatever the index's exposure brought.
    pub fn daily_return(self) -> Gate {
        self.daily_return
    }
}

/// Why a result could not be gated on its targets: it was never set beside the index.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("no reading beside the index to gate: {cause}")]
pub struct IndexUnread {
    pub cause: BesideIndexRefusal,
}

/// The result's residual Sharpe margin over the better of the index and cash and its whole mean daily return on
/// capital, each against its target; only the margin's gate is refused when the residual was not read.
pub fn against_targets(beside: BesideIndex) -> Targets {
    Targets {
        sharpe_margin: beside
            .margin()
            .map(|margin| Gate::of(margin, SHARPE_MARGIN_OVER_INDEX)),
        daily_return: Gate::of(
            beside.result.mean_return * 10_000.0,
            DAILY_RETURN_TARGET_BASIS_POINTS,
        ),
    }
}

impl IndexReading {
    /// The reading against both targets, or the cause it cannot be gated.
    pub fn against_targets(self) -> Result<Targets, IndexUnread> {
        match self {
            Self::Read(beside) => Ok(against_targets(beside)),
            Self::Refused { cause } => Err(IndexUnread { cause }),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use proptest::prelude::*;

    use super::*;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::record::BarInterval;
    use crate::common::market::trade_bars::{OpenClose, TradeSums};
    use crate::common::market::{DollarVolume, Shares, StampedPrice, TradeCount};
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;

    fn session(offset: u64) -> SessionDate {
        SessionDate::from_date(
            NaiveDate::from_ymd_opt(2026, 1, 1).unwrap() + chrono::Days::new(offset),
        )
    }

    fn series(readings: &[f64]) -> Series {
        Series::new(
            readings
                .iter()
                .enumerate()
                .map(|(index, value)| (session(index as u64), Some(*value))),
        )
        .unwrap()
    }

    fn constant(rate: f64, sessions: usize) -> Series {
        series(&vec![rate; sessions])
    }

    /// Sixty sessions alternating +20bp and 0.
    fn alternating() -> Vec<f64> {
        (0..60)
            .map(|index| if index % 2 == 0 { 0.002 } else { 0.0 })
            .collect()
    }

    #[test]
    fn test_a_sharpe_is_the_mean_excess_over_its_sample_deviation_annualized() {
        // Mean 10bp, each reading 10bp from it: deviation 0.001 × √(60/59), so the Sharpe is √(252 × 59 / 60).
        let read = sharpe(&series(&alternating()), &constant(0.0, 60)).unwrap();
        assert!(
            (read.annualized() - 15.74166446091391).abs() < 1e-9,
            "{read:?}"
        );
        assert!((read.mean_return() - 0.001).abs() < 1e-15);
        assert_eq!((read.sessions(), read.undefined()), (60, 0));
    }

    #[test]
    fn test_a_sharpe_refuses_what_it_cannot_read() {
        assert_eq!(
            sharpe(&series(&alternating()[..59]), &constant(0.0, 59)),
            Err(SharpeRefusal::TooFewSessions {
                count: 59,
                minimum: 60
            })
        );
        assert_eq!(
            sharpe(&series(&alternating()), &constant(0.0, 59)),
            Err(SharpeRefusal::RiskFreeMissing {
                session: session(59)
            })
        );
        assert_eq!(
            sharpe(&constant(0.001, 60), &constant(0.0, 60)),
            Err(SharpeRefusal::NoDispersion { sessions: 60 })
        );
    }

    #[test]
    fn test_an_unmeasured_session_is_counted_and_left_out() {
        let mut readings: Vec<(SessionDate, Option<f64>)> = alternating()
            .into_iter()
            .enumerate()
            .map(|(index, value)| (session(index as u64), Some(value)))
            .collect();
        readings.push((session(60), None));
        let read = sharpe(&Series::new(readings).unwrap(), &constant(0.0, 60)).unwrap();
        assert_eq!((read.sessions(), read.undefined()), (60, 1));
        assert!((read.annualized() - 15.74166446091391).abs() < 1e-9);
    }

    /// Both forms of a reading beside the index read back as written, and a stored reading `beside_index` could not
    /// have produced is refused: the index over other sessions than the result, or a Sharpe under the session floor.
    #[test]
    fn test_an_index_reading_round_trips_and_refuses_what_beside_index_cannot_produce() {
        let beside = beside_index(
            &series(&alternating()),
            &series(
                &(0..60)
                    .map(|index| if index % 4 < 2 { 0.003 } else { -0.001 })
                    .collect::<Vec<_>>(),
            ),
            &constant(0.0, 60),
        )
        .unwrap();
        for reading in [
            IndexReading::Read(beside),
            IndexReading::Refused {
                cause: BesideIndexRefusal::IndexMissing {
                    session: session(3),
                },
            },
            IndexReading::Refused {
                cause: BesideIndexRefusal::Result(SharpeRefusal::TooFewSessions {
                    count: 3,
                    minimum: 60,
                }),
            },
        ] {
            let written = serde_json::to_string(&reading).unwrap();
            assert_eq!(
                serde_json::from_str::<IndexReading>(&written).unwrap(),
                reading
            );
        }
        let sharpe = |sessions: usize, undefined: usize| {
            format!(
                r#"{{"annualized":1.5,"mean_return":0.001,"sessions":{sessions},"undefined":{undefined}}}"#
            )
        };
        let stored = |result: String, index: String| {
            serde_json::from_str::<IndexReading>(&format!(
                r#"{{"read":{{"result":{result},"index":{index}}}}}"#
            ))
        };
        assert!(stored(sharpe(60, 1), sharpe(60, 0)).is_ok());
        assert!(stored(sharpe(60, 0), sharpe(61, 0)).is_err());
        assert!(stored(sharpe(60, 0), sharpe(60, 1)).is_err());
        assert!(stored(sharpe(59, 0), sharpe(59, 0)).is_err());
        let mean = |mean_return: &str| {
            serde_json::from_str::<Sharpe>(&format!(
                r#"{{"annualized":1.5,"mean_return":{mean_return},"sessions":60,"undefined":0}}"#
            ))
        };
        assert!(mean("1e50").is_ok());
        assert!(mean("-1e50").is_ok());
        assert!(mean("1.0000000000005e50").is_ok());
        assert!(mean("1.00000000001e50").is_err());
        assert!(mean("1e51").is_err());
        assert!(mean("-1e100").is_err());
    }

    #[test]
    fn test_the_index_is_read_over_exactly_the_results_sessions() {
        // Over a 5bp daily rate, the result's excess alternates +15bp and -5bp (Sharpe half the base √(252 × 59 / 60))
        // and the index's +25bp and -15bp (a quarter of it); the index's crash falls on a session the result left
        // unmeasured, so it must not reach the reading.
        let mut result_readings: Vec<(SessionDate, Option<f64>)> = alternating()
            .into_iter()
            .enumerate()
            .map(|(index, value)| (session(index as u64), Some(value)))
            .collect();
        result_readings.push((session(60), None));
        let result = Series::new(result_readings).unwrap();
        // The index alternates in pairs, so the result is not wholly explained by it.
        let mut index_readings: Vec<f64> = (0..60)
            .map(|index| if index % 4 < 2 { 0.003 } else { -0.001 })
            .collect();
        index_readings.push(-0.5);
        let rate = constant(0.0005, 61);
        let beside = beside_index(&result, &series(&index_readings), &rate).unwrap();
        assert!((beside.result().annualized() - 7.870832230456955).abs() < 1e-9);
        assert!((beside.index().annualized() - 3.9354161152284775).abs() < 1e-9);
        assert_eq!(beside.index().sessions(), 60);
        assert_eq!(
            beside_index(&result, &series(&index_readings[..59]), &rate),
            Err(BesideIndexRefusal::IndexMissing {
                session: session(59)
            })
        );
    }

    /// A reading whose result is uncorrelated with the index, so its residual is the result itself.
    fn orthogonal(result: Sharpe, index: Sharpe) -> BesideIndex {
        BesideIndex {
            result,
            index,
            residual: SinceSchema::Recorded(ResidualReading::Read(Residual {
                beta: 0.0,
                sharpe: Sharpe {
                    undefined: 0,
                    ..result
                },
            })),
        }
    }

    /// An index at cash's zero, signed either way, is the passive alternative and reads its own Sharpe; one the least
    /// amount below is cash, read as zero.
    #[test]
    fn test_an_index_at_zero_is_the_passive_alternative() {
        let at = |annualized: f64| {
            let sharpe = Sharpe {
                annualized,
                mean_return: 0.0,
                sessions: 60,
                undefined: 0,
                moments: SinceSchema::Predated,
            };
            let beside = orthogonal(sharpe, sharpe);
            (beside.passive_alternative(), beside.passive())
        };
        assert_eq!(at(0.0), (Passive::Index, 0.0));
        assert_eq!(at(-0.0), (Passive::Index, 0.0));
        assert_eq!(at(0.25), (Passive::Index, 0.25));
        assert_eq!(at(-f64::MIN_POSITIVE), (Passive::Cash, 0.0));
    }

    /// Excess returns that differ beyond rounding but whose deviation underflows to zero give no Sharpe, refused as
    /// without dispersion, rather than a NaN that a passive rule then reads.
    #[test]
    fn test_a_deviation_that_underflows_is_no_dispersion() {
        let mut excess = vec![0.0; 60];
        excess[0] = 1e-170;
        excess[1] = -1e-170;
        assert_eq!(
            sharpe_of_excess(&excess, 0.0, 0),
            Err(SharpeRefusal::NoDispersion { sessions: 60 })
        );
    }

    /// The moments of a short known series over its sample deviation, a two-point series reading no skew and the
    /// least kurtosis at that deviation, a Sharpe journaled before its moments decoding and encoding as it was, and a
    /// non-finite moment refused.
    #[test]
    fn test_a_sharpe_carries_the_moments_of_its_excess_returns() {
        let moments = Moments::of(&[1.0, 2.0, 3.0, 4.0, 10.0], 4.0, 12.5f64.sqrt()).unwrap();
        assert!(
            (moments.skewness() - 0.814_587_011_926_902_7).abs() < 1e-12,
            "{moments:?}"
        );
        assert!((moments.kurtosis() - 1.784_32).abs() < 1e-12, "{moments:?}");
        match sharpe(&series(&alternating()), &constant(0.0, 60))
            .unwrap()
            .moments()
        {
            SinceSchema::Recorded(moments) => {
                assert!(moments.skewness().abs() < 1e-12, "{moments:?}");
                assert!(
                    (moments.kurtosis() - 0.966_944_444_444_444_4).abs() < 1e-12,
                    "{moments:?}"
                );
            }
            SinceSchema::Predated => panic!("a Sharpe read now records its moments"),
        }
        let predated = r#"{"annualized":1.5,"mean_return":0.001,"sessions":60,"undefined":0}"#;
        let decoded: Sharpe = serde_json::from_str(predated).unwrap();
        assert_eq!(decoded.moments(), SinceSchema::Predated);
        assert_eq!(serde_json::to_string(&decoded).unwrap(), predated);
        for (skewness, kurtosis) in [(f64::NAN, 3.0), (0.0, f64::INFINITY)] {
            assert_eq!(
                Moments::try_from(MomentsFields { skewness, kurtosis }),
                Err(Inadmissible)
            );
        }
        let tiny: Vec<f64> = (0..60)
            .map(|index| match index % 4 {
                0 => 2e-162,
                1 => -2e-162,
                _ => 0.0,
            })
            .collect();
        match sharpe(&series(&tiny), &constant(0.0, 60)) {
            Ok(read) => match read.moments() {
                SinceSchema::Recorded(moments) => assert!(
                    moments.skewness().is_finite() && moments.kurtosis().is_finite(),
                    "{moments:?}"
                ),
                SinceSchema::Predated => panic!("a Sharpe read now records its moments"),
            },
            Err(refusal) => assert_eq!(refusal, SharpeRefusal::NoDispersion { sessions: 60 }),
        }
    }

    #[test]
    fn test_a_result_is_gated_on_both_targets() {
        let beside = orthogonal(
            Sharpe {
                annualized: 3.0,
                mean_return: 0.0010,
                sessions: 60,
                undefined: 0,
                moments: SinceSchema::Predated,
            },
            Sharpe {
                annualized: 1.5,
                mean_return: 0.0004,
                sessions: 60,
                undefined: 0,
                moments: SinceSchema::Predated,
            },
        );
        let targets = against_targets(beside);
        assert_eq!(targets.daily_return().verdict(), Verdict::Clears);
        assert!((targets.daily_return().reading() - 10.0).abs() < 1e-12);
        let margin = targets.sharpe_margin().unwrap();
        assert!((margin.reading() - 1.5).abs() < 1e-12);
        assert_eq!(
            (margin.target(), targets.daily_return().target()),
            (2.0, 8.0)
        );
        match margin.verdict() {
            Verdict::Short { by } => assert!((by - 0.5).abs() < 1e-12),
            Verdict::Clears => panic!("a margin of 1.5 is short of 2"),
        }
        let pinned = [
            SHARPE_MARGIN_OVER_INDEX,
            DAILY_RETURN_TARGET_BASIS_POINTS,
            MINIMUM_SESSIONS as f64,
        ];
        assert_eq!(pinned, [2.0, 8.0, 60.0]);
    }

    #[test]
    fn test_a_reading_exactly_at_its_target_clears() {
        let at_the_targets = orthogonal(
            Sharpe {
                annualized: 3.5,
                mean_return: 0.0008,
                sessions: 60,
                undefined: 0,
                moments: SinceSchema::Predated,
            },
            Sharpe {
                annualized: 1.5,
                mean_return: 0.0004,
                sessions: 60,
                undefined: 0,
                moments: SinceSchema::Predated,
            },
        );
        let reached = against_targets(at_the_targets);
        assert_eq!(
            (
                reached.sharpe_margin().unwrap().verdict(),
                reached.daily_return().verdict()
            ),
            (Verdict::Clears, Verdict::Clears)
        );
    }

    /// Sixty sessions of an index falling a mean 5bp a day, swinging 50bp in pairs, and its excess at a zero rate.
    fn falling() -> Vec<f64> {
        (0..60)
            .map(|index| if index % 4 < 2 { 0.0045 } else { -0.0055 })
            .collect()
    }

    /// Noise of 20bp alternating each session, uncorrelated with the index's pairs.
    fn noise(index: usize) -> f64 {
        if index.is_multiple_of(2) {
            0.002
        } else {
            -0.002
        }
    }

    /// The fit of `returns` on `index` at a zero rate, which must be read.
    fn fitted(returns: &[f64], index: &[f64]) -> (BesideIndex, Residual) {
        let beside = beside_index(&series(returns), &series(index), &constant(0.0, 60)).unwrap();
        match beside.residual() {
            SinceSchema::Recorded(ResidualReading::Read(residual)) => (beside, residual),
            other @ (SinceSchema::Recorded(ResidualReading::Refused { .. })
            | SinceSchema::Predated) => panic!("{other:?}"),
        }
    }

    /// The residual margin's gate, which must be short, and by how much.
    fn short_by(beside: BesideIndex) -> (f64, f64) {
        let gate = against_targets(beside).sharpe_margin().unwrap();
        match gate.verdict() {
            Verdict::Short { by } => (gate.reading(), by),
            Verdict::Clears => panic!("{gate:?}"),
        }
    }

    /// A book twice the index with no alpha is short of the margin whichever way the index ran: short a falling index
    /// its raw margin clears two on that exposure alone, yet its residual's Sharpe of nothing reads a margin of nothing
    /// over cash; long a rising one both margins are short, the residual's by the index's Sharpe more than two. By hand,
    /// with `r = √(252 × 59/60)`: the index's Sharpe is `∓5bp / 50bp × r`, the book's `10bp / √(100bp² + 20bp²) × √252 ×
    /// √(59/60)`, its beta exactly ∓2 and its residual the noise, whose Sharpe is nothing.
    #[test]
    fn test_the_margin_is_read_on_what_the_index_does_not_explain() {
        let index = falling();
        let short: Vec<f64> = index
            .iter()
            .enumerate()
            .map(|(at, value)| -2.0 * value + noise(at))
            .collect();
        let (beside, residual) = fitted(&short, &index);
        assert!((residual.beta() + 2.0).abs() < 1e-12, "{beside:?}");
        assert!(residual.sharpe().annualized().abs() < 1e-9, "{beside:?}");
        assert_eq!(residual.sharpe().sessions(), 60);
        assert!((beside.index().annualized() + 1.5741664460913911).abs() < 1e-9);
        assert_eq!(beside.passive(), 0.0);
        assert!((beside.raw_margin() - 3.1177636434496616).abs() < 1e-9);
        let (reading, by) = short_by(beside);
        assert!(reading.abs() < 1e-9, "{reading}");
        assert!((by - 2.0).abs() < 1e-9, "{by}");
        let rising: Vec<f64> = index.iter().map(|value| -value).collect();
        let long: Vec<f64> = rising
            .iter()
            .enumerate()
            .map(|(at, value)| 2.0 * value + noise(at))
            .collect();
        let (beside, residual) = fitted(&long, &rising);
        assert!((residual.beta() - 2.0).abs() < 1e-12, "{beside:?}");
        assert!((beside.passive() - 1.5741664460913911).abs() < 1e-9);
        assert!((beside.raw_margin() + 0.030569248733120613).abs() < 1e-9);
        let (reading, by) = short_by(beside);
        assert!((reading + 1.5741664460913911).abs() < 1e-9, "{reading}");
        assert!((by - 3.5741664460913913).abs() < 1e-9, "{by}");
    }

    /// A book uncorrelated with a rising index reads the same margin raw and residual, `10bp / 20bp × r` less the
    /// index's; beside a falling one its residual margin is read over cash, so the index's fall adds nothing to it.
    #[test]
    fn test_an_uncorrelated_book_is_read_over_the_better_passive_alternative() {
        let orthogonal: Vec<f64> = (0..60).map(|at| 0.001 + noise(at)).collect();
        let rising: Vec<f64> = falling().iter().map(|value| -value).collect();
        let (beside, _) = fitted(&orthogonal, &rising);
        assert!((beside.raw_margin() - 6.296665784365564).abs() < 1e-9);
        assert!((beside.margin().unwrap() - 6.296665784365564).abs() < 1e-9);
        let (beside, _) = fitted(&orthogonal, &falling());
        assert!((beside.raw_margin() - 9.444998676548346).abs() < 1e-9);
        assert!((beside.margin().unwrap() - 7.870832230456955).abs() < 1e-9);
    }

    /// The index explaining the whole result leaves a residual that does not vary: the raw reading is kept, the
    /// residual is refused inside it, and only the margin's gate is unread, with that cause, while the daily return's
    /// is still read.
    #[test]
    fn test_a_result_the_index_wholly_explains_keeps_its_raw_reading() {
        let index = falling();
        let scaled: Vec<f64> = index.iter().map(|value| 3.0 * value).collect();
        let beside = beside_index(&series(&scaled), &series(&index), &constant(0.0, 60)).unwrap();
        let cause = SharpeRefusal::NoDispersion { sessions: 60 };
        assert_eq!(
            beside.residual(),
            SinceSchema::Recorded(ResidualReading::Refused { cause })
        );
        assert!(beside.raw_margin().abs() < 1e-9, "{beside:?}");
        assert_eq!(beside.margin(), Err(ResidualUnread::Refused(cause)));
        let reading = IndexReading::Read(beside);
        let targets = reading.against_targets().unwrap();
        assert_eq!(targets.sharpe_margin(), Err(ResidualUnread::Refused(cause)));
        assert!(
            (targets.daily_return().reading() + 15.0).abs() < 1e-9,
            "{targets:?}"
        );
        let written = serde_json::to_string(&reading).unwrap();
        assert_eq!(
            serde_json::from_str::<IndexReading>(&written).unwrap(),
            reading
        );
    }

    /// A reading journaled before the residual decodes with the residual predated, reads its raw margin, and refuses
    /// the residual margin and the gate rather than stand the raw margin in for it; a stored residual over other
    /// sessions than the result's is refused.
    #[test]
    fn test_a_reading_journaled_before_the_residual_is_predated() {
        let sharpe = |sessions: usize| {
            format!(
                r#"{{"annualized":1.5,"mean_return":0.001,"sessions":{sessions},"undefined":0}}"#
            )
        };
        let predated: IndexReading = serde_json::from_str(&format!(
            r#"{{"read":{{"result":{},"index":{}}}}}"#,
            sharpe(60),
            sharpe(60)
        ))
        .unwrap();
        let IndexReading::Read(beside) = predated else {
            panic!("{predated:?}");
        };
        assert_eq!(beside.residual(), SinceSchema::Predated);
        assert_eq!(beside.raw_margin(), 0.0);
        assert_eq!(beside.margin(), Err(ResidualUnread::Predated));
        let targets = predated.against_targets().unwrap();
        assert_eq!(targets.sharpe_margin(), Err(ResidualUnread::Predated));
        assert!((targets.daily_return().reading() - 10.0).abs() < 1e-12);
        assert!(
            !serde_json::to_string(&predated)
                .unwrap()
                .contains("residual")
        );
        let stored = |residual_sessions: usize, beta: &str| {
            serde_json::from_str::<IndexReading>(&format!(
                r#"{{"read":{{"result":{},"index":{},"residual":{{"read":{{"beta":{beta},"sharpe":{}}}}}}}}}"#,
                sharpe(60),
                sharpe(60),
                sharpe(residual_sessions)
            ))
        };
        let IndexReading::Read(decoded) = stored(60, "-2.0").unwrap() else {
            panic!("a stored residual over the result's sessions is read");
        };
        let SinceSchema::Recorded(ResidualReading::Read(residual)) = decoded.residual() else {
            panic!("{decoded:?}");
        };
        assert_eq!(
            (residual.beta(), residual.sharpe().annualized()),
            (-2.0, 1.5)
        );
        assert!(stored(61, "-2.0").is_err());
    }

    #[test]
    fn test_an_unread_index_refuses_the_targets_with_its_cause() {
        let cause = BesideIndexRefusal::IndexMissing {
            session: session(3),
        };
        assert_eq!(
            IndexReading::Refused { cause }.against_targets(),
            Err(IndexUnread { cause })
        );
    }

    fn daily_bar(symbol: &Symbol, on: SessionDate, close_dollars: f64) -> TradeBar {
        let close = StampedPrice::new(
            on.regular_close(),
            Price::from_dollars(close_dollars).unwrap(),
        );
        let sums = TradeSums::new(
            TradeTotals::new(
                TradeCount::new(1),
                Shares::whole(1).unwrap(),
                DollarVolume::from_units(0),
            ),
            Some(OpenClose::new(close, close).unwrap()),
            None,
        );
        TradeBar::new(
            symbol.clone(),
            BarInterval::OneDay,
            BarInterval::OneDay.bucket(on.regular_close()),
            sums,
        )
        .unwrap()
    }

    #[test]
    fn test_index_returns_run_close_to_close_between_adjacent_sessions() {
        let spy = Symbol::new("SPY").unwrap();
        let other = Symbol::new("QQQ").unwrap();
        let (open, close) = (
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        let calendar = TradingCalendar::new(
            (0..=6)
                .map(|offset| TradingSession::new(session(offset), open, close).unwrap())
                .collect(),
            SessionRange::new(session(0), session(6)).unwrap(),
        )
        .unwrap();
        // Session 2 has no SPY row and session 5 no partition at all, so 6 must not read 390 against 398.
        let bars: BTreeMap<SessionDate, Partition<TradeBar>> = [
            (0, Some(400.0)),
            (1, Some(404.0)),
            (2, None),
            (3, Some(399.0)),
            (4, Some(398.0)),
            (6, Some(390.0)),
        ]
        .into_iter()
        .map(|(offset, close)| {
            let mut rows = vec![daily_bar(&other, session(offset), 100.0)];
            rows.extend(close.map(|close| daily_bar(&spy, session(offset), close)));
            (session(offset), Partition::try_from(rows).unwrap())
        })
        .collect();
        let returns = index_returns(&bars, &spy, &calendar).unwrap();
        let sessions: Vec<SessionDate> = returns.readings().keys().copied().collect();
        assert_eq!(
            sessions,
            vec![session(1), session(2), session(3), session(4), session(6)]
        );
        let readings: Vec<Option<f64>> = returns.readings().values().copied().collect();
        assert!((readings[0].unwrap() - 0.01).abs() < 1e-12);
        assert_eq!((readings[1], readings[2], readings[4]), (None, None, None));
        assert!((readings[3].unwrap() + 0.0025062656641604).abs() < 1e-12);
    }

    /// Shipped sessions 1 and 3 fetch closes 0 and 2 too, so neither the first nor the one after a gap goes unmeasured,
    /// and shipped session 5, which has no bar, is kept unmeasured rather than dropped.
    #[test]
    fn test_a_shipped_session_s_return_reads_the_close_before_it() {
        let spy = Symbol::new("SPY").unwrap();
        let (open, close) = (
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        let calendar = TradingCalendar::new(
            (0..=6)
                .map(|offset| TradingSession::new(session(offset), open, close).unwrap())
                .collect(),
            SessionRange::new(session(0), session(6)).unwrap(),
        )
        .unwrap();
        let shipped = [session(1), session(3), session(5)];
        let fetched = index_sessions(&shipped, &calendar);
        assert_eq!(
            fetched,
            vec![
                session(0),
                session(1),
                session(2),
                session(3),
                session(4),
                session(5)
            ]
        );
        assert_eq!(index_sessions(&[session(0)], &calendar), vec![session(0)]);
        let bars: BTreeMap<SessionDate, Partition<TradeBar>> = [400.0, 404.0, 402.0, 399.0]
            .into_iter()
            .zip(&fetched)
            .map(|(close, day)| {
                let rows = vec![daily_bar(&spy, *day, close)];
                (*day, Partition::try_from(rows).unwrap())
            })
            .collect();
        let returns = index_returns(&bars, &spy, &calendar)
            .unwrap()
            .over(&shipped.into_iter().collect());
        let sessions: Vec<SessionDate> = returns.readings().keys().copied().collect();
        assert_eq!(sessions, vec![session(1), session(3), session(5)]);
        let readings: Vec<Option<f64>> = returns.readings().values().copied().collect();
        assert!((readings[0].unwrap() - 0.01).abs() < 1e-12);
        assert!((readings[1].unwrap() + 0.007462686567164).abs() < 1e-12);
        assert_eq!(readings[2], None);
    }

    /// Only a listed file is fetched: session 1 under both providers in order, session 2 under Alpaca alone, and
    /// session 3, which neither lists, not at all.
    #[test]
    fn test_only_listed_index_files_are_fetched_in_the_laboratory_s_order() {
        let listed = [
            (Provider::Massive, BTreeSet::from([session(1)])),
            (Provider::Alpaca, BTreeSet::from([session(1), session(2)])),
        ];
        assert_eq!(
            index_files(&[session(1), session(2), session(3)], &listed),
            BTreeMap::from([
                (session(1), vec![Provider::Massive, Provider::Alpaca]),
                (session(2), vec![Provider::Alpaca]),
            ])
        );
    }

    /// Session 1's first file lacks the index's bar, so the second's is read; session 2's only file lacks it, so the
    /// session is left out; the bar kept is the index's alone.
    #[test]
    fn test_a_file_without_the_index_s_bar_falls_through_to_the_next() {
        let (spy, other) = (INDEX.symbol(), Symbol::new("QQQ").unwrap());
        let file = |offset: u64, symbols: &[&Symbol]| {
            Ok(Partition::try_from(
                symbols
                    .iter()
                    .map(|symbol| daily_bar(symbol, session(offset), 400.0))
                    .collect::<Vec<_>>(),
            )
            .unwrap())
        };
        let bars = index_bars(
            &spy,
            BTreeMap::from([
                (
                    session(1),
                    vec![file(1, &[&other]), file(1, &[&other, &spy])],
                ),
                (session(2), vec![file(2, &[&other])]),
            ]),
        )
        .unwrap();
        assert_eq!(bars.keys().copied().collect::<Vec<_>>(), [session(1)]);
        assert_eq!(
            bars[&session(1)].rows(),
            [daily_bar(&spy, session(1), 400.0)]
        );
    }

    /// A refused file before the bar is found refuses the read; one after it is never reached.
    #[test]
    fn test_a_refused_index_file_refuses_unless_the_bar_was_already_found() {
        let spy = INDEX.symbol();
        let refused = IndexReadRefusal::Undecoded {
            session: session(1),
            provider: Provider::Massive,
        };
        let found = || Ok(Partition::try_from(vec![daily_bar(&spy, session(1), 400.0)]).unwrap());
        assert_eq!(
            index_bars(
                &spy,
                BTreeMap::from([(session(1), vec![Err(refused), found()])])
            ),
            Err(IndexReadRefusal::Undecoded {
                session: session(1),
                provider: Provider::Massive
            })
        );
        assert_eq!(
            index_bars(
                &spy,
                BTreeMap::from([(session(1), vec![found(), Err(refused)])])
            )
            .map(|bars| bars.len()),
            Ok(1)
        );
    }

    #[test]
    fn test_an_index_read_refusal_round_trips() {
        for refusal in [
            IndexReadRefusal::Unlisted {
                provider: Provider::Alpaca,
            },
            IndexReadRefusal::Vanished {
                session: session(2),
                provider: Provider::Massive,
            },
        ] {
            let journaled = serde_json::to_string(&refusal).unwrap();
            assert_eq!(
                serde_json::from_str::<IndexReadRefusal>(&journaled).unwrap(),
                refusal
            );
        }
    }

    proptest! {
        /// Taking a constant rate off the returns is the same as reading it as the risk-free rate.
        #[test]
        fn test_a_risk_free_rate_is_an_excess_return(
            readings in prop::collection::vec(-0.05..0.05f64, 60..120),
            rate in -0.001..0.001f64,
        ) {
            let count = readings.len();
            let over = sharpe(&series(&readings), &constant(rate, count));
            let shifted: Vec<f64> = readings.iter().map(|value| value - rate).collect();
            let under = sharpe(&series(&shifted), &constant(0.0, count));
            match (over, under) {
                (Ok(over), Ok(under)) => prop_assert!((over.annualized() - under.annualized()).abs() < 1e-6),
                (over, under) => prop_assert_eq!(over.is_err(), under.is_err()),
            }
        }

        /// Adding `k` times the index to a result moves its beta by `k` and leaves its residual's Sharpe as it was,
        /// read over the result's sessions.
        #[test]
        fn property_adding_the_index_moves_only_the_beta(
            k in -5.0_f64..5.0,
            alpha in -0.002_f64..0.002,
        ) {
            let index = falling();
            let base: Vec<f64> = (0..60).map(|at| alpha + noise(at) * (1.0 + (at % 3) as f64)).collect();
            let shifted: Vec<f64> = base.iter().zip(&index).map(|(value, index)| value + k * index).collect();
            let rate = constant(0.0, 60);
            let read = |returns: &[f64]| {
                let beside = beside_index(&series(returns), &series(&index), &rate).unwrap();
                match beside.residual() {
                    SinceSchema::Recorded(ResidualReading::Read(residual)) => residual,
                    SinceSchema::Recorded(ResidualReading::Refused { .. }) | SinceSchema::Predated => {
                        panic!("{beside:?}")
                    }
                }
            };
            let (before, after) = (read(&base), read(&shifted));
            prop_assert!((after.beta() - before.beta() - k).abs() < 1e-9, "{before:?} {after:?}");
            prop_assert!(
                (after.sharpe().annualized() - before.sharpe().annualized()).abs() < 1e-6,
                "{before:?} {after:?}"
            );
            prop_assert_eq!(after.sharpe().sessions(), 60);
        }

        /// Scaling returns and the rate by one positive factor, as leverage without cost does, leaves the Sharpe alone.
        #[test]
        fn test_a_sharpe_does_not_see_leverage(
            readings in prop::collection::vec(-0.05..0.05f64, 60..120),
            factor in 0.1..10.0f64,
        ) {
            let count = readings.len();
            let base = sharpe(&series(&readings), &constant(0.0001, count));
            let scaled: Vec<f64> = readings.iter().map(|value| value * factor).collect();
            let levered = sharpe(&series(&scaled), &constant(0.0001 * factor, count));
            match (base, levered) {
                (Ok(base), Ok(levered)) => prop_assert!(
                    (base.annualized() - levered.annualized()).abs() < 1e-6 * base.annualized().abs().max(1.0)
                ),
                (base, levered) => prop_assert_eq!(base.is_err(), levered.is_err()),
            }
        }
    }
}
