//! How a playbook asks the trader to couple its holdings, and the covariance it fits at boot to price them: the panel,
//! its one-day periods through yesterday's close, the fit read against its rotation null, and the record journaled.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU16;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::covariance::{
    Clearance, CovarianceAbsence, CovarianceModel, CovarianceRefusal, ExplainedShare,
    LEAST_OBSERVATIONS, NullReading, Period,
};
use crate::common::energy::{
    Couplings, HorizonScale, IndexSharpe, NetBand, NetBandRefusal, NetWidth, RiskPrice,
    RiskPriceRefusal, SharpeHundredths, StaleIndex,
};
use crate::common::laboratory::residual::SimpleReturn;
use crate::common::laboratory::sharpe::{
    IndexReadRefusal, MINIMUM_SESSIONS, adjacent, close_to_close,
};
use crate::common::market::industry::{FiledIndustryCodes, Industry, industry_at};
use crate::common::market::record::Partition;
use crate::common::market::security_details::DetailsSnapshot;
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{Price, Symbol};
use crate::common::monoid::Monoid;
use crate::common::risk::DollarLimit;
use crate::common::strategy::{Clearing, Target};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

/// How many of the session's ranked names a priced covariance is fitted over, at least two so a pair can couple.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct UniverseSize(NonZeroU16);

/// How many one-day periods through yesterday a priced covariance reads, at least as many as a name is measured over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct LookbackSessions(NonZeroU16);

/// Why a `[couplings]` count was refused, with the count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CouplingsRuleRefusal {
    #[error("`size = {size}` couples fewer than two names")]
    TooFewNames { size: u16 },
    #[error("`lookback = {lookback}` reads fewer than {LEAST_OBSERVATIONS} periods")]
    TooShortLookback { lookback: u16 },
    #[error(
        "`lookback = {lookback}` reads fewer than the {minimum} sessions the index's Sharpe needs"
    )]
    LookbackShortOfSharpe { lookback: u16, minimum: usize },
}

impl TryFrom<u16> for UniverseSize {
    type Error = CouplingsRuleRefusal;

    fn try_from(size: u16) -> Result<Self, Self::Error> {
        NonZeroU16::new(size)
            .filter(|size| size.get() >= 2)
            .map(Self)
            .ok_or(CouplingsRuleRefusal::TooFewNames { size })
    }
}

impl From<UniverseSize> for u16 {
    fn from(size: UniverseSize) -> Self {
        size.0.get()
    }
}

impl TryFrom<u16> for LookbackSessions {
    type Error = CouplingsRuleRefusal;

    fn try_from(lookback: u16) -> Result<Self, Self::Error> {
        NonZeroU16::new(lookback)
            .filter(|lookback| usize::from(lookback.get()) >= LEAST_OBSERVATIONS)
            .map(Self)
            .ok_or(CouplingsRuleRefusal::TooShortLookback { lookback })
    }
}

impl From<LookbackSessions> for u16 {
    fn from(lookback: LookbackSessions) -> Self {
        lookback.0.get()
    }
}

impl UniverseSize {
    pub fn names(self) -> usize {
        usize::from(self.0.get())
    }
}

impl LookbackSessions {
    pub fn periods(self) -> usize {
        usize::from(self.0.get())
    }
}

/// The sessions a priced covariance is fitted over: its lookback of trading days through yesterday, oldest first, and
/// the session before the first, whose close the first return reads; the index's Sharpe is read over the same ones,
/// so the risk price and the risk it prices read one market.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FitWindow {
    /// The session before the window, then the window's own.
    read: Vec<SessionDate>,
    lookback: LookbackSessions,
}

impl FitWindow {
    /// The `lookback` trading days of `calendar` before `today` and the one before them, refused with the count held
    /// when the calendar has fewer.
    pub fn of(
        calendar: &TradingCalendar,
        today: SessionDate,
        lookback: LookbackSessions,
    ) -> Result<Self, CouplingsRefusal> {
        let yesterday = calendar
            .previous_trading_day(today)
            .ok_or(CouplingsRefusal::NoPreviousSession { today })?;
        let read = calendar.trading_days_through(yesterday, lookback.periods() + 1);
        match read.len() < lookback.periods() + 1 {
            true => Err(CouplingsRefusal::CalendarShort {
                sessions: read.len(),
                lookback,
            }),
            false => Ok(Self { read, lookback }),
        }
    }

    /// The window's sessions, each one period's return.
    pub fn sessions(&self) -> &[SessionDate] {
        &self.read[1..]
    }

    /// The window's sessions and the one before them, every close the window's returns read.
    pub fn read(&self) -> &[SessionDate] {
        &self.read
    }

    pub fn lookback(&self) -> LookbackSessions {
        self.lookback
    }

    /// The window's last session, through whose close it is fitted and the index's Sharpe read.
    pub fn through(&self) -> SessionDate {
        *self
            .read
            .last()
            .expect("a window holds its lookback and the session before it")
    }
}

/// How a playbook couples the names a decision holds: declared independent, or priced by a covariance the trader fits
/// at boot over the session's `size` largest names and `lookback` one-day periods; a playbook without a `[couplings]`
/// table declares them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(try_from = "CouplingsRuleFields")]
pub enum CouplingsRule {
    #[default]
    Declared,
    Priced {
        size: UniverseSize,
        lookback: LookbackSessions,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CouplingsRuleFields {
    size: UniverseSize,
    lookback: LookbackSessions,
}

/// A priced rule, refused when its lookback is shorter than the sessions the index's Sharpe is read over, since its
/// fit could never be priced.
impl TryFrom<CouplingsRuleFields> for CouplingsRule {
    type Error = CouplingsRuleRefusal;

    fn try_from(fields: CouplingsRuleFields) -> Result<Self, Self::Error> {
        match fields.lookback.periods() < MINIMUM_SESSIONS {
            true => Err(CouplingsRuleRefusal::LookbackShortOfSharpe {
                lookback: fields.lookback.into(),
                minimum: MINIMUM_SESSIONS,
            }),
            false => Ok(Self::Priced {
                size: fields.size,
                lookback: fields.lookback,
            }),
        }
    }
}

/// The names a priced covariance is fitted over: the first `size` of `ranked`, in rank order, and every name of `held`
/// and of `universe` beyond them, so a name the book holds or the strategy may want is priced when the fit measures it.
pub fn panel<'a>(
    ranked: impl IntoIterator<Item = &'a Symbol>,
    size: UniverseSize,
    held: &BTreeSet<Symbol>,
    universe: &BTreeSet<Symbol>,
) -> BTreeSet<Symbol> {
    ranked
        .into_iter()
        .take(size.names())
        .cloned()
        .chain(held.iter().cloned())
        .chain(universe.iter().cloned())
        .collect()
}

/// Each of `members`' industries at `at` from `details` and the filed codes, a name `details` does not describe or
/// that no code places left out, so the fit records it unmeasured for having none.
pub fn industries(
    members: &BTreeSet<Symbol>,
    details: &DetailsSnapshot,
    filed: &FiledIndustryCodes,
    at: DateTime<Utc>,
) -> BTreeMap<Symbol, Industry> {
    details
        .details()
        .iter()
        .filter(|detail| members.contains(detail.symbol()))
        .filter_map(|detail| {
            industry_at(detail, filed, at)
                .ok()
                .map(|industry| (detail.symbol().clone(), industry))
        })
        .collect()
}

/// The last `lookback` one-day periods in `bars`, one session's partition each: a period is a session `adjacent` to the
/// entry before it, with `market`'s `close_to_close` return, each of `members`' other than `market` that closed both
/// days, and its session's 16:00 close as when it was known.
pub fn periods(
    bars: &BTreeMap<SessionDate, Partition<TradeBar>>,
    members: &BTreeSet<Symbol>,
    market: &Symbol,
    calendar: &TradingCalendar,
    lookback: LookbackSessions,
) -> Vec<Period> {
    let closes: Vec<(SessionDate, BTreeMap<&Symbol, Price>)> = bars
        .iter()
        .map(|(session, partition)| {
            let closes = partition
                .rows()
                .iter()
                .filter(|bar| bar.symbol() == market || members.contains(bar.symbol()))
                .filter_map(|bar| {
                    bar.sums()
                        .open_close()
                        .map(|open_close| (bar.symbol(), open_close.close().price()))
                })
                .collect();
            (*session, closes)
        })
        .collect();
    let simple =
        |before: Price, after: Price| SimpleReturn::new(close_to_close(before, after)).ok();
    let mut periods: Vec<Period> = closes
        .windows(2)
        .filter(|pair| adjacent(calendar, pair[0].0, pair[1].0))
        .filter_map(|pair| {
            let ((_, before), (session, after)) = (&pair[0], &pair[1]);
            let market_return = simple(*before.get(market)?, *after.get(market)?)?;
            let returns = after
                .iter()
                .filter(|(symbol, _)| **symbol != market)
                .filter_map(|(symbol, close)| {
                    simple(*before.get(symbol)?, *close).map(|value| ((*symbol).clone(), value))
                })
                .collect();
            Some(Period::new(session.regular_close(), market_return, returns))
        })
        .collect();
    let excess = periods.len().saturating_sub(lookback.periods());
    periods.drain(..excess);
    periods
}

/// The instant a covariance fitted at boot on `today` is fitted as of: one second past the previous session's close,
/// so every period through yesterday is read and none stamped at today's close can be.
pub fn fit_as_of(yesterday: SessionDate) -> DateTime<Utc> {
    yesterday.regular_close() + TimeDelta::seconds(1)
}

/// The covariance a run prices its couplings with under the counts its playbook asked for, the null it cleared, or
/// why it prices none.
#[derive(Debug, Clone, PartialEq)]
pub enum CouplingsFit {
    /// The playbook declared couplings, so nothing was fitted.
    Declared,
    Priced {
        size: UniverseSize,
        window: FitWindow,
        model: Box<CovarianceModel>,
        null: NullReading,
    },
    Refused {
        size: UniverseSize,
        lookback: LookbackSessions,
        cause: CouplingsRefusal,
    },
}

impl CouplingsFit {
    /// The covariance of `periods` over `window`, as of its last close, with `market` priced as the market factor, kept
    /// only when the panel's share clears every rotation's, so the couplings measure co-movement and not noise.
    pub fn of(
        periods: &[Period],
        industries: &BTreeMap<Symbol, Industry>,
        market: &Symbol,
        window: &FitWindow,
        size: UniverseSize,
    ) -> Self {
        let (as_of, lookback) = (fit_as_of(window.through()), window.lookback());
        let placed = |symbol: &Symbol, _: DateTime<Utc>| industries.get(symbol).copied();
        let fitted = CovarianceModel::fit(periods, placed, as_of)
            .and_then(|model| NullReading::read(periods, placed, as_of).map(|null| (model, null)));
        match fitted {
            Err(cause) => Self::Refused {
                size,
                lookback,
                cause: CouplingsRefusal::Covariance { cause },
            },
            Ok((model, null)) => match null.clears() {
                Clearance::Cleared { .. } => Self::Priced {
                    size,
                    window: window.clone(),
                    model: Box::new(model.with_market(market.clone())),
                    null,
                },
                clearance @ Clearance::Uncleared { .. } => Self::Refused {
                    size,
                    lookback,
                    cause: CouplingsRefusal::Uncleared { clearance },
                },
            },
        }
    }

    /// This fit refused for `cause` when it priced, so the run prices nothing; a declared or refused fit is unchanged.
    pub fn refused(self, cause: CouplingsRefusal) -> Self {
        match self {
            Self::Priced { size, window, .. } => Self::Refused {
                size,
                lookback: window.lookback(),
                cause,
            },
            Self::Declared | Self::Refused { .. } => self,
        }
    }
}

/// Why a run prices no couplings and runs declared, with the cause or the values that refused.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case", tag = "refusal")]
pub enum CouplingsRefusal {
    #[error("the calendar holds no session before {today}")]
    NoPreviousSession { today: SessionDate },
    #[error(
        "the calendar holds {sessions} sessions through yesterday, fewer than the {} a lookback of {} reads",
        .lookback.periods() + 1,
        .lookback.periods()
    )]
    CalendarShort {
        sessions: usize,
        lookback: LookbackSessions,
    },
    #[error("the archive's daily bars were not read: {cause}")]
    BarsUnread { cause: IndexReadRefusal },
    #[error("no security details snapshot before {today}")]
    DetailsAbsent { today: SessionDate },
    /// The store's or the decoder's own text, untyped there.
    #[error("the security details were not read: {cause}")]
    DetailsUnread { cause: String },
    #[error("no filed industry codes snapshot")]
    FiledCodesAbsent,
    /// The store's or the decoder's own text, untyped there.
    #[error("the filed industry codes were not read: {cause}")]
    FiledCodesUnread { cause: String },
    /// The ranking's own text, since its refusal carries no serial form.
    #[error("the session's names were not ranked: {cause}")]
    Unranked { cause: String },
    #[error("the covariance was not fitted: {cause}")]
    Covariance { cause: CovarianceRefusal },
    #[error("the panel's explained share did not clear its rotations: {clearance:?}")]
    Uncleared { clearance: Clearance },
    /// The journal's own text: the record is the only durable copy of the model a run would price from.
    #[error("the fit was not journaled: {cause}")]
    Unjournaled { cause: String },
}

/// The couplings a run fitted at boot, journaled once with how long the fit took, so every decision's pricing traces
/// to it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CouplingsFitted {
    known_at: DateTime<Utc>,
    duration_milliseconds: u64,
    reading: CouplingsFitReading,
}

/// What the fit found: nothing asked, the factor model and its null, or why none.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "reading")]
pub enum CouplingsFitReading {
    Declared,
    Priced {
        size: UniverseSize,
        lookback: LookbackSessions,
        explained: ExplainedShare,
        clearance: Clearance,
        /// The loadings and the factors' covariance, from which a replay prices each decision's matrix exactly.
        model: Box<CovarianceModel>,
    },
    Refused {
        size: UniverseSize,
        lookback: LookbackSessions,
        cause: CouplingsRefusal,
    },
}

impl CouplingsFitted {
    /// The record of `fit`, finished at `known_at` after `duration`.
    pub fn new(known_at: DateTime<Utc>, duration: TimeDelta, fit: &CouplingsFit) -> Self {
        let reading = match fit {
            CouplingsFit::Declared => CouplingsFitReading::Declared,
            CouplingsFit::Priced {
                size,
                window,
                model,
                null,
            } => CouplingsFitReading::Priced {
                size: *size,
                lookback: window.lookback(),
                explained: null.explained(),
                clearance: null.clears(),
                model: model.clone(),
            },
            CouplingsFit::Refused {
                size,
                lookback,
                cause,
            } => CouplingsFitReading::Refused {
                size: *size,
                lookback: *lookback,
                cause: cause.clone(),
            },
        };
        Self {
            known_at,
            duration_milliseconds: u64::try_from(duration.num_milliseconds()).unwrap_or(0),
            reading,
        }
    }

    pub fn reading(&self) -> &CouplingsFitReading {
        &self.reading
    }
}

/// What a run prices each decision's couplings from: its boot fit and the index's Sharpe read beside it.
#[derive(Debug, Clone, PartialEq)]
pub struct CouplingsSource {
    fit: CouplingsFit,
    index_sharpe: Option<IndexSharpe>,
}

impl CouplingsSource {
    /// A run that prices no couplings.
    pub fn declared() -> Self {
        Self {
            fit: CouplingsFit::Declared,
            index_sharpe: None,
        }
    }

    /// `fit` priced at `index_sharpe`, `None` when the index's Sharpe was not read.
    pub fn new(fit: CouplingsFit, index_sharpe: Option<IndexSharpe>) -> Self {
        Self { fit, index_sharpe }
    }

    /// Which entries a roll among `names` offers the solve: jointly only when the fit prices every one of them at an
    /// index read no older than it, alone otherwise, since then the decision falls back to declared.
    pub fn clearing_for(&self, names: &BTreeSet<Symbol>) -> Clearing {
        match &self.fit {
            CouplingsFit::Priced { model, .. } => {
                let index = self
                    .index_sharpe
                    .map(|index_sharpe| index_sharpe.no_older_than(model.known_at()));
                let measured = names.iter().all(|name| model.priceable(name).is_ok());
                match (index, measured) {
                    (Some(Ok(_)), true) => Clearing::Jointly,
                    (Some(Ok(_)), false) | (Some(Err(_)) | None, true | false) => Clearing::Alone,
                }
            }
            CouplingsFit::Declared | CouplingsFit::Refused { .. } => Clearing::Alone,
        }
    }

    /// The couplings among `names` at a book worth `equity` under a `daily_loss` limit, forecast over `horizon`:
    /// declared when the run prices none, else the fit's covariance over them at the risk price the index's Sharpe
    /// derives and the band its error derives, or why that decision falls back to declared.
    pub fn price(
        &self,
        names: &BTreeSet<Symbol>,
        equity: Cash,
        daily_loss: DollarLimit,
        horizon: HorizonScale,
    ) -> CouplingsPriced {
        let model = match &self.fit {
            CouplingsFit::Priced { model, .. } => model,
            CouplingsFit::Declared | CouplingsFit::Refused { .. } => {
                return CouplingsPriced::Declared;
            }
        };
        let priced = || -> Result<(Couplings, CouplingsReading), PricingRefusal> {
            let names: Vec<Symbol> = names.iter().cloned().collect();
            let covariance = model
                .priced(&names)
                .map_err(|cause| PricingRefusal::Unpriced { cause })?;
            let index_sharpe = self
                .index_sharpe
                .ok_or(PricingRefusal::IndexUnread)?
                .no_older_than(model.known_at())
                .map_err(|cause| PricingRefusal::StaleIndex { cause })?;
            let risk_price = RiskPrice::derived(index_sharpe, equity)
                .map_err(|cause| PricingRefusal::RiskPrice { cause })?;
            let net = NetBand::derived(daily_loss, model.market_variance_error())
                .map_err(|cause| PricingRefusal::NetBand { cause })?;
            let reading = CouplingsReading::Priced {
                names,
                index_sharpe,
                equity,
                horizon,
                net: net.width(),
            };
            let couplings = Couplings::Priced {
                covariance,
                risk_price,
                horizon,
                net,
            };
            Ok((couplings, reading))
        };
        match priced() {
            Ok((couplings, reading)) => CouplingsPriced::Priced { couplings, reading },
            Err(cause) => CouplingsPriced::Fallback { cause },
        }
    }

    /// The market exposure of the solve's `ground` state and the `licensed` target, each name marked at `price`, the
    /// close the solve priced it at; read from the boot fit whether or not this decision's couplings were priced.
    pub fn net_exposure(
        &self,
        ground: &Target,
        licensed: &Target,
        price: impl Fn(&Symbol) -> Option<Price>,
    ) -> NetExposure {
        match &self.fit {
            CouplingsFit::Priced { model, .. } => NetExposure::Read {
                ground: MarketExposure::of(model, ground, &price),
                licensed: MarketExposure::of(model, licensed, &price),
            },
            CouplingsFit::Declared | CouplingsFit::Refused { .. } => NetExposure::Unpriced,
        }
    }
}

/// A solved decision's net exposure to the market under the boot fit's market loadings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "exposure")]
pub enum NetExposure {
    /// The run fitted no covariance, so no name carries a market loading.
    Unpriced,
    /// Both targets read under the fit's loadings.
    Read {
        /// The exposure of the target the solve reached before its delta was licensed.
        ground: MarketExposure,
        /// The exposure of the target the decision may trade to.
        licensed: MarketExposure,
    },
}

/// A target's market exposure: each covered name's signed worth times its market loading in millionths, rounded per
/// name to whole units and summed, beside every held name it could not cover.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketExposure {
    /// The loading-weighted worth, positive when the target is net long the market.
    net: Cash,
    /// Each held name left out of `net`, with why.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    uncovered: BTreeMap<Symbol, Uncovered>,
}

/// Millionths of a loading, the fixed point a worth is weighted at.
const LOADING_SCALE: i128 = 1_000_000;

impl MarketExposure {
    fn of(
        model: &CovarianceModel,
        target: &Target,
        price: &impl Fn(&Symbol) -> Option<Price>,
    ) -> Self {
        let mut exposure = Self::default();
        for (symbol, holding) in target.holdings() {
            let worth = match price(symbol) {
                Some(price) => holding.position().worth(price),
                None => {
                    exposure
                        .uncovered
                        .insert(symbol.clone(), Uncovered::Unquoted);
                    continue;
                }
            };
            let uncovered = match model.market_loading(symbol) {
                Ok(loading) => match weighted(worth, loading) {
                    Ok(weighted) => {
                        exposure.net = exposure.net.combine(weighted);
                        continue;
                    }
                    Err(uncovered) => uncovered,
                },
                Err(cause) => Uncovered::Unloaded { worth, cause },
            };
            exposure.uncovered.insert(symbol.clone(), uncovered);
        }
        exposure
    }

    /// The loading-weighted worth, positive when the target is net long the market.
    pub fn net(&self) -> Cash {
        self.net
    }

    /// Each held name left out of `net`, with why.
    pub fn uncovered(&self) -> &BTreeMap<Symbol, Uncovered> {
        &self.uncovered
    }
}

/// `worth` weighted by `loading` at millionths, rounded half away from zero, or why it cannot be.
fn weighted(worth: Cash, loading: f64) -> Result<Cash, Uncovered> {
    if !loading.is_finite() {
        return Err(Uncovered::NotFinite {
            worth,
            loading: loading.to_string(),
        });
    }
    let out_of_range = || Uncovered::OutOfRange {
        worth,
        loading: loading.to_string(),
    };
    let scaled = (loading * LOADING_SCALE as f64).round();
    if scaled.abs() >= i64::MAX as f64 {
        return Err(out_of_range());
    }
    let product = worth
        .units()
        .checked_mul(scaled as i128)
        .ok_or_else(out_of_range)?;
    let (quotient, remainder) = (product / LOADING_SCALE, product % LOADING_SCALE);
    let rounded = match 2 * remainder.abs() >= LOADING_SCALE {
        true => quotient + product.signum(),
        false => quotient,
    };
    Ok(Cash::from_units(rounded))
}

/// Why a held name's worth is outside a target's market exposure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "uncovered")]
pub enum Uncovered {
    /// The covariance gives the name no loading; its signed worth is what the exposure leaves out.
    Unloaded {
        worth: Cash,
        /// Why the covariance has no loading for the name.
        cause: CovarianceAbsence,
    },
    /// The name's loading is not a finite number, spelled as the fit stored it since JSON holds no such number.
    NotFinite { worth: Cash, loading: String },
    /// The name's loading weights its worth past the integer range, spelled as the fit stored it.
    OutOfRange { worth: Cash, loading: String },
    /// The name had no close to mark it at, so its worth was not read.
    Unquoted,
}

/// One decision's couplings: declared, priced with what they were priced at, or declared for why pricing fell back.
#[derive(Debug, Clone, PartialEq)]
pub enum CouplingsPriced {
    Declared,
    Priced {
        couplings: Couplings,
        reading: CouplingsReading,
    },
    Fallback {
        cause: PricingRefusal,
    },
}

impl CouplingsPriced {
    /// The couplings the decision's energy reads, declared on a fallback.
    pub fn couplings(&self) -> Couplings {
        match self {
            Self::Declared | Self::Fallback { .. } => Couplings::Declared,
            Self::Priced { couplings, .. } => couplings.clone(),
        }
    }

    /// What the decision's record journals of its couplings.
    pub fn reading(&self) -> CouplingsReading {
        match self {
            Self::Declared => CouplingsReading::Declared,
            Self::Priced { reading, .. } => reading.clone(),
            Self::Fallback { cause } => CouplingsReading::Fallback {
                cause: cause.clone(),
            },
        }
    }
}

/// A decision's couplings as journaled: the names priced and the inputs their risk price, horizon and band derive
/// from, so a replay at the record's commit rebuilds the energy from them and the run's fit, or why the decision fell
/// back to declared.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "couplings")]
pub enum CouplingsReading {
    #[default]
    Declared,
    Priced {
        names: Vec<Symbol>,
        index_sharpe: SharpeHundredths,
        equity: Cash,
        horizon: HorizonScale,
        net: NetWidth,
    },
    Fallback {
        cause: PricingRefusal,
    },
}

/// Why one decision's couplings fell back to declared, with the cause that refused them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case", tag = "refusal")]
pub enum PricingRefusal {
    #[error("a name was not priced: {cause}")]
    Unpriced { cause: CovarianceAbsence },
    #[error("the index's Sharpe was not read at boot")]
    IndexUnread,
    #[error("{cause}")]
    StaleIndex { cause: StaleIndex },
    #[error("no risk price was derived: {cause}")]
    #[serde(rename = "temperature")]
    RiskPrice { cause: RiskPriceRefusal },
    #[error("no net band was derived: {cause}")]
    NetBand { cause: NetBandRefusal },
}

#[cfg(test)]
pub(crate) mod fixtures {
    use chrono::{Datelike, NaiveDate, NaiveTime};

    use super::*;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::record::BarInterval;
    use crate::common::market::trade_bars::{OpenClose, TradeSums};
    use crate::common::market::{DollarVolume, Shares, StampedPrice, TradeCount};
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;

    pub fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// Weekdays from Monday 2026-01-05, so consecutive offsets are consecutive trading days.
    pub fn session(offset: u64) -> SessionDate {
        let start = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
        let weeks = offset / 5;
        SessionDate::from_date(start + chrono::Days::new(weeks * 7 + offset % 5))
    }

    /// A calendar of the first `sessions` weekday sessions from 2026-01-05.
    pub fn calendar(sessions: u64) -> TradingCalendar {
        let (open, close) = (
            NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        TradingCalendar::new(
            (0..sessions)
                .map(|offset| TradingSession::new(session(offset), open, close).unwrap())
                .collect(),
            SessionRange::new(session(0), session(sessions - 1)).unwrap(),
        )
        .unwrap()
    }

    /// A daily bar of `symbol` on `on`, closing at `close_dollars`.
    pub fn daily_bar(symbol: &Symbol, on: SessionDate, close_dollars: f64) -> TradeBar {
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

    /// A deterministic sequence in [-1, 1] mixed by splitmix64, so two seeds do not move together.
    fn noise(seed: u64, index: u64) -> f64 {
        let mut mixed = (seed << 32 | index).wrapping_add(0x9E37_79B9_7F4A_7C15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        (mixed >> 11) as f64 / (1_u64 << 53) as f64 * 2.0 - 1.0
    }

    /// A one-factor panel over `sessions` sessions from session 0: each of `names` on the market at `beta` with its own
    /// noise, all in one industry.
    pub fn co_moving(
        names: &[&str],
        sessions: u64,
        beta: f64,
    ) -> (Vec<Period>, BTreeMap<Symbol, Industry>) {
        let periods = (0..sessions)
            .map(|index| {
                let market = 0.01 * noise(1, index);
                let returns = names
                    .iter()
                    .enumerate()
                    .map(|(position, name)| {
                        let own = 0.01 * noise(10 + position as u64, index);
                        (
                            symbol(name),
                            SimpleReturn::new(beta * market + own).unwrap(),
                        )
                    })
                    .collect();
                Period::new(
                    session(index).regular_close(),
                    SimpleReturn::new(market).unwrap(),
                    returns,
                )
            })
            .collect();
        let industries = names
            .iter()
            .map(|name| (symbol(name), Industry::Energy))
            .collect();
        (periods, industries)
    }

    /// The window of `lookback` weekday sessions through `through`, from a calendar of weekdays running back from the
    /// one after it, so the window is held whatever session it ends on.
    pub fn window_through(through: SessionDate, lookback: LookbackSessions) -> FitWindow {
        let weekday = |date: NaiveDate| {
            !matches!(date.weekday(), chrono::Weekday::Sat | chrono::Weekday::Sun)
        };
        let mut dates: Vec<NaiveDate> =
            std::iter::successors(Some(through.date()), |date| date.pred_opt())
                .filter(|date| weekday(*date))
                .take(lookback.periods() + 1)
                .collect();
        dates.reverse();
        let today = std::iter::successors(through.date().succ_opt(), |date| date.succ_opt())
            .find(|date| weekday(*date))
            .unwrap();
        dates.push(today);
        let (open, close) = (
            NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        let sessions: Vec<SessionDate> = dates.into_iter().map(SessionDate::from_date).collect();
        let calendar = TradingCalendar::new(
            sessions
                .iter()
                .map(|session| TradingSession::new(*session, open, close).unwrap())
                .collect(),
            SessionRange::new(sessions[0], *sessions.last().unwrap()).unwrap(),
        )
        .unwrap();
        FitWindow::of(&calendar, *sessions.last().unwrap(), lookback).unwrap()
    }

    /// The fit of `periods` through `through`'s close with SPY as the market, under a size of ten and their count's
    /// lookback.
    pub fn fitted(
        periods: &[Period],
        industries: &BTreeMap<Symbol, Industry>,
        through: SessionDate,
    ) -> CouplingsFit {
        let lookback =
            LookbackSessions::try_from(u16::try_from(periods.len().max(3)).unwrap()).unwrap();
        CouplingsFit::of(
            periods,
            industries,
            &symbol("SPY"),
            &window_through(through, lookback),
            UniverseSize::try_from(10).unwrap(),
        )
    }

    /// A source fitted over `names` co-moving through session 39's close, with SPY as the market and the index read at
    /// `hundredths` through the same close.
    pub fn priced_source(names: &[&str], hundredths: i64) -> CouplingsSource {
        let (periods, industries) = co_moving(names, 40, 1.0);
        let fit = fitted(&periods, &industries, session(39));
        assert!(matches!(fit, CouplingsFit::Priced { .. }), "{fit:?}");
        CouplingsSource::new(
            fit,
            Some(IndexSharpe::of(
                SharpeHundredths::new(hundredths),
                session(39),
            )),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{calendar, co_moving, daily_bar, fitted, priced_source, session, symbol};
    use super::*;
    use crate::common::covariance::{Unmeasured, VarianceError};
    use crate::common::laboratory::series::Series;
    use crate::common::laboratory::sharpe::index_returns;
    use crate::common::market::Shares;
    use crate::common::performance::{IndexSharpeReading, index_sharpe};

    /// The eight lettered names `co_moving` panels are built over.
    const LETTERED: [&str; 8] = ["NA", "NB", "NC", "ND", "NE", "NF", "NG", "NH"];

    /// A name's close on a session, `None` leaving it out of the session's partition.
    type Close<'a> = (&'a str, Option<f64>);

    /// Each session's partition of the given closes, a `None` leaving that name out of it.
    fn partitions(closes: &[(u64, &[Close])]) -> BTreeMap<SessionDate, Partition<TradeBar>> {
        closes
            .iter()
            .map(|(offset, row)| {
                let bars = row
                    .iter()
                    .filter_map(|(raw, close)| {
                        close.map(|close| daily_bar(&symbol(raw), session(*offset), close))
                    })
                    .collect::<Vec<_>>();
                (session(*offset), Partition::try_from(bars).unwrap())
            })
            .collect()
    }

    fn lookback(periods: u16) -> LookbackSessions {
        LookbackSessions::try_from(periods).unwrap()
    }

    #[test]
    fn test_a_couplings_count_below_its_least_is_refused_with_the_count() {
        assert_eq!(
            (UniverseSize::try_from(1), UniverseSize::try_from(0)),
            (
                Err(CouplingsRuleRefusal::TooFewNames { size: 1 }),
                Err(CouplingsRuleRefusal::TooFewNames { size: 0 })
            )
        );
        assert_eq!(
            LookbackSessions::try_from(2),
            Err(CouplingsRuleRefusal::TooShortLookback { lookback: 2 })
        );
        assert_eq!(
            (
                UniverseSize::try_from(2).map(UniverseSize::names),
                LookbackSessions::try_from(3).map(LookbackSessions::periods)
            ),
            (Ok(2), Ok(3))
        );
    }

    /// The two largest names, every held name and every universe name beyond them, a universe name ranked past the
    /// size among them.
    #[test]
    fn test_a_panel_is_the_largest_names_and_every_held_and_universe_name() {
        let ranked = [symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD")];
        let held = BTreeSet::from([symbol("DDD"), symbol("ZZZ"), symbol("AAA")]);
        let universe = BTreeSet::from([symbol("CCC"), symbol("UUU")]);
        assert_eq!(
            panel(
                &ranked,
                UniverseSize::try_from(2).unwrap(),
                &held,
                &universe
            ),
            BTreeSet::from([
                symbol("AAA"),
                symbol("BBB"),
                symbol("CCC"),
                symbol("DDD"),
                symbol("UUU"),
                symbol("ZZZ")
            ])
        );
    }

    /// Session 2 lacks AAA and session 4 lacks its partition, so the market's returns are read exactly where the
    /// index's are, AAA's only where it closed both days, and nothing reads across the missing session.
    #[test]
    fn test_a_period_s_market_return_is_the_index_s_for_its_session() {
        let bars = partitions(&[
            (0, &[("SPY", Some(400.0)), ("AAA", Some(10.0))]),
            (1, &[("SPY", Some(404.0)), ("AAA", Some(10.5))]),
            (2, &[("SPY", Some(402.0)), ("AAA", None)]),
            (3, &[("SPY", Some(406.02)), ("AAA", Some(11.0))]),
            (5, &[("SPY", Some(410.0)), ("AAA", Some(11.0))]),
            (6, &[("SPY", Some(405.9)), ("AAA", Some(12.1))]),
        ]);
        let calendar = calendar(7);
        let spy = symbol("SPY");
        let read = periods(
            &bars,
            &BTreeSet::from([symbol("AAA")]),
            &spy,
            &calendar,
            lookback(10),
        );
        let index: BTreeMap<DateTime<Utc>, f64> = index_returns(&bars, &spy, &calendar)
            .unwrap()
            .readings()
            .iter()
            .filter_map(|(session, reading)| reading.map(|value| (session.regular_close(), value)))
            .collect();
        let markets: BTreeMap<DateTime<Utc>, f64> = read
            .iter()
            .map(|period| (period.known_at(), period.market().get()))
            .collect();
        assert_eq!(
            markets.keys().copied().collect::<Vec<_>>(),
            [1, 2, 3, 6].map(|offset| session(offset).regular_close())
        );
        assert_eq!(markets, index);
        let names: Vec<usize> = read.iter().map(|period| period.returns().len()).collect();
        assert_eq!(names, vec![1, 0, 0, 1]);
        assert!((read[3].returns()[&symbol("AAA")].get() - 0.1).abs() < 1e-12);
    }

    #[test]
    fn test_periods_keep_the_last_lookback() {
        let rows: Vec<[Close; 1]> = (0..6)
            .map(|offset| [("SPY", Some(100.0 + offset as f64))])
            .collect();
        let bars = partitions(
            &rows
                .iter()
                .enumerate()
                .map(|(offset, row)| (offset as u64, &row[..]))
                .collect::<Vec<_>>(),
        );
        let read = periods(
            &bars,
            &BTreeSet::new(),
            &symbol("SPY"),
            &calendar(6),
            lookback(3),
        );
        assert_eq!(
            read.iter().map(Period::known_at).collect::<Vec<_>>(),
            [3, 4, 5].map(|offset| session(offset).regular_close())
        );
    }

    /// Fitted on the morning of session 5, the period stamped at session 5's close is not read: an outlier there leaves
    /// the fit exactly the fit over sessions 0 to 4, known at session 4's close.
    #[test]
    fn test_a_covariance_fitted_at_boot_never_reads_today_s_close() {
        let as_of = fit_as_of(session(4));
        assert!(session(4).regular_close() < as_of);
        assert!(as_of < session(5).regular_close());
        let periods: Vec<Period> = (0..6)
            .map(|offset| {
                let market = if offset % 2 == 0 { 0.01 } else { -0.01 };
                let wobble = match offset {
                    5 => 0.9,
                    _ => 0.001 * offset as f64,
                };
                Period::new(
                    session(offset).regular_close(),
                    SimpleReturn::new(market).unwrap(),
                    BTreeMap::from([(symbol("AAA"), SimpleReturn::new(market + wobble).unwrap())]),
                )
            })
            .collect();
        let energy = |_: &Symbol, _: DateTime<Utc>| Some(Industry::Energy);
        let model = CovarianceModel::fit(&periods, energy, as_of).unwrap();
        assert_eq!(model.known_at(), session(4).regular_close());
        assert_eq!(model.periods(), 5);
        assert_eq!(
            model,
            CovarianceModel::fit(&periods[..5], energy, as_of).unwrap()
        );
    }

    #[test]
    fn test_a_co_moving_panel_is_priced_and_noise_is_refused_with_its_clearance() {
        let through = session(40);
        let (moving, industries) = co_moving(&LETTERED, 40, 1.0);
        assert!(matches!(
            fitted(&moving, &industries, through),
            CouplingsFit::Priced { .. }
        ));
        let (noise, industries) = co_moving(&LETTERED, 40, 0.0);
        assert!(matches!(
            fitted(&noise, &industries, through),
            CouplingsFit::Refused {
                cause: CouplingsRefusal::Uncleared {
                    clearance: Clearance::Uncleared { .. }
                },
                ..
            }
        ));
        assert_eq!(
            fitted(&moving[..2], &industries, through),
            CouplingsFit::Refused {
                size: UniverseSize::try_from(10).unwrap(),
                lookback: lookback(3),
                cause: CouplingsRefusal::Covariance {
                    cause: CovarianceRefusal::TooFewPeriods { periods: 2 }
                }
            }
        );
    }

    /// A name whose series jumps by its own price on one session, beside one healthy peer in its industry, is refused
    /// by the guard, and the record journals it with the share that refused it beside the nine names the fit kept,
    /// over all forty periods through session 39's close.
    #[test]
    fn test_the_guard_s_refusals_ride_on_the_fit_s_record() {
        let through = session(40);
        let (mut moving, mut industries) = co_moving(&LETTERED, 40, 1.0);
        for (index, period) in moving.iter_mut().enumerate() {
            let mut returns = period.returns().clone();
            let market = period.market().get();
            let wobble = 0.004 * ((index * 7 % 11) as f64 / 5.0 - 1.0);
            let jump = if index == 20 { 1.0 } else { 0.0 };
            returns.insert(symbol("YYY"), SimpleReturn::new(market - wobble).unwrap());
            returns.insert(
                symbol("ZZZ"),
                SimpleReturn::new(market + wobble + jump).unwrap(),
            );
            *period = Period::new(period.known_at(), period.market(), returns);
        }
        industries.insert(symbol("YYY"), Industry::Finance);
        industries.insert(symbol("ZZZ"), Industry::Finance);
        let fit = fitted(&moving, &industries, through);
        let record = CouplingsFitted::new(through.regular_close(), TimeDelta::zero(), &fit);
        let CouplingsFitReading::Priced { model, .. } = record.reading() else {
            panic!("{record:?}");
        };
        let unmeasured = model.unmeasured();
        assert_eq!(unmeasured.keys().collect::<Vec<_>>(), [&symbol("ZZZ")]);
        assert!(
            matches!(
                unmeasured[&symbol("ZZZ")],
                Unmeasured::Unexplained { explained } if explained.millionths() < -1_000_000
            ),
            "{unmeasured:?}"
        );
        assert_eq!(
            model.measured().map(Symbol::as_str).collect::<Vec<_>>(),
            ["NA", "NB", "NC", "ND", "NE", "NF", "NG", "NH", "YYY"]
        );
        assert_eq!(model.periods(), 40);
        assert_eq!(model.known_at(), session(39).regular_close());
    }

    /// A priced, a declared and a refused fit each round-trip through the journal, the duration in whole milliseconds.
    #[test]
    fn test_a_couplings_fitted_record_round_trips() {
        let through = session(40);
        let (moving, industries) = co_moving(&LETTERED, 40, 1.0);
        let fit = fitted(&moving, &industries, through);
        let refused = fit
            .clone()
            .refused(CouplingsRefusal::DetailsAbsent { today: session(41) });
        for fit in [fit, CouplingsFit::Declared, refused] {
            let record = CouplingsFitted::new(
                through.regular_close(),
                TimeDelta::milliseconds(1_234),
                &fit,
            );
            let journaled = serde_json::to_string(&record).unwrap();
            assert!(
                journaled.contains(r#""duration_milliseconds":1234"#),
                "{journaled}"
            );
            assert_eq!(
                serde_json::from_str::<CouplingsFitted>(&journaled).unwrap(),
                record,
                "{journaled}"
            );
        }
    }

    /// A priced fit whose record went unjournaled is refused with the journal's cause under its own counts, while a
    /// declared fit stays declared and a refused one keeps its first cause.
    #[test]
    fn test_a_fit_refused_after_pricing_keeps_its_counts() {
        let (moving, industries) = co_moving(&LETTERED, 40, 1.0);
        let unjournaled = || CouplingsRefusal::Unjournaled {
            cause: "disk full".to_string(),
        };
        assert_eq!(
            fitted(&moving, &industries, session(40)).refused(unjournaled()),
            CouplingsFit::Refused {
                size: UniverseSize::try_from(10).unwrap(),
                lookback: lookback(40),
                cause: unjournaled(),
            }
        );
        assert_eq!(
            CouplingsFit::Declared.refused(unjournaled()),
            CouplingsFit::Declared
        );
        let first = CouplingsFit::Refused {
            size: UniverseSize::try_from(10).unwrap(),
            lookback: lookback(40),
            cause: CouplingsRefusal::FiledCodesAbsent,
        };
        assert_eq!(first.clone().refused(unjournaled()), first);
    }

    fn dollars(value: i64) -> Cash {
        Cash::from_units(i128::from(value) * crate::common::book::CASH_PER_DOLLAR)
    }

    fn limit(value: i64) -> DollarLimit {
        DollarLimit::new(dollars(value)).unwrap()
    }

    fn model_of(source: &CouplingsSource) -> &CovarianceModel {
        match &source.fit {
            CouplingsFit::Priced { model, .. } => model,
            CouplingsFit::Declared | CouplingsFit::Refused { .. } => panic!("{source:?}"),
        }
    }

    #[test]
    fn test_a_decision_prices_its_names_at_the_index_s_risk_price_and_the_fit_s_band() {
        let source = priced_source(&LETTERED, 150);
        let names = BTreeSet::from([symbol("NA"), symbol("NC")]);
        let two_minutes = HorizonScale::try_from(120).unwrap();
        let priced = source.price(&names, dollars(20_000), limit(400), two_minutes);
        let CouplingsPriced::Priced { couplings, reading } = &priced else {
            panic!("{priced:?}");
        };
        let Couplings::Priced {
            covariance,
            risk_price,
            horizon,
            ..
        } = couplings
        else {
            panic!("{couplings:?}");
        };
        assert_eq!(covariance.symbols(), &[symbol("NA"), symbol("NC")]);
        // Target 350 hundredths: 350^2 x 100 over 2 x 252 x 800 x 20,000 dollars' millionths, reduced, on the day.
        assert_eq!(
            (risk_price.numerator(), risk_price.denominator()),
            (7, 4_608_000_000)
        );
        assert_eq!(*horizon, two_minutes);
        assert_eq!(
            reading,
            &CouplingsReading::Priced {
                names: vec![symbol("NA"), symbol("NC")],
                index_sharpe: SharpeHundredths::new(150),
                equity: dollars(20_000),
                horizon: two_minutes,
                // A $400 daily loss under the fit's error of 6,473,623 squared millionths, on the day.
                net: NetWidth::Bound(limit(157_212)),
            }
        );
        assert_eq!(priced.couplings(), couplings.clone());
        assert_eq!(
            model_of(&source).market_variance_error(),
            VarianceError::from_squared_millionths(6_473_623)
        );
    }

    /// A book holding SPY beside NA prices SPY as the market: its variance the factors' market variance and its
    /// covariance with NA through NA's exposures.
    #[test]
    fn test_a_decision_holding_the_index_prices_it_as_the_market() {
        let source = priced_source(&LETTERED, 150);
        let names = BTreeSet::from([symbol("NA"), symbol("SPY")]);
        let priced = source.price(&names, dollars(20_000), limit(400), HorizonScale::day());
        let CouplingsPriced::Priced {
            couplings: Couplings::Priced { covariance, .. },
            ..
        } = &priced
        else {
            panic!("{priced:?}");
        };
        assert_eq!(covariance.symbols(), &[symbol("NA"), symbol("SPY")]);
        assert_eq!(
            (
                covariance.entry(0, 0),
                covariance.entry(0, 1),
                covariance.entry(1, 1)
            ),
            (62_472_509, 25_776_075, 28_586_747)
        );
    }

    /// A daily loss under a dollar leaves no whole dollar of net, so the decision falls back with the band's refusal;
    /// the largest loss limit leaves the band past every limit, so it vanishes and only the gross limit binds.
    #[test]
    fn test_a_band_refused_falls_back_and_one_past_every_limit_vanishes() {
        let source = priced_source(&LETTERED, 150);
        let names = BTreeSet::from([symbol("NA")]);
        let cents = DollarLimit::new(Cash::from_units(500_000_000_000)).unwrap();
        assert!(matches!(
            source
                .price(&names, dollars(20_000), cents, HorizonScale::day())
                .reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::NetBand { .. }
            }
        ));
        let largest = DollarLimit::new(Cash::from_units(i128::MAX / 100_000_000)).unwrap();
        assert!(matches!(
            source
                .price(&names, dollars(20_000), largest, HorizonScale::day())
                .reading(),
            CouplingsReading::Priced {
                net: NetWidth::Vanished,
                ..
            }
        ));
    }

    /// An index below cash prices risk as cash's Sharpe would, the bar the gate holds, rather than sizing the book
    /// larger as the index falls, and journals the index's own Sharpe as read.
    #[test]
    fn test_an_index_below_cash_prices_risk_at_cash_s_sharpe() {
        let names = BTreeSet::from([symbol("NA"), symbol("NC")]);
        let priced = |hundredths| {
            let CouplingsPriced::Priced { couplings, reading } = priced_source(
                &LETTERED, hundredths,
            )
            .price(&names, dollars(20_000), limit(400), HorizonScale::day()) else {
                panic!("{hundredths} was not priced");
            };
            let Couplings::Priced { risk_price, .. } = couplings else {
                panic!("{couplings:?}");
            };
            (risk_price, reading)
        };
        let (falling, reading) = priced(-300);
        // Target 200 hundredths: 200^2 x 100 over 2 x 252 x 800 x 20,000 dollars' millionths, reduced.
        assert_eq!(
            (falling.numerator(), falling.denominator()),
            (1, 2_016_000_000)
        );
        assert_eq!(falling, priced(0).0);
        assert!(matches!(
            reading,
            CouplingsReading::Priced { index_sharpe, .. } if index_sharpe == SharpeHundredths::new(-300)
        ));
    }

    #[test]
    fn test_a_decision_falls_back_to_declared_with_its_cause() {
        let day = HorizonScale::day();
        let names = BTreeSet::from([symbol("NA"), symbol("ZZZ")]);
        let source = priced_source(&LETTERED, 150);
        let unseen = source.price(&names, dollars(20_000), limit(400), day);
        assert_eq!(
            unseen.reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::Unpriced {
                    cause: CovarianceAbsence::Unseen {
                        symbol: symbol("ZZZ")
                    }
                }
            }
        );
        assert_eq!(unseen.couplings(), Couplings::Declared);
        let names = BTreeSet::from([symbol("NA")]);
        let unread = CouplingsSource::new(source.fit.clone(), None);
        assert_eq!(
            unread
                .price(&names, dollars(20_000), limit(400), day)
                .reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::IndexUnread
            }
        );
        let stale = CouplingsSource::new(
            source.fit.clone(),
            Some(IndexSharpe::of(SharpeHundredths::new(150), session(38))),
        );
        let covariance = session(39).regular_close().to_string();
        assert!(matches!(
            stale.price(&names, dollars(20_000), limit(400), day).reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::StaleIndex { cause }
            } if cause.to_string().contains(&covariance)
        ));
        assert!(matches!(
            source.price(&names, dollars(-1), limit(400), day).reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::RiskPrice { .. }
            }
        ));
        assert_eq!(
            CouplingsSource::declared().price(&names, dollars(20_000), limit(400), day),
            CouplingsPriced::Declared
        );
    }

    /// A fallback for want of a risk price journals under the stored tag `temperature`, and a reading journaled
    /// under it reads back.
    #[test]
    fn test_a_risk_price_refusal_keeps_its_journaled_tag() {
        let journaled = r#"{"couplings":"fallback","cause":{"refusal":"temperature","cause":{"target_not_positive":{"hundredths":0}}}}"#;
        let reading = CouplingsReading::Fallback {
            cause: PricingRefusal::RiskPrice {
                cause: RiskPriceRefusal::TargetNotPositive { hundredths: 0 },
            },
        };
        assert_eq!(serde_json::to_string(&reading).unwrap(), journaled);
        assert_eq!(
            serde_json::from_str::<CouplingsReading>(journaled).unwrap(),
            reading
        );
    }

    /// A roll is offered jointly only when the fit prices every name it touches, the market's own among them, at an
    /// index read no older than the fit; a stale or unread index, an unseen name, or no fit leaves it alone.
    #[test]
    fn test_a_roll_is_cleared_jointly_only_when_every_name_is_priceable() {
        let source = priced_source(&LETTERED, 150);
        let measured = BTreeSet::from([symbol("NA"), symbol("NB"), symbol("SPY")]);
        let unseen = BTreeSet::from([symbol("NA"), symbol("ZZZ")]);
        let stale = CouplingsSource::new(
            source.fit.clone(),
            Some(IndexSharpe::of(SharpeHundredths::new(150), session(38))),
        );
        let unread = CouplingsSource::new(source.fit.clone(), None);
        let refused = CouplingsSource::new(
            source
                .fit
                .clone()
                .refused(CouplingsRefusal::FiledCodesAbsent),
            None,
        );
        assert_eq!(
            [
                source.clearing_for(&measured),
                source.clearing_for(&BTreeSet::new()),
                source.clearing_for(&unseen),
                stale.clearing_for(&measured),
                unread.clearing_for(&measured),
                refused.clearing_for(&measured),
                CouplingsSource::declared().clearing_for(&measured),
            ],
            [
                Clearing::Jointly,
                Clearing::Jointly,
                Clearing::Alone,
                Clearing::Alone,
                Clearing::Alone,
                Clearing::Alone,
                Clearing::Alone,
            ]
        );
    }

    /// The index read at boot over a window ending three sessions before the fit's last period is read through
    /// yesterday's close, so it prices at its own Sharpe rather than reading stale against the covariance.
    #[test]
    fn test_an_index_read_through_yesterday_prices_over_an_older_window() {
        let (periods, industries) = co_moving(&LETTERED, 70, 1.0);
        let fit = fitted(&periods, &industries, session(69));
        let index = Series::new((0..=66).map(|offset| {
            let reading = match offset % 2 {
                0 => 0.003,
                _ => -0.001,
            };
            (session(offset), Some(reading))
        }))
        .unwrap();
        let rates = Series::new((0..=66).map(|offset| (session(offset), Some(0.0)))).unwrap();
        let reading = index_sharpe(&index, &rates, session(69));
        let IndexSharpeReading::Read(read) = reading else {
            panic!("{reading:?}");
        };
        let source = CouplingsSource::new(fit, Some(read));
        assert_eq!(
            source
                .price(
                    &BTreeSet::from([symbol("NA")]),
                    dollars(20_000),
                    limit(400),
                    HorizonScale::day()
                )
                .reading(),
            CouplingsReading::Priced {
                names: vec![symbol("NA")],
                index_sharpe: SharpeHundredths::new(811),
                equity: dollars(20_000),
                horizon: HorizonScale::day(),
                net: NetWidth::Bound(limit(181_885)),
            }
        );
    }

    proptest::proptest! {
        /// However many sessions a fit is as of, it is known at that session's close and is exactly the fit over the
        /// periods through it, so it reads none known after.
        #[test]
        fn test_a_fit_as_of_a_session_reads_nothing_after_it(through in 4_u64..30) {
            let (periods, industries) = co_moving(&["NA", "NB", "NC", "ND"], 30, 1.0);
            let placed = |symbol: &Symbol, _: DateTime<Utc>| industries.get(symbol).copied();
            let as_of = fit_as_of(session(through));
            let model = CovarianceModel::fit(&periods, placed, as_of).unwrap();
            proptest::prop_assert_eq!(model.known_at(), session(through).regular_close());
            let through = usize::try_from(through).unwrap();
            proptest::prop_assert_eq!(
                model,
                CovarianceModel::fit(&periods[..=through], placed, as_of).unwrap()
            );
        }

        /// A covariance scaled up by the day's share of a horizon dividing it, priced at the risk price over that
        /// horizon, solves exactly as the day's covariance at the day's risk price at any pull, so scaling the
        /// risk price to a horizon is scaling the covariance to it.
        #[test]
        fn property_a_risk_price_over_a_horizon_is_the_covariance_over_it(
            index in 0_usize..15,
            pull in 1_000_i64..5_000_000,
        ) {
            let seconds = [1_u32, 2, 3, 5, 8, 13, 20, 36, 60, 90, 120, 600, 1_800, 7_800, 23_400][index];
            let factor = i64::from(23_400 / seconds);
            let source = priced_source(&LETTERED, 150);
            let names = BTreeSet::from([symbol("NA"), symbol("NB")]);
            let day = source.price(&names, dollars(20_000), limit(400), HorizonScale::day()).couplings();
            let Couplings::Priced { covariance, risk_price, net, .. } = day.clone() else {
                panic!("{day:?}");
            };
            let entries = (0..2)
                .flat_map(|row| (0..2).map(move |column| (row, column)))
                .map(|(row, column)| covariance.entry(row, column) * factor)
                .collect();
            let scaled = Couplings::Priced {
                covariance: crate::common::covariance::Covariance::new(covariance.symbols().to_vec(), entries)
                    .unwrap(),
                risk_price,
                horizon: HorizonScale::try_from(seconds).unwrap(),
                net,
            };
            proptest::prop_assert_eq!(solved_hedge(scaled, pull), solved_hedge(day, pull));
        }
    }

    /// The target a solve of NA wanted at 100 shares and NB short 100, each pulled `pull` millionths a share, lands on
    /// under `couplings`.
    fn solved_hedge(couplings: Couplings, pull: i64) -> crate::common::strategy::Target {
        use crate::common::book::Book;
        use crate::common::energy::{Energy, Term};
        use crate::common::market::Shares;
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::strategy::Holding;
        use crate::common::time::calendar::SessionPhase;

        let book = Book::funded(dollars(20_000));
        let ten = |_: &Symbol| Price::from_dollars(10.0).ok();
        let limits = Limits::new(
            dollars(20_000),
            dollars(10_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let field = |wanted: Holding| crate::common::energy::fixtures::field(wanted, pull);
        let energy = Energy::assemble([
            Term::Field {
                symbol: symbol("NA"),
                field: field(Holding::from(Shares::whole(100).unwrap())),
            },
            Term::Field {
                symbol: symbol("NB"),
                field: field(Holding::short(Shares::whole(100).unwrap()).unwrap()),
            },
            Term::Couplings(couplings),
        ])
        .unwrap();
        let problem = formulate(
            &limits,
            SessionPhase::Open {
                until_close: TimeDelta::hours(2),
            },
            book.value(ten).unwrap(),
            &book,
            Ok(&NameLosses::default()),
            ten,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        )
        .unwrap();
        Solver::Quadratic.solve(&problem).target().clone()
    }

    /// A source fitted over the lettered names with SPY as the market and each named loading's market loading set by
    /// hand, so an exposure's expected sum is written as a literal.
    fn loaded(market: &[(&str, f64)]) -> CouplingsSource {
        let (periods, industries) = co_moving(&LETTERED, 40, 1.0);
        let CouplingsFit::Priced {
            size,
            window,
            model,
            null,
        } = fitted(&periods, &industries, session(39))
        else {
            panic!("the lettered panel is priced");
        };
        let model = market.iter().fold(
            model.with_market(symbol("SPY")),
            |model, (name, loading)| model.with_market_loading(&symbol(name), *loading),
        );
        CouplingsSource::new(
            CouplingsFit::Priced {
                size,
                window,
                model: Box::new(model),
                null,
            },
            None,
        )
    }

    /// A target holding each name's signed whole shares.
    fn holding(shares: &[(&str, i128)]) -> Target {
        Target::new(
            shares
                .iter()
                .map(|(name, count)| {
                    let position = crate::common::book::Position::from_units(count * 1_000_000);
                    (
                        symbol(name),
                        crate::common::strategy::Holding::try_from(position).unwrap(),
                    )
                })
                .collect::<BTreeMap<_, _>>(),
        )
    }

    fn at_ten_dollars(_: &Symbol) -> Option<Price> {
        Some(Price::from_dollars(10.0).unwrap())
    }

    fn read(exposure: NetExposure) -> (MarketExposure, MarketExposure) {
        match exposure {
            NetExposure::Read { ground, licensed } => (ground, licensed),
            NetExposure::Unpriced => panic!("{exposure:?} is not read"),
        }
    }

    /// The ground state, $1,000 long a name at loading two and $1,000 short one at loading one, nets $1,000 long the
    /// market, while the licensed target that kept only the short nets $1,000 short.
    #[test]
    fn test_net_exposure_weights_each_worth_by_its_market_loading() {
        let source = loaded(&[("NA", 2.0), ("NB", 1.0)]);
        let ground = holding(&[("NA", 100), ("NB", -100)]);
        let licensed = holding(&[("NB", -100)]);
        let (ground, licensed) = read(source.net_exposure(&ground, &licensed, at_ten_dollars));
        assert_eq!(ground.net(), Cash::from_units(1_000_000_000_000_000));
        assert_eq!(licensed.net(), Cash::from_units(-1_000_000_000_000_000));
        assert!(ground.uncovered().is_empty() && licensed.uncovered().is_empty());
    }

    /// The market's own symbol held short as a hedge enters at loading one, netting a long at loading two to zero.
    #[test]
    fn test_net_exposure_reads_the_index_at_loading_one() {
        let source = loaded(&[("NA", 2.0)]);
        let target = holding(&[("NA", 50), ("SPY", -100)]);
        let (ground, _) = read(source.net_exposure(&target, &target, at_ten_dollars));
        assert_eq!(ground.net(), Cash::default());
        assert!(ground.uncovered().is_empty());
    }

    /// Weighting is exact integer money: loading one returns a worth past a float's integers unchanged, and a third is
    /// rounded per name, so two names each worth one unit read zero where rounding once over their sum would read one.
    #[test]
    fn test_net_exposure_weights_in_integers_rounding_each_name() {
        assert_eq!(
            weighted(Cash::from_units(10_000_001_010_000_001), 1.0),
            Ok(Cash::from_units(10_000_001_010_000_001))
        );
        assert_eq!(
            weighted(Cash::from_units(-3), 0.5),
            Ok(Cash::from_units(-2))
        );
        let source = loaded(&[("NA", 1.0 / 3.0), ("NB", 1.0 / 3.0)]);
        let target = Target::new(BTreeMap::from([
            (symbol("NA"), Shares::from_units(1)),
            (symbol("NB"), Shares::from_units(1)),
        ]));
        let one_tick = |_: &Symbol| Some(Price::from_ticks(1).unwrap());
        let (ground, _) = read(source.net_exposure(&target, &target, one_tick));
        assert_eq!(ground.net(), Cash::default());
    }

    /// A name the covariance never saw is reported with its worth rather than read as zero, one whose loading is not
    /// finite or too large to weight with the loading spelled, and an unquoted one by name.
    #[test]
    fn test_net_exposure_reports_uncovered_names_beside_the_sum() {
        let source = loaded(&[("NA", 2.0), ("NC", f64::NAN), ("ND", 1e30)]);
        let target = holding(&[("NA", 100), ("QQQX", -30), ("NB", 10), ("NC", 5), ("ND", 1)]);
        let price = |symbol: &Symbol| match symbol.as_str() {
            "NB" => None,
            _ => Some(Price::from_dollars(10.0).unwrap()),
        };
        let (ground, _) = read(source.net_exposure(&target, &target, price));
        assert_eq!(ground.net(), dollars(2_000));
        assert_eq!(
            ground.uncovered(),
            &BTreeMap::from([
                (symbol("NB"), Uncovered::Unquoted),
                (
                    symbol("NC"),
                    Uncovered::NotFinite {
                        worth: Cash::from_units(50_000_000_000_000),
                        loading: "NaN".to_string(),
                    }
                ),
                (
                    symbol("ND"),
                    Uncovered::OutOfRange {
                        worth: Cash::from_units(10_000_000_000_000),
                        loading: "1000000000000000000000000000000".to_string(),
                    }
                ),
                (
                    symbol("QQQX"),
                    Uncovered::Unloaded {
                        worth: Cash::from_units(-300_000_000_000_000),
                        cause: CovarianceAbsence::Unseen {
                            symbol: symbol("QQQX")
                        },
                    }
                ),
            ])
        );
    }

    /// A run that fitted no covariance reads every decision's exposure as unpriced.
    #[test]
    fn test_net_exposure_under_declared_couplings_is_unpriced() {
        let target = holding(&[("NA", 100)]);
        assert_eq!(
            CouplingsSource::declared().net_exposure(&target, &target, at_ten_dollars),
            NetExposure::Unpriced
        );
    }
}
