//! How a playbook asks the trader to couple its holdings, and the covariance it fits at boot to price them: the panel,
//! its one-day periods through yesterday's close, the fit read against its rotation null, and the record journaled.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU16;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::covariance::{
    Clearance, Covariance, CovarianceAbsence, CovarianceModel, CovarianceRefusal,
    LEAST_OBSERVATIONS, NullReading, Period, Unmeasured, VarianceError,
};
use crate::common::energy::{
    Couplings, IndexSharpe, NetBand, NetBandRefusal, NetWidth, SharpeHundredths, StaleIndex,
    Temperature, TemperatureRefusal,
};
use crate::common::laboratory::residual::SimpleReturn;
use crate::common::laboratory::sharpe::IndexReadRefusal;
use crate::common::market::industry::{FiledIndustryCodes, Industry, industry_at};
use crate::common::market::record::Partition;
use crate::common::market::security_details::DetailsSnapshot;
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{Price, Symbol};
use crate::common::risk::DollarLimit;
use crate::common::strategy::Clearing;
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

/// How a playbook couples the names a decision holds: declared independent, or priced by a covariance the trader fits
/// at boot over the session's `size` largest names and `lookback` one-day periods; a playbook without a `[couplings]`
/// table declares them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(from = "CouplingsRuleFields")]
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

impl From<CouplingsRuleFields> for CouplingsRule {
    fn from(fields: CouplingsRuleFields) -> Self {
        Self::Priced {
            size: fields.size,
            lookback: fields.lookback,
        }
    }
}

/// The names a priced covariance is fitted over: the first `size` of `ranked`, in rank order, and every name of `held`
/// beyond them, so a held name the fit can measure is priced.
pub fn panel<'a>(
    ranked: impl IntoIterator<Item = &'a Symbol>,
    size: UniverseSize,
    held: &BTreeSet<Symbol>,
) -> BTreeSet<Symbol> {
    ranked
        .into_iter()
        .take(size.names())
        .cloned()
        .chain(held.iter().cloned())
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

/// The last `lookback` one-day periods in `bars`, one session's partition each: a period is a session whose previous
/// trading day `calendar` puts on the entry before it, with `market`'s close-to-close return as the index reads it,
/// each of `members`' other than `market` that closed both days, and its session's 16:00 close as when it was known;
/// a held `market` is therefore never seen and a decision holding it falls back.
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
    let simple = |before: Price, after: Price| {
        SimpleReturn::new(after.ticks() as f64 / before.ticks() as f64 - 1.0).ok()
    };
    let mut periods: Vec<Period> = closes
        .windows(2)
        .filter(|pair| calendar.previous_trading_day(pair[1].0) == Some(pair[0].0))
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

/// The covariance a run prices its couplings with, the null it cleared, or why it prices none.
#[derive(Debug, Clone, PartialEq)]
pub enum CouplingsFit {
    /// The playbook declared couplings, so nothing was fitted.
    Declared,
    Priced {
        model: Box<CovarianceModel>,
        null: NullReading,
    },
    Refused {
        cause: CouplingsRefusal,
    },
}

impl CouplingsFit {
    /// The covariance of `periods` as of `as_of`, kept only when the panel's share clears every rotation's, so the
    /// couplings measure co-movement and not noise.
    pub fn of(
        periods: &[Period],
        industries: &BTreeMap<Symbol, Industry>,
        as_of: DateTime<Utc>,
    ) -> Self {
        let placed = |symbol: &Symbol, _: DateTime<Utc>| industries.get(symbol).copied();
        let fitted = CovarianceModel::fit(periods, placed, as_of)
            .and_then(|model| NullReading::read(periods, placed, as_of).map(|null| (model, null)));
        match fitted {
            Err(cause) => Self::Refused {
                cause: CouplingsRefusal::Covariance { cause },
            },
            Ok((model, null)) => match null.clears() {
                Clearance::Cleared { .. } => Self::Priced {
                    model: Box::new(model),
                    null,
                },
                clearance @ Clearance::Uncleared { .. } => Self::Refused {
                    cause: CouplingsRefusal::Uncleared { clearance },
                },
            },
        }
    }
}

/// Why a run prices no couplings and runs declared, with the cause or the values that refused.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case", tag = "refusal")]
pub enum CouplingsRefusal {
    #[error("the calendar holds no session before {today}")]
    NoPreviousSession { today: SessionDate },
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
}

/// The couplings a run fitted at boot, journaled once with how long the fit took, so every decision's pricing traces
/// to it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CouplingsFitted {
    known_at: DateTime<Utc>,
    duration_milliseconds: u64,
    reading: CouplingsFitReading,
}

/// What the fit found: nothing asked, the covariance and its null, or why none.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "reading")]
pub enum CouplingsFitReading {
    Declared,
    Priced {
        size: UniverseSize,
        lookback: LookbackSessions,
        names: usize,
        unmeasured: BTreeMap<Symbol, Unmeasured>,
        periods: usize,
        covariance_known_at: DateTime<Utc>,
        explained: f64,
        clearance: Clearance,
        market_variance_error: VarianceError,
        /// Priced over every measured name, so a replay rebuilds each decision's matrix as its submatrix.
        covariance: Covariance,
    },
    Refused {
        size: UniverseSize,
        lookback: LookbackSessions,
        cause: CouplingsRefusal,
    },
}

impl CouplingsFitted {
    /// The record of `fit` under `rule`, fitted over `periods` and finished at `known_at` after `duration`.
    pub fn new(
        known_at: DateTime<Utc>,
        duration: TimeDelta,
        rule: CouplingsRule,
        fit: &CouplingsFit,
        periods: usize,
    ) -> Self {
        let reading = match (rule, fit) {
            (CouplingsRule::Declared, _) | (_, CouplingsFit::Declared) => {
                CouplingsFitReading::Declared
            }
            (CouplingsRule::Priced { size, lookback }, CouplingsFit::Priced { model, null }) => {
                CouplingsFitReading::Priced {
                    size,
                    lookback,
                    names: model.measured().count(),
                    unmeasured: model.unmeasured().clone(),
                    periods,
                    covariance_known_at: model.known_at(),
                    explained: null.explained(),
                    clearance: null.clears(),
                    market_variance_error: model.market_variance_error(),
                    covariance: model
                        .priced(&model.measured().cloned().collect::<Vec<_>>())
                        .expect("every measured name is priced"),
                }
            }
            (CouplingsRule::Priced { size, lookback }, CouplingsFit::Refused { cause }) => {
                CouplingsFitReading::Refused {
                    size,
                    lookback,
                    cause: cause.clone(),
                }
            }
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

    /// Which entries a roll offers the solve: jointly when the fit prices couplings at an index read no older than it,
    /// alone otherwise, since then every decision falls back to declared.
    pub fn clearing(&self) -> Clearing {
        match &self.fit {
            CouplingsFit::Priced { model, .. } => match self
                .index_sharpe
                .map(|index_sharpe| index_sharpe.no_older_than(model.known_at()))
            {
                Some(Ok(_)) => Clearing::Jointly,
                Some(Err(_)) | None => Clearing::Alone,
            },
            CouplingsFit::Declared | CouplingsFit::Refused { .. } => Clearing::Alone,
        }
    }

    /// `fit` priced at `index_sharpe`, `None` when the index's Sharpe was not read.
    pub fn new(fit: CouplingsFit, index_sharpe: Option<IndexSharpe>) -> Self {
        Self { fit, index_sharpe }
    }

    /// The couplings among `names` at a book worth `equity` under a `daily_loss` limit: declared when the run prices
    /// none, else the fit's covariance over them at the temperature the index's Sharpe derives and the band its error
    /// derives, or why that decision falls back to declared.
    pub fn price(
        &self,
        names: &BTreeSet<Symbol>,
        equity: Cash,
        daily_loss: DollarLimit,
    ) -> CouplingsPriced {
        let CouplingsFit::Priced { model, .. } = &self.fit else {
            return CouplingsPriced::Declared;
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
            let temperature = Temperature::derived(index_sharpe, equity)
                .map_err(|cause| PricingRefusal::Temperature { cause })?;
            let net = NetBand::derived(daily_loss, model.market_variance_error())
                .map_err(|cause| PricingRefusal::NetBand { cause })?;
            let reading = CouplingsReading::Priced {
                names,
                index_sharpe,
                equity,
                net: match net.width() {
                    NetWidth::Vanished => None,
                    NetWidth::Bound(limit) => Some(limit),
                },
            };
            let couplings = Couplings::Priced {
                covariance,
                temperature,
                net,
            };
            Ok((couplings, reading))
        };
        match priced() {
            Ok((couplings, reading)) => CouplingsPriced::Priced { couplings, reading },
            Err(cause) => CouplingsPriced::Fallback { cause },
        }
    }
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

/// A decision's couplings as journaled: the names priced and the inputs their temperature and band derive from, so a
/// replay rebuilds the energy from them and the run's fit, or why the decision fell back to declared.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "couplings")]
pub enum CouplingsReading {
    #[default]
    Declared,
    Priced {
        names: Vec<Symbol>,
        index_sharpe: SharpeHundredths,
        equity: Cash,
        /// `None` when the band vanished and only the gross limit bounds the net.
        net: Option<DollarLimit>,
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
    #[error("no temperature was derived: {cause}")]
    Temperature { cause: TemperatureRefusal },
    #[error("no net band was derived: {cause}")]
    NetBand { cause: NetBandRefusal },
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveTime};

    use super::*;
    use crate::common::laboratory::sharpe::index_returns;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::record::BarInterval;
    use crate::common::market::trade_bars::{OpenClose, TradeSums};
    use crate::common::market::{DollarVolume, Shares, StampedPrice, TradeCount};
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// Weekdays from Monday 2026-01-05, so consecutive offsets are consecutive trading days.
    fn session(offset: u64) -> SessionDate {
        let start = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
        let weeks = offset / 5;
        SessionDate::from_date(start + chrono::Days::new(weeks * 7 + offset % 5))
    }

    fn calendar(sessions: u64) -> TradingCalendar {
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

    #[test]
    fn test_a_panel_is_the_largest_names_and_every_held_name() {
        let ranked = [symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD")];
        let held = BTreeSet::from([symbol("DDD"), symbol("ZZZ"), symbol("AAA")]);
        assert_eq!(
            panel(&ranked, UniverseSize::try_from(2).unwrap(), &held),
            BTreeSet::from([symbol("AAA"), symbol("BBB"), symbol("DDD"), symbol("ZZZ")])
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
        assert_eq!(markets, index);
        assert_eq!(
            markets.keys().copied().collect::<Vec<_>>(),
            [1, 2, 3, 6].map(|offset| session(offset).regular_close())
        );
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

    /// Fitted on the morning of session 5, the period stamped at session 5's close is not read, session 4's is.
    #[test]
    fn test_a_covariance_fitted_at_boot_never_reads_today_s_close() {
        let as_of = fit_as_of(session(4));
        assert!(session(4).regular_close() < as_of);
        assert!(as_of < session(5).regular_close());
        let periods: Vec<Period> = (0..6)
            .map(|offset| {
                let market = if offset % 2 == 0 { 0.01 } else { -0.01 };
                let wobble = 0.001 * offset as f64;
                Period::new(
                    session(offset).regular_close(),
                    SimpleReturn::new(market).unwrap(),
                    BTreeMap::from([(symbol("AAA"), SimpleReturn::new(market + wobble).unwrap())]),
                )
            })
            .collect();
        let model = CovarianceModel::fit(
            &periods,
            |_: &Symbol, _: DateTime<Utc>| Some(Industry::Energy),
            as_of,
        )
        .unwrap();
        assert_eq!(model.known_at(), session(4).regular_close());
    }

    /// A one-factor panel: eight names on the market with their own noise, and its rotations.
    fn co_moving(
        names: usize,
        sessions: u64,
        beta: f64,
    ) -> (Vec<Period>, BTreeMap<Symbol, Industry>) {
        let noise = |seed: u64, index: u64| {
            let mut mixed = (seed << 32 | index).wrapping_add(0x9E37_79B9_7F4A_7C15);
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            mixed ^= mixed >> 31;
            (mixed >> 11) as f64 / (1_u64 << 53) as f64 * 2.0 - 1.0
        };
        let symbols: Vec<Symbol> = (0..names)
            .map(|index| symbol(&format!("N{}", char::from(b'A' + index as u8))))
            .collect();
        let periods = (0..sessions)
            .map(|index| {
                let market = 0.01 * noise(1, index);
                let returns = symbols
                    .iter()
                    .enumerate()
                    .map(|(position, name)| {
                        let own = 0.01 * noise(10 + position as u64, index);
                        (
                            name.clone(),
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
        let industries = symbols
            .into_iter()
            .map(|name| (name, Industry::Energy))
            .collect();
        (periods, industries)
    }

    #[test]
    fn test_a_co_moving_panel_is_priced_and_noise_is_refused_with_its_clearance() {
        let as_of = session(40).regular_close();
        let (moving, industries) = co_moving(8, 40, 1.0);
        assert!(matches!(
            CouplingsFit::of(&moving, &industries, as_of),
            CouplingsFit::Priced { .. }
        ));
        let (noise, industries) = co_moving(8, 40, 0.0);
        assert!(matches!(
            CouplingsFit::of(&noise, &industries, as_of),
            CouplingsFit::Refused {
                cause: CouplingsRefusal::Uncleared {
                    clearance: Clearance::Uncleared { .. }
                }
            }
        ));
        assert_eq!(
            CouplingsFit::of(&moving[..2], &industries, as_of),
            CouplingsFit::Refused {
                cause: CouplingsRefusal::Covariance {
                    cause: CovarianceRefusal::TooFewPeriods { periods: 2 }
                }
            }
        );
    }

    /// A name whose series jumps by its own price on one session, beside one healthy peer in its industry, is refused
    /// by the guard, and the record journals it with the share that refused it beside the names the fit kept.
    #[test]
    fn test_the_guard_s_refusals_ride_on_the_fit_s_record() {
        let as_of = session(40).regular_close();
        let (mut moving, mut industries) = co_moving(8, 40, 1.0);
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
        let fit = CouplingsFit::of(&moving, &industries, as_of);
        let rule = CouplingsRule::Priced {
            size: UniverseSize::try_from(10).unwrap(),
            lookback: lookback(40),
        };
        let record = CouplingsFitted::new(as_of, TimeDelta::zero(), rule, &fit, 40);
        let CouplingsFitReading::Priced {
            names, unmeasured, ..
        } = record.reading()
        else {
            panic!("{record:?}");
        };
        assert_eq!(*names, 9, "{unmeasured:?}");
        assert_eq!(unmeasured.keys().collect::<Vec<_>>(), [&symbol("ZZZ")]);
        assert!(
            matches!(
                unmeasured[&symbol("ZZZ")],
                Unmeasured::Unexplained { explained } if explained.millionths() < -1_000_000
            ),
            "{unmeasured:?}"
        );
    }

    #[test]
    fn test_a_couplings_fitted_record_round_trips() {
        let as_of = session(40).regular_close();
        let (moving, industries) = co_moving(8, 40, 1.0);
        let fit = CouplingsFit::of(&moving, &industries, as_of);
        let rule = CouplingsRule::Priced {
            size: UniverseSize::try_from(8).unwrap(),
            lookback: lookback(40),
        };
        for (rule, fit) in [
            (rule, fit),
            (CouplingsRule::Declared, CouplingsFit::Declared),
            (
                rule,
                CouplingsFit::Refused {
                    cause: CouplingsRefusal::DetailsAbsent { today: session(41) },
                },
            ),
        ] {
            let record =
                CouplingsFitted::new(as_of, TimeDelta::milliseconds(1_234), rule, &fit, 40);
            let journaled = serde_json::to_string(&record).unwrap();
            assert_eq!(
                serde_json::from_str::<CouplingsFitted>(&journaled).unwrap(),
                record,
                "{journaled}"
            );
        }
    }

    fn index_sharpe(hundredths: i64, through: DateTime<Utc>) -> IndexSharpe {
        serde_json::from_value(serde_json::json!({"hundredths": hundredths, "bars": through}))
            .unwrap()
    }

    fn dollars(value: i64) -> Cash {
        Cash::from_units(i128::from(value) * crate::common::book::CASH_PER_DOLLAR)
    }

    fn limit(value: i64) -> DollarLimit {
        DollarLimit::new(dollars(value)).unwrap()
    }

    /// The co-moving panel's fit, priced from session 40's close, the index read through the same close.
    fn priced_source(index: Option<i64>) -> (CouplingsSource, DateTime<Utc>) {
        let as_of = session(39).regular_close();
        let (moving, industries) = co_moving(8, 40, 1.0);
        let fit = CouplingsFit::of(&moving, &industries, as_of);
        let source =
            CouplingsSource::new(fit, index.map(|hundredths| index_sharpe(hundredths, as_of)));
        (source, as_of)
    }

    #[test]
    fn test_a_decision_prices_its_names_at_the_index_s_temperature_and_the_fit_s_band() {
        let (source, _) = priced_source(Some(150));
        let names = BTreeSet::from([symbol("NA"), symbol("NC")]);
        let priced = source.price(&names, dollars(20_000), limit(400));
        let CouplingsPriced::Priced { couplings, reading } = &priced else {
            panic!("{priced:?}");
        };
        let Couplings::Priced {
            covariance,
            temperature,
            ..
        } = couplings
        else {
            panic!("{couplings:?}");
        };
        assert_eq!(covariance.symbols(), &[symbol("NA"), symbol("NC")]);
        // Target 350 hundredths: 350^2 x 100 over 2 x 252 x 800 x 20,000 dollars' millionths.
        assert_eq!(
            (temperature.numerator(), temperature.denominator()),
            (12_250_000, 8_064_000_000_000_000)
        );
        assert_eq!(
            reading,
            &CouplingsReading::Priced {
                names: vec![symbol("NA"), symbol("NC")],
                index_sharpe: SharpeHundredths::new(150),
                equity: dollars(20_000),
                // A $400 daily loss under the fit's error of 6,473,623 squared millionths.
                net: Some(limit(157_212)),
            }
        );
        assert_eq!(priced.couplings(), couplings.clone());
        let CouplingsFit::Priced { model, .. } = &source.fit else {
            panic!("{source:?}");
        };
        assert_eq!(
            model.market_variance_error(),
            VarianceError::from_squared_millionths(6_473_623)
        );
    }

    #[test]
    fn test_a_decision_falls_back_to_declared_with_its_cause() {
        let names = BTreeSet::from([symbol("NA"), symbol("ZZZ")]);
        let (source, as_of) = priced_source(Some(150));
        let unseen = source.price(&names, dollars(20_000), limit(400));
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
        let (unread, _) = priced_source(None);
        assert_eq!(
            unread.price(&names, dollars(20_000), limit(400)).reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::IndexUnread
            }
        );
        let stale = CouplingsSource::new(
            source.fit.clone(),
            Some(index_sharpe(150, session(38).regular_close())),
        );
        assert!(matches!(
            stale.price(&names, dollars(20_000), limit(400)).reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::StaleIndex { cause }
            } if cause.to_string().contains(&as_of.to_string())
        ));
        assert!(matches!(
            source.price(&names, dollars(-1), limit(400)).reading(),
            CouplingsReading::Fallback {
                cause: PricingRefusal::Temperature { .. }
            }
        ));
        assert_eq!(
            CouplingsSource::declared().price(&names, dollars(20_000), limit(400)),
            CouplingsPriced::Declared
        );
        assert_eq!(
            (stale.clearing(), unread.clearing()),
            (Clearing::Alone, Clearing::Alone)
        );
        assert_eq!(
            (
                source.clearing(),
                CouplingsSource::declared().clearing(),
                CouplingsSource::new(
                    CouplingsFit::Refused {
                        cause: CouplingsRefusal::FiledCodesAbsent
                    },
                    None
                )
                .clearing()
            ),
            (Clearing::Jointly, Clearing::Alone, Clearing::Alone)
        );
    }

    proptest::proptest! {
        /// However many sessions a fit is as of, it reads no period known after it.
        #[test]
        fn test_a_fit_as_of_a_session_reads_nothing_after_it(through in 4_u64..30) {
            let (periods, industries) = co_moving(4, 30, 1.0);
            let placed = |symbol: &Symbol, _: DateTime<Utc>| industries.get(symbol).copied();
            let model =
                CovarianceModel::fit(&periods, placed, fit_as_of(session(through))).unwrap();
            proptest::prop_assert_eq!(model.known_at(), session(through).regular_close());
        }
    }
}
