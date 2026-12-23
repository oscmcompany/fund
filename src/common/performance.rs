//! The live record's reading of session returns on capital: the mean, the share of sessions lost, the worst session,
//! the deepest drawdown, and the Sharpe beside the index's with the residual margin's and the beta's block errors.
//! It is descriptive and gates nothing: unlike `risk`, the pre-trade guard, it never blocks a trade.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::capital::LedgerRow;
use crate::common::couplings::{CouplingsFit, CouplingsRefusal, FitWindow};
use crate::common::energy::IndexSharpe;
use crate::common::fetch::FetchError;
use crate::common::journal::SinceSchema;
use crate::common::laboratory::blocks::{
    BlocksRefusal, Clustered, Coarsening, Grouping, Observations, QuotedRefusal, coarsen,
};
use crate::common::laboratory::experiment::SourceDigest;
use crate::common::laboratory::haircut::Haircut;
use crate::common::laboratory::series::{Series, SeriesRefusal};
use crate::common::laboratory::sharpe::{
    BesideIndex, BesideIndexRefusal, Fit, INDEX, IndexReadRefusal, IndexReading, Passive,
    ResidualReading, ResidualUnread, SESSIONS_PER_YEAR, SharpeRefusal, beside_index, index_returns,
    sharpe,
};
use crate::common::market::record::Partition;
use crate::common::market::trade_bars::TradeBar;
use crate::common::strategy::Paper;
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

/// A session's return on capital, the change in the price per unit from `previous` to `row`, so a flow, which moves
/// the count of units and not their price, is never read as a gain; `None` when either row prices no unit.
pub fn session_return(previous: &LedgerRow, row: &LedgerRow) -> Option<f64> {
    let (equity, units) = (row.equity().units(), row.units().millionths());
    let (previous_equity, previous_units) =
        (previous.equity().units(), previous.units().millionths());
    // (E_T / U_T) / (E_{T-1} / U_{T-1}) − 1 cross-multiplied, exact in integers until the one division.
    let (later, earlier) = (equity * previous_units, previous_equity * units);
    (previous_equity > 0 && previous_units > 0 && units > 0)
        .then(|| (later - earlier) as f64 / earlier as f64)
}

/// Each session's return after the first of `rows`, the one series every metric reads, whichever records built it.
pub fn returns(rows: &[LedgerRow]) -> Result<Series, SeriesRefusal> {
    Series::new(rows.windows(2).map(|pair| {
        let (previous, row) = (&pair[0], &pair[1]);
        (row.session(), session_return(previous, row))
    }))
}

/// The deepest fall of the compounded returns from a peak, or that they never fell.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Drawdown {
    Never,
    From {
        trough: SessionDate,
        /// The fall as a fraction of the peak, negative.
        depth: f64,
        recovery: Recovery,
    },
}

/// Whether the compounded returns climbed back to the deepest drawdown's peak, and on which session.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recovery {
    Recovered(SessionDate),
    Open,
}

/// The worst session's return and when it fell.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct WorstSession {
    session: SessionDate,
    reading: f64,
}

/// The live record over the measured sessions: drawdown and the descriptive readings from the second session, the
/// Sharpe beside the index only from `MINIMUM_SESSIONS`, its refusal carrying why.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LiveRecord {
    /// The last session read, measured or not.
    through: SessionDate,
    sessions: usize,
    /// Sessions read but unmeasured, left out of every reading.
    undefined: usize,
    mean_return: f64,
    /// The mean return compounded over the measured sessions, `Predated` on a record journaled before it was.
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    geometric_mean_return: SinceSchema<GeometricMean>,
    /// The share of measured sessions with a negative return; a flat session is not a loss.
    losing_share: f64,
    worst: WorstSession,
    drawdown: Drawdown,
    margin: MarginReading,
}

/// The session return that compounds to the measured sessions' whole, `exp(mean(ln(1 + r))) − 1`, below the arithmetic
/// mean by the variance drag; or the first session that lost all capital, which no compounding survives.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GeometricMean {
    Read { mean_return: f64 },
    Ruined { session: SessionDate, reading: f64 },
}

impl GeometricMean {
    /// The geometric mean of `measured`'s returns, ruined at the first at or below minus one.
    fn of(measured: &[(SessionDate, f64)]) -> Self {
        let mut logarithms = 0.0;
        for (session, reading) in measured {
            if *reading <= -1.0 {
                return Self::Ruined {
                    session: *session,
                    reading: *reading,
                };
            }
            logarithms += reading.ln_1p();
        }
        Self::Read {
            mean_return: (logarithms / measured.len() as f64).exp_m1(),
        }
    }
}

/// The Sharpe beside the index's with the residual margin's and the beta's block errors, the errors refused with the
/// first cause, a residual that was not read and so carries no error, or why the Sharpe beside the index was never
/// read.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", try_from = "MarginReadingFields")]
pub enum MarginReading {
    Read {
        beside: BesideIndex,
        /// The residual margin's block error; on a record journaled before the residual was, the raw margin's.
        error: Clustered,
        /// The beta's block error, `Predated` on a record journaled before it was.
        #[serde(default, skip_serializing_if = "SinceSchema::predates")]
        beta: SinceSchema<Clustered>,
    },
    Unerrored {
        beside: BesideIndex,
        cause: MarginErrorRefusal,
    },
    /// Both Sharpes read but not the residual's, whose refusal `beside` carries, so no error is computed for it.
    Unfit {
        beside: BesideIndex,
    },
    Refused {
        cause: BesideIndexRefusal,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum MarginReadingFields {
    Read {
        beside: BesideIndex,
        error: Clustered,
        #[serde(default)]
        beta: SinceSchema<Clustered>,
    },
    Unerrored {
        beside: BesideIndex,
        cause: MarginErrorRefusal,
    },
    Unfit {
        beside: BesideIndex,
    },
    Refused {
        cause: BesideIndexRefusal,
    },
}

/// Why a stored margin reading was refused: it holds an unfit reading whose residual was read.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("an unfit margin reading carries a residual that was read")]
pub struct FitButUnfit;

impl TryFrom<MarginReadingFields> for MarginReading {
    type Error = FitButUnfit;

    fn try_from(fields: MarginReadingFields) -> Result<Self, Self::Error> {
        match fields {
            MarginReadingFields::Read {
                beside,
                error,
                beta,
            } => Ok(Self::Read {
                beside,
                error,
                beta,
            }),
            MarginReadingFields::Unerrored { beside, cause } => {
                Ok(Self::Unerrored { beside, cause })
            }
            MarginReadingFields::Unfit { beside } => match beside.residual() {
                SinceSchema::Recorded(ResidualReading::Read(_)) => Err(FitButUnfit),
                SinceSchema::Recorded(ResidualReading::Refused { .. }) | SinceSchema::Predated => {
                    Ok(Self::Unfit { beside })
                }
            },
            MarginReadingFields::Refused { cause } => Ok(Self::Refused { cause }),
        }
    }
}

/// Why the margin or the beta carries no block error though both Sharpes were read.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum MarginErrorRefusal {
    /// NaN or infinite, which a journal cannot carry as a number, so the variant holds none.
    #[error("the margin's reading for {session} is not finite")]
    NotFinite { session: SessionDate },
    #[error("the margin's reading for {session} is out of range: {value}")]
    BeyondBound { session: SessionDate, value: f64 },
    #[error("{measured} measured sessions cannot carry an error")]
    TooFewMeasured { measured: u64 },
    #[error(
        "no grouping of the margin's readings reaches the quoted block count; the most is {most_blocks}"
    )]
    TooFewBlocks { most_blocks: u64 },
    #[error("{grouping} has no blocks of its own")]
    NotOneWay { grouping: Grouping },
    #[error("every reading fell in one {grouping} block")]
    OneBlock { grouping: Grouping },
    /// A measured session the index has no return for, which would compare different days.
    #[error("the index has no return for {session}")]
    IndexMissing { session: SessionDate },
    #[error("no risk-free rate for {session}")]
    RiskFreeMissing { session: SessionDate },
}

/// The residual margin over the better of the index's Sharpe and cash's and the interval its block error spans at a
/// single test's bar.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MarginInterval {
    margin: f64,
    standard_error: f64,
    half_width: f64,
}

impl MarginInterval {
    pub fn margin(self) -> f64 {
        self.margin
    }

    pub fn standard_error(self) -> f64 {
        self.standard_error
    }

    pub fn lower(self) -> f64 {
        self.margin - self.half_width
    }

    pub fn upper(self) -> f64 {
        self.margin + self.half_width
    }
}

/// The live record the trader read as it kept the books, stamped with the instant its inputs were read, with the
/// account its ledger was kept on and the digest of the yields response kept beside the run's journal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveRecordRead {
    known_at: DateTime<Utc>,
    account: LedgerAccount,
    /// `None` when no response was received or it could not be kept.
    yields: Option<SourceDigest>,
    reading: LiveRecordReading,
}

impl LiveRecordRead {
    pub fn new(
        known_at: DateTime<Utc>,
        account: LedgerAccount,
        yields: Option<SourceDigest>,
        reading: LiveRecordReading,
    ) -> Self {
        Self {
            known_at,
            account,
            yields,
            reading,
        }
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn account(&self) -> LedgerAccount {
        self.account
    }

    pub fn yields(&self) -> Option<&SourceDigest> {
        self.yields.as_ref()
    }

    pub fn reading(&self) -> &LiveRecordReading {
        &self.reading
    }
}

/// The index's Sharpe the trader read at boot over the market's last sessions, as many as the covariance's lookback,
/// journaled for a risk price to be derived from, stamped with the instant its inputs were read and the digest of the
/// yields response kept beside the journal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexSharpeRead {
    known_at: DateTime<Utc>,
    /// `None` when no response was received or it could not be kept.
    yields: Option<SourceDigest>,
    reading: IndexSharpeReading,
}

impl IndexSharpeRead {
    pub fn new(
        known_at: DateTime<Utc>,
        yields: Option<SourceDigest>,
        reading: IndexSharpeReading,
    ) -> Self {
        Self {
            known_at,
            yields,
            reading,
        }
    }

    pub fn reading(&self) -> &IndexSharpeReading {
        &self.reading
    }
}

/// The index's Sharpe, or why it was not read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexSharpeReading {
    Read(IndexSharpe),
    /// The playbook declares its couplings, so no risk price is derived and the index goes unread.
    CouplingsDeclared,
    /// The couplings fit was refused, so the run prices nothing and the index goes unread; the fit's own refusal.
    FitRefused {
        cause: CouplingsRefusal,
    },
    /// Journaled before 2026-12-23, when the index was read over the sessions the fund had traded since inception;
    /// kept so stored journals decode.
    SessionsUnlisted {
        cause: String,
    },
    /// Journaled before 2026-12-23, as `SessionsUnlisted`.
    NoSessions,
    /// Journaled before 2026-12-23, as `SessionsUnlisted`.
    InceptionUnknown,
    /// Journaled before 2026-12-23, as `SessionsUnlisted`.
    AttributionUnread {
        cause: String,
    },
    /// Journaled before 2026-12-23, when the index's read fetched its own calendar.
    CalendarUnread {
        cause: FetchError,
    },
    IndexUnread {
        cause: IndexUnread,
    },
    RiskFreeUnread {
        cause: RiskFreeRefusal,
    },
    Refused {
        cause: SharpeRefusal,
    },
}

/// Why the sessions traded since inception could not be listed at boot, so the ledger goes uncompared; journaled as
/// `traded_sessions_unlisted`, so a reader tells a listing that failed from books never kept.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradedListingUnread {
    /// The sessions the trader journaled could not be listed; the bucket's cause is the store's own text, untyped there.
    SessionsUnlisted { cause: String },
    /// No attribution file sets the books' inception, so no session is yet the fund's own.
    InceptionUnknown,
    /// The attribution file could not be read; the store's or the parser's own text, untyped there.
    AttributionUnread { cause: String },
}

/// The window `fit` was fitted over, which the index's Sharpe is read over, or the reading saying why there is none.
pub fn index_window(fit: &CouplingsFit) -> Result<&FitWindow, IndexSharpeReading> {
    match fit {
        CouplingsFit::Declared => Err(IndexSharpeReading::CouplingsDeclared),
        CouplingsFit::Priced { window, .. } => Ok(window),
        CouplingsFit::Refused { cause, .. } => Err(IndexSharpeReading::FitRefused {
            cause: cause.clone(),
        }),
    }
}

/// The index's return on each of `sessions` from its daily `bars`, each read from the session before's close, which
/// `index_sessions` names for fetching.
pub fn index_returns_over(
    bars: &BTreeMap<SessionDate, Partition<TradeBar>>,
    sessions: &[SessionDate],
    calendar: &TradingCalendar,
) -> Result<Series, SeriesRefusal> {
    let sessions: BTreeSet<SessionDate> = sessions.iter().copied().collect();
    index_returns(bars, &INDEX.symbol(), calendar).map(|returns| returns.over(&sessions))
}

/// Why the index's returns were not read: its archived bars, or the series they fold into.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum IndexUnread {
    #[error("{0}")]
    Bars(IndexReadRefusal),
    #[error("{0}")]
    Series(SeriesRefusal),
}

/// The sessions the trader traded before `today`: every one it shipped a journal for on or after the books'
/// `inception`, the listing the live record's ledger is checked against.
pub fn traded_sessions(
    shipped: &BTreeSet<SessionDate>,
    inception: SessionDate,
    today: SessionDate,
) -> BTreeSet<SessionDate> {
    shipped
        .iter()
        .copied()
        .filter(|session| (inception..today).contains(session))
        .collect()
}

/// The ledger's sessions before today against the boot listing of sessions shipped since inception, in both
/// directions; journaled even when both are empty, so a reader tells a check that found none from no check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradedSessionsCompared {
    listed: usize,
    /// Listed at boot, with no ledger row.
    unledgered: BTreeSet<SessionDate>,
    /// A ledger row before today, not listed at boot.
    unlisted: BTreeSet<SessionDate>,
}

impl TradedSessionsCompared {
    /// `listed` at boot against the sessions of `rows` before `today`.
    pub fn of(listed: &BTreeSet<SessionDate>, rows: &[LedgerRow], today: SessionDate) -> Self {
        let ledgered: BTreeSet<SessionDate> = rows
            .iter()
            .map(LedgerRow::session)
            .filter(|session| *session < today)
            .collect();
        Self {
            listed: listed.len(),
            unledgered: listed.difference(&ledgered).copied().collect(),
            unlisted: ledgered.difference(listed).copied().collect(),
        }
    }

    /// Whether the two listings agree.
    pub fn agrees(&self) -> bool {
        self.unledgered.is_empty() && self.unlisted.is_empty()
    }
}

/// The index's Sharpe over `risk_free` on the sessions `index` measured, read through `through`'s close: the last
/// session of the window it was read over, whether or not the fund traded it.
pub fn index_sharpe(
    index: &Series,
    risk_free: &Series,
    through: SessionDate,
) -> IndexSharpeReading {
    match sharpe(index, risk_free) {
        Ok(read) => IndexSharpeReading::Read(IndexSharpe::read(read, through)),
        Err(cause) => IndexSharpeReading::Refused { cause },
    }
}

/// The account a ledger was kept on, which decides whether its equity is net of fees.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum LedgerAccount {
    Paper,
    Live,
}

/// Whether a ledger's equity has its fees taken out: a live account is charged them, while the paper account charges
/// none, so a paper record reads gross of the fees the strategy would pay.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum FeesInEquity {
    InEquity,
    Unmodeled,
}

impl LedgerAccount {
    /// The account `paper` attests, or the live account when it attests none.
    pub fn of(paper: Option<Paper>) -> Self {
        match paper {
            Some(_) => Self::Paper,
            None => Self::Live,
        }
    }

    pub fn fees(self) -> FeesInEquity {
        match self {
            Self::Paper => FeesInEquity::Unmodeled,
            Self::Live => FeesInEquity::InEquity,
        }
    }
}

/// The live record, or why it was not read: from its inputs, or because the index or the rate could not be fetched.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveRecordReading {
    Read(Box<LiveRecord>),
    Unread { cause: LiveRecordUnread },
    IndexUnread { cause: IndexReadRefusal },
    RiskFreeUnread { cause: RiskFreeRefusal },
}

/// Why the daily risk-free rates were not read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum RiskFreeRefusal {
    #[error("no session to read a rate for")]
    NoSessions,
    /// The yields' provider is not configured on this host, by the variable named.
    #[error("{variable} is not usable")]
    Unconfigured { variable: String },
    #[error("the yields were not fetched: {0}")]
    Fetch(FetchError),
    #[error("the rates were refused: {0}")]
    Rates(SeriesRefusal),
}

/// Why a live record carries no interval on its margin.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum IntervalUnread {
    #[error("no Sharpe beside the index: {0}")]
    Index(BesideIndexRefusal),
    #[error("no error on the margin: {0}")]
    Error(MarginErrorRefusal),
    #[error(transparent)]
    Residual(ResidualUnread),
}

/// Why no live record could be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum LiveRecordRefusal {
    #[error("no session has a measured return, of {undefined} read")]
    NoSessions { undefined: usize },
}

/// The live record of `returns`, the Sharpe beside `index` over exactly the sessions measured, both over `risk_free`,
/// with the result's fit on the index's.
pub fn live_record(
    returns: &Series,
    index: &Series,
    risk_free: &Series,
) -> Result<LiveRecord, LiveRecordRefusal> {
    let measured: Vec<(SessionDate, f64)> = returns
        .readings()
        .iter()
        .filter_map(|(session, reading)| reading.map(|reading| (*session, reading)))
        .collect();
    let undefined = returns.readings().len() - measured.len();
    let worst = measured
        .iter()
        .fold(
            None::<WorstSession>,
            |worst, (session, reading)| match worst {
                Some(worst) if worst.reading <= *reading => Some(worst),
                Some(_) | None => Some(WorstSession {
                    session: *session,
                    reading: *reading,
                }),
            },
        )
        .ok_or(LiveRecordRefusal::NoSessions { undefined })?;
    let count = measured.len() as f64;
    let losing = measured
        .iter()
        .filter(|(_, reading)| *reading < 0.0)
        .count();
    let through = *returns
        .readings()
        .keys()
        .next_back()
        .expect("a measured session was read");
    Ok(LiveRecord {
        through,
        sessions: measured.len(),
        undefined,
        mean_return: measured.iter().map(|(_, reading)| reading).sum::<f64>() / count,
        geometric_mean_return: SinceSchema::Recorded(GeometricMean::of(&measured)),
        losing_share: losing as f64 / count,
        worst,
        drawdown: drawdown(&measured),
        margin: match beside_index(returns, index, risk_free) {
            Ok(beside) => match beside.residual() {
                SinceSchema::Recorded(ResidualReading::Read(_)) => {
                    match margin_error(returns, index, risk_free, beside.passive_alternative()) {
                        Ok((error, beta)) => MarginReading::Read {
                            beside,
                            error,
                            beta: SinceSchema::Recorded(beta),
                        },
                        Err(cause) => MarginReading::Unerrored { beside, cause },
                    }
                }
                SinceSchema::Recorded(ResidualReading::Refused { .. }) | SinceSchema::Predated => {
                    MarginReading::Unfit { beside }
                }
            },
            Err(cause) => MarginReading::Refused { cause },
        },
    })
}

/// The live record of the ledger's `rows` through the last session `index` reads, since the index's newest session
/// is archived only after the run that keeps the books ends; an interior session the index lacks is still refused.
pub fn recorded(
    rows: &[LedgerRow],
    index: &Series,
    risk_free: &Series,
) -> Result<LiveRecord, LiveRecordUnread> {
    let through = index
        .readings()
        .keys()
        .next_back()
        .copied()
        .ok_or(LiveRecordUnread::NoIndex)?;
    let kept: Vec<LedgerRow> = rows
        .iter()
        .filter(|row| row.session() <= through)
        .cloned()
        .collect();
    let returns = returns(&kept).map_err(LiveRecordUnread::Series)?;
    live_record(&returns, index, risk_free).map_err(LiveRecordUnread::Record)
}

/// Why `recorded` read no live record.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum LiveRecordUnread {
    #[error("the index has no session to read the record through")]
    NoIndex,
    #[error("the ledger's returns were refused: {0}")]
    Series(SeriesRefusal),
    #[error("{0}")]
    Record(LiveRecordRefusal),
}

/// The block errors of the annualized residual margin and of the beta, each read by `coarsen` as a mean's error from
/// each session's influence on it and quoted with week admitted, the only grouping of one reading per session that
/// spans sessions: the residual's influence on its Sharpe (`(x − μ)/σ − S/2 · ((x − μ)²/σ² − 1)`), plus the fitted
/// beta's through the Sharpe's slope in it, `−x̄/σ`, less the index's where the index is the passive bar, and the
/// beta's `n (x − x̄) ε / Σ(x − x̄)²`, `ε` the fit's centered residual.
fn margin_error(
    returns: &Series,
    index: &Series,
    risk_free: &Series,
    passive: Passive,
) -> Result<(Clustered, Clustered), MarginErrorRefusal> {
    let (margin, beta) = margin_coarsenings(returns, index, risk_free, passive)?;
    let quoted = |coarsening: Coarsening| {
        coarsening
            .quoted_by_week()
            .map_err(|refusal| match refusal {
                QuotedRefusal::TooFewBlocks { most_blocks } => {
                    MarginErrorRefusal::TooFewBlocks { most_blocks }
                }
            })
    };
    Ok((quoted(margin)?, quoted(beta)?))
}

/// Every grouping's error of the residual margin's readings and of the beta's; a measured session without an index
/// return or a rate is refused.
fn margin_coarsenings(
    returns: &Series,
    index: &Series,
    risk_free: &Series,
    passive: Passive,
) -> Result<(Coarsening, Coarsening), MarginErrorRefusal> {
    let mut excess: Vec<(SessionDate, f64, f64)> = Vec::new();
    for (session, reading) in returns.readings() {
        let reading = match reading {
            Some(reading) => *reading,
            None => continue,
        };
        let rate = risk_free
            .readings()
            .get(session)
            .copied()
            .flatten()
            .ok_or(MarginErrorRefusal::RiskFreeMissing { session: *session })?;
        let index = index
            .readings()
            .get(session)
            .copied()
            .flatten()
            .ok_or(MarginErrorRefusal::IndexMissing { session: *session })?;
        excess.push((*session, reading - rate, index - rate));
    }
    let count = excess.len() as f64;
    let fit = Fit::of(
        &excess
            .iter()
            .map(|(_, result, index)| (*index, *result))
            .collect::<Vec<_>>(),
    );
    let left = excess
        .iter()
        .map(|(_, result, index)| result - fit.beta * index);
    let residual = influences(left.clone());
    let (_, residual_deviation) = mean_and_deviation(left);
    let index_influences: Vec<f64> = match passive {
        Passive::Index => influences(excess.iter().map(|(_, _, index)| *index)),
        Passive::Cash => vec![0.0; excess.len()],
    };
    let beta_influences: Vec<f64> = excess
        .iter()
        .map(|(_, result, index)| {
            let centered = index - fit.mean_index;
            let fitted = result - fit.mean_result - fit.beta * centered;
            count * centered * fitted / fit.index_variation
        })
        .collect();
    let margin = excess
        .iter()
        .zip(residual.iter().zip(&index_influences).zip(&beta_influences))
        .map(|((session, ..), ((residual, index), beta))| {
            let through_beta = -fit.mean_index / residual_deviation * beta;
            (
                session.regular_close(),
                Some((residual + through_beta - index) * SESSIONS_PER_YEAR.sqrt()),
            )
        });
    let beta = excess
        .iter()
        .zip(&beta_influences)
        .map(|((session, ..), beta)| (session.regular_close(), Some(*beta)));
    let coarsened = |readings: Vec<_>| {
        let observations = Observations::book(readings).map_err(blocks_refused)?;
        coarsen(&observations).map_err(blocks_refused)
    };
    Ok((coarsened(margin.collect())?, coarsened(beta.collect())?))
}

/// A refusal of the margin's readings as the cause the record carries.
fn blocks_refused(refusal: BlocksRefusal) -> MarginErrorRefusal {
    match refusal {
        BlocksRefusal::OutOfRange { at, value, .. } => match value.is_finite() {
            true => MarginErrorRefusal::BeyondBound {
                session: SessionDate::at(at),
                value,
            },
            false => MarginErrorRefusal::NotFinite {
                session: SessionDate::at(at),
            },
        },
        BlocksRefusal::TooFewMeasured { measured } => {
            MarginErrorRefusal::TooFewMeasured { measured }
        }
        BlocksRefusal::NotOneWay { grouping } => MarginErrorRefusal::NotOneWay { grouping },
        BlocksRefusal::OneBlock { grouping } => MarginErrorRefusal::OneBlock { grouping },
    }
}

/// The mean of `values` and their sample deviation.
fn mean_and_deviation(values: impl Iterator<Item = f64> + Clone) -> (f64, f64) {
    let count = values.clone().count() as f64;
    let mean = values.clone().sum::<f64>() / count;
    let variance = values.map(|value| (value - mean).powi(2)).sum::<f64>() / (count - 1.0);
    (mean, variance.sqrt())
}

/// Each daily excess return's influence on the daily Sharpe of all of them, over their sample deviation.
fn influences(excess: impl Iterator<Item = f64> + Clone) -> Vec<f64> {
    let (mean, deviation) = mean_and_deviation(excess.clone());
    let sharpe = mean / deviation;
    excess
        .map(|value| {
            let standardized = (value - mean) / deviation;
            standardized - sharpe / 2.0 * (standardized * standardized - 1.0)
        })
        .collect()
}

/// The deepest drawdown of `measured` compounded from the starting capital, and the first session it climbed back to
/// that drawdown's peak.
fn drawdown(measured: &[(SessionDate, f64)]) -> Drawdown {
    let mut compounded = Vec::with_capacity(measured.len());
    let (mut value, mut peak) = (1.0_f64, 1.0_f64);
    let mut deepest: Option<(usize, f64, f64)> = None;
    for (index, (_, reading)) in measured.iter().enumerate() {
        value *= 1.0 + reading;
        peak = peak.max(value);
        compounded.push(value);
        let depth = value / peak - 1.0;
        match deepest {
            Some((_, deepest, _)) if deepest <= depth => {}
            Some(_) | None if depth < 0.0 => deepest = Some((index, depth, peak)),
            Some(_) | None => {}
        }
    }
    match deepest {
        None => Drawdown::Never,
        Some((trough, depth, peak)) => Drawdown::From {
            trough: measured[trough].0,
            depth,
            recovery: compounded
                .iter()
                .enumerate()
                .skip(trough + 1)
                .find(|(_, value)| **value >= peak)
                .map_or(Recovery::Open, |(index, _)| {
                    Recovery::Recovered(measured[index].0)
                }),
        },
    }
}

impl WorstSession {
    pub fn session(self) -> SessionDate {
        self.session
    }

    pub fn reading(self) -> f64 {
        self.reading
    }
}

impl LiveRecord {
    pub fn through(self) -> SessionDate {
        self.through
    }

    pub fn sessions(self) -> usize {
        self.sessions
    }

    pub fn undefined(self) -> usize {
        self.undefined
    }

    pub fn mean_return(self) -> f64 {
        self.mean_return
    }

    /// The compounded mean return, or `Predated` on a record journaled before it was.
    pub fn geometric_mean_return(self) -> SinceSchema<GeometricMean> {
        self.geometric_mean_return
    }

    pub fn losing_share(self) -> f64 {
        self.losing_share
    }

    pub fn worst(self) -> WorstSession {
        self.worst
    }

    pub fn drawdown(self) -> Drawdown {
        self.drawdown
    }

    /// The Sharpe beside the index, or why it was never read.
    pub fn index(self) -> IndexReading {
        match self.margin {
            MarginReading::Read { beside, .. }
            | MarginReading::Unerrored { beside, .. }
            | MarginReading::Unfit { beside } => IndexReading::Read(beside),
            MarginReading::Refused { cause } => IndexReading::Refused { cause },
        }
    }

    pub fn margin(self) -> MarginReading {
        self.margin
    }

    /// The margin's interval at one test's two-sided bar against its block error's degrees of freedom.
    pub fn interval(self) -> Result<MarginInterval, IntervalUnread> {
        match self.margin {
            MarginReading::Read { beside, error, .. } => Ok(MarginInterval {
                margin: beside.margin().map_err(IntervalUnread::Residual)?,
                standard_error: error.standard_error(),
                half_width: Haircut::new(NonZeroU32::MIN)
                    .required_standard_errors(error.degrees_of_freedom())
                    * error.standard_error(),
            }),
            MarginReading::Unerrored { cause, .. } => Err(IntervalUnread::Error(cause)),
            MarginReading::Unfit { beside } => match beside.residual() {
                SinceSchema::Recorded(ResidualReading::Refused { cause }) => {
                    Err(IntervalUnread::Residual(ResidualUnread::Refused(cause)))
                }
                SinceSchema::Predated => Err(IntervalUnread::Residual(ResidualUnread::Predated)),
                SinceSchema::Recorded(ResidualReading::Read(_)) => {
                    unreachable!("live_record and the decoder build an unfit reading only unread")
                }
            },
            MarginReading::Refused { cause } => Err(IntervalUnread::Index(cause)),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;
    use crate::common::book::Cash;
    use crate::common::capital::Units;
    use crate::common::couplings::LookbackSessions;
    use crate::common::energy::SharpeHundredths;
    use crate::common::laboratory::sharpe::{BesideIndexRefusal, SharpeRefusal};

    fn day(of: u64) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, 1).unwrap() + chrono::Days::new(of))
    }

    /// Thanksgiving week 2026 as the market published it, a holiday on the 26th and a half-day on the 27th, with the
    /// Monday before it.
    fn thanksgiving_week() -> TradingCalendar {
        use crate::common::time::SessionRange;
        use crate::common::time::calendar::TradingSession;
        let date = |day| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, day).unwrap());
        let session = |day, close| {
            TradingSession::new(
                date(day),
                chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                chrono::NaiveTime::from_hms_opt(close, 0, 0).unwrap(),
            )
            .unwrap()
        };
        TradingCalendar::new(
            vec![
                session(23, 16),
                session(24, 16),
                session(25, 16),
                session(27, 13),
                session(30, 16),
            ],
            SessionRange::new(date(23), date(30)).unwrap(),
        )
        .unwrap()
    }

    /// On Monday the 30th a lookback of three reads Tuesday, Wednesday and the half-day Friday through Friday's
    /// close, with the Monday before them on the calendar for Tuesday's return, whatever the fund traded; a lookback
    /// the calendar cannot fill with the session before it refuses with the count held rather than reading a shorter
    /// window, and the index reads the window a priced fit carries or the reason a fit carries none.
    #[test]
    fn test_the_index_reads_the_fit_s_window_or_why_it_has_none() {
        let calendar = thanksgiving_week();
        let date = |day| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, day).unwrap());
        let lookback = |periods| LookbackSessions::try_from(periods).unwrap();
        let window = FitWindow::of(&calendar, date(30), lookback(3)).unwrap();
        assert_eq!(window.sessions(), &[date(24), date(25), date(27)]);
        assert_eq!(window.read(), &[date(23), date(24), date(25), date(27)]);
        assert_eq!(window.through(), date(27));
        let short = CouplingsRefusal::CalendarShort {
            sessions: 4,
            lookback: lookback(4),
        };
        assert_eq!(
            FitWindow::of(&calendar, date(30), lookback(4)),
            Err(short.clone())
        );
        assert_eq!(
            FitWindow::of(&calendar, date(24), lookback(3)),
            Err(CouplingsRefusal::CalendarShort {
                sessions: 1,
                lookback: lookback(3),
            })
        );
        assert_eq!(
            FitWindow::of(&calendar, date(23), lookback(3)),
            Err(CouplingsRefusal::NoPreviousSession { today: date(23) })
        );
        let size = crate::common::couplings::UniverseSize::try_from(10).unwrap();
        assert_eq!(
            index_window(&CouplingsFit::Declared),
            Err(IndexSharpeReading::CouplingsDeclared)
        );
        assert_eq!(
            index_window(&CouplingsFit::Refused {
                size,
                lookback: lookback(4),
                cause: short.clone(),
            }),
            Err(IndexSharpeReading::FitRefused { cause: short })
        );
    }

    /// The seam from the fit's window to its priced Sharpe: a lookback of 120 on 125 sessions of the index's bars
    /// fetches the window and the session before it, measures exactly 120 returns with the window's first and last
    /// among them, and reads a Sharpe through the window's last close that is fresh for a covariance fitted over it.
    #[test]
    fn test_the_index_is_priced_over_the_fit_s_window_and_fresh_for_its_covariance() {
        use crate::common::couplings::fit_as_of;
        use crate::common::couplings::fixtures::{calendar, daily_bar, session};
        use crate::common::laboratory::sharpe::index_sessions;

        let calendar = calendar(125);
        let window = FitWindow::of(
            &calendar,
            session(124),
            LookbackSessions::try_from(120).unwrap(),
        )
        .unwrap();
        assert_eq!(
            (window.sessions()[0], window.through()),
            (session(4), session(123))
        );
        let fetched = index_sessions(window.sessions(), &calendar);
        assert_eq!(fetched, window.read());
        let bars: BTreeMap<SessionDate, Partition<TradeBar>> = fetched
            .iter()
            .enumerate()
            .map(|(index, on)| {
                let close = 400.0 + index as f64 + if index % 3 == 0 { 2.0 } else { 0.0 };
                let bar = daily_bar(&INDEX.symbol(), *on, close);
                (*on, Partition::try_from(vec![bar]).unwrap())
            })
            .collect();
        let index = index_returns_over(&bars, window.sessions(), &calendar).unwrap();
        let measured: Vec<SessionDate> = index
            .readings()
            .iter()
            .filter(|(_, reading)| reading.is_some())
            .map(|(on, _)| *on)
            .collect();
        assert_eq!(measured.len(), 120);
        assert_eq!((measured[0], measured[119]), (session(4), session(123)));
        let rates = Series::new(window.sessions().iter().map(|on| (*on, Some(0.0001)))).unwrap();
        let IndexSharpeReading::Read(sharpe) = index_sharpe(&index, &rates, window.through())
        else {
            panic!("the window prices the index")
        };
        let known_at = fit_as_of(window.through()) - chrono::TimeDelta::seconds(1);
        assert!(sharpe.no_older_than(known_at).is_ok());
        assert!(
            sharpe
                .no_older_than(known_at + chrono::TimeDelta::days(1))
                .is_err()
        );
    }

    /// The readings the boot journals carry their stored names, and every reading journaled before the window was the
    /// fit's still decodes.
    #[test]
    fn test_the_index_sharpe_readings_keep_their_stored_names() {
        let refused = IndexSharpeReading::FitRefused {
            cause: CouplingsRefusal::CalendarShort {
                sessions: 3,
                lookback: LookbackSessions::try_from(120).unwrap(),
            },
        };
        assert_eq!(
            serde_json::to_string(&IndexSharpeReading::CouplingsDeclared).unwrap(),
            r#""couplings_declared""#
        );
        assert_eq!(
            serde_json::to_string(&refused).unwrap(),
            r#"{"fit_refused":{"cause":{"refusal":"calendar_short","sessions":3,"lookback":120}}}"#
        );
        assert_eq!(
            serde_json::from_str::<IndexSharpeReading>(&serde_json::to_string(&refused).unwrap())
                .unwrap(),
            refused
        );
        let stored = r#"{"refused":{"cause":{"too_few_sessions":{"count":1,"minimum":60}}}}"#;
        assert_eq!(
            serde_json::from_str::<IndexSharpeReading>(stored).unwrap(),
            IndexSharpeReading::Refused {
                cause: SharpeRefusal::TooFewSessions {
                    count: 1,
                    minimum: 60
                }
            }
        );
        let decoded = |stored: &str| serde_json::from_str::<IndexSharpeReading>(stored).unwrap();
        assert_eq!(
            [
                decoded(r#"{"sessions_unlisted":{"cause":"x"}}"#),
                decoded(r#""no_sessions""#),
                decoded(r#""inception_unknown""#),
                decoded(r#"{"attribution_unread":{"cause":"x"}}"#),
                decoded(r#"{"calendar_unread":{"cause":{"malformed":{"reason":"x"}}}}"#),
            ],
            [
                IndexSharpeReading::SessionsUnlisted {
                    cause: "x".to_string()
                },
                IndexSharpeReading::NoSessions,
                IndexSharpeReading::InceptionUnknown,
                IndexSharpeReading::AttributionUnread {
                    cause: "x".to_string()
                },
                IndexSharpeReading::CalendarUnread {
                    cause: FetchError::Malformed {
                        reason: "x".to_string()
                    }
                },
            ]
        );
    }

    /// A listing refused at boot is journaled under its stored names, so a reader tells a listing that failed from books
    /// never kept.
    #[test]
    fn test_a_traded_listing_refusal_keeps_its_stored_names() {
        let refusals = [
            TradedListingUnread::SessionsUnlisted {
                cause: "x".to_string(),
            },
            TradedListingUnread::InceptionUnknown,
            TradedListingUnread::AttributionUnread {
                cause: "x".to_string(),
            },
        ];
        let stored: Vec<String> = refusals
            .iter()
            .map(|refusal| serde_json::to_string(refusal).unwrap())
            .collect();
        assert_eq!(
            stored,
            [
                r#"{"sessions_unlisted":{"cause":"x"}}"#,
                r#""inception_unknown""#,
                r#"{"attribution_unread":{"cause":"x"}}"#,
            ]
        );
        for (refusal, stored) in refusals.iter().zip(&stored) {
            assert_eq!(
                &serde_json::from_str::<TradedListingUnread>(stored).unwrap(),
                refusal
            );
        }
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    /// A ledger row of `equity` and `flow` dollars and `units` millionths of a unit.
    fn row(of: u64, equity: i128, flow: i128, units: i128) -> LedgerRow {
        LedgerRow::new(
            day(of),
            dollars(equity),
            dollars(flow),
            Units::from_millionths(units),
        )
    }

    fn series(readings: &[f64]) -> Series {
        Series::new(
            readings
                .iter()
                .enumerate()
                .map(|(index, reading)| (day(index as u64), Some(*reading))),
        )
        .unwrap()
    }

    fn close(left: f64, right: f64) -> bool {
        (left - right).abs() < 1e-12
    }

    /// A flat account that receives a $10,000 deposit earned nothing, though its equity rose half again.
    #[test]
    fn test_a_deposit_into_a_flat_account_is_no_return() {
        let previous = row(0, 20_000, 0, 200_000_000);
        assert_eq!(
            session_return(&previous, &row(1, 30_000, 10_000, 300_000_000)),
            Some(0.0)
        );
        assert_eq!(
            session_return(&previous, &row(1, 19_000, -1_000, 190_000_000)),
            Some(0.0)
        );
        let earned = session_return(&previous, &row(1, 20_200, 0, 200_000_000)).unwrap();
        assert!(close(earned, 0.01), "{earned}");
        assert_eq!(
            session_return(&row(0, 0, 0, 0), &row(1, 100, 100, 1_000_000)),
            None
        );
        assert_eq!(
            session_return(&row(0, -5, 0, 1_000_000), &row(1, 100, 0, 1_000_000)),
            None
        );
        assert_eq!(session_return(&previous, &row(1, 0, -20_000, 0)), None);
    }

    /// A $100 deposit on a session that earned 10% buys 0.909091 units at $110, rounded up a millionth, so the price
    /// per unit, and the return the metrics read, rises a hair less than 10%.
    #[test]
    fn test_a_return_is_the_price_per_unit_after_its_flows_rounding() {
        let reading = session_return(
            &row(0, 1_000, 0, 10_000_000),
            &row(1, 1_200, 100, 10_909_091),
        )
        .unwrap();
        assert!(
            (reading - 0.099_999_990_833_333_4).abs() < 1e-15,
            "{reading}"
        );
    }

    /// The ledger's rows read as returns that match the price per unit's own: 10% on the second session, and 10% on
    /// the third under a $121 deposit that bought one unit at $121.
    #[test]
    fn test_the_ledgers_returns_are_its_price_per_unit_changes() {
        let rows = [
            row(3, 1_000, 0, 10_000_000),
            row(4, 1_100, 0, 10_000_000),
            row(5, 1_331, 121, 11_000_000),
        ];
        let read = returns(&rows).unwrap();
        let sessions: Vec<SessionDate> = read.readings().keys().copied().collect();
        assert_eq!(sessions, [day(4), day(5)]);
        for (pair, reading) in rows.windows(2).zip(read.readings().values()) {
            let moved = pair[1].price_per_unit().unwrap() / pair[0].price_per_unit().unwrap() - 1.0;
            assert!(close(reading.unwrap(), 0.1), "{reading:?}");
            assert!(
                close(reading.unwrap(), moved),
                "{reading:?} against {moved}"
            );
        }
        assert_eq!(returns(&rows[..1]).unwrap(), Series::default());
    }

    #[test]
    fn test_the_live_record_reads_its_known_answers() {
        let record = live_record(
            &series(&[0.10, -0.20, 0.05, 0.25]),
            &series(&[0.0; 4]),
            &series(&[0.0; 4]),
        )
        .unwrap();
        assert_eq!((record.sessions(), record.undefined()), (4, 0));
        assert!(close(record.mean_return(), 0.05));
        assert!(close(record.losing_share(), 0.25));
        assert_eq!(record.worst().session(), day(1));
        assert!(close(record.worst().reading(), -0.20));
        match record.drawdown() {
            Drawdown::From {
                trough,
                depth,
                recovery,
            } => {
                assert_eq!((trough, recovery), (day(1), Recovery::Recovered(day(3))));
                assert!(close(depth, -0.2), "{depth}");
            }
            Drawdown::Never => panic!("the series fell"),
        }
        assert_eq!(
            record.index(),
            IndexReading::Refused {
                cause: BesideIndexRefusal::Result(SharpeRefusal::TooFewSessions {
                    count: 4,
                    minimum: 60
                })
            }
        );
    }

    /// A first loss from the starting capital, then a deeper fall from a later peak, still open; a session that went
    /// unmeasured is left out of every reading.
    #[test]
    fn test_the_deepest_of_two_drawdowns_is_read_and_left_open() {
        let mut readings: Vec<(SessionDate, Option<f64>)> = [-0.1, 0.2, -0.3, 0.0]
            .iter()
            .enumerate()
            .map(|(index, reading)| (day(index as u64), Some(*reading)))
            .collect();
        readings.push((day(4), None));
        let record = live_record(
            &Series::new(readings).unwrap(),
            &series(&[0.0; 5]),
            &series(&[0.0; 5]),
        )
        .unwrap();
        assert_eq!((record.sessions(), record.undefined()), (4, 1));
        assert!(close(record.losing_share(), 0.5));
        match record.drawdown() {
            Drawdown::From {
                trough,
                depth,
                recovery,
            } => {
                assert_eq!((trough, recovery), (day(2), Recovery::Open));
                assert!(close(depth, -0.3), "{depth}");
            }
            Drawdown::Never => panic!("the series fell"),
        }
        let rising = live_record(
            &series(&[0.01, 0.0, 0.02]),
            &series(&[0.0; 3]),
            &series(&[0.0; 3]),
        );
        assert_eq!(rising.map(LiveRecord::drawdown), Ok(Drawdown::Never));
        assert_eq!(
            live_record(
                &Series::new([(day(0), None)]).unwrap(),
                &series(&[0.0]),
                &series(&[0.0])
            ),
            Err(LiveRecordRefusal::NoSessions { undefined: 1 })
        );
    }

    /// From sixty sessions the Sharpe is read beside the index's over the same sessions, the index alternating in pairs
    /// so the result is not wholly explained by it.
    #[test]
    fn test_the_sharpe_is_read_beside_the_index_from_sixty_sessions() {
        let alternate = |high: f64, low: f64, period: usize| -> Vec<f64> {
            (0..60)
                .map(|index| match index % period < period / 2 {
                    true => high,
                    false => low,
                })
                .collect()
        };
        let record = live_record(
            &series(&alternate(0.002, 0.0, 2)),
            &series(&alternate(0.003, -0.001, 4)),
            &series(&[0.0; 60]),
        )
        .unwrap();
        match record.index() {
            IndexReading::Read(beside) => {
                assert!((beside.result().annualized() - 15.74166446091391).abs() < 1e-9);
                assert_eq!(beside.index().sessions(), 60);
            }
            IndexReading::Refused { cause } => panic!("{cause}"),
        }
    }

    /// Sixty sessions alternating +20bp and 0 beside an index alternating +10bp twice and -10bp twice, at a zero rate:
    /// each session's influence on the margin is 0, -2c, +2c or 0 with c² = 59/60, so the margin's daily error is
    /// √(2/60) and its annualized error √(252 × 2/60) = √8.4, read at t(0.975, 59) = 2.000995.
    fn patterned(sessions: usize) -> LiveRecord {
        let result: Vec<f64> = (0..sessions)
            .map(|index| if index % 2 == 0 { 0.002 } else { 0.0 })
            .collect();
        let index: Vec<f64> = (0..sessions)
            .map(|index| if index % 4 < 2 { 0.001 } else { -0.001 })
            .collect();
        live_record(
            &series(&result),
            &series(&index),
            &series(&vec![0.0; sessions]),
        )
        .unwrap()
    }

    #[test]
    fn test_the_margin_carries_its_block_error_and_interval() {
        let interval = patterned(60).interval().unwrap();
        assert!(
            (interval.margin() - 15.74166446091391).abs() < 1e-9,
            "{interval:?}"
        );
        assert!(
            (interval.standard_error() - 2.898275349237888).abs() < 1e-9,
            "{interval:?}"
        );
        assert!(
            (interval.lower() - (15.74166446091391 - 5.799435578)).abs() < 1e-5,
            "{interval:?}"
        );
        assert!(
            (interval.upper() - (15.74166446091391 + 5.799435578)).abs() < 1e-5,
            "{interval:?}"
        );
        match patterned(60).margin() {
            MarginReading::Read { error, .. } => {
                assert_eq!(
                    (error.blocks(), error.degrees_of_freedom().value()),
                    (60, 59.0)
                );
            }
            MarginReading::Unerrored { cause, .. } => panic!("{cause}"),
            MarginReading::Unfit { beside } => panic!("{beside:?}"),
            MarginReading::Refused { cause } => panic!("{cause}"),
        }
    }

    /// The patterned record's index explains none of it, so its beta is nothing; each session's influence on the beta,
    /// `n (x − x̄) ε / Σ(x − x̄)²` with `x` at ±10bp in pairs and `ε` at ±10bp alternating, is ±1, so its error is
    /// `√(60/59) / √60 = 1/√59`. The compounded mean of +20bp and nothing in turn is `√1.002 − 1`, under the
    /// arithmetic 10bp.
    #[test]
    fn test_the_record_reads_its_beta_with_an_error_and_its_compounded_mean() {
        let record = patterned(60);
        let MarginReading::Read {
            beside,
            beta: SinceSchema::Recorded(beta),
            ..
        } = record.margin()
        else {
            panic!("{record:?}");
        };
        let SinceSchema::Recorded(ResidualReading::Read(residual)) = beside.residual() else {
            panic!("{beside:?}");
        };
        assert!(residual.beta().abs() < 1e-12, "{residual:?}");
        assert_eq!(
            (beta.blocks(), beta.degrees_of_freedom().value()),
            (60, 59.0)
        );
        assert!(
            (beta.standard_error() - 0.13018891098082389).abs() < 1e-9,
            "{beta:?}"
        );
        match record.geometric_mean_return() {
            SinceSchema::Recorded(GeometricMean::Read { mean_return }) => {
                assert!(
                    (mean_return - 0.000999500499375916).abs() < 1e-15,
                    "{mean_return}"
                );
            }
            other @ (SinceSchema::Recorded(GeometricMean::Ruined { .. })
            | SinceSchema::Predated) => {
                panic!("{other:?}")
            }
        }
        let ruined = live_record(
            &series(&[0.01, -1.0, 0.02]),
            &series(&[0.0; 3]),
            &series(&[0.0; 3]),
        )
        .unwrap();
        assert_eq!(
            ruined.geometric_mean_return(),
            SinceSchema::Recorded(GeometricMean::Ruined {
                session: day(1),
                reading: -1.0
            })
        );
    }

    /// Adding three times the index to the patterned record moves its beta to three and leaves the residual, so the
    /// residual margin, its error and the beta's error are the patterned record's own: 15.74, 2.898 and `1/√59`.
    #[test]
    fn test_the_margin_error_is_read_on_the_residual() {
        let result: Vec<f64> = (0..60)
            .map(|at| {
                let index = if at % 4 < 2 { 0.001 } else { -0.001 };
                let base = if at % 2 == 0 { 0.002 } else { 0.0 };
                base + 3.0 * index
            })
            .collect();
        let index: Vec<f64> = (0..60)
            .map(|at| if at % 4 < 2 { 0.001 } else { -0.001 })
            .collect();
        let record = live_record(&series(&result), &series(&index), &series(&[0.0; 60])).unwrap();
        let MarginReading::Read {
            beside,
            beta: SinceSchema::Recorded(beta),
            ..
        } = record.margin()
        else {
            panic!("{record:?}");
        };
        let SinceSchema::Recorded(ResidualReading::Read(residual)) = beside.residual() else {
            panic!("{beside:?}");
        };
        assert!((residual.beta() - 3.0).abs() < 1e-9, "{residual:?}");
        assert!(
            (beta.standard_error() - 0.13018891098082389).abs() < 1e-9,
            "{beta:?}"
        );
        let interval = record.interval().unwrap();
        assert!(
            (interval.margin() - 15.74166446091391).abs() < 1e-6,
            "{interval:?}"
        );
        assert!(
            (interval.standard_error() - 2.898275349237888).abs() < 1e-6,
            "{interval:?}"
        );
    }

    /// A record the index wholly explains keeps its Sharpes beside the index, computes no error for a residual that
    /// was not read, and carries that refusal as why it has no interval.
    #[test]
    fn test_a_record_whose_residual_is_refused_carries_no_error() {
        let index: Vec<f64> = (0..60)
            .map(|at| if at % 4 < 2 { 0.001 } else { -0.001 })
            .collect();
        let scaled: Vec<f64> = index.iter().map(|value| 3.0 * value).collect();
        let record = live_record(&series(&scaled), &series(&index), &series(&[0.0; 60])).unwrap();
        let MarginReading::Unfit { beside } = record.margin() else {
            panic!("{record:?}");
        };
        let cause = SharpeRefusal::NoDispersion { sessions: 60 };
        assert_eq!(
            beside.residual(),
            SinceSchema::Recorded(ResidualReading::Refused { cause })
        );
        assert_eq!(
            record.interval(),
            Err(IntervalUnread::Residual(ResidualUnread::Refused(cause)))
        );
        let journaled = serde_json::to_value(record).unwrap();
        assert_eq!(
            serde_json::from_value::<LiveRecord>(journaled).unwrap(),
            record
        );
    }

    /// A stored unfit reading whose residual was read is refused at decoding, since its interval would have no cause.
    #[test]
    fn test_an_unfit_reading_with_a_read_residual_is_refused() {
        let mut journaled = serde_json::to_value(patterned(60)).unwrap();
        let beside = journaled["margin"]["read"]["beside"].clone();
        assert!(beside["residual"]["read"].is_object(), "{beside}");
        journaled["margin"] = serde_json::json!({ "unfit": { "beside": beside } });
        let refused = serde_json::from_value::<LiveRecord>(journaled).unwrap_err();
        assert!(
            refused.to_string().contains(&FitButUnfit.to_string()),
            "{refused}"
        );
    }

    /// Sixty sessions of an index swinging 30bp, -10bp, 10bp and -20bp, or their mirror, at a 1bp rate, beside a book
    /// of 10bp a session, ±2 times the index and 20bp of alternating noise; the expectations are computed by hand from
    /// the fit, each Sharpe's influence `(x − μ)/σ − S/2 · ((x − μ)²/σ² − 1)` and the beta's `n (x − x̄) ε / Σ(x − x̄)²`.
    fn swinging(mirror: f64, beta: f64) -> LiveRecord {
        let index: Vec<f64> = (0..60)
            .map(|at| mirror * [0.003, -0.001, 0.001, -0.002][at % 4])
            .collect();
        let result: Vec<f64> = index
            .iter()
            .enumerate()
            .map(|(at, value)| 0.001 + beta * value + if at % 2 == 0 { 0.002 } else { -0.002 })
            .collect();
        live_record(&series(&result), &series(&index), &series(&[0.0001; 60])).unwrap()
    }

    /// Beside a falling index cash sets the bar, so the margin's error carries no index term: with the beta held fixed
    /// it would be the residual's own, 1.7969359325841718, and the fitted beta's slope `−x̄/σ` brings it to
    /// 1.7362587263870823. Beside the rising mirror the index sets the bar and its influences are taken off.
    #[test]
    fn test_the_margin_error_follows_the_passive_bar_and_the_fitted_beta() {
        let falling = swinging(-1.0, -2.0);
        let MarginReading::Read { beside, beta, .. } = falling.margin() else {
            panic!("{falling:?}");
        };
        let SinceSchema::Recorded(ResidualReading::Read(residual)) = beside.residual() else {
            panic!("{beside:?}");
        };
        assert!(
            (residual.beta() + 2.949152542372882).abs() < 1e-12,
            "{beside:?}"
        );
        assert!((residual.sharpe().annualized() - 7.0316036577725365).abs() < 1e-9);
        assert!((beside.index().annualized() + 2.8691462144686875).abs() < 1e-9);
        assert_eq!(beside.passive(), 0.0);
        let SinceSchema::Recorded(beta) = beta else {
            panic!("{falling:?}");
        };
        assert!(
            (beta.standard_error() - 0.03898091748629551).abs() < 1e-12,
            "{beta:?}"
        );
        let interval = falling.interval().unwrap();
        assert!(
            (interval.margin() - 7.0316036577725365).abs() < 1e-9,
            "{interval:?}"
        );
        assert!(
            (interval.standard_error() - 1.7362587263870823).abs() < 1e-9,
            "{interval:?}"
        );
        let rising = swinging(1.0, 2.0);
        let interval = rising.interval().unwrap();
        assert!(
            (interval.margin() - 17.07845838108707).abs() < 1e-9,
            "{interval:?}"
        );
        assert!(
            (interval.standard_error() - 2.7367952798559103).abs() < 1e-9,
            "{interval:?}"
        );
    }

    /// A record reads back as journaled, and one journaled before the residual, the beta's error and the compounded mean
    /// decodes with each predated and carries no interval rather than one on the raw margin.
    #[test]
    fn test_a_record_journaled_before_the_residual_is_predated() {
        let record = patterned(60);
        let journaled = serde_json::to_value(record).unwrap();
        assert_eq!(
            serde_json::from_value::<LiveRecord>(journaled.clone()).unwrap(),
            record
        );
        let mut predated = journaled;
        predated
            .as_object_mut()
            .unwrap()
            .remove("geometric_mean_return")
            .unwrap();
        let read = predated["margin"]["read"].as_object_mut().unwrap();
        read.remove("beta").unwrap();
        read["beside"]
            .as_object_mut()
            .unwrap()
            .remove("residual")
            .unwrap();
        let predated: LiveRecord = serde_json::from_value(predated).unwrap();
        assert_eq!(predated.geometric_mean_return(), SinceSchema::Predated);
        let MarginReading::Read { beside, beta, .. } = predated.margin() else {
            panic!("{predated:?}");
        };
        assert_eq!(
            (beta, beside.residual()),
            (SinceSchema::Predated, SinceSchema::Predated)
        );
        assert_eq!(
            predated.interval(),
            Err(IntervalUnread::Residual(ResidualUnread::Predated))
        );
    }

    /// Doubling the sessions shrinks the error by √2, to √4.2, and the interval with it, at t(0.975, 119) = 1.980100.
    #[test]
    fn test_the_interval_narrows_with_more_sessions() {
        let (short, long) = (
            patterned(60).interval().unwrap(),
            patterned(120).interval().unwrap(),
        );
        assert!((long.margin() - 15.8082257068907).abs() < 1e-9, "{long:?}");
        assert!(
            (long.standard_error() - 2.04939015319192).abs() < 1e-9,
            "{long:?}"
        );
        assert!(
            ((long.upper() - long.lower()) / 2.0 - 4.057997188).abs() < 1e-5,
            "{long:?}"
        );
        assert!(long.upper() - long.lower() < short.upper() - short.lower());
    }

    /// Below sixty sessions no Sharpe is read, so no interval; below the quoted block count the error itself is refused.
    #[test]
    fn test_too_few_sessions_carry_no_interval() {
        let result: Vec<f64> = (0..59)
            .map(|index| if index % 2 == 0 { 0.002 } else { 0.0 })
            .collect();
        let index: Vec<f64> = (0..59)
            .map(|index| if index % 4 < 2 { 0.001 } else { -0.001 })
            .collect();
        let record = live_record(&series(&result), &series(&index), &series(&[0.0; 59])).unwrap();
        assert_eq!(
            record.interval(),
            Err(IntervalUnread::Index(BesideIndexRefusal::Result(
                SharpeRefusal::TooFewSessions {
                    count: 59,
                    minimum: 60
                }
            )))
        );
        assert_eq!(
            margin_error(
                &series(&result[..19]),
                &series(&index[..19]),
                &series(&[0.0; 19]),
                Passive::Index
            ),
            Err(MarginErrorRefusal::TooFewBlocks { most_blocks: 19 })
        );
    }

    /// The record reads the ledger through the index's last session, the one archived before the books were kept.
    #[test]
    fn test_the_record_stops_at_the_index_s_last_session() {
        let rows = [
            row(0, 1_000, 0, 10_000_000),
            row(1, 1_100, 0, 10_000_000),
            row(2, 1_210, 0, 10_000_000),
            row(3, 1_331, 0, 10_000_000),
        ];
        let index = Series::new([(day(1), Some(0.0)), (day(2), Some(0.0))]).unwrap();
        let rates = series(&[0.0; 4]);
        let record = recorded(&rows, &index, &rates).unwrap();
        assert_eq!((record.through(), record.sessions()), (day(2), 2));
        assert!(close(record.mean_return(), 0.1), "{record:?}");
        assert_eq!(
            recorded(&rows, &Series::default(), &rates),
            Err(LiveRecordUnread::NoIndex)
        );
    }

    /// Sixty-one sessions whose index lacks an interior one: the record still reads, its margin refused at that
    /// session rather than compared over different days.
    #[test]
    fn test_an_interior_session_the_index_lacks_is_refused() {
        let rows: Vec<LedgerRow> = (0..62)
            .map(|of| row(of, 1_000 + (of as i128 % 2) * 10, 0, 10_000_000))
            .collect();
        let index = Series::new(
            (1..62)
                .filter(|of| *of != 30)
                .map(|of| (day(of), Some(if of % 4 < 2 { 0.001 } else { -0.001 }))),
        )
        .unwrap();
        let rates = Series::new((1..62).map(|of| (day(of), Some(0.0)))).unwrap();
        let record = recorded(&rows, &index, &rates).unwrap();
        assert_eq!(record.through(), day(61));
        assert_eq!(
            record.margin(),
            MarginReading::Refused {
                cause: BesideIndexRefusal::IndexMissing { session: day(30) }
            }
        );
        let returns = returns(&rows).unwrap();
        assert_eq!(
            margin_error(&returns, &index, &rates, Passive::Index),
            Err(MarginErrorRefusal::IndexMissing { session: day(30) })
        );
        let gapped_rates =
            Series::new((1..62).filter(|of| *of != 7).map(|of| (day(of), Some(0.0)))).unwrap();
        assert_eq!(
            margin_error(&returns, &series(&[0.0; 62]), &gapped_rates, Passive::Index),
            Err(MarginErrorRefusal::RiskFreeMissing { session: day(7) })
        );
    }

    /// A NaN or an infinity carries no value, which would journal as a null no reader accepts; a finite reading past
    /// the bound carries its own, and each refusal reads back as written.
    #[test]
    fn test_a_margin_refusal_journals_and_reads_back() {
        let at = day(3).regular_close();
        let refused = |value: f64| {
            blocks_refused(BlocksRefusal::OutOfRange {
                at,
                holder: crate::common::laboratory::blocks::Holder::Book,
                value,
            })
        };
        assert_eq!(
            refused(f64::NAN),
            MarginErrorRefusal::NotFinite { session: day(3) }
        );
        assert_eq!(
            refused(f64::NEG_INFINITY),
            MarginErrorRefusal::NotFinite { session: day(3) }
        );
        assert_eq!(
            refused(2e50),
            MarginErrorRefusal::BeyondBound {
                session: day(3),
                value: 2e50
            }
        );
        for refusal in [refused(f64::NAN), refused(2e50)] {
            let journaled = serde_json::to_string(&refusal).unwrap();
            assert_eq!(
                serde_json::from_str::<MarginErrorRefusal>(&journaled).unwrap(),
                refusal,
                "{journaled}"
            );
        }
    }

    /// A one-way refusal is carried as itself rather than as a block count no grouping measured.
    #[test]
    fn test_a_one_way_refusal_is_carried_as_itself() {
        assert_eq!(
            blocks_refused(BlocksRefusal::OneBlock {
                grouping: Grouping::Session
            }),
            MarginErrorRefusal::OneBlock {
                grouping: Grouping::Session
            }
        );
        assert_eq!(
            blocks_refused(BlocksRefusal::NotOneWay {
                grouping: Grouping::SessionAndName
            }),
            MarginErrorRefusal::NotOneWay {
                grouping: Grouping::SessionAndName
            }
        );
    }

    /// `weeks` weeks of seven sessions from Monday 2027-01-04, the result's return constant within a week and swinging
    /// between weeks, beside an index alternating session by session at a zero rate.
    fn weekly(weeks: u64) -> (Series, Series, Series) {
        let sessions: Vec<u64> = (3..3 + 7 * weeks).collect();
        let result = Series::new(sessions.iter().map(|of| {
            let week = (of - 3) / 7;
            let swing = if week % 2 == 0 { 0.004 } else { -0.002 };
            (day(*of), Some(swing + (*of % 3) as f64 * 0.0005))
        }))
        .unwrap();
        let index = Series::new(
            sessions
                .iter()
                .map(|of| (day(*of), Some(if of % 2 == 0 { 0.001 } else { -0.001 }))),
        )
        .unwrap();
        let rates = Series::new(sessions.iter().map(|of| (day(*of), Some(0.0)))).unwrap();
        (result, index, rates)
    }

    /// Returns that move together within a week: once there are twenty weeks the weekly error, larger than any
    /// session grouping's, is the one quoted; below twenty it is not.
    #[test]
    fn test_the_margin_quotes_the_weekly_error_once_it_has_twenty_weeks() {
        let (result, index, rates) = weekly(20);
        let (coarsening, _) = margin_coarsenings(&result, &index, &rates, Passive::Index).unwrap();
        let by_session = coarsening.quoted().unwrap();
        let (quoted, _) = margin_error(&result, &index, &rates, Passive::Index).unwrap();
        assert_eq!((quoted.grouping(), quoted.blocks()), (Grouping::Week, 20));
        assert!(
            quoted.standard_error() > by_session.standard_error(),
            "{quoted:?} against {by_session:?}"
        );
        let (result, index, rates) = weekly(19);
        let (short, _) = margin_error(&result, &index, &rates, Passive::Index).unwrap();
        assert_ne!(short.grouping(), Grouping::Week);
        assert_eq!(short.blocks(), 133);
    }

    #[test]
    fn test_a_ledger_account_round_trips_and_names_its_fees() {
        use strum::IntoEnumIterator;
        for account in LedgerAccount::iter() {
            let journaled = serde_json::to_string(&account).unwrap();
            assert_eq!(journaled, format!("\"{account}\""));
            assert_eq!(account.to_string().parse::<LedgerAccount>(), Ok(account));
        }
        assert_eq!(
            LedgerAccount::iter()
                .map(|account| (account.to_string(), account.fees().to_string()))
                .collect::<Vec<_>>(),
            [
                ("paper".to_string(), "unmodeled".to_string()),
                ("live".to_string(), "in_equity".to_string())
            ]
        );
        assert_eq!(
            LedgerAccount::of(Some(Paper::attested())),
            LedgerAccount::Paper
        );
        assert_eq!(LedgerAccount::of(None), LedgerAccount::Live);
    }

    /// Sixty index sessions alternating +30bp and -10bp at a zero rate read a Sharpe of 7.87, read through the 16:00
    /// Eastern close of the session it was asked through, past the newest measured one; fifty-nine are refused.
    #[test]
    fn test_the_index_sharpe_is_read_through_the_session_it_is_asked_through() {
        let alternate: Vec<f64> = (0..60)
            .map(|index| if index % 2 == 0 { 0.003 } else { -0.001 })
            .collect();
        let index = Series::new(
            alternate
                .iter()
                .enumerate()
                .map(|(at, reading)| (day(at as u64), Some(*reading)))
                .chain([(day(60), None)]),
        )
        .unwrap();
        let reading = index_sharpe(&index, &series(&[0.0; 61]), day(63));
        let IndexSharpeReading::Read(read) = reading else {
            panic!("{reading:?}");
        };
        assert_eq!(read.hundredths(), SharpeHundredths::new(787));
        let close = day(63).regular_close();
        assert_eq!(read.no_older_than(close), Ok(SharpeHundredths::new(787)));
        assert!(
            read.no_older_than(close + chrono::TimeDelta::seconds(1))
                .is_err()
        );
        assert_eq!(
            index_sharpe(&series(&alternate[..59]), &series(&[0.0; 59]), day(63)),
            IndexSharpeReading::Refused {
                cause: SharpeRefusal::TooFewSessions {
                    count: 59,
                    minimum: 60
                }
            }
        );
        let journaled = serde_json::to_string(&IndexSharpeRead::new(
            "2027-03-02T13:00:00Z".parse().unwrap(),
            None,
            reading,
        ))
        .unwrap();
        assert_eq!(
            serde_json::from_str::<IndexSharpeRead>(&journaled)
                .unwrap()
                .reading(),
            &IndexSharpeReading::Read(read)
        );
    }

    /// A negative Sharpe of -14.726 annualized reads as -1473 hundredths, rounded to the nearest rather than toward zero.
    #[test]
    fn test_an_index_sharpe_rounds_to_the_nearest_hundredth() {
        let readings: Vec<f64> = (0..60)
            .map(|index| if index % 2 == 0 { -0.003 } else { 0.0001 })
            .collect();
        let reading = index_sharpe(&series(&readings), &series(&[0.0; 60]), day(60));
        let IndexSharpeReading::Read(read) = reading else {
            panic!("{reading:?}");
        };
        assert_eq!(read.hundredths(), SharpeHundredths::new(-1473));
        assert_eq!(read.hundredths().hundredths(), -1473);
    }

    /// Every unread index Sharpe keeps its typed cause through the journal.
    #[test]
    fn test_every_unread_index_sharpe_round_trips() {
        for reading in [
            IndexSharpeReading::SessionsUnlisted {
                cause: "listing failed".to_string(),
            },
            IndexSharpeReading::NoSessions,
            IndexSharpeReading::InceptionUnknown,
            IndexSharpeReading::AttributionUnread {
                cause: "the attribution file was listed but is gone".to_string(),
            },
            IndexSharpeReading::CalendarUnread {
                cause: FetchError::Exhausted {
                    attempts: 3,
                    last: "timed out".to_string(),
                },
            },
            IndexSharpeReading::IndexUnread {
                cause: IndexUnread::Bars(IndexReadRefusal::Unlisted {
                    provider: crate::common::storage::Provider::Massive,
                }),
            },
            IndexSharpeReading::IndexUnread {
                cause: IndexUnread::Series(SeriesRefusal::ReadTwice { session: day(3) }),
            },
            IndexSharpeReading::RiskFreeUnread {
                cause: RiskFreeRefusal::NoSessions,
            },
            IndexSharpeReading::Refused {
                cause: SharpeRefusal::NoDispersion { sessions: 60 },
            },
        ] {
            let read = IndexSharpeRead::new("2027-01-05T13:00:00Z".parse().unwrap(), None, reading);
            let journaled = serde_json::to_string(&read).unwrap();
            assert_eq!(
                serde_json::from_str::<IndexSharpeRead>(&journaled).unwrap(),
                read
            );
        }
    }

    /// Sessions shipped before the inception, on today and after it are not the fund's traded sessions, and an inception
    /// set past today lists none.
    #[test]
    fn test_traded_sessions_run_from_the_inception_to_yesterday() {
        let shipped = BTreeSet::from([day(1), day(2), day(4), day(5), day(6), day(8)]);
        assert_eq!(
            traded_sessions(&shipped, day(2), day(6)),
            BTreeSet::from([day(2), day(4), day(5)])
        );
        assert_eq!(traded_sessions(&shipped, day(7), day(7)), BTreeSet::new());
        assert_eq!(traded_sessions(&shipped, day(9), day(6)), BTreeSet::new());
    }

    /// A session listed at boot with no ledger row and a ledger row before today not listed are each named, today's row
    /// is never a difference, and an agreeing pair names none and still round-trips through the journal.
    #[test]
    fn test_traded_sessions_are_compared_with_the_ledger_both_ways() {
        let rows = [
            row(1, 100, 100, 100_000_000),
            row(2, 101, 0, 100_000_000),
            row(4, 102, 0, 100_000_000),
            row(5, 103, 0, 100_000_000),
        ];
        let compared =
            TradedSessionsCompared::of(&BTreeSet::from([day(2), day(3), day(4)]), &rows, day(5));
        assert_eq!(
            (
                compared.listed,
                &compared.unledgered,
                &compared.unlisted,
                compared.agrees()
            ),
            (
                3,
                &BTreeSet::from([day(3)]),
                &BTreeSet::from([day(1)]),
                false
            )
        );
        let agreed =
            TradedSessionsCompared::of(&BTreeSet::from([day(1), day(2), day(4)]), &rows, day(5));
        assert!(agreed.agrees());
        for record in [compared, agreed] {
            let journaled = serde_json::to_string(&record).unwrap();
            assert_eq!(
                serde_json::from_str::<TradedSessionsCompared>(&journaled).unwrap(),
                record,
                "{journaled}"
            );
        }
    }

    /// An unread record keeps its typed cause, its account and its digest through the journal.
    #[test]
    fn test_an_unread_live_record_round_trips() {
        for reading in [
            LiveRecordReading::IndexUnread {
                cause: IndexReadRefusal::Unlisted {
                    provider: crate::common::storage::Provider::Alpaca,
                },
            },
            LiveRecordReading::RiskFreeUnread {
                cause: RiskFreeRefusal::Fetch(FetchError::Refused {
                    status: 403,
                    body: "forbidden".to_string(),
                }),
            },
            LiveRecordReading::Unread {
                cause: LiveRecordUnread::Series(SeriesRefusal::NotFinite { session: day(2) }),
            },
        ] {
            let read = LiveRecordRead::new(
                "2027-01-05T21:10:00Z".parse().unwrap(),
                LedgerAccount::Paper,
                Some(SourceDigest::new(&"a".repeat(64)).unwrap()),
                reading,
            );
            let journaled = serde_json::to_string(&read).unwrap();
            assert_eq!(
                serde_json::from_str::<LiveRecordRead>(&journaled).unwrap(),
                read
            );
        }
    }

    /// Excess returns 0, 0, 0, 4 have mean 1, deviation 2 and Sharpe 1/2, so standardized at -1/2 and 3/2 their
    /// influences are -1/2 - 1/4 · (1/4 - 1) and 3/2 - 1/4 · (9/4 - 1).
    #[test]
    fn test_an_influence_charges_the_deviation_s_own_error() {
        assert_eq!(
            influences([0.0, 0.0, 0.0, 4.0].into_iter()),
            [-0.3125, -0.3125, -0.3125, 1.1875]
        );
    }

    proptest::proptest! {
        /// The compounded mean is at most the arithmetic, strictly under it once the sessions' returns differ, and equal
        /// to it, up to rounding, when every session returned the same.
        #[test]
        fn property_the_compounded_mean_is_at_most_the_arithmetic(
            readings in proptest::collection::vec(-0.5_f64..0.5, 1..40),
            same in -0.5_f64..0.5,
        ) {
            let compounded = |readings: &[f64]| {
                let measured: Vec<(SessionDate, f64)> =
                    readings.iter().enumerate().map(|(at, reading)| (day(at as u64), *reading)).collect();
                match GeometricMean::of(&measured) {
                    GeometricMean::Read { mean_return } => mean_return,
                    ruined @ GeometricMean::Ruined { .. } => panic!("{ruined:?}"),
                }
            };
            let arithmetic = readings.iter().sum::<f64>() / readings.len() as f64;
            let spread = readings.iter().fold(0.0_f64, |most, reading| most.max((reading - readings[0]).abs()));
            let mean_return = compounded(&readings);
            proptest::prop_assert!(mean_return <= arithmetic + 1e-12, "{mean_return} {arithmetic}");
            if spread > 1e-3 {
                proptest::prop_assert!(mean_return < arithmetic, "{mean_return} {arithmetic}");
            }
            let constant = vec![same; readings.len()];
            proptest::prop_assert!((compounded(&constant) - same).abs() < 1e-12);
        }
    }
}
