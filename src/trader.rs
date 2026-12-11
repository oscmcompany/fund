//! One trading session: the stream folded live, whose reads a forecast decides on; each ended minute's trades built
//! into bars rolled up into decision bars; and at each read or decision bar the strategy's target taken through risk,
//! the guard and the broker, then reconciled, all journaled.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Timelike, Utc};
use tokio::time::Instant;

use crate::broker::Broker;
use crate::common::book::{Book, Cash, Fill, ValuationRefusal};
use crate::common::cost::model::CostModel;
use crate::common::decision::read_trailing_spread;
use crate::common::drift::{ForecastJournaled, ForecastNoise, ForecastRead};
use crate::common::energy::Energy;
use crate::common::fold::read::Read;
use crate::common::fold::timing::{EntryWindow, Horizon};
use crate::common::guard::{OrderGuarded, TradabilityRead, guard};
use crate::common::journal::{Observation, ObservationKind, ReadLine, RunId};
use crate::common::market::aggregate::roll_up;
use crate::common::market::quote_bars::Spread;
use crate::common::market::record::BarInterval;
use crate::common::market::state::{MarketEvent, MarketState, Staleness};
use crate::common::market::trade_bars::{
    BarBuilt, Incomplete, MinuteAbandoned, MinuteLost, TradeBar, TradeConditions, TradeFold,
};
use crate::common::market::{DollarVolume, Price, SHARE_SCALE, Shares, StampedPrice, Symbol};
use crate::common::monoid::{Monoid, Tally, concatenate};
use crate::common::order::{
    BrokerFailure, DecisionQuote, DecisionQuotes, EntrySpread, MarkoutHorizon, MarkoutRead,
    OrderSequence, ReadQuotes,
};
use crate::common::playbook::Played;
use crate::common::problem::{Objective, Venue, formulate};
use crate::common::reconcile::rounding_allowance;
use crate::common::risk::{
    DecideLatency, DecisionSkip, DecisionSkipped, DecisionTrigger, Limits, NameLosses,
    ReadsTallied, TargetDecided,
};
use crate::common::solver::Solver;
pub use crate::common::standing::Standing;
use crate::common::standing::{
    BookFlattened, HaltCause, SessionEnding, SessionHalted, backstop_at, backstop_due,
};
use crate::common::strategy::{Decide, Decided, Decision, Trigger, Want, orders, solve_licensed};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;
use crate::common::viability::{
    Coverage, CoverageRead, Fees, Gross, IsoLine, IsoLineRefusal, ModeledFees, ViabilityRead,
    ViabilityTally,
};
use crate::execution::{
    CachedTradability, JournalFailure, OrderOutcome, Patience, ReconcileFailure, Reconciliation,
    execute, flatten, reconcile_and_close,
};
use crate::ingest::FetchError;
use crate::ingest::alpaca::{Alpaca, AlpacaTradeOutcome};
use crate::journal::Journal;
use live::{FoldQuotes, LiveFold, Streamed};

/// How long after a minute's first read falls due it is read once more, to measure what that read missed.
const RECHECK_AFTER: TimeDelta = TimeDelta::minutes(2);

/// How long after the session's first minute ends it waits before being built, since REST serves the opening auction's
/// burst late; no decision runs before it ends, nor before the first bar ending after the settings' opening settle.
const OPENING_WAIT: TimeDelta = RECHECK_AFTER;

const MINUTE: TimeDelta = TimeDelta::minutes(1);

/// How long past its first read a minute the stream was down across is read back from REST before it is journaled
/// incomplete and built no bars.
const READ_BACK_PATIENCE: TimeDelta = TimeDelta::minutes(2);

/// How long after warning of a name's stale read the next one of it warns again.
const STALE_WARNING_INTERVAL: TimeDelta = TimeDelta::minutes(1);

/// When each name's stale read was last warned of.
#[derive(Debug, Default)]
struct StaleWarnings(BTreeMap<Symbol, DateTime<Utc>>);

impl StaleWarnings {
    /// Whether a stale read of `symbol` at `now` is warned of: a name's first at once, then at most one per
    /// `STALE_WARNING_INTERVAL`; a warning due is recorded as given.
    fn due(&mut self, symbol: &Symbol, now: DateTime<Utc>) -> bool {
        let due = self
            .0
            .get(symbol)
            .is_none_or(|last| now - *last >= STALE_WARNING_INTERVAL);
        if due {
            self.0.insert(symbol.clone(), now);
        }
        due
    }
}

/// Quote arrival to order acknowledgement as measured on 2026-11-18.
pub const DECISION_LATENCY_BUDGET: LatencyBudget = LatencyBudget {
    median: Duration::from_millis(27),
    ninety_ninth: Duration::from_millis(207),
};

/// A latency budget's median and 99th percentile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyBudget {
    pub median: Duration,
    pub ninety_ninth: Duration,
}

pub mod live;
pub mod parameters;

/// How often a session decides: the bars it decides at the end of, always within the day.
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
pub enum DecisionInterval {
    OneMinute,
    FiveMinute,
}

impl DecisionInterval {
    fn length(self) -> TimeDelta {
        match self {
            Self::OneMinute => TimeDelta::minutes(1),
            Self::FiveMinute => TimeDelta::minutes(5),
        }
    }

    fn bar_interval(self) -> BarInterval {
        match self {
            Self::OneMinute => BarInterval::OneMinute,
            Self::FiveMinute => BarInterval::FiveMinute,
        }
    }
}

/// How long after a minute ends a session waits before reading its trades: whole seconds, from one to sixty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MinuteWait(TimeDelta);

/// Why a minute wait was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MinuteWaitRefusal {
    #[error("a wait of {wait} is not between one and sixty seconds")]
    OutOfRange { wait: TimeDelta },
    #[error("a wait of {wait} is not whole seconds")]
    Fractional { wait: TimeDelta },
}

impl MinuteWait {
    pub fn new(wait: TimeDelta) -> Result<Self, MinuteWaitRefusal> {
        match (
            wait < TimeDelta::seconds(1) || wait > TimeDelta::seconds(60),
            wait.subsec_nanos() != 0,
        ) {
            (true, _) => Err(MinuteWaitRefusal::OutOfRange { wait }),
            (false, true) => Err(MinuteWaitRefusal::Fractional { wait }),
            (false, false) => Ok(Self(wait)),
        }
    }

    pub fn get(self) -> TimeDelta {
        self.0
    }
}

/// How long after the open a session waits before first deciding, from none to a full 390-minute session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpeningSettle(TimeDelta);

/// Why an opening settle was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OpeningSettleRefusal {
    #[error("a settle of {settle} is not between zero and 390 minutes")]
    OutOfRange { settle: TimeDelta },
}

impl OpeningSettle {
    pub fn new(settle: TimeDelta) -> Result<Self, OpeningSettleRefusal> {
        match settle < TimeDelta::zero() || settle > TimeDelta::minutes(390) {
            true => Err(OpeningSettleRefusal::OutOfRange { settle }),
            false => Ok(Self(settle)),
        }
    }

    pub fn get(self) -> TimeDelta {
        self.0
    }
}

/// How a session trades: how often it decides, its limits, how long an order may stay open, how old a price may be
/// before risk treats it as unpriced, how long after a minute ends its trades are read, and how long after the open
/// it waits before first deciding.
#[derive(Debug, Clone, Copy)]
pub struct SessionSettings {
    decision: DecisionInterval,
    limits: Limits,
    patience: Patience,
    stale_after: Staleness,
    minute_wait: MinuteWait,
    opening_settle: OpeningSettle,
}

impl SessionSettings {
    pub fn new(
        decision: DecisionInterval,
        limits: Limits,
        patience: Patience,
        stale_after: Staleness,
        minute_wait: MinuteWait,
        opening_settle: OpeningSettle,
    ) -> Self {
        Self {
            decision,
            limits,
            patience,
            stale_after,
            minute_wait,
            opening_settle,
        }
    }

    /// The interval of the bars the session decides on.
    pub fn decision(&self) -> DecisionInterval {
        self.decision
    }

    /// The entry window the opening settle and the flat window set, each in whole minutes rounded down.
    pub fn entry_window(&self) -> EntryWindow {
        let minutes = |span: TimeDelta| u16::try_from(span.num_minutes()).unwrap_or(u16::MAX);
        EntryWindow::new(
            minutes(self.opening_settle.get()),
            minutes(self.limits.flat_before_close()),
        )
    }
}

/// Why a range of minutes was not read whole.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MinuteUnread {
    /// The tape refused the read; the minute is read again at the next step.
    #[error("the tape refused: {0}")]
    Fetch(FetchError),
    /// The stream has delivered nothing stamped at or past `end`, so the range's trades may still arrive.
    #[error("the stream has delivered through {delivered:?}, short of {end}")]
    Undelivered {
        delivered: Option<DateTime<Utc>>,
        end: DateTime<Utc>,
    },
    /// The stream lost some of the range's trades, and reading it back from REST failed.
    #[error("{lost} and the read back failed: {error}")]
    Unfilled { lost: MinuteLost, error: FetchError },
}

/// Where a session reads each ended minute's trades.
pub trait MinuteTape: Sync {
    /// Every trade of `symbols` stamped in `[start, end)`, or why the range cannot be served whole.
    fn trades_between(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<AlpacaTradeOutcome>, MinuteUnread>> + Send;

    /// The earliest print of `symbols` stamped in `[start, end)` among what the tape serves of it so far.
    fn first_print_between(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<Option<DateTime<Utc>>, MinuteUnread>> + Send {
        async move {
            self.trades_between(symbols, start, end)
                .await
                .map(|trades| first_print(&trades))
        }
    }
}

impl MinuteTape for Alpaca {
    async fn trades_between(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<AlpacaTradeOutcome>, MinuteUnread> {
        Alpaca::trades_between(self, symbols, start, end)
            .await
            .map_err(MinuteUnread::Fetch)
    }
}

/// The earliest print among `trades`, ignoring refused rows.
fn first_print(trades: &[AlpacaTradeOutcome]) -> Option<DateTime<Utc>> {
    trades
        .iter()
        .filter_map(|outcome| match outcome {
            AlpacaTradeOutcome::Print { print, .. } => Some(print.timestamp()),
            AlpacaTradeOutcome::Refused(_) => None,
        })
        .min()
}

/// Why a session's viability could not be read, with the refusal beneath.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ViabilityUnread {
    #[error("the iso-line was refused: {0}")]
    IsoLine(IsoLineRefusal),
}

/// Why a session stopped: the journal refused a write, or the broker's book could not be reconciled.
#[derive(Debug)]
pub enum SessionError {
    Journal(JournalFailure),
    Reconcile(ReconcileFailure),
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Journal(failed) | Self::Reconcile(ReconcileFailure::Journal(failed)) => write!(
                formatter,
                "the journal refused a write after {} orders: {}",
                failed.outcomes().len(),
                failed.error()
            ),
            Self::Reconcile(ReconcileFailure::Unread(error)) => {
                write!(
                    formatter,
                    "the broker's book was not read to reconcile: {error}"
                )
            }
        }
    }
}

/// One session's trading state; `advance` builds every minute whose wait has passed and decides on the bars built,
/// `receive` and `tick` fold the stream and release its reads, and `on_read` decides on a read.
pub struct Session<D: Decide> {
    strategy: Played<D>,
    /// The session's fold, the one home of each name's quote in force.
    live: LiveFold,
    /// The cost every decision is priced under, so no decision is made without one.
    cost: CostModel,
    settings: SessionSettings,
    calendar: TradingCalendar,
    fold: TradeFold,
    symbols: Vec<Symbol>,
    /// The session's open, whose minute waits `OPENING_WAIT` rather than the settings' wait.
    open: DateTime<Utc>,
    /// The end of the last minute built, every minute before it folded in.
    built_through: DateTime<Utc>,
    /// The session's close, past which no minute is built.
    close: DateTime<Utc>,
    /// Built minutes still to be read once more, oldest first.
    rechecks: VecDeque<Recheck>,
    /// On five-minute decisions, the built minute bars of the decision bar not yet ended, rolled up into it once it ends.
    unrolled: Vec<TradeBar>,
    /// The starts of the minutes journaled abandoned, which keep a decision bar holding one from being rolled up or
    /// decided on.
    abandoned: BTreeSet<DateTime<Utc>>,
    state: MarketState,
    book: Book,
    /// The book's worth when the session opened, from which the daily loss is measured.
    opening: Cash,
    /// Each name's gain since the open, from which a name's own loss is measured.
    losses: NameLosses,
    /// Fills since the last reconciliation, which bound how far the broker's cash may stray from the book's.
    fills: Vec<Fill>,
    next_decision: DateTime<Utc>,
    sequence: OrderSequence,
    standing: Standing,
    /// The last attempt at closing every position through the broker, once it has run; the session decides nothing after.
    flattened: Option<BookFlattened>,
    /// What the session's decisions priced and admitted.
    viability: ViabilityTally,
    /// The last decision journaled, which a read's decision is journaled only when it differs from.
    last_journaled: Option<TargetDecided>,
    /// The reads whose decision repeated the last one journaled, and those skipped as stale, since the last tally
    /// journaled.
    tallied: ReadsTallied,
    stale_warnings: StaleWarnings,
    /// The reads the step under way took from the stream, held here so a step dropped for the backstop tallies them.
    released: Vec<Read>,
    /// Each read name's forecasts this run, which journal a repeated decision once its forecast moves past its noise.
    forecasts: BTreeMap<Symbol, ForecastNoise>,
}

/// A built minute starting at `start` and the rows its first read returned.
#[derive(Debug, Clone, Copy)]
struct Recheck {
    start: DateTime<Utc>,
    rows: usize,
}

/// A halt on a journal write refused with `error`.
fn journal_refused(error: &std::io::Error) -> HaltCause {
    HaltCause::JournalRefused {
        error: error.to_string(),
    }
}

/// How much of the session `this_run`, started at `started`, covers: resumed when the day's journal `lines` hold
/// another run's opening or decision.
pub fn coverage(lines: &[ReadLine], this_run: RunId, started: DateTime<Utc>) -> Coverage {
    let other_run = lines.iter().any(|line| match line {
        ReadLine::Read(line) => {
            [
                <&str>::from(ObservationKind::SessionOpened),
                <&str>::from(ObservationKind::TargetDecided),
            ]
            .contains(&line.event_type())
                && line.run_id() != this_run
        }
        ReadLine::Unreadable { .. } => false,
    });
    match other_run {
        true => Coverage::ResumedAt(started),
        false => Coverage::Session,
    }
}

/// `coverage` when the day's journal does not read: resumed when a fill since the open came before `started`.
pub fn coverage_from_fills(fills: &[Fill], started: DateTime<Utc>) -> Coverage {
    match fills.iter().any(|fill| fill.filled_against() < started) {
        true => Coverage::ResumedAt(started),
        false => Coverage::Session,
    }
}

/// Where a session stands as a run starts: the book it opened with (the broker's book `now` less every fill since the
/// open), that book's worth at `close`, and each name's gain since the open. Refused for a position with no close.
pub fn resumed(
    now: &Book,
    fills: &[Fill],
    close: impl Fn(&Symbol) -> Option<Price>,
) -> Result<(Book, Cash, NameLosses), ValuationRefusal> {
    let opened = fills.iter().fold(now.clone(), |book, fill| {
        book.combine(Book::of(fill).negated())
    });
    let opening = opened.value(&close)?;
    let mut losses = NameLosses::open(&opened, close)?;
    for fill in fills {
        losses.take(fill);
    }
    Ok((opened, opening, losses))
}

/// The horizon a fill at `filled_at` is marked out at: its decision's `forecast` horizon, the time left to `close` for
/// one forecasting to the close, and, for a strategy that forecasts nothing, its `decision` interval, since a bar's
/// decision stands until the next bar.
fn markout_horizon(
    forecast: Option<Horizon>,
    decision: DecisionInterval,
    close: DateTime<Utc>,
    filled_at: DateTime<Utc>,
) -> MarkoutHorizon {
    let seconds = |delta: TimeDelta| u32::try_from(delta.num_seconds().max(0)).unwrap_or(u32::MAX);
    match forecast {
        Some(Horizon::After(seconds)) => MarkoutHorizon::from_seconds(seconds.get()),
        Some(Horizon::Close) => MarkoutHorizon::from_seconds(seconds(close - filled_at)),
        None => MarkoutHorizon::from_seconds(seconds(decision.length())),
    }
}

impl<D: Decide> Session<D> {
    /// A session for `session`'s tape of `symbols` building from `open`, from a state warmed on earlier sessions and
    /// `book`, the broker's book as the run starts, every decision priced under `cost`, the stream folded into `live`.
    /// `opening` and `losses` are the open's worth and each name's gain since the open, as `resumed` reads them; a
    /// session the calendar does not publish has its close at `open`.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one independent input a session starts from"
    )]
    pub fn new(
        strategy: Played<D>,
        cost: CostModel,
        settings: SessionSettings,
        calendar: TradingCalendar,
        session: SessionDate,
        conditions: TradeConditions,
        symbols: Vec<Symbol>,
        warm: MarketState,
        live: LiveFold,
        book: Book,
        opening: Cash,
        losses: NameLosses,
        open: DateTime<Utc>,
    ) -> Self {
        let close = calendar
            .session(session)
            .map_or(open, |trading| trading.hours().1);
        // The settle never holds the first decision past the flat window's start, nor that start before the open.
        let first = (open + settings.opening_settle.get())
            .min(close - settings.limits.flat_before_close())
            .max(open);
        Self {
            next_decision: decision_after(first, settings.decision),
            strategy,
            live,
            cost,
            settings,
            calendar,
            fold: TradeFold::new(session, conditions),
            symbols,
            open,
            built_through: open,
            close,
            rechecks: VecDeque::new(),
            unrolled: Vec::new(),
            abandoned: BTreeSet::new(),
            state: warm,
            book,
            opening,
            losses,
            fills: Vec::new(),
            sequence: OrderSequence::default(),
            standing: Standing::Trading,
            flattened: None,
            viability: ViabilityTally::default(),
            last_journaled: None,
            tallied: ReadsTallied::default(),
            stale_warnings: StaleWarnings::default(),
            released: Vec::new(),
            forecasts: BTreeMap::new(),
        }
    }

    /// The session's viability reading from the `opened` book and every fill since the open, one source for both its
    /// gross, the closing book's worth at fresh prices less the open's or why it is unvalued, and its fees, read against
    /// the iso-line at the daily target of the open's worth and `trade_size`, or the per-name limit without one.
    pub fn viability(
        &self,
        now: DateTime<Utc>,
        trade_size: Option<DollarVolume>,
        opened: &Book,
        fills: &[Fill],
        coverage: CoverageRead,
    ) -> Result<ViabilityRead, ViabilityUnread> {
        let closing = fills
            .iter()
            .fold(opened.clone(), |book, fill| book.combine(Book::of(fill)));
        let gross = match closing.value(|symbol| self.fresh_price(symbol, now)) {
            Ok(worth) => Gross::Valued(Cash::from_units(worth.units() - self.opening.units())),
            Err(refusal) => Gross::Unvalued(refusal),
        };
        let trade_size = trade_size.unwrap_or(DollarVolume::from_units(
            self.settings.limits.per_name().units(),
        ));
        let iso_line =
            IsoLine::of_capital(self.opening, trade_size).map_err(ViabilityUnread::IsoLine)?;
        Ok(ViabilityRead::new(
            SessionDate::at(self.open),
            self.viability,
            coverage,
            gross,
            Fees::Modeled(ModeledFees::of_fills(&self.cost.fees(), fills)),
            iso_line,
            None,
        ))
    }

    /// Journals the reads whose decision repeated the last one journaled and those skipped as stale since the last
    /// tally journaled, then starts a new tally; a tally the journal refuses is kept for the next.
    pub fn journal_reads_tallied(
        &mut self,
        now: DateTime<Utc>,
        journal: &mut Journal,
    ) -> std::io::Result<()> {
        journal.append(now, Observation::ReadsTallied(self.tallied.clone()))?;
        self.tallied = ReadsTallied::default();
        Ok(())
    }

    pub fn standing(&self) -> &Standing {
        &self.standing
    }

    pub fn live(&self) -> &LiveFold {
        &self.live
    }

    /// Holds everything the stream sent by `now` and then folds once, returning each read it released in instant
    /// order, so no frame waiting behind another is folded after a read it precedes.
    pub fn receive(
        &mut self,
        now: DateTime<Utc>,
        streamed: impl IntoIterator<Item = Streamed>,
    ) -> Vec<Read> {
        for sent in streamed {
            match sent {
                Streamed::Events(events) => self.live.hold(events),
                Streamed::Lost { at } => self.live.lost(at),
            }
        }
        self.tick(now)
    }

    /// Folds the events held past their window at `now` and releases the reads due behind them.
    pub fn tick(&mut self, now: DateTime<Utc>) -> Vec<Read> {
        let mut reads = Vec::new();
        self.live.tick(now, |read| reads.push(read));
        reads
    }

    /// When the fold next has an event to fold or a read to release.
    pub fn next_wake(&self) -> Option<DateTime<Utc>> {
        self.live.next_wake()
    }

    /// Whether every minute before the close is built.
    pub fn built_through_close(&self) -> bool {
        self.built_through >= self.close
    }

    /// Builds every minute whose wait has passed by the clock, takes what `intake` holds of the stream, and once a
    /// decision bar is built, trades the book toward the strategy's target within the limits and reconciles it with the
    /// broker's, then reads again each built minute due a recheck; closes every position through the broker once halted
    /// or `FLAT_BACKSTOP` before the close. A late call decides once, for the latest bar built, rather than for each it
    /// passed, and work still running when the backstop falls due is dropped so it cannot hold the backstop past the
    /// close. Returns the reads the intake released, for the caller to decide on.
    pub async fn advance<I: IntoIterator<Item = Streamed>>(
        &mut self,
        clock: &impl Fn() -> DateTime<Utc>,
        tape: &impl MinuteTape,
        broker: &CachedTradability<impl Broker + Sync>,
        journal: &mut Journal,
        intake: impl FnOnce() -> I,
    ) -> Result<Vec<Read>, SessionError> {
        let started = clock();
        self.fold_in(MarketEvent::Clock(started));
        // A backstop already due runs before any read, so a step past it cannot act before it.
        self.backstop(clock, broker, journal).await;
        let stepped = match self.backstop_deadline(started) {
            // Biased toward the step, so a step that finishes without waiting is never dropped for a lapsed deadline.
            Some(deadline) => tokio::select! {
                biased;
                stepped = self.step(started, clock, tape, broker, journal, intake) => stepped,
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!("Step left for the backstop");
                    let now = clock();
                    for read in std::mem::take(&mut self.released) {
                        self.tallied.add_stale(read.symbol(), read.at(), now - read.at());
                    }
                    Ok(Vec::new())
                }
            },
            None => {
                self.step(started, clock, tape, broker, journal, intake)
                    .await
            }
        };
        self.backstop(clock, broker, journal).await;
        stepped
    }

    /// When work begun at `started` is dropped for the backstop, none once the book is flattened or the close passed.
    fn backstop_deadline(&self, started: DateTime<Utc>) -> Option<Instant> {
        match (&self.flattened, started < self.close) {
            (None, true) => Some(
                Instant::now()
                    + (backstop_at(self.close) - started)
                        .to_std()
                        .unwrap_or(Duration::ZERO),
            ),
            (Some(_), _) | (None, false) => None,
        }
    }

    /// Builds, takes the stream's queued messages, decides and, unless halted so the backstop runs at once, rechecks;
    /// dropped at any await, it leaves the session as the last finished change left it, with an order in flight then
    /// canceled or closed out by the backstop's close request.
    async fn step<I: IntoIterator<Item = Streamed>>(
        &mut self,
        started: DateTime<Utc>,
        clock: &impl Fn() -> DateTime<Utc>,
        tape: &impl MinuteTape,
        broker: &impl Broker,
        journal: &mut Journal,
        intake: impl FnOnce() -> I,
    ) -> Result<Vec<Read>, SessionError> {
        let decided = match self.build(started, tape, journal).await {
            Ok(()) => {
                // Building may await the tape, so the decision reads the clock and the stream again rather than
                // trusting the quotes it began with.
                let now = clock();
                self.released = self.receive(now, intake());
                self.fold_in(MarketEvent::Clock(now));
                let decided = self.decide(now, broker, journal).await;
                let reads = std::mem::take(&mut self.released);
                decided.map(|()| reads)
            }
            Err(error) => Err(error),
        };
        match self.standing {
            Standing::Trading => self.recheck(clock(), tape).await,
            Standing::Halted(_) => {}
        }
        decided
    }

    /// Closes every position through the broker once `backstop_due` says so, retrying until the book reads flat or the
    /// close passes, journaling each reading; then never again.
    async fn backstop(
        &mut self,
        clock: &impl Fn() -> DateTime<Utc>,
        broker: &impl Broker,
        journal: &mut Journal,
    ) {
        let now = clock();
        let cause = match backstop_due(&self.standing, self.flattened.is_some(), self.close, now) {
            Some(cause) => cause,
            None => return,
        };
        let left = (self.close - now)
            .to_std()
            .expect("a backstop falls due only before the close");
        let patience = self.settings.patience;
        self.flattened = Some(flatten(broker, journal, clock, cause, patience, left).await);
    }

    /// How long the minute starting at `start` waits after it ends before it is first read. The closing minute waits no
    /// longer than any other, since no decision reads it, so its bar may lack closing auction prints REST serves later.
    fn wait(&self, start: DateTime<Utc>) -> TimeDelta {
        match start == self.open {
            true => OPENING_WAIT,
            false => self.settings.minute_wait.get(),
        }
    }

    /// Reads and folds in each minute in turn whose wait has passed by `now`, journaling its bars as built; a minute
    /// that cannot be read, or that no name printed in with no print served after it, stops the building until the next
    /// call retries it, save a minute the stream was down across whose read back still fails `READ_BACK_PATIENCE` past
    /// its first read, which is journaled abandoned and builds no bars.
    async fn build(
        &mut self,
        now: DateTime<Utc>,
        tape: &impl MinuteTape,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        // The first print a probe found, which shows every silent minute ending by it was silent rather than unserved.
        let mut served_from: Option<DateTime<Utc>> = None;
        while self.built_through < self.close
            && self.built_through + MINUTE + self.wait(self.built_through) <= now
        {
            let (start, end) = (self.built_through, self.built_through + MINUTE);
            let trades = match tape.trades_between(&self.symbols, start, end).await {
                Ok(trades) => Some(trades),
                Err(MinuteUnread::Unfilled { lost, error })
                    if end + self.wait(start) + READ_BACK_PATIENCE <= now =>
                {
                    tracing::warn!(minute = %start, %lost, %error, "Minute abandoned");
                    let abandoned = MinuteAbandoned::new(start, lost, Incomplete::from(error));
                    if let Err(error) = journal.append(now, Observation::MinuteAbandoned(abandoned))
                    {
                        self.halt(journal, journal_refused(&error));
                        return Err(SessionError::Journal(JournalFailure::before_any_order(
                            error,
                        )));
                    }
                    self.abandoned.insert(start);
                    None
                }
                Err(
                    cause @ (MinuteUnread::Fetch(_)
                    | MinuteUnread::Undelivered { .. }
                    | MinuteUnread::Unfilled { .. }),
                ) => {
                    tracing::warn!(minute = %start, %cause, "Minute not read");
                    return Ok(());
                }
            };
            // A minute no name printed in is held unless the tape serves a print after it, as a halt would leave it.
            let silent = trades
                .as_deref()
                .is_some_and(|trades| first_print(trades).is_none());
            if silent && served_from.is_none_or(|first| first < end) {
                match tape.first_print_between(&self.symbols, end, now).await {
                    Ok(Some(first)) => served_from = Some(first),
                    Ok(None) => {
                        tracing::warn!(minute = %start, "Minute read empty");
                        return Ok(());
                    }
                    Err(cause) => {
                        tracing::warn!(minute = %start, %cause, "Minute read empty, nothing after it read");
                        return Ok(());
                    }
                }
            }
            let mut refused = Tally::default();
            for outcome in trades.iter().flatten() {
                match outcome {
                    AlpacaTradeOutcome::Print {
                        print,
                        tape,
                        letters,
                        correction,
                        ..
                    } => self.fold.push_lettered(print, *tape, letters, *correction),
                    AlpacaTradeOutcome::Refused(row) => refused.add(row.cause().kind()),
                }
            }
            if refused.total() > 0 {
                tracing::warn!(minute = %start, %refused, "Minute rows refused");
            }
            let minutes = self.fold.drain_through(end);
            let decision = self.settings.decision;
            let rolled = match decision {
                DecisionInterval::OneMinute => Vec::new(),
                DecisionInterval::FiveMinute => {
                    self.unrolled.extend(minutes.iter().cloned());
                    match decision_before(end, decision) == end {
                        true => {
                            let unrolled = std::mem::take(&mut self.unrolled);
                            match self.abandoned_in(end) {
                                None => rolled_up(&unrolled, decision),
                                Some(minute) => {
                                    tracing::warn!(%minute, "Decision bar not rolled up, a minute in it incomplete");
                                    Vec::new()
                                }
                            }
                        }
                        false => Vec::new(),
                    }
                }
            };
            for bar in minutes.into_iter().chain(rolled) {
                self.record(now, bar, journal)?;
            }
            self.built_through = end;
            if let Some(trades) = trades {
                self.rechecks.push_back(Recheck {
                    start,
                    rows: trades.len(),
                });
            }
        }
        Ok(())
    }

    /// The first minute journaled abandoned in the decision bar ending at `end`, which leaves that bar unmeasured.
    fn abandoned_in(&self, end: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let start = end - self.settings.decision.length();
        self.abandoned.range(start..end).next().copied()
    }

    /// Journals `bar` as built and folds it in, halting when the journal refuses it.
    fn record(
        &mut self,
        now: DateTime<Utc>,
        bar: TradeBar,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        if let Err(error) = journal.append(now, Observation::BarBuilt(BarBuilt::of(&bar))) {
            self.halt(journal, journal_refused(&error));
            return Err(SessionError::Journal(JournalFailure::before_any_order(
                error,
            )));
        }
        self.fold_in(MarketEvent::Trades(bar));
        Ok(())
    }

    /// Reads once more the oldest built minute whose first read fell due at least `RECHECK_AFTER` before `now`, logging
    /// both row counts, so the logs show whether the wait let a minute be built before all its trades were served. One
    /// per call, so a run started late does not stall building behind a recheck of every minute it caught up on.
    async fn recheck(&mut self, now: DateTime<Utc>, tape: &impl MinuteTape) {
        if let Some(recheck) = self.rechecks.front().copied().filter(|recheck| {
            recheck.start + MINUTE + self.wait(recheck.start) + RECHECK_AFTER <= now
        }) {
            self.rechecks.pop_front();
            let (start, first) = (recheck.start, recheck.rows);
            match tape
                .trades_between(&self.symbols, start, start + MINUTE)
                .await
            {
                Ok(trades) if trades.len() > first => {
                    tracing::warn!(minute = %start, first, later = trades.len(), "Minute rechecked");
                }
                Ok(trades) => {
                    tracing::info!(minute = %start, first, later = trades.len(), "Minute rechecked");
                }
                Err(cause) => tracing::warn!(minute = %start, %cause, "Minute not rechecked"),
            }
        }
    }

    /// Once a decision bar before the close is built, trades the book toward the strategy's target and reconciles it.
    async fn decide(
        &mut self,
        now: DateTime<Utc>,
        broker: &impl Broker,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        match (&self.standing, &self.flattened) {
            (Standing::Trading, None) => {}
            (Standing::Halted(_), _) | (Standing::Trading, Some(_)) => return Ok(()),
        }
        if self.built_through < self.next_decision {
            return Ok(());
        }
        let bar = decision_before(self.built_through, self.settings.decision);
        self.next_decision = decision_after(self.built_through, self.settings.decision);
        // Orders placed past the close would rest until the next session, so a bar built late decides nothing.
        match (bar >= self.close, now >= self.close) {
            (true, _) => return Ok(()),
            (false, true) => {
                tracing::warn!(%bar, "Decision skipped, its bar was built after the close");
                return Ok(());
            }
            (false, false) => {}
        }
        // Journaled at each bar holding reads, not only at the close or a halt, so a crash loses at most one bar's tally.
        if self.tallied != ReadsTallied::default()
            && let Err(error) = self.journal_reads_tallied(now, journal)
        {
            self.halt(journal, journal_refused(&error));
            return Err(SessionError::Journal(JournalFailure::before_any_order(
                error,
            )));
        }
        if let Some(minute) = self.abandoned_in(bar) {
            tracing::warn!(%bar, %minute, "Decision skipped, a minute in its bar abandoned");
            let skipped = DecisionSkipped::new(bar, DecisionSkip::MinuteAbandoned { minute });
            if let Err(error) = journal.append(now, Observation::DecisionSkipped(skipped)) {
                self.halt(journal, journal_refused(&error));
                return Err(SessionError::Journal(JournalFailure::before_any_order(
                    error,
                )));
            }
            return Ok(());
        }
        self.act(now, Trigger::Bar { end: bar }, broker, journal)
            .await
    }

    /// Decides on `read`, released by the live fold, as a bar decides, under the same backstop: a backstop due runs
    /// first and after, and a decision still running when it falls due is dropped so it cannot hold the book past the
    /// close.
    pub async fn on_read(
        &mut self,
        clock: &impl Fn() -> DateTime<Utc>,
        read: &Read,
        broker: &CachedTradability<impl Broker + Sync>,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        let started = clock();
        self.backstop(clock, broker, journal).await;
        let decided = match self.backstop_deadline(started) {
            Some(deadline) => tokio::select! {
                biased;
                decided = self.decide_read(started, read, broker, journal) => decided,
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!("Read decision left for the backstop");
                    Ok(())
                }
            },
            None => self.decide_read(started, read, broker, journal).await,
        };
        self.backstop(clock, broker, journal).await;
        decided
    }

    /// Decides on `read` with the clock at `now`, while the session trades and before its close; a read released later
    /// than the fold's `stale_after` its instant is tallied and warned of, not decided.
    async fn decide_read(
        &mut self,
        now: DateTime<Utc>,
        read: &Read,
        broker: &impl Broker,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        match (&self.standing, &self.flattened, now < self.close) {
            (Standing::Trading, None, true) => {}
            (Standing::Halted(_), _, _) | (Standing::Trading, Some(_), _) | (_, _, false) => {
                return Ok(());
            }
        }
        let (lag, bound) = (now - read.at(), self.live.stale_after());
        if lag > bound {
            self.tallied.add_stale(read.symbol(), read.at(), lag);
            if self.stale_warnings.due(read.symbol(), now) {
                tracing::warn!(
                    symbol = %read.symbol(),
                    lag_milliseconds = lag.num_milliseconds(),
                    bound_milliseconds = bound.num_milliseconds(),
                    "Stale read skipped"
                );
            }
            return Ok(());
        }
        self.fold_in(MarketEvent::Clock(now));
        self.act(now, Trigger::Read(read), broker, journal).await
    }

    /// Takes the strategy's decision at `trigger` through the joint solve, the whole-delta licence, the guard's check
    /// and the broker, then reconciles, journaling the decision with its ground state, its licence, its trigger and
    /// the decide step's latency unless a read repeats the last one journaled.
    async fn act(
        &mut self,
        now: DateTime<Utc>,
        trigger: Trigger<'_>,
        broker: &impl Broker,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        let started = Instant::now();
        // Read before deciding, so its fills mark out at the horizon this decision forecast over.
        let forecast = self.strategy.horizon(&self.state);
        let decided = self.strategy.decide(
            Decision {
                state: &self.state,
                book: &self.book,
                trigger,
            },
            &self.cost,
        );
        self.viability = self.viability.combine(decided.tally());
        let scored = decided.forecast();
        let wanted = decided.target();
        let live = &self.live;
        let admitted = entry_spreads(&decided, |symbol| {
            decision_trailing(trigger, symbol, || {
                live.trailing_spread(symbol, trigger.at())
            })
        });
        let phase = self.calendar.phase_at(now);
        let mut losses = std::mem::take(&mut self.losses);
        let barred = losses.bar(&self.settings.limits, |symbol| {
            self.fresh_price(symbol, now)
        });
        self.losses = losses;
        for name in &barred {
            tracing::warn!(?name, "Name barred for its loss");
        }
        // Each name's tradability and borrow, read once a session and cached, and its halt now are hard cuts in the
        // solve; an unread name is held where the book holds it.
        let named: Vec<Symbol> = wanted
            .holdings()
            .keys()
            .chain(self.book.positions().keys())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let tradability = match broker.tradability(&named).await {
            Ok(read) => read,
            Err(error) => {
                tracing::warn!(%error, "Tradability unread, every name held where the book holds it");
                TradabilityRead::default()
            }
        };
        let halted = self.live.fold().halted(now);
        let solver = Solver::Quadratic;
        let solved = formulate(
            &self.settings.limits,
            phase,
            self.opening,
            &self.book,
            Ok(&self.losses),
            |symbol| self.fresh_price(symbol, now),
            Objective::Joint(Energy::of(&decided)),
            &Venue::Read {
                tradability: &tradability,
                halted: &halted,
            },
        )
        .map(|problem| solve_licensed(solver, &problem, &self.book, &decided));
        let solution = solved
            .as_ref()
            .map(|(solution, _)| solution.clone())
            .map_err(Clone::clone);
        let licensed = solved.ok().map(|(_, licensed)| licensed);
        let stretch = self.strategy.stretch_at(&self.state);
        let step = started.elapsed();
        if step > DECISION_LATENCY_BUDGET.ninety_ninth {
            tracing::warn!(?step, "Decide step past the latency budget");
        }
        let (journaled, lag) = match trigger {
            Trigger::Bar { .. } => (DecisionTrigger::Bar, None),
            Trigger::Read(read) => (
                DecisionTrigger::Read {
                    symbol: read.symbol().clone(),
                    quote: read.quote(),
                    touch: read.touch(),
                },
                Some((now - read.at()).num_microseconds().unwrap_or(i64::MAX)),
            ),
        };
        let latency = DecideLatency::new(u64::try_from(step.as_micros()).unwrap_or(u64::MAX), lag);
        let record = TargetDecided::new(
            trigger.at(),
            journaled,
            latency,
            stretch,
            wanted,
            barred,
            solver,
            solution.clone(),
        );
        let record = match &licensed {
            Some(licensed) => record.licensed(licensed.record()),
            None => record,
        };
        let repeated = self
            .last_journaled
            .as_ref()
            .is_some_and(|last| record.repeats(last));
        // A read repeating the last decision is only tallied, since a liquid name's every quote is a read, unless its
        // forecast moved past its own noise; it still trades below, as an unchanged target against a moved book may.
        let journaled_forecast = match (trigger, scored) {
            (Trigger::Read(read), Some(scored)) => {
                let noise = self.forecasts.entry(read.symbol().clone()).or_default();
                match (repeated, noise.observe(scored.forecast())) {
                    (false, _) => Some(ForecastRead::new(scored, ForecastJournaled::Decided)),
                    (true, Some(journaled)) => Some(ForecastRead::new(scored, journaled)),
                    (true, None) => None,
                }
            }
            (Trigger::Read(_), None) | (Trigger::Bar { .. }, _) => None,
        };
        match (trigger, repeated, journaled_forecast) {
            (Trigger::Read(read), true, None) => {
                self.tallied.add_repeated(read.symbol(), read.at(), latency)
            }
            (Trigger::Read(_), true | false, Some(_))
            | (Trigger::Read(_), false, None)
            | (Trigger::Bar { .. }, _, _) => {
                let record = match journaled_forecast {
                    Some(forecast) => record.with_forecast(forecast),
                    None => record,
                };
                if let Err(error) = journal.append(now, Observation::TargetDecided(record.clone()))
                {
                    self.halt(journal, journal_refused(&error));
                    return Err(SessionError::Journal(JournalFailure::before_any_order(
                        error,
                    )));
                }
                match (trigger, journaled_forecast) {
                    (Trigger::Read(read), Some(forecast)) => self
                        .forecasts
                        .entry(read.symbol().clone())
                        .or_default()
                        .journaled(forecast.forecast().forecast()),
                    (Trigger::Read(_), None) | (Trigger::Bar { .. }, _) => {}
                }
                self.last_journaled = Some(record);
            }
        }
        let licensed = match licensed {
            Some(licensed) => licensed,
            // An unpriced holding leaves the loss unread, so the book is left as it stands; the refusal is journaled above.
            None => return Ok(()),
        };
        // A read that changes nothing sends nothing and reconciles nothing; bars and waves reconcile the book.
        match (trigger, orders(&self.book, licensed.target()).is_empty()) {
            (Trigger::Read(_), true) => return Ok(()),
            (Trigger::Read(_), false) | (Trigger::Bar { .. }, true | false) => {}
        }
        let prices: BTreeMap<Symbol, Price> = self
            .book
            .positions()
            .keys()
            .chain(licensed.target().holdings().keys())
            .filter_map(|symbol| Some((symbol.clone(), self.fresh_price(symbol, now)?)))
            .collect();
        // The solve cut everything the read bars, so the guard only checks; an order it would hold for the read is the
        // solve's failure, and the session halts rather than trade a book no one chose.
        let price = |symbol: &Symbol| prices.get(symbol).copied();
        let checked = guard(
            &self.book,
            licensed.target(),
            &tradability,
            self.settings.limits.per_name(),
            price,
        );
        // A target holds a short in whole shares, so a name the book holds at a fractional short and the solve held is
        // targeted at the whole shares toward flat; the order for the fraction left is the book's, not the solve's.
        let frozen_fraction = |held: &OrderGuarded| {
            let position = self.book.position(held.symbol()).units();
            position < 0
                && position % i128::from(SHARE_SCALE) != 0
                && held.shares() < Shares::whole(1).expect("one share is a count")
        };
        if let Some(order) = checked
            .held()
            .iter()
            .find(|held| held.cause().read_bars() && !frozen_fraction(held))
        {
            tracing::error!(?order, "Licensed target names a barred order");
            self.halt(
                journal,
                HaltCause::Misguided {
                    order: order.clone(),
                },
            );
            return Ok(());
        }
        let executed = execute(
            broker,
            journal,
            &mut self.sequence,
            &self.book,
            licensed.target(),
            &prices,
            &Quotes::of(self.live.quotes(), trigger, admitted),
            self.settings.limits.per_name(),
            self.settings.patience,
        )
        .await;
        let outcomes = match executed {
            Ok(outcomes) => outcomes,
            Err(failed) => {
                // The orders already followed are real, so their fills reach the book before the session halts.
                self.take(failed.outcomes(), journal);
                self.mark(failed.outcomes(), forecast);
                self.halt(journal, journal_refused(failed.error()));
                return Err(SessionError::Journal(failed));
            }
        };
        self.take(&outcomes, journal);
        self.mark(&outcomes, forecast);
        let reconciliation = match reconcile_and_close(
            broker,
            journal,
            &mut self.sequence,
            &self.book,
            rounding_allowance(&self.fills),
            &prices,
            &Quotes::of(self.live.quotes(), trigger, BTreeMap::new()),
            self.settings.limits.per_name(),
            self.settings.patience,
        )
        .await
        {
            Ok(reconciliation) => reconciliation,
            Err(failed) => {
                let cause = match &failed {
                    ReconcileFailure::Unread(error) => {
                        HaltCause::ReconcileUnread(BrokerFailure::from(error))
                    }
                    ReconcileFailure::Journal(failed) => journal_refused(failed.error()),
                };
                self.halt(journal, cause);
                return Err(SessionError::Reconcile(failed));
            }
        };
        self.fills.clear();
        match reconciliation {
            Reconciliation::Agreed { book } => self.book = book,
            Reconciliation::Diverged { book, closing, .. } => {
                self.mark(&closing, None);
                self.book = book;
                self.halt(journal, HaltCause::Diverged);
            }
        }
        Ok(())
    }

    /// Folds each closed order's fill into the book, halting on an order left unresolved, which may still be open at
    /// the broker and would overlap the next decision's orders.
    fn take(&mut self, outcomes: &[OrderOutcome], journal: &mut Journal) {
        for outcome in outcomes {
            match outcome {
                OrderOutcome::Closed {
                    fill: Some(fill), ..
                } => {
                    self.book = std::mem::take(&mut self.book).combine(Book::of(fill));
                    self.losses.take(fill);
                    self.fills.push(fill.clone());
                }
                OrderOutcome::Unresolved {
                    client_order_id, ..
                } => self.halt(
                    journal,
                    HaltCause::Unresolved {
                        client_order_id: *client_order_id,
                    },
                ),
                OrderOutcome::Closed { fill: None, .. }
                | OrderOutcome::Guarded(_)
                | OrderOutcome::Refused => {}
            }
        }
    }

    /// Waits for each fill of the closed orders to be marked out at `forecast`, the horizon of the decision that sent
    /// them; a reconciliation's closes, which no forecast sent, pass none and mark out at the decision interval.
    fn mark(&mut self, outcomes: &[OrderOutcome], forecast: Option<Horizon>) {
        for outcome in outcomes {
            match outcome {
                OrderOutcome::Closed {
                    fill: Some(fill),
                    executions,
                } => {
                    for filled in executions {
                        let horizon = markout_horizon(
                            forecast,
                            self.settings.decision,
                            self.close,
                            filled.filled_at(),
                        );
                        self.live
                            .mark(fill.symbol().clone(), filled.clone(), horizon);
                    }
                }
                OrderOutcome::Closed { fill: None, .. }
                | OrderOutcome::Guarded(_)
                | OrderOutcome::Refused
                | OrderOutcome::Unresolved { .. } => {}
            }
        }
    }

    /// The fills' markouts read since the last call.
    pub fn markouts(&mut self) -> Vec<MarkoutRead> {
        self.live.markouts()
    }

    /// Every markout not yet taken, those still waiting read as ended by a run ending its session as `ending`, for
    /// every way a run stops folding, at the fold's last clock or at `stopped` when it folded nothing.
    pub fn end_markouts(
        &mut self,
        stopped: DateTime<Utc>,
        ending: SessionEnding,
    ) -> Vec<MarkoutRead> {
        self.live.end_markouts(stopped, ending)
    }

    /// Halts the session for `cause` unless it has halted already, journaling the halt best effort at the wall clock,
    /// since the journal may be what failed; a refused halt record is logged instead.
    fn halt(&mut self, journal: &mut Journal, cause: HaltCause) {
        match self.standing {
            Standing::Trading => {}
            Standing::Halted(_) => return,
        }
        let halted = Observation::SessionHalted(SessionHalted::new(cause.clone()));
        if let Err(error) = journal.append(Utc::now(), halted) {
            tracing::error!(%error, ?cause, "Halt was not journaled");
        }
        self.standing = Standing::Halted(cause);
    }

    fn fold_in(&mut self, event: MarketEvent) {
        let state = std::mem::take(&mut self.state);
        self.state = state.combine(MarketState::of(event));
    }

    /// The symbol's last one-minute close, unless the print that set it is older than the settings allow.
    fn fresh_price(&self, symbol: &Symbol, now: DateTime<Utc>) -> Option<Price> {
        self.state.fresh_price(
            symbol,
            BarInterval::OneMinute,
            now,
            self.settings.stale_after,
        )
    }
}

/// The spread each entry `decided` wants keys its exit by: the one its admission priced, or for an entry on the paper
/// account's licence the one `measured` reads at the decision, or that it measured none.
fn entry_spreads(
    decided: &Decided,
    measured: impl Fn(&Symbol) -> Option<Spread>,
) -> BTreeMap<Symbol, EntrySpread> {
    decided
        .wants()
        .iter()
        .filter_map(|(symbol, want)| {
            let spread = match want {
                Want::Enter { admitted, .. } => EntrySpread::admitted(admitted),
                Want::Exercise { .. } => {
                    measured(symbol).map_or(EntrySpread::Unmeasured, EntrySpread::Exercised)
                }
                Want::Keep(_) => return None,
            };
            Some((symbol.clone(), spread))
        })
        .collect()
}

/// The trailing spread a decision at `trigger` measures for `symbol`, the value `assess` would price an exit at: the
/// triggering read's for its own name, and otherwise the one `off_trigger` reads; none when unmeasured.
fn decision_trailing(
    trigger: Trigger<'_>,
    symbol: &Symbol,
    off_trigger: impl FnOnce() -> Option<Spread>,
) -> Option<Spread> {
    match trigger {
        Trigger::Read(read) if read.symbol() == symbol => {
            read_trailing_spread(read, &read.touch().standing()?)
        }
        Trigger::Read(_) | Trigger::Bar { .. } => off_trigger(),
    }
}

/// The quotes a decision's orders journal: the fold's, with the read's touch for its own name when a read triggered it,
/// and the spread each entry the decision wants keys its exit by.
struct Quotes<'a> {
    touches: Touches<'a>,
    entries: BTreeMap<Symbol, EntrySpread>,
}

/// Where a decision's touches are read.
enum Touches<'a> {
    Fold(FoldQuotes<'a>),
    Read(ReadQuotes<'a, FoldQuotes<'a>>),
}

impl<'a> Quotes<'a> {
    fn of(
        fold: FoldQuotes<'a>,
        trigger: Trigger<'a>,
        entries: BTreeMap<Symbol, EntrySpread>,
    ) -> Self {
        let touches = match trigger {
            Trigger::Bar { .. } => Touches::Fold(fold),
            Trigger::Read(read) => Touches::Read(ReadQuotes::new(
                fold,
                read.symbol(),
                fold.after_loss(read.touch()),
            )),
        };
        Self { touches, entries }
    }
}

impl DecisionQuotes for Quotes<'_> {
    fn decision_quote(&self, symbol: &Symbol) -> DecisionQuote {
        match &self.touches {
            Touches::Fold(fold) => fold.decision_quote(symbol),
            Touches::Read(read) => read.decision_quote(symbol),
        }
    }

    fn entry_spread(&self, symbol: &Symbol) -> EntrySpread {
        self.entries
            .get(symbol)
            .copied()
            .unwrap_or(EntrySpread::Unpriced)
    }
}

/// The state a session deciding on `decision` bars starts from: the one-minute bars of `symbols` folded in beside their
/// decision bars, so each series holds its latest. On five-minute decisions it panics on a daily bar.
pub fn warm(
    minutes: impl IntoIterator<Item = TradeBar>,
    symbols: &BTreeSet<Symbol>,
    decision: DecisionInterval,
) -> MarketState {
    let minutes: Vec<TradeBar> = minutes
        .into_iter()
        .filter(|bar| symbols.contains(bar.symbol()))
        .collect();
    let rolled = rolled_up(&minutes, decision);
    concatenate(
        minutes
            .into_iter()
            .chain(rolled)
            .map(|bar| MarketState::of(MarketEvent::Trades(bar))),
    )
}

/// `minutes` rolled up into `decision` bars, as the archive rolls a session's minutes; none when the minutes are the
/// decision bars already. Panics on a daily bar under five-minute decisions.
fn rolled_up(minutes: &[TradeBar], decision: DecisionInterval) -> Vec<TradeBar> {
    match decision {
        DecisionInterval::OneMinute => Vec::new(),
        DecisionInterval::FiveMinute => roll_up(minutes, BarInterval::FiveMinute)
            .expect("one-minute bars roll up to five minutes"),
    }
}

/// Each symbol's latest close among `bars`, however many bars without one follow it.
pub fn last_closes(bars: &[TradeBar]) -> BTreeMap<Symbol, Price> {
    let mut closes = BTreeMap::new();
    for bar in bars {
        if let Some(close) = bar.sums().open_close().map(|prices| prices.close()) {
            closes
                .entry(bar.symbol().clone())
                .and_modify(|latest: &mut StampedPrice| *latest = (*latest).max(close))
                .or_insert(close);
        }
    }
    closes
        .into_iter()
        .map(|(symbol, close)| (symbol, close.price()))
        .collect()
}

/// The end of the latest decision bar ended by `instant`, which is at or before it.
fn decision_before(instant: DateTime<Utc>, interval: DecisionInterval) -> DateTime<Utc> {
    decision_after(instant, interval) - interval.length()
}

/// The end of the decision bar containing `instant`, which is after it: a five-minute bar ends on the next multiple of
/// five minutes past the hour.
fn decision_after(instant: DateTime<Utc>, interval: DecisionInterval) -> DateTime<Utc> {
    let minute = instant
        .with_second(0)
        .and_then(|minute| minute.with_nanosecond(0))
        .expect("zero seconds and nanoseconds exist in every minute");
    let start = match interval {
        DecisionInterval::OneMinute => minute,
        DecisionInterval::FiveMinute => minute - TimeDelta::minutes(i64::from(minute.minute() % 5)),
    };
    interval.bar_interval().ends(start)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use chrono::{NaiveDate, NaiveTime};
    use uuid::Uuid;

    use super::*;
    use crate::broker::{BrokerError, BrokerOrder, BrokerOrderId};
    use crate::common::book::Position;
    use crate::common::cost::PerShare;
    use crate::common::cost::{BasisPoints, FillStyle};
    use crate::common::decision::fixtures::cost;
    use crate::common::drift::Forecast;
    use crate::common::guard::{Shortability, Tradability, TradabilityRead};
    use crate::common::journal::{ReadLine, Record, RunId, read};
    use crate::common::market::aggregate::{TradeTotals, session_bars};
    use crate::common::market::record::{Partition, Quote, Trade};
    use crate::common::market::trade_bars::{
        ConditionLetter, Correction, OpenClose, Print, Tape, TradeSums,
    };
    use crate::common::market::{DollarVolume, Shares};
    use crate::common::order::{
        ClientOrderId, Marked, MarkoutHorizon, OrderEnding, OrderExecution, OrderReport,
        OrderRequest, OrderStatus,
    };
    use crate::common::replay::{FillModel, Replay, Replayer};
    use crate::common::strategy::Decided;
    use crate::common::strategy::{Exercised, Paper, Strategy, Target};
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;
    use crate::ingest::alpaca::trade_page;
    use crate::ingest::{PrintOrigin, RefusedRow, RowRefusal};

    const DOLLAR: i128 = 1_000_000_000_000;

    /// A name's first stale read warns at once and the next a minute after it, while one in between does not and
    /// another name's first warns on its own.
    #[test]
    fn test_a_stale_read_warns_at_once_then_once_a_minute_per_name() {
        let mut warnings = StaleWarnings::default();
        let (aaa, bbb) = (Symbol::new("AAA").unwrap(), Symbol::new("BBB").unwrap());
        let due = [
            warnings.due(&aaa, at("14:00:00")),
            warnings.due(&aaa, at("14:00:01")),
            warnings.due(&bbb, at("14:00:30")),
            warnings.due(&aaa, at("14:00:59")),
            warnings.due(&aaa, at("14:01:00")),
            warnings.due(&aaa, at("14:01:30")),
            warnings.due(&bbb, at("14:01:30")),
        ];
        assert_eq!(due, [true, false, true, false, true, false, true]);
    }

    impl<D: Decide> Session<D> {
        /// `advance`, named as the tests that stream nothing call it.
        async fn advance_unstreamed(
            &mut self,
            clock: &impl Fn() -> DateTime<Utc>,
            tape: &impl MinuteTape,
            broker: &(impl Broker + Sync),
            journal: &mut Journal,
        ) -> Result<(), SessionError> {
            self.advance(
                clock,
                tape,
                &CachedTradability::new(broker),
                journal,
                std::iter::empty,
            )
            .await
            .map(|_| ())
        }

        /// Streams `quote` into the session's fold and folds it, as a frame received a second after it would.
        fn stream_quote(&mut self, quote: &Quote) {
            use crate::common::fold::event::{QuoteSides, QuoteUpdate};
            let sides = QuoteSides::of(
                Some(quote.bid()),
                Some(quote.ask()),
                quote.bid_size(),
                quote.ask_size(),
            );
            let update = QuoteUpdate::new(
                quote.symbol().clone(),
                quote.timestamp(),
                quote.timestamp(),
                sides,
            )
            .unwrap();
            let event = live::keyed(crate::common::fold::FoldEvent::Quote(update));
            self.receive(
                quote.timestamp() + TimeDelta::seconds(1),
                [Streamed::Events(vec![event])],
            );
        }
    }

    /// The fold of `calendar`'s session on `date` trading `symbols`, ranked in order with no daily history, its market
    /// set SPY alone and AAPL watched, reading a second after each update.
    fn live_fold(calendar: &TradingCalendar, date: SessionDate, symbols: &[Symbol]) -> LiveFold {
        use crate::common::fold::context::{DailyLookback, SessionContext};
        use crate::common::fold::halt::HaltRule;
        use crate::common::fold::market::listed;
        use crate::common::fold::timing::{
            EntryWindow, Horizon, KnownAtSource, PointInTime, ReadDelay,
        };
        use crate::common::fold::{EventFold, Members};
        use crate::common::market::industry::Industry;

        let lookback = DailyLookback::before(calendar, date);
        let contexts = symbols.iter().enumerate().map(|(index, symbol)| {
            SessionContext::new(
                &lookback,
                symbol,
                std::num::NonZeroU16::new(u16::try_from(index + 1).unwrap()).unwrap(),
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap()
        });
        let members = Members::new(contexts, listed(date, &["SPY"]))
            .watching(BTreeSet::from([Symbol::new("AAPL").unwrap()]));
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 15),
            Horizon::After(std::num::NonZeroU32::new(60).unwrap()),
            KnownAtSource::SipStamp,
        );
        let halts = HaltRule::Conditions {
            unresumed_pause: crate::common::fold::halt::HaltSpan::new(TimeDelta::seconds(60))
                .unwrap(),
        };
        LiveFold::new(
            EventFold::open(
                calendar.session(date).unwrap(),
                point_in_time,
                members,
                halts,
            )
            .unwrap(),
        )
    }

    fn at(text: &str) -> DateTime<Utc> {
        format!("2026-10-07T{text}Z").parse().unwrap()
    }

    fn spy() -> Symbol {
        Symbol::new("SPY").unwrap()
    }

    /// A strategy that always wants one SPY share.
    #[derive(Clone)]
    struct OneShare;

    impl Strategy for OneShare {
        fn decide(&self, _: &MarketState, _: &Book) -> Target {
            Target::new(BTreeMap::from([(spy(), Shares::whole(1).unwrap())]))
        }
    }

    /// A broker that fills every order at once at `ticks`, keeping its own book, which starts wherever a test puts it,
    /// and every fill it made.
    struct Filling {
        ticks: Mutex<i64>,
        filled: Mutex<Vec<Fill>>,
        /// Each fill as the account reports it, keyed to the order it filled.
        reported: Mutex<Vec<crate::broker::BrokerFill>>,
        /// Whether orders fill; when they do not, each stays open and its cancel never takes.
        fills: bool,
        /// Whether reading the book fails, as when the broker answers with a malformed cash field.
        book_unreadable: bool,
        book: Mutex<Book>,
        last: Mutex<Option<BrokerOrder>>,
        /// How many times every position was asked closed.
        closes: Mutex<u32>,
        /// How long each submission takes to answer.
        submit_takes: Duration,
        /// The names the account reports listed but not open to orders.
        untradable: BTreeSet<Symbol>,
    }

    impl Filling {
        fn new(ticks: i64, book: Book) -> Self {
            Self {
                ticks: Mutex::new(ticks),
                filled: Mutex::new(Vec::new()),
                reported: Mutex::new(Vec::new()),
                fills: true,
                book_unreadable: false,
                book: Mutex::new(book),
                last: Mutex::new(None),
                closes: Mutex::new(0),
                submit_takes: Duration::ZERO,
                untradable: BTreeSet::new(),
            }
        }
    }

    impl Broker for Filling {
        async fn submit(&self, request: &OrderRequest) -> Result<BrokerOrder, BrokerError> {
            tokio::time::sleep(self.submit_takes).await;
            let order = request.order();
            let price = Price::from_ticks(*self.ticks.lock().unwrap()).unwrap();
            if !self.fills {
                let open = BrokerOrder::new(
                    BrokerOrderId::new("broker-1".to_string()),
                    OrderReport::new(OrderStatus::Open, None, at("14:05:02")),
                );
                *self.last.lock().unwrap() = Some(open.clone());
                return Ok(open);
            }
            let fill = Fill::new(
                at("14:05:02"),
                order.symbol().clone(),
                order.side(),
                order.shares(),
                price,
                DollarVolume::default(),
            )
            .unwrap();
            let mut book = self.book.lock().unwrap();
            *book = std::mem::take(&mut *book).combine(Book::of(&fill));
            let broker_id = BrokerOrderId::new(request.client_order_id().to_string());
            self.reported
                .lock()
                .unwrap()
                .push(crate::broker::BrokerFill::new(
                    crate::common::order::FillId::new(request.client_order_id().to_string()),
                    broker_id.clone(),
                    fill.clone(),
                ));
            self.filled.lock().unwrap().push(fill);
            let filled = BrokerOrder::new(
                broker_id,
                OrderReport::new(
                    OrderStatus::Closed(OrderEnding::Filled),
                    OrderExecution::new(order.shares(), price),
                    at("14:05:02"),
                ),
            );
            *self.last.lock().unwrap() = Some(filled.clone());
            Ok(filled)
        }

        async fn order(&self, _: ClientOrderId) -> Result<BrokerOrder, BrokerError> {
            Ok(self
                .last
                .lock()
                .unwrap()
                .clone()
                .expect("an order was submitted"))
        }

        async fn cancel(&self, _: &BrokerOrderId) -> Result<(), BrokerError> {
            Ok(())
        }

        async fn tradability(&self, symbols: &[Symbol]) -> Result<TradabilityRead, BrokerError> {
            Ok(TradabilityRead::new(
                symbols
                    .iter()
                    .map(|symbol| match self.untradable.contains(symbol) {
                        true => (symbol.clone(), Tradability::Untradable),
                        false => (symbol.clone(), Tradability::Fractionable),
                    })
                    .collect(),
                symbols
                    .iter()
                    .map(|symbol| (symbol.clone(), Shortability::EasyToBorrow))
                    .collect(),
            ))
        }

        async fn book(&self) -> Result<Book, BrokerError> {
            if self.book_unreadable {
                return Err(BrokerError::Malformed {
                    field: "cash",
                    raw: "unreadable".to_string(),
                });
            }
            Ok(self.book.lock().unwrap().clone())
        }

        /// Closes every position at `ticks` and counts the request.
        async fn close_all(&self) -> Result<(), BrokerError> {
            *self.closes.lock().unwrap() += 1;
            let price = Price::from_ticks(*self.ticks.lock().unwrap()).unwrap();
            let mut book = self.book.lock().unwrap();
            *book = Book::funded(book.value(|_| Some(price)).unwrap());
            Ok(())
        }

        /// Every order fills on submit, so none is ever open.
        async fn any_order_open(&self) -> Result<bool, BrokerError> {
            Ok(false)
        }

        async fn fills_after(
            &self,
            _: DateTime<Utc>,
        ) -> Result<Vec<crate::broker::BrokerFill>, BrokerError> {
            Ok(self.reported.lock().unwrap().clone())
        }
    }

    fn spy_fill(text: &str, side: crate::common::book::Side, ticks: i64) -> Fill {
        Fill::new(
            at(text),
            spy(),
            side,
            Shares::whole(10).unwrap(),
            Price::from_ticks(ticks).unwrap(),
            DollarVolume::default(),
        )
        .unwrap()
    }

    /// The reading's closing book is the opening book with every fill since the open, the backstop's included, not the
    /// session's own book, which the flatten never updates: opened at $10,000, ten SPY bought at $700 and sold at
    /// $701 close flat at $10,010, a $10 gross, whatever the session's book still holds.
    #[test]
    fn test_the_viability_reading_closes_the_opening_book_with_every_fill() {
        use crate::common::book::Side;
        let bought = spy_fill("14:05:02", Side::Buy, 700_000_000);
        let held = Book::funded(Cash::from_units(3_000 * DOLLAR)).combine(Book::of(&bought));
        let session = session(TimeDelta::minutes(1), held);
        let opened = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let fills = [bought, spy_fill("19:58:01", Side::Sell, 701_000_000)];
        let reading = session
            .viability(
                at("20:00:00"),
                None,
                &opened,
                &fills,
                CoverageRead::new(
                    Coverage::Session,
                    crate::common::viability::CoverageSource::Journal,
                ),
            )
            .unwrap();
        assert_eq!(
            reading.gross(),
            &Gross::Valued(Cash::from_units(10 * DOLLAR))
        );
    }

    /// A run resumes the session when the day's journal holds another run's opening, written through the journal;
    /// its own opening, whenever stamped, leaves the session whole.
    #[test]
    fn test_a_run_resumes_only_after_another_run_journaled_the_session() {
        let (mut journal, directory) = journal();
        let today = SessionDate::at(at("15:00:00"));
        let started = at("15:00:00");
        let this_run = journal.run_id();
        assert_eq!(
            coverage(&journal.session_lines(today).unwrap(), this_run, started),
            Coverage::Session
        );
        let opened = Observation::SessionOpened(crate::common::journal::SessionOpened::new(
            today,
            &Book::funded(Cash::from_units(10_000 * DOLLAR)),
            Cash::from_units(10_000 * DOLLAR),
        ));
        journal.append(at("14:30:00"), opened.clone()).unwrap();
        assert_eq!(
            coverage(&journal.session_lines(today).unwrap(), this_run, started),
            Coverage::Session
        );
        let mut other = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        other.append(at("15:30:00"), opened).unwrap();
        assert_eq!(
            coverage(&journal.session_lines(today).unwrap(), this_run, started),
            Coverage::ResumedAt(started)
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// Only another run's opening or decision resumes the session: this run's own lines, another run's other records
    /// and a line that does not read each leave it whole.
    #[test]
    fn test_only_another_runs_opening_or_decision_resumes_the_session() {
        let started = at("15:00:00");
        let this_run = RunId::new(Uuid::from_u128(1));
        let line = |run: u128, event_type: &str| {
            crate::common::journal::read_one(
                1,
                &format!(
                    r#"{{"schema_version":1,"run_id":"00000000-0000-0000-0000-00000000000{run}","sequence":1,"timestamp":"2026-10-07T14:00:00Z","event_type":"{event_type}","payload":{{}}}}"#
                ),
            )
        };
        let own = [
            line(1, "session_opened"),
            line(1, "target_decided"),
            line(1, "configuration_resolved"),
        ];
        assert!(own.iter().all(|line| matches!(line, ReadLine::Read(_))));
        assert_eq!(coverage(&own, this_run, started), Coverage::Session);
        assert_eq!(
            coverage(&[line(2, "session_opened")], this_run, started),
            Coverage::ResumedAt(started)
        );
        assert_eq!(
            coverage(&[line(2, "target_decided")], this_run, started),
            Coverage::ResumedAt(started)
        );
        let other_record = line(2, "configuration_resolved");
        assert!(matches!(other_record, ReadLine::Read(_)));
        assert_eq!(
            coverage(&[other_record], this_run, started),
            Coverage::Session
        );
        let unread = crate::common::journal::read_one(1, r#"{"schema_version":1,"run"#);
        assert!(matches!(unread, ReadLine::Unreadable { .. }));
        assert_eq!(coverage(&[unread], this_run, started), Coverage::Session);
    }

    /// When the journal does not read, a run resumes only when a fill since the open came before it started.
    #[test]
    fn test_a_run_falls_back_to_an_earlier_fill_when_the_journal_is_unread() {
        use crate::common::book::Side;
        let started = at("15:00:00");
        assert_eq!(coverage_from_fills(&[], started), Coverage::Session);
        assert_eq!(
            coverage_from_fills(&[spy_fill("15:00:01", Side::Buy, 700_000_000)], started),
            Coverage::Session
        );
        assert_eq!(
            coverage_from_fills(&[spy_fill("14:59:59", Side::Buy, 700_000_000)], started),
            Coverage::ResumedAt(started)
        );
    }

    fn session(stale_after: TimeDelta, funded: Book) -> Session<Exercised<OneShare>> {
        session_capped(stale_after, funded, 5_000 * DOLLAR)
    }

    /// `session` with each name capped at `per_name` cash units.
    fn session_capped(
        stale_after: TimeDelta,
        funded: Book,
        per_name: i128,
    ) -> Session<Exercised<OneShare>> {
        session_from(
            stale_after,
            funded,
            per_name,
            at("14:00:00"),
            DecisionInterval::FiveMinute,
        )
    }

    /// A session of the 2026-10-07 calendar, which closes at 20:00 UTC, building from `open` with a two-second wait.
    fn session_from(
        stale_after: TimeDelta,
        funded: Book,
        per_name: i128,
        open: DateTime<Utc>,
        decision: DecisionInterval,
    ) -> Session<Exercised<OneShare>> {
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let limits = Limits::new(
            dollars(10_000),
            Cash::from_units(per_name),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        session_limited(stale_after, funded, limits, open, decision)
    }

    /// `session_from` held to `limits`, each held name opening at $700.
    fn session_limited(
        stale_after: TimeDelta,
        funded: Book,
        limits: Limits,
        open: DateTime<Utc>,
        decision: DecisionInterval,
    ) -> Session<Exercised<OneShare>> {
        let losses = NameLosses::open(&funded, |_| Price::from_ticks(700_000_000).ok()).unwrap();
        let opening = Cash::from_units(10_000 * DOLLAR);
        session_resumed(stale_after, funded, opening, losses, limits, open, decision)
    }

    /// `session_limited` holding `book`, opened worth `opening` with each name's session so far in `losses`.
    fn session_resumed(
        stale_after: TimeDelta,
        book: Book,
        opening: Cash,
        losses: NameLosses,
        limits: Limits,
        open: DateTime<Utc>,
        decision: DecisionInterval,
    ) -> Session<Exercised<OneShare>> {
        let patience = Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap();
        let settings = SessionSettings::new(
            decision,
            limits,
            patience,
            Staleness::new(stale_after).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let close = NaiveTime::from_hms_opt(16, 0, 0).unwrap();
        session_of(
            OneShare,
            settings,
            vec![spy()],
            book,
            opening,
            losses,
            (open, close),
        )
    }

    /// `symbol` quoted a cent wide around $700 at the 2026-10-07 calendar's 09:30 Eastern open, before any event a
    /// test streams.
    fn opening_quote(symbol: &Symbol) -> Quote {
        Quote::new(
            symbol.clone(),
            at("13:30:00"),
            Price::from_ticks(699_995_000).unwrap(),
            Price::from_ticks(700_005_000).unwrap(),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap()
    }

    /// `session_deciding` exercising `strategy` on the paper account's licence, each of `symbols` quoted a cent wide
    /// around $700 at the open, so a leg adding exposure is priced under a limit.
    fn session_of<S: Strategy>(
        strategy: S,
        settings: SessionSettings,
        symbols: Vec<Symbol>,
        book: Book,
        opening: Cash,
        losses: NameLosses,
        hours: (DateTime<Utc>, NaiveTime),
    ) -> Session<Exercised<S>> {
        let quotes: Vec<Quote> = symbols.iter().map(opening_quote).collect();
        let mut session = session_deciding(
            Exercised::new(strategy, Paper::attested()),
            settings,
            symbols,
            book,
            opening,
            losses,
            hours,
        );
        for quote in &quotes {
            session.stream_quote(quote);
        }
        session
    }

    /// A session of the 2026-10-07 calendar closing at `close` Eastern, deciding with `decider` over `symbols` from an
    /// empty state, priced under the decision fixtures' cost model and building from `open`.
    fn session_deciding<D: Decide>(
        decider: D,
        settings: SessionSettings,
        symbols: Vec<Symbol>,
        book: Book,
        opening: Cash,
        losses: NameLosses,
        (open, close): (DateTime<Utc>, NaiveTime),
    ) -> Session<D> {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap());
        let calendar = TradingCalendar::new(
            vec![
                TradingSession::new(date, NaiveTime::from_hms_opt(9, 30, 0).unwrap(), close)
                    .unwrap(),
            ],
            SessionRange::single(date),
        )
        .unwrap();
        let live = live_fold(&calendar, date, &symbols);
        Session::new(
            Played::throughout(decider),
            cost(),
            settings,
            calendar,
            date,
            TradeConditions::new(BTreeMap::new()),
            symbols,
            MarketState::default(),
            live,
            book,
            opening,
            losses,
            open,
        )
    }

    /// A tape of filed prints that answers each window asked with the prints stamped in it and every refused row filed,
    /// and fails the minutes starting at an instant in `failing`, recording every window asked.
    #[derive(Default)]
    struct Scripted {
        prints: Mutex<Vec<AlpacaTradeOutcome>>,
        failing: Mutex<BTreeSet<DateTime<Utc>>>,
        asked: Mutex<Vec<(DateTime<Utc>, DateTime<Utc>)>>,
    }

    impl Scripted {
        fn file(&self, outcome: AlpacaTradeOutcome) {
            self.prints.lock().unwrap().push(outcome);
        }

        /// How many times the window from `start` to `end` was asked for.
        fn times_asked(&self, start: &str, end: &str) -> usize {
            let window = (at(start), at(end));
            self.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|asked| **asked == window)
                .count()
        }
    }

    impl MinuteTape for Scripted {
        async fn trades_between(
            &self,
            _: &[Symbol],
            start: DateTime<Utc>,
            end: DateTime<Utc>,
        ) -> Result<Vec<AlpacaTradeOutcome>, MinuteUnread> {
            self.asked.lock().unwrap().push((start, end));
            if self.failing.lock().unwrap().contains(&start) {
                return Err(MinuteUnread::Fetch(FetchError::Exhausted {
                    attempts: 3,
                    last: "timed out".to_string(),
                }));
            }
            Ok(self
                .prints
                .lock()
                .unwrap()
                .iter()
                .filter(|outcome| match outcome {
                    AlpacaTradeOutcome::Print { print, .. } => {
                        start <= print.timestamp() && print.timestamp() < end
                    }
                    AlpacaTradeOutcome::Refused(_) => true,
                })
                .cloned()
                .collect())
        }
    }

    /// A one-share SPY print at `when` for `ticks`, a regular sale on the consolidated tape.
    fn print(when: &str, ticks: i64) -> AlpacaTradeOutcome {
        print_of(&spy(), at(when), ticks, 1, ' ')
    }

    /// A print of `shares` of `symbol` at `instant` for `ticks` on the consolidated tape, carrying condition `letter`.
    fn print_of(
        symbol: &Symbol,
        instant: DateTime<Utc>,
        ticks: i64,
        shares: u64,
        letter: char,
    ) -> AlpacaTradeOutcome {
        let trade = Trade::new(
            symbol.clone(),
            instant,
            Price::from_ticks(ticks).unwrap(),
            Shares::whole(shares).unwrap(),
        )
        .unwrap();
        AlpacaTradeOutcome::Print {
            print: Print::Trade(trade),
            tape: Tape::ConsolidatedTape,
            letters: vec![ConditionLetter::of(letter)],
            correction: Correction::Stands,
            origin: PrintOrigin {
                exchange: Some("Z".to_string()),
                tape: "A".to_string(),
                id: Some("1".to_string()),
            },
        }
    }

    /// Every record's event type in the order the journal wrote them, across its session files, since the session's fixed
    /// clock and execution's wall clock can file one run under two dates.
    fn journaled(directory: &std::path::Path) -> Vec<&'static str> {
        records(directory)
            .iter()
            .map(|record| record.observation().event_type())
            .collect()
    }

    /// Every record in the order the journal wrote them.
    fn records(directory: &std::path::Path) -> Vec<Record> {
        let mut records: Vec<_> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "jsonl")
            })
            .flat_map(|path| read(&std::fs::read_to_string(path).unwrap()))
            .map(|line| match line {
                ReadLine::Read(read) => read.record(),
                ReadLine::Unreadable { line, cause, .. } => panic!("line {line}: {cause:?}"),
            })
            .collect();
        records.sort_by_key(|record| record.sequence());
        records
    }

    /// Every record's payload in the order the journal wrote them.
    fn payloads(directory: &std::path::Path) -> Vec<serde_json::Value> {
        records(directory)
            .iter()
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .collect()
    }

    fn journal() -> (Journal, std::path::PathBuf) {
        let directory = std::env::temp_dir().join(format!("fund-trader-{}", Uuid::new_v4()));
        (
            Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap(),
            directory,
        )
    }

    /// A session forecasting `AAA` on a calendar closing at 20:00 UTC, funded with $10,000 and holding nothing from
    /// `flat_before_close` before the close, `AAA`'s last one-minute close $10 at `closed_at`.
    fn forecasting_session(
        flat_before_close: TimeDelta,
        closed_at: &str,
    ) -> Session<crate::common::strategy::forecasting::Forecasting> {
        use crate::common::decision::{DepthCap, Sizing, fixtures};
        use crate::common::fold::timing::Horizon;
        use crate::common::strategy::forecasting::Forecasting;

        let aaa = Symbol::new("AAA").unwrap();
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let forecasting = Forecasting::new(
            fixtures::model(),
            Horizon::After(std::num::NonZeroU32::new(60).unwrap()),
            Sizing::new(
                crate::common::market::DollarVolume::from_units(1_000 * 1_000_000_000_000),
                DepthCap::Uncapped,
            )
            .unwrap(),
        );
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            flat_before_close,
        )
        .unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            Staleness::new(TimeDelta::minutes(5)).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let mut session = session_deciding(
            forecasting,
            settings,
            vec![aaa],
            funded,
            dollars(10_000),
            NameLosses::default(),
            (at("13:30:00"), NaiveTime::from_hms_opt(16, 0, 0).unwrap()),
        );
        session.fold_in(MarketEvent::Trades(closing("AAA", closed_at, 10_000_000)));
        session
    }

    /// A read the forecast admits buys `AAA` through risk at its fresh price: the decision journals the read as its
    /// trigger with the decide step's latency and the read's lag, the order carries the read's touch rather than the
    /// state's, and the session's viability counts the admission.
    #[tokio::test(start_paused = true)]
    async fn test_an_admitted_read_trades_and_journals_its_trigger_and_quote() {
        use crate::common::decision::fixtures;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let aaa = Symbol::new("AAA").unwrap();
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(10_010_000, funded);
        let mut session = forecasting_session(TimeDelta::minutes(15), "14:09:00");
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let read = fixtures::read_when("AAA", at("14:10:00"), 1.0, touch);
        let (mut journal, directory) = journal();
        session
            .on_read(
                &|| at("14:10:01"),
                &read,
                &CachedTradability::new(&broker),
                &mut journal,
            )
            .await
            .unwrap();
        let records = payloads(&directory);
        let events = journaled(&directory);
        let decided = &records[events
            .iter()
            .position(|event| *event == "target_decided")
            .unwrap()];
        assert_eq!(decided["trigger"]["kind"], "read");
        assert_eq!(decided["trigger"]["symbol"], "AAA");
        assert_eq!(decided["latency"]["read_lag_microseconds"], 1_000_000);
        let submitted = &records[events
            .iter()
            .position(|event| *event == "order_submitted")
            .unwrap_or_else(|| panic!("{events:?} {decided}"))];
        assert_eq!(submitted["symbol"], "AAA");
        assert_eq!(submitted["quote"], serde_json::to_value(touch).unwrap());
        assert_eq!(session.viability.admitted_count(), 1);
        assert_eq!(
            session.book.position(&aaa),
            Position::from_units(99_900_099)
        );
    }

    /// A read released in the receive that also took the stream's loss reads its name as unquoted since the loss, not
    /// at the touch it carried from before it, so the buy it decides is held with that cause rather than sent at the
    /// market.
    #[tokio::test(start_paused = true)]
    async fn test_a_read_taken_with_a_loss_holds_its_increase() {
        use crate::common::decision::fixtures;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(10_010_000, funded);
        let mut session = forecasting_session(TimeDelta::minutes(15), "14:09:00");
        session.receive(
            at("14:10:00.500"),
            [Streamed::Lost {
                at: at("14:10:00.200"),
            }],
        );
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let read = fixtures::read_when("AAA", at("14:10:00"), 1.0, touch);
        let (mut journal, directory) = journal();
        session
            .on_read(
                &|| at("14:10:01"),
                &read,
                &CachedTradability::new(&broker),
                &mut journal,
            )
            .await
            .unwrap();
        let events = journaled(&directory);
        assert!(!events.contains(&"order_submitted"), "{events:?}");
        let guarded = &payloads(&directory)[events
            .iter()
            .position(|event| *event == "order_guarded")
            .unwrap_or_else(|| panic!("{events:?}"))];
        assert_eq!(
            guarded["cause"],
            serde_json::json!({"unquoted": {"quote": {"unquoted": {"cause": {"stream_lost": {"since": "2026-10-07T14:10:00.200Z"}}}}}})
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A read whose order goes unanswered for an hour is dropped when the backstop falls due, as a bar's decision is,
    /// so the book is still closed out two minutes before the close.
    #[tokio::test(start_paused = true)]
    async fn test_a_stalled_read_decision_does_not_delay_the_backstop() {
        use crate::common::decision::fixtures;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let mut broker = Filling::new(10_010_000, funded);
        broker.submit_takes = Duration::from_secs(3_600);
        let mut session = forecasting_session(TimeDelta::zero(), "19:54:00");
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let read = fixtures::read_when("AAA", at("19:55:00"), 1.0, touch);
        let (mut journal, directory) = journal();
        let started = tokio::time::Instant::now();
        let clock = || at("19:55:01") + TimeDelta::from_std(started.elapsed()).unwrap();
        session
            .on_read(
                &clock,
                &read,
                &CachedTradability::new(&broker),
                &mut journal,
            )
            .await
            .unwrap();
        assert_eq!(*broker.closes.lock().unwrap(), 1);
        let flattened = records(&directory)
            .into_iter()
            .filter(|record| record.observation().event_type() == "book_flattened")
            .map(|record| record.timestamp())
            .collect::<Vec<_>>();
        assert_eq!(flattened, [at("19:58:00")]);
        assert!(journaled(&directory).contains(&"order_submitted"));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A strategy that wants one SPY share while SPY's last one-minute close is at most $700, and two above it.
    #[derive(Clone)]
    struct CloseShares;

    impl Strategy for CloseShares {
        fn decide(&self, state: &MarketState, _: &Book) -> Target {
            let above = state
                .last_close(&spy(), BarInterval::OneMinute)
                .is_some_and(|close| close.price() > Price::from_ticks(700_000_000).unwrap());
            let shares = match above {
                true => 2,
                false => 1,
            };
            Target::new(BTreeMap::from([(spy(), Shares::whole(shares).unwrap())]))
        }
    }

    /// A funded session of SPY opened at 14:00 exercising `strategy`, SPY's last close $700 at 14:09.
    fn session_reading<S: Strategy>(strategy: S) -> Session<Exercised<S>> {
        session_reading_with(Exercised::new(strategy, Paper::attested()))
    }

    /// A funded session of SPY opened at 14:00 deciding with `decider`, SPY's last close $700 at 14:09.
    fn session_reading_with<D: Decide>(decider: D) -> Session<D> {
        session_holding(decider, Book::funded(Cash::from_units(10_000 * DOLLAR)))
    }

    /// A session of SPY opened at 14:00 on `funded` deciding with `decider`, SPY's last close $700 at 14:09.
    fn session_holding<D: Decide>(decider: D, funded: Book) -> Session<D> {
        let losses = NameLosses::open(&funded, |_| Price::from_ticks(700_000_000).ok()).unwrap();
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            Staleness::new(TimeDelta::minutes(5)).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let mut session = session_deciding(
            decider,
            settings,
            vec![spy()],
            funded,
            dollars(10_000),
            losses,
            (at("14:00:00"), NaiveTime::from_hms_opt(16, 0, 0).unwrap()),
        );
        session.fold_in(MarketEvent::Trades(closing("SPY", "14:09:00", 700_000_000)));
        session
    }

    /// A read of SPY at `instant`, handed to the session a second later.
    async fn read_spy<D: Decide>(
        session: &mut Session<D>,
        instant: &str,
        broker: &Filling,
        journal: &mut Journal,
    ) {
        use crate::common::decision::fixtures;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let read = fixtures::read_when("SPY", at(instant), 1.0, touch);
        session
            .on_read(
                &|| at(instant) + TimeDelta::seconds(1),
                &read,
                &CachedTradability::new(broker),
                journal,
            )
            .await
            .unwrap();
    }

    /// A name the broker reports untradable is cut in the solve, held where the book holds it with the cut journaled,
    /// so no order for it reaches the guard to be trimmed there, and the read, changing nothing, reconciles nothing.
    #[tokio::test(start_paused = true)]
    async fn test_an_untradable_name_is_cut_in_the_solve_not_trimmed_by_the_guard() {
        let mut session = session_reading(CloseShares);
        let mut broker = Filling::new(700_000_000, Book::funded(Cash::from_units(10_000 * DOLLAR)));
        broker.untradable.insert(spy());
        let (mut journal, directory) = journal();
        read_spy(&mut session, "14:10:00", &broker, &mut journal).await;
        assert_eq!(journaled(&directory), ["target_decided"]);
        let decided =
            serde_json::to_value(records(&directory)[0].observation()).unwrap()["payload"].clone();
        assert_eq!(decided["solver"], "quadratic");
        assert_eq!(
            decided["solution"]["cuts"],
            serde_json::json!([{"untraded": {
                "symbol": "SPY",
                "wanted": 1_000_000,
                "held": "0",
                "cause": "untradable"
            }}]),
            "{decided}"
        );
        assert_eq!(decided["licensed"]["licensing"], "reducing");
        assert_eq!(session.standing(), &Standing::Trading);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A book holding SPY at a fractional short it cannot trade is targeted at the whole shares toward flat; the guard
    /// holds the half share left as untradable, and the session trades on rather than halting as misguided.
    #[tokio::test(start_paused = true)]
    async fn test_a_frozen_fractional_short_does_not_halt_the_session() {
        let book = Book::reported(
            Cash::from_units(10_000 * DOLLAR),
            [(spy(), Position::from_units(-2_500_000))],
        );
        let mut session =
            session_holding(Exercised::new(CloseShares, Paper::attested()), book.clone());
        let mut broker = Filling::new(700_000_000, book);
        broker.untradable.insert(spy());
        let (mut journal, directory) = journal();
        read_spy(&mut session, "14:10:00", &broker, &mut journal).await;
        assert_eq!(session.standing(), &Standing::Trading);
        assert!(broker.filled.lock().unwrap().is_empty());
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// An event the stream hands the session inside its window is held, and the session wakes as the window passes.
    #[test]
    fn test_a_held_event_wakes_the_session_as_its_window_passes() {
        use crate::common::fold::event::{QuoteSides, QuoteUpdate};
        let mut session = session_reading(OneShare);
        let sides = QuoteSides::of(
            Some(Price::from_ticks(700_000_000).unwrap()),
            Some(Price::from_ticks(700_010_000).unwrap()),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        );
        let update = QuoteUpdate::new(spy(), at("14:10:00"), at("14:10:00"), sides).unwrap();
        let event = live::keyed(crate::common::fold::FoldEvent::Quote(update));
        session.receive(at("14:10:00.100"), [Streamed::Events(vec![event])]);
        assert_eq!(session.next_wake(), Some(at("14:10:00.500")));
    }

    /// Three reads deciding the same target journal the first decision alone, the other two only tallied, and the
    /// tally journals with both reads and the slowest step among them, which a paused clock holds at zero.
    #[tokio::test(start_paused = true)]
    async fn test_reads_repeating_a_decision_are_tallied_rather_than_journaled() {
        let mut session = session_reading(OneShare);
        let broker = Filling::new(700_000_000, Book::funded(Cash::from_units(10_000 * DOLLAR)));
        let (mut journal, directory) = journal();
        for instant in ["14:10:00", "14:10:01", "14:10:02"] {
            read_spy(&mut session, instant, &broker, &mut journal).await;
        }
        session
            .journal_reads_tallied(at("16:00:00"), &mut journal)
            .unwrap();
        let events = journaled(&directory);
        assert_eq!(
            events
                .iter()
                .filter(|event| **event == "target_decided")
                .count(),
            1,
            "{events:?}"
        );
        assert_eq!(events.last(), Some(&"reads_tallied"));
        assert_eq!(
            payloads(&directory).last().unwrap(),
            &serde_json::json!({
                "repeated": {"SPY": {"reads": 2, "largest_step_microseconds": 0}},
                "stale": {},
                "between": {"first": "2026-10-07T14:10:01Z", "last": "2026-10-07T14:10:02Z"}
            })
        );
        assert_eq!(
            session.book.position(&spy()),
            Position::from_units(1_000_000)
        );
    }

    /// A read whose target the book already holds sends nothing and reconciles nothing: of three reads wanting one
    /// share, only the first, which buys it, reads the broker's book.
    #[tokio::test(start_paused = true)]
    async fn test_a_read_with_no_orders_skips_the_broker() {
        let mut session = session_reading(OneShare);
        let broker = Filling::new(700_000_000, Book::funded(Cash::from_units(10_000 * DOLLAR)));
        let (mut journal, directory) = journal();
        for instant in ["14:10:00", "14:10:01", "14:10:02"] {
            read_spy(&mut session, instant, &broker, &mut journal).await;
        }
        let events = journaled(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| **event == "book_reconciled")
                .count(),
            1,
            "{events:?}"
        );
    }

    /// Wants nothing at every read, scored to the next of `forecasts` in millionths a share, unpriced.
    struct Forecasts(std::collections::VecDeque<i64>);

    impl Decide for Forecasts {
        fn decide(&mut self, _: Decision<'_>, _: &CostModel) -> Decided {
            let forecast = self.0.pop_front().expect("a forecast for every read");
            let forecast = Forecast::new(PerShare::from_millionths(forecast).unwrap(), None);
            Decided::flat().forecasting(Some(forecast))
        }

        fn horizon(&self, _: &MarketState) -> Option<Horizon> {
            None
        }
    }

    /// Reads deciding the same flat target journal the first decision and, of the rest, only the read whose forecast
    /// moved past the root mean square of the name's read-to-read changes, naming where it moved from; the others are
    /// tallied.
    #[tokio::test(start_paused = true)]
    async fn test_a_repeated_decision_journals_when_its_forecast_moves_past_its_noise() {
        let mut session = session_reading_with(Forecasts([100, 110, 100, 130, 130].into()));
        let broker = Filling::new(700_000_000, Book::funded(Cash::from_units(10_000 * DOLLAR)));
        let (mut journal, directory) = journal();
        for instant in ["14:10:00", "14:10:01", "14:10:02", "14:10:03", "14:10:04"] {
            read_spy(&mut session, instant, &broker, &mut journal).await;
        }
        let forecasts: Vec<serde_json::Value> = journaled(&directory)
            .iter()
            .zip(payloads(&directory))
            .filter(|(event, _)| **event == "target_decided")
            .map(|(_, payload)| payload["forecast"].clone())
            .collect();
        assert_eq!(
            forecasts,
            [
                serde_json::json!({"forecast": 100, "priced": null, "journaled": {"kind": "decided"}}),
                serde_json::json!({
                    "forecast": 130,
                    "priced": null,
                    "journaled": {"kind": "moved", "from": 100, "noise": 19}
                }),
            ]
        );
        assert_eq!(session.tallied.repeated()[&spy()].reads(), 3);
    }

    /// Two bar decisions and the close each journal the reads tallied since the last, and the three combine to the
    /// session's whole tally, so a crash between them loses only the tally since the last bar; a bar with no read
    /// since the last tally journals none.
    #[tokio::test(start_paused = true)]
    async fn test_reads_tallied_journal_at_each_bar_and_combine_to_the_session() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(700_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        for instant in ["14:03:00", "14:03:01", "14:03:02"] {
            read_spy(&mut session, instant, &broker, &mut journal).await;
        }
        tape.file(print("14:04:30", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        for instant in ["14:06:00", "14:06:01"] {
            read_spy(&mut session, instant, &broker, &mut journal).await;
        }
        tape.file(print("14:09:30", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:10:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        for instant in ["14:11:00", "14:11:01", "14:11:02", "14:11:03"] {
            read_spy(&mut session, instant, &broker, &mut journal).await;
        }
        session
            .journal_reads_tallied(at("16:00:00"), &mut journal)
            .unwrap();
        let tallies: Vec<ReadsTallied> = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "reads_tallied")
            .map(|record| {
                serde_json::from_value(
                    serde_json::to_value(record.observation()).unwrap()["payload"].clone(),
                )
                .unwrap()
            })
            .collect();
        let reads = |tallied: &ReadsTallied| {
            tallied
                .repeated()
                .values()
                .map(|reads| reads.reads())
                .sum::<u64>()
        };
        assert_eq!(tallies.iter().map(reads).collect::<Vec<_>>(), [2, 2, 4]);
        assert_eq!(
            serde_json::to_value(crate::common::monoid::concatenate(tallies)).unwrap(),
            serde_json::json!({
                "repeated": {"SPY": {"reads": 8, "largest_step_microseconds": 0}},
                "stale": {},
                "between": {"first": "2026-10-07T14:03:01Z", "last": "2026-10-07T14:11:03Z"}
            })
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A read handed over 1.5 seconds after its instant, the second's read delay and half-second window, is decided;
    /// one released after a stall past that is not decided but counted stale with its lag, and the count journals.
    #[tokio::test(start_paused = true)]
    async fn test_a_read_released_past_the_stale_bound_is_counted_not_decided() {
        use crate::common::decision::fixtures;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let mut session = session_reading(OneShare);
        let broker = Filling::new(700_000_000, Book::funded(Cash::from_units(10_000 * DOLLAR)));
        let (mut journal, directory) = journal();
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let stalled = fixtures::read_when("SPY", at("14:10:00"), 1.0, touch);
        session
            .on_read(
                &|| at("14:10:01.501"),
                &stalled,
                &CachedTradability::new(&broker),
                &mut journal,
            )
            .await
            .unwrap();
        assert!(journaled(&directory).is_empty());
        assert_eq!(session.book.position(&spy()), Position::default());
        let inside = fixtures::read_when("SPY", at("14:10:02"), 1.0, touch);
        session
            .on_read(
                &|| at("14:10:03.500"),
                &inside,
                &CachedTradability::new(&broker),
                &mut journal,
            )
            .await
            .unwrap();
        assert_eq!(
            session.book.position(&spy()),
            Position::from_units(1_000_000)
        );
        session
            .journal_reads_tallied(at("16:00:00"), &mut journal)
            .unwrap();
        assert_eq!(
            payloads(&directory).last().unwrap(),
            &serde_json::json!({
                "repeated": {},
                "stale": {"SPY": {"reads": 1, "largest_lag_microseconds": 1_501_000}},
                "between": {"first": "2026-10-07T14:10:00Z", "last": "2026-10-07T14:10:00Z"}
            })
        );
    }

    /// A read whose target moved from the last journaled decision is journaled again, a read repeating it is tallied,
    /// and a bar's decision is journaled even when it repeats.
    #[tokio::test(start_paused = true)]
    async fn test_a_changed_read_and_every_bar_are_journaled() {
        let mut session = session_reading(CloseShares);
        let broker = Filling::new(700_000_000, Book::funded(Cash::from_units(10_000 * DOLLAR)));
        let (mut journal, directory) = journal();
        read_spy(&mut session, "14:10:00", &broker, &mut journal).await;
        read_spy(&mut session, "14:10:01", &broker, &mut journal).await;
        session.fold_in(MarketEvent::Trades(closing("SPY", "14:10:00", 710_000_000)));
        read_spy(&mut session, "14:11:00", &broker, &mut journal).await;
        read_spy(&mut session, "14:11:01", &broker, &mut journal).await;
        session
            .act(
                at("14:12:00"),
                Trigger::Bar {
                    end: at("14:10:00"),
                },
                &broker,
                &mut journal,
            )
            .await
            .unwrap();
        let wanted: Vec<serde_json::Value> = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "target_decided")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .map(|payload| payload["wanted"]["SPY"].clone())
            .collect();
        assert_eq!(
            wanted,
            [
                serde_json::json!(1_000_000),
                serde_json::json!(2_000_000),
                serde_json::json!(2_000_000)
            ]
        );
        assert_eq!(session.tallied.repeated()[&spy()].reads(), 2);
    }

    /// Prints fold into minute bars as each minute's wait passes; nothing is decided before the 14:05 bar is built, and
    /// then the book buys the share the strategy wants at a fresh price, the fill agreeing with the broker's book.
    #[tokio::test(start_paused = true)]
    async fn test_a_built_decision_bar_trades_to_the_target_and_reconciles() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:03:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:01"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            [
                "bar_built",
                "bar_built",
                "bar_built",
                "target_decided",
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled",
                "book_reconciled"
            ]
        );
        assert_eq!(session.book.position(&spy()).units(), 1_000_000);
        assert_eq!(
            session.book.cash(),
            Cash::from_units(10_000 * DOLLAR - 701 * DOLLAR)
        );
        assert_eq!(session.standing(), &Standing::Trading);
        session
            .advance_unstreamed(&|| at("14:09:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory).len(), 10);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A session holding the fill of `SPY` at 14:05:02, with its journal's directory.
    async fn filled_session() -> (Session<Exercised<OneShare>>, std::path::PathBuf) {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:04:30", 701_000_000));
        for now in ["14:03:00", "14:05:02"] {
            session
                .advance_unstreamed(&|| at(now), &tape, &broker, &mut journal)
                .await
                .unwrap();
        }
        assert_eq!(session.book.position(&spy()).units(), 1_000_000);
        (session, directory)
    }

    /// A forecast's fill is marked out at the forecast's horizon, one forecasting to the close at the close, and a
    /// bar strategy's at its decision interval.
    #[test]
    fn test_a_fill_is_marked_out_at_its_decisions_horizon() {
        let horizon = |forecast| {
            markout_horizon(
                forecast,
                DecisionInterval::OneMinute,
                at("20:00:00"),
                at("19:58:30"),
            )
        };
        let after = Horizon::After(std::num::NonZeroU32::new(120).unwrap());
        assert_eq!(
            [
                horizon(Some(after)),
                horizon(Some(Horizon::Close)),
                horizon(None)
            ],
            [120, 90, 60].map(MarkoutHorizon::from_seconds)
        );
    }

    /// A strategy wanting one SPY share whose horizon moves from two minutes to ten once it has decided, as a playbook
    /// rolling to its next stretch between a decision and its order's close would move it.
    struct Rolling {
        seconds: u32,
    }

    impl Decide for Rolling {
        fn decide(
            &mut self,
            decision: Decision<'_>,
            _: &CostModel,
        ) -> crate::common::strategy::Decided {
            self.seconds = 600;
            crate::common::strategy::Decided::exercised(
                &OneShare.decide(decision.state, decision.book),
                Paper::attested(),
            )
        }

        fn horizon(&self, _: &MarketState) -> Option<Horizon> {
            Some(Horizon::After(
                std::num::NonZeroU32::new(self.seconds).unwrap(),
            ))
        }
    }

    /// A fill is marked out at the horizon its decision forecast over, not one the strategy moved to after deciding.
    #[tokio::test(start_paused = true)]
    async fn test_a_fill_is_marked_out_at_the_horizon_it_was_decided_at() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let losses = NameLosses::open(&funded, |_| Price::from_ticks(700_000_000).ok()).unwrap();
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            Staleness::new(TimeDelta::minutes(5)).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let mut session = session_deciding(
            Rolling { seconds: 120 },
            settings,
            vec![spy()],
            funded,
            dollars(10_000),
            losses,
            (at("14:00:00"), NaiveTime::from_hms_opt(16, 0, 0).unwrap()),
        );
        session.stream_quote(&opening_quote(&spy()));
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:04:30", 701_000_000));
        for now in ["14:03:00", "14:05:02"] {
            session
                .advance_unstreamed(&|| at(now), &tape, &broker, &mut journal)
                .await
                .unwrap();
        }
        assert_eq!(session.book.position(&spy()).units(), 1_000_000);
        session.tick(at("14:07:10"));
        assert_eq!(
            session
                .markouts()
                .iter()
                .map(MarkoutRead::horizon)
                .collect::<Vec<_>>(),
            [MarkoutHorizon::from_seconds(120)]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A reconciliation's close is marked out at the decision interval, since no forecast sent it, while the decision's
    /// own fill is marked out at the horizon it forecast over.
    #[tokio::test(start_paused = true)]
    async fn test_a_reconciliations_close_is_marked_out_at_the_decision_interval() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let short = Fill::new(
            at("14:00:00"),
            spy(),
            crate::common::book::Side::Sell,
            Shares::whole(2).unwrap(),
            Price::from_ticks(700_000_000).unwrap(),
            DollarVolume::default(),
        )
        .unwrap();
        let strayed = funded.clone().combine(Book::of(&short));
        let broker = Filling::new(701_000_000, strayed);
        let losses = NameLosses::open(&funded, |_| Price::from_ticks(700_000_000).ok()).unwrap();
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            Staleness::new(TimeDelta::minutes(5)).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let mut session = session_deciding(
            Rolling { seconds: 120 },
            settings,
            vec![spy()],
            funded,
            dollars(10_000),
            losses,
            (at("14:00:00"), NaiveTime::from_hms_opt(16, 0, 0).unwrap()),
        );
        session.stream_quote(&opening_quote(&spy()));
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(session.standing(), &Standing::Halted(HaltCause::Diverged));
        session.tick(at("14:10:10"));
        assert_eq!(
            session
                .markouts()
                .iter()
                .map(MarkoutRead::horizon)
                .collect::<Vec<_>>(),
            [
                MarkoutHorizon::from_seconds(120),
                MarkoutHorizon::from_seconds(300)
            ]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The write half of the refit's seam: an entry's order journals the trailing spread its admission priced the exit
    /// at, 30 basis points here, not its touch's 20.
    #[test]
    fn test_an_entry_journals_the_trailing_spread_its_admission_priced() {
        use crate::common::decision::{assess, fixtures};
        use crate::common::fold::event::EventNumber;
        use crate::common::fold::read::{Feature, Features, Unmeasured};
        use crate::common::market::state::LastQuote;
        use crate::common::order::{OrderSubmitted, Pricing};
        let name = fixtures::symbol("AAA");
        let quote = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let read = Read::new(
            name.clone(),
            EventNumber::FIRST,
            fixtures::instant(1),
            quote,
            Features::measure(|feature| {
                [
                    (Feature::QuoteImbalance, 1.0),
                    (Feature::ScreenTrailingSpread, 30.0),
                ]
                .into_iter()
                .find(|(measured, _)| *measured == feature)
                .map(|(_, value)| value)
                .ok_or(Unmeasured::BeforeFirstLookback)
            }),
            crate::common::fold::halt::HaltState::Trading,
        );
        let admitted = assess(&fixtures::model(), &cost(), &read, &mut Vec::new()).unwrap();
        let entry = EntrySpread::Admitted(crate::common::order::AdmittedEntry::new(
            Spread::from_ticks(30_000),
            crate::common::drift::Priced::of(admitted.expected()),
        ));
        let decided = Decided::flat()
            .enter(
                &Book::default(),
                name.clone(),
                Shares::whole(1).unwrap(),
                admitted,
            )
            .unwrap();
        let admitted = entry_spreads(&decided, |_| None);
        assert_eq!(admitted, BTreeMap::from([(name.clone(), entry)]));
        let order = orders(&Book::default(), &decided.target()).remove(0);
        let request = OrderRequest::priced(
            order.clone(),
            ClientOrderId::new(RunId::new(Uuid::from_u128(1)), 0),
            Pricing::of(&order, quote).unwrap(),
        );
        let submitted = OrderSubmitted::of(&request, quote, admitted[&name]);
        assert_eq!(
            submitted.entry_spread(),
            &crate::common::risk::SinceSchema::Recorded(entry)
        );
    }

    /// A paper entry journals the trailing spread read at its decision, 30 basis points here, so the refit folds its exit
    /// at that spread, while a name whose spread is unmeasured journals that it was, and its exit is counted so.
    #[test]
    fn test_a_paper_exit_is_folded_at_its_entrys_trailing_spread() {
        use crate::common::cost::refit::{Uncosted, costed};
        use crate::common::decision::fixtures;
        use crate::common::fold::event::EventNumber;
        use crate::common::fold::read::{Feature, Features, Unmeasured};
        use crate::common::market::state::LastQuote;
        use crate::common::order::{OrderFilled, OrderSubmitted, Pricing};
        let (name, unmeasured) = (fixtures::symbol("AAA"), fixtures::symbol("BBB"));
        let quote = DecisionQuote::Quoted(LastQuote::of_standing(&fixtures::touch()));
        let decision = Read::new(
            name.clone(),
            EventNumber::FIRST,
            fixtures::instant(1),
            quote,
            Features::measure(|feature| match feature == Feature::ScreenTrailingSpread {
                true => Ok(30.0),
                false => Err(Unmeasured::BeforeFirstLookback),
            }),
            crate::common::fold::halt::HaltState::Trading,
        );
        let target = Target::new(BTreeMap::from([
            (name.clone(), Shares::whole(1).unwrap()),
            (unmeasured.clone(), Shares::whole(1).unwrap()),
        ]));
        let decided = Decided::exercised(&target, Paper::attested());
        let admitted = entry_spreads(&decided, |symbol| {
            decision_trailing(Trigger::Read(&decision), symbol, || None)
        });
        assert_eq!(
            admitted,
            BTreeMap::from([
                (
                    name.clone(),
                    EntrySpread::Exercised(Spread::from_ticks(30_000))
                ),
                (unmeasured.clone(), EntrySpread::Unmeasured),
            ])
        );
        let run = RunId::new(Uuid::from_u128(1));
        let submitted = |sequence: u32, order: &crate::common::strategy::Order| {
            let request = OrderRequest::priced(
                order.clone(),
                ClientOrderId::new(run, sequence),
                Pricing::of(order, quote).unwrap(),
            );
            Observation::OrderSubmitted(OrderSubmitted::of(
                &request,
                quote,
                admitted[order.symbol()],
            ))
        };
        let filled = |sequence: u32, fill: &str| {
            Observation::OrderFilled(OrderFilled::new(
                ClientOrderId::new(run, sequence),
                crate::common::order::FillId::new(fill.to_string()),
                fixtures::instant(2),
                Shares::whole(1).unwrap(),
                Price::from_ticks(fixtures::touch().bid().ticks()).unwrap(),
            ))
        };
        let entries = orders(&Book::default(), &target);
        let held = entries.iter().fold(Book::default(), |book, order| {
            book.combine(Book::of(
                &Fill::new(
                    fixtures::instant(1),
                    order.symbol().clone(),
                    order.side(),
                    order.shares(),
                    fixtures::touch().ask(),
                    DollarVolume::default(),
                )
                .unwrap(),
            ))
        });
        let exits = orders(&held, &Target::new(BTreeMap::<Symbol, Shares>::new()));
        let mut observations = Vec::new();
        for (sequence, order) in entries.iter().enumerate() {
            observations.push(submitted(sequence as u32, order));
        }
        for (index, order) in exits.iter().enumerate() {
            let sequence = 10 + index as u32;
            observations.push(submitted(sequence, order));
            observations.push(filled(sequence, &format!("exit-{index}")));
        }
        let lines: Vec<String> = observations
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                Record::new(
                    run,
                    std::num::NonZeroU64::new(index as u64 + 1).unwrap(),
                    fixtures::instant(2),
                    None,
                    observation,
                )
                .encode()
            })
            .collect();
        let session = SessionDate::at(fixtures::instant(2));
        let costed = costed(&[(session, read(&lines.join("\n")))], &BTreeSet::new());
        assert_eq!(
            costed
                .fills()
                .iter()
                .map(|fill| (fill.symbol().clone(), fill.spread()))
                .collect::<Vec<_>>(),
            [(name, Spread::from_ticks(30_000))]
        );
        assert_eq!(
            costed
                .uncosted()
                .counts()
                .iter()
                .map(|(cause, count)| (*cause, count.get()))
                .collect::<Vec<_>>(),
            [(Uncosted::UnmeasuredSpread, 1)]
        );
    }

    /// A bar strategy's fill waits for its markout until the fold passes its decision interval after it, five minutes
    /// here, since a bar's decision stands until the next bar, and is then read once.
    #[tokio::test(start_paused = true)]
    async fn test_a_fill_is_marked_out_once_the_fold_passes_its_horizon() {
        let (mut session, directory) = filled_session().await;
        assert_eq!(session.markouts(), []);
        session.tick(at("14:10:00"));
        assert_eq!(session.markouts(), []);
        session.tick(at("14:10:30"));
        let markouts = session.markouts();
        assert_eq!(markouts.len(), 1);
        assert_eq!(markouts[0].horizon(), MarkoutHorizon::from_seconds(300));
        assert!(matches!(markouts[0].marked(), Marked::Read { .. }));
        assert_eq!(session.markouts(), []);
        assert_eq!(
            session.end_markouts(at("14:10:00"), SessionEnding::ToTheClose),
            []
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A fill still waiting when the run stops folding is marked out as ended where the fold stopped, here at the quote
    /// it was warmed with, naming how the run ended.
    #[tokio::test(start_paused = true)]
    async fn test_a_fill_still_waiting_at_the_end_is_marked_out_ended() {
        let (mut session, directory) = filled_session().await;
        let ended = session.end_markouts(at("14:05:10"), SessionEnding::StoppedTrading);
        assert_eq!(
            ended.iter().map(MarkoutRead::marked).collect::<Vec<_>>(),
            [Marked::Ended {
                ended_at: at("13:30:00"),
                ending: SessionEnding::StoppedTrading
            }]
        );
        assert_eq!(
            session.end_markouts(at("14:05:11"), SessionEnding::StoppedTrading),
            []
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// An order's submission carries the latest quote the session's state held for its symbol when it decided.
    #[tokio::test(start_paused = true)]
    async fn test_a_submission_journals_the_quote_the_decision_held() {
        let quoted = Quote::new(
            spy(),
            at("14:04:50"),
            Price::from_ticks(700_990_000).unwrap(),
            Price::from_ticks(701_010_000).unwrap(),
            Shares::whole(300).unwrap(),
            Shares::whole(40).unwrap(),
        )
        .unwrap();
        for (quote, expected) in [
            (
                Some(quoted),
                serde_json::json!({"quoted": {
                    "quoted_at": "2026-10-07T14:04:50Z",
                    "bid": 700_990_000,
                    "ask": 701_010_000,
                    "bid_size": 300_000_000,
                    "ask_size": 40_000_000
                }}),
            ),
            (
                None,
                serde_json::json!({"quoted": {
                    "quoted_at": "2026-10-07T13:30:00Z",
                    "bid": 699_995_000,
                    "ask": 700_005_000,
                    "bid_size": 100_000_000,
                    "ask_size": 100_000_000
                }}),
            ),
        ] {
            let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
            let broker = Filling::new(701_000_000, funded.clone());
            let mut session = session(TimeDelta::minutes(5), funded);
            if let Some(quote) = quote {
                session.stream_quote(&quote);
            }
            let (mut journal, directory) = journal();
            let tape = Scripted::default();
            tape.file(print("14:04:30", 701_000_000));
            session
                .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
                .await
                .unwrap();
            let kinds = journaled(&directory);
            let submitted = &payloads(&directory)[kinds
                .iter()
                .position(|kind| *kind == "order_submitted")
                .unwrap()];
            assert_eq!(submitted["quote"], expected);
            std::fs::remove_dir_all(&directory).unwrap();
        }
    }

    /// What the stream queued while minutes were built is taken before the bar decides, so a loss among it holds the
    /// buy as unquoted rather than sending it at the quote the loss replaced.
    #[tokio::test(start_paused = true)]
    async fn test_a_bar_decision_takes_what_the_stream_queued_while_building() {
        let quoted = Quote::new(
            spy(),
            at("14:04:50"),
            Price::from_ticks(700_990_000).unwrap(),
            Price::from_ticks(701_010_000).unwrap(),
            Shares::whole(300).unwrap(),
            Shares::whole(40).unwrap(),
        )
        .unwrap();
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        session.stream_quote(&quoted);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance(
                &|| at("14:05:02"),
                &tape,
                &CachedTradability::new(&broker),
                &mut journal,
                || [Streamed::Lost { at: at("14:05:00") }],
            )
            .await
            .unwrap();
        let kinds = journaled(&directory);
        assert!(!kinds.contains(&"order_submitted"), "{kinds:?}");
        let guarded = &payloads(&directory)[kinds
            .iter()
            .position(|kind| *kind == "order_guarded")
            .unwrap()];
        assert_eq!(
            guarded["cause"],
            serde_json::json!({"unquoted": {"quote": {"unquoted": {"cause": {"stream_lost": {"since": "2026-10-07T14:05:00Z"}}}}}})
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute whose streamed trades the tape let go for age before it was built is read back from REST whole, while
    /// a minute after everything let go is still served from the stream.
    #[tokio::test(start_paused = true)]
    async fn test_a_minute_the_tape_let_go_is_read_back() {
        let rest = Scripted::default();
        for stamp in ["14:00:30", "14:00:40"] {
            rest.file(print(stamp, 700_000_000));
        }
        let streamed = live::StreamedTape::new(TimeDelta::minutes(15), at("13:58:00"));
        streamed.subscribed(at("13:58:00"));
        streamed.push(None, print("14:00:40", 700_000_000));
        streamed.push(None, print("14:16:00", 701_000_000));
        streamed.delivered(at("14:16:00"));
        let minutes = live::GapFilled::new(&streamed, &rest);
        let trades = minutes
            .trades_between(&[spy()], at("14:00:00"), at("14:01:00"))
            .await
            .unwrap();
        assert_eq!(trades.len(), 2);
        assert_eq!(rest.times_asked("14:00:00", "14:01:00"), 1);
        let later = minutes
            .trades_between(&[spy()], at("14:01:00"), at("14:02:00"))
            .await
            .unwrap();
        assert!(later.is_empty());
        assert_eq!(rest.times_asked("14:01:00", "14:02:00"), 0);
    }

    /// A holding the broker reports outside the session's book and target is closed at reconciliation, and the close's
    /// submission carries the quote the session's state held for that symbol.
    #[tokio::test(start_paused = true)]
    async fn test_a_reconciliation_close_journals_the_quote_the_state_held() {
        let aapl = Symbol::new("AAPL").unwrap();
        let quoted = Quote::new(
            aapl.clone(),
            at("14:04:40"),
            Price::from_ticks(250_000_000).unwrap(),
            Price::from_ticks(250_020_000).unwrap(),
            Shares::whole(1).unwrap(),
            Shares::whole(1).unwrap(),
        )
        .unwrap();
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let strayed = Book::reported(
            Cash::from_units(10_000 * DOLLAR),
            [(aapl, Position::from_units(1_000_000))],
        );
        let broker = Filling::new(701_000_000, strayed);
        let mut session = session(TimeDelta::minutes(5), funded);
        session.stream_quote(&quoted);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let submitted: Vec<(serde_json::Value, serde_json::Value)> = journaled(&directory)
            .iter()
            .zip(payloads(&directory))
            .filter(|(kind, _)| **kind == "order_submitted")
            .map(|(_, payload)| (payload["symbol"].clone(), payload["quote"].clone()))
            .collect();
        assert_eq!(
            submitted,
            [
                (
                    serde_json::json!("SPY"),
                    serde_json::json!({"quoted": {
                        "quoted_at": "2026-10-07T13:30:00Z",
                        "bid": 699_995_000,
                        "ask": 700_005_000,
                        "bid_size": 100_000_000,
                        "ask_size": 100_000_000
                    }})
                ),
                (
                    serde_json::json!("AAPL"),
                    serde_json::json!({"quoted": {
                        "quoted_at": "2026-10-07T14:04:40Z",
                        "bid": 250_000_000,
                        "ask": 250_020_000,
                        "bid_size": 1_000_000,
                        "ask_size": 1_000_000
                    }})
                ),
            ]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A price older than the settings allow is no price: a wanted name the book does not hold is held at zero, so
    /// the decision is journaled with that cut and nothing is sent.
    #[tokio::test(start_paused = true)]
    async fn test_a_stale_price_holds_an_unheld_want_at_zero() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(1), funded.clone());
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:05:01", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            [
                "bar_built",
                "bar_built",
                "target_decided",
                "book_reconciled"
            ]
        );
        let decided = &payloads(&directory)[2];
        assert_eq!(
            decided["stretch"],
            serde_json::json!({"from": "09:30:00", "progress": 1_000_000})
        );
        assert_eq!(
            decided["solution"]["cuts"],
            serde_json::json!([{"unpriced": {"symbol": "SPY", "wanted": 1_000_000}}])
        );
        assert_eq!(&session.book, &funded);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// One SPY bought at $700 and marked at $650 has lost $50, the per-name loss limit: the decision journals SPY barred
    /// with its loss and limit and sells it though the strategy wants it, and once SPY recovers to $800 the next decision
    /// still holds it at zero and sends nothing.
    #[tokio::test(start_paused = true)]
    async fn test_a_name_past_its_loss_limit_is_sold_and_kept_flat() {
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let funded = Book::funded(dollars(10_000));
        let broker = Filling::new(700_000_000, funded.clone());
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(50),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let mut session = session_limited(
            TimeDelta::minutes(5),
            funded.clone(),
            limits,
            at("14:00:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        for (when, ticks, decided) in [
            ("14:04:30", 700_000_000, "14:05:02"),
            ("14:09:30", 650_000_000, "14:10:02"),
            ("14:14:30", 800_000_000, "14:15:02"),
        ] {
            tape.file(print(when, ticks));
            session
                .advance_unstreamed(&|| at(decided), &tape, &broker, &mut journal)
                .await
                .unwrap();
        }
        let decided: Vec<serde_json::Value> = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "target_decided")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .collect();
        let cut = serde_json::json!([{"per_name_loss": {
            "symbol": "SPY",
            "wanted": 1_000_000,
            "loss": "50000000000000"
        }}]);
        assert_eq!(decided.len(), 3);
        assert_eq!(decided[0]["solution"]["cuts"], serde_json::json!([]));
        assert_eq!(
            decided[1]["barred"],
            serde_json::json!([{"symbol": "SPY", "loss": "50000000000000", "limit": "50000000000000"}])
        );
        assert_eq!(decided[1]["solution"]["cuts"], cut);
        assert_eq!(decided[2].get("barred"), None);
        assert_eq!(decided[2]["solution"]["cuts"], cut);
        assert_eq!(
            journaled(&directory)
                .iter()
                .filter(|event| **event == "order_submitted")
                .count(),
            2
        );
        assert_eq!(&session.book, &funded);
        assert_eq!(session.standing(), &Standing::Trading);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// SPY bought at $700 and sold at $650 is barred in the first run; a second run of the session, resumed from the
    /// broker's book and its fills, opens worth the first run's $10,000 and keeps SPY flat at $800, sending nothing.
    #[tokio::test(start_paused = true)]
    async fn test_a_name_barred_in_one_run_stays_barred_in_the_next() {
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let funded = Book::funded(dollars(10_000));
        let broker = Filling::new(700_000_000, funded.clone());
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(50),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        let mut first = session_limited(
            TimeDelta::minutes(5),
            funded.clone(),
            limits,
            at("14:00:00"),
            DecisionInterval::FiveMinute,
        );
        for (when, ticks, decided) in [
            ("14:04:30", 700_000_000, "14:05:02"),
            ("14:09:30", 650_000_000, "14:10:02"),
        ] {
            *broker.ticks.lock().unwrap() = ticks;
            tape.file(print(when, ticks));
            first
                .advance_unstreamed(&|| at(decided), &tape, &broker, &mut journal)
                .await
                .unwrap();
        }
        let now = broker.book().await.unwrap();
        assert_eq!(now, Book::funded(dollars(9_950)));
        let fills = broker.filled.lock().unwrap().clone();
        let (opened, opening, losses) =
            resumed(&now, &fills, |_| Price::from_ticks(700_000_000).ok()).unwrap();
        assert_eq!((opened, opening), (funded, dollars(10_000)));
        let submitted = |directory| {
            journaled(directory)
                .iter()
                .filter(|event| **event == "order_submitted")
                .count()
        };
        assert_eq!(submitted(&directory), 2);
        let mut second = session_resumed(
            TimeDelta::minutes(5),
            now.clone(),
            opening,
            losses,
            limits,
            at("14:15:00"),
            DecisionInterval::FiveMinute,
        );
        tape.file(print("14:19:30", 800_000_000));
        second
            .advance_unstreamed(&|| at("14:20:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let last: serde_json::Value = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "target_decided")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .next_back()
            .unwrap();
        assert_eq!(
            last["barred"],
            serde_json::json!([{"symbol": "SPY", "loss": "50000000000000", "limit": "50000000000000"}])
        );
        assert_eq!(
            last["solution"]["cuts"],
            serde_json::json!([{"per_name_loss": {
                "symbol": "SPY",
                "wanted": 1_000_000,
                "loss": "50000000000000"
            }}])
        );
        assert_eq!(submitted(&directory), 2);
        assert_eq!(&second.book, &now);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A stale price on a held name leaves the loss unreadable: risk refuses, the refusal is journaled, and the book is
    /// left alone.
    #[tokio::test(start_paused = true)]
    async fn test_a_stale_price_on_a_holding_leaves_the_book_alone() {
        let holding = Book::reported(
            Cash::from_units(10_000 * DOLLAR),
            [(spy(), crate::common::book::Position::from_units(1_000_000))],
        );
        let broker = Filling::new(701_000_000, holding.clone());
        let mut session = session(TimeDelta::minutes(1), holding.clone());
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:05:01", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            ["bar_built", "bar_built", "target_decided"]
        );
        assert_eq!(
            payloads(&directory)[2]["refused"],
            serde_json::json!({"unpriced": {"symbol": "SPY"}})
        );
        assert_eq!(&session.book, &holding);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A broker whose book has strayed from the session's halts it after reconciling: no later decision is made.
    #[tokio::test(start_paused = true)]
    async fn test_a_divergent_reconciliation_halts_the_session() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let strayed = Book::funded(Cash::from_units(9_000 * DOLLAR));
        let broker = Filling::new(701_000_000, strayed);
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(session.standing(), &Standing::Halted(HaltCause::Diverged));
        let count = |directory, wanted: &str| {
            journaled(directory)
                .into_iter()
                .filter(|event_type| *event_type == wanted)
                .count()
        };
        assert_eq!(count(&directory, "target_decided"), 1);
        assert_eq!(count(&directory, "session_halted"), 1);
        tape.file(print("14:09:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:10:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(count(&directory, "target_decided"), 1);
        assert_eq!(count(&directory, "session_halted"), 1);
        assert_eq!(
            session.book.cash(),
            Cash::from_units(9_000 * DOLLAR - 701 * DOLLAR)
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A halted session decides nothing more, so it closes every position through the broker at once, before a recheck
    /// then due, rather than hold them to the close, journals what the broker held after, and never closes again.
    #[tokio::test(start_paused = true)]
    async fn test_a_halted_session_closes_every_position() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let strayed = Book::funded(Cash::from_units(9_000 * DOLLAR));
        let broker = Filling::new(701_000_000, strayed);
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(session.standing(), &Standing::Halted(HaltCause::Diverged));
        assert_eq!(*broker.closes.lock().unwrap(), 1);
        assert!(broker.book.lock().unwrap().positions().is_empty());
        assert_eq!(tape.times_asked("14:00:00", "14:01:00"), 1);
        let events = journaled(&directory);
        assert_eq!(
            events[events.len() - 2..],
            ["session_halted", "book_flattened"]
        );
        assert_eq!(
            payloads(&directory).last().unwrap(),
            &serde_json::json!({"cause": "halted", "closes": 1, "reading": "flat"})
        );
        tape.file(print("14:09:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:10:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(*broker.closes.lock().unwrap(), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A session whose step fails halts and, while the broker's book stays unread, asks every position closed again
    /// with a growing wait until the close, journaling each attempt, before the call returns its error.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_step_keeps_closing_every_position_until_the_close() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let mut broker = Filling::new(701_000_000, funded.clone());
        broker.book_unreadable = true;
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        let started = tokio::time::Instant::now();
        let failed = session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await;
        assert!(failed.is_err());
        assert!(started.elapsed() >= Duration::from_secs(21_298));
        assert_eq!(*broker.closes.lock().unwrap(), 91);
        let attempts: Vec<_> = journaled(&directory)
            .into_iter()
            .filter(|event| *event == "book_flattened")
            .collect();
        assert_eq!(attempts.len(), 91);
        assert_eq!(payloads(&directory).last().unwrap()["closes"], 91);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A tape whose every read takes an hour, as a provider retrying through an outage would.
    struct Stalled;

    impl MinuteTape for Stalled {
        async fn trades_between(
            &self,
            _: &[Symbol],
            _: DateTime<Utc>,
            _: DateTime<Utc>,
        ) -> Result<Vec<AlpacaTradeOutcome>, MinuteUnread> {
            tokio::time::sleep(Duration::from_secs(3_600)).await;
            Ok(Vec::new())
        }
    }

    /// A read still waiting when the backstop falls due is left, so the book is closed out two minutes before the
    /// close rather than not at all.
    #[tokio::test(start_paused = true)]
    async fn test_a_stalled_read_does_not_delay_the_backstop() {
        let (mut session, broker, mut journal, directory) = holding_one_share(
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            TimeDelta::zero(),
        )
        .await;
        let started = tokio::time::Instant::now();
        let clock = || at("19:57:30") + TimeDelta::from_std(started.elapsed()).unwrap();
        session
            .advance_unstreamed(&clock, &Stalled, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(*broker.closes.lock().unwrap(), 1);
        assert!(broker.book.lock().unwrap().positions().is_empty());
        let flattened = records(&directory)
            .into_iter()
            .filter(|record| record.observation().event_type() == "book_flattened")
            .map(|record| record.timestamp())
            .collect::<Vec<_>>();
        assert_eq!(flattened, [at("19:58:00")]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A decision whose order goes unanswered for an hour, as one retrying through an outage would, is dropped when the
    /// backstop falls due, so the book is still closed out two minutes before the close.
    #[tokio::test(start_paused = true)]
    async fn test_a_stalled_decision_does_not_delay_the_backstop() {
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let funded = Book::funded(dollars(10_000));
        let mut broker = Filling::new(701_000_000, funded.clone());
        broker.submit_takes = Duration::from_secs(3_600);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::zero(),
        )
        .unwrap();
        let mut session = session_limited(
            TimeDelta::minutes(5),
            funded,
            limits,
            at("19:50:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("19:54:30", 701_000_000));
        let started = tokio::time::Instant::now();
        let clock = || at("19:55:02") + TimeDelta::from_std(started.elapsed()).unwrap();
        session
            .advance_unstreamed(&clock, &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(*broker.closes.lock().unwrap(), 1);
        let flattened = records(&directory)
            .into_iter()
            .filter(|record| record.observation().event_type() == "book_flattened")
            .map(|record| record.timestamp())
            .collect::<Vec<_>>();
        assert_eq!(flattened, [at("19:58:00")]);
        assert!(journaled(&directory).contains(&"order_submitted"));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A read the stream released into a step the backstop then dropped is tallied stale rather than lost.
    #[tokio::test(start_paused = true)]
    async fn test_a_read_drained_by_a_dropped_step_is_tallied_stale() {
        use crate::common::fold::event::{QuoteSides, QuoteUpdate};
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let funded = Book::funded(dollars(10_000));
        let mut broker = Filling::new(701_000_000, funded.clone());
        broker.submit_takes = Duration::from_secs(3_600);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::zero(),
        )
        .unwrap();
        let mut session = session_limited(
            TimeDelta::minutes(5),
            funded,
            limits,
            at("19:50:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("19:54:30", 701_000_000));
        let sides = QuoteSides::of(
            Some(Price::from_ticks(700_000_000).unwrap()),
            Some(Price::from_ticks(700_010_000).unwrap()),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        );
        // Inside the fold's entry window, the open's first quarter hour.
        let update = QuoteUpdate::new(spy(), at("13:40:00"), at("13:40:00"), sides).unwrap();
        let event = live::keyed(crate::common::fold::FoldEvent::Quote(update));
        let started = tokio::time::Instant::now();
        let clock = || at("19:55:02") + TimeDelta::from_std(started.elapsed()).unwrap();
        let reads = session
            .advance(
                &clock,
                &tape,
                &CachedTradability::new(&broker),
                &mut journal,
                || [Streamed::Events(vec![event])],
            )
            .await
            .unwrap();
        assert!(reads.is_empty());
        session
            .journal_reads_tallied(at("19:58:01"), &mut journal)
            .unwrap();
        let tallied = payloads(&directory).last().unwrap().clone();
        std::fs::remove_dir_all(&directory).unwrap();
        // The opening quote that prices the buy is drained with it, and its lag is the larger.
        assert_eq!(
            tallied["stale"],
            serde_json::json!({"SPY": {"reads": 2, "largest_lag_microseconds": 23_279_000_000_i64}})
        );
    }

    /// The SPY share a session buys at 14:05 on a calendar closing at `close` Eastern, under a flat window of
    /// `flat_before_close`, with the broker that filled it.
    async fn holding_one_share(
        close: NaiveTime,
        flat_before_close: TimeDelta,
    ) -> (
        Session<Exercised<OneShare>>,
        Filling,
        Journal,
        std::path::PathBuf,
    ) {
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let funded = Book::funded(dollars(10_000));
        let broker = Filling::new(701_000_000, funded.clone());
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            flat_before_close,
        )
        .unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            Staleness::new(TimeDelta::minutes(5)).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let losses = NameLosses::open(&funded, |_| None).unwrap();
        let mut session = session_of(
            OneShare,
            settings,
            vec![spy()],
            funded,
            dollars(10_000),
            losses,
            (at("14:00:00"), close),
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            broker.book.lock().unwrap().position(&spy()).units(),
            1_000_000
        );
        (session, broker, journal, directory)
    }

    /// The closes the backstop has asked for once the session advances at each of `instants`, building nothing past
    /// 14:05, as when the tape falls silent.
    async fn closes_by(
        session: &mut Session<Exercised<OneShare>>,
        broker: &Filling,
        journal: &mut Journal,
        instants: &[&str],
    ) -> Vec<u32> {
        let tape = Scripted::default();
        let mut closes = Vec::new();
        for instant in instants {
            session
                .advance_unstreamed(&|| at(instant), &tape, broker, journal)
                .await
                .unwrap();
            closes.push(*broker.closes.lock().unwrap());
        }
        closes
    }

    /// A flat window of zero holds no decision at all, and a silent tape none either, so the backstop closes the book
    /// through the broker two minutes before the close, not a second earlier, and once.
    #[tokio::test(start_paused = true)]
    async fn test_a_zero_flat_window_is_closed_out_before_the_close() {
        let (mut session, broker, mut journal, directory) = holding_one_share(
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            TimeDelta::zero(),
        )
        .await;
        let closes = closes_by(
            &mut session,
            &broker,
            &mut journal,
            &["19:57:59", "19:58:00", "19:59:00"],
        )
        .await;
        assert_eq!(closes, [0, 1, 1]);
        assert!(broker.book.lock().unwrap().positions().is_empty());
        assert_eq!(
            payloads(&directory).last().unwrap(),
            &serde_json::json!({"cause": "closing_backstop", "closes": 1, "reading": "flat"})
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A session the calendar closes early, at 13:00 Eastern, is closed out two minutes before that close.
    #[tokio::test(start_paused = true)]
    async fn test_an_early_close_is_closed_out_before_its_own_close() {
        let (mut session, broker, mut journal, directory) = holding_one_share(
            NaiveTime::from_hms_opt(13, 0, 0).unwrap(),
            TimeDelta::minutes(15),
        )
        .await;
        let closes = closes_by(
            &mut session,
            &broker,
            &mut journal,
            &["16:57:59", "16:58:00"],
        )
        .await;
        assert_eq!(closes, [0, 1]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Orders sent past the close would rest until the next session, so a run first advancing then closes nothing.
    #[tokio::test(start_paused = true)]
    async fn test_the_backstop_closes_nothing_past_the_close() {
        let (mut session, broker, mut journal, directory) = holding_one_share(
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            TimeDelta::zero(),
        )
        .await;
        let closes = closes_by(&mut session, &broker, &mut journal, &["20:00:00"]).await;
        assert_eq!(closes, [0]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Freshness reads the closing print's own time: a close three seconds old is fresh under a one-minute limit.
    #[tokio::test(start_paused = true)]
    async fn test_a_close_is_as_old_as_its_print() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(1), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:59", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(session.book.position(&spy()).units(), 1_000_000);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// An order left unresolved may still be open at the broker, so the session halts rather than send another.
    #[tokio::test(start_paused = true)]
    async fn test_an_unresolved_order_halts_the_session() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let mut broker = Filling::new(701_000_000, funded.clone());
        broker.fills = false;
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let Standing::Halted(HaltCause::Unresolved { client_order_id }) = session.standing() else {
            panic!("expected an unresolved halt: {:?}", session.standing());
        };
        let events = journaled(&directory);
        assert_eq!(
            events[events.len() - 4..],
            [
                "order_unresolved",
                "session_halted",
                "book_reconciled",
                "book_flattened"
            ]
        );
        let records = payloads(&directory);
        assert_eq!(
            records[records.len() - 4]["client_order_id"],
            serde_json::json!(client_order_id)
        );
        assert_eq!(
            records[records.len() - 3]["cause"]["unresolved"]["client_order_id"],
            serde_json::json!(client_order_id)
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A journal that refuses a built bar halts the session as well as failing the call.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_step_halts_the_session() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        std::fs::remove_dir_all(&directory).unwrap();
        tape.file(print("14:04:30", 701_000_000));
        let failed = session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await;
        assert!(matches!(failed, Err(SessionError::Journal(_))));
        assert!(matches!(
            session.standing(),
            Standing::Halted(HaltCause::JournalRefused { .. })
        ));
    }

    /// A broker book that cannot be read at reconciliation halts the session on that cause, journaled with it.
    #[tokio::test(start_paused = true)]
    async fn test_an_unread_book_at_reconciliation_halts_the_session() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let mut broker = Filling::new(701_000_000, funded.clone());
        broker.book_unreadable = true;
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        let failed = session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await;
        assert!(matches!(
            failed,
            Err(SessionError::Reconcile(ReconcileFailure::Unread(_)))
        ));
        assert_eq!(
            session.standing(),
            &Standing::Halted(HaltCause::ReconcileUnread(BrokerFailure::Malformed {
                field: "cash".to_string(),
                raw: "unreadable".to_string(),
            }))
        );
        let events = journaled(&directory);
        let halted = events.len() - 92;
        assert_eq!(events[halted], "session_halted");
        assert_eq!(events[halted + 1..], ["book_flattened"; 91]);
        assert_eq!(
            payloads(&directory)[halted],
            serde_json::json!({
                "cause": {"reconcile_unread": {"malformed": {"field": "cash", "raw": "unreadable"}}}
            })
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A halt is stamped when it happens, so it never precedes the records written while the decision traded.
    #[tokio::test(start_paused = true)]
    async fn test_a_halt_is_stamped_after_the_records_that_caused_it() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let strayed = Book::funded(Cash::from_units(9_000 * DOLLAR));
        let broker = Filling::new(701_000_000, strayed);
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let records = records(&directory);
        let stamped = |wanted: &str| {
            records
                .iter()
                .find(|record| record.observation().event_type() == wanted)
                .map(|record| record.timestamp())
                .unwrap()
        };
        assert!(stamped("session_halted") >= stamped("book_reconciled"));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Only the first halt is journaled and kept, so a later failure cannot replace the cause that stopped the session.
    #[test]
    fn test_a_session_halts_once_on_its_first_cause() {
        let mut session = session(TimeDelta::minutes(5), Book::default());
        let (mut journal, directory) = journal();
        session.halt(&mut journal, HaltCause::Diverged);
        session.halt(
            &mut journal,
            HaltCause::JournalRefused {
                error: "disk full".to_string(),
            },
        );
        assert_eq!(session.standing(), &Standing::Halted(HaltCause::Diverged));
        assert_eq!(
            payloads(&directory),
            [serde_json::json!({"cause": "diverged"})]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A journal that refuses the decision itself, with every bar already journaled, halts the session too: the second
    /// decision bar is silent, so the decision is the first record it refuses.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_decision_halts_the_session() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut refusing, gone) = journal();
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 701_000_000));
        tape.file(print("14:04:30", 701_000_000));
        tape.file(print("14:10:01", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory)[..4],
            ["bar_built", "bar_built", "bar_built", "target_decided"]
        );
        assert_eq!(broker.filled.lock().unwrap().len(), 1);
        std::fs::remove_dir_all(&gone).unwrap();
        let failed = session
            .advance_unstreamed(&|| at("14:10:02"), &tape, &broker, &mut refusing)
            .await;
        assert!(matches!(failed, Err(SessionError::Journal(_))));
        assert!(matches!(
            session.standing(),
            Standing::Halted(HaltCause::JournalRefused { .. })
        ));
        assert_eq!(session.next_decision, at("14:15:00"));
        assert_eq!(broker.filled.lock().unwrap().len(), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_a_decision_bar_ends_on_its_next_boundary() {
        assert_eq!(
            decision_before(at("14:05:00"), DecisionInterval::FiveMinute),
            at("14:05:00")
        );
        assert_eq!(
            decision_before(at("14:09:59"), DecisionInterval::FiveMinute),
            at("14:05:00")
        );
        assert_eq!(
            decision_after(at("14:03:20"), DecisionInterval::FiveMinute),
            at("14:05:00")
        );
        assert_eq!(
            decision_after(at("14:05:00"), DecisionInterval::FiveMinute),
            at("14:10:00")
        );
        assert_eq!(
            decision_after(at("14:03:20"), DecisionInterval::OneMinute),
            at("14:04:00")
        );
        assert_eq!(
            decision_after(at("14:59:59"), DecisionInterval::FiveMinute),
            at("15:00:00")
        );
    }

    fn closing(raw: &str, minute: &str, ticks: i64) -> TradeBar {
        let start = at(minute);
        let close = StampedPrice::new(start, Price::from_ticks(ticks).unwrap());
        TradeBar::new(
            Symbol::new(raw).unwrap(),
            BarInterval::OneMinute,
            start,
            TradeSums::new(
                TradeTotals::default(),
                Some(OpenClose::new(close, close).unwrap()),
                None,
            ),
        )
        .unwrap()
    }

    /// Warming on five-minute decisions folds the minutes beside the five-minute bar they roll up into.
    #[test]
    fn test_warming_folds_only_the_wanted_symbols_and_sets_no_clock() {
        let state = warm(
            [
                closing("SPY", "14:01:00", 2),
                closing("SPY", "14:00:00", 1),
                closing("ABC", "14:01:00", 3),
            ],
            &BTreeSet::from([spy()]),
            DecisionInterval::FiveMinute,
        );
        for interval in [BarInterval::OneMinute, BarInterval::FiveMinute] {
            assert_eq!(
                state.last_close(&spy(), interval),
                Some(StampedPrice::new(
                    at("14:01:00"),
                    Price::from_ticks(2).unwrap()
                ))
            );
            assert_eq!(
                state.last_close(&Symbol::new("ABC").unwrap(), interval),
                None
            );
        }
        assert_eq!(
            state.closes(&spy(), BarInterval::FiveMinute),
            BTreeMap::from([(
                at("14:00:00"),
                Some(StampedPrice::new(
                    at("14:01:00"),
                    Price::from_ticks(2).unwrap()
                ))
            )])
        );
        assert_eq!(
            warm(
                [closing("SPY", "14:01:00", 2)],
                &BTreeSet::from([spy()]),
                DecisionInterval::OneMinute
            )
            .closes(&spy(), BarInterval::FiveMinute),
            BTreeMap::new()
        );
        assert_eq!(state.clock(), None);
    }

    #[test]
    fn test_decision_intervals_read_back_as_written() {
        use strum::IntoEnumIterator;

        let names: Vec<&str> = DecisionInterval::iter().map(Into::into).collect();
        assert_eq!(names, ["one_minute", "five_minute"]);
        for interval in DecisionInterval::iter() {
            assert_eq!(interval.to_string().parse(), Ok(interval));
        }
    }

    /// After-hours minutes carry volume but no close, so more than the retained bars of them push the close out of a
    /// warmed state; the closes read off the bars keep it.
    #[test]
    fn test_a_close_survives_the_closeless_minutes_after_it() {
        let mut bars = vec![closing("SPY", "19:59:00", 7), closing("SPY", "19:58:00", 5)];
        let mut minute = at("20:00:00");
        for _ in 0..=crate::common::market::state::RETAINED_BARS {
            bars.push(
                TradeBar::new(
                    spy(),
                    BarInterval::OneMinute,
                    minute,
                    TradeSums::new(TradeTotals::default(), None, None),
                )
                .unwrap(),
            );
            minute += TimeDelta::minutes(1);
        }
        let symbols = BTreeSet::from([spy()]);
        assert_eq!(
            warm(bars.clone(), &symbols, DecisionInterval::OneMinute)
                .last_price(&spy(), BarInterval::OneMinute),
            None
        );
        assert_eq!(
            last_closes(&bars),
            BTreeMap::from([(spy(), Price::from_ticks(7).unwrap())])
        );
    }

    /// A per-name cap that trims a share to a sliver leaves a buy under the broker's dollar minimum, which the guard
    /// holds rather than sending, as a cent cap on DIA did on paper.
    #[tokio::test(start_paused = true)]
    async fn test_a_buy_trimmed_under_the_minimum_is_held() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session_capped(TimeDelta::minutes(5), funded.clone(), DOLLAR / 100);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:04:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            [
                "bar_built",
                "bar_built",
                "target_decided",
                "tradability_read",
                "order_guarded",
                "book_reconciled"
            ]
        );
        assert_eq!(&session.book, &funded);
        assert_eq!(session.standing(), &Standing::Trading);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Each built minute is journaled as the bar the fold built, before anything decides on it.
    #[tokio::test(start_paused = true)]
    async fn test_a_built_minute_is_journaled_as_built() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:01:40", 702_000_000));
        session
            .advance_unstreamed(&|| at("14:03:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let payloads: Vec<serde_json::Value> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "jsonl")
            })
            .flat_map(|path| {
                std::fs::read_to_string(path)
                    .unwrap()
                    .lines()
                    .map(|line| {
                        serde_json::from_str::<serde_json::Value>(line).unwrap()["payload"].clone()
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            payloads,
            [serde_json::json!({
                "symbol": "SPY",
                "interval": "one_minute",
                "timestamp": "2026-10-07T14:01:00Z",
                "trade_count": 2,
                "volume": 2_000_000,
                "dollar_volume": "1402000000000000",
                "opened_at": "2026-10-07T14:01:10Z",
                "open": 700_000_000,
                "closed_at": "2026-10-07T14:01:40Z",
                "close": 702_000_000,
                "high": 702_000_000,
                "low": 700_000_000,
            })]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A streamed tape up since before the session, holding the SPY prints stamped at each of `stamps`.
    fn streamed_spy(stamps: &[&str]) -> live::StreamedTape {
        let streamed = live::StreamedTape::new(TimeDelta::minutes(15), at("13:58:00"));
        streamed.subscribed(at("13:58:00"));
        for stamp in stamps {
            streamed.push(
                None,
                print(stamp, 700_000_000 + 1_000 * i64::from(at(stamp).minute())),
            );
            streamed.delivered(at(stamp));
        }
        streamed
    }

    /// Every bar the journal holds as built, in the order journaled.
    fn bars_built(directory: &std::path::Path) -> Vec<serde_json::Value> {
        records(directory)
            .iter()
            .filter(|record| record.observation().event_type() == "bar_built")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .collect()
    }

    /// The SPY prints of a fixture minute by minute, from the 14:00 minute through the 14:04 one.
    const GAP_FIXTURE: [&str; 7] = [
        "14:00:30", "14:01:10", "14:01:40", "14:02:20", "14:02:50", "14:03:30", "14:04:30",
    ];

    /// A stream down from its 14:01:10 print until it subscribes again at 14:02:30 reads the 14:01 and 14:02 minutes
    /// back from REST whole, and builds every bar an uninterrupted stream of the same prints builds.
    #[tokio::test(start_paused = true)]
    async fn test_a_stream_gaps_minutes_rebuild_as_an_uninterrupted_stream_builds_them() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let rest = Scripted::default();
        for stamp in GAP_FIXTURE {
            rest.file(print(
                stamp,
                700_000_000 + 1_000 * i64::from(at(stamp).minute()),
            ));
        }
        let uninterrupted = streamed_spy(&GAP_FIXTURE);
        uninterrupted.delivered(at("14:05:30"));
        let interrupted = streamed_spy(&GAP_FIXTURE[..2]);
        interrupted.lost(at("14:01:20"));
        interrupted.subscribed(at("14:02:30"));
        for stamp in &GAP_FIXTURE[4..] {
            interrupted.push(
                None,
                print(stamp, 700_000_000 + 1_000 * i64::from(at(stamp).minute())),
            );
        }
        interrupted.delivered(at("14:05:30"));
        let mut built = Vec::new();
        for streamed in [&uninterrupted, &interrupted] {
            let broker = Filling::new(701_000_000, funded.clone());
            let mut session = session(TimeDelta::minutes(5), funded.clone());
            let (mut journal, directory) = journal();
            session
                .advance_unstreamed(
                    &|| at("14:05:30"),
                    &live::GapFilled::new(streamed, &rest),
                    &broker,
                    &mut journal,
                )
                .await
                .unwrap();
            built.push(bars_built(&directory));
            std::fs::remove_dir_all(&directory).unwrap();
        }
        assert_eq!(
            built[0]
                .iter()
                .map(|bar| (bar["interval"].clone(), bar["trade_count"].clone()))
                .collect::<Vec<_>>(),
            [
                (serde_json::json!("one_minute"), serde_json::json!(1)),
                (serde_json::json!("one_minute"), serde_json::json!(2)),
                (serde_json::json!("one_minute"), serde_json::json!(2)),
                (serde_json::json!("one_minute"), serde_json::json!(1)),
                (serde_json::json!("one_minute"), serde_json::json!(1)),
                (serde_json::json!("five_minute"), serde_json::json!(7)),
            ]
        );
        assert_eq!(built[0], built[1]);
        assert_eq!(
            [
                ("14:00:00", "14:01:00"),
                ("14:01:00", "14:02:00"),
                ("14:02:00", "14:03:00"),
                ("14:03:00", "14:04:00"),
            ]
            .map(|(start, end)| rest.times_asked(start, end)),
            [0, 1, 1, 0]
        );
    }

    /// A trade of the minute the stream was lost in, stamped after the last one it delivered and never streamed, is
    /// read back with the rest of its minute and stands in that minute's bar.
    #[tokio::test(start_paused = true)]
    async fn test_a_trade_in_flight_at_the_loss_appears_in_its_rebuilt_minute() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let rest = Scripted::default();
        for (stamp, price) in [
            ("14:00:30", 700_000_000),
            ("14:01:10", 701_000_000),
            ("14:01:50", 709_000_000),
            ("14:02:20", 702_000_000),
        ] {
            rest.file(print(stamp, price));
        }
        let streamed = live::StreamedTape::new(TimeDelta::minutes(15), at("13:58:00"));
        streamed.subscribed(at("13:58:00"));
        for (stamp, price) in [("14:00:30", 700_000_000), ("14:01:10", 701_000_000)] {
            streamed.push(None, print(stamp, price));
            streamed.delivered(at(stamp));
        }
        streamed.lost(at("14:01:55"));
        streamed.subscribed(at("14:02:05"));
        streamed.push(None, print("14:02:20", 702_000_000));
        streamed.delivered(at("14:03:30"));
        session
            .advance_unstreamed(
                &|| at("14:03:30"),
                &live::GapFilled::new(&streamed, &rest),
                &broker,
                &mut journal,
            )
            .await
            .unwrap();
        let minute = bars_built(&directory)
            .into_iter()
            .find(|bar| bar["timestamp"] == "2026-10-07T14:01:00Z")
            .expect("the 14:01 minute is built");
        assert_eq!(
            (minute["trade_count"].clone(), minute["close"].clone()),
            (serde_json::json!(2), serde_json::json!(709_000_000))
        );
        assert_eq!(rest.times_asked("14:01:00", "14:02:00"), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute whose trades the tape let go for age, read back unsuccessfully, is unfilled for the instant the tape let
    /// it go, not for a down span the stream never had.
    #[tokio::test]
    async fn test_a_discarded_minute_unfilled_names_when_the_tape_let_it_go() {
        let streamed = live::StreamedTape::new(TimeDelta::minutes(1), at("13:58:00"));
        streamed.subscribed(at("13:58:00"));
        streamed.push(None, print("14:01:05", 700_000_000));
        streamed.push(None, print("14:02:30", 700_000_000));
        streamed.delivered(at("14:03:00"));
        let rest = Scripted::default();
        rest.failing.lock().unwrap().insert(at("14:01:00"));
        let unread = live::GapFilled::new(&streamed, &rest)
            .trades_between(
                &[Symbol::new("SPY").unwrap()],
                at("14:01:00"),
                at("14:02:00"),
            )
            .await
            .unwrap_err();
        assert_eq!(
            unread,
            MinuteUnread::Unfilled {
                lost: MinuteLost::Discarded { at: at("14:02:30") },
                error: FetchError::Exhausted {
                    attempts: 3,
                    last: "timed out".to_string(),
                },
            }
        );
    }

    /// A minute the stream was down across whose read back keeps failing is held until two minutes past its first
    /// read, then journaled abandoned and built no bar, nor the decision bar spanning it, though the stream kept one of
    /// its prints; the minutes after it build, and the decision bar holding it decides nothing and journals why.
    #[tokio::test(start_paused = true)]
    async fn test_an_unreadable_gap_minute_is_journaled_incomplete_and_never_built() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let rest = Scripted::default();
        rest.failing.lock().unwrap().insert(at("14:01:00"));
        let streamed = streamed_spy(&["14:00:30", "14:01:05"]);
        streamed.lost(at("14:01:20"));
        streamed.subscribed(at("14:01:30"));
        for stamp in ["14:02:10", "14:03:10", "14:04:10"] {
            streamed.push(None, print(stamp, 700_000_000));
        }
        streamed.delivered(at("14:06:00"));
        let minutes = live::GapFilled::new(&streamed, &rest);
        session
            .advance_unstreamed(&|| at("14:04:01"), &minutes, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            ["bar_built"],
            "the 14:01 minute is held until 14:04:02"
        );
        session
            .advance_unstreamed(&|| at("14:06:00"), &minutes, &broker, &mut journal)
            .await
            .unwrap();
        let incomplete: Vec<serde_json::Value> = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "minute_abandoned")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .collect();
        assert_eq!(
            incomplete,
            [serde_json::json!({
                "start": "2026-10-07T14:01:00Z",
                "lost": {"stream_down": {"since": "2026-10-07T14:01:00Z"}},
                "cause": {"read_back": {"exhausted": {
                    "attempts": 3,
                    "last": "timed out"
                }}}
            })]
        );
        assert_eq!(
            bars_built(&directory)
                .iter()
                .map(|bar| (bar["interval"].clone(), bar["timestamp"].clone()))
                .collect::<Vec<_>>(),
            [
                ("2026-10-07T14:00:00Z", "one_minute"),
                ("2026-10-07T14:02:00Z", "one_minute"),
                ("2026-10-07T14:03:00Z", "one_minute"),
                ("2026-10-07T14:04:00Z", "one_minute"),
            ]
            .map(|(timestamp, interval)| (
                serde_json::json!(interval),
                serde_json::json!(timestamp)
            ))
        );
        let events = journaled(&directory);
        assert!(
            !events
                .iter()
                .any(|event| matches!(*event, "target_decided" | "order_submitted")),
            "{events:?}"
        );
        let skipped: Vec<serde_json::Value> = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "decision_skipped")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .collect();
        assert_eq!(
            skipped,
            [serde_json::json!({
                "bar_end": "2026-10-07T14:05:00Z",
                "cause": {"minute_abandoned": {"minute": "2026-10-07T14:01:00Z"}}
            })]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute is read only once its wait has passed after it ends: the 14:01 minute is not asked for a second early
    /// and is built on the second its wait passes.
    #[tokio::test(start_paused = true)]
    async fn test_a_minute_is_built_only_once_its_wait_has_passed() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:03:10", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:04:01"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), Vec::<&str>::new());
        assert_eq!(tape.times_asked("14:03:00", "14:04:00"), 0);
        session
            .advance_unstreamed(&|| at("14:04:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        assert_eq!(tape.times_asked("14:03:00", "14:04:00"), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The session's first minute waits as long as a recheck, since REST serves the opening auction late, every minute
    /// after it waits behind it, and its own recheck waits as long again.
    #[tokio::test(start_paused = true)]
    async fn test_the_opening_minute_waits_as_long_as_a_recheck() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:00:10", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:02:59"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            (
                tape.times_asked("14:00:00", "14:01:00"),
                tape.times_asked("14:01:00", "14:02:00")
            ),
            (0, 0)
        );
        session
            .advance_unstreamed(&|| at("14:03:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        assert_eq!(
            (
                tape.times_asked("14:00:00", "14:01:00"),
                tape.times_asked("14:01:00", "14:02:00")
            ),
            (1, 1)
        );
        // Its recheck comes `RECHECK_AFTER` after it was built, not in the same call that built it.
        for (now, asked) in [("14:04:59", 1), ("14:05:00", 2)] {
            session
                .advance_unstreamed(&|| at(now), &tape, &broker, &mut journal)
                .await
                .unwrap();
            assert_eq!(tape.times_asked("14:00:00", "14:01:00"), asked);
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_an_opening_settle_is_refused_outside_a_session() {
        assert_eq!(
            OpeningSettle::new(TimeDelta::zero()).map(OpeningSettle::get),
            Ok(TimeDelta::zero())
        );
        assert_eq!(
            OpeningSettle::new(TimeDelta::minutes(390)).map(OpeningSettle::get),
            Ok(TimeDelta::minutes(390))
        );
        assert_eq!(
            OpeningSettle::new(TimeDelta::minutes(391)),
            Err(OpeningSettleRefusal::OutOfRange {
                settle: TimeDelta::minutes(391)
            })
        );
        assert_eq!(
            OpeningSettle::new(TimeDelta::seconds(-1)),
            Err(OpeningSettleRefusal::OutOfRange {
                settle: TimeDelta::seconds(-1)
            })
        );
    }

    /// The first decision is on the first bar ending after the opening settle, held no later than the flat window's
    /// start and no earlier than the open.
    #[test]
    fn test_the_first_decision_waits_out_the_opening_settle() {
        let first_within =
            |interval: DecisionInterval, settle: TimeDelta, flat: TimeDelta, close: NaiveTime| {
                let limits = Limits::new(
                    Cash::from_units(10_000 * DOLLAR),
                    Cash::from_units(5_000 * DOLLAR),
                    Cash::from_units(1_000 * DOLLAR),
                    Cash::from_units(1_000 * DOLLAR),
                    flat,
                )
                .unwrap();
                let settings = SessionSettings::new(
                    interval,
                    limits,
                    Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
                    Staleness::new(TimeDelta::minutes(5)).unwrap(),
                    MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
                    OpeningSettle::new(settle).unwrap(),
                );
                let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
                let losses =
                    NameLosses::open(&funded, |_| Price::from_ticks(700_000_000).ok()).unwrap();
                let session = session_of(
                    OneShare,
                    settings,
                    vec![spy()],
                    funded,
                    Cash::from_units(10_000 * DOLLAR),
                    losses,
                    (at("13:30:00"), close),
                );
                session.next_decision
            };
        let regular = NaiveTime::from_hms_opt(16, 0, 0).unwrap();
        let first = |interval: DecisionInterval, settle: TimeDelta| {
            first_within(interval, settle, TimeDelta::minutes(15), regular)
        };
        assert_eq!(
            first(DecisionInterval::FiveMinute, TimeDelta::zero()),
            at("13:35:00")
        );
        assert_eq!(
            first(DecisionInterval::FiveMinute, TimeDelta::minutes(10)),
            at("13:45:00")
        );
        assert_eq!(
            first(DecisionInterval::FiveMinute, TimeDelta::minutes(12)),
            at("13:45:00")
        );
        assert_eq!(
            first(DecisionInterval::OneMinute, TimeDelta::minutes(10)),
            at("13:41:00")
        );
        assert_eq!(
            first(DecisionInterval::FiveMinute, TimeDelta::minutes(390)),
            at("19:50:00")
        );
        let early = NaiveTime::from_hms_opt(13, 0, 0).unwrap();
        assert_eq!(
            first_within(
                DecisionInterval::FiveMinute,
                TimeDelta::minutes(390),
                TimeDelta::minutes(15),
                early
            ),
            at("16:50:00")
        );
        assert_eq!(
            first_within(
                DecisionInterval::FiveMinute,
                TimeDelta::minutes(10),
                TimeDelta::minutes(390),
                early
            ),
            at("13:35:00")
        );
    }

    /// A one-minute session holds the opening minute as long as a five-minute one, and decides once on the latest
    /// boundary built when the hold ends rather than on each boundary it passed.
    #[tokio::test(start_paused = true)]
    async fn test_a_one_minute_session_first_decides_after_the_opening_wait() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session_from(
            TimeDelta::minutes(5),
            funded,
            5_000 * DOLLAR,
            at("14:00:00"),
            DecisionInterval::OneMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:00:10", 700_000_000));
        tape.file(print("14:02:30", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:02:59"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(tape.times_asked("14:00:00", "14:01:00"), 0);
        session
            .advance_unstreamed(&|| at("14:03:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(session.built_through, at("14:02:00"));
        let decided = journaled(&directory)
            .iter()
            .filter(|event| *event == &"target_decided")
            .count();
        assert_eq!(decided, 1);
        assert_eq!(session.next_decision, at("14:03:00"));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute that cannot be read holds every minute after it, and the decision behind them, until a later call
    /// reads it.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_minute_is_retried_and_holds_everything_after_it() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:04:30", 701_000_000));
        tape.failing.lock().unwrap().insert(at("14:02:00"));
        session
            .advance_unstreamed(&|| at("14:05:02"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        assert_eq!(session.built_through, at("14:02:00"));
        assert_eq!(tape.times_asked("14:04:00", "14:05:00"), 0);
        tape.failing.lock().unwrap().clear();
        session
            .advance_unstreamed(&|| at("14:05:03"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        // Failed, then read once; its recheck waits behind the older minutes'.
        assert_eq!(tape.times_asked("14:02:00", "14:03:00"), 2);
        assert_eq!(
            journaled(&directory)[..4],
            ["bar_built", "bar_built", "bar_built", "target_decided"]
        );
        assert_eq!(session.book.position(&spy()).units(), 1_000_000);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute every name is silent in, with nothing served after it, is a feed serving nothing: it holds every minute
    /// after it until a later call reads its trades, as on 2026-10-15 when REST served 74 minutes empty.
    #[tokio::test(start_paused = true)]
    async fn test_an_empty_minute_with_nothing_served_after_it_is_retried() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:04:05"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        assert_eq!(session.built_through, at("14:02:00"));
        assert_eq!(tape.times_asked("14:03:00", "14:04:00"), 0);
        tape.file(print("14:02:30", 700_500_000));
        tape.file(print("14:03:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:04:06"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            ["bar_built", "bar_built", "bar_built"]
        );
        assert_eq!(session.built_through, at("14:04:00"));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute every name is silent in is built empty once the tape serves a trade after it, as a market-wide halt
    /// would leave it.
    #[tokio::test(start_paused = true)]
    async fn test_an_empty_minute_is_built_once_a_trade_is_served_after_it() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:03:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:04:05"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built", "bar_built"]);
        assert_eq!(session.built_through, at("14:04:00"));
        assert_eq!(tape.times_asked("14:02:00", "14:03:00"), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// One probe serves every silent minute ending by the print it found, so a halt costs one read of what followed it
    /// rather than one per minute.
    #[tokio::test(start_paused = true)]
    async fn test_one_probe_serves_every_silent_minute_before_its_print() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:05:00", 701_000_000));
        session
            .advance_unstreamed(&|| at("14:06:05"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(session.built_through, at("14:06:00"));
        assert_eq!(tape.times_asked("14:03:00", "14:06:05"), 1);
        assert_eq!(tape.times_asked("14:04:00", "14:06:05"), 0);
        assert_eq!(tape.times_asked("14:05:00", "14:06:05"), 0);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Refused rows are no print: a minute holding only them, with only them served after it, is held.
    #[tokio::test(start_paused = true)]
    async fn test_refused_rows_alone_do_not_release_a_silent_minute() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(AlpacaTradeOutcome::Refused(RefusedRow::new(
            "QQQ",
            RowRefusal::Unrequested,
        )));
        session
            .advance_unstreamed(&|| at("14:04:05"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        assert_eq!(session.built_through, at("14:02:00"));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A minute every name is silent in is held, not built, when the read of what was served after it fails.
    #[tokio::test(start_paused = true)]
    async fn test_an_empty_minute_is_held_when_the_read_after_it_fails() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:01:10", 700_000_000));
        tape.file(print("14:03:30", 701_000_000));
        tape.failing.lock().unwrap().insert(at("14:03:00"));
        session
            .advance_unstreamed(&|| at("14:04:05"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built"]);
        assert_eq!(session.built_through, at("14:02:00"));
        assert_eq!(tape.times_asked("14:03:00", "14:04:05"), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// An empty closing minute is built once a print is served after the close, so the session still builds through it.
    #[tokio::test(start_paused = true)]
    async fn test_an_empty_closing_minute_is_built_from_a_print_after_the_close() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session_from(
            TimeDelta::minutes(5),
            funded,
            5_000 * DOLLAR,
            at("19:57:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("19:57:30", 701_000_000));
        tape.file(print("19:58:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("20:00:20"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert!(!session.built_through_close());
        tape.file(print("20:00:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("20:00:40"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert!(session.built_through_close());
        assert_eq!(
            journaled(&directory),
            ["bar_built", "bar_built", "bar_built"]
        );
        assert_eq!(tape.times_asked("20:00:00", "20:00:40"), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The minute before the close is built, nothing past the close is asked for, and no decision is made for the bar
    /// that ends at the close.
    #[tokio::test(start_paused = true)]
    async fn test_the_last_minute_is_built_and_no_decision_ends_at_the_close() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session_from(
            TimeDelta::minutes(5),
            funded,
            5_000 * DOLLAR,
            at("19:55:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("19:59:30", 701_000_000));
        session
            .advance_unstreamed(&|| at("20:00:01"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert!(!session.built_through_close());
        session
            .advance_unstreamed(&|| at("20:10:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert!(session.built_through_close());
        assert_eq!(journaled(&directory), ["bar_built", "bar_built"]);
        assert_eq!(payloads(&directory)[0]["timestamp"], "2026-10-07T19:59:00Z");
        assert_eq!(tape.times_asked("20:00:00", "20:01:00"), 0);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A decision bar that ends before the close but is only built after it decides nothing, since its orders would
    /// rest until the next session.
    #[tokio::test(start_paused = true)]
    async fn test_a_decision_bar_built_after_the_close_decides_nothing() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session_from(
            TimeDelta::minutes(5),
            funded,
            5_000 * DOLLAR,
            at("19:50:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("19:54:30", 701_000_000));
        // The 19:55 decision bar's last minute fails until past the close, then the minute after it fails instead.
        tape.failing.lock().unwrap().insert(at("19:54:00"));
        session
            .advance_unstreamed(&|| at("19:59:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["book_flattened"]);
        tape.failing.lock().unwrap().clear();
        tape.failing.lock().unwrap().insert(at("19:56:00"));
        session
            .advance_unstreamed(&|| at("20:00:30"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(
            journaled(&directory),
            ["book_flattened", "bar_built", "bar_built"]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A build that starts before the close and finishes after it decides nothing: the decision reads the clock again
    /// rather than reusing the instant the call began at.
    #[tokio::test(start_paused = true)]
    async fn test_a_build_that_crosses_the_close_decides_nothing() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session_from(
            TimeDelta::minutes(5),
            funded,
            5_000 * DOLLAR,
            at("19:50:00"),
            DecisionInterval::FiveMinute,
        );
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("19:54:30", 701_000_000));
        // The first reading starts the build before the close; every later one is past it.
        let readings = Mutex::new(vec![at("20:00:05"), at("19:59:50")]);
        let clock = || {
            let mut readings = readings.lock().unwrap();
            match readings.len() {
                1 => readings[0],
                _ => readings.pop().unwrap(),
            }
        };
        session
            .advance_unstreamed(&clock, &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(journaled(&directory), ["bar_built", "bar_built"]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A built minute is read once more when `RECHECK_AFTER` has passed since its first read fell due, and only once.
    #[tokio::test(start_paused = true)]
    async fn test_a_built_minute_is_read_again_once_after_the_recheck_wait() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:05:10", 700_000_000));
        // Advanced every ten seconds, so the earlier minutes' rechecks, one per call, are drained well before.
        let mut asked = BTreeMap::new();
        let mut now = at("14:06:10");
        while now <= at("14:09:30") {
            session
                .advance_unstreamed(&|| now, &tape, &broker, &mut journal)
                .await
                .unwrap();
            asked.insert(now, tape.times_asked("14:05:00", "14:06:00"));
            now += TimeDelta::seconds(10);
        }
        let at_checkpoints: Vec<usize> = ["14:06:10", "14:08:00", "14:08:10", "14:09:30"]
            .map(|checkpoint| asked[&at(checkpoint)])
            .to_vec();
        assert_eq!(at_checkpoints, [1, 1, 2, 2]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A run that catches up on many minutes at once rechecks only the oldest due per call, so it never stalls behind
    /// rereading all of them.
    #[tokio::test(start_paused = true)]
    async fn test_a_caught_up_run_rechecks_one_minute_per_call() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        tape.file(print("14:09:30", 700_000_000));
        session
            .advance_unstreamed(&|| at("14:10:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let reads = |tape: &Scripted| {
            [
                ("14:00:00", "14:01:00"),
                ("14:01:00", "14:02:00"),
                ("14:02:00", "14:03:00"),
            ]
            .map(|(start, end)| tape.times_asked(start, end))
        };
        assert_eq!(reads(&tape), [2, 1, 1]);
        session
            .advance_unstreamed(&|| at("14:10:01"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        assert_eq!(reads(&tape), [2, 2, 1]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A corrected ABC print and an XYZ print canceled beside a standing one, as the REST history labels them, the
    /// replacement keeping its original's number.
    fn corrected_and_canceled() -> Vec<AlpacaTradeOutcome> {
        let pages = [
            (
                "ABC",
                r#"[{"c":["@","I"],"i":4101,"p":50.25,"s":200,"t":"2026-10-07T15:12:07.5Z","u":"corrected","x":"Q","z":"C"},{"c":["@","I"],"i":4101,"p":50.3,"s":250,"t":"2026-10-07T16:40:02.25Z","u":"incorrect","x":"Q","z":"C"}]"#,
            ),
            (
                "XYZ",
                r#"[{"c":[" "],"i":1,"p":20.1,"s":100,"t":"2026-10-07T16:50:10Z","x":"P","z":"B"},{"c":[" ","I"],"i":900001,"p":20.05,"s":700,"t":"2026-10-07T16:50:30.25Z","u":"canceled","x":"N","z":"B"}]"#,
            ),
        ];
        pages
            .into_iter()
            .flat_map(|(ticker, rows)| {
                let body = format!(r#"{{"trades":{{"{ticker}":{rows}}},"next_page_token":null}}"#);
                trade_page(&Symbol::new(ticker).unwrap(), body.as_bytes())
                    .unwrap()
                    .0
            })
            .collect()
    }

    fn bar_payload(bar: &TradeBar) -> serde_json::Value {
        serde_json::to_value(Observation::BarBuilt(BarBuilt::of(bar))).unwrap()["payload"].clone()
    }

    /// The corrected and canceled prints folded whole, as the archive folds them.
    fn archive_bars() -> Vec<serde_json::Value> {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap());
        let mut fold = TradeFold::new(date, TradeConditions::new(BTreeMap::new()));
        for outcome in corrected_and_canceled() {
            match outcome {
                AlpacaTradeOutcome::Print {
                    print,
                    tape,
                    letters,
                    correction,
                    ..
                } => fold.push_lettered(&print, tape, &letters, correction),
                AlpacaTradeOutcome::Refused(row) => panic!("{row:?}"),
            }
        }
        let (bars, counts) = fold.finish();
        assert_eq!(counts.withdrawn(), 2);
        bars.iter().map(bar_payload).collect()
    }

    /// The same prints read minute by minute by a session leave the live bars the archive's: the original withdrawn,
    /// its replacement standing at the correction's instant, and the canceled print gone.
    #[tokio::test(start_paused = true)]
    async fn test_live_bars_agree_with_the_archive_on_a_correction_and_a_cancel() {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let mut session = session(TimeDelta::minutes(5), funded);
        let (mut journal, directory) = journal();
        let tape = Scripted::default();
        for outcome in corrected_and_canceled() {
            tape.file(outcome);
        }
        session
            .advance_unstreamed(&|| at("19:00:00"), &tape, &broker, &mut journal)
            .await
            .unwrap();
        let live: Vec<serde_json::Value> = records(&directory)
            .iter()
            .filter(|record| record.observation().event_type() == "bar_built")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone())
            .filter(|bar| bar["interval"] == "one_minute")
            .collect();
        std::fs::remove_dir_all(&directory).unwrap();
        let minutes: Vec<(&str, &str)> = live
            .iter()
            .map(|bar| {
                (
                    bar["symbol"].as_str().unwrap(),
                    bar["timestamp"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            minutes,
            [
                ("ABC", "2026-10-07T16:40:00Z"),
                ("XYZ", "2026-10-07T16:50:00Z")
            ]
        );
        assert_eq!(live, archive_bars());
    }

    fn qqq() -> Symbol {
        Symbol::new("QQQ").unwrap()
    }

    /// The five-minute closes of SPY and QQQ a decision was handed, by symbol and bar.
    type Seen = BTreeMap<(Symbol, DateTime<Utc>), Option<StampedPrice>>;

    /// A strategy that wants nothing and keeps the five-minute series each decision was handed.
    #[derive(Clone, Default)]
    struct Watching(Arc<Mutex<Vec<Seen>>>);

    impl Strategy for Watching {
        fn decide(&self, state: &MarketState, _: &Book) -> Target {
            let seen = [spy(), qqq()]
                .into_iter()
                .flat_map(|symbol| {
                    state
                        .closes(&symbol, BarInterval::FiveMinute)
                        .into_iter()
                        .map(move |(timestamp, close)| ((symbol.clone(), timestamp), close))
                })
                .collect();
            self.0.lock().unwrap().push(seen);
            Target::default()
        }
    }

    /// SPY and QQQ prints in the session's first half hour, each a regular sale or volume only, then a SPY print in the
    /// 14:30 decision bar's last minute, which serves every silent minute before it.
    fn any_tape() -> impl proptest::strategy::Strategy<Value = Vec<AlpacaTradeOutcome>> {
        use proptest::strategy::Strategy as _;

        let any_print = (
            proptest::bool::ANY,
            0..30 * 60_i64,
            1_000_000..2_000_000_000_i64,
            1..1_000_u64,
            proptest::sample::select(vec![' ', 'I']),
        )
            .prop_map(|(is_spy, second, ticks, shares, letter)| {
                let symbol = match is_spy {
                    true => spy(),
                    false => qqq(),
                };
                let instant = at("14:00:00") + TimeDelta::seconds(second);
                print_of(&symbol, instant, ticks, shares, letter)
            });
        proptest::collection::vec(any_print, 0..40).prop_map(|mut tape| {
            tape.push(print_of(&spy(), at("14:34:30"), 500_000_000, 1, ' '));
            tape
        })
    }

    /// The tape read live minute by minute through the 14:35 decision, and the tape folded whole and rolled up as the
    /// archive writes it, then replayed: the five-minute bars and the series each side decided on.
    async fn live_and_replayed(
        tape: Vec<AlpacaTradeOutcome>,
    ) -> Result<(), proptest::test_runner::TestCaseError> {
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let broker = Filling::new(701_000_000, funded.clone());
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            Staleness::new(TimeDelta::minutes(5)).unwrap(),
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let live = Watching::default();
        let mut session = session_of(
            live.clone(),
            settings,
            vec![spy(), qqq()],
            funded.clone(),
            dollars(10_000),
            NameLosses::open(&funded, |_| None).unwrap(),
            (at("14:00:00"), NaiveTime::from_hms_opt(16, 0, 0).unwrap()),
        );
        let scripted = Scripted::default();
        for outcome in &tape {
            scripted.file(outcome.clone());
        }
        let (mut journal, directory) = journal();
        session
            .advance_unstreamed(&|| at("14:35:02"), &scripted, &broker, &mut journal)
            .await
            .unwrap();
        let live_bars: Vec<serde_json::Value> = payloads(&directory)
            .into_iter()
            .filter(|payload| payload["interval"] == "five_minute")
            .collect();
        std::fs::remove_dir_all(&directory).unwrap();

        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap());
        let mut fold = TradeFold::new(date, TradeConditions::new(BTreeMap::new()));
        for outcome in &tape {
            match outcome {
                AlpacaTradeOutcome::Print {
                    print,
                    tape,
                    letters,
                    correction,
                    ..
                } => fold.push_lettered(print, *tape, letters, *correction),
                AlpacaTradeOutcome::Refused(row) => panic!("{row:?}"),
            }
        }
        let (minutes, _) = fold.finish();
        let [_, (interval, five_minutes), _] = session_bars(Partition::try_from(minutes).unwrap());
        proptest::prop_assert_eq!(interval, BarInterval::FiveMinute);
        let archive_bars: Vec<serde_json::Value> =
            five_minutes.rows().iter().map(bar_payload).collect();
        let replayed = Watching::default();
        let fill_model =
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(0.0).unwrap()).unwrap();
        Replayer::new(replayed.clone(), fill_model, BarInterval::FiveMinute)
            .act(Replay::open(funded), five_minutes.into_rows())
            .unwrap();

        let keyed =
            |bars: Vec<serde_json::Value>| -> BTreeMap<(String, String), serde_json::Value> {
                bars.into_iter()
                    .map(|bar| {
                        (
                            (bar["symbol"].to_string(), bar["timestamp"].to_string()),
                            bar,
                        )
                    })
                    .collect()
            };
        let built = live_bars.len();
        let (live_bars, archive_bars) = (keyed(live_bars), keyed(archive_bars));
        proptest::prop_assert_eq!(live_bars.len(), built);
        proptest::prop_assert!(!archive_bars.is_empty());
        proptest::prop_assert_eq!(
            live_bars.keys().collect::<Vec<_>>(),
            archive_bars.keys().collect::<Vec<_>>()
        );
        proptest::prop_assert_eq!(live_bars, archive_bars);
        let decided = |watching: &Watching| watching.0.lock().unwrap().last().cloned().unwrap();
        let (live_seen, replayed_seen) = (decided(&live), decided(&replayed));
        proptest::prop_assert_eq!(live.0.lock().unwrap().len(), 1);
        proptest::prop_assert!(live_seen.contains_key(&(spy(), at("14:30:00"))));
        proptest::prop_assert_eq!(
            live_seen.keys().collect::<Vec<_>>(),
            replayed_seen.keys().collect::<Vec<_>>()
        );
        proptest::prop_assert_eq!(live_seen, replayed_seen);
        Ok(())
    }

    /// Each `book_flattened` record a live session and a restrained replay of the same tape's five-minute bars made,
    /// both opening on `book` and playing `strategy`, with the broker's book and the replay after; live is advanced at
    /// each of `instants`.
    async fn backstop_seam<S: Strategy + Clone>(
        strategy: S,
        book: Book,
        tape: &[AlpacaTradeOutcome],
        instants: &[&str],
    ) -> (
        Vec<(DateTime<Utc>, serde_json::Value)>,
        Vec<(DateTime<Utc>, serde_json::Value)>,
        Book,
        Replay,
    ) {
        let dollars = |count: i128| Cash::from_units(count * DOLLAR);
        let broker = Filling::new(701_000_000, book.clone());
        let limits = Limits::new(
            dollars(10_000),
            dollars(5_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let stale_after = Staleness::new(TimeDelta::minutes(5)).unwrap();
        let settings = SessionSettings::new(
            DecisionInterval::FiveMinute,
            limits,
            Patience::new(Duration::from_secs(1), Duration::from_secs(30)).unwrap(),
            stale_after,
            MinuteWait::new(TimeDelta::seconds(2)).unwrap(),
            OpeningSettle::new(TimeDelta::zero()).unwrap(),
        );
        let mut session = session_of(
            strategy.clone(),
            settings,
            vec![spy(), qqq()],
            book.clone(),
            dollars(10_000),
            NameLosses::open(&book, |_| Price::from_ticks(701_000_000).ok()).unwrap(),
            (at("14:00:00"), NaiveTime::from_hms_opt(16, 0, 0).unwrap()),
        );
        let scripted = Scripted::default();
        for outcome in tape {
            scripted.file(outcome.clone());
        }
        let (mut journal, directory) = journal();
        for instant in instants {
            session
                .advance_unstreamed(&|| at(instant), &scripted, &broker, &mut journal)
                .await
                .unwrap();
        }
        let live = records(&directory)
            .into_iter()
            .filter(|record| record.observation().event_type() == "book_flattened")
            .map(|record| {
                let line = serde_json::to_value(record.observation()).unwrap();
                (record.timestamp(), line["payload"].clone())
            })
            .collect();
        std::fs::remove_dir_all(&directory).unwrap();

        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap());
        let mut fold = TradeFold::new(date, TradeConditions::new(BTreeMap::new()));
        for outcome in tape {
            match outcome {
                AlpacaTradeOutcome::Print {
                    print,
                    tape,
                    letters,
                    correction,
                    ..
                } => fold.push_lettered(print, *tape, letters, *correction),
                AlpacaTradeOutcome::Refused(row) => panic!("{row:?}"),
            }
        }
        let (minutes, _) = fold.finish();
        let [_, (_, five_minutes), _] = session_bars(Partition::try_from(minutes).unwrap());
        let calendar = TradingCalendar::new(
            vec![
                TradingSession::new(
                    date,
                    NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                    NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
                )
                .unwrap(),
            ],
            SessionRange::single(date),
        )
        .unwrap();
        let restraint =
            crate::common::replay::Restraint::new(limits, calendar, BTreeMap::new(), stale_after);
        let fill_model =
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(0.0).unwrap()).unwrap();
        let replay = Replayer::controlled(
            strategy,
            fill_model,
            BarInterval::FiveMinute,
            crate::common::replay::Controls::Restrained(restraint),
        )
        .unwrap()
        .act(Replay::open(book), five_minutes.into_rows())
        .unwrap();
        let replayed = replay
            .flattened()
            .iter()
            .map(|(instant, flattened)| (*instant, serde_json::to_value(flattened).unwrap()))
            .collect();
        let broker_book = broker.book.lock().unwrap().clone();
        (live, replayed, broker_book, replay)
    }

    /// The one record each side should make: closing at 15:58 Eastern and reading flat.
    fn flat_at_the_backstop() -> Vec<(DateTime<Utc>, serde_json::Value)> {
        vec![(
            at("19:58:00"),
            serde_json::json!({"cause": "closing_backstop", "closes": 1, "reading": "flat"}),
        )]
    }

    /// A SPY share bought at 14:05 whose price goes stale before the flat window can sell it, so only the backstop
    /// closes it: live through the broker when advanced at 15:58 Eastern, and a restrained replay at its last price,
    /// each journaling one flattening at the same instant and ending on one book.
    #[tokio::test(start_paused = true)]
    async fn test_live_and_replay_agree_where_the_backstop_fires() {
        let tape = [
            print_of(&spy(), at("14:04:30"), 701_000_000, 1, ' '),
            print_of(&spy(), at("14:09:30"), 701_000_000, 1, ' '),
            print_of(&qqq(), at("19:59:30"), 500_000_000, 1, ' '),
        ];
        let funded = Book::funded(Cash::from_units(10_000 * DOLLAR));
        let (live, replayed, broker_book, replay) =
            backstop_seam(OneShare, funded, &tape, &["14:05:02", "19:58:00"]).await;
        assert_eq!(live, flat_at_the_backstop());
        assert_eq!(live, replayed);
        assert_eq!(replay.fills().len(), 2);
        assert_eq!(broker_book, *replay.book());
    }

    /// A short held with no cash to cover it, which a replayed decision would leave unfilled for want of cash, is still
    /// covered at the backstop, since the broker's close request covers whatever the account holds.
    #[tokio::test(start_paused = true)]
    async fn test_live_and_replay_both_cover_a_short_without_cash_at_the_backstop() {
        let tape = [
            print_of(&spy(), at("14:04:30"), 701_000_000, 1, ' '),
            print_of(&qqq(), at("19:59:30"), 500_000_000, 1, ' '),
        ];
        let short = Book::reported(
            Cash::from_units(0),
            [(spy(), crate::common::book::Position::from_units(-1_000_000))],
        );
        let (live, replayed, broker_book, replay) =
            backstop_seam(Watching::default(), short, &tape, &["19:58:00"]).await;
        assert_eq!(live, flat_at_the_backstop());
        assert_eq!(live, replayed);
        assert_eq!(broker_book, Book::funded(Cash::from_units(-701 * DOLLAR)));
        assert_eq!(broker_book, *replay.book());
    }

    /// The kinds of message a swarm tape may hold; each case draws which are on, so some cases hold one kind alone.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumIter)]
    enum TapeKind {
        TwoSided,
        OneSided,
        Crossed,
        Trade,
        /// A correction, which only the stream sends, of a trade no tick printed.
        Corrected,
        /// A quote whose condition pauses its name.
        Paused,
        /// A cancel, which only the stream sends, of the latest trade of its name to arrive before it from an earlier
        /// minute, which the raw tee then labels canceled; with no such trade it names none.
        Canceled,
    }

    /// One message of a synthetic tape, with whether the raw tee ends its page after it.
    #[derive(Debug, Clone)]
    struct Tick {
        kind: TapeKind,
        is_spy: bool,
        nanoseconds_after_14: i64,
        /// The bid of a quote, or the price of a trade.
        cents: i64,
        width_cents: i64,
        bid_size: u64,
        ask_size: u64,
        bid_side: bool,
        ends_page: bool,
    }

    impl Tick {
        fn ticker(&self) -> &'static str {
            match self.is_spy {
                true => "SPY",
                false => "QQQ",
            }
        }

        /// The row as the raw tee files it under its ticker; the stream sends it with its kind and ticker added. A
        /// cancel names `target`, or an id no trade holds.
        fn row(&self, index: usize, target: Option<usize>) -> serde_json::Value {
            let stamp = (at("14:00:00") + TimeDelta::nanoseconds(self.nanoseconds_after_14))
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true);
            let dollars = |cents: i64| cents as f64 / 100.0;
            let (bid, ask) = match self.kind {
                TapeKind::TwoSided => (self.cents, self.cents + self.width_cents),
                TapeKind::Crossed => (self.cents + self.width_cents + 1, self.cents),
                TapeKind::OneSided => match self.bid_side {
                    true => (self.cents, 0),
                    false => (0, self.cents),
                },
                TapeKind::Trade => {
                    return serde_json::json!({
                        "t": stamp, "x": "D", "p": dollars(self.cents), "s": self.bid_size,
                        "c": ["@"], "z": "C", "i": index,
                    });
                }
                TapeKind::Paused => (self.cents, self.cents + self.width_cents),
                TapeKind::Corrected => {
                    return serde_json::json!({
                        "t": stamp, "x": "D", "oi": index, "op": dollars(self.cents), "os": 1, "oc": ["@"],
                        "ci": index + 1, "cp": dollars(self.cents), "cs": 1, "cc": ["@"], "z": "C",
                    });
                }
                TapeKind::Canceled => {
                    return serde_json::json!({
                        "t": stamp, "x": "D", "i": target.unwrap_or(index), "p": dollars(self.cents),
                        "s": 1, "a": "C", "z": "C",
                    });
                }
            };
            let condition = match self.kind {
                TapeKind::Paused => "M",
                TapeKind::TwoSided
                | TapeKind::OneSided
                | TapeKind::Crossed
                | TapeKind::Trade
                | TapeKind::Corrected
                | TapeKind::Canceled => "R",
            };
            serde_json::json!({
                "t": stamp, "bx": "V", "bp": dollars(bid), "bs": self.bid_size,
                "ax": "Q", "ap": dollars(ask), "as": self.ask_size, "c": [condition], "z": "C",
            })
        }

        /// The stream's kind letter, and the raw tee's family, `None` for a kind the tee never carries.
        fn letter_and_family(&self) -> (&'static str, Option<&'static str>) {
            match self.kind {
                TapeKind::TwoSided | TapeKind::OneSided | TapeKind::Crossed | TapeKind::Paused => {
                    ("q", Some("quotes"))
                }
                TapeKind::Trade => ("t", Some("trades")),
                TapeKind::Corrected => ("c", None),
                TapeKind::Canceled => ("x", None),
            }
        }
    }

    /// The tape's `family` as the raw tee writes it gzipped: each ticker's rows in tape order, one page per line.
    fn raw_tee(tape: &[Tick], family: &str, canceled: &BTreeSet<usize>) -> Vec<u8> {
        use std::io::Write as _;

        let mut lines = Vec::new();
        for ticker in ["SPY", "QQQ"] {
            let mut rows = Vec::new();
            let filed: Vec<(usize, &Tick)> = tape
                .iter()
                .enumerate()
                .filter(|(_, tick)| {
                    tick.ticker() == ticker && tick.letter_and_family().1 == Some(family)
                })
                .collect();
            for (position, (index, tick)) in filed.iter().enumerate() {
                let mut row = tick.row(*index, None);
                if canceled.contains(index) {
                    row["u"] = serde_json::json!("canceled");
                }
                rows.push(row);
                if tick.ends_page || position + 1 == filed.len() {
                    let page = serde_json::json!({
                        family: {ticker: std::mem::take(&mut rows)},
                        "next_page_token": null,
                    });
                    lines.push(page.to_string());
                }
            }
        }
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(lines.join("\n").as_bytes()).unwrap();
        encoder.finish().unwrap()
    }

    /// Ticks of the kinds a case turned on, packed within a microsecond so stamps collide, spread over five minutes, or
    /// spread from before the pre-open halt window into the session; some ticks repeat the stamp of the one before.
    fn any_swarm_tape() -> impl proptest::strategy::Strategy<Value = Vec<Tick>> {
        use proptest::strategy::Strategy as _;
        use strum::IntoEnumIterator as _;

        let kinds = proptest::sample::subsequence(TapeKind::iter().collect::<Vec<_>>(), 1..=7);
        // From 14:00, or from 12:20, ten minutes before the halt window opens and seventy before the open.
        let span = proptest::prop_oneof![
            proptest::strategy::Just((0_i64, 1_000_i64)),
            proptest::strategy::Just((0_i64, 300_000_000_000_i64)),
            proptest::strategy::Just((-6_000_000_000_000_i64, 6_300_000_000_000_i64)),
        ];
        (kinds, span).prop_flat_map(|(kinds, (start, span))| {
            let tick = (
                proptest::sample::select(kinds),
                proptest::bool::ANY,
                start..start + span,
                (1_000..1_010_i64, 0..3_i64),
                (1..500_u64, 1..500_u64),
                (proptest::bool::ANY, proptest::bool::ANY),
            )
                .prop_map(
                    |(
                        kind,
                        is_spy,
                        nanoseconds_after_14,
                        (cents, width_cents),
                        (bid_size, ask_size),
                        (bid_side, ends_page),
                    )| Tick {
                        kind,
                        is_spy,
                        nanoseconds_after_14,
                        cents,
                        width_cents,
                        bid_size,
                        ask_size,
                        bid_side,
                        ends_page,
                    },
                );
            proptest::collection::vec((tick, proptest::bool::weighted(0.2)), 0..60).prop_map(
                |ticks| {
                    let mut tape: Vec<Tick> = Vec::with_capacity(ticks.len());
                    for (mut tick, repeats) in ticks {
                        if let Some(previous) = tape.last().filter(|_| repeats) {
                            tick.nanoseconds_after_14 = previous.nanoseconds_after_14;
                        }
                        tape.push(tick);
                    }
                    tape
                },
            )
        })
    }

    /// The members a fold of 2026-10-07 trades SPY and QQQ under, with `live_fold`'s market set and watched name.
    fn index_session() -> (TradingCalendar, SessionDate, Vec<Symbol>) {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap());
        let calendar = TradingCalendar::new(
            vec![
                TradingSession::new(
                    date,
                    NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                    NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
                )
                .unwrap(),
            ],
            SessionRange::single(date),
        )
        .unwrap();
        (calendar, date, vec![spy(), Symbol::new("QQQ").unwrap()])
    }

    /// The trades among `outcomes` keyed by name, stamp, price and id, so two sources compare whatever order they
    /// served them in.
    fn by_print(
        outcomes: impl IntoIterator<Item = AlpacaTradeOutcome>,
    ) -> BTreeMap<(Symbol, DateTime<Utc>, i64, Option<String>), String> {
        outcomes
            .into_iter()
            .map(|outcome| match &outcome {
                AlpacaTradeOutcome::Print { print, origin, .. } => (
                    (
                        print.symbol().clone(),
                        print.timestamp(),
                        print.price().ticks(),
                        origin.id.clone(),
                    ),
                    format!("{outcome:?}"),
                ),
                AlpacaTradeOutcome::Refused(row) => panic!("{row:?}"),
            })
            .collect()
    }

    /// A swarm tape with each message's arrival after its stamp, mostly within a quarter of `live_fold`'s read delay
    /// and sometimes at the reorder window or a nanosecond past it, and where the stream is lost, after which arrival.
    fn any_jittered_tape()
    -> impl proptest::strategy::Strategy<Value = (Vec<Tick>, Vec<i64>, Option<proptest::sample::Index>)>
    {
        use proptest::strategy::Strategy as _;

        any_swarm_tape().prop_flat_map(|tape| {
            let length = tape.len();
            let jitter = proptest::prop_oneof![
                8 => 0..250_000_000_i64,
                1 => proptest::strategy::Just(500_000_000_i64),
                1 => proptest::strategy::Just(500_000_001_i64),
            ];
            (
                proptest::strategy::Just(tape),
                proptest::collection::vec(jitter, length),
                proptest::option::of(proptest::prelude::any::<proptest::sample::Index>()),
            )
        })
    }

    /// Each cancel's target: the latest trade of its name to arrive before it from a minute before the cancel's, not
    /// already canceled; a cancel with none is absent.
    fn cancel_targets(
        tape: &[Tick],
        arrivals: &[(DateTime<Utc>, usize)],
    ) -> BTreeMap<usize, usize> {
        let minute = |tick: &Tick| tick.nanoseconds_after_14.div_euclid(60_000_000_000);
        let mut arrived: Vec<usize> = Vec::new();
        let mut targets = BTreeMap::new();
        for (_, index) in arrivals {
            let tick = &tape[*index];
            if tick.kind == TapeKind::Canceled
                && let Some(target) = arrived.iter().rev().copied().find(|candidate| {
                    let trade = &tape[*candidate];
                    trade.kind == TapeKind::Trade
                        && trade.is_spy == tick.is_spy
                        && minute(trade) < minute(tick)
                        && !targets.values().any(|taken| taken == candidate)
                })
            {
                targets.insert(*index, target);
            }
            arrived.push(*index);
        }
        targets
    }

    /// Law 6, live equals replay: the tape streamed message by message through the trader's decoding into its fold,
    /// each arriving `jitter` after its stamp and the stream lost after the `lost_after`th arrival, against the same
    /// tape's raw tee read back through the laboratory's tape: the same reads and touches unless an event was late, a
    /// touch stamped by the loss unquoted, and each name's session trades for the bars alike.
    async fn streamed_and_replayed(
        tape: Vec<Tick>,
        jitter: Vec<i64>,
        lost_after: Option<proptest::sample::Index>,
    ) -> Result<(), proptest::test_runner::TestCaseError> {
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;

        use crate::common::fold::FoldEvent;
        use crate::common::market::ticks::{AlpacaQuoteTick, AlpacaTradeTick};
        use crate::common::monoid::Tally;
        use crate::common::storage::TickProvider;
        use crate::ingest::alpaca::read_raw_trades;
        use crate::ingest::alpaca::stream::read_frame;
        use crate::ingest::alpaca::ticks::{quote_ticks, trade_ticks};
        use crate::laboratory::tape::tests::quote_letters;
        use crate::laboratory::tape::{TapeConditions, merged_tape};
        use crate::storage::parquet::LAYOUT_VERSION_KEY;
        use crate::storage::ticks::{LAYOUT_VERSION, quote_batch, trade_batch};
        use live::{Decoder, StreamedTape, Undecoded};

        let (calendar, date, symbols) = index_session();
        let trading = *calendar.session(date).unwrap();
        let mut live = live_fold(&calendar, date, &symbols);
        let names: BTreeSet<Symbol> = live.fold().names().cloned().collect();
        let conditions = TradeConditions::new(BTreeMap::new());
        let decoder = Decoder::new(
            names,
            symbols.iter().cloned().collect(),
            quote_letters(),
            conditions.clone(),
            trading.hours().0,
        );
        // Kept long enough that no trade of the tape, which spans at most 105 minutes, is let go for age.
        let streamed_tape = StreamedTape::new(TimeDelta::hours(2), at("14:00:00"));
        let mut undecoded: Tally<Undecoded> = Tally::default();
        let stamp =
            |tick: &Tick| at("14:00:00") + TimeDelta::nanoseconds(tick.nanoseconds_after_14);
        let mut arrivals: Vec<(DateTime<Utc>, usize)> = tape
            .iter()
            .enumerate()
            .map(|(index, tick)| (stamp(tick) + TimeDelta::nanoseconds(jitter[index]), index))
            .collect();
        arrivals.sort();
        let targets = cancel_targets(&tape, &arrivals);
        let canceled: BTreeSet<usize> = targets.values().copied().collect();
        let lost_after = lost_after.map(|position| position.index(arrivals.len().max(1)));
        let mut lost = None;
        let mut latest: Option<DateTime<Utc>> = None;
        let mut live_reads = Vec::new();
        for (position, (arrived, index)) in arrivals.iter().copied().enumerate() {
            let tick = &tape[index];
            latest = latest.max(Some(stamp(tick)));
            let mut message = tick.row(index, targets.get(&index).copied());
            message["T"] = serde_json::json!(tick.letter_and_family().0);
            message["S"] = serde_json::json!(tick.ticker());
            let messages =
                read_frame(&serde_json::Value::Array(vec![message]).to_string()).unwrap();
            let events = decoder.frame(
                messages,
                &streamed_tape,
                &mut undecoded,
                &mut crate::common::market::ticks::RefusedCasts::default(),
            );
            live.receive(events, arrived, |read| live_reads.push(read));
            // The stream is lost at the latest stamp it delivered, as the trader journals the loss.
            if lost_after == Some(position)
                && let Some(at) = latest
            {
                live.lost(at);
                lost = Some(at);
            }
        }
        let close = trading.hours().1;
        live.tick(close + TimeDelta::seconds(1), |read| live_reads.push(read));

        let decompressed = |family: &str| -> Vec<String> {
            let mut text = String::new();
            std::io::Read::read_to_string(
                &mut flate2::read::MultiGzDecoder::new(&raw_tee(&tape, family, &canceled)[..]),
                &mut text,
            )
            .unwrap();
            text.lines()
                .filter(|line| !line.is_empty())
                .map(String::from)
                .collect()
        };
        let stored = |batch: arrow_array::RecordBatch| -> bytes::Bytes {
            let properties = WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    LAYOUT_VERSION_KEY.to_string(),
                    LAYOUT_VERSION.to_string(),
                )]))
                .build();
            let mut writer =
                ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            bytes::Bytes::from(writer.into_inner().unwrap())
        };
        let quotes: Vec<AlpacaQuoteTick> = decompressed("quotes")
            .iter()
            .flat_map(|page| quote_ticks(page.as_bytes()).unwrap().ticks)
            .collect();
        let trades: Vec<AlpacaTradeTick> = decompressed("trades")
            .iter()
            .flat_map(|page| trade_ticks(page.as_bytes()).unwrap().ticks)
            .collect();
        let replay_live = live_fold(&calendar, date, &symbols);
        let mut replay = replay_live.fold().clone();
        let members = replay.members().clone();
        let session_tape = merged_tape(
            stored(quote_batch(&quotes)),
            stored(trade_batch(&trades)),
            TickProvider::Alpaca,
            &trading,
            &members,
            &TapeConditions::new(conditions, quote_letters()),
        )
        .unwrap();
        let mut replay_reads = Vec::new();
        for event in session_tape.events() {
            replay.apply(event, |read| replay_reads.push(read)).unwrap();
        }
        // A late event folded where the replay did not, so live and replay agree only where nothing was late.
        let late = live.late().total() > 0;
        for symbol in &symbols {
            let touch = replay.touch(symbol);
            let quoted_at = match touch {
                DecisionQuote::Quoted(last) => Some(last.quoted_at()),
                DecisionQuote::OneSided { quoted_at }
                | DecisionQuote::Crossed { quoted_at, .. } => Some(quoted_at),
                DecisionQuote::Unquoted { .. } => None,
            };
            let expected = match (lost, quoted_at) {
                (Some(since), Some(quoted_at)) if quoted_at <= since => DecisionQuote::Unquoted {
                    cause: crate::common::order::QuoteAbsence::StreamLost { since },
                },
                (Some(_), Some(_)) | (None, _) | (_, None) => touch,
            };
            proptest::prop_assert!(
                late || live.quotes().decision_quote(symbol) == expected,
                "{}: {:?} against {:?}",
                symbol,
                live.quotes().decision_quote(symbol),
                expected
            );
        }
        replay.close(|read| replay_reads.push(read));
        let (open, _) = trading.hours();
        let quoted = tape
            .iter()
            .any(|tick| tick.kind == TapeKind::TwoSided && stamp(tick) >= open);
        proptest::prop_assert_eq!(quoted, !replay_reads.is_empty(), "quoted");
        proptest::prop_assert!(
            late || live_reads == replay_reads,
            "{:?} against {:?}",
            live_reads,
            replay_reads
        );
        let paused = tape.iter().any(|tick| tick.kind == TapeKind::Paused);
        proptest::prop_assert!(
            paused
                || live_reads
                    .iter()
                    .all(|read| read.halted() == crate::common::fold::halt::HaltState::Trading)
        );
        proptest::prop_assert!(
            session_tape
                .events()
                .iter()
                .all(|event| !matches!(event, FoldEvent::Depth(_)))
        );

        let mut replayed_trades = Vec::new();
        read_raw_trades(&raw_tee(&tape, "trades", &canceled)[..], |outcome| {
            replayed_trades.push(outcome)
        })
        .unwrap();
        // The stream keeps trades from before the open too, so both are compared over the session.
        replayed_trades.retain(|outcome| match outcome {
            AlpacaTradeOutcome::Print { print, .. } => print.timestamp() >= open,
            AlpacaTradeOutcome::Refused(_) => true,
        });
        let streamed = streamed_tape.kept(&symbols, open, close);
        proptest::prop_assert_eq!(by_print(streamed), by_print(replayed_trades), "bar trades");
        Ok(())
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

        /// Law 6: a swarm tape streamed live, messages arriving inside, at or just past the reorder window, folds into
        /// the reads and touches the same tape replayed through the laboratory's tape does unless one arrived late, and
        /// keeps its bar trades alike, whatever kinds of message it holds, before the open or not, lost or not.
        #[test]
        fn property_live_and_replay_fold_the_same_reads((tape, jitter, lost) in any_jittered_tape()) {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(streamed_and_replayed(tape, jitter, lost))?;
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]

        /// Live rolls its minutes up into the five-minute bars the archive writes from the same tape, and decides on the
        /// series a replay of those bars decides on.
        #[test]
        fn property_live_and_replay_decide_on_the_same_bars(tape in any_tape()) {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(live_and_replayed(tape))?;
        }
    }
}
