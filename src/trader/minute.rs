//! Minute building: reading each ended minute's trades from the tape, folding them into one-minute and decision bars,
//! journaling what was built or abandoned, and rechecking built minutes once their wait has passed.

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::journal::Observation;
use crate::common::market::Symbol;
use crate::common::market::state::MarketEvent;
use crate::common::market::trade_bars::{
    BarBuilt, Incomplete, MinuteAbandoned, MinuteLost, TradeBar,
};
use crate::common::monoid::Tally;
use crate::common::strategy::Decide;
use crate::ingest::FetchError;
use crate::ingest::alpaca::{Alpaca, AlpacaTradeOutcome};
use crate::journal::Journal;

use super::{DecisionInterval, Session, SessionError, decision_before};

/// How long after a minute's first read falls due it is read once more, to measure what that read missed.
const RECHECK_AFTER: TimeDelta = TimeDelta::minutes(2);

/// How long after the session's first minute ends it waits before being built, since REST serves the opening auction's
/// burst late; no decision runs before it ends, nor before the first bar ending after the settings' opening settle.
const OPENING_WAIT: TimeDelta = RECHECK_AFTER;

pub(super) const MINUTE: TimeDelta = TimeDelta::minutes(1);

/// How long past its first read a minute the stream was down across is read back from REST before it is journaled
/// incomplete and built no bars.
const READ_BACK_PATIENCE: TimeDelta = TimeDelta::minutes(2);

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
pub(super) fn first_print(trades: &[AlpacaTradeOutcome]) -> Option<DateTime<Utc>> {
    trades
        .iter()
        .filter_map(|outcome| match outcome {
            AlpacaTradeOutcome::Print { print, .. } => Some(print.timestamp()),
            AlpacaTradeOutcome::Refused(_) => None,
        })
        .min()
}

/// A built minute starting at `start` and the rows its first read returned.
#[derive(Debug, Clone, Copy)]
pub(super) struct Recheck {
    start: DateTime<Utc>,
    rows: usize,
}

impl Recheck {
    pub(super) fn start(self) -> DateTime<Utc> {
        self.start
    }
}

impl<D: Decide> Session<D> {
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
    pub(super) async fn build(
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
                        return Err(self.refuse_write(journal, error));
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
                                None => decision.roll_up(&unrolled),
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
    pub(super) fn abandoned_in(&self, end: DateTime<Utc>) -> Option<DateTime<Utc>> {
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
            return Err(self.refuse_write(journal, error));
        }
        self.fold_in(MarketEvent::Trades(bar));
        Ok(())
    }

    /// Reads once more the oldest built minute whose first read fell due at least `RECHECK_AFTER` before `now`, logging
    /// both row counts, so the logs show whether the wait let a minute be built before all its trades were served. One
    /// per call, so a run started late does not stall building behind a recheck of every minute it caught up on.
    pub(super) async fn recheck(&mut self, now: DateTime<Utc>, tape: &impl MinuteTape) {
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
}
