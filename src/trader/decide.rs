//! Deciding and acting on a bar or a fold read: solving the joint book, checking the guard, executing through the
//! broker, reconciling, and folding fills and markouts into the session.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::Instant;

use crate::broker::Broker;
use crate::common::book::Book;
use crate::common::couplings::CouplingsPriced;
use crate::common::decision::read_trailing_spread;
use crate::common::drift::{ForecastJournaled, ForecastRead};
use crate::common::energy::{Energy, HorizonScale};
use crate::common::fold::read::Read;
use crate::common::fold::timing::Horizon;
use crate::common::guard::{OrderGuarded, TradabilityRead, guard};
use crate::common::journal::Observation;
use crate::common::market::quote_bars::Spread;
use crate::common::market::state::MarketEvent;
use crate::common::market::{Price, SHARE_SCALE, Shares, Symbol};
use crate::common::monoid::Monoid;
use crate::common::order::{
    BrokerFailure, DecisionQuote, DecisionQuotes, EntrySpread, FillsUnmatchedCause, MarkoutHorizon,
    MarkoutRead, OrderFilled, OrderFillsUnmatched, ReadQuotes,
};
use crate::common::problem::{Objective, Venue, formulate};
use crate::common::reconcile::rounding_allowance;
use crate::common::risk::{
    DecideLatency, DecisionSkip, DecisionSkipped, DecisionTrigger, ReadsTallied, TargetDecided,
};
use crate::common::solver::Solver;
use crate::common::standing::HaltCause;
use crate::common::strategy::{
    Decide, Decided, Decision, HeldReads, Trigger, Unscored, Want, orders, solve_licensed,
};
use crate::execution::{
    CachedTradability, OrderOutcome, ReconcileFailure, Reconciliation, execute, read_fills_once,
    reconcile_and_close,
};
use crate::journal::Journal;

use super::live::{CapturedFillRead, FoldQuotes, capture_opens};
use super::{
    DECISION_LATENCY_BUDGET, DecisionInterval, Session, SessionError, Standing, decision_after,
    decision_before, journal_refused,
};

/// How long after warning of a name's stale read the next one of it warns again.
const STALE_WARNING_INTERVAL: TimeDelta = TimeDelta::minutes(1);

/// How long the close's one broker fill read may take before every order it covers is journaled unread.
const CLOSE_FILL_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// An executed order whose markout-time fill read was short or unread, waiting for one bounded close read.
#[derive(Debug, Clone)]
pub(super) struct DeferredFillRead {
    captured: CapturedFillRead,
    seen: Vec<OrderFilled>,
    reads: u32,
}

/// When each name's stale read was last warned of.
#[derive(Debug, Default)]
pub(super) struct StaleWarnings(BTreeMap<Symbol, DateTime<Utc>>);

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

/// The horizon a fill at `filled_at` is marked out at: its decision's `forecast` horizon, the time left to `close` for
/// one forecasting to the close, and, for a strategy that forecasts nothing, its `decision` interval, since a bar's
/// decision stands until the next bar; each cut to the time left to `close`.
fn markout_horizon(
    forecast: Option<Horizon>,
    decision: DecisionInterval,
    close: DateTime<Utc>,
    filled_at: DateTime<Utc>,
) -> MarkoutHorizon {
    let horizon = match forecast {
        Some(Horizon::After(seconds)) => MarkoutHorizon::from_seconds(seconds.get()),
        Some(Horizon::Close) => MarkoutHorizon::until(filled_at, close),
        None => MarkoutHorizon::until(filled_at, filled_at + decision.length()),
    };
    horizon.within(filled_at, close)
}

impl<D: Decide> Session<D> {
    /// Once a decision bar before the close is built, trades the book toward the strategy's target and reconciles it.
    pub(super) async fn decide(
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
            return Err(self.refuse_write(journal, error));
        }
        if let Err(error) = self.journal_arrival_lag(now, journal) {
            return Err(self.refuse_write(journal, error));
        }
        if let Some(minute) = self.abandoned_in(bar) {
            tracing::warn!(%bar, %minute, "Decision skipped, a minute in its bar abandoned");
            let skipped = DecisionSkipped::new(bar, DecisionSkip::MinuteAbandoned { minute });
            if let Err(error) = journal.append(now, Observation::DecisionSkipped(skipped)) {
                return Err(self.refuse_write(journal, error));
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
    pub(super) async fn act(
        &mut self,
        now: DateTime<Utc>,
        trigger: Trigger<'_>,
        broker: &impl Broker,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        let started = Instant::now();
        // Read before deciding, so its fills mark out at the horizon this decision forecast over.
        let forecast = self.strategy.horizon(&self.state);
        let fold = self.live.fold();
        // Quotes are stamped by the exchange, whose clock may run past ours, so a held read is taken no earlier than the fold.
        let at = fold.folded_through().map_or(now, |folded| folded.max(now));
        // A held read rests on the fold, so it is stale as a triggering read is when the fold trails the decision.
        let (lag, bound) = (
            fold.folded_through()
                .map_or(TimeDelta::zero(), |folded| now - folded),
            self.live.stale_after(),
        );
        // A forecast over a horizon from a quote older than it predicts a window its input predates.
        let ceiling = match forecast {
            Some(Horizon::After(seconds)) => Some(TimeDelta::seconds(i64::from(seconds.get()))),
            Some(Horizon::Close) => Some((self.close - now).max(TimeDelta::zero())),
            None => None,
        };
        let held = HeldReads::new(self.book.positions().keys(), |symbol| match lag > bound {
            true => Err(Unscored::Stale { lag, bound }),
            false => {
                let read = fold.read_gated(symbol, at).map_err(Unscored::Unread)?;
                match (read.quote_age(), ceiling) {
                    (Some(age), Some(horizon)) => match age > horizon {
                        true => Err(Unscored::Aged { age, horizon }),
                        false => Ok(read),
                    },
                    (Some(_), None) | (None, Some(_) | None) => Ok(read),
                }
            }
        });
        let decided = self.strategy.decide(
            Decision {
                state: &self.state,
                book: &self.book,
                trigger,
                couplings: &self.couplings,
                held: &held,
            },
            &self.cost,
        );
        self.viability = self.viability.combine(decided.tally());
        self.journal_tally(now, journal);
        let scored = decided.forecast();
        let wanted = decided.target(&self.book);
        let live = &self.live;
        let admitted = entry_spreads(&decided, |symbol| {
            decision_trailing(trigger, symbol, || live.trailing_spread(symbol))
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
        let priced: BTreeSet<Symbol> = decided
            .wants()
            .keys()
            .chain(self.book.positions().keys())
            .cloned()
            .collect();
        let horizon = HorizonScale::of(forecast, self.close - now);
        let couplings = self.couplings.price(
            &priced,
            self.opening,
            self.settings.limits.daily_loss(),
            horizon,
        );
        match &couplings {
            CouplingsPriced::Fallback { cause } => {
                tracing::warn!(%cause, "Couplings declared for this decision");
            }
            CouplingsPriced::Declared | CouplingsPriced::Priced { .. } => {}
        }
        let solver = Solver::Quadratic;
        let solved = formulate(
            &self.settings.limits,
            phase,
            self.opening,
            &self.book,
            Ok(&self.losses),
            |symbol| self.fresh_price(symbol, now),
            Objective::Joint(Energy::of(
                &decided,
                couplings.couplings(),
                self.cost.impact(),
            )),
            &Venue::Read {
                tradability: &tradability,
                halted: &halted,
            },
        )
        .map(|problem| solve_licensed(solver, &problem, &self.book, &decided));
        // Marked at the same closes the solve was formulated with, so the reading values the book as the solve did.
        let net_exposure = solved.as_ref().ok().map(|(solution, licensed)| {
            self.couplings
                .net_exposure(solution.target(), licensed.target(), |symbol| {
                    self.fresh_price(symbol, now)
                })
        });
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
        }
        .with_couplings(couplings.reading())
        .with_held_quote_ages(held.quote_ages());
        let record = match net_exposure {
            Some(exposure) => record.with_net_exposure(exposure),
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
                    return Err(self.refuse_write(journal, error));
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
                self.mark(now, failed.outcomes(), forecast);
                self.halt(journal, journal_refused(failed.error()));
                return Err(SessionError::Journal(failed));
            }
        };
        self.take(&outcomes, journal);
        self.mark(now, &outcomes, forecast);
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
                self.mark(now, &closing, None);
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

    /// Queues each executed closed order on the fold's clock so its broker fills are read and marked out at `forecast`,
    /// the horizon of the decision that sent them; a reconciliation's closes pass none and mark out at the decision
    /// interval.
    fn mark(&mut self, now: DateTime<Utc>, outcomes: &[OrderOutcome], forecast: Option<Horizon>) {
        for outcome in outcomes {
            match outcome {
                OrderOutcome::Closed {
                    fill: Some(fill),
                    executed: Some(executed),
                } => {
                    let anchor = now.min(fill.filled_against());
                    let horizon =
                        markout_horizon(forecast, self.settings.decision, self.close, anchor);
                    // The span opens by the session's last second, where a fill's own cut mark can land, and closes a
                    // horizon after the broker's close; a fill stamped later is marked out on the fold's clock.
                    self.live.queue_fill_read(
                        executed.clone(),
                        horizon,
                        capture_opens(horizon, anchor, self.close),
                    );
                }
                OrderOutcome::Closed {
                    fill: None,
                    executed: _,
                }
                | OrderOutcome::Closed {
                    fill: Some(_),
                    executed: None,
                }
                | OrderOutcome::Guarded(_)
                | OrderOutcome::Refused
                | OrderOutcome::Unresolved { .. } => {}
            }
        }
    }

    /// Reads broker fills in one call for every executed order whose markout span the fold has crossed, journaling each
    /// newly seen fill and marking it out at its own instant, and deferring short or unread orders to the close read.
    /// The orders stay queued until the read returns, so one dropped at the backstop or a stop is read at the close; a
    /// refused fill record halts the session, its order deferred to the close read.
    pub async fn read_due_fills(
        &mut self,
        clock: &impl Fn() -> DateTime<Utc>,
        broker: &impl Broker,
        journal: &mut Journal,
    ) -> Result<(), SessionError> {
        if self.live.ready_fill_reads().is_empty() {
            return Ok(());
        }
        let deadline = self.backstop_deadline(clock());
        let queries: Vec<_> = self
            .live
            .ready_fill_reads()
            .iter()
            .map(|read| (read.executed(), &[][..], 0_u32))
            .collect();
        let read = read_fills_once(broker, &queries);
        let mut outcomes = match deadline {
            Some(deadline) => tokio::select! {
                biased;
                outcomes = read => outcomes,
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!("Fill read left for the backstop");
                    return Ok(());
                }
            },
            None => read.await,
        };
        let mut ready = self.live.take_ready_fill_reads().into_iter();
        while let Some(read) = ready.next() {
            let Some(outcome) = outcomes.remove(&read.executed().id()) else {
                continue;
            };
            let (added, unmatched) = outcome.into_parts();
            for (index, filled) in added.iter().enumerate() {
                if let Err(error) =
                    journal.append(Utc::now(), Observation::OrderFilled(filled.clone()))
                {
                    let seen = added[..index].to_vec();
                    self.deferred_fills.push(DeferredFillRead {
                        captured: read,
                        seen,
                        reads: 1,
                    });
                    self.deferred_fills
                        .extend(ready.map(|captured| DeferredFillRead {
                            captured,
                            seen: Vec::new(),
                            reads: 1,
                        }));
                    return Err(self.refuse_write(journal, error));
                }
                self.mark_captured(&read, filled);
            }
            if let Some(unmatched) = unmatched {
                match unmatched.cause() {
                    FillsUnmatchedCause::Short { .. } | FillsUnmatchedCause::Unread(_) => {
                        self.deferred_fills.push(DeferredFillRead {
                            captured: read,
                            seen: added,
                            reads: 1,
                        });
                    }
                    FillsUnmatchedCause::Over { .. } | FillsUnmatchedCause::Overflowed { .. } => {
                        journal_unmatched(journal, unmatched);
                    }
                }
            }
        }
        Ok(())
    }

    /// One broker fill read at session end, bounded by `CLOSE_FILL_READ_TIMEOUT`, for every executed order deferred after
    /// an earlier short or unread read or not yet read, journaling newly seen fills and any remaining mismatch, or every
    /// order unread when the read runs out of time; a fill the session did not journal is the next session's refit tail
    /// to journal.
    pub async fn flush_pending_fills(&mut self, broker: &impl Broker, journal: &mut Journal) {
        let unread = |captured| DeferredFillRead {
            captured,
            seen: Vec::new(),
            reads: 0,
        };
        let mut entries = std::mem::take(&mut self.deferred_fills);
        entries.extend(self.live.take_ready_fill_reads().into_iter().map(unread));
        entries.extend(self.live.take_pending_fill_reads().into_iter().map(unread));
        if entries.is_empty() {
            return;
        }
        let queries: Vec<_> = entries
            .iter()
            .map(|entry| {
                (
                    entry.captured.executed(),
                    entry.seen.as_slice(),
                    entry.reads,
                )
            })
            .collect();
        let read = tokio::time::timeout(CLOSE_FILL_READ_TIMEOUT, read_fills_once(broker, &queries));
        let mut outcomes = match read.await {
            Ok(outcomes) => outcomes,
            Err(_) => {
                tracing::warn!(
                    orders = entries.len(),
                    "Close fill read unanswered before its timeout"
                );
                for entry in entries {
                    let executed = entry.captured.executed();
                    let unread = OrderFillsUnmatched::new(
                        executed.id(),
                        executed.executed(),
                        FillsUnmatchedCause::Unread(BrokerFailure::Unanswered {
                            cause: "no answer before the close fill read's timeout".to_string(),
                        }),
                    );
                    journal_unmatched(journal, unread);
                }
                return;
            }
        };
        for entry in entries {
            let Some(outcome) = outcomes.remove(&entry.captured.executed().id()) else {
                continue;
            };
            let (added, unmatched) = outcome.into_parts();
            for filled in &added {
                if let Err(error) =
                    journal.append(Utc::now(), Observation::OrderFilled(filled.clone()))
                {
                    tracing::error!(%error, "Fill was not journaled");
                }
                self.mark_captured(&entry.captured, filled);
            }
            if let Some(unmatched) = unmatched {
                journal_unmatched(journal, unmatched);
            }
        }
    }

    /// Marks `filled` out at its own instant from what `read` captured, or, past what it captured, on the fold's clock.
    fn mark_captured(&mut self, read: &CapturedFillRead, filled: &OrderFilled) {
        let (horizon, marked) = read.marked(filled.filled_at(), self.close);
        match marked {
            Some(marked) => self
                .live
                .record_markout(MarkoutRead::new(filled, horizon, marked)),
            None => self
                .live
                .mark(read.executed().symbol().clone(), filled.clone(), horizon),
        }
    }
}

/// Journals `unmatched`, logging a refusal, since the order's book already took its execution.
fn journal_unmatched(journal: &mut Journal, unmatched: OrderFillsUnmatched) {
    if let Err(error) = journal.append(Utc::now(), Observation::OrderFillsUnmatched(unmatched)) {
        tracing::error!(%error, "Unmatched fills were not journaled");
    }
}

/// The spread each entry `decided` wants keys its exit by: the one its candidate priced, or for an entry on the paper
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
                Want::Enter { expected, .. } => EntrySpread::admitted(expected),
                Want::Exercise { .. } => {
                    measured(symbol).map_or(EntrySpread::Unmeasured, EntrySpread::Exercised)
                }
                Want::Hold { .. } | Want::Keep(_) => return None,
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

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::common::book::Fill;
    use crate::common::decision::fixtures::cost;
    use crate::common::journal::{Record, RunId, read};
    use crate::common::market::DollarVolume;
    use crate::common::order::{ClientOrderId, OrderRequest};
    use crate::common::strategy::{Paper, Target};
    use crate::common::time::SessionDate;

    fn at(text: &str) -> DateTime<Utc> {
        format!("2026-10-07T{text}Z").parse().unwrap()
    }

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

    /// A forecast's fill is marked out at the forecast's horizon, here cut to the 90 seconds left, one forecasting to
    /// the close at the close, and a bar strategy's at its decision interval.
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
            [90, 90, 60].map(MarkoutHorizon::from_seconds)
        );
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
                admitted.expected().clone(),
            )
            .unwrap();
        let admitted = entry_spreads(&decided, |_| None);
        assert_eq!(admitted, BTreeMap::from([(name.clone(), entry)]));
        let order = orders(&Book::default(), &decided.target(&Book::default())).remove(0);
        let request = OrderRequest::priced(
            order.clone(),
            ClientOrderId::new(RunId::new(Uuid::from_u128(1)), 0),
            Pricing::of(&order, quote).unwrap(),
        );
        let submitted = OrderSubmitted::of(&request, quote, admitted[&name]);
        assert_eq!(
            submitted.entry_spread(),
            &crate::common::journal::SinceSchema::Recorded(entry)
        );
        // Holds and live-scored keeps carry no entry spread, so `entry_spreads` returns only `Want::Enter`.
        use crate::common::book::{Cash, Position, Side};
        let held_book = Book::reported(
            Cash::default(),
            [
                (fixtures::symbol("BBB"), Position::from_units(2_000_000)),
                (fixtures::symbol("CCC"), Position::from_units(3_000_000)),
            ],
        );
        let mixed = decided
            .rescored(&held_book, &fixtures::symbol("BBB"), |_| {
                Err(Unscored::Unoffered)
            })
            .rescored(&held_book, &fixtures::symbol("CCC"), |_| {
                crate::common::decision::forecast_along(
                    &fixtures::model(),
                    &fixtures::cost(),
                    &fixtures::read("CCC", 1, 0.5),
                    Side::Buy,
                    &mut Vec::new(),
                )
                .map_err(Unscored::Declined)
            });
        assert_eq!(
            mixed.wants().keys().collect::<Vec<_>>(),
            [&name, &fixtures::symbol("BBB"), &fixtures::symbol("CCC")]
        );
        assert_eq!(
            entry_spreads(&mixed, |_| Some(Spread::from_ticks(20_000))),
            BTreeMap::from([(name, entry)])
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
}
