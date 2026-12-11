//! Takes a book to a target at a broker: each order is submitted, followed to its close, canceled when it outlives its
//! patience, and journaled, and the fills of the orders that closed are handed back for the book; or, as a backstop,
//! every position is closed through the broker.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::Instant;

use crate::broker::{Broker, BrokerError, BrokerFill, BrokerOrder, BrokerOrderId};
use crate::common::book::Side;
use crate::common::book::{Book, Fill};
use crate::common::guard::{
    GuardCause, OrderGuarded, TradabilityRead, TradabilityUnread, Unclosed, guard,
};
use crate::common::journal::Observation;
use crate::common::market::Shares;
use crate::common::market::{Price, Symbol};
use crate::common::monoid::Monoid;
use crate::common::order::{
    Acknowledgement, BrokerFailure, ClientOrderId, DecisionQuotes, FillsUnmatchedCause,
    OrderAcknowledged, OrderClosed, OrderExecution, OrderFilled, OrderFillsUnmatched, OrderRefused,
    OrderRequest, OrderSequence, OrderState, OrderSubmitted, OrderTrouble, OrderUnresolved,
    Pricing, UnresolvedCause,
};
use crate::common::reconcile::{Allowance, BookReconciled, reconcile};
use crate::common::risk::DollarLimit;
use crate::common::standing::{BookFlattened, FlatReading, FlattenCause};
use crate::common::strategy::{Holding, Leg, Order, Target, orders};
use crate::ingest::FetchError;
use crate::journal::Journal;

/// How often an order is read back, never back to back, and how long it may stay open before it is canceled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Patience {
    poll: Duration,
    open_for: Duration,
}

/// Why a patience was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PatienceRefusal {
    /// A zero poll would read an open order back to back.
    #[error("an order cannot be polled every zero seconds")]
    ZeroPoll,
    /// A poll longer than `open_for` would never read an order back before its cancel.
    #[error("a poll every {poll:?} is longer than the {open_for:?} an order may stay open")]
    PollPastOpen { poll: Duration, open_for: Duration },
}

impl Patience {
    pub fn new(poll: Duration, open_for: Duration) -> Result<Self, PatienceRefusal> {
        match (poll.is_zero(), poll > open_for) {
            (true, _) => Err(PatienceRefusal::ZeroPoll),
            (false, true) => Err(PatienceRefusal::PollPastOpen { poll, open_for }),
            (false, false) => Ok(Self { poll, open_for }),
        }
    }

    pub fn poll(self) -> Duration {
        self.poll
    }

    pub fn open_for(self) -> Duration {
        self.open_for
    }
}

/// Reads after a cancel before an order still open is left unresolved.
const READS_AFTER_CANCEL: u32 = 20;

/// Where an open order's wait stands: before its cancel, or some reads after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Waiting {
    BeforeCancel,
    AfterCancel { reads: u32 },
}

/// Whether an open order may wait longer before its cancel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PatienceLeft {
    Remaining,
    Spent,
}

/// What to do before the next read of an open order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Read,
    CancelThenRead,
}

impl Waiting {
    /// The next action and wait given the patience left; `None` once the reads after a cancel are spent.
    fn next(self, patience: PatienceLeft) -> Option<(Action, Self)> {
        match (self, patience) {
            (Self::BeforeCancel, PatienceLeft::Remaining) => Some((Action::Read, self)),
            (Self::BeforeCancel, PatienceLeft::Spent) => {
                Some((Action::CancelThenRead, Self::AfterCancel { reads: 1 }))
            }
            (Self::AfterCancel { reads }, PatienceLeft::Remaining | PatienceLeft::Spent)
                if reads >= READS_AFTER_CANCEL =>
            {
                None
            }
            (Self::AfterCancel { reads }, PatienceLeft::Remaining | PatienceLeft::Spent) => {
                Some((Action::Read, Self::AfterCancel { reads: reads + 1 }))
            }
        }
    }
}

/// What became of each order: held back by the guard, closed (its fill the book takes, if it executed, and each of its
/// fills as the broker reported them), refused by the broker, or unresolved with the last execution read before its
/// end was lost.
#[derive(Debug, Clone, PartialEq)]
pub enum OrderOutcome {
    Guarded(GuardCause),
    Closed {
        fill: Option<Fill>,
        executions: Vec<OrderFilled>,
    },
    Refused,
    Unresolved {
        client_order_id: ClientOrderId,
        executed: Option<OrderExecution>,
    },
}

/// Execution stopped because the journal refused a write; `outcomes` holds every order already followed, any of them
/// possibly closed at the broker with its close unrecorded.
#[derive(Debug)]
pub struct JournalFailure {
    outcomes: Vec<OrderOutcome>,
    error: std::io::Error,
}

impl JournalFailure {
    fn new(outcomes: Vec<OrderOutcome>, error: std::io::Error) -> Self {
        Self { outcomes, error }
    }

    /// Refused before any order was followed.
    pub fn before_any_order(error: std::io::Error) -> Self {
        Self::new(Vec::new(), error)
    }

    pub fn outcomes(&self) -> &[OrderOutcome] {
        &self.outcomes
    }

    pub fn error(&self) -> &std::io::Error {
        &self.error
    }
}

/// Sends the orders that take `book` to `target` that the guard passes at `prices`, journaling held-back ones first, in
/// waves of reducing legs before increasing ones, sells before buys, each wave's orders followed at once and their
/// fills read together once all have closed. Execution stops after a wave with an unresolved order or a journal
/// refusal, every record of the wave attempted first, ids come from `sequence`, and an open beyond zero is held unless
/// the close before it filled whole. A failed tradability read holds every order as unread; each submission carries its
/// top of book from `quotes`, or why it had none, and its entry spread, priced by `Pricing::of`, which holds an
/// increasing leg that no standing quote prices or whose touch rounds to no limit.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one independent input an execution runs from"
)]
pub async fn execute(
    broker: &impl Broker,
    journal: &mut Journal,
    sequence: &mut OrderSequence,
    book: &Book,
    target: &Target,
    prices: &BTreeMap<Symbol, Price>,
    quotes: &impl DecisionQuotes,
    per_name: DollarLimit,
    patience: Patience,
) -> Result<Vec<OrderOutcome>, JournalFailure> {
    let mut outcomes = Vec::new();
    let symbols: Vec<Symbol> = orders(book, target)
        .iter()
        .map(|order| order.symbol().clone())
        .collect();
    let tradability = match broker.tradability(&symbols).await {
        Ok(read) if read.is_empty() => read,
        Ok(read) => {
            let journaled = Observation::TradabilityRead(read.clone());
            if let Err(error) = journal.append(Utc::now(), journaled) {
                return Err(JournalFailure::new(outcomes, error));
            }
            read
        }
        Err(error) => {
            let unread = TradabilityUnread::new(BrokerFailure::from(&error));
            if let Err(error) = journal.append(Utc::now(), Observation::TradabilityUnread(unread)) {
                return Err(JournalFailure::new(outcomes, error));
            }
            TradabilityRead::default()
        }
    };
    let guarded = guard(book, target, &tradability, per_name, |symbol| {
        prices.get(symbol).copied()
    });
    let mut unclosed = Unclosed::default();
    for held in guarded.held() {
        outcomes.push(OrderOutcome::Guarded(held.cause()));
        if let Err(error) = journal.append(Utc::now(), Observation::OrderGuarded(held.clone())) {
            return Err(JournalFailure::new(outcomes, error));
        }
    }
    for wave in waves(guarded.passed()) {
        let mut requests = Vec::new();
        let mut refused = None;
        for order in wave {
            if unclosed.holds(order) {
                let held = OrderGuarded::new(order, GuardCause::Unclosed);
                outcomes.push(OrderOutcome::Guarded(held.cause()));
                if let Err(error) = journal.append(Utc::now(), Observation::OrderGuarded(held)) {
                    refused = Some(error);
                    break;
                }
                continue;
            }
            let quote = quotes.decision_quote(order.symbol());
            let pricing = match Pricing::of(order, quote) {
                Ok(pricing) => pricing,
                Err(unpriced) => {
                    let held = OrderGuarded::new(order, GuardCause::from(unpriced));
                    outcomes.push(OrderOutcome::Guarded(held.cause()));
                    if let Err(error) = journal.append(Utc::now(), Observation::OrderGuarded(held))
                    {
                        refused = Some(error);
                        break;
                    }
                    continue;
                }
            };
            let request =
                OrderRequest::priced(order.clone(), sequence.draw(journal.run_id()), pricing);
            let submitted =
                OrderSubmitted::of(&request, quote, quotes.entry_spread(order.symbol()));
            if let Err(error) = journal.append(Utc::now(), Observation::OrderSubmitted(submitted)) {
                refused = Some(error);
                break;
            }
            requests.push(request);
        }
        // Each acknowledgement is journaled as it arrives, so a wave dropped for the backstop keeps those it had.
        let journaling = std::cell::RefCell::new((&mut *journal, None::<std::io::Error>));
        let acknowledge = |acknowledged: OrderAcknowledged| {
            let mut held = journaling.borrow_mut();
            let (journal, refused) = &mut *held;
            if let Err(error) =
                journal.append(Utc::now(), Observation::OrderAcknowledged(acknowledged))
            {
                refused.get_or_insert(error);
            }
        };
        let followed = futures_util::future::join_all(
            requests
                .iter()
                .map(|request| follow(broker, request, patience, &acknowledge)),
        )
        .await;
        let (_, unacknowledged) = journaling.into_inner();
        let followed = with_fills(broker, followed, patience).await;
        let mut refused = refused.or(unacknowledged);
        let mut stop = false;
        let mut journaled = Vec::new();
        // Every order of the wave was followed, so each outcome is kept before any is journaled.
        for (request, (observations, outcome)) in requests.iter().zip(followed) {
            let order = request.order();
            let whole = matches!(&outcome, OrderOutcome::Closed { fill: Some(fill), .. } if fill.shares() == order.shares());
            unclosed.record(order, whole);
            stop |= match outcome {
                OrderOutcome::Guarded(_) | OrderOutcome::Closed { .. } | OrderOutcome::Refused => {
                    false
                }
                OrderOutcome::Unresolved { .. } => true,
            };
            outcomes.push(outcome);
            journaled.extend(observations);
        }
        // The journal reopens on the next write, so every record is attempted after a refused one.
        for observation in journaled {
            if let Err(error) = journal.append(Utc::now(), observation) {
                refused.get_or_insert(error);
            }
        }
        if let Some(error) = refused {
            return Err(JournalFailure::new(outcomes, error));
        }
        if stop {
            break;
        }
    }
    Ok(outcomes)
}

/// `orders` in the waves they go out in: every reducing leg before any increasing one, and sells before buys within
/// each, so a cover never waits on a new short and a name's open beyond zero follows its close; each wave keeps the
/// orders' own order.
fn waves(orders: &[Order]) -> Vec<Vec<&Order>> {
    let wave = |side: Side, leg: Leg| -> Vec<&Order> {
        orders
            .iter()
            .filter(|order| order.side() == side && order.leg() == leg)
            .collect()
    };
    [
        wave(Side::Sell, Leg::Reducing),
        wave(Side::Buy, Leg::Reducing),
        wave(Side::Sell, Leg::Increasing),
        wave(Side::Buy, Leg::Increasing),
    ]
    .into_iter()
    .filter(|wave| !wave.is_empty())
    .collect()
}

/// Why reconciliation stopped: the broker's book could not be read, or the journal refused a write.
#[derive(Debug)]
pub enum ReconcileFailure {
    Unread(BrokerError),
    Journal(JournalFailure),
}

/// Whether the books agreed, and the broker's book to trade from: as read when they agreed, or after the orders that
/// closed what the journal did not expect when they diverged.
#[derive(Debug)]
pub enum Reconciliation {
    Agreed {
        book: Book,
    },
    Diverged {
        reading: BookReconciled,
        closing: Vec<OrderOutcome>,
        book: Book,
    },
}

/// Reads the broker's book against `expected`, journals the reading, and on divergence tries to close every position
/// the journal did not expect on the broker's side, or that a `Holding` refuses, keeping the rest at the broker's
/// count.
/// The book returned is the broker's after those closes, any of which may be held, refused, partial or unresolved.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one independent input an execution runs from"
)]
pub async fn reconcile_and_close(
    broker: &impl Broker,
    journal: &mut Journal,
    sequence: &mut OrderSequence,
    expected: &Book,
    allowance: Allowance,
    prices: &BTreeMap<Symbol, Price>,
    quotes: &impl DecisionQuotes,
    per_name: DollarLimit,
    patience: Patience,
) -> Result<Reconciliation, ReconcileFailure> {
    let reported = broker.book().await.map_err(ReconcileFailure::Unread)?;
    let reading = reconcile(expected, &reported, allowance);
    journal
        .append(Utc::now(), Observation::BookReconciled(reading.clone()))
        .map_err(|error| ReconcileFailure::Journal(JournalFailure::before_any_order(error)))?;
    if reading.agrees() {
        return Ok(Reconciliation::Agreed { book: reported });
    }
    // Kept only where the journal expected a holding on the side the broker reports, a short only in whole shares.
    let kept = Target::new(
        reported
            .positions()
            .iter()
            .filter(|(symbol, position)| {
                expected.position(symbol).units().signum() == position.units().signum()
            })
            .filter_map(|(symbol, position)| {
                Holding::try_from(*position)
                    .ok()
                    .map(|holding| (symbol.clone(), holding))
            })
            .collect(),
    );
    let closing = execute(
        broker, journal, sequence, &reported, &kept, prices, quotes, per_name, patience,
    )
    .await
    .map_err(ReconcileFailure::Journal)?;
    let book = broker.book().await.map_err(ReconcileFailure::Unread)?;
    Ok(Reconciliation::Diverged {
        reading,
        closing,
        book,
    })
}

/// A broker whose tradability and borrow are read once per symbol and kept for the run, so each decision reads only
/// names it has not seen; a failed read keeps nothing and is tried again.
pub struct CachedTradability<B> {
    broker: B,
    read: Mutex<TradabilityRead>,
}

impl<B> CachedTradability<B> {
    pub fn new(broker: B) -> Self {
        Self {
            broker,
            read: Mutex::new(TradabilityRead::default()),
        }
    }

    /// The broker beneath, for a read the `Broker` trait does not carry.
    pub fn inner(&self) -> &B {
        &self.broker
    }

    fn lock(&self) -> MutexGuard<'_, TradabilityRead> {
        self.read
            .lock()
            .expect("no read panics while holding the lock")
    }
}

impl<B: Broker + Sync> Broker for CachedTradability<B> {
    async fn submit(&self, request: &OrderRequest) -> Result<BrokerOrder, BrokerError> {
        self.broker.submit(request).await
    }

    async fn order(&self, id: ClientOrderId) -> Result<BrokerOrder, BrokerError> {
        self.broker.order(id).await
    }

    async fn cancel(&self, id: &BrokerOrderId) -> Result<(), BrokerError> {
        self.broker.cancel(id).await
    }

    async fn tradability(&self, symbols: &[Symbol]) -> Result<TradabilityRead, BrokerError> {
        let (held, unread) = self.lock().split(symbols);
        if unread.is_empty() {
            return Ok(held);
        }
        let fresh = self.broker.tradability(&unread).await?;
        let mut read = self.lock();
        *read = std::mem::take(&mut *read).combine(fresh);
        Ok(read.split(symbols).0)
    }

    async fn book(&self) -> Result<Book, BrokerError> {
        self.broker.book().await
    }

    async fn close_all(&self) -> Result<(), BrokerError> {
        self.broker.close_all().await
    }

    async fn any_order_open(&self) -> Result<bool, BrokerError> {
        self.broker.any_order_open().await
    }

    async fn fills_after(&self, after: DateTime<Utc>) -> Result<Vec<BrokerFill>, BrokerError> {
        self.broker.fills_after(after).await
    }
}

/// The longest a reading waits for the close requests to resolve, in `Patience` open windows; each waits twice the last.
const LONGEST_CLOSE_WAIT: u32 = 8;

/// Asks the broker to close everything, a flat book included since the request also cancels open orders, then reads
/// the book every poll until it reads flat or the window passes, journaling each reading. A book not read flat is asked
/// closed again only once the broker lists no order open, so a resend never cancels a close still working; the first
/// window is `patience`'s open window, each later one twice the last up to `LONGEST_CLOSE_WAIT` of them. Stops flat or
/// once `left` has passed, every await bounded by it, returning the last reading.
pub async fn flatten(
    broker: &impl Broker,
    journal: &mut Journal,
    clock: &impl Fn() -> DateTime<Utc>,
    cause: FlattenCause,
    patience: Patience,
    left: Duration,
) -> BookFlattened {
    let deadline = Instant::now() + left;
    let mut closes = NonZeroU32::MIN;
    request_close(broker, deadline, closes).await;
    let mut windows = 0_u32;
    loop {
        let wait = patience.open_for() * 2u32.saturating_pow(windows).min(LONGEST_CLOSE_WAIT);
        windows = windows.saturating_add(1);
        let reading = read_until_flat(
            broker,
            patience,
            (Instant::now() + wait).min(deadline),
            deadline,
        )
        .await;
        let flattened = BookFlattened::new(cause, closes, reading);
        // The journal may be what halted the session, so a refused record is logged instead.
        if let Err(error) = journal.append(clock(), Observation::BookFlattened(flattened.clone())) {
            tracing::error!(%error, ?flattened, "Flattening reading was not journaled");
        }
        match (flattened.reading(), Instant::now() >= deadline) {
            (FlatReading::Flat, _) | (FlatReading::Held { .. } | FlatReading::Unread(_), true) => {
                return flattened;
            }
            (FlatReading::Held { .. } | FlatReading::Unread(_), false) => {}
        }
        match tokio::time::timeout_at(deadline, broker.any_order_open()).await {
            Ok(Ok(false)) => {
                closes = closes.saturating_add(1);
                request_close(broker, deadline, closes).await;
            }
            Ok(Ok(true)) => tracing::info!(
                closes,
                "Orders still open, positions not asked closed again"
            ),
            Ok(Err(error)) => {
                tracing::warn!(%error, closes, "Open orders unread, positions not asked closed again");
            }
            Err(_) => return flattened,
        }
    }
}

/// Sends the `closes`th request to close every position, logging one that fails or is unanswered by `deadline`.
async fn request_close(broker: &impl Broker, deadline: Instant, closes: NonZeroU32) {
    match tokio::time::timeout_at(deadline, broker.close_all()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, closes, "Positions not closed"),
        Err(_) => tracing::warn!(closes, "Close request unanswered before its time passed"),
    }
}

/// Reads the book every poll until it reads flat or `waited` passes, a read cut off at `deadline` reading as unread.
async fn read_until_flat(
    broker: &impl Broker,
    patience: Patience,
    waited: Instant,
    deadline: Instant,
) -> FlatReading {
    loop {
        let reading = match tokio::time::timeout_at(deadline, broker.book()).await {
            Ok(Ok(book)) if book.positions().is_empty() => FlatReading::Flat,
            Ok(Ok(book)) => FlatReading::Held {
                positions: book.positions().len(),
            },
            Ok(Err(error)) => FlatReading::Unread(BrokerFailure::from(&error)),
            Err(_) => FlatReading::Unread(BrokerFailure::Unanswered {
                cause: "no answer before the close".to_string(),
            }),
        };
        match (&reading, Instant::now() >= waited) {
            (FlatReading::Flat, _) | (FlatReading::Held { .. } | FlatReading::Unread(_), true) => {
                return reading;
            }
            (FlatReading::Held { .. } | FlatReading::Unread(_), false) => {
                tokio::time::sleep_until((Instant::now() + patience.poll()).min(waited)).await;
            }
        }
    }
}

/// Reads of the account's fills an executed order is given for its fills to account for its execution, a poll apart.
const FILL_READS: u32 = 3;

/// An order followed to its close having executed `executed`, whose fills are still to be read.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Executed {
    id: ClientOrderId,
    order: BrokerOrderId,
    sent_at: DateTime<Utc>,
    executed: Shares,
}

/// `elapsed` in whole microseconds, saturating at `u64::MAX`.
fn microseconds(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX)
}

/// One order followed: what to journal, in order, its outcome, and its execution when its fills are still to be read.
type Followed = (Vec<Observation>, OrderOutcome, Option<Executed>);

/// Submits one order and follows it to its close, handing its acknowledgement to `acknowledge` once the broker holds the
/// order, before following it further, and returning what else to journal, in order, and its outcome: its close or why
/// it is unresolved; an executed order's fills are read with its wave's. Once the order is found, a failed read, failed
/// cancel or refused report spends its patience, so it is canceled and read back.
async fn follow(
    broker: &impl Broker,
    request: &OrderRequest,
    patience: Patience,
    acknowledge: &impl Fn(OrderAcknowledged),
) -> Followed {
    let id = request.client_order_id();
    let unresolved = |cause: UnresolvedCause, executed: Option<OrderExecution>| {
        (
            Observation::OrderUnresolved(OrderUnresolved::new(id, cause, executed)),
            OrderOutcome::Unresolved {
                client_order_id: id,
                executed,
            },
            None,
        )
    };
    // The order may be working from the moment it is sent, so its patience runs from then.
    let started = Instant::now();
    let sent_at = Utc::now();
    let (submitted, acknowledgement) = match broker.submit(request).await {
        Ok(order) => (order, Acknowledgement::Answered),
        Err(BrokerError::Fetch(FetchError::Refused { status, body })) => {
            return (
                vec![Observation::OrderRefused(OrderRefused::new(
                    id, status, body,
                ))],
                OrderOutcome::Refused,
                None,
            );
        }
        // Anything short of a refusal may have landed, so the order is read back by its id rather than resent.
        Err(
            BrokerError::Unanswered { .. }
            | BrokerError::Fetch(FetchError::Exhausted { .. } | FetchError::Malformed { .. })
            | BrokerError::Malformed { .. }
            | BrokerError::Symbol(_)
            | BrokerError::UnmappedStatus { .. },
        ) => match broker.order(id).await {
            Ok(order) => (order, Acknowledgement::ReadBack),
            Err(error) => {
                let failure = BrokerFailure::from(&error);
                let (observation, outcome, unread) =
                    unresolved(UnresolvedCause::SubmittedThenUnreadable { failure }, None);
                return (vec![observation], outcome, unread);
            }
        },
    };
    acknowledge(OrderAcknowledged::new(
        id,
        submitted.id().clone(),
        sent_at,
        microseconds(started.elapsed()),
        acknowledgement,
    ));
    let mut observations = Vec::new();
    let order = request.order();
    let mut state = OrderState::submitted();
    let mut trouble = None;
    let mut report = Some(submitted.report());
    let mut waiting = Waiting::BeforeCancel;
    loop {
        if let Some(report) = report.take() {
            match state.observe(order, report) {
                Ok(next) => state = next,
                Err(refusal) => trouble = Some(OrderTrouble::ReportRefused(refusal)),
            }
        }
        if state.closed().is_some() {
            break;
        }
        let left = match trouble.is_some() || started.elapsed() >= patience.open_for() {
            true => PatienceLeft::Spent,
            false => PatienceLeft::Remaining,
        };
        let action;
        (action, waiting) = match waiting.next(left) {
            Some(next) => next,
            None => {
                let cause = UnresolvedCause::OpenPastCancel {
                    reads: READS_AFTER_CANCEL,
                    last: trouble,
                };
                let (observation, outcome, unread) = unresolved(cause, state.executed());
                observations.push(observation);
                return (observations, outcome, unread);
            }
        };
        match action {
            Action::Read => {}
            Action::CancelThenRead => {
                if let Err(error) = broker.cancel(submitted.id()).await {
                    trouble = Some(OrderTrouble::CancelFailed(BrokerFailure::from(&error)));
                }
            }
        }
        // Before the cancel a poll stops at the window's end, so the cancel is not put off to the next whole poll.
        let delay = match waiting {
            Waiting::BeforeCancel => patience
                .poll()
                .min(patience.open_for().saturating_sub(started.elapsed())),
            Waiting::AfterCancel { .. } => patience.poll(),
        };
        tokio::time::sleep(delay).await;
        // A cancel can race a fill, so the order is always read back rather than assumed canceled.
        match broker.order(id).await {
            Ok(read) => report = Some(read.report()),
            Err(error) => trouble = Some(OrderTrouble::Unreadable(BrokerFailure::from(&error))),
        }
    }
    let closed = OrderClosed::of(id, state).expect("the loop leaves only a closed order");
    observations.push(Observation::OrderClosed(closed));
    let unread = state.executed().map(|execution| Executed {
        id,
        order: submitted.id().clone(),
        sent_at,
        executed: execution.shares(),
    });
    let outcome = OrderOutcome::Closed {
        fill: state.fill(order),
        executions: Vec::new(),
    };
    (observations, outcome, unread)
}

/// `followed`, a wave's orders, with each executed order's fills read and journaled after its close, every order's
/// from one read of the account's fills at a time.
async fn with_fills(
    broker: &impl Broker,
    followed: Vec<Followed>,
    patience: Patience,
) -> Vec<(Vec<Observation>, OrderOutcome)> {
    let unread: Vec<&Executed> = followed
        .iter()
        .filter_map(|(_, _, unread)| unread.as_ref())
        .collect();
    let mut read = read_fills(broker, &unread, patience).await;
    followed
        .into_iter()
        .map(|(mut observations, outcome, unread)| {
            let Some(unread) = unread else {
                return (observations, outcome);
            };
            let (executions, unmatched) = read.remove(&unread.id).unwrap_or_default();
            observations.extend(executions.iter().cloned().map(Observation::OrderFilled));
            observations.extend(unmatched.map(Observation::OrderFillsUnmatched));
            let outcome = match outcome {
                OrderOutcome::Closed { fill, .. } => OrderOutcome::Closed { fill, executions },
                OrderOutcome::Guarded(_)
                | OrderOutcome::Refused
                | OrderOutcome::Unresolved { .. } => outcome,
            };
            (observations, outcome)
        })
        .collect()
}

/// One order's fills as read, and why they do not account for its execution when they never do.
type OrderFills = (Vec<OrderFilled>, Option<OrderFillsUnmatched>);

/// The fills the broker reports for each of `orders`, read for all of them at once from a second before the first was
/// sent and kept by fill id across reads, an order's fills set once they sum to its execution, until every order's do
/// or `FILL_READS` reads have passed, with why an order's do not when they never do.
async fn read_fills(
    broker: &impl Broker,
    orders: &[&Executed],
    patience: Patience,
) -> BTreeMap<ClientOrderId, OrderFills> {
    let mut filled: BTreeMap<ClientOrderId, Vec<OrderFilled>> =
        orders.iter().map(|order| (order.id, Vec::new())).collect();
    let mut matched: BTreeMap<ClientOrderId, bool> =
        orders.iter().map(|order| (order.id, false)).collect();
    // The broker reads `after` to the whole second, so the read starts a second early and keeps every order's fills.
    let Some(after) = orders.iter().map(|order| order.sent_at).min() else {
        return BTreeMap::new();
    };
    let after = after - TimeDelta::seconds(1);
    let mut reads = 0;
    loop {
        reads += 1;
        let mut causes: BTreeMap<ClientOrderId, FillsUnmatchedCause> = BTreeMap::new();
        let read = broker.fills_after(after).await;
        for order in orders {
            if matched[&order.id] {
                continue;
            }
            let kept = filled.entry(order.id).or_default();
            let fills = match &read {
                Ok(fills) => fills,
                Err(error) => {
                    causes.insert(
                        order.id,
                        FillsUnmatchedCause::Unread(BrokerFailure::from(error)),
                    );
                    continue;
                }
            };
            for fill in fills.iter().filter(|fill| *fill.order() == order.order) {
                if kept.iter().all(|known| known.fill_id() != fill.id()) {
                    kept.push(OrderFilled::new(
                        order.id,
                        fill.id().clone(),
                        fill.fill().filled_against(),
                        fill.fill().shares(),
                        fill.fill().price(),
                    ));
                }
            }
            let summed = kept.iter().try_fold(Shares::default(), |sum, fill| {
                sum.checked_plus(fill.shares())
            });
            let cause = match summed {
                Some(read) => match read.cmp(&order.executed) {
                    std::cmp::Ordering::Equal => {
                        matched.insert(order.id, true);
                        continue;
                    }
                    std::cmp::Ordering::Less => FillsUnmatchedCause::Short { read, reads },
                    std::cmp::Ordering::Greater => FillsUnmatchedCause::Over { read, reads },
                },
                None => FillsUnmatchedCause::Overflowed {
                    fills: kept.len() as u64,
                },
            };
            causes.insert(order.id, cause);
        }
        if causes.is_empty() || reads >= FILL_READS {
            return orders
                .iter()
                .map(|order| {
                    let unmatched = causes
                        .remove(&order.id)
                        .map(|cause| OrderFillsUnmatched::new(order.id, order.executed, cause));
                    let fills = filled.remove(&order.id).unwrap_or_default();
                    (order.id, (fills, unmatched))
                })
                .collect();
        }
        tokio::time::sleep(patience.poll()).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::path::Path;
    use std::sync::Mutex;

    use uuid::Uuid;

    use super::*;
    use crate::broker::{AlpacaAccount, BrokerOrder, BrokerOrderId};
    use crate::common::book::{Cash, Position, Side};
    use crate::common::guard::{OrderGuarded, Shortability, Tradability};
    use crate::common::journal::{ReadLine, Record, RunId, read};
    use crate::common::market::state::{MarketEvent, MarketState};
    use crate::common::market::{DollarVolume, Price, Shares, Symbol};
    use crate::common::monoid::{Monoid, concatenate};
    use crate::common::order::{
        DecisionQuote, EntrySpread, OrderEnding, OrderReport, OrderStatus, QuoteAbsence,
    };
    use crate::ingest::alpaca::{Account, Alpaca};

    /// One scripted answer from the broker: where the order stands with the whole shares executed, or a failure.
    #[derive(Debug, Clone, Copy)]
    enum Answer {
        Stands(OrderStatus, u64),
        Unanswered,
        Refused,
        Unreadable,
    }

    /// A broker that answers each submit and read from a script, repeating its last read, and logs every call.
    struct Scripted {
        submits: Mutex<VecDeque<Answer>>,
        reads: Mutex<VecDeque<Answer>>,
        cancel_fails: bool,
        submit_takes: Duration,
        /// How long each book read takes to answer.
        book_takes: Duration,
        /// The tradability reported, every symbol tradable in any amount when `None`.
        readings: Option<BTreeMap<Symbol, Tradability>>,
        /// The shortability reported, none unless set.
        borrow: BTreeMap<Symbol, Shortability>,
        tradability_fails: bool,
        /// The symbols each tradability read asked for.
        tradability_asked: Mutex<Vec<Vec<Symbol>>>,
        /// Whether any order is listed open, or `None` when the list does not read.
        orders_open: Option<bool>,
        /// The books reported, the last repeating.
        books: Mutex<VecDeque<Book>>,
        calls: Mutex<Vec<&'static str>>,
        /// When each cancel was asked for.
        cancels: Mutex<Vec<Instant>>,
        /// The whole shares the last answer reported executed, which the account's fills report as one fill.
        executed: Mutex<u64>,
        /// Whole shares the account's fills report short of the execution.
        fills_short: u64,
        /// Whether reading the account's fills fails.
        fills_fail: bool,
        /// The instant each read of the account's fills asked for fills after.
        fills_asked: Mutex<Vec<DateTime<Utc>>>,
        /// Scripted reads of the account's fills, each taken in turn before the execution's one fill is reported.
        fill_reads: Mutex<VecDeque<FillRead>>,
        /// Whether each submission is answered under its own broker id, its fills reported under it, rather than all
        /// under `broker-1`.
        distinct: bool,
        /// Each distinct submission's broker id and the whole shares it executed.
        submitted: Mutex<Vec<(BrokerOrderId, u64)>>,
    }

    /// One scripted read of the account's fills: it fails, or reports these fills of the order by id and share units.
    #[derive(Debug, Clone)]
    enum FillRead {
        Fails,
        Fills(Vec<(&'static str, u64)>),
    }

    impl Scripted {
        fn new(submits: &[Answer], reads: &[Answer]) -> Self {
            Self {
                submits: Mutex::new(submits.iter().copied().collect()),
                reads: Mutex::new(reads.iter().copied().collect()),
                cancel_fails: false,
                submit_takes: Duration::ZERO,
                book_takes: Duration::ZERO,
                readings: None,
                borrow: BTreeMap::new(),
                tradability_fails: false,
                tradability_asked: Mutex::new(Vec::new()),
                orders_open: Some(false),
                books: Mutex::new(VecDeque::new()),
                calls: Mutex::new(Vec::new()),
                cancels: Mutex::new(Vec::new()),
                executed: Mutex::new(0),
                fills_short: 0,
                fills_fail: false,
                fills_asked: Mutex::new(Vec::new()),
                fill_reads: Mutex::new(VecDeque::new()),
                distinct: false,
                submitted: Mutex::new(Vec::new()),
            }
        }

        /// The order calls made, leaving out the tradability read that precedes them and the fill reads after them.
        fn calls(&self) -> Vec<&'static str> {
            let calls = self.calls.lock().unwrap();
            calls
                .iter()
                .copied()
                .filter(|call| !matches!(*call, "tradability" | "fills"))
                .collect()
        }

        fn answer(&self, answer: Answer) -> Result<BrokerOrder, BrokerError> {
            self.answer_as(answer, BrokerOrderId::new("broker-1".to_string()))
        }

        fn answer_as(&self, answer: Answer, id: BrokerOrderId) -> Result<BrokerOrder, BrokerError> {
            if let Answer::Stands(_, whole) = answer {
                *self.executed.lock().unwrap() = whole;
            }
            match answer {
                Answer::Stands(status, whole) => Ok(BrokerOrder::new(
                    id,
                    OrderReport::new(
                        status,
                        OrderExecution::new(
                            Shares::whole(whole).unwrap(),
                            Price::from_ticks(100_000_000).unwrap(),
                        ),
                        "2026-10-06T14:00:00Z".parse().unwrap(),
                    ),
                )),
                Answer::Unanswered => Err(BrokerError::Unanswered {
                    cause: "timed out".to_string(),
                }),
                Answer::Refused => Err(BrokerError::Fetch(FetchError::Refused {
                    status: 403,
                    body: "insufficient buying power".to_string(),
                })),
                Answer::Unreadable => Err(BrokerError::Malformed {
                    field: "status",
                    raw: String::new(),
                }),
            }
        }
    }

    impl Broker for Scripted {
        async fn fills_after(&self, after: DateTime<Utc>) -> Result<Vec<BrokerFill>, BrokerError> {
            self.calls.lock().unwrap().push("fills");
            self.fills_asked.lock().unwrap().push(after);
            let fill = |units: u64| {
                Fill::new(
                    "2026-10-06T14:00:00Z".parse().unwrap(),
                    Symbol::new("AAPL").unwrap(),
                    Side::Buy,
                    Shares::from_units(units),
                    Price::from_ticks(100_000_000).unwrap(),
                    DollarVolume::default(),
                )
                .unwrap()
            };
            let scripted = self.fill_reads.lock().unwrap().pop_front();
            match scripted {
                None => {}
                Some(FillRead::Fails) => {
                    return Err(BrokerError::Unanswered {
                        cause: "timed out".to_string(),
                    });
                }
                Some(FillRead::Fills(fills)) => {
                    return Ok(fills
                        .into_iter()
                        .map(|(id, units)| {
                            BrokerFill::new(
                                crate::common::order::FillId::new(id.to_string()),
                                BrokerOrderId::new("broker-1".to_string()),
                                fill(units),
                            )
                        })
                        .collect());
                }
            }
            if self.fills_fail {
                return Err(BrokerError::Unanswered {
                    cause: "timed out".to_string(),
                });
            }
            if self.distinct {
                return Ok(self
                    .submitted
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(order, whole)| {
                        BrokerFill::new(
                            crate::common::order::FillId::new(format!("fill-{}", order.as_str())),
                            order.clone(),
                            fill(whole * 1_000_000),
                        )
                    })
                    .collect());
            }
            let whole = *self.executed.lock().unwrap() - self.fills_short;
            let fill = Fill::new(
                "2026-10-06T14:00:00Z".parse().unwrap(),
                Symbol::new("AAPL").unwrap(),
                Side::Buy,
                Shares::whole(whole).unwrap(),
                Price::from_ticks(100_000_000).unwrap(),
                DollarVolume::default(),
            )
            .unwrap();
            Ok((whole > 0)
                .then(|| {
                    BrokerFill::new(
                        crate::common::order::FillId::new("fill-1".to_string()),
                        BrokerOrderId::new("broker-1".to_string()),
                        fill,
                    )
                })
                .into_iter()
                .collect())
        }

        async fn submit(&self, _: &OrderRequest) -> Result<BrokerOrder, BrokerError> {
            self.calls.lock().unwrap().push("submit");
            tokio::time::sleep(self.submit_takes).await;
            let answer = self.submits.lock().unwrap().pop_front().unwrap();
            if !self.distinct {
                return self.answer(answer);
            }
            let mut submitted = self.submitted.lock().unwrap();
            let id = BrokerOrderId::new(format!("broker-{}", submitted.len() + 1));
            if let Answer::Stands(_, whole) = answer {
                submitted.push((id.clone(), whole));
            }
            self.answer_as(answer, id)
        }

        async fn order(&self, _: ClientOrderId) -> Result<BrokerOrder, BrokerError> {
            self.calls.lock().unwrap().push("order");
            let mut reads = self.reads.lock().unwrap();
            let answer = match reads.len() {
                0 => panic!("the script has no read"),
                1 => reads[0],
                2.. => reads.pop_front().unwrap(),
            };
            self.answer(answer)
        }

        async fn cancel(&self, _: &BrokerOrderId) -> Result<(), BrokerError> {
            self.calls.lock().unwrap().push("cancel");
            self.cancels.lock().unwrap().push(Instant::now());
            match self.cancel_fails {
                true => Err(BrokerError::Fetch(FetchError::Exhausted {
                    attempts: 3,
                    last: "status 503".to_string(),
                })),
                false => Ok(()),
            }
        }

        async fn book(&self) -> Result<Book, BrokerError> {
            self.calls.lock().unwrap().push("book");
            tokio::time::sleep(self.book_takes).await;
            let mut books = self.books.lock().unwrap();
            Ok(match books.len() {
                0 => panic!("the script has no book"),
                1 => books[0].clone(),
                2.. => books.pop_front().unwrap(),
            })
        }

        async fn close_all(&self) -> Result<(), BrokerError> {
            self.calls.lock().unwrap().push("close_all");
            match self.cancel_fails {
                true => Err(BrokerError::Unanswered {
                    cause: "timed out".to_string(),
                }),
                false => Ok(()),
            }
        }

        async fn any_order_open(&self) -> Result<bool, BrokerError> {
            self.calls.lock().unwrap().push("any_order_open");
            self.orders_open.ok_or_else(|| BrokerError::Unanswered {
                cause: "timed out".to_string(),
            })
        }

        /// Stamped as read the number of seconds after the epoch that earlier reads were asked for.
        async fn tradability(&self, symbols: &[Symbol]) -> Result<TradabilityRead, BrokerError> {
            self.calls.lock().unwrap().push("tradability");
            let mut asked = self.tradability_asked.lock().unwrap();
            let at = DateTime::UNIX_EPOCH + chrono::TimeDelta::seconds(asked.len() as i64);
            asked.push(symbols.to_vec());
            drop(asked);
            if self.tradability_fails {
                return Err(BrokerError::Fetch(FetchError::Exhausted {
                    attempts: 3,
                    last: "timed out".to_string(),
                }));
            }
            let reading = |symbol: &Symbol| {
                self.readings
                    .as_ref()
                    .map_or(Tradability::Fractionable, |readings| readings[symbol])
            };
            Ok(TradabilityRead::new(
                symbols
                    .iter()
                    .map(|symbol| (symbol.clone(), reading(symbol)))
                    .collect(),
                self.borrow.clone(),
            )
            .stamped(at))
        }
    }

    /// A two-sided quote for every symbol, so a leg adding exposure is priced under a limit.
    struct Quoted;

    impl DecisionQuotes for Quoted {
        fn decision_quote(&self, _: &Symbol) -> DecisionQuote {
            let standing = crate::common::market::quote_bars::StandingQuote::new(
                "2026-10-06T14:00:00Z".parse().unwrap(),
                Price::from_ticks(99_990_000).unwrap(),
                Price::from_ticks(100_000_000).unwrap(),
                Shares::whole(1).unwrap(),
                Shares::whole(1).unwrap(),
            )
            .unwrap();
            DecisionQuote::Quoted(crate::common::market::state::LastQuote::of_standing(
                &standing,
            ))
        }

        fn entry_spread(&self, _: &Symbol) -> EntrySpread {
            EntrySpread::Unpriced
        }
    }

    const OPEN: OrderStatus = OrderStatus::Open;
    const FILLED: OrderStatus = OrderStatus::Closed(OrderEnding::Filled);
    const CANCELED: OrderStatus = OrderStatus::Closed(OrderEnding::Canceled);

    /// A patience polling every `poll` and open for `open_for`, both in milliseconds.
    fn patience((poll, open_for): (u64, u64)) -> Patience {
        Patience::new(Duration::from_millis(poll), Duration::from_millis(open_for)).unwrap()
    }

    /// A per-name limit of a billion dollars, which no order here reaches.
    fn wide() -> DollarLimit {
        DollarLimit::new(Cash::from_units(1_000_000_000 * 1_000_000_000_000)).unwrap()
    }

    fn patient() -> Patience {
        patience((1_000, 3_600_000))
    }

    #[test]
    fn test_a_zero_poll_or_one_past_the_open_window_is_refused() {
        assert_eq!(
            Patience::new(Duration::ZERO, Duration::from_secs(30)),
            Err(PatienceRefusal::ZeroPoll)
        );
        assert_eq!(
            Patience::new(Duration::from_millis(1_001), Duration::from_secs(1)),
            Err(PatienceRefusal::PollPastOpen {
                poll: Duration::from_millis(1_001),
                open_for: Duration::from_secs(1)
            })
        );
        let patience = patience((1_000, 1_000));
        assert_eq!(
            (patience.poll(), patience.open_for()),
            (Duration::from_secs(1), Duration::from_secs(1))
        );
    }

    /// Buys of `whole` shares of each symbol from an empty book.
    fn buying(symbols: &[&str], whole: u64) -> Target {
        Target::new(
            symbols
                .iter()
                .map(|symbol| (Symbol::new(symbol).unwrap(), Shares::whole(whole).unwrap()))
                .collect(),
        )
    }

    /// Runs `execute` against `broker` into a fresh journal, returning its outcomes and the event types journaled.
    async fn run(
        broker: &Scripted,
        target: &Target,
        patience: Patience,
    ) -> (Vec<OrderOutcome>, Vec<&'static str>) {
        let (outcomes, records) = run_journaled(broker, target, patience).await;
        let events = records
            .iter()
            .map(|record| record.observation().event_type())
            .collect();
        (outcomes, events)
    }

    /// As `run`, returning the records journaled.
    async fn run_journaled(
        broker: &Scripted,
        target: &Target,
        patience: Patience,
    ) -> (Vec<OrderOutcome>, Vec<Record>) {
        run_from(broker, &Book::default(), target, patience).await
    }

    /// As `run_journaled`, from `book`.
    async fn run_from(
        broker: &Scripted,
        book: &Book,
        target: &Target,
        patience: Patience,
    ) -> (Vec<OrderOutcome>, Vec<Record>) {
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let mut sequence = OrderSequence::default();
        let outcomes = execute(
            broker,
            &mut journal,
            &mut sequence,
            book,
            target,
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patience,
        )
        .await
        .unwrap();
        let records = journal_records(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        (outcomes, records)
    }

    /// The payload of the last record, which is where an order's end is journaled.
    fn last_payload(records: &[Record]) -> serde_json::Value {
        serde_json::to_value(records.last().unwrap().observation()).unwrap()["payload"].clone()
    }

    /// Every record across the journal's session files in the order it wrote them, so a run crossing midnight reads whole.
    fn journal_records(directory: &Path) -> Vec<Record> {
        let mut records: Vec<Record> = std::fs::read_dir(directory)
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
        records.sort_by_key(Record::sequence);
        records
    }

    fn journaled(directory: &Path) -> Vec<&'static str> {
        journal_records(directory)
            .iter()
            .map(|record| record.observation().event_type())
            .collect()
    }

    fn shares_filled(outcome: &OrderOutcome) -> Option<u64> {
        match outcome {
            OrderOutcome::Closed { fill, .. } => {
                fill.as_ref().map(|fill| fill.shares().units() / 1_000_000)
            }
            OrderOutcome::Guarded(_) | OrderOutcome::Refused | OrderOutcome::Unresolved { .. } => {
                None
            }
        }
    }

    /// An open order is read until its patience runs out, canceled once, then read exactly `READS_AFTER_CANCEL` more
    /// times before it is given up on, whatever the patience says after the cancel.
    #[test]
    fn test_an_open_order_is_canceled_once_then_read_a_bounded_number_of_times() {
        assert_eq!(
            Waiting::BeforeCancel.next(PatienceLeft::Remaining),
            Some((Action::Read, Waiting::BeforeCancel))
        );
        let mut waiting = Waiting::BeforeCancel;
        let mut actions = Vec::new();
        while let Some((action, next)) = waiting.next(PatienceLeft::Spent) {
            actions.push(action);
            waiting = next;
        }
        assert_eq!(actions.len(), 20);
        assert_eq!(actions[0], Action::CancelThenRead);
        assert!(actions[1..].iter().all(|action| *action == Action::Read));
        assert_eq!(waiting, Waiting::AfterCancel { reads: 20 });
        assert_eq!(
            Waiting::AfterCancel { reads: 3 }.next(PatienceLeft::Remaining),
            Some((Action::Read, Waiting::AfterCancel { reads: 4 }))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_an_order_filled_on_a_read_closes_with_its_fill() {
        let broker = Scripted::new(&[Answer::Stands(OPEN, 0)], &[Answer::Stands(FILLED, 2)]);
        let (outcomes, events) = run(&broker, &buying(&["SPY"], 2), patient()).await;
        assert_eq!(
            outcomes.iter().map(shares_filled).collect::<Vec<_>>(),
            [Some(2)]
        );
        assert_eq!(broker.calls(), ["submit", "order"]);
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled"
            ]
        );
    }

    /// The acknowledgement names the broker's id and the send's round trip on the monotonic clock, and each fill is
    /// journaled keyed to its order and handed back for its markout.
    #[tokio::test(start_paused = true)]
    async fn test_an_executed_order_journals_its_acknowledgement_and_each_fill() {
        let mut broker = Scripted::new(&[Answer::Stands(OPEN, 0)], &[Answer::Stands(FILLED, 2)]);
        broker.submit_takes = Duration::from_millis(250);
        let (outcomes, records) = run_journaled(&broker, &buying(&["SPY"], 2), patient()).await;
        let payload = |event: &str| {
            let record = records
                .iter()
                .find(|record| record.observation().event_type() == event)
                .unwrap();
            serde_json::to_value(record.observation()).unwrap()["payload"].clone()
        };
        let submitted = payload("order_submitted");
        let acknowledged = payload("order_acknowledged");
        assert_eq!(
            acknowledged["client_order_id"],
            submitted["client_order_id"]
        );
        assert_eq!(acknowledged["broker_order_id"], "broker-1");
        assert_eq!(acknowledged["acknowledgement"], "answered");
        let instant = |field: &str| {
            acknowledged[field]
                .as_str()
                .unwrap()
                .parse::<DateTime<Utc>>()
                .unwrap()
        };
        assert_eq!(acknowledged["round_trip_microseconds"], 250_000);
        assert_eq!(
            *broker.fills_asked.lock().unwrap(),
            [instant("sent_at") - TimeDelta::seconds(1)]
        );
        let filled = payload("order_filled");
        assert_eq!(filled["client_order_id"], submitted["client_order_id"]);
        assert_eq!(
            (filled["fill_id"].as_str(), filled["shares"].as_u64()),
            (Some("fill-1"), Some(2_000_000))
        );
        let OrderOutcome::Closed { executions, .. } = &outcomes[0] else {
            panic!("the order closed");
        };
        assert_eq!(executions.len(), 1);
        assert_eq!(executions[0].shares(), Shares::whole(2).unwrap());
    }

    /// Fills that never account for the execution, or never read, are journaled as unmatched after every read allowed.
    #[tokio::test(start_paused = true)]
    async fn test_fills_short_of_the_execution_are_journaled_unmatched() {
        let mut broker = Scripted::new(&[Answer::Stands(FILLED, 3)], &[]);
        broker.fills_short = 1;
        // Bounded, so a loop that never counts its reads fails here rather than hanging the suite.
        let (_, records) = tokio::time::timeout(
            Duration::from_secs(3_600),
            run_journaled(&broker, &buying(&["SPY"], 3), patient()),
        )
        .await
        .expect("the fill reads stop after their allowance");
        let events: Vec<&str> = records
            .iter()
            .map(|record| record.observation().event_type())
            .collect();
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled",
                "order_fills_unmatched"
            ]
        );
        let unmatched = last_payload(&records);
        assert_eq!(unmatched["executed"], 3_000_000);
        assert_eq!(
            unmatched["cause"],
            serde_json::json!({"short": {"read": 2_000_000, "reads": 3}})
        );
        assert_eq!(
            broker
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| **call == "fills")
                .count(),
            3
        );
        let mut failing = Scripted::new(&[Answer::Stands(FILLED, 3)], &[]);
        failing.fills_fail = true;
        let (_, records) = run_journaled(&failing, &buying(&["SPY"], 3), patient()).await;
        assert!(last_payload(&records)["cause"]["unread"].is_object());
    }

    /// A fill read before a later read fails is kept and journaled, with the execution unmatched for the failed read;
    /// fills are kept across reads by id, so two reads that each see part of the order match it whole.
    #[tokio::test(start_paused = true)]
    async fn test_fills_read_before_a_failed_read_are_kept() {
        let whole = |count: u64| count * 1_000_000;
        let broker = Scripted::new(&[Answer::Stands(FILLED, 3)], &[]);
        *broker.fill_reads.lock().unwrap() = VecDeque::from([
            FillRead::Fills(vec![("fill-1", whole(2))]),
            FillRead::Fails,
            FillRead::Fails,
        ]);
        let (outcomes, records) = run_journaled(&broker, &buying(&["SPY"], 3), patient()).await;
        let events: Vec<&str> = records
            .iter()
            .map(|record| record.observation().event_type())
            .collect();
        assert_eq!(
            events[3..],
            ["order_closed", "order_filled", "order_fills_unmatched"]
        );
        assert!(last_payload(&records)["cause"]["unread"].is_object());
        let OrderOutcome::Closed { executions, .. } = &outcomes[0] else {
            panic!("the order closed");
        };
        assert_eq!(executions.len(), 1);
        let pieced = Scripted::new(&[Answer::Stands(FILLED, 3)], &[]);
        *pieced.fill_reads.lock().unwrap() = VecDeque::from([
            FillRead::Fills(vec![("fill-1", whole(2))]),
            FillRead::Fills(vec![("fill-2", whole(1))]),
        ]);
        let (_, records) = run_journaled(&pieced, &buying(&["SPY"], 3), patient()).await;
        let events: Vec<&str> = records
            .iter()
            .map(|record| record.observation().event_type())
            .collect();
        assert_eq!(
            events[3..],
            ["order_closed", "order_filled", "order_filled"]
        );
    }

    /// A round trip counts whole microseconds and saturates past what a `u64` holds rather than wrapping.
    #[test]
    fn test_a_round_trip_saturates_in_microseconds() {
        assert_eq!(microseconds(Duration::from_nanos(250_000_999)), 250_000);
        assert_eq!(microseconds(Duration::MAX), u64::MAX);
    }

    /// Fills that sum past the execution are unmatched as over it, not short of it.
    #[tokio::test(start_paused = true)]
    async fn test_fills_over_the_execution_are_journaled_over() {
        let whole = |count: u64| count * 1_000_000;
        let broker = Scripted::new(&[Answer::Stands(FILLED, 3)], &[]);
        let over = FillRead::Fills(vec![("fill-1", whole(2)), ("fill-2", whole(2))]);
        *broker.fill_reads.lock().unwrap() = VecDeque::from(vec![over; 3]);
        let (_, records) = run_journaled(&broker, &buying(&["SPY"], 3), patient()).await;
        assert_eq!(
            last_payload(&records)["cause"],
            serde_json::json!({"over": {"read": 4_000_000, "reads": 3}})
        );
    }

    /// A wave's orders read the account's fills once between them, each order keeping only the fills under its own
    /// broker id.
    #[tokio::test(start_paused = true)]
    async fn test_a_wave_reads_the_accounts_fills_once() {
        let mut broker =
            Scripted::new(&[Answer::Stands(FILLED, 2), Answer::Stands(FILLED, 2)], &[]);
        broker.distinct = true;
        let (outcomes, records) =
            run_journaled(&broker, &buying(&["QQQ", "SPY"], 2), patient()).await;
        assert_eq!(broker.fills_asked.lock().unwrap().len(), 1);
        let filled: Vec<(String, u64)> = records
            .iter()
            .filter(|record| record.observation().event_type() == "order_filled")
            .map(|record| {
                let payload =
                    serde_json::to_value(record.observation()).unwrap()["payload"].clone();
                (
                    payload["fill_id"].as_str().unwrap().to_string(),
                    payload["shares"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            filled,
            [
                ("fill-broker-1".to_string(), 2_000_000),
                ("fill-broker-2".to_string(), 2_000_000)
            ]
        );
        assert_eq!(
            outcomes
                .iter()
                .map(|outcome| match outcome {
                    OrderOutcome::Closed { executions, .. } => executions.len(),
                    OrderOutcome::Guarded(_)
                    | OrderOutcome::Refused
                    | OrderOutcome::Unresolved { .. } => 0,
                })
                .collect::<Vec<_>>(),
            [1, 1]
        );
    }

    /// Fills whose shares sum past what a share count holds are unmatched for it, never a panic.
    #[tokio::test(start_paused = true)]
    async fn test_fills_summing_past_a_share_count_are_unmatched() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 3)], &[]);
        let overflowing = FillRead::Fills(vec![("fill-1", u64::MAX), ("fill-2", 1)]);
        *broker.fill_reads.lock().unwrap() = VecDeque::from(vec![overflowing; 3]);
        let (_, records) = run_journaled(&broker, &buying(&["SPY"], 3), patient()).await;
        assert_eq!(
            last_payload(&records)["cause"],
            serde_json::json!({"overflowed": {"fills": 2}})
        );
    }

    /// A target the book already holds reads no tradability, so nothing is journaled.
    #[tokio::test(start_paused = true)]
    async fn test_a_target_already_held_journals_nothing() {
        let broker = Scripted::new(&[], &[]);
        let (outcomes, events) = run(&broker, &buying(&[], 1), patient()).await;
        assert_eq!(outcomes, []);
        assert_eq!(events, Vec::<&str>::new());
    }

    /// A refusal is the broker's answer, so the other orders still go out; two buys go out together, each
    /// submission journaled before either answer.
    #[tokio::test(start_paused = true)]
    async fn test_a_refused_order_is_journaled_and_the_next_one_sent() {
        let broker = Scripted::new(&[Answer::Refused, Answer::Refused], &[]);
        let (outcomes, events) = run(&broker, &buying(&["AAPL", "SPY"], 1), patient()).await;
        assert_eq!(outcomes, [OrderOutcome::Refused, OrderOutcome::Refused]);
        assert_eq!(broker.calls(), ["submit", "submit"]);
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_submitted",
                "order_refused",
                "order_refused"
            ]
        );
    }

    /// The orders of one wave are followed at once, so two buys each taking ten seconds to answer close in ten; a
    /// sale goes first, in a wave of its own.
    #[tokio::test(start_paused = true)]
    async fn test_a_waves_orders_are_followed_at_once() {
        let mut broker = Scripted::new(&[Answer::Stands(FILLED, 1); 4], &[]);
        broker.submit_takes = Duration::from_secs(10);
        let started = Instant::now();
        let (outcomes, _) = run(&broker, &buying(&["AAPL", "SPY"], 1), patient()).await;
        assert_eq!(outcomes.len(), 2);
        assert_eq!(started.elapsed(), Duration::from_secs(10));
        let held = holding(0, &[("QQQ", 1_000_000)]);
        let started = Instant::now();
        let (outcomes, records) = run_from(&broker, &held, &buying(&["SPY"], 1), patient()).await;
        assert_eq!(outcomes.len(), 2);
        assert_eq!(started.elapsed(), Duration::from_secs(20));
        let sides: Vec<serde_json::Value> = records
            .iter()
            .filter(|record| record.observation().event_type() == "order_submitted")
            .map(|record| {
                serde_json::to_value(record.observation()).unwrap()["payload"]["side"].clone()
            })
            .collect();
        assert_eq!(sides, [serde_json::json!("sell"), serde_json::json!("buy")]);
    }

    /// A buy whose ask rounds to no limit on the broker's increment is held by the guard, never sent at the market.
    #[tokio::test(start_paused = true)]
    async fn test_a_buy_whose_touch_rounds_to_nothing_is_guarded() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1)], &[]);
        let quote = crate::common::market::record::Quote::new(
            Symbol::new("SPY").unwrap(),
            "2026-10-05T14:00:00Z".parse().unwrap(),
            Price::from_ticks(10).unwrap(),
            Price::from_ticks(50).unwrap(),
            Shares::whole(1).unwrap(),
            Shares::whole(1).unwrap(),
        )
        .unwrap();
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        execute(
            &broker,
            &mut journal,
            &mut OrderSequence::default(),
            &Book::default(),
            &buying(&["SPY"], 1),
            &BTreeMap::new(),
            &MarketState::of(MarketEvent::Quote(quote)),
            wide(),
            patient(),
        )
        .await
        .unwrap();
        let records = journal_records(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        assert!(broker.calls().is_empty(), "{:?}", broker.calls());
        assert_eq!(
            last_payload(&records),
            serde_json::json!({
                "symbol": "SPY",
                "side": "buy",
                "shares": 1_000_000,
                "cause": {"rounds_to_nothing": {"touch": 50}}
            })
        );
    }

    /// Each submission carries its own symbol's quote, and a leg adding exposure in a symbol with none is held with
    /// why and never sent, while a reducing leg with none still goes at the market.
    #[tokio::test(start_paused = true)]
    async fn test_each_submission_carries_its_own_symbols_quote_and_an_unquoted_increase_is_held() {
        let broker = Scripted::new(&[Answer::Refused, Answer::Refused], &[]);
        let quote = crate::common::market::record::Quote::new(
            Symbol::new("SPY").unwrap(),
            "2026-10-05T14:00:00Z".parse().unwrap(),
            Price::from_ticks(670_000_000).unwrap(),
            Price::from_ticks(670_010_000).unwrap(),
            Shares::whole(1).unwrap(),
            Shares::whole(1).unwrap(),
        )
        .unwrap();
        let lost = "2026-10-05T14:01:00Z".parse().unwrap();
        let quotes = |symbol: &Symbol| match symbol.as_str() {
            "SPY" => MarketState::of(MarketEvent::Quote(quote.clone())).decision_quote(symbol),
            _ => DecisionQuote::Unquoted {
                cause: QuoteAbsence::StreamLost { since: lost },
            },
        };
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let outcomes = execute(
            &broker,
            &mut journal,
            &mut OrderSequence::default(),
            &holding(0, &[("QQQ", 1_000_000)]),
            &buying(&["AAPL", "SPY"], 1),
            &BTreeMap::new(),
            &Each(quotes),
            wide(),
            patient(),
        )
        .await
        .unwrap();
        let unquoted = DecisionQuote::Unquoted {
            cause: QuoteAbsence::StreamLost { since: lost },
        };
        assert_eq!(
            outcomes,
            [
                OrderOutcome::Refused,
                OrderOutcome::Guarded(GuardCause::Unquoted { quote: unquoted }),
                OrderOutcome::Refused
            ]
        );
        assert_eq!(broker.calls(), ["submit", "submit"]);
        let journaled: Vec<_> = journal_records(&directory)
            .iter()
            .map(|record| serde_json::to_value(record.observation()).unwrap())
            .filter(|read| {
                ["order_submitted", "order_guarded"].contains(&read["event_type"].as_str().unwrap())
            })
            .map(|read| {
                (
                    read["event_type"].clone(),
                    read["payload"]["symbol"].clone(),
                    read["payload"]["quote"].clone(),
                    read["payload"]["pricing"].clone(),
                    read["payload"]["cause"].clone(),
                )
            })
            .collect();
        let null = serde_json::Value::Null;
        let lost_quote = serde_json::json!({"unquoted": {"cause": {"stream_lost": {"since": "2026-10-05T14:01:00Z"}}}});
        assert_eq!(
            journaled,
            [
                (
                    serde_json::json!("order_submitted"),
                    serde_json::json!("QQQ"),
                    lost_quote.clone(),
                    serde_json::json!({"market": "reducing"}),
                    null.clone()
                ),
                (
                    serde_json::json!("order_guarded"),
                    serde_json::json!("AAPL"),
                    null.clone(),
                    null.clone(),
                    serde_json::json!({"unquoted": {"quote": lost_quote}})
                ),
                (
                    serde_json::json!("order_submitted"),
                    serde_json::json!("SPY"),
                    serde_json::json!({"quoted": {
                        "quoted_at": "2026-10-05T14:00:00Z",
                        "bid": 670_000_000,
                        "ask": 670_010_000,
                        "bid_size": 1_000_000,
                        "ask_size": 1_000_000
                    }}),
                    serde_json::json!({"limit": 670_010_000}),
                    null
                ),
            ]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Each symbol's quote as `quote` gives it.
    struct Each<F>(F);

    impl<F: Fn(&Symbol) -> DecisionQuote> DecisionQuotes for Each<F> {
        fn decision_quote(&self, symbol: &Symbol) -> DecisionQuote {
            (self.0)(symbol)
        }

        fn entry_spread(&self, _: &Symbol) -> EntrySpread {
            EntrySpread::Unpriced
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_an_unanswered_submission_is_read_back_rather_than_resent() {
        let broker = Scripted::new(&[Answer::Unanswered], &[Answer::Stands(FILLED, 1)]);
        let (outcomes, events) = run(&broker, &buying(&["SPY"], 1), patient()).await;
        assert_eq!(
            outcomes.iter().map(shares_filled).collect::<Vec<_>>(),
            [Some(1)]
        );
        assert_eq!(broker.calls(), ["submit", "order"]);
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled"
            ]
        );
        let (_, records) = run_journaled(
            &Scripted::new(&[Answer::Unanswered], &[Answer::Stands(FILLED, 1)]),
            &buying(&["SPY"], 1),
            patient(),
        )
        .await;
        let acknowledged =
            serde_json::to_value(records[2].observation()).unwrap()["payload"].clone();
        assert_eq!(acknowledged["acknowledgement"], "read_back");
    }

    /// An order that may be working and cannot be found stops the run, so no order of a later wave overlaps it.
    #[tokio::test(start_paused = true)]
    async fn test_an_unanswered_submission_that_cannot_be_read_stops_the_run() {
        let broker = Scripted::new(
            &[Answer::Unanswered, Answer::Unanswered],
            &[Answer::Unreadable],
        );
        let held = holding(0, &[("AAPL", 1_000_000)]);
        let (outcomes, records) = run_from(&broker, &held, &buying(&["SPY"], 1), patient()).await;
        let [
            OrderOutcome::Unresolved {
                client_order_id,
                executed: None,
            },
        ] = outcomes.as_slice()
        else {
            panic!("expected one unresolved order without an execution: {outcomes:?}");
        };
        assert_eq!(
            last_payload(&records)["client_order_id"],
            serde_json::json!(client_order_id)
        );
        assert_eq!(broker.calls(), ["submit", "order"]);
        assert_eq!(
            records
                .iter()
                .map(|record| record.observation().event_type())
                .collect::<Vec<_>>(),
            ["tradability_read", "order_submitted", "order_unresolved"]
        );
        assert_eq!(
            last_payload(&records)["cause"],
            serde_json::json!({"submitted_then_unreadable": {"failure": {"malformed": {"field": "status", "raw": ""}}}})
        );
    }

    /// Reads at one, two and three seconds, then a cancel, and the part executed before the cancel took is the fill.
    #[tokio::test(start_paused = true)]
    async fn test_an_order_past_its_patience_is_canceled_and_keeps_its_partial_fill() {
        let broker = Scripted::new(
            &[Answer::Stands(OPEN, 0)],
            &[
                Answer::Stands(OPEN, 0),
                Answer::Stands(OPEN, 1),
                Answer::Stands(OPEN, 1),
                Answer::Stands(CANCELED, 1),
            ],
        );
        let patience = patience((1_000, 3_000));
        let (outcomes, events) = run(&broker, &buying(&["SPY"], 2), patience).await;
        assert_eq!(
            outcomes.iter().map(shares_filled).collect::<Vec<_>>(),
            [Some(1)]
        );
        assert_eq!(
            broker.calls(),
            ["submit", "order", "order", "order", "cancel", "order"]
        );
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled"
            ]
        );
    }

    /// Patience runs from before the submit, so a submit that takes two of three seconds leaves one read before the cancel.
    #[tokio::test(start_paused = true)]
    async fn test_patience_counts_the_time_the_submit_took() {
        let mut broker = Scripted::new(
            &[Answer::Stands(OPEN, 0)],
            &[Answer::Stands(OPEN, 0), Answer::Stands(CANCELED, 0)],
        );
        broker.submit_takes = Duration::from_secs(2);
        let patience = patience((1_000, 3_000));
        let (outcomes, _) = run(&broker, &buying(&["SPY"], 1), patience).await;
        assert!(matches!(
            outcomes[..],
            [OrderOutcome::Closed { fill: None, .. }]
        ));
        assert_eq!(broker.calls(), ["submit", "order", "cancel", "order"]);
    }

    /// A window that is not a whole number of polls is cut short: reads at twenty and thirty seconds, the cancel at
    /// thirty, and a full poll before the read after it.
    #[tokio::test(start_paused = true)]
    async fn test_an_order_is_canceled_when_its_window_ends_between_polls() {
        let broker = Scripted::new(
            &[Answer::Stands(OPEN, 0)],
            &[
                Answer::Stands(OPEN, 0),
                Answer::Stands(OPEN, 0),
                Answer::Stands(CANCELED, 0),
            ],
        );
        let started = Instant::now();
        let patience = patience((20_000, 30_000));
        let (outcomes, _) = run(&broker, &buying(&["SPY"], 1), patience).await;
        assert!(matches!(
            outcomes[..],
            [OrderOutcome::Closed { fill: None, .. }]
        ));
        assert_eq!(
            broker.calls(),
            ["submit", "order", "order", "cancel", "order"]
        );
        let cancels = broker.cancels.lock().unwrap();
        assert_eq!(
            cancels
                .iter()
                .map(|cancel| cancel.duration_since(started))
                .collect::<Vec<_>>(),
            [Duration::from_secs(30)]
        );
        assert_eq!(started.elapsed(), Duration::from_secs(50));
    }

    /// A report the order's state refuses, here an execution that shrank, spends its patience like a failed read.
    #[tokio::test(start_paused = true)]
    async fn test_a_refused_report_cancels_the_order_before_its_patience_runs_out() {
        let broker = Scripted::new(
            &[Answer::Stands(OPEN, 1)],
            &[Answer::Stands(OPEN, 0), Answer::Stands(CANCELED, 1)],
        );
        let (outcomes, _) = run(&broker, &buying(&["SPY"], 2), patient()).await;
        assert_eq!(
            outcomes.iter().map(shares_filled).collect::<Vec<_>>(),
            [Some(1)]
        );
        assert_eq!(broker.calls(), ["submit", "order", "cancel", "order"]);
    }

    /// A cancel whose answer is lost may still have landed, and the order may have filled, so it is read back.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_cancel_is_followed_by_a_read() {
        let mut broker = Scripted::new(&[Answer::Stands(OPEN, 0)], &[Answer::Stands(FILLED, 1)]);
        broker.cancel_fails = true;
        broker.submit_takes = Duration::from_secs(1);
        let patience = patience((1_000, 1_000));
        let (outcomes, _) = run(&broker, &buying(&["SPY"], 1), patience).await;
        assert_eq!(
            outcomes.iter().map(shares_filled).collect::<Vec<_>>(),
            [Some(1)]
        );
        assert_eq!(broker.calls(), ["submit", "cancel", "order"]);
    }

    /// A failed read spends the order's patience at once: it is canceled and read back, not abandoned working.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_read_cancels_the_order_before_its_patience_runs_out() {
        let broker = Scripted::new(
            &[Answer::Stands(OPEN, 0)],
            &[Answer::Unreadable, Answer::Stands(CANCELED, 0)],
        );
        let (outcomes, events) = run(&broker, &buying(&["SPY"], 1), patient()).await;
        assert!(matches!(
            outcomes[..],
            [OrderOutcome::Closed { fill: None, .. }]
        ));
        assert_eq!(broker.calls(), ["submit", "order", "cancel", "order"]);
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed"
            ]
        );
    }

    /// An order that never closes is canceled once, read twenty times, left unresolved with what it executed, and
    /// stops the run before the next wave.
    #[tokio::test(start_paused = true)]
    async fn test_an_order_that_never_closes_is_unresolved_and_stops_the_run() {
        let mut broker = Scripted::new(&[Answer::Stands(OPEN, 1)], &[Answer::Stands(OPEN, 1)]);
        broker.submit_takes = Duration::from_secs(1);
        let patience = patience((1_000, 1_000));
        let held = holding(0, &[("AAPL", 2_000_000)]);
        let (outcomes, records) = run_from(&broker, &held, &buying(&["SPY"], 2), patience).await;
        assert!(matches!(
            outcomes.as_slice(),
            [OrderOutcome::Unresolved { executed: Some(execution), .. }] if execution.shares() == Shares::whole(1).unwrap()
        ));
        let calls = broker.calls();
        assert_eq!(
            ["submit", "cancel", "order"]
                .map(|call| calls.iter().filter(|made| **made == call).count()),
            [1, 1, 20]
        );
        assert_eq!(
            records
                .iter()
                .map(|record| record.observation().event_type())
                .collect::<Vec<_>>(),
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_unresolved"
            ]
        );
        assert_eq!(
            last_payload(&records)["cause"],
            serde_json::json!({"open_past_cancel": {"reads": 20, "last": null}})
        );
    }

    /// An order left open past a cancel that failed is journaled with that failure as its last trouble.
    #[tokio::test(start_paused = true)]
    async fn test_an_unresolved_order_journals_its_last_trouble() {
        let mut broker = Scripted::new(&[Answer::Stands(OPEN, 0)], &[Answer::Stands(OPEN, 0)]);
        broker.cancel_fails = true;
        broker.submit_takes = Duration::from_secs(1);
        let patience = patience((1_000, 1_000));
        let (outcomes, records) = run_journaled(&broker, &buying(&["SPY"], 1), patience).await;
        assert!(matches!(
            outcomes.as_slice(),
            [OrderOutcome::Unresolved { executed: None, .. }]
        ));
        assert_eq!(
            last_payload(&records)["cause"],
            serde_json::json!({"open_past_cancel": {"reads": 20, "last": {"cancel_failed": {"exhausted": {"attempts": 3, "last": "status 503"}}}}})
        );
    }

    /// The guard's holds are journaled before any order goes out, and only the vouched-for order is sent.
    #[tokio::test(start_paused = true)]
    async fn test_a_guarded_order_is_journaled_and_never_sent() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1)], &[]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let mut broker = broker;
        broker.readings = Some(BTreeMap::from([
            (Symbol::new("AAPL").unwrap(), Tradability::Untradable),
            (Symbol::new("SPY").unwrap(), Tradability::Fractionable),
        ]));
        let mut sequence = OrderSequence::default();
        let outcomes = execute(
            &broker,
            &mut journal,
            &mut sequence,
            &Book::default(),
            &buying(&["AAPL", "SPY"], 1),
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap();
        assert_eq!(outcomes.len(), 2);
        assert_eq!(outcomes[0], OrderOutcome::Guarded(GuardCause::Untradable));
        assert_eq!(shares_filled(&outcomes[1]), Some(1));
        assert_eq!(broker.calls(), ["submit"]);
        assert_eq!(
            sequence.draw(journal.run_id()),
            ClientOrderId::new(journal.run_id(), 1)
        );
        assert_eq!(
            journaled(&directory),
            [
                "tradability_read",
                "order_guarded",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled"
            ]
        );
        let read = serde_json::to_value(journal_records(&directory)[0].observation()).unwrap();
        assert_eq!(
            read["payload"],
            serde_json::json!({
                "readings": {"AAPL": "untradable", "SPY": "fractionable"},
                "read_at": {"AAPL": "1970-01-01T00:00:00Z", "SPY": "1970-01-01T00:00:00Z"},
            })
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A tradability read that fails vouches for nothing, so every order is held as unread and none is sent.
    #[tokio::test(start_paused = true)]
    async fn test_a_failed_tradability_read_holds_every_order() {
        let mut broker = Scripted::new(&[], &[]);
        broker.tradability_fails = true;
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let mut sequence = OrderSequence::default();
        let outcomes = execute(
            &broker,
            &mut journal,
            &mut sequence,
            &Book::default(),
            &buying(&["AAPL", "SPY"], 1),
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap();
        assert_eq!(
            outcomes,
            [
                OrderOutcome::Guarded(GuardCause::Unread),
                OrderOutcome::Guarded(GuardCause::Unread)
            ]
        );
        assert_eq!(broker.calls(), Vec::<&str>::new());
        assert_eq!(
            journaled(&directory),
            ["tradability_unread", "order_guarded", "order_guarded"]
        );
        let unread = serde_json::to_value(journal_records(&directory)[0].observation()).unwrap();
        assert_eq!(
            unread["payload"]["cause"],
            serde_json::json!({"exhausted": {"attempts": 3, "last": "timed out"}})
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    fn holding(cash: i128, positions: &[(&str, i128)]) -> Book {
        Book::reported(
            Cash::from_units(cash),
            positions
                .iter()
                .map(|(raw, units)| (Symbol::new(raw).unwrap(), Position::from_units(*units))),
        )
    }

    /// Books that agree are journaled as reconciled and nothing is sent.
    #[tokio::test(start_paused = true)]
    async fn test_agreeing_books_are_journaled_and_left_alone() {
        let broker = Scripted::new(&[], &[]);
        let book = holding(1_000, &[("SPY", 1_000_000)]);
        *broker.books.lock().unwrap() = VecDeque::from([book.clone()]);
        let (reconciliation, events) = reconciling(&broker, &book).await;
        let Reconciliation::Agreed { book: agreed } = reconciliation else {
            panic!("expected the books to agree: {reconciliation:?}");
        };
        assert_eq!(agreed, book);
        assert_eq!(broker.calls(), ["book"]);
        assert_eq!(events, ["book_reconciled"]);
    }

    /// The broker holds AAPL the journal never bought, a QQQ short where it expected a long, more SPY than it expected
    /// and more DIA short: AAPL is sold, QQQ bought back, SPY and DIA kept at the broker's count, and the book returned
    /// is the broker's after the close.
    #[tokio::test(start_paused = true)]
    async fn test_a_divergence_closes_what_the_journal_did_not_expect() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1), Answer::Stands(FILLED, 1)], &[]);
        let expected = holding(
            1_000,
            &[("DIA", -2_000_000), ("QQQ", 1_000_000), ("SPY", 1_000_000)],
        );
        let reported = holding(
            1_000,
            &[
                ("AAPL", 1_000_000),
                ("DIA", -3_000_000),
                ("QQQ", -1_000_000),
                ("SPY", 2_000_000),
            ],
        );
        let after = holding(1_100, &[("DIA", -3_000_000), ("SPY", 2_000_000)]);
        *broker.books.lock().unwrap() = VecDeque::from([reported, after.clone()]);
        let (reconciliation, events) = reconciling(&broker, &expected).await;
        let Reconciliation::Diverged {
            reading,
            closing,
            book,
        } = reconciliation
        else {
            panic!("expected the books to diverge: {reconciliation:?}");
        };
        assert!(!reading.agrees());
        let gaps: Vec<&str> = reading
            .gaps()
            .iter()
            .map(|gap| gap.symbol().as_str())
            .collect();
        assert_eq!(gaps, ["AAPL", "DIA", "QQQ", "SPY"]);
        let closed: Vec<(&str, Side, u64)> = closing
            .iter()
            .filter_map(|outcome| match outcome {
                OrderOutcome::Closed {
                    fill: Some(fill), ..
                } => Some((fill.symbol().as_str(), fill.side(), fill.shares().units())),
                OrderOutcome::Closed { fill: None, .. }
                | OrderOutcome::Guarded(_)
                | OrderOutcome::Refused
                | OrderOutcome::Unresolved { .. } => None,
            })
            .collect();
        assert_eq!(
            closed,
            [
                ("AAPL", Side::Sell, 1_000_000),
                ("QQQ", Side::Buy, 1_000_000)
            ]
        );
        assert_eq!(book, after);
        assert_eq!(broker.calls(), ["book", "submit", "submit", "book"]);
        assert_eq!(
            events,
            [
                "book_reconciled",
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled"
            ]
        );
    }

    /// Runs `execute` from `book` to 2 SPY short against `broker`, which reads SPY easy to borrow, returning its
    /// outcomes and the event types journaled.
    async fn shorting(
        broker: &mut Scripted,
        book: &Book,
    ) -> (Vec<OrderOutcome>, Vec<&'static str>) {
        broker.borrow = BTreeMap::from([(Symbol::new("SPY").unwrap(), Shortability::EasyToBorrow)]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let target = Target::new(BTreeMap::from([(
            Symbol::new("SPY").unwrap(),
            Holding::short(Shares::whole(2).unwrap()).unwrap(),
        )]));
        let outcomes = execute(
            &*broker,
            &mut journal,
            &mut OrderSequence::default(),
            book,
            &target,
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap();
        let events = journaled(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        (outcomes, events)
    }

    /// From 3 SPY long to 2 short, the close of 3 fills whole and then the open of 2 goes out.
    #[tokio::test(start_paused = true)]
    async fn test_a_target_across_zero_closes_then_opens() {
        let mut broker =
            Scripted::new(&[Answer::Stands(FILLED, 3), Answer::Stands(FILLED, 2)], &[]);
        let (outcomes, events) = shorting(&mut broker, &holding(0, &[("SPY", 3_000_000)])).await;
        let fills: Vec<Option<u64>> = outcomes.iter().map(shares_filled).collect();
        assert_eq!(fills, [Some(3), Some(2)]);
        assert_eq!(broker.calls(), ["submit", "submit"]);
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled"
            ]
        );
    }

    /// From 3 SPY long to 2 short, a close canceled after filling 1 holds the open as unclosed, so no order crosses
    /// zero.
    #[tokio::test(start_paused = true)]
    async fn test_an_open_after_a_close_that_fell_short_is_held() {
        let mut broker = Scripted::new(&[Answer::Stands(CANCELED, 1)], &[]);
        let (outcomes, events) = shorting(&mut broker, &holding(0, &[("SPY", 3_000_000)])).await;
        assert_eq!(shares_filled(&outcomes[0]), Some(1));
        assert_eq!(outcomes[1..], [OrderOutcome::Guarded(GuardCause::Unclosed)]);
        assert_eq!(broker.calls(), ["submit"]);
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled",
                "order_guarded"
            ]
        );
    }

    async fn reconciling(
        broker: &Scripted,
        expected: &Book,
    ) -> (Reconciliation, Vec<&'static str>) {
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let mut sequence = OrderSequence::default();
        let reconciliation = reconcile_and_close(
            broker,
            &mut journal,
            &mut sequence,
            expected,
            Allowance::NONE,
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap();
        let events = journaled(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        (reconciliation, events)
    }

    /// Flattens against `broker` reporting `books` in turn, the last repeating, polling every second with the first close
    /// request given ten seconds and the whole `left` seconds, returning the record, the calls, the time taken and each
    /// attempt journaled as its payload and its seconds after the start.
    async fn flattening(
        mut broker: Scripted,
        books: Vec<Book>,
        left: u64,
    ) -> (
        BookFlattened,
        Vec<&'static str>,
        Duration,
        Vec<(serde_json::Value, i64)>,
    ) {
        broker.books = Mutex::new(books.into());
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let (started, origin) = (Instant::now(), Utc::now());
        let clock = || origin + chrono::TimeDelta::from_std(started.elapsed()).unwrap();
        let flattened = flatten(
            &broker,
            &mut journal,
            &clock,
            FlattenCause::ClosingBackstop,
            patience((1_000, 10_000)),
            Duration::from_secs(left),
        )
        .await;
        let elapsed = started.elapsed();
        let attempts = journal_records(&directory)
            .iter()
            .map(|record| {
                (
                    serde_json::to_value(record.observation()).unwrap(),
                    (record.timestamp() - origin).num_seconds(),
                )
            })
            .collect();
        std::fs::remove_dir_all(&directory).unwrap();
        (flattened, broker.calls(), elapsed, attempts)
    }

    /// The journal line of one attempt: its request count and what the broker held once the request had its window.
    fn attempt(closes: u32, reading: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "event_type": "book_flattened",
            "payload": {"cause": "closing_backstop", "closes": closes, "reading": reading},
        })
    }

    /// A book already flat is still asked closed once, since the request cancels whatever order is left open.
    #[tokio::test(start_paused = true)]
    async fn test_a_flat_book_is_still_asked_closed_for_its_open_orders() {
        let (flattened, calls, _, attempts) =
            flattening(Scripted::new(&[], &[]), vec![holding(1, &[])], 120).await;
        assert_eq!(
            flattened,
            BookFlattened::new(
                FlattenCause::ClosingBackstop,
                NonZeroU32::MIN,
                FlatReading::Flat
            )
        );
        assert_eq!(calls, ["close_all", "book"]);
        assert_eq!(attempts, [(attempt(1, serde_json::json!("flat")), 0)]);
    }

    /// A held book is asked closed once and read each poll until it reads flat.
    #[tokio::test(start_paused = true)]
    async fn test_a_held_book_is_closed_and_read_until_flat() {
        let books = vec![
            holding(1, &[("SPY", 1_000_000)]),
            holding(1, &[("SPY", 1_000_000)]),
            holding(2, &[]),
        ];
        let (flattened, calls, _, attempts) = flattening(Scripted::new(&[], &[]), books, 120).await;
        assert_eq!(
            flattened,
            BookFlattened::new(
                FlattenCause::ClosingBackstop,
                NonZeroU32::MIN,
                FlatReading::Flat
            )
        );
        assert_eq!(calls, ["close_all", "book", "book", "book"]);
        assert_eq!(attempts, [(attempt(1, serde_json::json!("flat")), 2)]);
    }

    /// A book that never reads flat is asked closed again each time a request's window passes, each window twice the
    /// last up to eight open windows, until the time left has passed, and every attempt is journaled.
    #[tokio::test(start_paused = true)]
    async fn test_a_book_that_stays_held_is_asked_closed_until_its_time_passes() {
        let books = vec![holding(1, &[("SPY", 1_000_000), ("QQQ", -1_000_000)])];
        let (flattened, calls, elapsed, attempts) =
            flattening(Scripted::new(&[], &[]), books, 320).await;
        let held = FlatReading::Held { positions: 2 };
        assert_eq!(
            flattened,
            BookFlattened::new(
                FlattenCause::ClosingBackstop,
                NonZeroU32::new(7).unwrap(),
                held
            )
        );
        assert_eq!(calls.iter().filter(|call| **call == "close_all").count(), 7);
        assert_eq!(elapsed, Duration::from_secs(320));
        let held = serde_json::json!({"held": {"positions": 2}});
        let ends: Vec<_> = attempts.iter().map(|(_, seconds)| *seconds).collect();
        assert_eq!(ends, [10, 30, 70, 150, 230, 310, 320]);
        let lines: Vec<_> = attempts.into_iter().map(|(line, _)| line).collect();
        let expected: Vec<_> = (1..=7)
            .map(|closes| attempt(closes, held.clone()))
            .collect();
        assert_eq!(lines, expected);
    }

    /// Flattening stops once the time left has passed, whatever window its last request had left.
    #[tokio::test(start_paused = true)]
    async fn test_flattening_stops_once_its_time_has_passed() {
        let books = vec![holding(1, &[("SPY", 1_000_000)])];
        let (flattened, calls, elapsed, _) = flattening(Scripted::new(&[], &[]), books, 5).await;
        assert_eq!(
            flattened,
            BookFlattened::new(
                FlattenCause::ClosingBackstop,
                NonZeroU32::MIN,
                FlatReading::Held { positions: 1 }
            )
        );
        assert_eq!(calls.iter().filter(|call| **call == "close_all").count(), 1);
        assert_eq!(elapsed, Duration::from_secs(5));
    }

    /// A book still held while an order is open, or while open orders cannot be listed, is never asked closed again,
    /// since a resend would cancel a close still working and size a new one against it; it is read until its time.
    #[tokio::test(start_paused = true)]
    async fn test_a_held_book_is_not_asked_closed_again_while_an_order_may_be_open() {
        for orders_open in [Some(true), None] {
            let mut broker = Scripted::new(&[], &[]);
            broker.orders_open = orders_open;
            let books = vec![holding(1, &[("SPY", 1_000_000)])];
            let (flattened, calls, elapsed, attempts) = flattening(broker, books, 320).await;
            assert_eq!(
                flattened,
                BookFlattened::new(
                    FlattenCause::ClosingBackstop,
                    NonZeroU32::MIN,
                    FlatReading::Held { positions: 1 }
                )
            );
            assert_eq!(calls.iter().filter(|call| **call == "close_all").count(), 1);
            assert_eq!(
                calls
                    .iter()
                    .filter(|call| **call == "any_order_open")
                    .count(),
                6
            );
            assert_eq!(elapsed, Duration::from_secs(320));
            assert_eq!(attempts.len(), 7);
        }
    }

    /// A book read that never answers in time neither keeps the close request from being sent first nor holds
    /// flattening past its time.
    #[tokio::test(start_paused = true)]
    async fn test_a_stalled_book_read_neither_skips_the_close_nor_outlasts_the_time() {
        let mut broker = Scripted::new(&[], &[]);
        broker.book_takes = Duration::from_secs(3_600);
        let books = vec![holding(1, &[("SPY", 1_000_000)])];
        let (flattened, calls, elapsed, _) = flattening(broker, books, 120).await;
        assert_eq!(
            flattened,
            BookFlattened::new(
                FlattenCause::ClosingBackstop,
                NonZeroU32::MIN,
                FlatReading::Unread(BrokerFailure::Unanswered {
                    cause: "no answer before the close".to_string()
                })
            )
        );
        assert_eq!(calls, ["close_all", "book"]);
        assert_eq!(elapsed, Duration::from_secs(120));
    }

    /// The cache keeps only tradability, so the account's fills read through it as the broker reports them.
    #[tokio::test(start_paused = true)]
    async fn test_fills_read_through_the_tradability_cache() {
        let broker = Scripted::new(&[], &[]);
        *broker.executed.lock().unwrap() = 2;
        let cached = CachedTradability::new(broker);
        let after: DateTime<Utc> = "2026-10-06T13:59:59Z".parse().unwrap();
        let fills = cached.fills_after(after).await.unwrap();
        assert_eq!(
            fills
                .iter()
                .map(|fill| (fill.id().clone(), fill.fill().shares()))
                .collect::<Vec<_>>(),
            [(
                crate::common::order::FillId::new("fill-1".to_string()),
                Shares::whole(2).unwrap()
            )]
        );
        assert_eq!(*cached.broker.fills_asked.lock().unwrap(), [after]);
    }

    /// Each symbol is read once and keeps the time it was read: a second ask reads nothing, an ask adding a name reads
    /// only that name, and a failed read keeps nothing, so the next ask reads its names again.
    #[tokio::test(start_paused = true)]
    async fn test_tradability_is_read_once_per_symbol() {
        let (spy, qqq, iwm) = (
            Symbol::new("SPY").unwrap(),
            Symbol::new("QQQ").unwrap(),
            Symbol::new("IWM").unwrap(),
        );
        let mut cached = CachedTradability::new(Scripted::new(&[], &[]));
        cached
            .tradability(std::slice::from_ref(&spy))
            .await
            .unwrap();
        cached
            .tradability(std::slice::from_ref(&spy))
            .await
            .unwrap();
        let read = cached
            .tradability(&[spy.clone(), qqq.clone()])
            .await
            .unwrap();
        let epoch = DateTime::UNIX_EPOCH;
        let read_at = |seconds: i64, symbol: &Symbol| {
            TradabilityRead::new(
                BTreeMap::from([(symbol.clone(), Tradability::Fractionable)]),
                BTreeMap::new(),
            )
            .stamped(epoch + chrono::TimeDelta::seconds(seconds))
        };
        assert_eq!(read, read_at(0, &spy).combine(read_at(1, &qqq)));
        cached.broker.tradability_fails = true;
        assert!(
            cached
                .tradability(std::slice::from_ref(&iwm))
                .await
                .is_err()
        );
        cached.broker.tradability_fails = false;
        cached
            .tradability(std::slice::from_ref(&iwm))
            .await
            .unwrap();
        assert_eq!(
            *cached.broker.tradability_asked.lock().unwrap(),
            [vec![spy], vec![qqq], vec![iwm.clone()], vec![iwm]]
        );
    }

    /// A journal refusing the first close of a wave still hands back every order the wave followed, so each fill
    /// reaches the book before the halt.
    #[tokio::test(start_paused = true)]
    async fn test_a_journal_refusing_a_waves_close_keeps_every_outcome_of_the_wave() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1); 2], &[]);
        let target = buying(&["AAPL", "SPY"], 1);
        let (_, records) = run_journaled(&broker, &target, patient()).await;
        let first_close = records
            .iter()
            .rposition(|record| record.observation().event_type() == "order_submitted")
            .unwrap()
            + 1;
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1); 2], &[]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        journal.refuse_from(u64::try_from(first_close).unwrap() + 1);
        let mut sequence = OrderSequence::default();
        let halted = execute(
            &broker,
            &mut journal,
            &mut sequence,
            &Book::default(),
            &target,
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap_err();
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(halted.outcomes.len(), 2);
        assert!(
            halted
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome, OrderOutcome::Closed { fill: Some(_), .. }))
        );
    }

    /// A journal refusing the second submission of a wave still follows the first, already journaled, so no
    /// write-ahead record is left without its order, and hands its outcome back.
    #[tokio::test(start_paused = true)]
    async fn test_a_journal_refusing_a_submission_follows_the_waves_journaled_ones() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1); 2], &[]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        // The tradability read is the first record and the first submission the second.
        journal.refuse_from(3);
        let halted = execute(
            &broker,
            &mut journal,
            &mut OrderSequence::default(),
            &Book::default(),
            &buying(&["AAPL", "SPY"], 1),
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap_err();
        let events = journaled(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(events, ["tradability_read", "order_submitted"]);
        assert_eq!(broker.calls(), ["submit"]);
        let fills: Vec<Option<u64>> = halted.outcomes.iter().map(shares_filled).collect();
        assert_eq!(fills, [Some(1)]);
    }

    /// Every reducing leg goes before any increasing one: from 2 QQQ short and 1 AAPL long to 2 SPY short, the AAPL
    /// sale and the QQQ cover go out before the SPY short.
    #[test]
    fn test_reducing_legs_go_before_increasing_ones() {
        let book = holding(0, &[("QQQ", -2_000_000), ("AAPL", 1_000_000)]);
        let target = Target::new(BTreeMap::from([(
            Symbol::new("SPY").unwrap(),
            Holding::short(Shares::whole(2).unwrap()).unwrap(),
        )]));
        let orders = orders(&book, &target);
        let waves: Vec<Vec<(String, Side, Leg)>> = waves(&orders)
            .iter()
            .map(|wave| {
                wave.iter()
                    .map(|order| (order.symbol().to_string(), order.side(), order.leg()))
                    .collect()
            })
            .collect();
        assert_eq!(
            waves,
            [
                vec![("AAPL".to_string(), Side::Sell, Leg::Reducing)],
                vec![("QQQ".to_string(), Side::Buy, Leg::Reducing)],
                vec![("SPY".to_string(), Side::Sell, Leg::Increasing)],
            ]
        );
    }

    /// A wave dropped while an order is still open, as the backstop drops it, leaves that order's acknowledgement
    /// journaled, so its fills, read later, are known to be this run's.
    #[tokio::test(start_paused = true)]
    async fn test_an_acknowledgement_is_journaled_before_the_wave_ends() {
        let broker = Scripted::new(&[Answer::Stands(OPEN, 0)], &[Answer::Stands(OPEN, 0)]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let dropped = tokio::time::timeout(
            Duration::from_secs(5),
            execute(
                &broker,
                &mut journal,
                &mut OrderSequence::default(),
                &Book::default(),
                &buying(&["SPY"], 1),
                &BTreeMap::new(),
                &Quoted,
                wide(),
                patient(),
            ),
        )
        .await;
        assert!(dropped.is_err());
        assert_eq!(
            journaled(&directory),
            ["tradability_read", "order_submitted", "order_acknowledged"]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A journal refusing one acknowledgement still journals the wave's other acknowledgement and every order's close
    /// and fill, since the journal reopens on the next write, and hands back the refusal so the run halts.
    #[tokio::test(start_paused = true)]
    async fn test_a_refused_acknowledgement_leaves_the_waves_other_records_journaled() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1); 2], &[]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        // The tradability read and two submissions are the first three records; the first acknowledgement is refused.
        journal.refuse_only(4);
        let halted = execute(
            &broker,
            &mut journal,
            &mut OrderSequence::default(),
            &Book::default(),
            &buying(&["AAPL", "SPY"], 1),
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap_err();
        let events = journaled(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(
            events,
            [
                "tradability_read",
                "order_submitted",
                "order_submitted",
                "order_acknowledged",
                "order_closed",
                "order_filled",
                "order_closed",
                "order_filled"
            ]
        );
        assert_eq!(halted.outcomes.len(), 2);
    }

    /// A journal refusing an acknowledgement still hands back every outcome of the wave before the halt.
    #[tokio::test(start_paused = true)]
    async fn test_a_journal_refusing_an_acknowledgement_keeps_every_outcome_of_the_wave() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1); 2], &[]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        // The tradability read and two submissions are the first three records; the first acknowledgement is refused.
        journal.refuse_from(4);
        let halted = execute(
            &broker,
            &mut journal,
            &mut OrderSequence::default(),
            &Book::default(),
            &buying(&["AAPL", "SPY"], 1),
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap_err();
        let events = journaled(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(
            events,
            ["tradability_read", "order_submitted", "order_submitted"]
        );
        assert_eq!(halted.outcomes.len(), 2);
        assert!(
            halted
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome, OrderOutcome::Closed { fill: Some(_), .. }))
        );
    }

    /// A journal that cannot record a submission stops the run before anything is sent.
    #[tokio::test(start_paused = true)]
    async fn test_a_journal_that_refuses_a_write_stops_the_run_before_sending() {
        let broker = Scripted::new(&[Answer::Stands(FILLED, 1)], &[]);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
        let mut sequence = OrderSequence::default();
        let halted = execute(
            &broker,
            &mut journal,
            &mut sequence,
            &Book::default(),
            &buying(&["SPY"], 1),
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patient(),
        )
        .await
        .unwrap_err();
        assert!(halted.outcomes.is_empty());
        assert!(broker.calls().is_empty());
    }

    /// While the market is closed and SPY flat, an order to buy one SPY share stays open past its patience, is
    /// canceled, and closes unfilled: the journal holds its submission and its close, and the paper account's book is
    /// unchanged.
    #[tokio::test]
    #[ignore = "trades on the Alpaca paper account; run deliberately under a development secretspec profile"]
    async fn live_an_order_open_past_its_patience_is_canceled_and_journaled() {
        let account = AlpacaAccount::new(
            Alpaca::for_account(reqwest::Client::new(), Account::Paper).unwrap(),
        );
        let before = account.book().await.unwrap();
        let spy = Symbol::new("SPY").unwrap();
        assert_eq!(
            before.position(&spy),
            Position::default(),
            "run with SPY flat"
        );
        // Every other holding is kept, so the run sends only the one SPY buy.
        let mut holdings: BTreeMap<Symbol, Holding> = before
            .positions()
            .iter()
            .map(|(symbol, position)| (symbol.clone(), Holding::try_from(*position).unwrap()))
            .collect();
        holdings.insert(spy, Holding::from(Shares::whole(1).unwrap()));
        let target = Target::new(holdings);
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let patience = patience((500, 2_000));
        let mut sequence = OrderSequence::default();
        let outcomes = execute(
            &account,
            &mut journal,
            &mut sequence,
            &before,
            &target,
            &BTreeMap::new(),
            &Quoted,
            wide(),
            patience,
        )
        .await
        .unwrap();
        assert_eq!(
            sequence.draw(journal.run_id()),
            ClientOrderId::new(journal.run_id(), 1)
        );
        assert!(
            matches!(outcomes[..], [OrderOutcome::Closed { fill: None, .. }]),
            "run while the market is closed"
        );
        assert_eq!(
            journaled(&directory),
            ["tradability_read", "order_submitted", "order_closed"]
        );
        let closed = journal_records(&directory)
            .into_iter()
            .find_map(|record| match record.observation() {
                Observation::OrderClosed(closed) => Some(closed.clone()),
                Observation::ConfigurationResolved(_)
                | Observation::PartitionWritten(_)
                | Observation::PartitionFailed(_)
                | Observation::ConditionsWritten(_)
                | Observation::TicksCopied(_)
                | Observation::TicksFound(_)
                | Observation::TicksDeleted(_)
                | Observation::HealFinished(_)
                | Observation::ArchiveSurveyed(_)
                | Observation::ViewsChecked(_)
                | Observation::DatasetRead(_)
                | Observation::ExperimentRan(_)
                | Observation::QuestionDeclared(_)
                | Observation::VerdictReached(_)
                | Observation::OrderSubmitted(_)
                | Observation::OrderRefused(_)
                | Observation::OrderUnresolved(_)
                | Observation::OrderGuarded(_)
                | Observation::TradabilityUnread(_)
                | Observation::BookReconciled(_)
                | Observation::TargetDecided(_)
                | Observation::SessionOpened(_)
                | Observation::BarBuilt(_)
                | Observation::MinuteAbandoned(_)
                | Observation::DecisionSkipped(_)
                | Observation::TradabilityRead(_)
                | Observation::SessionHalted(_)
                | Observation::BookFlattened(_)
                | Observation::ViabilityRead(_)
                | Observation::ReadsTallied(_)
                | Observation::NamesWatched(_)
                | Observation::SessionClosed(_)
                | Observation::PlaybookRead(_)
                | Observation::PlaybookUploaded(_)
                | Observation::ModelUploaded(_)
                | Observation::CostModelUploaded(_)
                | Observation::CostModelRefitted(_)
                | Observation::CostModelRefitRefused(_)
                | Observation::FillUncosted(_)
                | Observation::CostModelFollowed(_)
                | Observation::OrderAcknowledged(_)
                | Observation::OrderFilled(_)
                | Observation::OrderFillsUnmatched(_)
                | Observation::MarkoutRead(_)
                | Observation::DriftRead(_)
                | Observation::EquityObserved(_)
                | Observation::CapitalFlowsRead(_)
                | Observation::LedgerFolded(_)
                | Observation::LedgerRefused(_) => None,
            })
            .unwrap();
        assert_eq!(
            serde_json::to_value(&closed).unwrap()["ending"],
            OrderEnding::Canceled.to_string()
        );
        assert_eq!(account.book().await.unwrap(), before);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// While the market is open, shorts one SPY share and covers it, then prints every account activity since the
    /// week before other than a fill, so a borrow fee can be looked for.
    #[tokio::test]
    #[ignore = "trades on the Alpaca paper account while the market is open; run deliberately under a development secretspec profile"]
    async fn live_a_paper_short_is_opened_covered_and_its_fees_read() {
        use crate::ingest::retry::{send, with_retries};

        let get = |path: String| async move {
            let alpaca = Alpaca::for_account(reqwest::Client::new(), Account::Paper).unwrap();
            let body = with_retries(|| send(alpaca.trading(reqwest::Method::GET, &path)))
                .await
                .unwrap();
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()
        };
        let clock = get("/v2/clock".to_string()).await;
        assert_eq!(clock["is_open"], true, "run while the market is open");
        let account = AlpacaAccount::new(
            Alpaca::for_account(reqwest::Client::new(), Account::Paper).unwrap(),
        );
        let before = account.book().await.unwrap();
        let spy = Symbol::new("SPY").unwrap();
        assert_eq!(
            before.position(&spy),
            Position::default(),
            "run with SPY flat"
        );
        let holdings: BTreeMap<Symbol, Holding> = before
            .positions()
            .iter()
            .map(|(symbol, position)| (symbol.clone(), Holding::try_from(*position).unwrap()))
            .collect();
        let mut shorted = holdings.clone();
        shorted.insert(
            spy.clone(),
            Holding::short(Shares::whole(1).unwrap()).unwrap(),
        );
        let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let mut sequence = OrderSequence::default();
        let mut trade = async |from: &Book, to: BTreeMap<Symbol, Holding>| {
            execute(
                &account,
                &mut journal,
                &mut sequence,
                from,
                &Target::new(to),
                &BTreeMap::new(),
                &Quoted,
                wide(),
                patience((500, 30_000)),
            )
            .await
            .unwrap()
        };
        // An unresolved order leaves the position uncertain, so the run stops with its journal rather than trade on.
        let settled = |stage: &str, outcomes: &[OrderOutcome]| {
            for outcome in outcomes {
                match outcome {
                    OrderOutcome::Unresolved { .. } => panic!(
                        "{stage} left {outcome:?}; resolve SPY on the paper account by hand, journal at {}",
                        directory.display()
                    ),
                    OrderOutcome::Guarded(_)
                    | OrderOutcome::Closed { .. }
                    | OrderOutcome::Refused => {}
                }
            }
        };
        let opened = trade(&before, shorted).await;
        settled("the short", &opened);
        let short = account.book().await.unwrap();
        let covered = trade(&short, holdings).await;
        settled("the cover", &covered);
        let after = account.book().await.unwrap();
        let read = journal_records(&directory)
            .into_iter()
            .find(|record| record.observation().event_type() == "tradability_read")
            .map(|record| serde_json::to_value(record.observation()).unwrap()["payload"].clone());
        std::fs::remove_dir_all(&directory).unwrap();
        println!("borrow read {read:?}");
        println!("opened {opened:?}, covered {covered:?}");
        let filled =
            |outcomes: &[OrderOutcome]| outcomes.iter().map(shares_filled).collect::<Vec<_>>();
        assert_eq!(
            filled(&opened),
            [Some(1)],
            "flatten SPY on the paper account by hand if short"
        );
        assert_eq!(short.position(&spy), Position::from_units(-1_000_000));
        assert_eq!(
            filled(&covered),
            [Some(1)],
            "cover SPY on the paper account by hand"
        );
        assert_eq!(after.positions(), before.positions());
        let since = (Utc::now() - chrono::TimeDelta::days(7))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let activities = get(format!(
            "/v2/account/activities?after={since}&direction=asc&page_size=100"
        ))
        .await;
        let activities = activities.as_array().unwrap();
        println!("{} activities since {since}", activities.len());
        for activity in activities
            .iter()
            .filter(|activity| activity["activity_type"] != "FILL")
        {
            println!("{activity}");
        }
    }

    /// A broker that fills every order whole at its symbol's price on submit, and reads only the symbols it was given.
    struct Exact {
        prices: BTreeMap<Symbol, Price>,
        readings: BTreeMap<Symbol, Tradability>,
        filled: Mutex<Vec<BrokerFill>>,
    }

    impl Broker for Exact {
        async fn fills_after(&self, _: DateTime<Utc>) -> Result<Vec<BrokerFill>, BrokerError> {
            Ok(self.filled.lock().unwrap().clone())
        }

        async fn submit(&self, request: &OrderRequest) -> Result<BrokerOrder, BrokerError> {
            let order = request.order();
            let broker_id = BrokerOrderId::new(request.client_order_id().to_string());
            let fill = Fill::new(
                "2026-10-08T15:00:00Z".parse().unwrap(),
                order.symbol().clone(),
                order.side(),
                order.shares(),
                self.prices[order.symbol()],
                DollarVolume::default(),
            )
            .unwrap();
            self.filled.lock().unwrap().push(BrokerFill::new(
                crate::common::order::FillId::new(request.client_order_id().to_string()),
                broker_id.clone(),
                fill,
            ));
            Ok(BrokerOrder::new(
                broker_id,
                OrderReport::new(
                    FILLED,
                    OrderExecution::new(order.shares(), self.prices[order.symbol()]),
                    "2026-10-08T15:00:00Z".parse().unwrap(),
                ),
            ))
        }

        async fn order(&self, _: ClientOrderId) -> Result<BrokerOrder, BrokerError> {
            unreachable!("an order filled on submit is never read back")
        }

        async fn cancel(&self, _: &BrokerOrderId) -> Result<(), BrokerError> {
            unreachable!("an order filled on submit is never canceled")
        }

        async fn book(&self) -> Result<Book, BrokerError> {
            unreachable!("execute never reads the book")
        }

        async fn close_all(&self) -> Result<(), BrokerError> {
            unreachable!("execute never closes everything")
        }

        async fn any_order_open(&self) -> Result<bool, BrokerError> {
            unreachable!("execute never lists open orders")
        }

        async fn tradability(&self, symbols: &[Symbol]) -> Result<TradabilityRead, BrokerError> {
            Ok(TradabilityRead::new(
                symbols
                    .iter()
                    .filter_map(|symbol| Some((symbol.clone(), *self.readings.get(symbol)?)))
                    .collect(),
                BTreeMap::new(),
            ))
        }
    }

    const NAMES: [&str; 4] = ["AAPL", "MSFT", "SPY", "QQQ"];

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

        /// Against a broker that fills each order whole, the book `execute`'s fills reach, and the causes it holds,
        /// equal the guard's verdict on `orders` at the same prices, filled directly.
        #[test]
        fn property_execute_reaches_what_the_guard_passes(
            held in proptest::collection::btree_map(
                proptest::sample::select(NAMES.to_vec()),
                0..20_000_000i128,
                0..5,
            ),
            wanted in proptest::collection::btree_map(
                proptest::sample::select(NAMES.to_vec()),
                0..20_000_000u64,
                0..5,
            ),
            // Half the prices under a dollar, so a fractional buy can fall under the minimum.
            ticks in proptest::collection::vec(
                proptest::prop_oneof![100_000..1_000_000i64, 1_000_000..500_000_000i64],
                4,
            ),
            // Mostly fractionable, so most runs send several orders.
            readings in proptest::collection::vec(
                proptest::prop_oneof![
                    4 => proptest::strategy::Just(Some(Tradability::Fractionable)),
                    1 => proptest::option::of(proptest::sample::select(vec![
                        Tradability::WholeSharesOnly,
                        Tradability::Untradable,
                        Tradability::Unlisted,
                    ])),
                ],
                4,
            ),
        ) {
            let symbol = |raw: &str| Symbol::new(raw).unwrap();
            let book = holding(0, &held.into_iter().collect::<Vec<_>>());
            let target = Target::new(
                wanted.into_iter().map(|(raw, units)| (symbol(raw), Shares::from_units(units))).collect(),
            );
            let prices: BTreeMap<Symbol, Price> = NAMES
                .iter()
                .zip(ticks)
                .map(|(raw, ticks)| (symbol(raw), Price::from_ticks(ticks).unwrap()))
                .collect();
            let readings: BTreeMap<Symbol, Tradability> = NAMES
                .iter()
                .zip(readings)
                .filter_map(|(raw, reading)| Some((symbol(raw), reading?)))
                .collect();
            let broker = Exact { prices: prices.clone(), readings: readings.clone(), filled: Mutex::new(Vec::new()) };
            let directory = std::env::temp_dir().join(format!("fund-execution-{}", Uuid::new_v4()));
            let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
            let outcomes = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap()
                .block_on(execute(
                    &broker,
                    &mut journal,
                    &mut OrderSequence::default(),
                    &book,
                    &target,
                    &prices,
                    &Quoted,
                    wide(),
                    patient(),
                ))
                .unwrap();
            std::fs::remove_dir_all(&directory).unwrap();
            let mut reached = book.clone();
            let mut causes = Vec::new();
            for outcome in outcomes {
                match outcome {
                    OrderOutcome::Closed { fill: Some(fill), .. } => reached = reached.combine(Book::of(&fill)),
                    OrderOutcome::Guarded(cause) => causes.push(cause),
                    OrderOutcome::Closed { fill: None, .. } | OrderOutcome::Refused | OrderOutcome::Unresolved { .. } => {
                        proptest::prop_assert!(false, "an exact broker fills every order it is sent");
                    }
                }
            }
            let read = TradabilityRead::new(readings, BTreeMap::new());
            let guarded = guard(&book, &target, &read, wide(), |symbol| prices.get(symbol).copied());
            let direct = book.combine(concatenate(guarded.passed().iter().map(|order| {
                Book::of(
                    &Fill::new(
                        "2026-10-08T15:00:00Z".parse().unwrap(),
                        order.symbol().clone(),
                        order.side(),
                        order.shares(),
                        prices[order.symbol()],
                        DollarVolume::default(),
                    )
                    .unwrap(),
                )
            })));
            proptest::prop_assert_eq!(
                reached.positions().keys().collect::<Vec<_>>(),
                direct.positions().keys().collect::<Vec<_>>()
            );
            proptest::prop_assert_eq!(reached, direct);
            proptest::prop_assert_eq!(causes, guarded.held().iter().map(OrderGuarded::cause).collect::<Vec<_>>());
        }
    }
}
