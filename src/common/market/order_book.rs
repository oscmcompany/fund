//! A venue's order books rebuilt from its order events, one per instrument, with the flow counted through each and
//! its state sampled onto a grid of instants.

use std::collections::BTreeMap;
use std::num::{NonZeroU8, NonZeroU32};

use chrono::{DateTime, Utc};

use super::{Price, Shares};
use crate::common::book::Side;
use crate::common::monoid::Monoid;

/// The vendor's number for an instrument, the same at every venue it publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstrumentId(u32);

impl InstrumentId {
    pub fn new(id: u32) -> Self {
        Self(id)
    }
}

/// A venue's number for one resting order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderId(u64);

impl OrderId {
    pub fn new(id: u64) -> Self {
        Self(id)
    }
}

/// A venue's message number; the records one message carries share it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VenueSequence(u32);

impl VenueSequence {
    pub fn new(sequence: u32) -> Self {
        Self(sequence)
    }
}

/// Whether an event happened, or restates a book that already stood so a reader can start from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Live,
    Snapshot,
}

/// What one order event does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderEventKind {
    Added {
        order: OrderId,
        side: Side,
        price: Price,
        shares: Shares,
    },
    /// Takes `shares` off the order, removing it when none are left.
    Cancelled { order: OrderId, shares: Shares },
    /// Replaces the order's price and size.
    Modified {
        order: OrderId,
        price: Price,
        shares: Shares,
    },
    /// A resting order traded; the cancel sharing its sequence takes the shares off the book.
    Filled { order: OrderId, shares: Shares },
    /// A print, its aggressor `None` when the venue does not say, as for a hidden order or an auction.
    Traded {
        aggressor: Option<Side>,
        price: Price,
        shares: Shares,
    },
    /// Empties the instrument's book.
    Cleared,
    /// Changes no order; it can still end an event, where the book is read.
    Unchanged,
}

/// One order event, stamped by the venue and by its receipt, which is when it was known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderEvent {
    instrument: InstrumentId,
    venue_time: DateTime<Utc>,
    known_at: DateTime<Utc>,
    sequence: VenueSequence,
    origin: Origin,
    ends_event: bool,
    kind: OrderEventKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the event was received at {known_at}, before the venue stamped it at {venue_time}")]
pub struct ReceivedBeforeVenue {
    pub venue_time: DateTime<Utc>,
    pub known_at: DateTime<Utc>,
}

impl OrderEvent {
    /// `ends_event` marks the last record of a venue event for its instrument, the only place a book is read whole.
    pub fn new(
        instrument: InstrumentId,
        venue_time: DateTime<Utc>,
        known_at: DateTime<Utc>,
        sequence: VenueSequence,
        origin: Origin,
        ends_event: bool,
        kind: OrderEventKind,
    ) -> Result<Self, ReceivedBeforeVenue> {
        if known_at < venue_time {
            return Err(ReceivedBeforeVenue {
                venue_time,
                known_at,
            });
        }
        Ok(Self {
            instrument,
            venue_time,
            known_at,
            sequence,
            origin,
            ends_event,
            kind,
        })
    }

    pub fn kind(&self) -> OrderEventKind {
        self.kind
    }

    /// The event's end alone, changing no order, when it ends one: what a refused event still marks.
    pub fn end(self) -> Option<Self> {
        self.ends_event.then_some(Self {
            kind: OrderEventKind::Unchanged,
            ..self
        })
    }
}

/// Why a book refused an event; a refused event leaves the book as it was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BookRefusal {
    #[error("order {order:?} is not resting")]
    UnknownOrder { order: OrderId },
    #[error("order {order:?} is already resting")]
    DuplicateOrder { order: OrderId },
    #[error("order {order:?} was added or modified to zero shares")]
    EmptyOrder { order: OrderId },
    #[error("an event received at {known_at} follows one received at {previous}")]
    ReceivedOutOfOrder {
        previous: DateTime<Utc>,
        known_at: DateTime<Utc>,
    },
    #[error("a live event of sequence {sequence:?} follows one of sequence {previous:?}")]
    SequenceOutOfOrder {
        previous: VenueSequence,
        sequence: VenueSequence,
    },
    /// A print or fill must come before the reductions it executes, so one after a cancel of its sequence is late.
    #[error("a print or fill of sequence {sequence:?} follows a cancel of the same sequence")]
    ExecutionAfterReduction { sequence: VenueSequence },
    #[error("order {order:?} rests {resting:?} but {cancelled:?} were cancelled")]
    CancelExceedsResting {
        order: OrderId,
        resting: Shares,
        cancelled: Shares,
    },
}

/// A number of order events, kept apart from `Shares` so the two cannot be swapped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct OrderCount(u64);

impl OrderCount {
    pub fn new(count: u64) -> Self {
        Self(count)
    }

    pub fn count(self) -> u64 {
        self.0
    }

    fn plus(self, other: Self) -> Self {
        Self(self.0.checked_add(other.0).expect("order count fits u64"))
    }
}

/// One value for resting buy orders and one for resting sell orders.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sided<T> {
    bid: T,
    ask: T,
}

impl<T: Copy> Sided<T> {
    pub fn new(bid: T, ask: T) -> Self {
        Self { bid, ask }
    }

    pub fn side(&self, side: Side) -> T {
        match side {
            Side::Buy => self.bid,
            Side::Sell => self.ask,
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut T {
        match side {
            Side::Buy => &mut self.bid,
            Side::Sell => &mut self.ask,
        }
    }
}

/// Shares and orders entering and leaving a book since its counting began, live events only; an execution is a
/// reduction other than a clear's or a reprice's sharing its sequence with an earlier print or fill, and every other
/// reduction, every live clear's and reprice's included, is a cancel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OrderFlow {
    added: Sided<Shares>,
    cancelled: Sided<Shares>,
    executed: Sided<Shares>,
    added_orders: Sided<OrderCount>,
    cancelled_orders: Sided<OrderCount>,
}

impl OrderFlow {
    /// The flow from its counts, as a stored state spells them.
    pub fn new(
        added: Sided<Shares>,
        cancelled: Sided<Shares>,
        executed: Sided<Shares>,
        added_orders: Sided<OrderCount>,
        cancelled_orders: Sided<OrderCount>,
    ) -> Self {
        Self {
            added,
            cancelled,
            executed,
            added_orders,
            cancelled_orders,
        }
    }

    pub fn added(&self) -> Sided<Shares> {
        self.added
    }

    pub fn cancelled(&self) -> Sided<Shares> {
        self.cancelled
    }

    pub fn executed(&self) -> Sided<Shares> {
        self.executed
    }

    pub fn added_orders(&self) -> Sided<OrderCount> {
        self.added_orders
    }

    pub fn cancelled_orders(&self) -> Sided<OrderCount> {
        self.cancelled_orders
    }

    fn add(&mut self, side: Side, shares: Shares) {
        let added = self.added.side_mut(side);
        *added = added.plus(shares);
        let orders = self.added_orders.side_mut(side);
        *orders = orders.plus(OrderCount(1));
    }

    fn execute(&mut self, side: Side, shares: Shares) {
        let total = self.executed.side_mut(side);
        *total = total.plus(shares);
    }

    fn cancel(&mut self, side: Side, shares: Shares) {
        let total = self.cancelled.side_mut(side);
        *total = total.plus(shares);
        let orders = self.cancelled_orders.side_mut(side);
        *orders = orders.plus(OrderCount(1));
    }
}

/// Why live shares leave a book, which decides how they count and whether a print may still follow in their sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reduction {
    /// A cancel or same-price shrink sharing its sequence with an earlier print or fill.
    Executed,
    /// Any other cancel, shrink or clear, which no print of its sequence may follow.
    Cancelled,
    /// The old order of a price change, cancelled whatever its sequence; no print executes it, so one may follow.
    Repriced,
}

impl Monoid for OrderFlow {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        let both = |left: Sided<Shares>, right: Sided<Shares>| Sided {
            bid: left.bid.plus(right.bid),
            ask: left.ask.plus(right.ask),
        };
        let counts = |left: Sided<OrderCount>, right: Sided<OrderCount>| Sided {
            bid: left.bid.plus(right.bid),
            ask: left.ask.plus(right.ask),
        };
        Self {
            added: both(self.added, other.added),
            cancelled: both(self.cancelled, other.cancelled),
            executed: both(self.executed, other.executed),
            added_orders: counts(self.added_orders, other.added_orders),
            cancelled_orders: counts(self.cancelled_orders, other.cancelled_orders),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Resting {
    side: Side,
    price: Price,
    shares: Shares,
}

/// One price level: the shares resting at `price`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    price: Price,
    shares: Shares,
}

impl Level {
    pub fn new(price: Price, shares: Shares) -> Self {
        Self { price, shares }
    }

    pub fn price(&self) -> Price {
        self.price
    }

    pub fn shares(&self) -> Shares {
        self.shares
    }
}

/// How many price levels a side of a sampled state keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DepthLevels(NonZeroU8);

impl DepthLevels {
    pub fn new(levels: NonZeroU8) -> Self {
        Self(levels)
    }

    pub fn count(self) -> usize {
        usize::from(self.0.get())
    }
}

/// One instrument's book at one venue, and the flow counted through it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrderBook {
    orders: BTreeMap<OrderId, Resting>,
    bids: BTreeMap<Price, Shares>,
    asks: BTreeMap<Price, Shares>,
    flow: OrderFlow,
    /// The sequence of the last print or fill, whose reductions are executions.
    executed_sequence: Option<VenueSequence>,
    /// The sequence of the last cancel, same-price shrink or clear counted as cancelled, which no print or fill may
    /// follow; a reprice marks none, since no print executes it.
    cancelled_sequence: Option<VenueSequence>,
    /// When the last applied event was received, which no later event may precede.
    known_at: Option<DateTime<Utc>>,
    /// The sequence of the last applied live order change or clear, which no later live order change may precede.
    live_sequence: Option<VenueSequence>,
}

impl OrderBook {
    /// Applies `event`, refusing one received before the last applied, a live order change numbered below the last
    /// live, or a print or fill arriving after a cancel of its sequence; a live clear cancels what rested, a snapshot
    /// clear counts nothing.
    pub fn apply(&mut self, event: &OrderEvent) -> Result<(), BookRefusal> {
        if let Some(previous) = self.known_at.filter(|previous| event.known_at < *previous) {
            return Err(BookRefusal::ReceivedOutOfOrder {
                previous,
                known_at: event.known_at,
            });
        }
        let live = match event.origin {
            Origin::Live => true,
            Origin::Snapshot => false,
        };
        // (checked, recorded): a clear restarts the venue's numbering, and a bare end moves no order.
        let (checked, recorded) = match event.kind {
            OrderEventKind::Cleared => (false, live),
            OrderEventKind::Unchanged => (false, false),
            OrderEventKind::Added { .. }
            | OrderEventKind::Cancelled { .. }
            | OrderEventKind::Modified { .. }
            | OrderEventKind::Filled { .. }
            | OrderEventKind::Traded { .. } => (live, live),
        };
        if let Some(previous) = self
            .live_sequence
            .filter(|previous| checked && event.sequence < *previous)
        {
            return Err(BookRefusal::SequenceOutOfOrder {
                previous,
                sequence: event.sequence,
            });
        }
        self.change(event)?;
        self.known_at = Some(event.known_at);
        if recorded {
            self.live_sequence = Some(event.sequence);
        }
        Ok(())
    }

    fn change(&mut self, event: &OrderEvent) -> Result<(), BookRefusal> {
        let live = match event.origin {
            Origin::Live => true,
            Origin::Snapshot => false,
        };
        let reduction = match self.executed_sequence == Some(event.sequence) {
            true => Reduction::Executed,
            false => Reduction::Cancelled,
        };
        match event.kind {
            OrderEventKind::Added {
                order,
                side,
                price,
                shares,
            } => {
                if self.orders.contains_key(&order) {
                    return Err(BookRefusal::DuplicateOrder { order });
                }
                if shares.is_zero() {
                    return Err(BookRefusal::EmptyOrder { order });
                }
                self.rest(
                    order,
                    Resting {
                        side,
                        price,
                        shares,
                    },
                );
                if live {
                    self.flow.add(side, shares);
                }
            }
            OrderEventKind::Cancelled { order, shares } => {
                let resting = self.resting(order)?;
                let left = resting.shares.checked_minus(shares).ok_or(
                    BookRefusal::CancelExceedsResting {
                        order,
                        resting: resting.shares,
                        cancelled: shares,
                    },
                )?;
                self.lift(order, resting);
                if !left.is_zero() {
                    self.rest(
                        order,
                        Resting {
                            shares: left,
                            ..resting
                        },
                    );
                }
                if live {
                    self.reduce(resting.side, shares, reduction, event.sequence);
                }
            }
            OrderEventKind::Modified {
                order,
                price,
                shares,
            } => {
                let resting = self.resting(order)?;
                if shares.is_zero() {
                    return Err(BookRefusal::EmptyOrder { order });
                }
                self.lift(order, resting);
                self.rest(
                    order,
                    Resting {
                        price,
                        shares,
                        ..resting
                    },
                );
                if live {
                    match (price == resting.price, shares.checked_minus(resting.shares)) {
                        // A new price is a cancel of the old order and an arrival of the new one.
                        (false, _) => {
                            self.reduce(
                                resting.side,
                                resting.shares,
                                Reduction::Repriced,
                                event.sequence,
                            );
                            self.flow.add(resting.side, shares);
                        }
                        (true, Some(grown)) if !grown.is_zero() => {
                            self.flow.add(resting.side, grown)
                        }
                        (true, Some(_)) => {}
                        (true, None) => {
                            let shrunk = resting
                                .shares
                                .checked_minus(shares)
                                .expect("a smaller order leaves a positive difference");
                            self.reduce(resting.side, shrunk, reduction, event.sequence);
                        }
                    }
                }
            }
            OrderEventKind::Filled { order, .. } => {
                self.resting(order)?;
                self.execute(event.sequence)?;
            }
            OrderEventKind::Traded { .. } => self.execute(event.sequence)?,
            OrderEventKind::Cleared => {
                self.bids.clear();
                self.asks.clear();
                self.executed_sequence = None;
                self.cancelled_sequence = None;
                for resting in std::mem::take(&mut self.orders).into_values() {
                    if live {
                        self.reduce(
                            resting.side,
                            resting.shares,
                            Reduction::Cancelled,
                            event.sequence,
                        );
                    }
                }
            }
            OrderEventKind::Unchanged => {}
        }
        Ok(())
    }

    pub fn flow(&self) -> OrderFlow {
        self.flow
    }

    fn reduce(
        &mut self,
        side: Side,
        shares: Shares,
        reduction: Reduction,
        sequence: VenueSequence,
    ) {
        match reduction {
            Reduction::Executed => self.flow.execute(side, shares),
            Reduction::Cancelled => {
                self.flow.cancel(side, shares);
                self.cancelled_sequence = Some(sequence);
            }
            Reduction::Repriced => self.flow.cancel(side, shares),
        }
    }

    fn execute(&mut self, sequence: VenueSequence) -> Result<(), BookRefusal> {
        if self.cancelled_sequence == Some(sequence) {
            return Err(BookRefusal::ExecutionAfterReduction { sequence });
        }
        self.executed_sequence = Some(sequence);
        Ok(())
    }

    /// The best `levels` of `side`, best first: highest bid, lowest ask.
    pub fn levels(&self, side: Side, levels: DepthLevels) -> Vec<Level> {
        let level = |(price, shares): (&Price, &Shares)| Level {
            price: *price,
            shares: *shares,
        };
        match side {
            Side::Buy => self
                .bids
                .iter()
                .rev()
                .take(levels.count())
                .map(level)
                .collect(),
            Side::Sell => self.asks.iter().take(levels.count()).map(level).collect(),
        }
    }

    /// The shares resting on `side`, at every price.
    pub fn resting_shares(&self, side: Side) -> Shares {
        let prices = match side {
            Side::Buy => &self.bids,
            Side::Sell => &self.asks,
        };
        prices
            .values()
            .fold(Shares::empty(), |total, shares| total.plus(*shares))
    }

    fn resting(&self, order: OrderId) -> Result<Resting, BookRefusal> {
        self.orders
            .get(&order)
            .copied()
            .ok_or(BookRefusal::UnknownOrder { order })
    }

    fn prices(&mut self, side: Side) -> &mut BTreeMap<Price, Shares> {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    fn rest(&mut self, order: OrderId, resting: Resting) {
        self.orders.insert(order, resting);
        let level = self.prices(resting.side).entry(resting.price).or_default();
        *level = level.plus(resting.shares);
    }

    fn lift(&mut self, order: OrderId, resting: Resting) {
        self.orders.remove(&order);
        let prices = self.prices(resting.side);
        let left = prices
            .get(&resting.price)
            .and_then(|level| level.checked_minus(resting.shares))
            .expect("a resting order's shares are part of its level");
        match left.is_zero() {
            true => prices.remove(&resting.price),
            false => prices.insert(resting.price, left),
        };
    }
}

/// A book read whole at the end of a venue event: its best levels and the flow counted so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthState {
    venue_time: DateTime<Utc>,
    known_at: DateTime<Utc>,
    bids: Vec<Level>,
    asks: Vec<Level>,
    flow: OrderFlow,
}

/// Why a stored state is not one a book reads, with the values at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DepthStateRefusal {
    #[error(transparent)]
    ReceivedBeforeVenue(#[from] ReceivedBeforeVenue),
    #[error("a {side:?} level at {price} rests no shares")]
    EmptyLevel { side: Side, price: Price },
    #[error("a {side:?} level at {price} follows one at {previous}, not best first")]
    LevelsOutOfOrder {
        side: Side,
        previous: Price,
        price: Price,
    },
}

impl DepthState {
    /// A state as a book reads one: `bids` highest first, `asks` lowest first, every level resting shares.
    pub fn new(
        venue_time: DateTime<Utc>,
        known_at: DateTime<Utc>,
        bids: Vec<Level>,
        asks: Vec<Level>,
        flow: OrderFlow,
    ) -> Result<Self, DepthStateRefusal> {
        if known_at < venue_time {
            return Err(ReceivedBeforeVenue {
                venue_time,
                known_at,
            }
            .into());
        }
        for (side, levels) in [(Side::Buy, &bids), (Side::Sell, &asks)] {
            if let Some(empty) = levels.iter().find(|level| level.shares.is_zero()) {
                return Err(DepthStateRefusal::EmptyLevel {
                    side,
                    price: empty.price,
                });
            }
            let not_worse = |previous: Price, price: Price| match side {
                Side::Buy => price >= previous,
                Side::Sell => price <= previous,
            };
            if let Some(pair) = levels
                .windows(2)
                .find(|pair| not_worse(pair[0].price, pair[1].price))
            {
                return Err(DepthStateRefusal::LevelsOutOfOrder {
                    side,
                    previous: pair[0].price,
                    price: pair[1].price,
                });
            }
        }
        Ok(Self {
            venue_time,
            known_at,
            bids,
            asks,
            flow,
        })
    }

    pub fn venue_time(&self) -> DateTime<Utc> {
        self.venue_time
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn bids(&self) -> &[Level] {
        &self.bids
    }

    pub fn asks(&self) -> &[Level] {
        &self.asks
    }

    pub fn flow(&self) -> OrderFlow {
        self.flow
    }
}

/// The width of the instants a sampled book is kept at: the last state known within each width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DepthGrid(NonZeroU32);

impl DepthGrid {
    pub fn from_milliseconds(milliseconds: NonZeroU32) -> Self {
        Self(milliseconds)
    }

    fn interval(self, instant: DateTime<Utc>) -> i64 {
        instant
            .timestamp_millis()
            .div_euclid(i64::from(self.0.get()))
    }
}

#[derive(Debug, Clone)]
struct Tracked {
    book: OrderBook,
    pending: Option<DepthState>,
}

/// Every instrument's book at one venue, each read at the ends of its events and kept as the last state of each grid
/// interval, so the latest kept state at or before an instant is the book as it stood at that instant or at the start
/// of its interval.
#[derive(Debug, Clone)]
pub struct VenueBooks {
    grid: DepthGrid,
    levels: DepthLevels,
    books: BTreeMap<InstrumentId, Tracked>,
}

impl VenueBooks {
    pub fn new(grid: DepthGrid, levels: DepthLevels) -> Self {
        Self {
            grid,
            levels,
            books: BTreeMap::new(),
        }
    }

    /// Applies `event` to its instrument's book, returning the state of an earlier interval that `event` closed.
    pub fn apply(&mut self, event: &OrderEvent) -> Result<Option<DepthState>, BookRefusal> {
        let tracked = self.books.entry(event.instrument).or_insert(Tracked {
            book: OrderBook::default(),
            pending: None,
        });
        tracked.book.apply(event)?;
        if !event.ends_event {
            return Ok(None);
        }
        let state = DepthState {
            venue_time: event.venue_time,
            known_at: event.known_at,
            bids: tracked.book.levels(Side::Buy, self.levels),
            asks: tracked.book.levels(Side::Sell, self.levels),
            flow: tracked.book.flow(),
        };
        let interval = self.grid.interval(state.known_at);
        Ok(tracked
            .pending
            .replace(state)
            .filter(|pending| self.grid.interval(pending.known_at) < interval))
    }

    /// The states still pending, one per instrument, ordered by instrument.
    pub fn finish(self) -> Vec<(InstrumentId, DepthState)> {
        self.books
            .into_iter()
            .filter_map(|(instrument, tracked)| tracked.pending.map(|state| (instrument, state)))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::common::monoid::laws;

    fn price(ticks: i64) -> Price {
        Price::from_ticks(ticks).unwrap()
    }

    fn shares(count: u64) -> Shares {
        Shares::whole(count).unwrap()
    }

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp_millis(1_000_000 + milliseconds).unwrap()
    }

    fn event(sequence: u32, origin: Origin, kind: OrderEventKind) -> OrderEvent {
        OrderEvent::new(
            InstrumentId::new(7),
            instant(i64::from(sequence)),
            instant(i64::from(sequence)),
            VenueSequence::new(sequence),
            origin,
            true,
            kind,
        )
        .unwrap()
    }

    fn live(sequence: u32, kind: OrderEventKind) -> OrderEvent {
        event(sequence, Origin::Live, kind)
    }

    fn added(order: u64, side: Side, ticks: i64, count: u64) -> OrderEventKind {
        OrderEventKind::Added {
            order: OrderId::new(order),
            side,
            price: price(ticks),
            shares: shares(count),
        }
    }

    fn cancelled(order: u64, count: u64) -> OrderEventKind {
        OrderEventKind::Cancelled {
            order: OrderId::new(order),
            shares: shares(count),
        }
    }

    /// One step of an abstract session, rendered into either shape a venue publishes executions in.
    #[derive(Debug, Clone)]
    enum Step {
        Add {
            side: Side,
            ticks: i64,
            count: u64,
        },
        Cancel {
            pick: usize,
            part: u64,
        },
        Reprice {
            pick: usize,
            ticks: i64,
            count: u64,
        },
        /// An execution, optionally with another order moved to a new price and size inside its sequence.
        Execute {
            pick: usize,
            part: u64,
            reprice: Option<(usize, i64, u64)>,
        },
        Print {
            count: u64,
        },
        Clear,
    }

    fn any_side() -> impl Strategy<Value = Side> {
        prop_oneof![Just(Side::Buy), Just(Side::Sell)]
    }

    fn any_step() -> impl Strategy<Value = Step> {
        prop_oneof![
            (any_side(), 1_i64..20, 1_u64..500).prop_map(|(side, ticks, count)| Step::Add {
                side,
                ticks: ticks * 10_000,
                count
            }),
            (any::<usize>(), 1_u64..600).prop_map(|(pick, part)| Step::Cancel { pick, part }),
            (any::<usize>(), 1_i64..20, 1_u64..500).prop_map(|(pick, ticks, count)| {
                Step::Reprice {
                    pick,
                    ticks: ticks * 10_000,
                    count,
                }
            }),
            (
                any::<usize>(),
                1_u64..600,
                prop::option::of((any::<usize>(), 1_i64..20, 1_u64..500)),
            )
                .prop_map(|(pick, part, reprice)| Step::Execute {
                    pick,
                    part,
                    reprice: reprice.map(|(pick, ticks, count)| (pick, ticks * 10_000, count)),
                }),
            (1_u64..500).prop_map(|count| Step::Print { count }),
            Just(Step::Clear),
        ]
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Shape {
        /// A fill and then a cancel carry an execution.
        FillThenCancel,
        /// A print and then a cancel carry it, with no fill.
        CancelOnly,
    }

    /// Renders `steps` as a valid stream, numbering orders from `first_order` and sequences from `first_sequence`;
    /// `open` holds what rests, by order number, as the stream runs.
    fn render(
        steps: &[Step],
        shape: Shape,
        open: &mut BTreeMap<u64, (Side, i64, u64)>,
        first_order: u64,
        first_sequence: u32,
    ) -> Vec<OrderEvent> {
        let mut events = Vec::new();
        let mut next_order = first_order;
        for (index, step) in steps.iter().enumerate() {
            let sequence = first_sequence + u32::try_from(index).unwrap();
            let pick = |pick: usize, open: &BTreeMap<u64, (Side, i64, u64)>| {
                open.keys().nth(pick % open.len().max(1)).copied()
            };
            match step {
                Step::Add { side, ticks, count } => {
                    events.push(live(sequence, added(next_order, *side, *ticks, *count)));
                    open.insert(next_order, (*side, *ticks, *count));
                    next_order += 1;
                }
                Step::Cancel { pick: chosen, part } => {
                    if let Some(order) = pick(*chosen, open) {
                        let (side, ticks, resting) = open[&order];
                        let taken = (*part).min(resting);
                        events.push(live(sequence, cancelled(order, taken)));
                        match resting - taken {
                            0 => open.remove(&order),
                            left => open.insert(order, (side, ticks, left)),
                        };
                    }
                }
                Step::Reprice {
                    pick: chosen,
                    ticks,
                    count,
                } => {
                    if let Some(order) = pick(*chosen, open) {
                        let (side, _, _) = open[&order];
                        events.push(live(
                            sequence,
                            OrderEventKind::Modified {
                                order: OrderId::new(order),
                                price: price(*ticks),
                                shares: shares(*count),
                            },
                        ));
                        open.insert(order, (side, *ticks, *count));
                    }
                }
                Step::Execute {
                    pick: chosen,
                    part,
                    reprice,
                } => {
                    if let Some(order) = pick(*chosen, open) {
                        let (side, ticks, resting) = open[&order];
                        let taken = (*part).min(resting);
                        let others: Vec<u64> = open
                            .keys()
                            .copied()
                            .filter(|other| *other != order)
                            .collect();
                        events.push(live(
                            sequence,
                            OrderEventKind::Traded {
                                aggressor: Some(match side {
                                    Side::Buy => Side::Sell,
                                    Side::Sell => Side::Buy,
                                }),
                                price: price(ticks),
                                shares: shares(taken),
                            },
                        ));
                        match shape {
                            Shape::FillThenCancel => events.push(live(
                                sequence,
                                OrderEventKind::Filled {
                                    order: OrderId::new(order),
                                    shares: shares(taken),
                                },
                            )),
                            Shape::CancelOnly => {}
                        }
                        if let (Some((moved, new_ticks, count)), false) =
                            (reprice, others.is_empty())
                        {
                            let other = others[moved % others.len()];
                            let (other_side, old_ticks, _) = open[&other];
                            let new_ticks = match *new_ticks == old_ticks {
                                true => new_ticks + 10_000,
                                false => *new_ticks,
                            };
                            events.push(live(
                                sequence,
                                OrderEventKind::Modified {
                                    order: OrderId::new(other),
                                    price: price(new_ticks),
                                    shares: shares(*count),
                                },
                            ));
                            open.insert(other, (other_side, new_ticks, *count));
                        }
                        events.push(live(sequence, cancelled(order, taken)));
                        match resting - taken {
                            0 => open.remove(&order),
                            left => open.insert(order, (side, ticks, left)),
                        };
                    }
                }
                Step::Print { count } => events.push(live(
                    sequence,
                    OrderEventKind::Traded {
                        aggressor: None,
                        price: price(50_000),
                        shares: shares(*count),
                    },
                )),
                Step::Clear => {
                    events.push(live(sequence, OrderEventKind::Cleared));
                    open.clear();
                }
            }
        }
        events
    }

    fn replay(events: &[OrderEvent]) -> OrderBook {
        let mut book = OrderBook::default();
        for event in events {
            book.apply(event).unwrap();
        }
        book
    }

    fn any_flow() -> impl Strategy<Value = OrderFlow> {
        prop::collection::vec((0_u64..1_000, 0_u64..5), 10).prop_map(|values| {
            let sided = |index: usize| Sided {
                bid: Shares::whole(values[index].0).unwrap(),
                ask: Shares::whole(values[index + 1].0).unwrap(),
            };
            let counted = |index: usize| Sided {
                bid: OrderCount(values[index].1),
                ask: OrderCount(values[index + 1].1),
            };
            OrderFlow {
                added: sided(0),
                cancelled: sided(2),
                executed: sided(4),
                added_orders: counted(6),
                cancelled_orders: counted(8),
            }
        })
    }

    proptest! {
        /// Every share added is still resting, was cancelled, or was executed.
        #[test]
        fn property_added_shares_rest_or_leave_by_cancel_or_execution(
            steps in prop::collection::vec(any_step(), 0..80),
            fill_then_cancel in any::<bool>(),
        ) {
            let shape = match fill_then_cancel {
                true => Shape::FillThenCancel,
                false => Shape::CancelOnly,
            };
            let book = replay(&render(&steps, shape, &mut BTreeMap::new(), 1, 1));
            let flow = book.flow();
            for side in [Side::Buy, Side::Sell] {
                prop_assert_eq!(
                    flow.added().side(side).units(),
                    book.resting_shares(side).units()
                        + flow.cancelled().side(side).units()
                        + flow.executed().side(side).units()
                );
            }
        }

        /// The shares executed on each side are the shares printed against it, a reprice inside a print's sequence
        /// adding none.
        #[test]
        fn property_executed_shares_are_the_shares_printed_against_resting_orders(
            steps in prop::collection::vec(any_step(), 0..80),
            fill_then_cancel in any::<bool>(),
        ) {
            let shape = match fill_then_cancel {
                true => Shape::FillThenCancel,
                false => Shape::CancelOnly,
            };
            let events = render(&steps, shape, &mut BTreeMap::new(), 1, 1);
            let mut printed = Sided { bid: 0, ask: 0 };
            for event in &events {
                match event.kind {
                    OrderEventKind::Traded { aggressor: Some(aggressor), shares, .. } => {
                        let resting = match aggressor {
                            Side::Buy => Side::Sell,
                            Side::Sell => Side::Buy,
                        };
                        *printed.side_mut(resting) += shares.units();
                    }
                    OrderEventKind::Traded { aggressor: None, .. }
                    | OrderEventKind::Added { .. }
                    | OrderEventKind::Cancelled { .. }
                    | OrderEventKind::Modified { .. }
                    | OrderEventKind::Filled { .. }
                    | OrderEventKind::Cleared
                    | OrderEventKind::Unchanged => {}
                }
            }
            let flow = replay(&events).flow();
            for side in [Side::Buy, Side::Sell] {
                prop_assert_eq!(flow.executed().side(side).units(), printed.side(side));
            }
        }

        /// A fill before each execution's cancel, or none, rebuilds the same book and counts the same flow.
        #[test]
        fn property_both_execution_shapes_rebuild_the_same_book(
            steps in prop::collection::vec(any_step(), 0..80),
        ) {
            let old = replay(&render(&steps, Shape::FillThenCancel, &mut BTreeMap::new(), 1, 1));
            let new = replay(&render(&steps, Shape::CancelOnly, &mut BTreeMap::new(), 1, 1));
            prop_assert_eq!(old, new);
        }

        /// A book restated by a clear and snapshot adds is the book that stood, and the restatement counts no flow.
        #[test]
        fn property_a_snapshot_restates_the_book_without_counting_flow(
            before in prop::collection::vec(any_step(), 0..40),
            after in prop::collection::vec(any_step(), 0..40),
        ) {
            let mut open = BTreeMap::new();
            let opening = render(&before, Shape::FillThenCancel, &mut open, 1, 1);
            let mut continuous = opening.clone();
            let mut restated = vec![event(1_000, Origin::Snapshot, OrderEventKind::Cleared)];
            restated.extend(open.iter().map(|(order, (side, ticks, count))| {
                event(1_000, Origin::Snapshot, added(*order, *side, *ticks, *count))
            }));
            let rest = render(&after, Shape::CancelOnly, &mut open, 10_000, 2_000);
            continuous.extend(rest.iter().copied());
            restated.extend(rest.iter().copied());
            let (continuous, restated, opened) =
                (replay(&continuous), replay(&restated), replay(&opening));
            for side in [Side::Buy, Side::Sell] {
                let all = DepthLevels::new(NonZeroU8::MAX);
                prop_assert_eq!(continuous.levels(side, all), restated.levels(side, all));
            }
            prop_assert_eq!(opened.flow().combine(restated.flow()), continuous.flow());
        }

        #[test]
        fn property_order_flow_is_a_commutative_monoid(
            first in any_flow(), second in any_flow(), third in any_flow(),
        ) {
            laws::check(first, second, third)?;
        }

        /// The grid keeps each interval's last state, in interval order, and every state ends in exactly one kept.
        #[test]
        fn property_the_grid_keeps_the_last_state_of_each_interval(
            gaps in prop::collection::vec(0_i64..250, 1..60),
        ) {
            let grid = DepthGrid::from_milliseconds(NonZeroU32::new(100).unwrap());
            let mut books = VenueBooks::new(grid, DepthLevels::new(NonZeroU8::new(1).unwrap()));
            let mut kept = Vec::new();
            let mut offered = Vec::new();
            let mut at = 0;
            for (index, gap) in gaps.iter().enumerate() {
                at += gap;
                let sequence = u32::try_from(index).unwrap();
                let print = OrderEvent::new(
                    InstrumentId::new(7), instant(at), instant(at), VenueSequence::new(sequence), Origin::Live, true,
                    OrderEventKind::Traded { aggressor: None, price: price(10_000), shares: shares(1) },
                ).unwrap();
                offered.push(instant(at));
                kept.extend(books.apply(&print).unwrap());
            }
            kept.extend(books.finish().into_iter().map(|(_, state)| state));
            let intervals: Vec<i64> = kept.iter().map(|state| grid.interval(state.known_at())).collect();
            prop_assert!(intervals.windows(2).all(|pair| pair[0] < pair[1]));
            for state in &kept {
                let interval = grid.interval(state.known_at());
                let last = offered.iter().filter(|known| grid.interval(**known) == interval).max();
                prop_assert_eq!(last, Some(&state.known_at()));
            }
            let mut distinct: Vec<i64> = offered.iter().map(|known| grid.interval(*known)).collect();
            distinct.dedup();
            prop_assert_eq!(intervals, distinct);
        }
    }

    #[test]
    fn test_a_reduction_sharing_a_print_sequence_is_an_execution_and_any_other_a_cancel() {
        let mut book = OrderBook::default();
        for event in [
            live(1, added(1, Side::Sell, 10_000, 300)),
            live(
                2,
                OrderEventKind::Traded {
                    aggressor: Some(Side::Buy),
                    price: price(10_000),
                    shares: shares(100),
                },
            ),
            live(2, cancelled(1, 100)),
            live(3, cancelled(1, 50)),
        ] {
            book.apply(&event).unwrap();
        }
        assert_eq!(book.flow().executed().side(Side::Sell), shares(100));
        assert_eq!(book.flow().cancelled().side(Side::Sell), shares(50));
        assert_eq!(book.flow().cancelled_orders().side(Side::Sell).count(), 1);
        assert_eq!(book.resting_shares(Side::Sell), shares(150));
    }

    #[test]
    fn test_a_modify_counts_a_new_price_as_cancel_and_arrival_and_a_size_change_by_its_difference()
    {
        let mut book = OrderBook::default();
        let modified = |ticks: i64, count: u64| OrderEventKind::Modified {
            order: OrderId::new(1),
            price: price(ticks),
            shares: shares(count),
        };
        for event in [
            live(1, added(1, Side::Buy, 10_000, 300)),
            live(2, modified(10_000, 200)),
            live(3, modified(10_000, 260)),
            live(4, modified(20_000, 100)),
            // Restating the order as it stands counts nothing.
            live(5, modified(20_000, 100)),
        ] {
            book.apply(&event).unwrap();
        }
        let flow = book.flow();
        assert_eq!(flow.added().side(Side::Buy), shares(460));
        assert_eq!(flow.added_orders().side(Side::Buy).count(), 3);
        assert_eq!(flow.cancelled().side(Side::Buy), shares(360));
        assert_eq!(flow.cancelled_orders().side(Side::Buy).count(), 2);
        let all = DepthLevels::new(NonZeroU8::new(5).unwrap());
        assert_eq!(
            book.levels(Side::Buy, all),
            [Level {
                price: price(20_000),
                shares: shares(100)
            }]
        );
    }

    #[test]
    fn test_a_reprice_sharing_a_print_sequence_is_a_cancel_and_arrival_and_a_shrink_an_execution() {
        let mut book = OrderBook::default();
        let print = || OrderEventKind::Traded {
            aggressor: Some(Side::Buy),
            price: price(10_000),
            shares: shares(100),
        };
        let modified = |ticks: i64, count: u64| OrderEventKind::Modified {
            order: OrderId::new(1),
            price: price(ticks),
            shares: shares(count),
        };
        for event in [
            live(1, added(1, Side::Sell, 10_000, 300)),
            live(2, added(2, Side::Sell, 10_000, 100)),
            live(3, print()),
            live(3, modified(20_000, 300)),
            // The sweep goes on after the reprice, so the reprice marks no cancel a print may not follow.
            live(3, print()),
            live(3, cancelled(2, 100)),
            live(4, print()),
            live(4, modified(20_000, 250)),
        ] {
            book.apply(&event).unwrap();
        }
        let flow = book.flow();
        assert_eq!(flow.added().side(Side::Sell), shares(700));
        assert_eq!(flow.added_orders().side(Side::Sell).count(), 3);
        assert_eq!(flow.cancelled().side(Side::Sell), shares(300));
        assert_eq!(flow.cancelled_orders().side(Side::Sell).count(), 1);
        assert_eq!(flow.executed().side(Side::Sell), shares(150));
        assert_eq!(book.resting_shares(Side::Sell), shares(250));
        // A reprice before any print of its sequence marks no cancel either, so that sequence's print still follows.
        book.apply(&live(5, modified(30_000, 250))).unwrap();
        book.apply(&live(5, print())).unwrap();
    }

    #[test]
    fn test_levels_are_best_first_and_sum_the_orders_at_each_price() {
        let mut book = OrderBook::default();
        for (sequence, kind) in [
            added(1, Side::Buy, 10_000, 100),
            added(2, Side::Buy, 30_000, 200),
            added(3, Side::Buy, 30_000, 50),
            added(4, Side::Buy, 20_000, 70),
            added(5, Side::Sell, 50_000, 10),
            added(6, Side::Sell, 40_000, 20),
        ]
        .into_iter()
        .enumerate()
        {
            book.apply(&live(u32::try_from(sequence).unwrap(), kind))
                .unwrap();
        }
        let two = DepthLevels::new(NonZeroU8::new(2).unwrap());
        let level = |ticks: i64, count: u64| Level {
            price: price(ticks),
            shares: shares(count),
        };
        assert_eq!(
            book.levels(Side::Buy, two),
            [level(30_000, 250), level(20_000, 70)]
        );
        assert_eq!(
            book.levels(Side::Sell, two),
            [level(40_000, 20), level(50_000, 10)]
        );
    }

    #[test]
    fn test_a_refused_event_leaves_the_book_as_it_was() {
        let mut book = OrderBook::default();
        book.apply(&live(1, added(1, Side::Buy, 10_000, 100)))
            .unwrap();
        let before = book.clone();
        let refusals = [
            (
                live(2, added(1, Side::Buy, 10_000, 5)),
                BookRefusal::DuplicateOrder {
                    order: OrderId::new(1),
                },
            ),
            (
                live(2, cancelled(9, 5)),
                BookRefusal::UnknownOrder {
                    order: OrderId::new(9),
                },
            ),
            (
                live(2, cancelled(1, 101)),
                BookRefusal::CancelExceedsResting {
                    order: OrderId::new(1),
                    resting: shares(100),
                    cancelled: shares(101),
                },
            ),
            (
                live(
                    2,
                    OrderEventKind::Modified {
                        order: OrderId::new(1),
                        price: price(10_000),
                        shares: Shares::default(),
                    },
                ),
                BookRefusal::EmptyOrder {
                    order: OrderId::new(1),
                },
            ),
            (
                live(
                    2,
                    OrderEventKind::Filled {
                        order: OrderId::new(9),
                        shares: shares(1),
                    },
                ),
                BookRefusal::UnknownOrder {
                    order: OrderId::new(9),
                },
            ),
        ];
        for (event, refusal) in refusals {
            assert_eq!(book.apply(&event), Err(refusal));
            assert_eq!(book, before);
        }
    }

    #[test]
    fn test_a_clear_empties_the_book_and_keeps_the_flow() {
        let mut book = OrderBook::default();
        book.apply(&live(1, added(1, Side::Buy, 10_000, 100)))
            .unwrap();
        book.apply(&live(2, OrderEventKind::Cleared)).unwrap();
        assert_eq!(book.resting_shares(Side::Buy), Shares::default());
        assert_eq!(book.flow().added().side(Side::Buy), shares(100));
        assert_eq!(
            book.apply(&live(3, cancelled(1, 1))),
            Err(BookRefusal::UnknownOrder {
                order: OrderId::new(1)
            })
        );
    }

    #[test]
    fn test_a_book_is_read_only_at_the_end_of_an_event() {
        let grid = DepthGrid::from_milliseconds(NonZeroU32::new(100).unwrap());
        let mut books = VenueBooks::new(grid, DepthLevels::new(NonZeroU8::new(1).unwrap()));
        let at = |milliseconds: i64, ends_event: bool, kind: OrderEventKind| {
            OrderEvent::new(
                InstrumentId::new(7),
                instant(milliseconds),
                instant(milliseconds),
                VenueSequence::new(1),
                Origin::Live,
                ends_event,
                kind,
            )
            .unwrap()
        };
        assert_eq!(
            books.apply(&at(0, true, added(1, Side::Buy, 10_000, 100))),
            Ok(None)
        );
        assert_eq!(
            books.apply(&at(0, true, added(2, Side::Sell, 20_000, 30))),
            Ok(None)
        );
        // Mid-event, in a later interval: no read, so the first interval stays pending.
        assert_eq!(books.apply(&at(150, false, cancelled(1, 40))), Ok(None));
        let closed = books
            .apply(&at(150, true, cancelled(1, 10)))
            .unwrap()
            .unwrap();
        assert_eq!(closed.bids()[0].shares(), shares(100));
        assert_eq!(
            closed.asks(),
            [Level {
                price: price(20_000),
                shares: shares(30)
            }]
        );
        assert_eq!(closed.flow().cancelled().side(Side::Buy), Shares::default());
        let finished: Vec<DepthState> =
            books.finish().into_iter().map(|(_, state)| state).collect();
        assert_eq!(finished.len(), 1);
        assert_eq!(finished[0].bids()[0].shares(), shares(50));
        assert_eq!(finished[0].flow().cancelled().side(Side::Buy), shares(50));
        assert_eq!(finished[0].known_at(), instant(150));
    }

    #[test]
    fn test_a_stored_state_is_refused_unless_a_book_could_have_read_it() {
        let level = |ticks: i64, count: u64| Level::new(price(ticks), Shares::from_units(count));
        let state = |known_at: i64, bids: Vec<Level>, asks: Vec<Level>| {
            DepthState::new(
                instant(5),
                instant(known_at),
                bids,
                asks,
                OrderFlow::default(),
            )
        };
        assert_eq!(
            state(4, vec![], vec![]),
            Err(DepthStateRefusal::ReceivedBeforeVenue(
                ReceivedBeforeVenue {
                    venue_time: instant(5),
                    known_at: instant(4),
                }
            ))
        );
        assert_eq!(
            state(5, vec![level(10_000, 1), level(10_000, 1)], vec![]),
            Err(DepthStateRefusal::LevelsOutOfOrder {
                side: Side::Buy,
                previous: price(10_000),
                price: price(10_000),
            })
        );
        assert_eq!(
            state(5, vec![], vec![level(10_001, 1), level(10_000, 1)]),
            Err(DepthStateRefusal::LevelsOutOfOrder {
                side: Side::Sell,
                previous: price(10_001),
                price: price(10_000),
            })
        );
        assert_eq!(
            state(5, vec![], vec![level(10_001, 0)]),
            Err(DepthStateRefusal::EmptyLevel {
                side: Side::Sell,
                price: price(10_001),
            })
        );
        let read = state(
            5,
            vec![level(10_000, 2), level(9_999, 1)],
            vec![level(10_001, 1)],
        )
        .unwrap();
        assert_eq!(read.bids()[1], level(9_999, 1));
    }

    #[test]
    fn test_a_receipt_earlier_than_the_last_one_is_refused_and_leaves_the_book() {
        let mut book = OrderBook::default();
        book.apply(&live(5, added(1, Side::Buy, 10_000, 100)))
            .unwrap();
        let before = book.clone();
        assert_eq!(
            book.apply(&live(4, cancelled(1, 100))),
            Err(BookRefusal::ReceivedOutOfOrder {
                previous: instant(5),
                known_at: instant(4),
            })
        );
        assert_eq!(book, before);
        // A receipt at the same instant as the last is in order.
        book.apply(&live(5, cancelled(1, 40))).unwrap();
    }

    #[test]
    fn test_a_live_sequence_below_the_last_live_one_is_refused_with_both_and_a_snapshot_is_not() {
        let at = |sequence: u32, origin: Origin, kind: OrderEventKind| {
            OrderEvent::new(
                InstrumentId::new(7),
                instant(5),
                instant(5),
                VenueSequence::new(sequence),
                origin,
                true,
                kind,
            )
            .unwrap()
        };
        let mut book = OrderBook::default();
        book.apply(&at(9, Origin::Live, added(1, Side::Buy, 10_000, 100)))
            .unwrap();
        let before = book.clone();
        assert_eq!(
            book.apply(&at(8, Origin::Live, cancelled(1, 100))),
            Err(BookRefusal::SequenceOutOfOrder {
                previous: VenueSequence::new(9),
                sequence: VenueSequence::new(8),
            })
        );
        assert_eq!(book, before);
        // The records of one message share its sequence, and a snapshot restates the book rather than following it.
        book.apply(&at(9, Origin::Live, cancelled(1, 40))).unwrap();
        book.apply(&at(2, Origin::Snapshot, added(2, Side::Sell, 10_100, 100)))
            .unwrap();
        assert_eq!(
            book.apply(&at(8, Origin::Live, cancelled(1, 10))),
            Err(BookRefusal::SequenceOutOfOrder {
                previous: VenueSequence::new(9),
                sequence: VenueSequence::new(8),
            })
        );
        // A venue restarts its numbering behind a live clear, from which the lower sequence is the new order.
        book.apply(&at(0, Origin::Live, OrderEventKind::Cleared))
            .unwrap();
        book.apply(&at(1, Origin::Live, added(3, Side::Buy, 10_000, 100)))
            .unwrap();
        assert_eq!(
            book.apply(&at(0, Origin::Live, cancelled(3, 100))),
            Err(BookRefusal::SequenceOutOfOrder {
                previous: VenueSequence::new(1),
                sequence: VenueSequence::new(0),
            })
        );
    }

    #[test]
    fn test_a_bare_end_is_neither_checked_against_nor_recorded_as_the_last_live_sequence() {
        let at = |sequence: u32, kind: OrderEventKind| {
            OrderEvent::new(
                InstrumentId::new(7),
                instant(5),
                instant(5),
                VenueSequence::new(sequence),
                Origin::Live,
                true,
                kind,
            )
            .unwrap()
        };
        let mut book = OrderBook::default();
        book.apply(&at(9, added(1, Side::Buy, 10_000, 100)))
            .unwrap();
        let before = book.clone();
        book.apply(&at(8, OrderEventKind::Unchanged)).unwrap();
        book.apply(&at(12, OrderEventKind::Unchanged)).unwrap();
        assert_eq!(book, before);
        book.apply(&at(10, cancelled(1, 40))).unwrap();
        assert_eq!(
            book.apply(&at(9, cancelled(1, 10))),
            Err(BookRefusal::SequenceOutOfOrder {
                previous: VenueSequence::new(10),
                sequence: VenueSequence::new(9),
            })
        );
    }

    /// A print or fill must precede the reductions it executes; one arriving after a reduction counted as a cancel
    /// under its sequence is refused rather than leaving that cancel misread.
    #[test]
    fn test_a_print_after_a_cancel_of_its_sequence_is_refused() {
        let mut book = OrderBook::default();
        book.apply(&live(1, added(1, Side::Sell, 10_000, 300)))
            .unwrap();
        book.apply(&live(2, cancelled(1, 100))).unwrap();
        let before = book.clone();
        let print = OrderEventKind::Traded {
            aggressor: Some(Side::Buy),
            price: price(10_000),
            shares: shares(100),
        };
        let fill = OrderEventKind::Filled {
            order: OrderId::new(1),
            shares: shares(100),
        };
        for kind in [print, fill] {
            assert_eq!(
                book.apply(&live(2, kind)),
                Err(BookRefusal::ExecutionAfterReduction {
                    sequence: VenueSequence::new(2)
                })
            );
            assert_eq!(book, before);
        }
        // The next sequence's print is in order.
        book.apply(&live(3, print)).unwrap();
    }

    #[test]
    fn test_a_live_clear_cancels_what_rested_and_a_snapshot_clear_counts_nothing() {
        let mut book = OrderBook::default();
        for kind in [
            added(1, Side::Buy, 10_000, 100),
            added(2, Side::Buy, 20_000, 50),
            added(3, Side::Sell, 30_000, 70),
        ] {
            book.apply(&live(1, kind)).unwrap();
        }
        let mut snapshot = book.clone();
        snapshot
            .apply(&event(2, Origin::Snapshot, OrderEventKind::Cleared))
            .unwrap();
        assert_eq!(snapshot.flow(), book.flow());
        book.apply(&live(2, OrderEventKind::Cleared)).unwrap();
        let flow = book.flow();
        assert_eq!(flow.cancelled().side(Side::Buy), shares(150));
        assert_eq!(flow.cancelled().side(Side::Sell), shares(70));
        assert_eq!(flow.cancelled_orders().side(Side::Buy).count(), 2);
        assert_eq!(flow.cancelled_orders().side(Side::Sell).count(), 1);
        let print = OrderEventKind::Traded {
            aggressor: None,
            price: price(10_000),
            shares: shares(100),
        };
        assert_eq!(
            book.apply(&live(2, print)),
            Err(BookRefusal::ExecutionAfterReduction {
                sequence: VenueSequence::new(2)
            })
        );
        snapshot.apply(&live(2, print)).unwrap();
    }

    #[test]
    fn test_an_event_received_before_the_venue_stamped_it_is_refused() {
        let refused = OrderEvent::new(
            InstrumentId::new(7),
            instant(10),
            instant(9),
            VenueSequence::new(1),
            Origin::Live,
            true,
            OrderEventKind::Cleared,
        );
        assert_eq!(
            refused,
            Err(ReceivedBeforeVenue {
                venue_time: instant(10),
                known_at: instant(9)
            })
        );
    }
}
