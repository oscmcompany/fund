//! The live interpreter: SIP messages decoded as the laboratory's tape decodes them, held a reorder window and folded,
//! a clock releasing each read due; and the streamed trades kept for the minute bars as REST labels them, the minutes
//! the stream missed read back from REST.

mod markout;

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::sync::{Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, TimeDelta, Utc};

pub use self::markout::CapturedFillRead;
pub(super) use self::markout::capture_opens;
use self::markout::{FillReadQueue, MarkoutQueue};
pub use crate::common::fold::arrival::LateKind as Late;
use crate::common::fold::arrival::{ArrivalBounds, ArrivalLag};
use crate::common::fold::lettered::{self, LetteredQuote, TickRefusal};
use crate::common::fold::order::TapeKey;
use crate::common::fold::read::Read;
use crate::common::fold::{EventFold, FoldEvent, FoldRefusal, refused_outside_session_before_open};
use crate::common::laboratory::entry::trailing_spread;
use crate::common::market::quote_bars::Spread;
use crate::common::market::quote_conditions::{QuoteClass, QuoteLetters};
use crate::common::market::ticks::{Millionths, RefusedCasts};
use crate::common::market::trade_bars::{Correction, MinuteLost, Print, TradeConditions};
use crate::common::market::{Shares, Symbol};
use crate::common::monoid::Tally;
use crate::common::order::{
    DecisionQuote, DecisionQuotes, EntrySpread, Executed, MarkoutHorizon, MarkoutRead, OrderFilled,
    QuoteAbsence,
};
use crate::common::standing::SessionEnding;
use crate::ingest::alpaca::AlpacaTradeOutcome;
use crate::ingest::alpaca::stream::{StreamMessage, StreamedCancel, StreamedCorrection};

use super::minute::{MINUTE, MinuteTape, MinuteUnread, first_print};
use super::{DecisionInterval, decision_before};

/// A decoded event with its place in the tape's order and, when received live, the wall-clock instant it arrived.
#[derive(Debug, Clone, PartialEq)]
pub struct Keyed {
    key: TapeKey,
    event: FoldEvent,
    arrived: Option<DateTime<Utc>>,
}

impl Keyed {
    pub fn event(&self) -> &FoldEvent {
        &self.event
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.key.known_at()
    }

    pub fn arrived(&self) -> Option<DateTime<Utc>> {
        self.arrived
    }

    /// Stamps the wall-clock arrival instant of this event.
    pub fn with_arrived(mut self, arrived: DateTime<Utc>) -> Self {
        self.arrived = Some(arrived);
        self
    }
}

/// Why a streamed message became no event, by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Undecoded {
    /// Filed under a ticker that is no symbol.
    Ticker,
    /// A quote whose conditions withdraw it, which the tape counts and folds nothing for.
    Withdrawn,
    /// A tick the decoding refused, as the tape refuses its row.
    Refused,
    /// A quote or print stamped before the open, which the fold takes only in session, so never held.
    BeforeOpen,
}

/// The count of undecoded messages, outside those stamped before the open, at which the stream first warns; it warns
/// again at each doubling.
const UNDECODED_WARNING: u64 = 1_000;

impl Undecoded {
    /// Whether a message undecoded for this cause counts toward the warning; one before the open is expected.
    fn mounts(self) -> bool {
        match self {
            Self::Ticker | Self::Withdrawn | Self::Refused => true,
            Self::BeforeOpen => false,
        }
    }
}

/// The messages of `undecoded` that count toward its warning.
pub fn mounting(undecoded: &Tally<Undecoded>) -> u64 {
    undecoded
        .counts()
        .iter()
        .filter(|(cause, _)| cause.mounts())
        .map(|(_, count)| count.get())
        .sum()
}

/// Whether undecoded messages mounting from `before` to `after` cross a warning.
pub fn crosses_warning(before: u64, after: u64) -> bool {
    warnings_through(after) > warnings_through(before)
}

/// How many warnings `count` undecoded messages have crossed.
fn warnings_through(count: u64) -> u32 {
    match count / UNDECODED_WARNING {
        0 => 0,
        multiple => multiple.ilog2() + 1,
    }
}

/// What the stream sends the session: its first subscription's instant or a later one's, a frame's events, or the
/// stream's loss at an instant.
#[derive(Debug, Clone, PartialEq)]
pub enum Streamed {
    Subscribed { at: DateTime<Utc> },
    Resubscribed { at: DateTime<Utc> },
    Events(Vec<Keyed>),
    Lost { at: DateTime<Utc> },
}

/// Sends a frame's `events` to the session, sending nothing for a frame that decoded none; an error means the session
/// has stopped listening.
pub fn send_events(
    sender: &tokio::sync::mpsc::UnboundedSender<Streamed>,
    events: Vec<Keyed>,
) -> Result<(), tokio::sync::mpsc::error::SendError<Streamed>> {
    match events.is_empty() {
        true => Ok(()),
        false => sender.send(Streamed::Events(events)),
    }
}

fn millionths(value: Option<Millionths>) -> Option<i128> {
    value.map(|value| i128::from(value.value()))
}

/// Reads stream messages for the fold's names, and keeps the trades of the names the minute bars are built for.
#[derive(Debug, Clone)]
pub struct Decoder {
    names: BTreeSet<Symbol>,
    bars: BTreeSet<Symbol>,
    letters: QuoteLetters,
    conditions: TradeConditions,
    open: DateTime<Utc>,
}

impl Decoder {
    /// A decoder of the fold's `names` for a session opening at `open`, keeping `bars`' trades, reading quote letters
    /// through `letters` and trade letters through `conditions`, the tables the tape reads them by.
    pub fn new(
        names: BTreeSet<Symbol>,
        bars: BTreeSet<Symbol>,
        letters: QuoteLetters,
        conditions: TradeConditions,
        open: DateTime<Utc>,
    ) -> Self {
        Self {
            names,
            bars,
            letters,
            conditions,
            open,
        }
    }

    /// The open of the session the decoder reads for.
    pub fn open(&self) -> DateTime<Utc> {
        self.open
    }

    /// The names the stream subscribes to: the fold's and the bars'.
    pub fn subscribed(&self) -> Vec<Symbol> {
        self.names.union(&self.bars).cloned().collect()
    }

    /// A frame's events for the fold, in the order sent, with each message that became none tallied, a quote or print
    /// before the open among them, and each value that did not cast counted into `casts` as the archive counts it;
    /// trades, cancels and corrections of the bars' names go to `tape`, with the latest stamp among its quotes and
    /// trades.
    pub fn frame(
        &self,
        messages: Vec<StreamMessage>,
        tape: &StreamedTape,
        undecoded: &mut Tally<Undecoded>,
        casts: &mut RefusedCasts,
    ) -> Vec<Keyed> {
        let mut events = Vec::new();
        let mut delivered: Option<DateTime<Utc>> = None;
        for message in messages {
            match message {
                StreamMessage::Quote(quote) => {
                    casts.absorb(&quote.refused);
                    let tick = quote.tick;
                    delivered = delivered.max(tick.timestamp);
                    let Ok(symbol) = Symbol::new(&tick.ticker) else {
                        undecoded.add(Undecoded::Ticker);
                        continue;
                    };
                    if !self.names.contains(&symbol) {
                        continue;
                    }
                    let sides = [
                        millionths(tick.bid_price),
                        millionths(tick.ask_price),
                        millionths(tick.bid_size),
                        millionths(tick.ask_size),
                    ];
                    match lettered::quote_event(symbol.clone(), &tick, &self.letters) {
                        Ok(LetteredQuote::Event(event)) => {
                            let class = match &event {
                                FoldEvent::Halt(update) => QuoteClass::Halt(update.halt()),
                                FoldEvent::Quote(_)
                                | FoldEvent::Print(_)
                                | FoldEvent::Depth(_)
                                | FoldEvent::Clock(_) => QuoteClass::Touch,
                            };
                            let known_at =
                                tick.timestamp.expect("a decoded quote carries its stamp");
                            events.push(Keyed {
                                key: TapeKey::quote(known_at, symbol, sides, class),
                                event,
                                arrived: None,
                            });
                        }
                        Ok(LetteredQuote::Withdrawn(_)) => undecoded.add(Undecoded::Withdrawn),
                        Err(_) => undecoded.add(Undecoded::Refused),
                    }
                }
                StreamMessage::Trade(trade) => {
                    casts.absorb(&trade.refused);
                    delivered = delivered.max(trade.tick.timestamp);
                    let Ok(symbol) = Symbol::new(&trade.tick.ticker) else {
                        undecoded.add(Undecoded::Ticker);
                        continue;
                    };
                    if self.bars.contains(&symbol) {
                        tape.push(trade.tick.id, trade.outcome);
                    }
                    if !self.names.contains(&symbol) {
                        continue;
                    }
                    match lettered::print_event(symbol.clone(), &trade.tick, &self.conditions) {
                        Ok(print) => events.push(Keyed {
                            key: TapeKey::print(&print),
                            event: FoldEvent::Print(print),
                            arrived: None,
                        }),
                        Err(TickRefusal::NoSipStamp)
                        | Err(TickRefusal::Letters(_))
                        | Err(TickRefusal::NoPrice)
                        | Err(TickRefusal::NoSize { .. })
                        | Err(TickRefusal::NoShares) => undecoded.add(Undecoded::Refused),
                    }
                }
                StreamMessage::Correction(correction) => {
                    casts.absorb(&correction.corrected.refused);
                    tape.correct(correction);
                }
                StreamMessage::Cancel(cancel) => tape.cancel(&cancel),
                StreamMessage::Success { .. }
                | StreamMessage::Error { .. }
                | StreamMessage::Subscription
                | StreamMessage::Unread => {}
            }
        }
        if let Some(delivered) = delivered {
            tape.delivered(delivered);
        }
        // Before the open no quote or print is held, so a stream opened early holds no backlog of quotes; a pause or
        // resumption passes to the fold, which alone holds the pause window and refuses one before it.
        let decoded = events.len();
        events.retain(|keyed| {
            !refused_outside_session_before_open(&keyed.event, keyed.key.known_at(), self.open)
        });
        for _ in events.len()..decoded {
            undecoded.add(Undecoded::BeforeOpen);
        }
        events
    }
}

/// A held event, ordered and compared by its place in the tape and then by arrival, which no two share.
#[derive(Debug, Clone)]
struct Held {
    keyed: Keyed,
    arrival: u64,
}

impl PartialEq for Held {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Held {}

impl Ord for Held {
    fn cmp(&self, other: &Self) -> Ordering {
        (&self.keyed.key, self.arrival).cmp(&(&other.keyed.key, other.arrival))
    }
}

impl PartialOrd for Held {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// The session's fold fed by the stream: events held for the session's reorder window so one late within it still
/// folds in the tape's order, a clock released behind them, arrival lag tallied per event folded or refused out of
/// order, the instant the stream was last lost, and fills waiting for their markouts, each read at its instant between
/// the events either side of it.
#[derive(Debug, Clone)]
pub struct LiveFold {
    fold: EventFold,
    bounds: ArrivalBounds,
    held: BinaryHeap<Reverse<Held>>,
    arrivals: u64,
    /// Every instant the stream was lost at, so a markout reads only the losses before its own instant.
    losses: BTreeSet<DateTime<Utc>>,
    late: Tally<Late>,
    /// Arrival lag and late counts accumulated since the last `take_arrival_lag`.
    arrival_lag: ArrivalLag,
    /// The place of the latest event folded, behind which one of the same instant folds misplaced.
    folded: Option<TapeKey>,
    markouts: MarkoutQueue,
    fill_reads: FillReadQueue,
}

impl LiveFold {
    /// The live interpreter of `fold` under cold-start bounds (`read_delay / 2`, or zero when unforecast).
    pub fn new(fold: EventFold) -> Self {
        let bounds = ArrivalBounds::cold_start(fold.point_in_time().read_delay());
        Self::with_bounds(fold, bounds)
    }

    /// The live interpreter of `fold` under explicit `bounds` (derived from prior arrival lag or replayed from the
    /// journal).
    pub fn with_bounds(fold: EventFold, bounds: ArrivalBounds) -> Self {
        Self {
            fold,
            bounds,
            held: BinaryHeap::new(),
            arrivals: 0,
            losses: BTreeSet::new(),
            late: Tally::default(),
            arrival_lag: ArrivalLag::default(),
            folded: None,
            markouts: MarkoutQueue::default(),
            fill_reads: FillReadQueue::default(),
        }
    }

    pub fn bounds(&self) -> ArrivalBounds {
        self.bounds
    }

    /// Sets the fold's pre-open pause window at the stream's first subscription instant; a resubscription after a loss
    /// moves nothing, so the session needs no call for one.
    pub fn subscribed(&mut self, at: DateTime<Utc>) {
        self.fold.set_pause_window_start(at);
    }

    /// Drains the arrival lag tallied since the last call, returning `None` when nothing was observed.
    pub fn take_arrival_lag(&mut self) -> Option<ArrivalLag> {
        match self.arrival_lag.is_empty() {
            true => None,
            false => Some(std::mem::take(&mut self.arrival_lag)),
        }
    }

    /// Waits to read `filled`'s touch of `symbol` `horizon` after the fill, or marks it missed when the fold has
    /// already passed that instant.
    pub fn mark(&mut self, symbol: Symbol, filled: OrderFilled, horizon: MarkoutHorizon) {
        self.markouts
            .push(symbol, filled, horizon, self.fold.folded_through());
    }

    /// Queues an executed order to capture its touches from `opens` through the horizon after its close, the instants
    /// its fills can be marked out at, and to read its fills once the fold has crossed them.
    pub fn queue_fill_read(
        &mut self,
        executed: Executed,
        horizon: MarkoutHorizon,
        opens: DateTime<Utc>,
    ) {
        self.fill_reads
            .push(executed, horizon, opens, self.fold.folded_through());
    }

    /// Orders whose span the fold has crossed, held until a broker read takes them.
    pub fn ready_fill_reads(&self) -> &[CapturedFillRead] {
        self.fill_reads.ready()
    }

    /// Drains orders whose span the fold has crossed.
    pub fn take_ready_fill_reads(&mut self) -> Vec<CapturedFillRead> {
        self.fill_reads.take_ready()
    }

    /// Drains orders whose span the fold had not crossed, with what they captured, for the close read.
    pub fn take_pending_fill_reads(&mut self) -> Vec<CapturedFillRead> {
        self.fill_reads.take_pending()
    }

    /// Records a markout computed from a captured fill-read touch so it drains with `markouts()`.
    pub fn record_markout(&mut self, markout: MarkoutRead) {
        self.markouts.record(markout);
    }

    /// Reads the touch for every markout due at or before `through`, which no event stamped after it has changed, under
    /// only the stream's losses before its own instant.
    fn read_markouts(&mut self, through: DateTime<Utc>) {
        let fold = &self.fold;
        let losses = &self.losses;
        self.markouts.read_due(through, |due, symbol| {
            let quotes = FoldQuotes {
                fold,
                lost: losses.range(..due).next_back().copied(),
            };
            quotes.decision_quote(symbol)
        });
    }

    /// Captures the touch at `through` of every queued order whose span has opened, before any later event folds, split
    /// at each loss of the stream inside it, since the instants after a loss read it lost.
    fn capture_fill_reads(&mut self, through: DateTime<Utc>) {
        let fold = &self.fold;
        let losses = &self.losses;
        let splits: Vec<_> = self
            .fill_reads
            .capturing_from()
            .filter(|from| *from < through)
            .map(|from| losses.range(from..through).copied().collect())
            .unwrap_or_default();
        for split in splits.into_iter().chain([through]) {
            self.fill_reads.capture_due(split, |from, symbol| {
                let quotes = FoldQuotes {
                    fold,
                    lost: losses.range(..from).next_back().copied(),
                };
                quotes.decision_quote(symbol)
            });
        }
    }

    /// The markouts read since the last call, in the order they were read.
    pub fn markouts(&mut self) -> Vec<MarkoutRead> {
        self.markouts.take_marked()
    }

    /// Every markout read or missed and every one still waiting, which the run's stop, ending its session as `ending`,
    /// leaves unread, ended at the instant the fold last folded through, or at `stopped` when it folded nothing.
    pub fn end_markouts(
        &mut self,
        stopped: DateTime<Utc>,
        ending: SessionEnding,
    ) -> Vec<MarkoutRead> {
        let ended_at = self.fold.folded_through().unwrap_or(stopped);
        self.markouts.end(ended_at, ending)
    }

    /// Holds `events` and then folds, as `tick` does at `now`.
    pub fn receive(&mut self, events: Vec<Keyed>, now: DateTime<Utc>, emit: impl FnMut(Read)) {
        self.hold(events);
        self.tick(now, emit);
    }

    /// Holds `events` for the window, folding none of them until the next `tick`.
    pub fn hold(&mut self, events: Vec<Keyed>) {
        for keyed in events {
            self.arrivals += 1;
            self.held.push(Reverse(Held {
                keyed,
                arrival: self.arrivals,
            }));
        }
    }

    /// Folds every held event stamped at least the window before `now`, in the tape's order, then a clock at that
    /// instant, emitting each read released.
    pub fn tick(&mut self, now: DateTime<Utc>, mut emit: impl FnMut(Read)) {
        let window = self.bounds.window();
        let through = now - window;
        while let Some(Reverse(held)) = self.held.peek()
            && held.keyed.key.known_at() <= through
        {
            let Some(Reverse(held)) = self.held.pop() else {
                break;
            };
            // A markout or fill read due before this event reads the touch the event is about to change.
            if let Some(before) = held
                .keyed
                .key
                .known_at()
                .checked_sub_signed(TimeDelta::nanoseconds(1))
            {
                self.read_markouts(before);
                self.capture_fill_reads(before);
            }
            let after_read = self
                .fold
                .released_through()
                .is_some_and(|released| held.keyed.key.known_at() <= released);
            let misplaced = self
                .folded
                .as_ref()
                .is_some_and(|folded| held.keyed.key < *folded);
            // An event no stream stamped arrived at no measured instant, so no lag is recorded for it.
            let lag = held
                .keyed
                .arrived
                .map(|arrived| arrived - held.keyed.key.known_at());
            match self.fold.apply(&held.keyed.event, &mut emit) {
                Ok(_) => {
                    record_lag(&mut self.arrival_lag, lag);
                    match (after_read, misplaced) {
                        (true, true | false) => {
                            self.late.add(Late::AfterRead);
                            self.arrival_lag.record_late(Late::AfterRead);
                        }
                        (false, true) => {
                            self.late.add(Late::Misplaced);
                            self.arrival_lag.record_late(Late::Misplaced);
                        }
                        (false, false) => {}
                    }
                    self.folded = self.folded.take().max(Some(held.keyed.key));
                }
                Err(FoldRefusal::OutOfOrder { .. }) => {
                    // The window's own refusals are the lag's tail, so leaving them out would shrink the next window.
                    record_lag(&mut self.arrival_lag, lag);
                    self.late.add(Late::OutOfOrder);
                    self.arrival_lag.record_late(Late::OutOfOrder);
                }
                Err(FoldRefusal::OutsideSession { .. } | FoldRefusal::BeforeHaltWindow { .. }) => {
                    self.late.add(Late::OutsideSession);
                    self.arrival_lag.record_late(Late::OutsideSession);
                }
                Err(FoldRefusal::NotAMember { .. }) => {
                    self.late.add(Late::NotAMember);
                    self.arrival_lag.record_late(Late::NotAMember);
                }
            }
        }
        self.fold
            .apply(&FoldEvent::Clock(through), &mut emit)
            .expect("a clock is never refused");
        self.read_markouts(through);
        self.capture_fill_reads(through);
    }

    /// When the next held event leaves the window or the next read, markout or fill read falls due behind it,
    /// whichever is first.
    pub fn next_wake(&self) -> Option<DateTime<Utc>> {
        let held = self
            .held
            .peek()
            .map(|Reverse(held)| held.keyed.key.known_at());
        let markout = self.markouts.next_due();
        let fill_read = self.fill_reads.next_due();
        held.into_iter()
            .chain(self.fold.next_due())
            .chain(markout)
            .chain(fill_read)
            .min()
            .map(|instant| instant + self.bounds.window())
    }

    /// How long after its instant a read may be released and still be decided, derived from arrival lag or cold start.
    pub fn stale_after(&self) -> TimeDelta {
        self.bounds.stale_after()
    }

    /// Marks the stream lost at `at`: no name has a quote for its orders until one stamped after it folds.
    pub fn lost(&mut self, at: DateTime<Utc>) {
        self.losses.insert(at);
    }

    /// Events that did not fold where they belonged, by kind.
    pub fn late(&self) -> &Tally<Late> {
        &self.late
    }

    pub fn fold(&self) -> &EventFold {
        &self.fold
    }

    /// The trailing spread a decision measures for `symbol` off its trigger, the value a read of it would hold, from
    /// the fold as it stands; measured for a name the fold only watches too, and none before its first valid quote or
    /// while it holds no standing touch.
    pub fn trailing_spread(&self, symbol: &Symbol) -> Option<Spread> {
        let touch = self.fold.touch(symbol).standing()?;
        let basis_points = self.fold.mean_spread(symbol)?;
        trailing_spread(basis_points, touch.bid().ticks() + touch.ask().ticks())
    }

    /// The quotes a decision's orders journal, the fold's touches with the stream's loss applied.
    pub fn quotes(&self) -> FoldQuotes<'_> {
        FoldQuotes {
            fold: &self.fold,
            lost: self.losses.last().copied(),
        }
    }
}

/// The fold's touch for each name, the quote in force's one home, unquoted for a name whose quote was stamped before
/// the stream was last lost.
#[derive(Debug, Clone, Copy)]
pub struct FoldQuotes<'a> {
    fold: &'a EventFold,
    lost: Option<DateTime<Utc>>,
}

/// Records `lag` into `arrival_lag` when the event was stamped on arrival.
fn record_lag(arrival_lag: &mut ArrivalLag, lag: Option<TimeDelta>) {
    if let Some(lag) = lag {
        arrival_lag.record(lag);
    }
}

fn quoted_at(quote: DecisionQuote) -> Option<DateTime<Utc>> {
    match quote {
        DecisionQuote::Quoted(last) => Some(last.quoted_at()),
        DecisionQuote::OneSided { quoted_at } | DecisionQuote::Crossed { quoted_at, .. } => {
            Some(quoted_at)
        }
        DecisionQuote::Unquoted { .. } => None,
    }
}

impl FoldQuotes<'_> {
    /// `touch` as an order may read it, unquoted when it was stamped at or before the stream was last lost; a touch
    /// already unquoted keeps its own cause.
    pub fn after_loss(&self, touch: DecisionQuote) -> DecisionQuote {
        match (self.lost, quoted_at(touch)) {
            (Some(since), Some(latest)) if latest <= since => DecisionQuote::Unquoted {
                cause: QuoteAbsence::StreamLost { since },
            },
            (Some(_), Some(_)) | (None, _) | (_, None) => touch,
        }
    }
}

impl DecisionQuotes for FoldQuotes<'_> {
    fn decision_quote(&self, symbol: &Symbol) -> DecisionQuote {
        self.after_loss(self.fold.touch(symbol))
    }

    /// The fold holds touches alone, so no decision priced an entry.
    fn entry_spread(&self, _: &Symbol) -> EntrySpread {
        EntrySpread::Unpriced
    }
}

/// Why a cancel or correction withdrew nothing, by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unmatched {
    /// It names no trade id, or a ticker that is no symbol.
    Unnamed,
    /// The trade it names is not held: older than the tape keeps, or never streamed.
    Unheld,
}

/// Where a kept trade stands: its stamp, then its arrival.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    stamp: DateTime<Utc>,
    arrival: u64,
}

impl Place {
    /// Before every trade stamped at `stamp`, as a range's bound.
    fn before(stamp: DateTime<Utc>) -> Self {
        Self { stamp, arrival: 0 }
    }
}

/// The code of the exchange a trade printed on, as the stream spells it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ExchangeCode(String);

/// A trade's name, the exchange it printed on and the id that exchange gave it, by which a cancel or correction names
/// it; an id is unique only within one name's prints on one exchange.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Named {
    symbol: Symbol,
    exchange: Option<ExchangeCode>,
    id: u64,
}

impl Named {
    fn new(symbol: Symbol, exchange: Option<String>, id: u64) -> Self {
        Self {
            symbol,
            exchange: exchange.map(ExchangeCode),
            id,
        }
    }
}

/// A span the stream was down: from the start of the minute holding the latest trade it had delivered, so a trade of
/// that minute in flight at the loss is read back, until it subscribed again, open while down.
#[derive(Debug, Clone, Copy)]
struct Down {
    since: DateTime<Utc>,
    until: Option<DateTime<Utc>>,
}

/// The stream's trades of the bars' names by stamp and arrival, with each trade's place by its id, the spans the
/// stream was down and the latest stamp it has delivered.
#[derive(Debug)]
struct Prints {
    by_stamp: BTreeMap<Place, (Option<Named>, AlpacaTradeOutcome)>,
    by_id: BTreeMap<Named, Place>,
    arrivals: u64,
    unmatched: Tally<Unmatched>,
    refused: u64,
    down: Vec<Down>,
    delivered: Option<DateTime<Utc>>,
    /// The latest stamp among the trades kept, which a quote stamped later does not advance.
    traded: Option<DateTime<Utc>>,
    /// Each minute some of whose trades were let go for age, with the stamp of the trade whose arrival first let one
    /// go; trades go oldest first, so a minute before one listed holds none of its own.
    let_go: BTreeMap<DateTime<Utc>, DateTime<Utc>>,
}

impl Prints {
    /// How much of `[start, end)` the stream holds; a down span touches every minute it overlaps in any part, and a
    /// range whose start's minute or a later one had trades let go for age has lost trades.
    fn coverage(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> Coverage {
        let touched = self.down.iter().find(|down| {
            down.since < end
                && down
                    .until
                    .is_none_or(|until| start < minute_of(until) + MINUTE)
        });
        let discarded = self.let_go.range(minute_of(start)..).next();
        match (touched, discarded, self.delivered) {
            (Some(down), _, _) => Coverage::Down { since: down.since },
            (None, Some((_, at)), _) => Coverage::Discarded { at: *at },
            (None, None, Some(delivered)) if delivered >= end => Coverage::Streamed,
            (None, None, delivered) => Coverage::Undelivered { delivered },
        }
    }

    /// Every kept trade of `symbols` stamped in `[start, end)`.
    fn kept(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Vec<AlpacaTradeOutcome> {
        self.by_stamp
            .range(Place::before(start)..Place::before(end))
            .map(|(_, (_, outcome))| outcome)
            .filter(|outcome| match outcome {
                AlpacaTradeOutcome::Print { print, .. } => symbols.contains(print.symbol()),
                AlpacaTradeOutcome::Refused(_) => false,
            })
            .cloned()
            .collect()
    }
}

/// A range as the stream holds it: its kept trades when delivered past it or not yet, or the trades it lost there.
#[derive(Debug)]
enum Hold {
    Streamed(Vec<AlpacaTradeOutcome>),
    Undelivered {
        delivered: Option<DateTime<Utc>>,
        kept: Vec<AlpacaTradeOutcome>,
    },
    Lost(MinuteLost),
}

/// How much of a range the stream holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coverage {
    /// Delivered past the range's end with no down span touching any of its minutes.
    Streamed,
    /// Not yet delivered past the range's end.
    Undelivered { delivered: Option<DateTime<Utc>> },
    /// A down span from `since` touches one of its minutes.
    Down { since: DateTime<Utc> },
    /// Trades stamped in it, or after it, were let go for age on a trade stamped `at` arriving.
    Discarded { at: DateTime<Utc> },
}

/// The stream's trades of the bars' names served as REST serves a minute's trades, a cancel withdrawing its trade
/// and a correction withdrawing the original and standing its corrected record at the original's stamp, as REST's
/// update labels do, beside the spans the stream was down. Trades are held until `release_before` lets go of minutes
/// already built and rechecked.
#[derive(Debug)]
pub struct StreamedTape {
    prints: Mutex<Prints>,
}

impl StreamedTape {
    /// A tape down from the start of `since`'s minute until the stream first subscribes.
    pub fn new(since: DateTime<Utc>) -> Self {
        Self {
            prints: Mutex::new(Prints {
                by_stamp: BTreeMap::new(),
                by_id: BTreeMap::new(),
                arrivals: 0,
                unmatched: Tally::default(),
                refused: 0,
                down: vec![Down {
                    since: minute_of(since),
                    until: None,
                }],
                delivered: None,
                traded: None,
                let_go: BTreeMap::new(),
            }),
        }
    }

    /// Drops every kept trade stamped strictly before `before`, recording `at` as when those minutes were let go.
    pub fn release_before(&self, before: DateTime<Utc>, at: DateTime<Utc>) {
        let mut prints = self.lock();
        while let Some((oldest, _)) = prints.by_stamp.first_key_value()
            && oldest.stamp < before
        {
            let Some((place, (named, _))) = prints.by_stamp.pop_first() else {
                break;
            };
            prints.let_go.entry(minute_of(place.stamp)).or_insert(at);
            if let Some(named) = named
                && prints.by_id.get(&named) == Some(&place)
            {
                prints.by_id.remove(&named);
            }
        }
    }

    /// Records that the stream has delivered a message stamped `at`.
    pub fn delivered(&self, at: DateTime<Utc>) {
        let mut prints = self.lock();
        prints.delivered = prints.delivered.max(Some(at));
    }

    /// Opens a down span, unless one is open, from the start of the minute holding the later of the latest trade kept
    /// and the last subscription, else `now`; a quote does not move it, since an earlier trade may be in flight.
    pub fn lost(&self, now: DateTime<Utc>) {
        let mut prints = self.lock();
        let open = prints.down.last().is_some_and(|down| down.until.is_none());
        if !open {
            let subscribed = prints.down.last().and_then(|down| down.until);
            let since = minute_of(prints.traded.max(subscribed).unwrap_or(now));
            prints.down.push(Down { since, until: None });
        }
    }

    /// Closes the open down span, if any, at `at`, when the stream subscribed again.
    pub fn subscribed(&self, at: DateTime<Utc>) {
        if let Some(down) = self.lock().down.last_mut()
            && down.until.is_none()
        {
            down.until = Some(at);
        }
    }

    /// How much of `[start, end)` the stream holds.
    #[cfg(test)]
    fn coverage(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> Coverage {
        self.lock().coverage(start, end)
    }

    /// Every kept trade of `symbols` stamped in `[start, end)`, whatever the stream has delivered of it.
    #[cfg(test)]
    pub(crate) fn kept(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Vec<AlpacaTradeOutcome> {
        self.lock().kept(symbols, start, end)
    }

    /// `[start, end)` as the stream holds it, its coverage and its kept trades of `symbols` read under one lock, so no
    /// trade let go between the two is served as streamed.
    fn hold(&self, symbols: &[Symbol], start: DateTime<Utc>, end: DateTime<Utc>) -> Hold {
        let prints = self.lock();
        match prints.coverage(start, end) {
            Coverage::Streamed => Hold::Streamed(prints.kept(symbols, start, end)),
            Coverage::Undelivered { delivered } => Hold::Undelivered {
                delivered,
                kept: prints.kept(symbols, start, end),
            },
            Coverage::Down { since } => Hold::Lost(MinuteLost::StreamDown { since }),
            Coverage::Discarded { at } => Hold::Lost(MinuteLost::Discarded { at }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Prints> {
        self.prints.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps a streamed trade of id `id`; a refused one is counted, since it has no stamp to serve it at.
    pub fn push(&self, id: Option<u64>, outcome: AlpacaTradeOutcome) {
        let mut prints = self.lock();
        let (symbol, exchange, stamp) = match &outcome {
            AlpacaTradeOutcome::Print { print, origin, .. } => (
                print.symbol().clone(),
                origin.exchange.clone(),
                print.timestamp(),
            ),
            AlpacaTradeOutcome::Refused(_) => {
                prints.refused += 1;
                return;
            }
        };
        let named = id.map(|id| Named::new(symbol, exchange, id));
        prints.traded = prints.traded.max(Some(stamp));
        Self::keep(&mut prints, stamp, named, outcome);
    }

    fn keep(
        prints: &mut Prints,
        stamp: DateTime<Utc>,
        named: Option<Named>,
        outcome: AlpacaTradeOutcome,
    ) {
        prints.arrivals += 1;
        let place = Place {
            stamp,
            arrival: prints.arrivals,
        };
        if let Some(named) = &named {
            prints.by_id.insert(named.clone(), place);
        }
        prints.by_stamp.insert(place, (named, outcome));
    }

    /// Withdraws the trade `named` names, returning where it stood.
    fn withdraw(prints: &mut Prints, named: &Named) -> Option<Place> {
        let place = prints.by_id.get(named).copied()?;
        match prints.by_stamp.get_mut(&place) {
            Some((_, AlpacaTradeOutcome::Print { correction, .. })) => {
                *correction = Correction::Withdrawn;
            }
            Some((_, AlpacaTradeOutcome::Refused(_))) | None => {}
        }
        Some(place)
    }

    pub fn cancel(&self, cancel: &StreamedCancel) {
        let mut prints = self.lock();
        let named = Symbol::new(&cancel.ticker)
            .ok()
            .zip(cancel.id)
            .map(|(symbol, id)| Named::new(symbol, cancel.exchange.clone(), id));
        let unmatched = match named {
            None => Some(Unmatched::Unnamed),
            Some(named) => {
                Self::withdraw(&mut prints, &named).map_or(Some(Unmatched::Unheld), |_| None)
            }
        };
        if let Some(unmatched) = unmatched {
            prints.unmatched.add(unmatched);
        }
    }

    pub fn correct(&self, correction: StreamedCorrection) {
        let mut prints = self.lock();
        let named = Symbol::new(&correction.ticker)
            .ok()
            .zip(correction.original);
        let Some((symbol, original)) = named else {
            prints.unmatched.add(Unmatched::Unnamed);
            return;
        };
        // A correction is reported by the exchange the original printed on.
        let exchange = correction.corrected.tick.exchange.clone();
        let original = Named::new(symbol.clone(), exchange.clone(), original);
        let Some(Place { stamp, .. }) = Self::withdraw(&mut prints, &original) else {
            prints.unmatched.add(Unmatched::Unheld);
            return;
        };
        let corrected = match correction.corrected.outcome {
            AlpacaTradeOutcome::Print {
                print,
                tape,
                letters,
                correction,
                origin,
            } => AlpacaTradeOutcome::Print {
                print: Print::new(
                    symbol.clone(),
                    stamp,
                    print.price(),
                    match &print {
                        Print::Trade(trade) => trade.size(),
                        Print::Unsized { .. } => Shares::default(),
                    },
                ),
                tape,
                letters,
                correction,
                origin,
            },
            AlpacaTradeOutcome::Refused(_) => {
                prints.refused += 1;
                return;
            }
        };
        let named = correction
            .corrected
            .tick
            .id
            .map(|id| Named::new(symbol, exchange, id));
        Self::keep(&mut prints, stamp, named, corrected);
    }

    /// Cancels and corrections that withdrew nothing, by kind.
    pub fn unmatched(&self) -> Tally<Unmatched> {
        self.lock().unmatched.clone()
    }

    /// Streamed trades and corrected records refused as REST rows, which no minute bar holds.
    pub fn refused(&self) -> u64 {
        self.lock().refused
    }
}

/// The start of the minute holding `instant`.
fn minute_of(instant: DateTime<Utc>) -> DateTime<Utc> {
    decision_before(instant, DecisionInterval::OneMinute)
}

/// The streamed tape with the minutes the stream was down across, or whose trades it let go for age, read back from
/// `rest`, so no minute missing trades is served as whole.
#[derive(Debug)]
pub struct GapFilled<'a, R> {
    streamed: &'a StreamedTape,
    rest: &'a R,
}

impl<'a, R: MinuteTape> GapFilled<'a, R> {
    pub fn new(streamed: &'a StreamedTape, rest: &'a R) -> Self {
        Self { streamed, rest }
    }

    /// `rest`'s trades for a range the stream `lost` trades of, its failure kept as the range unfilled.
    async fn read_back(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        lost: MinuteLost,
    ) -> Result<Vec<AlpacaTradeOutcome>, MinuteUnread> {
        self.rest
            .trades_between(symbols, start, end)
            .await
            .map_err(|unread| match unread {
                MinuteUnread::Fetch(error) | MinuteUnread::Unfilled { error, .. } => {
                    MinuteUnread::Unfilled { lost, error }
                }
                MinuteUnread::Undelivered { .. } => unread,
            })
    }
}

impl<R: MinuteTape> MinuteTape for GapFilled<'_, R> {
    async fn trades_between(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<AlpacaTradeOutcome>, MinuteUnread> {
        match self.streamed.hold(symbols, start, end) {
            Hold::Streamed(trades) => Ok(trades),
            Hold::Undelivered { delivered, .. } => {
                Err(MinuteUnread::Undelivered { delivered, end })
            }
            Hold::Lost(lost) => self.read_back(symbols, start, end, lost).await,
        }
    }

    async fn first_print_between(
        &self,
        symbols: &[Symbol],
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, MinuteUnread> {
        match self.streamed.hold(symbols, start, end) {
            Hold::Streamed(trades) | Hold::Undelivered { kept: trades, .. } => {
                Ok(first_print(&trades))
            }
            Hold::Lost(lost) => self
                .read_back(symbols, start, end, lost)
                .await
                .map(|trades| first_print(&trades)),
        }
    }
}

/// `event` placed by its own stamp and name: a quote by the millionths its sides hold, a print by its fields.
#[cfg(test)]
pub(crate) fn keyed(event: FoldEvent) -> Keyed {
    use crate::common::fold::event::QuoteSides;
    use crate::common::market::Price;
    let units = |price: Price| Some(i128::from(price.ticks()));
    let shares = |shares: Shares| Some(i128::from(shares.units()));
    let key = match &event {
        FoldEvent::Quote(update) => {
            let sides = match update.sides() {
                QuoteSides::TwoSided(sides) => [
                    units(sides.bid()),
                    units(sides.ask()),
                    shares(sides.bid_size()),
                    shares(sides.ask_size()),
                ],
                QuoteSides::Crossed(crossed) => {
                    [units(crossed.bid()), units(crossed.ask()), None, None]
                }
                QuoteSides::OneSided => [None; 4],
            };
            TapeKey::quote(
                update.known_at(),
                update.symbol().clone(),
                sides,
                QuoteClass::Touch,
            )
        }
        FoldEvent::Halt(update) => TapeKey::quote(
            update.known_at(),
            update.symbol().clone(),
            [None; 4],
            QuoteClass::Halt(update.halt()),
        ),
        FoldEvent::Print(print) => TapeKey::print(print),
        FoldEvent::Depth(_) | FoldEvent::Clock(_) => panic!("only quotes and prints stream"),
    };
    Keyed {
        key,
        event,
        arrived: None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::{NonZeroU16, NonZeroU32};

    use chrono::{NaiveDate, NaiveTime};

    use super::*;
    use crate::common::fold::Members;
    use crate::common::fold::context::{DailyLookback, SessionContext};
    use crate::common::fold::event::{QuoteSides, QuoteUpdate};
    use crate::common::fold::halt::{HaltRule, HaltSignal, HaltState};
    use crate::common::fold::market::listed;
    use crate::common::fold::timing::{
        EntryWindow, ForecastTiming, Horizon, KnownAtSource, PointInTime, ReadDelay,
    };
    use crate::common::market::Price;
    use crate::common::market::industry::Industry;
    use crate::common::order::{FillId, Marked};
    use crate::common::time::SessionDate;
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::{TradingCalendar, TradingSession};
    use crate::ingest::alpaca::stream::read_frame;
    use crate::laboratory::tape::tests::quote_letters;

    /// Undecoded messages warn on reaching a thousand and on each doubling after, counting every cause but a message
    /// stamped before the open.
    #[test]
    fn test_undecoded_messages_warn_at_a_thousand_and_each_doubling() {
        let crossed = [
            (0, 999),
            (999, 1_000),
            (1_000, 1_999),
            (1_999, 2_000),
            (2_000, 3_999),
            (3_999, 4_000),
            (0, 5_000),
            (4_000, 7_999),
        ]
        .map(|(before, after)| crosses_warning(before, after));
        assert_eq!(
            crossed,
            [false, true, false, true, false, true, true, false]
        );
        let mut undecoded = Tally::default();
        for cause in [
            Undecoded::Ticker,
            Undecoded::Withdrawn,
            Undecoded::Refused,
            Undecoded::BeforeOpen,
            Undecoded::BeforeOpen,
        ] {
            undecoded.add(cause);
        }
        assert_eq!(mounting(&undecoded), 3);
    }

    fn at(text: &str) -> DateTime<Utc> {
        format!("2026-10-07T{text}Z").parse().unwrap()
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// A fold of 2026-10-07 trading AAA, watching BBB, reading a second after each update, under conditions alone.
    fn fold() -> EventFold {
        fold_under(ForecastTiming::Under {
            read_delay: ReadDelay::from_milliseconds(1_000),
            longest_horizon: Horizon::After(NonZeroU32::new(60).unwrap()),
        })
    }

    /// The same fold under `forecasting`.
    fn fold_under(forecasting: ForecastTiming) -> EventFold {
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
        let context = SessionContext::new(
            &DailyLookback::before(&calendar, date),
            &symbol("AAA"),
            NonZeroU16::MIN,
            Industry::Other,
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .unwrap();
        let members = Members::new([context], listed(date, &["AAA"]))
            .watching(BTreeSet::from([symbol("BBB")]));
        let point_in_time = PointInTime::held_for(
            forecasting,
            EntryWindow::new(0, 15),
            KnownAtSource::SipStamp,
        );
        let halts = HaltRule::Conditions {
            unresumed_pause: crate::common::fold::halt::HaltSpan::new(TimeDelta::seconds(60))
                .unwrap(),
        };
        EventFold::open(
            calendar.session(date).unwrap(),
            point_in_time,
            members,
            halts,
        )
        .unwrap()
    }

    fn quote(raw: &str, known_at: DateTime<Utc>, bid: i64) -> Keyed {
        quote_between(raw, known_at, bid, bid + 1)
    }

    /// A quote of `raw` known at `known_at` bidding `bid` cents and asking `ask` cents.
    fn quote_between(raw: &str, known_at: DateTime<Utc>, bid: i64, ask: i64) -> Keyed {
        let sides = QuoteSides::of(
            Some(Price::from_ticks(bid * 10_000).unwrap()),
            Some(Price::from_ticks(ask * 10_000).unwrap()),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        );
        keyed(FoldEvent::Quote(
            QuoteUpdate::new(symbol(raw), known_at, known_at, sides).unwrap(),
        ))
    }

    /// An event folded after one of its own instant that the tape places after it, as when both arrive at the window's
    /// edge in the other order, is counted late, since the touch it leaves is not the tape's.
    #[test]
    fn test_an_event_folded_behind_a_later_placed_one_of_its_instant_is_late() {
        let mut live = LiveFold::new(fold());
        live.receive(
            vec![quote("AAA", at("14:00:00"), 1001)],
            at("14:00:00.500"),
            |_| {},
        );
        live.receive(
            vec![quote("AAA", at("14:00:00"), 1000)],
            at("14:00:00.500"),
            |_| {},
        );
        assert_eq!(live.late().total(), 1);
        assert_eq!(
            live.late().counts().keys().copied().collect::<Vec<_>>(),
            [Late::Misplaced]
        );
    }

    /// An event arriving within the window of its stamp folds in stamp order whatever order it came in, and its read
    /// waits for the window to pass behind it.
    #[test]
    fn test_events_inside_the_window_fold_in_stamp_order() {
        let mut live = LiveFold::new(fold());
        let mut reads = Vec::new();
        live.receive(
            vec![quote("AAA", at("14:00:00.200"), 1000)],
            at("14:00:00.300"),
            |read| reads.push(read),
        );
        live.receive(
            vec![quote("AAA", at("14:00:00.100"), 999)],
            at("14:00:00.400"),
            |read| reads.push(read),
        );
        assert_eq!(live.next_wake(), Some(at("14:00:00.600")));
        live.tick(at("14:00:01.599"), |read| reads.push(read));
        assert!(reads.is_empty());
        assert_eq!(live.next_wake(), Some(at("14:00:01.600")));
        live.tick(at("14:00:01.700"), |read| reads.push(read));
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.quote().get()))
                .collect::<Vec<_>>(),
            [(at("14:00:01.100"), 1), (at("14:00:01.200"), 2)]
        );
        assert_eq!(live.late().total(), 0);
    }

    /// An event arriving past the window of its stamp, behind one already folded, is refused and counted late once;
    /// one folded though stamped at or before a read already taken is counted as after the read.
    #[test]
    fn test_an_event_past_the_window_is_counted_late() {
        let mut live = LiveFold::new(fold());
        let mut reads = Vec::new();
        live.receive(
            vec![quote("AAA", at("14:00:01"), 1000)],
            at("14:00:03"),
            |read| reads.push(read),
        );
        assert_eq!(reads.len(), 1);
        let counts = |live: &LiveFold| {
            live.late()
                .counts()
                .iter()
                .map(|(late, count)| (*late, count.get()))
                .collect::<Vec<_>>()
        };
        live.receive(
            vec![quote("AAA", at("14:00:00"), 999)],
            at("14:00:04"),
            |read| reads.push(read),
        );
        assert_eq!(counts(&live), [(Late::OutOfOrder, 1)]);
        live.receive(
            vec![quote("AAA", at("14:00:02"), 1001)],
            at("14:00:05"),
            |read| reads.push(read),
        );
        assert_eq!(counts(&live), [(Late::OutOfOrder, 1), (Late::AfterRead, 1)]);
        live.receive(
            vec![quote("AAA", at("13:00:00"), 999)],
            at("14:00:06"),
            |read| reads.push(read),
        );
        assert_eq!(live.late().total(), 3);
    }

    /// With nothing forecast there is no read delay to hold within, so a quote folds and quotes at the tick it arrives
    /// by, nothing released waits on a bound, and one arriving behind a later stamp is counted late.
    #[test]
    fn test_an_unforecast_fold_quotes_each_event_on_arrival() {
        let mut live = LiveFold::new(fold_under(ForecastTiming::Unforecast));
        assert_eq!(live.stale_after(), TimeDelta::zero());
        live.receive(
            vec![quote("BBB", at("14:00:00.200"), 500)],
            at("14:00:00.200"),
            |_| {},
        );
        assert!(matches!(
            live.quotes().decision_quote(&symbol("BBB")),
            DecisionQuote::Quoted(_)
        ));
        live.receive(
            vec![quote("BBB", at("14:00:00.100"), 499)],
            at("14:00:00.300"),
            |_| {},
        );
        assert_eq!(
            live.late()
                .counts()
                .iter()
                .map(|(late, count)| (*late, count.get()))
                .collect::<Vec<_>>(),
            [(Late::OutOfOrder, 1)]
        );
    }

    /// Events held apart fold together at the next tick, in stamp order whichever was held first.
    #[test]
    fn test_held_events_fold_together_at_the_next_tick() {
        let mut live = LiveFold::new(fold());
        let mut reads = Vec::new();
        live.hold(vec![quote("AAA", at("14:00:05"), 1001)]);
        live.hold(vec![quote("AAA", at("14:00:01"), 1000)]);
        live.tick(at("14:00:10"), |read| reads.push(read));
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.quote().get()))
                .collect::<Vec<_>>(),
            [(at("14:00:02"), 1), (at("14:00:06"), 2)]
        );
        assert_eq!(live.late().total(), 0);
    }

    fn filled(fill: &str, filled_at: DateTime<Utc>) -> OrderFilled {
        let run = crate::common::journal::RunId::new(uuid::Uuid::nil());
        OrderFilled::new(
            crate::common::order::ClientOrderId::new(run, 0),
            crate::common::order::FillId::new(fill.to_string()),
            filled_at,
            Shares::whole(1).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
        )
    }

    fn bid(markout: &MarkoutRead) -> Option<i64> {
        match markout.marked() {
            Marked::Read {
                quote: DecisionQuote::Quoted(quote),
            } => Some(quote.bid().ticks() / 10_000),
            Marked::Read { .. } | Marked::Missed { .. } | Marked::Ended { .. } => None,
        }
    }

    /// A fill pending when a session that folded nothing ends is ended at the stop, there being no last clock to end it
    /// at.
    #[test]
    fn test_a_markout_pending_when_nothing_was_folded_ends_at_the_stop() {
        let mut live = LiveFold::new(fold());
        live.mark(
            symbol("AAA"),
            filled("pending", at("14:00:01")),
            MarkoutHorizon::from_seconds(2),
        );
        let ended = live.end_markouts(at("14:05:10"), SessionEnding::StoppedTrading);
        assert_eq!(
            ended.iter().map(MarkoutRead::marked).collect::<Vec<_>>(),
            [Marked::Ended {
                ended_at: at("14:05:10"),
                ending: SessionEnding::StoppedTrading
            }]
        );
    }

    /// A markout reads the touch in force at its instant: a quote stamped after it, even one folded in the same tick,
    /// is not seen, one stamped at it is; a fill learned after the fold has passed its instant is missed, a pending one
    /// wakes the fold, and one the session ends before is ended at the fold's last clock, not the later stop.
    #[test]
    fn test_a_markout_reads_the_touch_in_force_at_its_instant() {
        let horizon = MarkoutHorizon::from_seconds(2);
        let mut live = LiveFold::new(fold());
        live.receive(
            vec![quote("AAA", at("14:00:00"), 1000)],
            at("14:00:01"),
            |_| {},
        );
        live.mark(symbol("AAA"), filled("early", at("14:00:01")), horizon);
        live.mark(symbol("AAA"), filled("exact", at("14:00:02")), horizon);
        live.mark(symbol("AAA"), filled("late", at("14:00:30")), horizon);
        assert_eq!(live.next_wake(), Some(at("14:00:01.500")));
        // Both quotes fold in one tick; the first markout's instant falls between them.
        live.receive(
            vec![
                quote("AAA", at("14:00:03.500"), 1001),
                quote("AAA", at("14:00:04"), 1002),
            ],
            at("14:00:05"),
            |_| {},
        );
        let read = live.markouts();
        assert_eq!(
            read.iter()
                .map(|markout| (markout.fill_id().clone(), bid(markout)))
                .collect::<Vec<_>>(),
            [
                (
                    crate::common::order::FillId::new("early".to_string()),
                    Some(1000)
                ),
                (
                    crate::common::order::FillId::new("exact".to_string()),
                    Some(1002)
                ),
            ]
        );
        live.mark(symbol("AAA"), filled("missed", at("14:00:01")), horizon);
        let ended = live.end_markouts(at("14:00:20"), SessionEnding::Halted);
        assert_eq!(
            ended.iter().map(MarkoutRead::marked).collect::<Vec<_>>(),
            [
                Marked::Missed {
                    folded_through: at("14:00:04")
                },
                Marked::Ended {
                    ended_at: at("14:00:04"),
                    ending: SessionEnding::Halted
                }
            ]
        );
    }

    /// A fill 30 seconds before the 20:00 close under a 60-second horizon is marked out at the close in a run that
    /// folds through it, cut to the 30 seconds left, reading the quote standing there, while the same fill in a run
    /// stopped at 19:59:45 is ended at the fold's last clock.
    #[test]
    fn test_a_fill_near_the_close_is_marked_out_at_the_close() {
        let horizon = MarkoutHorizon::from_seconds(60).within(at("19:59:30"), at("20:00:00"));
        assert_eq!(horizon, MarkoutHorizon::from_seconds(30));
        let run = |stop: &str, ending| {
            let mut live = LiveFold::new(fold());
            live.receive(
                vec![quote("AAA", at("19:59:20"), 1000)],
                at("19:59:25"),
                |_| {},
            );
            live.mark(symbol("AAA"), filled("near", at("19:59:30")), horizon);
            live.receive(
                vec![
                    quote("AAA", at("19:59:40"), 1001),
                    quote("AAA", at("20:00:03"), 1002),
                ],
                at(stop),
                |_| {},
            );
            let mut marked = live.markouts();
            marked.extend(live.end_markouts(at(stop), ending));
            marked
        };
        // The quote standing at the close, never the one after it.
        assert_eq!(
            run("20:00:05", SessionEnding::ToTheClose)
                .iter()
                .map(bid)
                .collect::<Vec<_>>(),
            [Some(1001)]
        );
        assert_eq!(
            run("19:59:45", SessionEnding::StoppedTrading)
                .iter()
                .map(MarkoutRead::marked)
                .collect::<Vec<_>>(),
            [Marked::Ended {
                ended_at: at("19:59:40"),
                ending: SessionEnding::StoppedTrading
            }]
        );
    }

    /// A name off the decision's trigger reads its trailing spread from the fold as it stands, the mean of one, two and
    /// three cents rather than the last quote's, at the latest mid; a name the fold has folded no quote for reads none.
    #[test]
    fn test_a_name_off_the_trigger_reads_its_trailing_spread_from_the_fold() {
        let mut live = LiveFold::new(fold());
        live.receive(
            vec![
                quote_between("AAA", at("14:00:00"), 1000, 1001),
                quote_between("AAA", at("14:00:01"), 1000, 1002),
                quote_between("AAA", at("14:00:02"), 1000, 1003),
            ],
            at("14:00:05"),
            |_| {},
        );
        assert_eq!(
            live.trailing_spread(&symbol("AAA")),
            Some(Spread::from_ticks(20_007))
        );
        assert_eq!(live.trailing_spread(&symbol("ZZZ")), None);
    }

    /// A name the fold only watches, as an index fund the ranking leaves out, measures its trailing spread from the
    /// quotes folded for it, though it is never read.
    #[test]
    fn test_a_watched_name_measures_its_trailing_spread() {
        let mut live = LiveFold::new(fold());
        live.receive(
            vec![
                quote_between("BBB", at("14:00:00"), 1000, 1003),
                quote_between("BBB", at("14:00:01"), 1000, 1001),
            ],
            at("14:00:05"),
            |_| {},
        );
        assert_eq!(
            live.trailing_spread(&symbol("BBB")),
            Some(Spread::from_ticks(19_985))
        );
    }

    /// A markout due before the stream is lost reads the touch in force at its instant, even when the loss is learned
    /// before the fold passes it, while one due after the loss reads the name unquoted.
    #[test]
    fn test_a_loss_after_a_markouts_instant_leaves_it_quoted() {
        let horizon = MarkoutHorizon::from_seconds(2);
        let mut live = LiveFold::new(fold());
        live.receive(
            vec![quote("AAA", at("14:00:00"), 1000)],
            at("14:00:01"),
            |_| {},
        );
        live.mark(symbol("AAA"), filled("before", at("14:00:01")), horizon);
        live.mark(symbol("AAA"), filled("after", at("14:00:04")), horizon);
        live.lost(at("14:00:04"));
        live.receive(Vec::new(), at("14:00:08"), |_| {});
        let read = live.markouts();
        assert_eq!(
            read.iter()
                .map(|markout| (markout.fill_id().clone(), bid(markout)))
                .collect::<Vec<_>>(),
            [
                (FillId::new("before".to_string()), Some(1000)),
                (FillId::new("after".to_string()), None),
            ]
        );
        assert_eq!(
            read[1].marked(),
            Marked::Read {
                quote: DecisionQuote::Unquoted {
                    cause: QuoteAbsence::StreamLost {
                        since: at("14:00:04")
                    }
                }
            }
        );
    }

    /// A loss inside a fill read's span splits its touch there: an instant through the loss reads the touch in force,
    /// one after it the name unquoted, even when one tick crosses the loss and the whole span.
    #[test]
    fn test_a_loss_inside_a_fill_reads_span_unquotes_the_instants_after_it() {
        let mut live = LiveFold::new(fold());
        live.receive(
            vec![quote("AAA", at("14:00:00"), 1000)],
            at("14:00:01"),
            |_| {},
        );
        let executed = Executed::new(
            crate::common::order::ClientOrderId::new(
                crate::common::journal::RunId::new(uuid::Uuid::from_u128(1)),
                0,
            ),
            crate::common::order::BrokerOrderId::new("broker-1".to_string()),
            symbol("AAA"),
            at("14:00:01"),
            at("14:00:04"),
            Shares::whole(1).unwrap(),
        );
        let horizon = MarkoutHorizon::from_seconds(2);
        live.queue_fill_read(executed, horizon, at("14:00:03"));
        live.lost(at("14:00:04"));
        live.receive(Vec::new(), at("14:00:08"), |_| {});
        let ready = live.take_ready_fill_reads();
        assert_eq!(ready.len(), 1);
        let quoted = |instant| match ready[0].marked_at(at(instant)) {
            Some(Marked::Read { quote }) => quoted_at(quote),
            other => panic!("{other:?} at {instant}"),
        };
        assert_eq!(quoted("14:00:03"), Some(at("14:00:00")));
        assert_eq!(quoted("14:00:04"), Some(at("14:00:00")));
        assert_eq!(
            ready[0].marked_at(at("14:00:05")),
            Some(Marked::Read {
                quote: DecisionQuote::Unquoted {
                    cause: QuoteAbsence::StreamLost {
                        since: at("14:00:04")
                    }
                }
            })
        );
    }

    /// The fold's touch is an order's quote; a watched name has one and is never read, and once the stream is lost no
    /// name has one until a quote stamped after the loss folds, while a name never quoted keeps its own cause.
    #[test]
    fn test_a_lost_stream_unquotes_each_name_until_it_quotes_again() {
        let mut live = LiveFold::new(fold());
        let mut reads = Vec::new();
        live.receive(
            vec![
                quote("AAA", at("14:00:00"), 1000),
                quote("BBB", at("14:00:00"), 500),
            ],
            at("14:00:02"),
            |read| reads.push(read),
        );
        assert_eq!(
            reads
                .iter()
                .map(|read| read.symbol().as_str())
                .collect::<Vec<_>>(),
            ["AAA"]
        );
        let quoted = |live: &LiveFold, raw: &str| {
            matches!(
                live.quotes().decision_quote(&symbol(raw)),
                DecisionQuote::Quoted(_)
            )
        };
        assert!(quoted(&live, "AAA") && quoted(&live, "BBB"));
        live.lost(at("14:00:00"));
        assert_eq!(
            live.quotes().decision_quote(&symbol("BBB")),
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::StreamLost {
                    since: at("14:00:00")
                }
            }
        );
        live.receive(
            vec![quote("BBB", at("14:00:03"), 501)],
            at("14:00:04"),
            |_| {},
        );
        assert!(quoted(&live, "BBB") && !quoted(&live, "AAA"));
        assert_eq!(
            live.quotes().decision_quote(&symbol("CCC")),
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded
            }
        );
    }

    /// A frame decodes as the tape decodes: a firm quote to a touch, a pause to a halt its read carries, a quote its
    /// condition withdraws to nothing, and a trade to a print and, for a bar's name, a kept trade.
    #[test]
    fn test_a_frame_decodes_as_the_tape_does() {
        let decoder = Decoder::new(
            BTreeSet::from([symbol("AAA"), symbol("BBB")]),
            BTreeSet::from([symbol("AAA")]),
            quote_letters(),
            TradeConditions::new(BTreeMap::new()),
            at("13:30:00"),
        );
        let tape = StreamedTape::new(at("13:00:00"));
        let mut undecoded = Tally::default();
        let frame = r#"[
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["R"],"z":"C","t":"2026-10-07T14:00:00Z"},
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["M"],"z":"C","t":"2026-10-07T14:00:01Z"},
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["O"],"z":"C","t":"2026-10-07T14:00:01Z"},
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["Q"],"z":"C","t":"2026-10-07T14:00:01Z"},
            {"T":"q","S":"ZZZ","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["R"],"z":"C","t":"2026-10-07T14:00:01Z"},
            {"T":"t","S":"AAA","i":7,"x":"D","p":10.005,"s":5,"c":["@"],"z":"C","t":"2026-10-07T14:00:02Z"}
        ]"#;
        let events = decoder.frame(
            read_frame(frame).unwrap(),
            &tape,
            &mut undecoded,
            &mut RefusedCasts::default(),
        );
        let kinds: Vec<&str> = events
            .iter()
            .map(|keyed| match keyed.event() {
                FoldEvent::Quote(_) => "quote",
                FoldEvent::Halt(_) => "halt",
                FoldEvent::Print(_) => "print",
                FoldEvent::Depth(_) | FoldEvent::Clock(_) => "other",
            })
            .collect();
        assert_eq!(kinds, ["quote", "halt", "quote", "print"]);
        assert_eq!(
            undecoded
                .counts()
                .iter()
                .map(|(kind, count)| (*kind, count.get()))
                .collect::<Vec<_>>(),
            [(Undecoded::Refused, 1)]
        );
        let mut live = LiveFold::new(fold());
        let mut reads = Vec::new();
        live.receive(events, at("14:00:05"), |read| reads.push(read));
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.halted()))
                .collect::<Vec<_>>(),
            [
                (at("14:00:01"), HaltState::Halted(HaltSignal::Condition)),
                (at("14:00:02"), HaltState::Halted(HaltSignal::Condition)),
            ]
        );
        assert_eq!(
            reads[1].touch().standing().map(|touch| touch.since()),
            Some(at("14:00:01"))
        );
    }

    /// Before the open a frame's pause is held, for the fold to carry into the session, and its firm quote is dropped
    /// and counted; the name's first read after the open is refused as halted, as the walk's tape refuses it.
    #[test]
    fn test_a_pause_streamed_before_the_open_halts_the_first_read() {
        let decoder = Decoder::new(
            BTreeSet::from([symbol("AAA")]),
            BTreeSet::new(),
            quote_letters(),
            TradeConditions::new(BTreeMap::new()),
            at("13:30:00"),
        );
        let tape = StreamedTape::new(at("13:30:00"));
        let mut undecoded = Tally::default();
        let frame = r#"[
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["M"],"z":"C","t":"2026-10-07T13:20:00Z"},
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["R"],"z":"C","t":"2026-10-07T13:25:00Z"},
            {"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["R"],"z":"C","t":"2026-10-07T13:30:05Z"}
        ]"#;
        let events = decoder.frame(
            read_frame(frame).unwrap(),
            &tape,
            &mut undecoded,
            &mut RefusedCasts::default(),
        );
        assert_eq!(
            events
                .iter()
                .map(|keyed| (
                    keyed.known_at(),
                    matches!(keyed.event(), FoldEvent::Halt(_))
                ))
                .collect::<Vec<_>>(),
            [(at("13:20:00"), true), (at("13:30:05"), false)]
        );
        assert_eq!(
            undecoded
                .counts()
                .iter()
                .map(|(kind, count)| (*kind, count.get()))
                .collect::<Vec<_>>(),
            [(Undecoded::BeforeOpen, 1)]
        );
        let mut live = LiveFold::new(fold());
        let mut reads = Vec::new();
        live.receive(events, at("13:30:10"), |read| reads.push(read));
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.halted()))
                .collect::<Vec<_>>(),
            [(at("13:30:06"), HaltState::Halted(HaltSignal::Condition))]
        );
        assert_eq!(live.late().total(), 0);
    }

    /// A pause streamed before the stream subscribed passes the decoder and is refused by the fold, the window's one
    /// holder, leaving the name's first read free, while one at or after the subscribe instant carries into the
    /// session and refuses it.
    #[test]
    fn test_a_pause_before_the_halt_window_is_ignored() {
        let subscribed = at("12:30:00");
        let first_read = |paused: &str| {
            let decoder = Decoder::new(
                BTreeSet::from([symbol("AAA")]),
                BTreeSet::new(),
                quote_letters(),
                TradeConditions::new(BTreeMap::new()),
                at("13:30:00"),
            );
            let tape = StreamedTape::new(at("13:30:00"));
            let mut undecoded = Tally::default();
            let frame = format!(
                r#"[
                {{"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["M"],"z":"C","t":"2026-10-07T{paused}Z"}},
                {{"T":"q","S":"AAA","bx":"V","bp":10,"bs":1,"ax":"V","ap":10.01,"as":1,"c":["R"],"z":"C","t":"2026-10-07T13:30:05Z"}}
            ]"#
            );
            let events = decoder.frame(
                read_frame(&frame).unwrap(),
                &tape,
                &mut undecoded,
                &mut RefusedCasts::default(),
            );
            let mut live = LiveFold::new(fold());
            live.subscribed(subscribed);
            let mut reads = Vec::new();
            live.receive(events, at("13:30:10"), |read| reads.push(read));
            assert_eq!(undecoded.total(), 0);
            let refused = live
                .late()
                .counts()
                .iter()
                .map(|(kind, count)| (*kind, count.get()))
                .collect::<Vec<_>>();
            (
                reads
                    .iter()
                    .map(|read| (read.at(), read.halted()))
                    .collect::<Vec<_>>(),
                refused,
            )
        };
        assert_eq!(
            first_read("12:29:59.999"),
            (
                vec![(at("13:30:06"), HaltState::Trading)],
                vec![(Late::OutsideSession, 1)]
            )
        );
        assert_eq!(
            first_read("12:30:00"),
            (
                vec![(at("13:30:06"), HaltState::Halted(HaltSignal::Condition))],
                vec![]
            )
        );
    }

    /// A trade of AAA printed off exchange.
    fn trade(id: u64, stamp: &str, cents: i64) -> AlpacaTradeOutcome {
        trade_on("D", id, stamp, cents)
    }

    fn trade_on(exchange: &str, id: u64, stamp: &str, cents: i64) -> AlpacaTradeOutcome {
        AlpacaTradeOutcome::Print {
            print: Print::new(
                symbol("AAA"),
                at(stamp),
                Price::from_ticks(cents * 10_000).unwrap(),
                Shares::whole(1).unwrap(),
            ),
            tape: crate::common::market::trade_bars::Tape::UnlistedTrading,
            letters: Vec::new(),
            correction: Correction::Stands,
            origin: crate::ingest::PrintOrigin {
                exchange: Some(exchange.to_string()),
                tape: "C".to_string(),
                id: Some(id.to_string()),
            },
        }
    }

    fn served(tape: &StreamedTape, from: &str, to: &str) -> Vec<(DateTime<Utc>, i64, Correction)> {
        tape.kept(&[symbol("AAA")], at(from), at(to))
            .into_iter()
            .map(|outcome| match outcome {
                AlpacaTradeOutcome::Print {
                    print, correction, ..
                } => (
                    print.timestamp(),
                    print.price().ticks() / 10_000,
                    correction,
                ),
                AlpacaTradeOutcome::Refused(row) => panic!("{row:?}"),
            })
            .collect()
    }

    /// A loss opens its down span at the minute of the latest trade delivered, not of a later quote, so the minute a
    /// trade may still be in flight from is read back rather than served as streamed.
    #[test]
    fn test_a_loss_opens_at_the_latest_trades_minute() {
        let tape = StreamedTape::new(at("13:00:00"));
        tape.subscribed(at("13:59:00"));
        tape.push(Some(1), trade(1, "14:00:50", 1000));
        tape.delivered(at("14:01:10"));
        tape.lost(at("14:01:20"));
        assert_eq!(
            tape.coverage(at("14:00:00"), at("14:01:00")),
            Coverage::Down {
                since: at("14:00:00")
            }
        );
    }

    /// A cancel withdraws the trade it names; a correction withdraws its original and stands the corrected record at
    /// the original's stamp; one naming a trade not held withdraws nothing and is counted; a trade older than the tape
    /// keeps is let go.
    #[test]
    fn test_cancels_and_corrections_withdraw_as_rest_labels_do() {
        let tape = StreamedTape::new(at("13:00:00"));
        tape.push(Some(1), trade(1, "14:00:01", 1000));
        tape.push(Some(2), trade(2, "14:00:02", 1001));
        tape.push(Some(3), trade(3, "14:00:03", 1002));
        tape.cancel(&StreamedCancel {
            ticker: "AAA".to_string(),
            id: Some(1),
            exchange: Some("D".to_string()),
            action: Some("C".to_string()),
            tape: None,
            timestamp: None,
        });
        let frame = r#"[{"T":"c","S":"AAA","x":"D","oi":2,"op":10.01,"os":1,"oc":["@"],"ci":4,"cp":10.05,"cs":1,"cc":["@"],"z":"C","t":"2026-10-07T14:00:09Z"},
            {"T":"x","S":"AAA","i":99,"x":"D","p":1,"s":1,"a":"1","z":"C","t":"2026-10-07T14:00:09Z"}]"#;
        let decoder = Decoder::new(
            BTreeSet::new(),
            BTreeSet::from([symbol("AAA")]),
            quote_letters(),
            TradeConditions::new(BTreeMap::new()),
            at("13:30:00"),
        );
        decoder.frame(
            read_frame(frame).unwrap(),
            &tape,
            &mut Tally::default(),
            &mut RefusedCasts::default(),
        );
        assert_eq!(
            served(&tape, "14:00:00", "14:01:00"),
            [
                (at("14:00:01"), 1000, Correction::Withdrawn),
                (at("14:00:02"), 1001, Correction::Withdrawn),
                (at("14:00:02"), 1005, Correction::Stands),
                (at("14:00:03"), 1002, Correction::Stands),
            ]
        );
        assert_eq!(served(&tape, "14:00:02", "14:00:03").len(), 2);
        assert_eq!(
            tape.unmatched()
                .counts()
                .iter()
                .map(|(kind, count)| (*kind, count.get()))
                .collect::<Vec<_>>(),
            [(Unmatched::Unheld, 1)]
        );
        tape.release_before(at("14:00:03"), at("14:15:03"));
        assert_eq!(
            served(&tape, "14:00:00", "14:01:00"),
            [(at("14:00:03"), 1002, Correction::Stands)]
        );
        tape.cancel(&StreamedCancel {
            ticker: "AAA".to_string(),
            id: Some(2),
            exchange: Some("D".to_string()),
            action: None,
            tape: None,
            timestamp: None,
        });
        assert_eq!(tape.unmatched().total(), 2);
    }

    /// Two exchanges may give one name's trades the same id, so a cancel withdraws only the trade on its own exchange.
    #[test]
    fn test_a_cancel_withdraws_only_its_own_exchanges_trade() {
        let tape = StreamedTape::new(at("13:00:00"));
        tape.push(Some(7), trade_on("N", 7, "14:00:01", 1000));
        tape.push(Some(7), trade_on("D", 7, "14:00:02", 1001));
        tape.cancel(&StreamedCancel {
            ticker: "AAA".to_string(),
            id: Some(7),
            exchange: Some("N".to_string()),
            action: Some("1".to_string()),
            tape: None,
            timestamp: None,
        });
        assert_eq!(
            served(&tape, "14:00:00", "14:01:00"),
            [
                (at("14:00:01"), 1000, Correction::Withdrawn),
                (at("14:00:02"), 1001, Correction::Stands),
            ]
        );
        assert_eq!(tape.unmatched().total(), 0);
    }

    /// A frame that decoded events reaches the session, one that decoded none sends nothing, and a session that has
    /// stopped listening refuses the send.
    #[test]
    fn test_only_a_frame_with_events_is_sent() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        send_events(&sender, Vec::new()).unwrap();
        assert!(receiver.try_recv().is_err());
        let event = quote("AAA", at("14:00:00"), 1000);
        send_events(&sender, vec![event.clone()]).unwrap();
        assert_eq!(
            receiver.try_recv().unwrap(),
            Streamed::Events(vec![event.clone()])
        );
        drop(receiver);
        assert!(send_events(&sender, vec![event]).is_err());
    }

    /// A folded event no stream stamped records no lag, and a stamped quote of a name the fold does not hold records
    /// only that it was late.
    #[test]
    fn test_unstamped_and_non_member_events_record_no_lag() {
        use crate::common::fold::arrival::LateKind;

        let mut live = LiveFold::new(fold());
        live.receive(
            vec![quote("AAA", at("14:00:00"), 1000)],
            at("14:00:01"),
            |_| {},
        );
        assert!(matches!(
            live.quotes().decision_quote(&symbol("AAA")),
            DecisionQuote::Quoted(_)
        ));
        assert_eq!(live.take_arrival_lag(), None);

        live.receive(
            vec![quote("ZZZ", at("14:00:02"), 1000).with_arrived(at("14:00:02.040"))],
            at("14:00:03"),
            |_| {},
        );
        let tallied = live.take_arrival_lag().unwrap();
        assert_eq!(tallied.count(), 0);
        assert_eq!(tallied.late(), &BTreeMap::from([(LateKind::NotAMember, 1)]));
    }

    /// Folding events stamped with arrival time tallies their arrival lag and late counts, resets on take, and uses
    /// the supplied arrival bounds for both reorder window and stale cutoffs.
    #[test]
    fn test_arrival_lag_tallies_and_derived_bounds_govern_folding() {
        use crate::common::fold::arrival::{ArrivalBounds, ArrivalLag, BoundsSource, LateKind};
        use crate::common::fold::timing::{ModelReadDelay, ReadDelay};

        let mut prior = ArrivalLag::default();
        for _ in 0..100 {
            prior.record(TimeDelta::milliseconds(45));
        }
        let read_delay = ModelReadDelay::Under(ReadDelay::from_milliseconds(500));
        let bounds = ArrivalBounds::derive(read_delay, &prior, 1);
        assert_eq!(
            bounds.source(),
            BoundsSource::Derived {
                observations: 100,
                sessions: 1,
            }
        );
        assert_eq!(bounds.window(), TimeDelta::milliseconds(50));
        assert_eq!(bounds.stale_after(), TimeDelta::milliseconds(550));

        let mut live = LiveFold::with_bounds(fold(), bounds);
        live.subscribed(at("13:20:00"));
        assert_eq!(live.bounds(), bounds);

        let first = quote("AAA", at("13:30:01"), 1000)
            .with_arrived(at("13:30:01") + TimeDelta::milliseconds(40));
        let out_of_order = quote("AAA", at("13:30:00"), 999)
            .with_arrived(at("13:30:01") + TimeDelta::milliseconds(40));
        let non_member = quote("ZZZ", at("13:30:01") + TimeDelta::milliseconds(100), 1001)
            .with_arrived(at("13:30:02"));

        live.receive(vec![first], at("13:30:01"), |_| {});
        // Advance past watermark so 13:30:01 folds (watermark = 13:30:01.200 - 50ms = 13:30:01.150).
        live.tick(at("13:30:01") + TimeDelta::milliseconds(200), |_| {});
        live.receive(
            vec![out_of_order, non_member],
            at("13:30:02") + TimeDelta::milliseconds(100),
            |_| {},
        );
        live.tick(at("13:30:03"), |_| {});

        let tallied = live.take_arrival_lag().unwrap();
        // The out-of-order event's 1.04 s lag is the tail the next window must see, so it is tallied beside the folded.
        assert_eq!(tallied.count(), 2);
        assert_eq!(
            (tallied.min_microseconds(), tallied.max_microseconds()),
            (Some(40_000), Some(1_040_000))
        );
        assert_eq!(tallied.late().get(&LateKind::OutOfOrder), Some(&1));
        assert_eq!(tallied.late().get(&LateKind::NotAMember), Some(&1));
        assert_eq!(live.take_arrival_lag(), None);
    }
}
