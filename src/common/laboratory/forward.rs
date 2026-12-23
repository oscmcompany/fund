//! A read's forward labels, resolved from the events after it, a locked quote standing as the fold holds it: each
//! horizon's exit quote and returns, and each side's order resting at the touch.
//! Replay only, and kept apart from every `Read`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};
use strum::IntoEnumIterator;

use crate::common::book::Side;
use crate::common::cost::{BasisPoints, FillBound, SignedBasisPoints};
use crate::common::fold::event::{EventNumber, QuoteSides};
pub use crate::common::fold::halt::{HaltRule, HaltSignal, HaltSpan, HaltSpanRefusal, HaltState};
use crate::common::fold::halt::{NameHalt, Span};
use crate::common::fold::read::{Feature, FeatureValue, IndexName, Read};
pub use crate::common::fold::timing::Horizon;
use crate::common::fold::timing::last_read;
use crate::common::fold::{FoldEvent, refused_before_open};
use crate::common::laboratory::entry::{
    EventRow, ExitUnread, RestingLabels, Touch, TouchAfterArrival, UnknownCause, bound_index,
    side_index, trailing_spread,
};
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{Price, Shares, Symbol};
use crate::common::order::DecisionQuote;
use crate::common::time::calendar::TradingSession;

/// The delays after arrival at which the forward targets are read, each named by its whole minutes or else by
/// `seconds_` and its seconds.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ForwardHorizons(BTreeSet<NonZeroU32>);

impl ForwardHorizons {
    pub fn from_seconds(seconds: BTreeSet<NonZeroU32>) -> Self {
        Self(seconds)
    }

    /// Every horizon labeled: each delay after arrival, shortest first, then the close.
    pub fn horizons(&self) -> impl Iterator<Item = Horizon> + '_ {
        self.0
            .iter()
            .copied()
            .map(Horizon::After)
            .chain([Horizon::Close])
    }
}

/// One, five, fifteen, thirty and sixty minutes.
impl Default for ForwardHorizons {
    fn default() -> Self {
        Self(
            [60, 300, 900, 1800, 3600]
                .into_iter()
                .filter_map(NonZeroU32::new)
                .collect(),
        )
    }
}

/// How long each side's order rests at the touch in force at arrival; a row whose window passes the last read has no
/// resting labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestingWindow(NonZeroU32);

impl RestingWindow {
    pub fn from_seconds(seconds: NonZeroU32) -> Self {
        Self(seconds)
    }

    pub fn seconds(self) -> u32 {
        self.0.get()
    }

    pub fn duration(self) -> TimeDelta {
        TimeDelta::seconds(i64::from(self.seconds()))
    }
}

/// Sixty seconds.
impl Default for RestingWindow {
    fn default() -> Self {
        Self(NonZeroU32::new(60).expect("sixty is not zero"))
    }
}

/// The index held no valid quote at the read, so no return is measured against it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexUnquoted;

/// A quote's mid doubled, in ticks, so it stays an integer.
fn doubled_mid(quote: &StandingQuote) -> i64 {
    quote.bid().ticks() + quote.ask().ticks()
}

/// The move from one doubled mid to another, in basis points.
fn basis_points(from: i64, to: i64) -> SignedBasisPoints {
    SignedBasisPoints::new(10_000.0 * (to as f64 / from as f64 - 1.0))
        .expect("two positive mids move finitely")
}

/// A read's label at one horizon: the quote in force there and the moves to it, in basis points.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HorizonLabel {
    exit: Touch,
    /// The exit quote's displayed sizes, bid then ask.
    displayed: [Shares; 2],
    raw: SignedBasisPoints,
    index: Result<SignedBasisPoints, IndexUnquoted>,
}

impl HorizonLabel {
    fn new(touch: &StandingQuote, exit: &StandingQuote, index: Option<(i64, i64)>) -> Self {
        Self {
            exit: Touch::new(exit.bid(), exit.ask()).expect("a standing quote is uncrossed"),
            displayed: [exit.bid_size(), exit.ask_size()],
            raw: basis_points(doubled_mid(touch), doubled_mid(exit)),
            index: index
                .map(|(at_read, at_exit)| basis_points(at_read, at_exit))
                .ok_or(IndexUnquoted),
        }
    }

    pub fn exit(&self) -> Touch {
        self.exit
    }

    /// The shares the exit quote displays to an exit on `side`: a sale hits the bid, a purchase lifts the ask.
    pub fn exit_displayed(&self, side: Side) -> Shares {
        match side {
            Side::Sell => self.displayed[0],
            Side::Buy => self.displayed[1],
        }
    }

    /// The mid's return from the read to the horizon (`raw_`).
    pub fn raw(&self) -> SignedBasisPoints {
        self.raw
    }

    /// The exit's spread over its mid (`forward_spread_`).
    pub fn spread(&self) -> BasisPoints {
        let (bid, ask) = (self.exit.bid().ticks(), self.exit.ask().ticks());
        BasisPoints::new(20_000.0 * (ask - bid) as f64 / (ask + bid) as f64)
            .expect("an uncrossed touch's ask is at or above its bid")
    }

    /// The index mid's return over the same span (`forward_spy_`).
    pub fn index(&self) -> Result<SignedBasisPoints, IndexUnquoted> {
        self.index
    }

    /// The return net of the index's (`net_`).
    pub fn net(&self) -> Result<SignedBasisPoints, IndexUnquoted> {
        self.index.map(|index| {
            SignedBasisPoints::new(self.raw.value() - index.value())
                .expect("two finite moves differ finitely")
        })
    }
}

/// Why a horizon's exit was read where it was; its kind is what a labels table's `cause` column names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumDiscriminants)]
#[strum_discriminants(
    name(ExitCauseKind),
    derive(
        strum::Display,
        strum::EnumString,
        strum::IntoStaticStr,
        strum::EnumIter
    ),
    strum(serialize_all = "snake_case")
)]
pub enum ExitCause {
    /// The quote in force at the probe.
    Horizon,
    /// The probe at `probed_at` fell in a halt, so the exit is the name's first firm quote after it, at its price.
    AfterHalt {
        probed_at: DateTime<Utc>,
        signal: HaltSignal,
    },
    /// The probe at `probed_at` fell in a halt no firm quote ended by the last read, so the position never exited and
    /// is booked unexited between two bounds: the label's quote, the last firm quote before the halt, is the optimistic
    /// one, and `adverse` holds the worst firm quotes seen since the read for the conservative one; neither is the exit
    /// that would have happened, since no quote after the halt says where trading resumed. A read tracked inside a pause
    /// closes at the firm quote before the pause, earlier than the read; and a probe's silence holds until a firm quote
    /// while the close re-reads the halt at the last read, where a print ends a silence, so one read can be held at
    /// its probe and close at its horizon.
    HaltedThroughClose {
        probed_at: DateTime<Utc>,
        signal: HaltSignal,
        adverse: Adverse,
    },
}

/// The worst firm quotes a name showed after a read: its lowest bid, where a sale exits, and its highest ask, where a
/// purchase exits; a side no firm quote showed is unmeasured. Read to the whole second, so a quote in the read's own
/// second before it may count, which only widens the bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Adverse {
    lowest_bid: Option<Price>,
    highest_ask: Option<Price>,
}

impl Adverse {
    pub fn new(lowest_bid: Option<Price>, highest_ask: Option<Price>) -> Self {
        Self {
            lowest_bid,
            highest_ask,
        }
    }

    /// The worst price an exit on `side` saw: the lowest bid for a sale, the highest ask for a purchase.
    pub fn worst(self, side: Side) -> Option<Price> {
        match side {
            Side::Sell => self.lowest_bid,
            Side::Buy => self.highest_ask,
        }
    }

    fn seen(self, bid: Price, ask: Price) -> Self {
        Self {
            lowest_bid: Some(self.lowest_bid.map_or(bid, |low| low.min(bid))),
            highest_ask: Some(self.highest_ask.map_or(ask, |high| high.max(ask))),
        }
    }
}

/// A name's worst firm quotes from each whole second folded on, kept as the seconds whose lowest bid no later
/// second undercuts and whose highest ask no later second tops, so the worst since any instant is the first kept at or
/// after it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Worst {
    lows: Vec<(i64, Price)>,
    highs: Vec<(i64, Price)>,
}

impl Worst {
    fn seen(&mut self, second: i64, bid: Price, ask: Price) {
        fn keep(
            kept: &mut Vec<(i64, Price)>,
            second: i64,
            price: Price,
            worse: fn(Price, Price) -> bool,
        ) {
            if kept
                .last()
                .is_some_and(|(last, held)| *last == second && !worse(price, *held))
            {
                return;
            }
            while kept.last().is_some_and(|(_, held)| !worse(*held, price)) {
                kept.pop();
            }
            kept.push((second, price));
        }
        keep(&mut self.lows, second, bid, |price, than| price < than);
        keep(&mut self.highs, second, ask, |price, than| price > than);
    }

    /// The worst firm quotes from `at`'s whole second on.
    fn since(&self, at: DateTime<Utc>) -> Adverse {
        let first = |kept: &[(i64, Price)]| {
            let from = kept.partition_point(|(second, _)| *second < at.timestamp());
            kept.get(from).map(|(_, price)| *price)
        };
        Adverse::new(first(&self.lows), first(&self.highs))
    }
}

impl std::fmt::Display for ExitCause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = ExitCauseKind::from(self);
        match self {
            Self::Horizon => write!(formatter, "{kind}"),
            Self::AfterHalt { probed_at, signal }
            | Self::HaltedThroughClose {
                probed_at, signal, ..
            } => write!(
                formatter,
                "{kind}({signal}, probed_at={})",
                probed_at.to_rfc3339()
            ),
        }
    }
}

/// A read's label at one horizon, with the instant its exit was read at and why there, or why none was read.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AtHorizon {
    horizon: Horizon,
    exit_at: DateTime<Utc>,
    label: Result<HorizonLabel, ExitUnread>,
    cause: ExitCause,
}

impl AtHorizon {
    pub fn horizon(&self) -> Horizon {
        self.horizon
    }

    /// The instant the horizon's probe falls at: arrival plus the delay, or the session's `last_read` for `Close`.
    pub fn exit_at(&self) -> DateTime<Utc> {
        self.exit_at
    }

    pub fn label(&self) -> Result<HorizonLabel, ExitUnread> {
        self.label
    }

    pub fn cause(&self) -> ExitCause {
        self.cause
    }
}

/// One of a read's labels, keyed as the read is and carrying the touch it was measured from.
#[derive(Debug, Clone, PartialEq)]
pub struct Forward<L> {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: StandingQuote,
    label: L,
}

impl<L: Copy> Forward<L> {
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn quote(&self) -> EventNumber {
        self.quote
    }

    pub fn at(&self) -> DateTime<Utc> {
        self.at
    }

    pub fn touch(&self) -> &StandingQuote {
        &self.touch
    }

    pub fn label(&self) -> L {
        self.label
    }
}

impl Forward<IndexAtRead> {
    /// A read awaiting its close label, as `Labeler::track` returns it and a spill of such reads holds it.
    pub fn awaiting(
        symbol: Symbol,
        quote: EventNumber,
        at: DateTime<Utc>,
        touch: StandingQuote,
        index: IndexAtRead,
    ) -> Self {
        Self {
            symbol,
            quote,
            at,
            touch,
            label: index,
        }
    }
}

/// The index's doubled mid at a read, `None` when the index held no valid quote then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexAtRead(Option<i64>);

impl IndexAtRead {
    pub fn new(doubled_mid: Option<i64>) -> Self {
        Self(doubled_mid)
    }

    pub fn doubled_mid(self) -> Option<i64> {
        self.0
    }
}

/// A tracked name's quote and the index's doubled mid at the session's last read, against which every read of the name
/// awaiting the close is labeled: its last valid quote, or for a name halted at the last read, the last firm quote
/// before the halt with its worst firm quotes, from which each read's are taken.
#[derive(Debug, Clone, PartialEq)]
pub struct CloseQuote {
    symbol: Symbol,
    exit_at: DateTime<Utc>,
    quote: StandingQuote,
    index: Option<i64>,
    halted: Option<(HaltSignal, Worst)>,
}

impl CloseQuote {
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn exit_at(&self) -> DateTime<Utc> {
        self.exit_at
    }
}

/// Why a read awaiting the close was not labeled against a close quote.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CloseMismatch {
    #[error("a read of {read} met the close quote of {close}")]
    OtherSymbol { read: Symbol, close: Symbol },
    #[error("a read at {at} follows its close quote at {exit_at}")]
    ReadAfterClose {
        at: DateTime<Utc>,
        exit_at: DateTime<Utc>,
    },
}

/// The close label of `awaiting`, measured from its touch and index mid to `close`'s quote and index mid.
pub fn close_label(
    awaiting: &Forward<IndexAtRead>,
    close: &CloseQuote,
) -> Result<Forward<AtHorizon>, CloseMismatch> {
    if awaiting.symbol != close.symbol {
        return Err(CloseMismatch::OtherSymbol {
            read: awaiting.symbol.clone(),
            close: close.symbol.clone(),
        });
    }
    if awaiting.at > close.exit_at {
        return Err(CloseMismatch::ReadAfterClose {
            at: awaiting.at,
            exit_at: close.exit_at,
        });
    }
    let label = HorizonLabel::new(
        &awaiting.touch,
        &close.quote,
        awaiting.label.0.zip(close.index),
    );
    let cause = match &close.halted {
        None => ExitCause::Horizon,
        Some((signal, worst)) => ExitCause::HaltedThroughClose {
            probed_at: close.exit_at,
            signal: *signal,
            adverse: worst.since(awaiting.at),
        },
    };
    Ok(Forward {
        symbol: awaiting.symbol.clone(),
        quote: awaiting.quote,
        at: awaiting.at,
        touch: awaiting.touch.clone(),
        label: AtHorizon {
            horizon: Horizon::Close,
            exit_at: close.exit_at,
            label: Ok(label),
            cause,
        },
    })
}

/// A label resolved for a read, or one half of what `close_label` joins into its close label: the read awaiting it,
/// which `Labeler::track` returns, or its name's quote at the last read, which the labeler emits once.
#[derive(Debug, Clone, PartialEq)]
pub enum Labeled {
    Horizon(Forward<AtHorizon>),
    Resting(Forward<Result<RestingLabels, UnknownCause>>),
    AwaitingClose(Forward<IndexAtRead>),
    Close(CloseQuote),
}

/// A probe resolved before the close: a delay after the read, or the end of its resting window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Probe {
    After(NonZeroU32),
    WindowEnd,
}

/// What every label of a read is measured from: its key, its touch and the index's doubled mid at it.
#[derive(Debug, Clone, PartialEq)]
struct Tracked {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: StandingQuote,
    index: Option<i64>,
}

impl Tracked {
    fn forward<L>(&self, label: L) -> Forward<L> {
        Forward {
            symbol: self.symbol.clone(),
            quote: self.quote,
            at: self.at,
            touch: self.touch.clone(),
            label,
        }
    }
}

/// A read waiting for the probes before the close, with each side's first fill under each bound so far.
#[derive(Debug, Clone, PartialEq)]
struct PendingLabel {
    read: Tracked,
    fills: [[Option<TimeDelta>; 2]; 2],
}

/// A horizon probe waiting on its name's next event to learn whether it fell in a halt: the quote and index mid in
/// force at it, the name's last firm quote or print before it, and the halt it is known to sit in, if any.
#[derive(Debug, Clone, PartialEq)]
struct Waiting {
    read: Tracked,
    seconds: NonZeroU32,
    probed_at: DateTime<Utc>,
    quote: StandingQuote,
    index: Option<i64>,
    last_seen: DateTime<Utc>,
    halted: Option<HaltSignal>,
    /// The worst firm quotes seen since the read, kept while the probe waits.
    adverse: Adverse,
}

impl Waiting {
    /// The label at the quote in force at the probe.
    fn at_probe(self) -> Labeled {
        let label = HorizonLabel::new(
            &self.read.touch,
            &self.quote,
            self.read.index.zip(self.index),
        );
        Labeled::Horizon(self.read.forward(AtHorizon {
            horizon: Horizon::After(self.seconds),
            exit_at: self.probed_at,
            label: Ok(label),
            cause: ExitCause::Horizon,
        }))
    }

    /// The label of a probe a halt held, exiting at `exit_at` with `label` for `cause`.
    fn with_cause(self, cause: ExitCause, exit_at: DateTime<Utc>, label: HorizonLabel) -> Labeled {
        Labeled::Horizon(self.read.forward(AtHorizon {
            horizon: Horizon::After(self.seconds),
            exit_at,
            label: Ok(label),
            cause,
        }))
    }
}

/// Why a read was not tracked.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TrackRefusal {
    #[error("{symbol} has held no valid quote")]
    NoQuote { symbol: Symbol },
    #[error("a read at {at} precedes {through} already tracked or observed")]
    OutOfOrder {
        through: DateTime<Utc>,
        at: DateTime<Utc>,
    },
    #[error("a read at {at} falls after the last read at {last_read}")]
    AfterLastRead {
        at: DateTime<Utc>,
        last_read: DateTime<Utc>,
    },
    #[error("a read at {at} follows the close quotes already emitted")]
    AfterClose { at: DateTime<Utc> },
}

/// Reads waiting for their probes, each resolved by the last valid quotes (a locked one included) at or before it and
/// emitted as it resolves; only the names tracked wait for the close, which emits one `CloseQuote` for each.
#[derive(Debug, Clone, PartialEq)]
pub struct Labeler {
    resting: RestingWindow,
    last_read: DateTime<Utc>,
    index: Symbol,
    /// Each probe before the close with the number of tracked labels it has resolved.
    probes: Vec<(Probe, usize)>,
    quotes: BTreeMap<Symbol, StandingQuote>,
    pending: VecDeque<PendingLabel>,
    /// How many labels every probe before the close has resolved, the count before `pending`'s front.
    dropped: usize,
    /// The names tracked, each owed a `CloseQuote` once the close is due.
    closing: BTreeSet<Symbol>,
    /// Whether the close quotes have been emitted, after which no read is tracked.
    closed: bool,
    /// Per name, the tracked numbers of labels whose resting windows a print may still fall in.
    resting_open: BTreeMap<Symbol, VecDeque<usize>>,
    /// Per name, each whole second's lowest firm bid and highest firm ask over the longest horizon back, from which a
    /// waiting probe's worst quotes since its read start.
    extremes: BTreeMap<Symbol, VecDeque<(i64, Price, Price)>>,
    /// The longest horizon's seconds, past which `extremes` is pruned.
    longest: i64,
    /// Per name, the firm quote in force when a quote condition paused it.
    before_halt: BTreeMap<Symbol, StandingQuote>,
    /// Per tracked name, its worst firm quotes from each second since its first read awaiting the close, which a close
    /// read halted at the last read is bounded by.
    worst: BTreeMap<Symbol, Worst>,
    /// The latest instant tracked or observed, before which a read would see later quotes and miss prints.
    through: Option<DateTime<Utc>>,
    /// Each name's halt state, advanced as the fold advances its own over the same events.
    halts: BTreeMap<Symbol, NameHalt>,
    /// Per name, each halt and, under the quote-gap rule, each silence that has ended, as its start and end.
    spans: BTreeMap<Symbol, Vec<Span>>,
    /// Labels that span a halt or silence, counted as `count_span` and the silences found later settle them.
    spanning: u64,
    /// Per name, labels emitted while its stretch since its last event was still open, settled by its next event.
    undecided: BTreeMap<Symbol, Vec<Span>>,
    rule: HaltRule,
    /// The session's open, from which a halt known before it counts.
    open: DateTime<Utc>,
    /// Pre-open pauses stamped before this instant are ignored: session midnight with no run, else the one set.
    pause_window_start: DateTime<Utc>,
    /// Per name, the horizon probes waiting on its next event.
    waiting: BTreeMap<Symbol, Vec<Waiting>>,
}

impl Labeler {
    /// A labeler of `session` with no journaled run, measuring each index return against SPY and keeping pre-open
    /// pauses from `TradingSession::unjournaled_pause_window_start`.
    pub fn new(
        horizons: &ForwardHorizons,
        resting: RestingWindow,
        session: &TradingSession,
        halts: HaltRule,
    ) -> Self {
        let (open, close) = session.hours();
        Self {
            open,
            pause_window_start: session.unjournaled_pause_window_start(),
            resting,
            last_read: last_read(close),
            index: IndexName::Spy.symbol(),
            probes: horizons
                .0
                .iter()
                .copied()
                .map(Probe::After)
                .chain([Probe::WindowEnd])
                .map(|probe| (probe, 0))
                .collect(),
            quotes: BTreeMap::new(),
            pending: VecDeque::new(),
            dropped: 0,
            closing: BTreeSet::new(),
            closed: false,
            resting_open: BTreeMap::new(),
            extremes: BTreeMap::new(),
            longest: horizons
                .0
                .iter()
                .map(|seconds| i64::from(seconds.get()))
                .max()
                .unwrap_or(0),
            before_halt: BTreeMap::new(),
            worst: BTreeMap::new(),
            through: None,
            halts: BTreeMap::new(),
            spans: BTreeMap::new(),
            spanning: 0,
            undecided: BTreeMap::new(),
            waiting: BTreeMap::new(),
            rule: halts,
        }
    }

    /// A labeler of the same session, horizons, resting window and halt rule that has observed and tracked nothing.
    pub fn unobserved(&self) -> Self {
        Self {
            open: self.open,
            pause_window_start: self.pause_window_start,
            resting: self.resting,
            last_read: self.last_read,
            index: self.index.clone(),
            probes: self.probes.iter().map(|(probe, _)| (*probe, 0)).collect(),
            quotes: BTreeMap::new(),
            pending: VecDeque::new(),
            dropped: 0,
            closing: BTreeSet::new(),
            closed: false,
            resting_open: BTreeMap::new(),
            extremes: BTreeMap::new(),
            longest: self.longest,
            before_halt: BTreeMap::new(),
            worst: BTreeMap::new(),
            through: None,
            halts: BTreeMap::new(),
            spans: BTreeMap::new(),
            spanning: 0,
            undecided: BTreeMap::new(),
            waiting: BTreeMap::new(),
            rule: self.rule,
        }
    }

    /// Whether this labeler emits labels at `horizon`.
    pub fn tracks(&self, horizon: Horizon) -> bool {
        match horizon {
            Horizon::Close => true,
            Horizon::After(seconds) => self
                .probes
                .iter()
                .any(|(probe, _)| *probe == Probe::After(seconds)),
        }
    }

    /// Holds `read` for labeling against the quotes observed so far and returns it awaiting its close label, refusing
    /// it when it precedes a read tracked or an event observed or follows the close quotes, as it never does when each
    /// read the fold emits is tracked before its event is observed.
    pub fn track(&mut self, read: &Read) -> Result<Forward<IndexAtRead>, TrackRefusal> {
        let at = read.at();
        if self.closed {
            return Err(TrackRefusal::AfterClose { at });
        }
        if let Some(through) = self.through.filter(|through| at < *through) {
            return Err(TrackRefusal::OutOfOrder { through, at });
        }
        if at > self.last_read {
            return Err(TrackRefusal::AfterLastRead {
                at,
                last_read: self.last_read,
            });
        }
        let symbol = read.symbol();
        let touch = self
            .quotes
            .get(symbol)
            .cloned()
            .ok_or_else(|| TrackRefusal::NoQuote {
                symbol: symbol.clone(),
            })?;
        self.through = Some(at);
        if at + self.resting.duration() <= self.last_read {
            self.resting_open
                .entry(symbol.clone())
                .or_default()
                .push_back(self.dropped + self.pending.len());
        }
        if self.closing.insert(symbol.clone()) {
            // A name's worst quotes start at its first awaiting read's second, seeded from the held extremes.
            let mut worst = Worst::default();
            for (second, low, high) in self.extremes.get(symbol).into_iter().flatten() {
                if *second >= at.timestamp() {
                    worst.seen(*second, *low, *high);
                }
            }
            self.worst.insert(symbol.clone(), worst);
        }
        let tracked = Tracked {
            symbol: symbol.clone(),
            quote: read.quote(),
            at,
            touch,
            index: self.quotes.get(&self.index).map(doubled_mid),
        };
        let awaiting = tracked.forward(IndexAtRead(tracked.index));
        self.pending.push_back(PendingLabel {
            read: tracked,
            fills: [[None; 2]; 2],
        });
        Ok(awaiting)
    }

    /// Sets the start of the pre-open pause window (such as a live stream's journaled subscribe instant).
    pub fn with_pause_window(mut self, pause_window_start: DateTime<Utc>) -> Self {
        self.pause_window_start = pause_window_start;
        self
    }

    /// Resolves every probe falling before the event's `known_at` (or, for a `Clock`, at or before its instant),
    /// emitting each label as it resolves, then takes a quote, or fills what an eligible print reaches; an event the
    /// fold refuses as before the open is ignored.
    pub fn observe(&mut self, event: &FoldEvent, mut emit: impl FnMut(Labeled)) {
        match event {
            FoldEvent::Quote(update) => {
                let known_at = update.known_at();
                if refused_before_open(event, known_at, self.open, self.pause_window_start) {
                    return;
                }
                self.resolve(|instant| instant < known_at, &mut emit);
                self.advance(known_at);
                let symbol = update.symbol();
                let touched = match update.sides() {
                    QuoteSides::TwoSided(sides) => {
                        let standing = sides.standing(known_at);
                        self.extreme(symbol, known_at, standing.bid(), standing.ask());
                        self.quotes.insert(symbol.clone(), standing);
                        true
                    }
                    QuoteSides::OneSided | QuoteSides::Crossed(_) => false,
                };
                // A one-sided or crossed quote shows no touch, so it neither ends a silence nor settles a probe.
                if !touched {
                    return;
                }
                let ended = self
                    .halts
                    .entry(symbol.clone())
                    .or_default()
                    .firm_quote(known_at, self.rule);
                if let Some(span) = ended.code {
                    self.before_halt.remove(symbol);
                    self.ended(symbol, span);
                }
                self.silence(symbol, ended.silence);
                self.settle(symbol, known_at, true, &mut emit);
            }
            FoldEvent::Print(print) => {
                let known_at = print.known_at();
                if refused_before_open(event, known_at, self.open, self.pause_window_start) {
                    return;
                }
                self.resolve(|instant| instant < known_at, &mut emit);
                self.advance(known_at);
                if print.sets_high_low() {
                    self.fill(print.symbol(), known_at, print.price());
                }
                let silence = self
                    .halts
                    .entry(print.symbol().clone())
                    .or_default()
                    .printed(known_at, self.rule);
                self.silence(print.symbol(), silence);
                self.settle(print.symbol(), known_at, false, &mut emit);
            }
            FoldEvent::Halt(update) => {
                let known_at = update.known_at();
                if refused_before_open(event, known_at, self.open, self.pause_window_start) {
                    return;
                }
                self.resolve(|instant| instant < known_at, &mut emit);
                self.advance(known_at);
                // A halt already open keeps the firm quote in force when it opened.
                let opened = self.halts.entry(update.symbol().clone()).or_default().halt(
                    known_at,
                    self.open,
                    update.halt(),
                );
                if opened && let Some(quote) = self.quotes.get(update.symbol()) {
                    self.before_halt
                        .insert(update.symbol().clone(), quote.clone());
                }
            }
            FoldEvent::Depth(update) => {
                let known_at = update.known_at();
                self.resolve(|instant| instant < known_at, &mut emit);
                self.advance(known_at);
            }
            FoldEvent::Clock(now) => {
                self.resolve(|instant| instant <= *now, &mut emit);
                self.advance(*now);
            }
        }
    }

    fn advance(&mut self, instant: DateTime<Utc>) {
        self.through = self.through.max(Some(instant));
    }

    /// Folds a firm quote into `symbol`'s second, dropping seconds past the longest horizon.
    fn extreme(&mut self, symbol: &Symbol, known_at: DateTime<Utc>, bid: Price, ask: Price) {
        let second = known_at.timestamp();
        if let Some(worst) = self.worst.get_mut(symbol) {
            worst.seen(second, bid, ask);
        }
        let seconds = self.extremes.entry(symbol.clone()).or_default();
        match seconds.back_mut() {
            Some((last, low, high)) if *last == second => {
                *low = (*low).min(bid);
                *high = (*high).max(ask);
            }
            Some(_) | None => seconds.push_back((second, bid, ask)),
        }
        while seconds
            .front()
            .is_some_and(|(first, ..)| *first < second - self.longest - 1)
        {
            seconds.pop_front();
        }
    }

    fn ended(&mut self, symbol: &Symbol, span: Span) {
        self.spans.entry(symbol.clone()).or_default().push(span);
    }

    /// Records the `silence` an event of `symbol` ended, where the rule read one.
    fn silence(&mut self, symbol: &Symbol, silence: Option<Span>) {
        if let Some(span) = silence {
            self.ended(symbol, span);
        }
        // Labels emitted inside this stretch span it if it was a silence.
        if let Some(undecided) = self.undecided.remove(symbol)
            && silence.is_some()
        {
            self.spanning += undecided.len() as u64;
        }
    }

    /// `symbol`'s latest firm quote or print.
    fn last_seen(&self, symbol: &Symbol) -> Option<DateTime<Utc>> {
        self.halts.get(symbol).and_then(NameHalt::last_seen)
    }

    /// Counts `labeled` if its span overlaps a halt or silence of its name, now or once its name's open stretch since
    /// its last event is known, so a silence found later still counts the labels emitted inside it.
    pub fn count_span(&mut self, labeled: &Labeled) {
        let (symbol, from, to) = match labeled {
            Labeled::Horizon(forward) => (&forward.symbol, forward.at, forward.label.exit_at),
            Labeled::Resting(forward) => (
                &forward.symbol,
                forward.at,
                forward.at + self.resting.duration(),
            ),
            Labeled::AwaitingClose(_) | Labeled::Close(_) => return,
        };
        if self.spans_halt(labeled) {
            self.spanning += 1;
            return;
        }
        let open = match self.rule {
            HaltRule::Conditions { .. } => false,
            HaltRule::QuoteGap(_) => self.last_seen(symbol).is_some_and(|last| last < to),
        };
        if open {
            self.undecided
                .entry(symbol.clone())
                .or_default()
                .push(Span::new(from, to));
        }
    }

    /// The labels counted as spanning a halt or silence, the stretches still open read through the last read.
    pub fn spanning(&mut self) -> u64 {
        let last_read = self.last_read;
        for (symbol, undecided) in std::mem::take(&mut self.undecided) {
            if self
                .last_seen(&symbol)
                .is_some_and(|last| self.rule.silent(last, last_read))
            {
                self.spanning += undecided.len() as u64;
            }
        }
        self.spanning
    }

    /// `symbol`'s halt state, the same the fold holds at a read of it.
    pub fn halt(&self, symbol: &Symbol) -> NameHalt {
        self.halts.get(symbol).copied().unwrap_or_default()
    }

    /// Whether `symbol` is halted at `at` under the labeler's rule, and what says so.
    pub fn halted(&self, symbol: &Symbol, at: DateTime<Utc>) -> HaltState {
        self.halt(symbol).at(at, self.rule)
    }

    /// Whether a horizon or resting label's span, from its read to its exit or its window's end, overlaps a halt or
    /// silence of its name seen so far; a close or a read awaiting it spans nothing here.
    pub fn spans_halt(&self, labeled: &Labeled) -> bool {
        let (symbol, from, to) = match labeled {
            Labeled::Horizon(forward) => (&forward.symbol, forward.at, forward.label.exit_at),
            Labeled::Resting(forward) => (
                &forward.symbol,
                forward.at,
                forward.at + self.resting.duration(),
            ),
            Labeled::AwaitingClose(_) | Labeled::Close(_) => return false,
        };
        let open = self
            .halt(symbol)
            .code()
            .is_some_and(|halt| halt.since() < to);
        // A silence no event has ended yet, as one a held probe is booked through at the last read.
        let silent = self
            .last_seen(symbol)
            .is_some_and(|last| last < to && self.rule.silent(last, to));
        open || silent
            || self
                .spans
                .get(symbol)
                .is_some_and(|spans| spans.iter().any(|span| span.overlaps(from, to)))
    }

    /// Settles the probes of `symbol` waiting on an event at `known_at`: one not halted whose silence ran short of the
    /// rule's gap reads the quote in force at it, and a halted one waits for a firm quote, a `touched` event on a name
    /// no condition holds halted, and exits at it.
    fn settle(
        &mut self,
        symbol: &Symbol,
        known_at: DateTime<Utc>,
        touched: bool,
        emit: &mut impl FnMut(Labeled),
    ) {
        let Some(waiting) = self.waiting.remove(symbol) else {
            return;
        };
        let free = self.halt(symbol).code().is_none();
        let mut still = Vec::new();
        for mut probe in waiting {
            if touched {
                let quote = &self.quotes[symbol];
                probe.adverse = probe.adverse.seen(quote.bid(), quote.ask());
            }
            let halted = probe.halted.or_else(|| {
                self.rule
                    .silent(probe.last_seen, known_at)
                    .then_some(HaltSignal::QuoteGap)
            });
            match (halted, touched && free) {
                (None, _) => emit(probe.at_probe()),
                (Some(signal), true) => {
                    let label = HorizonLabel::new(
                        &probe.read.touch,
                        &self.quotes[symbol],
                        probe
                            .read
                            .index
                            .zip(self.quotes.get(&self.index).map(doubled_mid)),
                    );
                    let cause = ExitCause::AfterHalt {
                        probed_at: probe.probed_at,
                        signal,
                    };
                    emit(probe.with_cause(cause, known_at, label));
                }
                (Some(signal), false) => {
                    probe.halted = Some(signal);
                    still.push(probe);
                }
            }
        }
        if !still.is_empty() {
            self.waiting.insert(symbol.clone(), still);
        }
    }

    /// Fills each order resting on `symbol` since before `known_at` that a print at `price` reaches under each bound.
    fn fill(&mut self, symbol: &Symbol, known_at: DateTime<Utc>, price: Price) {
        let Some(open) = self.resting_open.get(symbol) else {
            return;
        };
        for number in open {
            let label = &mut self.pending[number - self.dropped];
            if label.read.at >= known_at {
                break;
            }
            for side in Side::iter() {
                let limit = match side {
                    Side::Buy => label.read.touch.bid(),
                    Side::Sell => label.read.touch.ask(),
                };
                for bound in FillBound::iter() {
                    let fill = &mut label.fills[side_index(side)][bound_index(bound)];
                    if fill.is_none() && bound.fills(side, limit, price) {
                        *fill = Some(known_at - label.read.at);
                    }
                }
            }
        }
    }

    /// Resolves every probe still pending against the last quotes and emits the labels.
    pub fn close(&mut self, mut emit: impl FnMut(Labeled)) {
        self.resolve(|_| true, &mut emit);
    }

    fn resolve(&mut self, due: impl Fn(DateTime<Utc>) -> bool, emit: &mut impl FnMut(Labeled)) {
        let Self {
            resting,
            last_read,
            index,
            probes,
            quotes,
            pending,
            dropped,
            closing,
            closed,
            resting_open,
            halts,
            extremes,
            before_halt,
            worst,
            waiting,
            rule,
            ..
        } = self;
        let index_mid = quotes.get(index).map(doubled_mid);
        for (probe, resolved) in probes.iter_mut() {
            while let Some(label) = pending.get(*resolved - *dropped) {
                let read = &label.read;
                let instant = match *probe {
                    Probe::After(seconds) => read.at + TimeDelta::seconds(i64::from(seconds.get())),
                    Probe::WindowEnd => read.at + resting.duration(),
                };
                let past = instant > *last_read;
                if !past && !due(instant) {
                    break;
                }
                let quote = &quotes[&read.symbol];
                let halt = halts.get(&read.symbol).copied().unwrap_or_default();
                emit(match (*probe, past) {
                    (Probe::After(seconds), true) => Labeled::Horizon(read.forward(AtHorizon {
                        horizon: Horizon::After(seconds),
                        exit_at: instant,
                        label: Err(ExitUnread::PastLastRead),
                        cause: ExitCause::Horizon,
                    })),
                    (Probe::After(seconds), false)
                        if halt.code().is_none() && matches!(rule, HaltRule::Conditions { .. }) =>
                    {
                        Labeled::Horizon(read.forward(AtHorizon {
                            horizon: Horizon::After(seconds),
                            exit_at: instant,
                            label: Ok(HorizonLabel::new(
                                &read.touch,
                                quote,
                                read.index.zip(index_mid),
                            )),
                            cause: ExitCause::Horizon,
                        }))
                    }
                    // A probe on a halted name, or one whose silence the rule must still measure, waits on the
                    // name's next event.
                    (Probe::After(seconds), false) => {
                        waiting
                            .entry(read.symbol.clone())
                            .or_default()
                            .push(Waiting {
                                read: read.clone(),
                                seconds,
                                probed_at: instant,
                                quote: quote.clone(),
                                index: index_mid,
                                last_seen: halt.last_seen().unwrap_or(read.touch.since()),
                                halted: halt.code().map(|_| HaltSignal::Condition),
                                adverse: extremes.get(&read.symbol).map_or_else(
                                    Adverse::default,
                                    |seconds| {
                                        seconds
                                            .iter()
                                            .rev()
                                            .take_while(|(second, ..)| {
                                                *second >= read.at.timestamp()
                                            })
                                            .fold(Adverse::default(), |adverse, (_, low, high)| {
                                                adverse.seen(*low, *high)
                                            })
                                    },
                                ),
                            });
                        *resolved += 1;
                        continue;
                    }
                    (Probe::WindowEnd, true) => {
                        Labeled::Resting(read.forward(Err(UnknownCause::WindowPastLastRead)))
                    }
                    (Probe::WindowEnd, false) => {
                        resting_open
                            .get_mut(&read.symbol)
                            .and_then(VecDeque::pop_front)
                            .expect("a window inside the session is open until it ends");
                        let labels =
                            RestingLabels::new(instant, quote.bid(), quote.ask(), |side, bound| {
                                label.fills[side_index(side)][bound_index(bound)]
                            })
                            .expect(
                                "fills follow arrival and a print through a limit is also at it",
                            );
                        Labeled::Resting(read.forward(Ok(labels)))
                    }
                });
                *resolved += 1;
            }
        }
        while probes.iter().all(|(_, resolved)| *resolved > *dropped) {
            pending.pop_front().expect("a resolved label is pending");
            *dropped += 1;
        }
        if due(*last_read) {
            // A probe still waiting at the last read exits at the quote in force at it; one a halt or silence holds is
            // labeled at the last firm quote before it and booked unexited rather than dropped.
            for probe in std::mem::take(waiting).into_values().flatten() {
                let halted = probe.halted.or_else(|| {
                    rule.silent(probe.last_seen, *last_read)
                        .then_some(HaltSignal::QuoteGap)
                });
                emit(match halted {
                    None => probe.at_probe(),
                    Some(signal) => {
                        // A silence held no firm quote, so the probe's is the last before it; a pause may have.
                        let before = match signal {
                            HaltSignal::Condition => {
                                before_halt.get(&probe.read.symbol).unwrap_or(&probe.quote)
                            }
                            HaltSignal::QuoteGap => &probe.quote,
                        };
                        let label = HorizonLabel::new(
                            &probe.read.touch,
                            before,
                            probe.read.index.zip(index_mid),
                        );
                        let cause = ExitCause::HaltedThroughClose {
                            probed_at: probe.probed_at,
                            signal,
                            adverse: probe.adverse,
                        };
                        probe.with_cause(cause, *last_read, label)
                    }
                });
            }
            *closed = true;
            // A name halted or silent at the last read closes as a probe there would, at the last firm quote before it.
            for symbol in std::mem::take(closing) {
                let signal = match halts
                    .get(&symbol)
                    .copied()
                    .unwrap_or_default()
                    .at(*last_read, *rule)
                {
                    HaltState::Halted(signal) => Some(signal),
                    HaltState::Trading => None,
                };
                let quote = match signal {
                    Some(HaltSignal::Condition) => {
                        before_halt.get(&symbol).unwrap_or(&quotes[&symbol])
                    }
                    Some(HaltSignal::QuoteGap) | None => &quotes[&symbol],
                };
                emit(Labeled::Close(CloseQuote {
                    quote: quote.clone(),
                    exit_at: *last_read,
                    index: index_mid,
                    halted: signal
                        .map(|signal| (signal, worst.get(&symbol).cloned().unwrap_or_default())),
                    symbol,
                }));
            }
        }
    }
}

/// Why a read and its labels make no event row.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EventRowRefusal {
    #[error("the label of {symbol} {forward:?} at {at} is not the read's, {read:?} at {read_at}")]
    OtherRead {
        symbol: Symbol,
        forward: EventNumber,
        at: DateTime<Utc>,
        read: EventNumber,
        read_at: DateTime<Utc>,
    },
    #[error("the read holds no valid touch: {touch:?}")]
    Untouched { touch: DecisionQuote },
    #[error("the read's touch {read:?} is not the one its label was measured from, {forward:?}")]
    TouchDiffers {
        read: StandingQuote,
        forward: StandingQuote,
    },
    #[error("the trailing spread {value:?} converts to no spread")]
    TrailingSpread { value: FeatureValue },
    #[error(transparent)]
    TouchAfterArrival(TouchAfterArrival),
}

fn check_seam(
    symbol: &Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: &StandingQuote,
    exit: &Forward<AtHorizon>,
    resting: &Forward<Result<RestingLabels, UnknownCause>>,
) -> Result<(), EventRowRefusal> {
    for (forward_symbol, forward_quote, forward_at, measured) in [
        (exit.symbol(), exit.quote(), exit.at(), exit.touch()),
        (
            resting.symbol(),
            resting.quote(),
            resting.at(),
            resting.touch(),
        ),
    ] {
        if (forward_symbol, forward_quote, forward_at) != (symbol, quote, at) {
            return Err(EventRowRefusal::OtherRead {
                symbol: forward_symbol.clone(),
                forward: forward_quote,
                at: forward_at,
                read: quote,
                read_at: at,
            });
        }
        if measured != touch {
            return Err(EventRowRefusal::TouchDiffers {
                read: touch.clone(),
                forward: measured.clone(),
            });
        }
    }
    Ok(())
}

/// The event row built from a read's key, touch and trailing spread with its horizon and resting labels.
pub fn event_row_from_parts(
    symbol: &Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: &StandingQuote,
    trailing_spread: Spread,
    exit: &Forward<AtHorizon>,
    resting: &Forward<Result<RestingLabels, UnknownCause>>,
) -> Result<EventRow, EventRowRefusal> {
    check_seam(symbol, quote, at, touch, exit, resting)?;
    EventRow::new(
        symbol.clone(),
        at,
        touch.clone(),
        trailing_spread,
        exit.label().label().map(|label| label.exit()),
        resting.label(),
    )
    .map_err(EventRowRefusal::TouchAfterArrival)
}

/// The event row `read` makes with its label at one horizon and its resting labels, the session's mean spread taken
/// in millionths at the touch's mid.
pub fn event_row(
    read: &Read,
    exit: &Forward<AtHorizon>,
    resting: &Forward<Result<RestingLabels, UnknownCause>>,
) -> Result<EventRow, EventRowRefusal> {
    let Some(touch) = read.touch().standing() else {
        return Err(EventRowRefusal::Untouched {
            touch: read.touch(),
        });
    };
    check_seam(
        read.symbol(),
        read.quote(),
        read.at(),
        &touch,
        exit,
        resting,
    )?;
    let value = read.features().get(Feature::ScreenTrailingSpread);
    let trailing_spread = value
        .ok()
        .and_then(|basis_points| trailing_spread(basis_points, doubled_mid(&touch)))
        .ok_or(EventRowRefusal::TrailingSpread { value })?;
    EventRow::new(
        read.symbol().clone(),
        read.at(),
        touch,
        trailing_spread,
        exit.label().label().map(|label| label.exit()),
        resting.label(),
    )
    .map_err(EventRowRefusal::TouchAfterArrival)
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveTime, TimeZone};
    use proptest::prelude::*;

    use super::*;
    use crate::common::fold::event::{PrintUpdate, PrintVenue, QuoteUpdate};
    use crate::common::fold::read::Features;
    use crate::common::laboratory::entry::Resting;
    use crate::common::market::Shares;
    use crate::common::market::quote_bars::Spread;
    use crate::common::market::quote_conditions::Halt;
    use crate::common::market::state::LastQuote;
    use crate::common::market::trade_bars::{Eligibility, UpdateRules};
    use crate::common::time::SessionDate;

    /// 2026-03-02, 09:30 to 16:00 Eastern, which is 14:30 to 21:00 UTC, so its last read is 20:59:59 UTC.
    fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(16, 0)).unwrap()
    }

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn cents(cents: i64) -> Price {
        Price::from_ticks(cents * 10_000).unwrap()
    }

    fn two_sided(bid_cents: i64, ask_cents: i64) -> QuoteSides {
        QuoteSides::of(
            Some(cents(bid_cents)),
            Some(cents(ask_cents)),
            Shares::whole(100).unwrap(),
            Shares::whole(200).unwrap(),
        )
    }

    fn crossed(bid_cents: i64, ask_cents: i64) -> QuoteSides {
        let sides = two_sided(bid_cents, ask_cents);
        assert!(matches!(sides, QuoteSides::Crossed(_)), "{sides:?}");
        sides
    }

    fn quote(raw: &str, milliseconds: i64, sides: QuoteSides) -> FoldEvent {
        let at = instant(milliseconds);
        FoldEvent::Quote(QuoteUpdate::new(symbol(raw), at, at, sides).unwrap())
    }

    fn number(number: u64) -> EventNumber {
        let mut quote = EventNumber::FIRST;
        for _ in 1..number {
            quote = quote.next();
        }
        quote
    }

    fn standing(quoted_at: i64, bid: i64, ask: i64) -> StandingQuote {
        StandingQuote::new(
            instant(quoted_at),
            cents(bid),
            cents(ask),
            Shares::whole(100).unwrap(),
            Shares::whole(200).unwrap(),
        )
        .unwrap()
    }

    /// A read of `raw` at `milliseconds`, keyed by `quote`, touching a quote of `quoted_at`.
    fn read(raw: &str, quote: u64, milliseconds: i64, quoted_at: i64, bid: i64, ask: i64) -> Read {
        Read::new(
            symbol(raw),
            number(quote),
            instant(milliseconds),
            DecisionQuote::Quoted(LastQuote::of_standing(&standing(quoted_at, bid, ask))),
            Features::measure(|_| Ok(20.0)),
            crate::common::fold::halt::HaltState::Trading,
        )
    }

    fn seconds(seconds: u32) -> NonZeroU32 {
        NonZeroU32::new(seconds).unwrap()
    }

    fn labeler(horizons: &[u32], resting: u32) -> Labeler {
        let horizons =
            ForwardHorizons::from_seconds(horizons.iter().copied().map(seconds).collect());
        Labeler::new(
            &horizons,
            RestingWindow::from_seconds(seconds(resting)),
            &session(),
            HaltRule::Conditions {
                unresumed_pause: HaltSpan::new(TimeDelta::seconds(60)).unwrap(),
            },
        )
    }

    /// A hundred-share print of `raw` on an exchange at `milliseconds` and `price` cents, under `rules`.
    fn print_under(raw: &str, milliseconds: i64, price: i64, rules: UpdateRules) -> FoldEvent {
        let at = instant(milliseconds);
        FoldEvent::Print(
            PrintUpdate::new(
                symbol(raw),
                at,
                at,
                cents(price),
                Shares::whole(100).unwrap(),
                false,
                PrintVenue::Exchange,
                Eligibility::Resolved(rules),
            )
            .unwrap(),
        )
    }

    /// A regular print, eligible to set the session's high and low.
    fn print(raw: &str, milliseconds: i64, price: i64) -> FoldEvent {
        print_under(raw, milliseconds, price, UpdateRules::EVERYTHING)
    }

    /// `labels` with each read awaiting the close dropped and each close quote replaced by the close labels of its
    /// name's reads, in the order they were tracked.
    fn joined(labels: &[Labeled]) -> Vec<Labeled> {
        let awaiting: Vec<&Forward<IndexAtRead>> = labels
            .iter()
            .filter_map(|labeled| match labeled {
                Labeled::AwaitingClose(forward) => Some(forward),
                Labeled::Horizon(_) | Labeled::Resting(_) | Labeled::Close(_) => None,
            })
            .collect();
        labels
            .iter()
            .flat_map(|labeled| match labeled {
                Labeled::Horizon(_) | Labeled::Resting(_) => vec![labeled.clone()],
                Labeled::AwaitingClose(_) => Vec::new(),
                Labeled::Close(close) => awaiting
                    .iter()
                    .filter(|forward| forward.symbol() == close.symbol())
                    .map(|forward| Labeled::Horizon(close_label(forward, close).unwrap()))
                    .collect(),
            })
            .collect()
    }

    /// Tracks `read`, keeping the read awaiting the close among `labels`.
    fn track(labeler: &mut Labeler, read: &Read, labels: &mut Vec<Labeled>) {
        labels.push(Labeled::AwaitingClose(labeler.track(read).unwrap()));
    }

    /// Every joined label's key: symbol, quote number, read instant and the horizon, or `None` for the resting labels.
    fn keys(labels: &[Labeled]) -> Vec<(String, u64, DateTime<Utc>, Option<Horizon>)> {
        joined(labels)
            .iter()
            .map(|labeled| match labeled {
                Labeled::Horizon(forward) => (
                    forward.symbol().to_string(),
                    forward.quote().get(),
                    forward.at(),
                    Some(forward.label().horizon()),
                ),
                Labeled::Resting(forward) => (
                    forward.symbol().to_string(),
                    forward.quote().get(),
                    forward.at(),
                    None,
                ),
                Labeled::AwaitingClose(_) | Labeled::Close(_) => unreachable!("joined"),
            })
            .collect()
    }

    /// The joined label of `raw`'s read at `at` for `horizon`.
    fn at_horizon(labels: &[Labeled], raw: &str, at: i64, horizon: Horizon) -> Forward<AtHorizon> {
        joined(labels)
            .into_iter()
            .find_map(|labeled| match labeled {
                Labeled::Horizon(forward)
                    if forward.symbol().as_str() == raw
                        && forward.at() == instant(at)
                        && forward.label().horizon() == horizon =>
                {
                    Some(forward)
                }
                Labeled::Horizon(_)
                | Labeled::Resting(_)
                | Labeled::AwaitingClose(_)
                | Labeled::Close(_) => None,
            })
            .unwrap()
    }

    /// The resting labels of `raw`'s read at `at`.
    fn resting_of(
        labels: &[Labeled],
        raw: &str,
        at: i64,
    ) -> Forward<Result<RestingLabels, UnknownCause>> {
        labels
            .iter()
            .find_map(|labeled| match labeled {
                Labeled::Resting(forward)
                    if forward.symbol().as_str() == raw && forward.at() == instant(at) =>
                {
                    Some(forward.clone())
                }
                Labeled::Horizon(_)
                | Labeled::Resting(_)
                | Labeled::AwaitingClose(_)
                | Labeled::Close(_) => None,
            })
            .unwrap()
    }

    fn assert_near(value: f64, expected: f64) {
        assert!(
            (value - expected).abs() <= 1e-9 * expected.abs().max(1.0),
            "{value} against {expected}"
        );
    }

    #[test]
    fn test_a_horizon_is_named_by_its_whole_minutes_else_its_seconds() {
        assert_eq!(
            [
                Horizon::After(seconds(300)),
                Horizon::After(seconds(90)),
                Horizon::Close
            ]
            .map(Horizon::suffix),
            ["5", "seconds_90", "close"]
        );
        assert_eq!(
            ForwardHorizons::default()
                .horizons()
                .map(Horizon::suffix)
                .collect::<Vec<_>>(),
            ["1", "5", "15", "30", "60", "close"]
        );
    }

    fn halt(raw: &str, milliseconds: i64, halt: Halt) -> FoldEvent {
        FoldEvent::Halt(crate::common::fold::event::HaltUpdate::new(
            symbol(raw),
            instant(milliseconds),
            halt,
        ))
    }

    /// A labeler that has observed, tracked, halted and closed yields an unobserved one equal to a new labeler of the
    /// same inputs, so the panel's labeler starts from nothing the walk's has seen.
    #[test]
    fn test_an_unobserved_labeler_is_a_new_one_of_the_same_inputs() {
        let fresh = labeler(&[5, 30], 60);
        let mut labeler = fresh.clone();
        let mut labels = Vec::new();
        for event in [
            quote("SPY", 0, two_sided(50_000, 50_002)),
            quote("AAA", 0, two_sided(1000, 1002)),
            print("AAA", 100, 1001),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            halt("AAA", 1_000, Halt::Paused),
            halt("AAA", 300_000, Halt::Resumed),
            quote("AAA", 301_000, two_sided(950, 960)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        labeler.close(|labeled| labels.push(labeled));
        assert_ne!(labeler, fresh);
        assert_eq!(labeler.unobserved(), fresh);
    }

    /// A probe inside a pause waits through its resumption for the first firm quote after it and exits there at that
    /// quote, the cause naming the probe and the condition; a firm quote before the resumption does not end it.
    #[test]
    fn test_a_probe_in_a_paused_name_exits_at_the_first_firm_quote_after_resumption() {
        let mut labeler = labeler(&[5], 60);
        let mut labels = Vec::new();
        for event in [
            quote("SPY", 0, two_sided(50_000, 50_002)),
            quote("AAA", 0, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            halt("AAA", 1_000, Halt::Paused),
            quote("AAA", 7_000, two_sided(900, 902)),
            halt("AAA", 300_000, Halt::Resumed),
            quote("SPY", 300_500, two_sided(50_100, 50_102)),
            quote("AAA", 301_000, two_sided(950, 960)),
            quote("AAA", 302_000, two_sided(940, 950)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        labeler.close(|labeled| labels.push(labeled));
        let five = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(5))).label();
        assert_eq!(five.exit_at(), instant(301_000));
        assert_eq!(
            five.cause(),
            ExitCause::AfterHalt {
                probed_at: instant(5_500),
                signal: HaltSignal::Condition,
            }
        );
        let label = five.label().unwrap();
        assert_eq!(label.exit(), Touch::new(cents(950), cents(960)).unwrap());
        assert_eq!(
            label.exit_displayed(Side::Sell),
            Shares::whole(100).unwrap()
        );
        assert_near(
            label.index().unwrap().value(),
            10_000.0 * (100_202.0 / 100_002.0 - 1.0),
        );
        assert_eq!(
            five.cause().to_string(),
            "after_halt(condition, probed_at=2026-03-02T14:30:05.500+00:00)"
        );
    }

    /// The unresumed pause is the declaration's: under two minutes a firm quote a minute in leaves the pause open,
    /// and one past two minutes ends it.
    #[test]
    fn test_the_unresumed_pause_is_the_declared_span() {
        let mut labeler = Labeler::new(
            &ForwardHorizons::from_seconds([seconds(5)].into()),
            RestingWindow::from_seconds(seconds(60)),
            &session(),
            HaltRule::Conditions {
                unresumed_pause: HaltSpan::new(TimeDelta::seconds(120)).unwrap(),
            },
        );
        labeler.observe(&halt("AAA", 1_000, Halt::Paused), |_| {});
        labeler.observe(&quote("AAA", 62_000, two_sided(990, 992)), |_| {});
        assert_eq!(
            labeler.halted(&symbol("AAA"), instant(0)),
            HaltState::Halted(HaltSignal::Condition)
        );
        labeler.observe(&quote("AAA", 121_500, two_sided(990, 992)), |_| {});
        assert_eq!(
            labeler.halted(&symbol("AAA"), instant(0)),
            HaltState::Trading
        );
    }

    /// A pause no resumption code closes ends at the first firm quote after a print of the name, or after
    /// the rule's unresumed pause into it with no print; a firm quote before either does not end it.
    #[test]
    fn test_a_pause_without_a_resumption_code_ends_on_a_print_or_after_its_span() {
        let run = |events: Vec<FoldEvent>| {
            let mut labeler = labeler(&[5], 60);
            let mut labels = Vec::new();
            labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
                labels.push(labeled)
            });
            track(
                &mut labeler,
                &read("AAA", 2, 500, 0, 1000, 1002),
                &mut labels,
            );
            labeler.observe(&halt("AAA", 1_000, Halt::Paused), |labeled| {
                labels.push(labeled)
            });
            assert_eq!(
                labeler.halted(&symbol("AAA"), instant(0)),
                HaltState::Halted(HaltSignal::Condition)
            );
            for event in events {
                labeler.observe(&event, |labeled| labels.push(labeled));
            }
            let still = labeler.halted(&symbol("AAA"), instant(0)) != HaltState::Trading;
            labeler.close(|labeled| labels.push(labeled));
            let five = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(5))).label();
            (five.exit_at(), still)
        };
        // A firm quote 30 s in, with no print, leaves the pause open; one after a print ends it.
        assert_eq!(
            run(vec![
                quote("AAA", 30_000, two_sided(990, 992)),
                print("AAA", 40_000, 991),
                quote("AAA", 45_000, two_sided(995, 997)),
            ]),
            (instant(45_000), false)
        );
        // With no print, the first firm quote a minute into the pause ends it.
        assert_eq!(
            run(vec![
                quote("AAA", 30_000, two_sided(990, 992)),
                quote("AAA", 61_000, two_sided(995, 997)),
            ]),
            (instant(61_000), false)
        );
        // Neither: still halted at the close, booked at the last read.
        assert_eq!(
            run(vec![quote("AAA", 30_000, two_sided(990, 992))]),
            (instant(23_399_000), true)
        );
    }

    /// A halt span is positive: zero and a negative span are refused with the span they named, a second is taken.
    #[test]
    fn test_a_halt_span_refuses_a_non_positive_span() {
        assert_eq!(
            HaltSpan::new(TimeDelta::zero()),
            Err(HaltSpanRefusal::NotPositive {
                span: TimeDelta::zero()
            })
        );
        assert_eq!(
            HaltSpan::new(TimeDelta::seconds(-1)),
            Err(HaltSpanRefusal::NotPositive {
                span: TimeDelta::seconds(-1)
            })
        );
        assert_eq!(
            HaltSpan::new(TimeDelta::seconds(1)).map(HaltSpan::span),
            Ok(TimeDelta::seconds(1))
        );
    }

    fn gapped(resting: u32) -> Labeler {
        Labeler::new(
            &ForwardHorizons::from_seconds([seconds(5)].into()),
            RestingWindow::from_seconds(seconds(resting)),
            &session(),
            HaltRule::QuoteGap(HaltSpan::new(TimeDelta::seconds(60)).unwrap()),
        )
    }

    /// A one-sided quote shows no touch, so it neither ends a silence nor settles a waiting probe: the probe waits
    /// through it for the firm quote that ends the silence.
    #[test]
    fn test_a_one_sided_quote_does_not_end_a_silence() {
        let mut labeler = gapped(60);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
            labels.push(labeled)
        });
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            quote("AAA", 10_000, QuoteSides::OneSided),
            quote("AAA", 90_000, two_sided(1100, 1102)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        labeler.close(|labeled| labels.push(labeled));
        let five = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(5))).label();
        assert_eq!(five.exit_at(), instant(90_000));
        assert!(
            matches!(
                five.cause(),
                ExitCause::AfterHalt {
                    signal: HaltSignal::QuoteGap,
                    ..
                }
            ),
            "{:?}",
            five.cause()
        );
    }

    /// Under the quote-gap rule a name silent for the gap at a read is halted there, before any later event shows it.
    #[test]
    fn test_a_silence_already_long_enough_at_a_read_halts_the_name() {
        let mut labeler = gapped(60);
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        assert_eq!(
            labeler.halted(&symbol("AAA"), instant(30_000)),
            HaltState::Trading
        );
        assert_eq!(
            labeler.halted(&symbol("AAA"), instant(61_000)),
            HaltState::Halted(HaltSignal::QuoteGap)
        );
        assert_eq!(
            labeler.halted(&symbol("BBB"), instant(61_000)),
            HaltState::Trading
        );
    }

    /// A label emitted inside a stretch later found to be a silence is counted once the silence ends, not missed for
    /// having been emitted before it was known.
    #[test]
    fn test_a_label_inside_a_silence_found_later_is_counted() {
        let mut labeler = gapped(10);
        let mut labels = Vec::new();
        for event in [
            quote("AAA", 0, two_sided(1000, 1002)),
            quote("BBB", 0, two_sided(2000, 2002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            quote("BBB", 11_000, two_sided(2000, 2002)),
            quote("AAA", 90_000, two_sided(1100, 1102)),
        ] {
            let mut emitted = Vec::new();
            labeler.observe(&event, |labeled| emitted.push(labeled));
            for labeled in &emitted {
                labeler.count_span(labeled);
            }
            labels.extend(emitted);
        }
        // AAA's resting label (0.5 s to 10.5 s) was emitted at 11 s, before its silence was known; its horizon label
        // exits at 90 s after the silence.
        assert_eq!(labeler.spanning(), 2);
    }

    /// Under the quote-gap rule a probe inside a silence of at least the gap exits at the name's next firm quote,
    /// one in a shorter silence at the quote in force at it, and one whose silence no quote ends by the last read is
    /// booked there; each held label is counted as spanning its silence, ended or still open.
    #[test]
    fn test_a_silence_past_the_gap_holds_a_probe_and_a_shorter_one_does_not() {
        let mut labeler = Labeler::new(
            &ForwardHorizons::from_seconds([seconds(5)].into()),
            RestingWindow::from_seconds(seconds(60)),
            &session(),
            HaltRule::QuoteGap(HaltSpan::new(TimeDelta::seconds(60)).unwrap()),
        );
        let mut labels = Vec::new();
        for event in [
            quote("AAA", 0, two_sided(1000, 1002)),
            quote("BBB", 0, two_sided(2000, 2002)),
            quote("CCC", 0, two_sided(3000, 3002)),
            quote("DDD", 0, two_sided(4000, 4002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        for (raw, bid) in [("AAA", 1000), ("BBB", 2000), ("CCC", 3000), ("DDD", 4000)] {
            track(
                &mut labeler,
                &read(raw, 2, 500, 0, bid, bid + 2),
                &mut labels,
            );
        }
        for event in [
            // AAA quotes again 30 s on, inside the gap, so its probe reads the quote in force at it.
            quote("AAA", 30_000, two_sided(1010, 1012)),
            // BBB is silent for 90 s, so its probe waits for this quote and exits at it.
            quote("BBB", 90_000, two_sided(2100, 2102)),
            // CCC prints but never quotes again before the last read.
            print("CCC", 100_000, 3001),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        labeler.close(|labeled| labels.push(labeled));
        let five = |raw| at_horizon(&labels, raw, 500, Horizon::After(seconds(5))).label();
        assert_eq!(five("AAA").cause(), ExitCause::Horizon);
        assert_eq!(five("AAA").exit_at(), instant(5_500));
        assert_eq!(
            five("AAA").label().unwrap().exit(),
            Touch::new(cents(1000), cents(1002)).unwrap()
        );
        assert_eq!(five("BBB").exit_at(), instant(90_000));
        assert_eq!(
            five("BBB").cause(),
            ExitCause::AfterHalt {
                probed_at: instant(5_500),
                signal: HaltSignal::QuoteGap,
            }
        );
        assert_eq!(
            five("BBB").label().unwrap().exit(),
            Touch::new(cents(2100), cents(2102)).unwrap()
        );
        // CCC's silence runs through the last read, so it is labeled there at its last firm quote before the silence,
        // with the worst quotes seen since its read, its one quote in the read's own second.
        assert_eq!(
            (five("CCC").exit_at(), five("CCC").cause()),
            (
                instant(23_399_000),
                ExitCause::HaltedThroughClose {
                    probed_at: instant(5_500),
                    signal: HaltSignal::QuoteGap,
                    adverse: Adverse::new(Some(cents(3000)), Some(cents(3002))),
                }
            )
        );
        assert_eq!(
            five("CCC").label().unwrap().exit(),
            Touch::new(cents(3000), cents(3002)).unwrap()
        );
        // Every name is silent for the gap by the last read, so each close is held there at its last firm quote, bounded
        // by the worst firm quotes since its read's whole second.
        let closes: Vec<(ExitCause, Touch)> = ["AAA", "BBB", "CCC", "DDD"]
            .into_iter()
            .map(|raw| {
                let close = at_horizon(&labels, raw, 500, Horizon::Close).label();
                (close.cause(), close.label().unwrap().exit())
            })
            .collect();
        let held = |low, high| ExitCause::HaltedThroughClose {
            probed_at: instant(23_399_000),
            signal: HaltSignal::QuoteGap,
            adverse: Adverse::new(Some(cents(low)), Some(cents(high))),
        };
        assert_eq!(
            closes,
            [
                (
                    held(1000, 1012),
                    Touch::new(cents(1010), cents(1012)).unwrap()
                ),
                (
                    held(2000, 2102),
                    Touch::new(cents(2100), cents(2102)).unwrap()
                ),
                (
                    held(3000, 3002),
                    Touch::new(cents(3000), cents(3002)).unwrap()
                ),
                (
                    held(4000, 4002),
                    Touch::new(cents(4000), cents(4002)).unwrap()
                ),
            ]
        );
        // DDD never quotes or prints again, so only a silence still open at the last read holds its label.
        assert_eq!(
            ["AAA", "BBB", "CCC", "DDD"].map(|raw| labeler.spans_halt(&Labeled::Horizon(
                at_horizon(&labels, raw, 500, Horizon::After(seconds(5)))
            ))),
            [false, true, true, true]
        );
    }

    /// The conditions rule journals its unresumed pause in whole milliseconds, so a part second round-trips exactly.
    #[test]
    fn test_the_conditions_rule_journals_its_pause_in_milliseconds() {
        assert_eq!(
            HaltRule::Conditions {
                unresumed_pause: HaltSpan::new(TimeDelta::milliseconds(1_500)).unwrap(),
            }
            .to_string(),
            "conditions_unresumed_pause_milliseconds=1500"
        );
    }

    /// The quote-gap rule journals its gap in whole milliseconds, a part second and the declared minute alike.
    #[test]
    fn test_the_quote_gap_rule_journals_its_gap_in_milliseconds() {
        assert_eq!(
            HaltRule::QuoteGap(HaltSpan::new(TimeDelta::milliseconds(1_500)).unwrap()).to_string(),
            "conditions_and_quote_gap_milliseconds=1500"
        );
        assert_eq!(
            HaltRule::QuoteGap(HaltSpan::new(TimeDelta::seconds(60)).unwrap()).to_string(),
            "conditions_and_quote_gap_milliseconds=60000"
        );
    }

    /// A halt resolves the probes due strictly before it first: a probe a millisecond before the halt exits at its
    /// horizon, and one at the halt's own instant waits through it.
    #[test]
    fn test_a_halt_holds_a_probe_at_its_own_instant_and_not_one_before() {
        let run = |halted_at: i64| {
            let mut labeler = labeler(&[5], 60);
            let mut labels = Vec::new();
            labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
                labels.push(labeled)
            });
            track(
                &mut labeler,
                &read("AAA", 2, 500, 0, 1000, 1002),
                &mut labels,
            );
            for event in [
                halt("AAA", halted_at, Halt::Paused),
                halt("AAA", 10_000, Halt::Resumed),
                quote("AAA", 11_000, two_sided(1010, 1012)),
            ] {
                labeler.observe(&event, |labeled| labels.push(labeled));
            }
            labeler.close(|labeled| labels.push(labeled));
            // Resumed and quoted before the last read, the close exits at its horizon at the quote after the halt.
            let close = at_horizon(&labels, "AAA", 500, Horizon::Close).label();
            assert_eq!(
                (close.cause(), close.label().unwrap().exit()),
                (
                    ExitCause::Horizon,
                    Touch::new(cents(1010), cents(1012)).unwrap()
                )
            );
            let five = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(5))).label();
            (five.exit_at(), five.cause())
        };
        assert_eq!(run(5_501), (instant(5_500), ExitCause::Horizon));
        assert_eq!(
            run(5_500),
            (
                instant(11_000),
                ExitCause::AfterHalt {
                    probed_at: instant(5_500),
                    signal: HaltSignal::Condition,
                }
            )
        );
    }

    /// A pause code on a name already paused keeps the firm quote in force when the halt opened, so a probe held
    /// through the close is labeled at it rather than at a quote shown inside the halt.
    #[test]
    fn test_a_second_pause_keeps_the_quote_from_before_the_first() {
        let mut labeler = labeler(&[5], 60);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
            labels.push(labeled)
        });
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            halt("AAA", 1_000, Halt::Paused),
            quote("AAA", 7_000, two_sided(900, 902)),
            halt("AAA", 8_000, Halt::Paused),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        labeler.close(|labeled| labels.push(labeled));
        let five = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(5))).label();
        assert_eq!(
            five.cause(),
            ExitCause::HaltedThroughClose {
                probed_at: instant(5_500),
                signal: HaltSignal::Condition,
                adverse: Adverse::new(Some(cents(900)), Some(cents(1002))),
            }
        );
        assert_eq!(
            five.label().unwrap().exit(),
            Touch::new(cents(1000), cents(1002)).unwrap()
        );
        // Paused at the last read, its close is labeled as the probe is, at the last read.
        let close = at_horizon(&labels, "AAA", 500, Horizon::Close).label();
        assert_eq!(
            (close.cause(), close.label().unwrap().exit()),
            (
                ExitCause::HaltedThroughClose {
                    probed_at: instant(23_399_000),
                    signal: HaltSignal::Condition,
                    adverse: Adverse::new(Some(cents(900)), Some(cents(1002))),
                },
                Touch::new(cents(1000), cents(1002)).unwrap()
            )
        );
    }

    /// A name's worst quotes start at its first read awaiting the close, so a quote seconds before it is not kept, a
    /// later read of the name does not restart them, and a name never read keeps none.
    #[test]
    fn test_a_name_keeps_its_worst_quotes_only_from_its_first_awaiting_read() {
        let mut labeler = labeler(&[5], 60);
        let mut labels = Vec::new();
        for event in [
            quote("AAA", 0, two_sided(900, 902)),
            quote("BBB", 0, two_sided(900, 902)),
            quote("AAA", 10_000, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 3, 10_500, 10_000, 1000, 1002),
            &mut labels,
        );
        labeler.observe(&quote("AAA", 20_000, two_sided(950, 952)), |labeled| {
            labels.push(labeled)
        });
        track(
            &mut labeler,
            &read("AAA", 5, 25_000, 20_000, 950, 952),
            &mut labels,
        );
        labeler.observe(&quote("AAA", 30_000, two_sided(1010, 1012)), |labeled| {
            labels.push(labeled)
        });
        assert_eq!(labeler.worst.keys().collect::<Vec<_>>(), [&symbol("AAA")]);
        assert_eq!(
            labeler.worst[&symbol("AAA")].since(instant(0)),
            Adverse::new(Some(cents(950)), Some(cents(1012)))
        );
        assert_eq!(
            labeler.worst[&symbol("AAA")].since(instant(10_500)),
            Adverse::new(Some(cents(950)), Some(cents(1012)))
        );
    }

    /// Firm quotes fold into one entry per whole second, its lowest bid and highest ask, and a second is kept until it
    /// falls more than one past the longest horizon behind the latest.
    #[test]
    fn test_extremes_fold_per_second_and_keep_one_past_the_longest_horizon() {
        let mut labeler = labeler(&[5], 60);
        let origin = instant(0).timestamp();
        let seen = |labeler: &mut Labeler, milliseconds: i64, bid: i64, ask: i64| {
            labeler.observe(&quote("AAA", milliseconds, two_sided(bid, ask)), |_| {});
            labeler.extremes[&symbol("AAA")]
                .iter()
                .map(|(second, low, high)| (second - origin, *low, *high))
                .collect::<Vec<_>>()
        };
        seen(&mut labeler, 0, 1000, 1002);
        assert_eq!(
            seen(&mut labeler, 500, 990, 1001),
            [(0, cents(990), cents(1002))]
        );
        assert_eq!(
            seen(&mut labeler, 1_500, 1010, 1012),
            [(0, cents(990), cents(1002)), (1, cents(1010), cents(1012))]
        );
        // Second 6 is the longest horizon plus one past second 0, so second 0 is kept.
        assert_eq!(
            seen(&mut labeler, 6_000, 1020, 1022),
            [
                (0, cents(990), cents(1002)),
                (1, cents(1010), cents(1012)),
                (6, cents(1020), cents(1022))
            ]
        );
        assert_eq!(
            seen(&mut labeler, 7_000, 1030, 1032),
            [
                (1, cents(1010), cents(1012)),
                (6, cents(1020), cents(1022)),
                (7, cents(1030), cents(1032))
            ]
        );
    }

    /// A label emitted while its name's silence is still open is counted once the silence runs to the last read.
    #[test]
    fn test_a_silence_open_through_the_last_read_counts_the_labels_inside_it() {
        let mut labeler = gapped(10);
        let mut labels = Vec::new();
        for event in [
            quote("AAA", 0, two_sided(1000, 1002)),
            quote("BBB", 0, two_sided(2000, 2002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        let mut emitted = Vec::new();
        labeler.observe(&quote("BBB", 11_000, two_sided(2000, 2002)), |labeled| {
            emitted.push(labeled)
        });
        for labeled in &emitted {
            labeler.count_span(labeled);
        }
        // AAA's resting label (0.5 s to 10.5 s) is emitted at 11 s, and AAA is silent from 0 s to the last read.
        assert_eq!(emitted.len(), 1);
        assert_eq!(labeler.spanning(), 1);
    }

    /// A label whose span ends at its name's latest event leaves no stretch open behind it, so a silence after that
    /// event does not count it.
    #[test]
    fn test_a_label_ending_at_its_names_last_event_is_not_left_open() {
        let mut labeler = gapped(1);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
            labels.push(labeled)
        });
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            quote("AAA", 2_000, two_sided(1000, 1002)),
            FoldEvent::Clock(instant(5_500)),
            quote("AAA", 5_500, two_sided(1000, 1002)),
        ] {
            let mut emitted = Vec::new();
            labeler.observe(&event, |labeled| emitted.push(labeled));
            for labeled in &emitted {
                labeler.count_span(labeled);
            }
            labels.extend(emitted);
        }
        let five = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(5)));
        assert_eq!(five.label().exit_at(), instant(5_500));
        assert_eq!(labeler.spanning(), 0);
    }

    /// A label's span touches a halt or silence only at an endpoint without overlapping it: a halt opening at its
    /// exit, a silence starting at its exit, and a silence ending at its read span none of it.
    #[test]
    fn test_a_halt_or_silence_meeting_a_label_at_an_endpoint_is_not_spanned() {
        let five = |labels: &[Labeled], at: i64| {
            Labeled::Horizon(at_horizon(labels, "AAA", at, Horizon::After(seconds(5))))
        };
        // A pause opening at the label's exit.
        let mut labeler = labeler(&[5], 1);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
            labels.push(labeled)
        });
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            FoldEvent::Clock(instant(5_500)),
            halt("AAA", 5_500, Halt::Paused),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        assert!(!labeler.spans_halt(&five(&labels, 500)));
        // A silence starting at the label's exit.
        let mut labeler = gapped(1);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |labeled| {
            labels.push(labeled)
        });
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            FoldEvent::Clock(instant(5_500)),
            quote("AAA", 5_500, two_sided(1000, 1002)),
            quote("AAA", 90_000, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        assert!(!labeler.spans_halt(&five(&labels, 500)));
        // A silence ending at the label's read.
        let mut labeler = gapped(1);
        let mut labels = Vec::new();
        for event in [
            quote("AAA", 0, two_sided(1000, 1002)),
            quote("AAA", 90_000, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 3, 90_000, 90_000, 1000, 1002),
            &mut labels,
        );
        for event in [
            FoldEvent::Clock(instant(95_000)),
            quote("AAA", 95_000, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        assert!(!labeler.spans_halt(&five(&labels, 90_000)));
    }

    #[test]
    fn test_each_horizon_reads_the_last_valid_quote_at_or_before_it() {
        let mut labeler = labeler(&[1, 5, 23_398], 60);
        let mut labels = Vec::new();
        for event in [
            quote("SPY", 0, two_sided(50_000, 50_002)),
            quote("AAA", 0, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        for event in [
            // At the one-second probe itself, so it is read there.
            quote("AAA", 1_500, two_sided(1001, 1003)),
            // Neither a crossed nor a one-sided update outdates the last valid quote a probe reads.
            quote("AAA", 2_000, crossed(1010, 1005)),
            quote("AAA", 3_000, QuoteSides::OneSided),
            quote("SPY", 4_000, two_sided(50_100, 50_102)),
            // A locked quote is in force at the five-second probe.
            quote("AAA", 5_500, two_sided(1004, 1004)),
            quote("AAA", 5_501, two_sided(990, 992)),
        ] {
            labeler.observe(&event, |labeled| labels.push(labeled));
        }
        labeler.close(|labeled| labels.push(labeled));
        let key = |horizon| ("AAA".to_string(), 2, instant(500), horizon);
        assert_eq!(
            keys(&labels),
            [
                key(Some(Horizon::After(seconds(1)))),
                key(Some(Horizon::After(seconds(5)))),
                key(Some(Horizon::After(seconds(23_398)))),
                key(None),
                key(Some(Horizon::Close)),
            ]
        );
        let after = |seconds: u32| {
            at_horizon(
                &labels,
                "AAA",
                500,
                Horizon::After(NonZeroU32::new(seconds).unwrap()),
            )
        };
        assert_eq!(after(1).touch(), &standing(0, 1000, 1002));
        let one = after(1).label().label().unwrap();
        assert_eq!(one.exit(), Touch::new(cents(1001), cents(1003)).unwrap());
        assert_near(one.raw().value(), 10_000.0 * (2004.0 / 2002.0 - 1.0));
        assert_near(one.spread().value(), 10_000.0 * 0.02 / 10.02);
        assert_eq!(one.index().map(SignedBasisPoints::value), Ok(0.0));
        assert_near(one.net().unwrap().value(), one.raw().value());
        let five = after(5).label().label().unwrap();
        assert_eq!(five.exit(), Touch::new(cents(1004), cents(1004)).unwrap());
        assert_near(five.raw().value(), 10_000.0 * (2008.0 / 2002.0 - 1.0));
        assert_eq!(five.spread().value(), 0.0);
        assert_near(
            five.index().unwrap().value(),
            10_000.0 * (100_202.0 / 100_002.0 - 1.0),
        );
        assert_near(
            five.net().unwrap().value(),
            10_000.0 * (2008.0 / 2002.0 - 1.0) - 10_000.0 * (100_202.0 / 100_002.0 - 1.0),
        );
        // 14:30:00.5 plus 23,398 seconds is 20:59:58.5, the last horizon inside the session; the close reads the last
        // quote, at 20:59:59.
        let last = after(23_398).label().label().unwrap();
        assert_eq!(last.exit(), Touch::new(cents(990), cents(992)).unwrap());
        let close = at_horizon(&labels, "AAA", 500, Horizon::Close);
        assert_eq!(close.touch(), &standing(0, 1000, 1002));
        assert_eq!(
            close.label().label().unwrap().exit(),
            Touch::new(cents(990), cents(992)).unwrap()
        );
    }

    #[test]
    fn test_a_horizon_past_the_last_read_is_unread_and_no_index_quote_measures_no_index_return() {
        let mut labeler = labeler(&[23_399], 60);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        track(
            &mut labeler,
            &read("AAA", 2, 500, 0, 1000, 1002),
            &mut labels,
        );
        // A horizon past the last read is labeled at the next event, not held for the close.
        labeler.observe(&quote("SPY", 1_000, two_sided(50_000, 50_002)), |labeled| {
            labels.push(labeled)
        });
        assert_eq!(
            keys(&labels),
            [(
                "AAA".to_string(),
                2,
                instant(500),
                Some(Horizon::After(seconds(23_399)))
            )]
        );
        labeler.close(|labeled| labels.push(labeled));
        let past = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(23_399)));
        assert_eq!(past.label().exit_at(), instant(23_399_500));
        assert_eq!(past.label().label(), Err(ExitUnread::PastLastRead));
        let close_forward = at_horizon(&labels, "AAA", 500, Horizon::Close);
        assert_eq!(close_forward.label().exit_at(), instant(23_399_000));
        let close = close_forward.label().label().unwrap();
        assert_eq!(close.raw().value(), 0.0);
        assert_eq!(
            (close.index(), close.net()),
            (Err(IndexUnquoted), Err(IndexUnquoted))
        );
    }

    #[test]
    fn test_a_resting_order_fills_on_the_first_eligible_print_inside_its_window() {
        let mut labeler = labeler(&[1], 10);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler.observe(&quote("BBB", 0, two_sided(2000, 2002)), |_| {});
        labeler.track(&read("AAA", 2, 500, 0, 1000, 1002)).unwrap();
        labeler.track(&read("BBB", 3, 500, 0, 2000, 2002)).unwrap();
        // Through both of AAA's limits, but eligible to set no high or low, so it fills nothing.
        labeler.observe(
            &print_under("AAA", 1_500, 990, UpdateRules::VOLUME_ONLY),
            |labeled| labels.push(labeled),
        );
        for (raw, milliseconds, price) in [
            // At arrival, so before the window opens.
            ("AAA", 500, 990),
            // At the bid, which fills the buy only under the optimistic bound.
            ("AAA", 2_500, 1000),
            // BBB's print fills BBB's buy and nothing of AAA's.
            ("BBB", 3_000, 900),
            ("AAA", 4_000, 999),
            // At the window's end, which it reaches.
            ("AAA", 10_500, 1003),
        ] {
            labeler.observe(&print(raw, milliseconds, price), |labeled| {
                labels.push(labeled)
            });
        }
        // A print after the window's end fills nothing.
        labeler.observe(&quote("AAA", 10_500, two_sided(1005, 1008)), |labeled| {
            labels.push(labeled)
        });
        labeler.observe(&print("AAA", 10_501, 1100), |labeled| labels.push(labeled));
        labeler.close(|labeled| labels.push(labeled));
        let resting = |raw: &str| {
            let rows = keys(&labels)
                .into_iter()
                .filter(|(symbol, _, _, horizon)| symbol == raw && horizon.is_none())
                .count();
            assert_eq!(rows, 1, "{raw}");
            resting_of(&labels, raw, 500).label()
        };
        let row = EventRow::new(
            symbol("AAA"),
            instant(500),
            standing(0, 1000, 1002),
            Spread::from_ticks(0),
            Err(ExitUnread::PastLastRead),
            resting("AAA"),
        )
        .unwrap();
        assert_eq!(
            [
                row.resting(Side::Buy, FillBound::Optimistic),
                row.resting(Side::Buy, FillBound::Conservative),
                row.resting(Side::Sell, FillBound::Optimistic),
                row.resting(Side::Sell, FillBound::Conservative),
            ],
            [
                Resting::Filled {
                    after: TimeDelta::seconds(2),
                    price: cents(1000)
                },
                Resting::Filled {
                    after: TimeDelta::milliseconds(3_500),
                    price: cents(1000)
                },
                Resting::Filled {
                    after: TimeDelta::seconds(10),
                    price: cents(1002)
                },
                Resting::Filled {
                    after: TimeDelta::seconds(10),
                    price: cents(1002)
                },
            ]
        );
        let other = EventRow::new(
            symbol("BBB"),
            instant(500),
            standing(0, 2000, 2002),
            Spread::from_ticks(0),
            Err(ExitUnread::PastLastRead),
            resting("BBB"),
        )
        .unwrap();
        assert_eq!(
            other.resting(Side::Sell, FillBound::Optimistic),
            Resting::Unfilled {
                cross_at_window: cents(2000)
            }
        );
        assert_eq!(
            other.resting(Side::Buy, FillBound::Optimistic),
            Resting::Filled {
                after: TimeDelta::milliseconds(2_500),
                price: cents(2000)
            }
        );
    }

    #[test]
    fn test_a_window_past_the_last_read_leaves_the_resting_labels_unknown() {
        let mut labeler = labeler(&[1], 60);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        // 20:59:00 plus a minute passes 20:59:59.
        labeler
            .track(&read("AAA", 2, 23_340_000, 0, 1000, 1002))
            .unwrap();
        assert_eq!(
            labeler.track(&read("AAA", 3, 23_339_000, 0, 1000, 1002)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(23_340_000),
                at: instant(23_339_000)
            })
        );
        labeler.observe(&print("AAA", 23_341_000, 900), |labeled| {
            labels.push(labeled)
        });
        labeler.close(|labeled| labels.push(labeled));
        assert_eq!(
            resting_of(&labels, "AAA", 23_340_000).label(),
            Err(UnknownCause::WindowPastLastRead)
        );
    }

    #[test]
    fn test_labels_are_emitted_as_each_probe_resolves_and_only_the_close_waits_for_the_last_read() {
        let mut labeler = labeler(&[1], 1);
        let mut emitted = Vec::new();
        let mut awaiting = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        track(
            &mut labeler,
            &read("AAA", 2, 0, 0, 1000, 1002),
            &mut awaiting,
        );
        track(
            &mut labeler,
            &read("AAA", 3, 100, 0, 1000, 1002),
            &mut awaiting,
        );
        let mut counts = Vec::new();
        for event in [
            FoldEvent::Clock(instant(1_000)),
            FoldEvent::Clock(instant(23_398_999)),
            quote("AAA", 23_399_000, two_sided(1001, 1003)),
            FoldEvent::Clock(instant(23_399_000)),
        ] {
            labeler.observe(&event, |labeled| emitted.push(labeled));
            counts.push(emitted.len());
        }
        // The first read's horizon and window end at one second, the second's a tenth later; the close's probe, at
        // the last read, waits for a clock at it, and emits one quote for the name, stamped there.
        assert_eq!(counts, vec![2, 4, 4, 5]);
        let closing: Vec<Labeled> = awaiting.iter().chain(&emitted[4..]).cloned().collect();
        let close =
            |quote: u64, at: i64| ("AAA".to_string(), quote, instant(at), Some(Horizon::Close));
        assert_eq!(keys(&closing), [close(2, 0), close(3, 100)]);
        assert_eq!(
            at_horizon(&closing, "AAA", 0, Horizon::Close)
                .label()
                .label()
                .unwrap()
                .exit(),
            Touch::new(cents(1001), cents(1003)).unwrap()
        );
        // A read at the last read itself, after its close quotes, would have no close quote.
        assert_eq!(
            labeler.track(&read("AAA", 4, 23_399_000, 23_399_000, 1001, 1003)),
            Err(TrackRefusal::AfterClose {
                at: instant(23_399_000)
            })
        );
        let mut late = Vec::new();
        labeler.close(|labeled| late.push(labeled));
        assert!(late.is_empty());
    }

    #[test]
    fn test_a_close_label_is_refused_another_names_quote_or_one_before_the_read() {
        let mut labeler = labeler(&[1], 1);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler.observe(&quote("BBB", 0, two_sided(2000, 2002)), |_| {});
        let awaiting = labeler.track(&read("AAA", 2, 500, 0, 1000, 1002)).unwrap();
        labeler.track(&read("BBB", 3, 500, 0, 2000, 2002)).unwrap();
        labeler.close(|labeled| labels.push(labeled));
        let closes: Vec<CloseQuote> = labels
            .into_iter()
            .filter_map(|labeled| match labeled {
                Labeled::Close(close) => Some(close),
                Labeled::Horizon(_) | Labeled::Resting(_) | Labeled::AwaitingClose(_) => None,
            })
            .collect();
        assert_eq!(
            closes
                .iter()
                .map(|close| (close.symbol().to_string(), close.exit_at()))
                .collect::<Vec<_>>(),
            [
                ("AAA".to_string(), instant(23_399_000)),
                ("BBB".to_string(), instant(23_399_000))
            ]
        );
        assert_eq!(
            close_label(&awaiting, &closes[1]),
            Err(CloseMismatch::OtherSymbol {
                read: symbol("AAA"),
                close: symbol("BBB")
            })
        );
        let late = Forward::awaiting(
            symbol("AAA"),
            number(2),
            instant(23_399_001),
            standing(0, 1000, 1002),
            IndexAtRead::new(None),
        );
        assert_eq!(
            close_label(&late, &closes[0]),
            Err(CloseMismatch::ReadAfterClose {
                at: instant(23_399_001),
                exit_at: instant(23_399_000)
            })
        );
        assert_eq!(
            close_label(&awaiting, &closes[0])
                .unwrap()
                .label()
                .exit_at(),
            instant(23_399_000)
        );
    }

    #[test]
    fn test_a_read_is_refused_without_a_quote_out_of_order_or_after_the_last_read() {
        let mut labeler = labeler(&[1], 1);
        assert_eq!(
            labeler.track(&read("AAA", 2, 0, 0, 1000, 1002)),
            Err(TrackRefusal::NoQuote {
                symbol: symbol("AAA")
            })
        );
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler
            .track(&read("AAA", 2, 1_000, 0, 1000, 1002))
            .unwrap();
        assert_eq!(
            labeler.track(&read("AAA", 3, 999, 0, 1000, 1002)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(1_000),
                at: instant(999)
            })
        );
        // A read behind an observed event would take a later quote as its touch.
        labeler.observe(&quote("AAA", 2_000, two_sided(1001, 1003)), |_| {});
        assert_eq!(
            labeler.track(&read("AAA", 3, 1_500, 0, 1000, 1002)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(2_000),
                at: instant(1_500)
            })
        );
        labeler
            .track(&read("AAA", 3, 2_000, 2_000, 1001, 1003))
            .unwrap();
        labeler.observe(&print("AAA", 3_000, 1002), |_| {});
        assert_eq!(
            labeler.track(&read("AAA", 4, 2_500, 2_000, 1001, 1003)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(3_000),
                at: instant(2_500)
            })
        );
        assert_eq!(
            labeler.track(&read("AAA", 4, 23_399_001, 2_000, 1001, 1003)),
            Err(TrackRefusal::AfterLastRead {
                at: instant(23_399_001),
                last_read: instant(23_399_000)
            })
        );
    }

    #[test]
    fn test_an_event_row_joins_a_read_to_its_labels_at_one_horizon() {
        let mut labeler = labeler(&[1], 1);
        let mut labels = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        let first = read("AAA", 2, 500, 0, 1000, 1002);
        labeler.track(&first).unwrap();
        labeler.track(&read("AAA", 3, 600, 0, 1000, 1002)).unwrap();
        labeler.observe(&quote("AAA", 1_200, two_sided(1001, 1003)), |_| {});
        labeler.close(|labeled| labels.push(labeled));
        let exit = at_horizon(&labels, "AAA", 500, Horizon::After(seconds(1)));
        let resting = resting_of(&labels, "AAA", 500);
        let row = event_row(&first, &exit, &resting).unwrap();
        assert_eq!(
            row.exit(),
            Ok(Touch::new(cents(1001), cents(1003)).unwrap())
        );
        // Twenty basis points of a $10.01 mid is 20,020 millionths.
        assert_eq!(row.trailing_spread(), Spread::from_ticks(20_020));
        assert_eq!(
            (row.arrival(), row.touch().since()),
            (instant(500), instant(0))
        );
        // Each read differs from the labels' in exactly one key field.
        let other = |read: Read| EventRowRefusal::OtherRead {
            symbol: symbol("AAA"),
            forward: number(2),
            at: instant(500),
            read: read.quote(),
            read_at: read.at(),
        };
        for differing in [
            read("BBB", 2, 500, 0, 1000, 1002),
            read("AAA", 3, 500, 0, 1000, 1002),
            read("AAA", 2, 600, 0, 1000, 1002),
        ] {
            assert_eq!(
                event_row(&differing, &exit, &resting),
                Err(other(differing.clone()))
            );
        }
        // The resting labels of the next read.
        assert_eq!(
            event_row(&first, &exit, &resting_of(&labels, "AAA", 600)),
            Err(EventRowRefusal::OtherRead {
                symbol: symbol("AAA"),
                forward: number(3),
                at: instant(600),
                read: number(2),
                read_at: instant(500)
            })
        );
        let retouched = read("AAA", 2, 500, 100, 1000, 1002);
        assert_eq!(
            event_row(&retouched, &exit, &resting),
            Err(EventRowRefusal::TouchDiffers {
                read: standing(100, 1000, 1002),
                forward: standing(0, 1000, 1002)
            })
        );
        let crossed = DecisionQuote::Crossed {
            quoted_at: instant(400),
            bid: cents(1003),
            ask: cents(1002),
        };
        let untouched = Read::new(
            symbol("AAA"),
            number(2),
            instant(500),
            crossed,
            Features::measure(|_| Ok(1.0)),
            crate::common::fold::halt::HaltState::Trading,
        );
        assert_eq!(
            event_row(&untouched, &exit, &resting),
            Err(EventRowRefusal::Untouched { touch: crossed })
        );
        // A billionth of a basis point below zero rounds to -0.0 ticks, which the range alone would admit.
        for basis_points in [-1.0, -1e-9] {
            let negative = Read::new(
                symbol("AAA"),
                number(2),
                instant(500),
                first.touch(),
                Features::measure(|_| Ok(basis_points)),
                crate::common::fold::halt::HaltState::Trading,
            );
            assert_eq!(
                event_row(&negative, &exit, &resting),
                Err(EventRowRefusal::TrailingSpread {
                    value: Ok(basis_points)
                })
            );
        }
    }

    /// AAA and SPY quotes and AAA prints over the first two minutes, with reads of AAA at whole tenths of a second.
    /// Quotes as (milliseconds, kind, bid cents, spread cents), prints as (milliseconds, cents), and read tenths.
    type Session = (Vec<(i64, u8, i64, i64)>, Vec<(i64, i64)>, Vec<i64>);

    fn any_session() -> impl Strategy<Value = Session> {
        let quotes = prop::collection::vec((0..120_000i64, 0..6u8, 990..1010i64, 0..3i64), 1..80);
        let prints = prop::collection::vec((0..120_000i64, 985..1015i64), 0..60);
        let reads = prop::collection::vec(0..1_200i64, 0..30);
        (quotes, prints, reads)
    }

    /// The last valid quote of `raw` at or before `at`, scanned from every quote.
    fn scanned(quotes: &[(i64, &str, QuoteSides)], raw: &str, at: i64) -> Option<(i64, i64)> {
        quotes
            .iter()
            .rev()
            .filter(|(milliseconds, name, _)| *name == raw && *milliseconds <= at)
            .find_map(|(_, _, sides)| match sides {
                QuoteSides::TwoSided(sides) => Some((sides.bid().ticks(), sides.ask().ticks())),
                QuoteSides::OneSided | QuoteSides::Crossed(_) => None,
            })
    }

    proptest! {
        /// Every label equals a brute-force scan of the session's last valid quotes, locked ones included, however
        /// clocks are interleaved.
        #[test]
        fn property_labels_match_a_scan_of_every_event((quotes, prints, reads) in any_session(), clocked in any::<bool>()) {
            let mut quotes: Vec<(i64, &str, QuoteSides)> = quotes
                .into_iter()
                .map(|(milliseconds, kind, bid, spread)| {
                    let sides = match kind {
                        0 => QuoteSides::OneSided,
                        1 => crossed(bid + 1, bid),
                        _ => two_sided(bid, bid + spread),
                    };
                    (milliseconds, ["AAA", "SPY"][usize::from(kind % 2)], sides)
                })
                .collect();
            quotes.sort_by_key(|(milliseconds, _, _)| *milliseconds);
            let mut prints = prints;
            prints.sort_unstable();
            let mut reads: Vec<i64> = reads.into_iter().map(|tenths| 100 * tenths).collect();
            reads.sort_unstable();
            // Every event in time order, quotes before prints at an instant; a print is (milliseconds, price).
            enum Step { Quote(FoldEvent), Print(i64, i64), Clock(i64) }
            let mut steps: Vec<(i64, u8, Step)> = quotes
                .iter()
                .map(|(milliseconds, raw, sides)| (*milliseconds, 0, Step::Quote(quote(raw, *milliseconds, *sides))))
                .chain(prints.iter().map(|(milliseconds, price)| (*milliseconds, 1, Step::Print(*milliseconds, *price))))
                .chain(reads.iter().filter(|_| clocked).map(|milliseconds| (*milliseconds, 2, Step::Clock(*milliseconds))))
                .collect();
            steps.sort_by_key(|(milliseconds, order, _)| (*milliseconds, *order));
            let horizons = [1, 7, 30];
            let mut labeler = labeler(&horizons, 20);
            let mut labels = Vec::new();
            let mut pending_reads = reads.iter().copied().peekable();
            // Each tracked read as (number, milliseconds, bid, ask), numbered from 2 so no key is the first.
            let mut tracked: Vec<(u64, i64, i64, i64)> = Vec::new();
            let track = |labeler: &mut Labeler, tracked: &mut Vec<(u64, i64, i64, i64)>, labels: &mut Vec<Labeled>, at: i64| {
                if let Some((bid, ask)) = scanned(&quotes, "AAA", at) {
                    let number = tracked.len() as u64 + 2;
                    track(labeler, &read("AAA", number, at, 0, bid / 10_000, ask / 10_000), labels);
                    tracked.push((number, at, bid, ask));
                }
            };
            for (milliseconds, _, step) in &steps {
                while let Some(at) = pending_reads.next_if(|at| at < milliseconds) {
                    track(&mut labeler, &mut tracked, &mut labels, at);
                }
                match step {
                    Step::Quote(event) => labeler.observe(event, |labeled| labels.push(labeled)),
                    Step::Print(at, price) => labeler.observe(&print("AAA", *at, *price), |labeled| labels.push(labeled)),
                    Step::Clock(at) => labeler.observe(&FoldEvent::Clock(instant(*at)), |labeled| labels.push(labeled)),
                }
            }
            for at in pending_reads {
                track(&mut labeler, &mut tracked, &mut labels, at);
            }
            labeler.close(|labeled| labels.push(labeled));
            let mut expected: Vec<_> = tracked
                .iter()
                .flat_map(|(number, at, _, _)| {
                    horizons
                        .iter()
                        .map(|seconds| Some(Horizon::After(NonZeroU32::new(*seconds).unwrap())))
                        .chain([None, Some(Horizon::Close)])
                        .map(move |horizon| ("AAA".to_string(), *number, instant(*at), horizon))
                })
                .collect();
            expected.sort();
            let mut found = keys(&labels);
            found.sort();
            prop_assert_eq!(found, expected);
            let mid_return = |from: (i64, i64), to: (i64, i64)| 10_000.0 * ((to.0 + to.1) as f64 / (from.0 + from.1) as f64 - 1.0);
            for (_, at, bid, ask) in &tracked {
                for seconds in horizons {
                    let exit = scanned(&quotes, "AAA", at + 1000 * i64::from(seconds)).unwrap();
                    let label = at_horizon(&labels, "AAA", *at, Horizon::After(NonZeroU32::new(seconds).unwrap())).label().label().unwrap();
                    prop_assert_eq!((label.exit().bid().ticks(), label.exit().ask().ticks()), exit);
                    prop_assert!((label.raw().value() - mid_return((*bid, *ask), exit)).abs() < 1e-9);
                    let index = scanned(&quotes, "SPY", *at)
                        .zip(scanned(&quotes, "SPY", at + 1000 * i64::from(seconds)))
                        .map(|(from, to)| mid_return(from, to));
                    prop_assert_eq!(label.index().ok().map(SignedBasisPoints::value), index);
                }
                // Every quote precedes the last read, so the close reads the session's last valid quotes.
                let close = at_horizon(&labels, "AAA", *at, Horizon::Close).label().label().unwrap();
                let last = scanned(&quotes, "AAA", i64::MAX).unwrap();
                prop_assert_eq!((close.exit().bid().ticks(), close.exit().ask().ticks()), last);
                let index = scanned(&quotes, "SPY", *at)
                    .zip(scanned(&quotes, "SPY", i64::MAX))
                    .map(|(from, to)| mid_return(from, to));
                prop_assert_eq!(close.index().ok().map(SignedBasisPoints::value), index);
                let end = at + 20_000;
                let window = scanned(&quotes, "AAA", end).unwrap();
                let first = |side: Side, bound: FillBound| {
                    let limit = match side { Side::Buy => *bid, Side::Sell => *ask };
                    prints
                        .iter()
                        .find(|(milliseconds, price)| {
                            *milliseconds > *at && *milliseconds <= end
                                && bound.fills(side, Price::from_ticks(limit).unwrap(), cents(*price))
                        })
                        .map(|(milliseconds, _)| TimeDelta::milliseconds(milliseconds - at))
                };
                let expected = RestingLabels::new(
                    instant(end),
                    Price::from_ticks(window.0).unwrap(),
                    Price::from_ticks(window.1).unwrap(),
                    first,
                )
                .unwrap();
                prop_assert_eq!(resting_of(&labels, "AAA", *at).label(), Ok(expected));
            }
        }
    }

    #[test]
    fn test_an_exit_cause_kind_round_trips_through_its_column_spelling() {
        let kinds: Vec<(ExitCauseKind, &str)> = ExitCauseKind::iter()
            .map(|kind| (kind, kind.into()))
            .collect();
        assert_eq!(
            kinds,
            [
                (ExitCauseKind::Horizon, "horizon"),
                (ExitCauseKind::AfterHalt, "after_halt"),
                (ExitCauseKind::HaltedThroughClose, "halted_through_close"),
            ]
        );
        for (kind, spelling) in kinds {
            assert_eq!(kind.to_string(), spelling);
            assert_eq!(spelling.parse::<ExitCauseKind>(), Ok(kind));
        }
        assert!("halted".parse::<ExitCauseKind>().is_err());
        // A cause displays as its kind's spelling, with the probe and its signal for a halt.
        let probed_at: DateTime<Utc> = "2026-03-02T14:30:05.500Z".parse().unwrap();
        assert_eq!(ExitCause::Horizon.to_string(), "horizon");
        assert_eq!(
            ExitCause::AfterHalt {
                probed_at,
                signal: HaltSignal::QuoteGap,
            }
            .to_string(),
            "after_halt(quote_gap, probed_at=2026-03-02T14:30:05.500+00:00)"
        );
        assert_eq!(
            ExitCause::HaltedThroughClose {
                probed_at,
                signal: HaltSignal::Condition,
                adverse: Adverse::default(),
            }
            .to_string(),
            "halted_through_close(condition, probed_at=2026-03-02T14:30:05.500+00:00)"
        );
    }

    proptest! {
        /// The worst firm quotes since any second are the lowest bid and highest ask over every second from it on.
        #[test]
        fn test_the_worst_since_an_instant_is_the_extreme_of_every_later_second(
            quotes in proptest::collection::vec((0i64..40, 1i64..60, 0i64..60), 0..60),
            from in -1i64..45,
        ) {
            let mut quotes = quotes;
            quotes.sort_by_key(|(second, ..)| *second);
            let mut worst = Worst::default();
            for (second, bid, spread) in &quotes {
                worst.seen(*second, cents(*bid), cents(bid + spread));
            }
            let later = quotes.iter().filter(|(second, ..)| *second >= from);
            let expected = Adverse::new(
                later.clone().map(|(_, bid, _)| cents(*bid)).min(),
                later.map(|(_, bid, spread)| cents(bid + spread)).max(),
            );
            prop_assert_eq!(worst.since(DateTime::from_timestamp(from, 0).unwrap()), expected);
        }

        /// The worst since any second at or after a bound is the same whether the seconds before the bound were folded
        /// in or never seen, so a name's worst quotes need start only at its first awaiting read.
        #[test]
        fn test_the_worst_since_a_bound_needs_no_second_before_it(
            quotes in proptest::collection::vec((0i64..40, 1i64..60, 0i64..60), 0..60),
            bound in 0i64..40,
            after in 0i64..10,
        ) {
            let mut quotes = quotes;
            quotes.sort_by_key(|(second, ..)| *second);
            let (mut whole, mut bounded) = (Worst::default(), Worst::default());
            for (second, bid, spread) in &quotes {
                whole.seen(*second, cents(*bid), cents(bid + spread));
                if *second >= bound {
                    bounded.seen(*second, cents(*bid), cents(bid + spread));
                }
            }
            let at = DateTime::from_timestamp(bound + after, 0).unwrap();
            prop_assert_eq!(whole.since(at), bounded.since(at));
        }
    }
}
