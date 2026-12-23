//! The replay interpreter: walks one session's tape through the event fold and labeler, scores each arm inline at every
//! read without ever seeing a forward value, writes the stratified sample and its labels, and collects each arm's trades.

pub mod write;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Write;
use std::num::NonZeroUsize;

use chrono::{DateTime, Utc};

use self::write::{LabelWriter, PanelWriter, SampleWriter, WriteRefusal, WrittenLabels};
use crate::common::book::Side;
use crate::common::cost::FillBound;
use crate::common::cost::model::{AdmissionRefusal, CostModel};
pub use crate::common::decision::{
    CalibrationSlope, DepthCap, ForecastModel, InvalidSlope, ModelRefusal, Scorer, Sizing,
    ZeroNotional,
};
use crate::common::decision::{Declined, assess, read_trailing_spread};
use crate::common::fold::halt::{HaltSignal, HaltState};
use crate::common::fold::read::{Feature, FeatureSet, Read, Unmeasured};
use crate::common::fold::timing::{Horizon, LongestHorizon, PointInTime};
use crate::common::fold::{
    EventFold, FoldEvent, FoldRefusal, Members, OpenRefusal, ReadRefusal, Unread,
};
use crate::common::laboratory::admission::{ExpectRefusal, Threshold, Thresholds};
use crate::common::laboratory::entry::{
    Entry, EntryRefusal, ExitUnread, RestingLabels, UnknownCause, enter,
};
use crate::common::laboratory::experiment::Name;
use crate::common::laboratory::forward::{
    AtHorizon, CloseMismatch, CloseQuote, EventRowRefusal, Forward, ForwardHorizons, HaltRule,
    IndexAtRead, Labeled, Labeler, RestingWindow, TrackRefusal, close_label, event_row_from_parts,
};
use crate::common::laboratory::panel::{PanelClock, PanelRefusal, ReadKey};
use crate::common::laboratory::sample::{SampleDesign, Stratum, included};
use crate::common::laboratory::trades::{Trade, TradeShape};
use crate::common::learning::boosting::ensemble::Booster;
use crate::common::learning::component::{Component, Diagnostics};
use crate::common::learning::execution::{
    ExecutionPair, ExecutionRefusal, FillForecast, LossRefusal, MarkoutForecast, OrderInputs,
    OrderInputsRefusal, order_inputs,
};
use crate::common::learning::matrix::Matrix;
use crate::common::learning::registry::{Inputs, InputsRefusal, Weights, WeightsRefusal};
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{Price, Shares, Symbol};
use crate::common::monoid::{Monoid, Tally};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingSession;
use crate::laboratory::compare::TradeSet;
use crate::laboratory::tape::depth::DepthTape;
use crate::laboratory::tape::{SessionTape, TapeContents, instant};

/// The registry's names of `features`' columns, in order.
fn feature_inputs(features: &[Feature]) -> Result<Inputs, InputsRefusal> {
    Inputs::try_from(
        features
            .iter()
            .map(|feature| feature.column())
            .collect::<Vec<_>>(),
    )
}

/// Why an execution-pair entry rule could not be assembled.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EntryRuleRefusal {
    #[error(transparent)]
    Inputs(#[from] InputsRefusal),
    #[error(transparent)]
    OrderInputs(#[from] OrderInputsRefusal),
    #[error(transparent)]
    Weights(#[from] WeightsRefusal),
    #[error(transparent)]
    Loss(#[from] LossRefusal),
}

/// The execution pair and its validated input order, boxed inside `EntryRule::Choose`.
#[derive(Debug, Clone, PartialEq)]
pub struct ExecutionChoice {
    pair: ExecutionPair,
    inputs: Vec<Feature>,
    order_inputs: OrderInputs,
    bound: FillBound,
}

/// How an arm enters each admitted read.
#[derive(Debug, Clone, PartialEq)]
pub enum EntryRule {
    Cross,
    Rest(FillBound),
    Choose(Box<ExecutionChoice>),
}

impl EntryRule {
    /// Chooses between crossing and resting under `bound` by scoring `fill` and `markout` on the order rows built
    /// from `inputs` at each admitted read. Refused unless each weights names those rows' columns in order.
    pub fn choose(
        fill: &Weights<Booster>,
        markout: &Weights<Booster>,
        inputs: Vec<Feature>,
        bound: FillBound,
    ) -> Result<Self, EntryRuleRefusal> {
        let order_inputs = order_inputs(&feature_inputs(&inputs)?)?;
        fill.read_by(order_inputs.inputs())?;
        markout.read_by(order_inputs.inputs())?;
        let pair = ExecutionPair::new(
            FillForecast::new(fill.fitted().clone())?,
            MarkoutForecast::new(markout.fitted().clone())?,
        )
        .expect("both weights read the order inputs, so their widths agree");
        Ok(Self::Choose(Box::new(ExecutionChoice {
            pair,
            inputs,
            order_inputs,
            bound,
        })))
    }

    fn entry_for(
        &self,
        read: &Read,
        side: Side,
        row_buffer: &mut Vec<f64>,
        order_buffer: &mut Vec<f64>,
    ) -> Result<Entry, ExecutionRefusal> {
        match self {
            Self::Cross => Ok(Entry::Cross),
            Self::Rest(bound) => Ok(Entry::Rest(*bound)),
            Self::Choose(choice) => {
                row_buffer.clear();
                row_buffer.extend(
                    choice
                        .inputs
                        .iter()
                        .map(|feature| read.features().get(*feature).unwrap_or(f64::NAN)),
                );
                order_buffer.clear();
                choice
                    .order_inputs
                    .extend(row_buffer, side, order_buffer)
                    .expect("input width is checked at construction");
                let width = NonZeroUsize::new(order_buffer.len())
                    .expect("order inputs carry at least the side column");
                let matrix =
                    Matrix::new(order_buffer, width).expect("one order row is rectangular");
                let mut diagnostics = Diagnostics::default();
                let forecasts = choice.pair.apply(matrix, &mut diagnostics)?;
                Ok(Entry::Choose {
                    forecast: forecasts[0],
                    bound: choice.bound,
                })
            }
        }
    }
}

/// A declared price band: a trade whose exit sits more than this many basis points from its entry is counted as out
/// of band in `Walked::banded`, never refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriceBand(std::num::NonZeroU32);

impl PriceBand {
    pub fn from_basis_points(basis_points: std::num::NonZeroU32) -> Self {
        Self(basis_points)
    }

    pub fn basis_points(self) -> std::num::NonZeroU32 {
        self.0
    }

    /// Whether `exit` lies within the band of `entry`, compared in exact ticks.
    fn holds(self, entry: Price, exit: Price) -> bool {
        let (entry, exit) = (i128::from(entry.ticks()), i128::from(exit.ticks()));
        (exit - entry).abs() * 10_000 <= i128::from(self.0.get()) * entry
    }
}

/// How many entries an arm may make in one name within a span, so a spike read again and again enters it a bounded
/// number of times; every arm declares one, `Unlimited` included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryCap {
    Unlimited,
    PerSpan {
        entries: std::num::NonZeroU32,
        span: Span,
    },
}

/// A positive length of time an entry cap counts over; a zero or negative span would count no entry and leave the
/// cap unlimited in all but name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span(chrono::TimeDelta);

/// A span refused for not being positive, with the length given.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an entry cap's span of {length} is not positive")]
pub struct NonPositiveSpan {
    pub length: chrono::TimeDelta,
}

impl Span {
    pub fn new(length: chrono::TimeDelta) -> Result<Self, NonPositiveSpan> {
        match length > chrono::TimeDelta::zero() {
            true => Ok(Self(length)),
            false => Err(NonPositiveSpan { length }),
        }
    }

    pub fn length(self) -> chrono::TimeDelta {
        self.0
    }
}

impl EntryCap {
    /// Whether `entries`, one instant per entry kept, already hold the cap inside the span ending at `at`, the span's
    /// far end excluded.
    fn full(self, entries: &[DateTime<Utc>], at: DateTime<Utc>) -> bool {
        match self {
            Self::Unlimited => false,
            Self::PerSpan { entries: cap, span } => {
                let recent = entries
                    .iter()
                    .filter(|entered| at - span.length() < **entered && **entered <= at)
                    .count();
                recent >= cap.get() as usize
            }
        }
    }
}

/// How a walk arm sizes each admitted trade: the decision's sizing, with how often it may enter a name and the band its
/// exits are counted against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArmSizing {
    sizing: Sizing,
    entries: EntryCap,
    band: PriceBand,
}

impl ArmSizing {
    pub fn new(sizing: Sizing, entries: EntryCap, band: PriceBand) -> Self {
        Self {
            sizing,
            entries,
            band,
        }
    }

    pub fn sizing(self) -> Sizing {
        self.sizing
    }

    pub fn entries(self) -> EntryCap {
        self.entries
    }

    pub fn band(self) -> PriceBand {
        self.band
    }

    /// `trade` marked with what its exit quote displayed on the exit's side under `DepthCap::Displayed`, the walked
    /// size kept, so the booking reads both; uncapped sizing marks nothing.
    fn exit_capped(self, trade: Trade, displayed: Shares) -> Trade {
        match self.sizing.cap() {
            DepthCap::Uncapped => trade,
            DepthCap::Displayed => trade.capped(displayed),
        }
    }
}

/// Keeps the trades `cap` allows, read in entry-time order per name whatever order they were collected in, and
/// returns each dropped trade's name and entry instant; a stable sort keeps the collected order at one instant.
fn within_cap(trades: &mut Vec<Trade>, cap: EntryCap) -> Vec<(Symbol, DateTime<Utc>)> {
    trades.sort_by_key(Trade::entered_at);
    let mut entries: BTreeMap<Symbol, Vec<DateTime<Utc>>> = BTreeMap::new();
    let mut dropped = Vec::new();
    trades.retain(|trade| {
        let entered = entries.entry(trade.symbol().clone()).or_default();
        let full = cap.full(entered, trade.entered_at());
        match full {
            true => dropped.push((trade.symbol().clone(), trade.entered_at())),
            false => entered.push(trade.entered_at()),
        }
        !full
    });
    dropped
}

/// One model arm walked inline across the session's reads.
#[derive(Debug, Clone)]
pub struct WalkArm {
    name: Name,
    model: ForecastModel,
    cost: CostModel,
    thresholds: Thresholds,
    horizon: Horizon,
    entry: EntryRule,
    sizing: ArmSizing,
}

impl WalkArm {
    pub fn new(
        name: Name,
        model: ForecastModel,
        cost: CostModel,
        thresholds: Thresholds,
        horizon: Horizon,
        entry: EntryRule,
        sizing: ArmSizing,
    ) -> Self {
        Self {
            name,
            model,
            cost,
            thresholds,
            horizon,
            entry,
            sizing,
        }
    }

    pub fn name(&self) -> &Name {
        &self.name
    }

    pub fn thresholds(&self) -> &Thresholds {
        &self.thresholds
    }

    pub fn horizon(&self) -> Horizon {
        self.horizon
    }
}

/// Why one arm produced no trade on a read, counted per kind in `Walked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WalkDecisionRefusal {
    Untouched,
    UnmeasuredTrailingSpread,
    Unscored,
    ForecastOutOfRange,
    ExpectFlat,
    ExpectPricing,
    ExpectOutOfRange,
    BelowCostFloor,
    AdmissionOutOfRange,
    ExecutionForecast,
    RestingUnknown,
    ExitUnread,
    /// A quote condition held the name halted at the read, so nothing may open.
    Halted,
    /// The name's entries in the arm's span, counted by entry time, were already at the cap.
    EntryCapped,
    TouchAfterArrival,
    FilledAfterExit,
    ZeroShares,
    TradeShape,
}

impl From<&Declined> for WalkDecisionRefusal {
    fn from(declined: &Declined) -> Self {
        match declined {
            Declined::Halted { .. } => Self::Halted,
            Declined::Untouched => Self::Untouched,
            Declined::UnmeasuredTrailingSpread => Self::UnmeasuredTrailingSpread,
            Declined::Unscored => Self::Unscored,
            Declined::ForecastOutOfRange { .. } => Self::ForecastOutOfRange,
            Declined::Expect(ExpectRefusal::Flat { .. }) => Self::ExpectFlat,
            Declined::Expect(ExpectRefusal::Pricing(_)) => Self::ExpectPricing,
            Declined::Expect(ExpectRefusal::OutOfRange(_)) => Self::ExpectOutOfRange,
            Declined::Admission(AdmissionRefusal::InsideFloor { .. }) => Self::BelowCostFloor,
            Declined::Admission(AdmissionRefusal::OutOfRange(_)) => Self::AdmissionOutOfRange,
        }
    }
}

/// Why walking a session failed whole.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum WalkRefusal {
    /// Declared at open, or found at finish when no event walked was a print.
    #[error("the tape holds quotes only, so resting fills and print features cannot be measured")]
    QuotesOnlyTape,
    #[error(transparent)]
    Open(#[from] OpenRefusal),
    /// Reads whose decisions still wait on a label once the labeler has drained at the close.
    #[error("{decisions} decisions at {reads} reads were unresolved at the close")]
    Unresolved { reads: usize, decisions: usize },
    #[error("two arms share the name `{}`", .name.as_str())]
    DuplicateArm { name: Name },
    #[error("arm `{}` asks for horizon {horizon:?}, which the labeler does not track", .arm.as_str())]
    UntrackedHorizon { arm: Name, horizon: Horizon },
    #[error(
        "arm `{}` asks for horizon {horizon:?}, past the declared longest {longest:?}",
        .arm.as_str()
    )]
    HorizonPastDeclared {
        arm: Name,
        horizon: Horizon,
        longest: LongestHorizon,
    },
    #[error(
        "horizon Close cannot run with arms while flattening {flatten_before_close} minutes before close"
    )]
    CloseHorizonUnderFlatten { flatten_before_close: u16 },
    #[error("the fold and labeler disagreed on a read: {0}")]
    Seam(#[from] EventRowRefusal),
    #[error("the fold refused an event: {0}")]
    Fold(#[from] FoldRefusal),
    #[error("the labeler refused a read: {0}")]
    Track(#[from] TrackRefusal),
    #[error("a read awaiting the close met another close quote: {0}")]
    Close(#[from] CloseMismatch),
    #[error("the sample or label writer failed: {0}")]
    Write(#[from] WriteRefusal),
    #[error("a book known at {known_at} reached a walk without a depth stream")]
    BookWithoutDepth { known_at: DateTime<Utc> },
    #[error("the sample writes `{column}`, which a walk without a depth stream does not read")]
    DepthColumnWithoutDepth { column: String },
    #[error("the fold refused a panel read no tally explains: {0}")]
    PanelSeam(ReadRefusal),
}

/// Where a walk's venue books come from, which decides whether it reads and tallies the depth features.
#[derive(Debug, Clone, PartialEq)]
enum DepthStream {
    Absent,
    /// Merged into the tape's events already.
    InTape,
    /// Merged into each run of events as it is stepped.
    Merged(DepthTape),
}

impl DepthStream {
    fn features(&self) -> FeatureSet {
        match self {
            Self::Absent => FeatureSet::WithoutDepth,
            Self::InTape | Self::Merged(_) => FeatureSet::WithDepth,
        }
    }
}

/// Why two session walks could not be combined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CombineRefusal {
    #[error("walk point-in-time {left:?} differs from {right:?}")]
    PointInTimeDiffers {
        left: PointInTime,
        right: PointInTime,
    },
}

/// A session's walked trades, read count and tallies, carrying the `PointInTime` it ran under.
#[derive(Debug, Clone, PartialEq)]
pub struct Walked {
    point_in_time: PointInTime,
    trades: BTreeMap<(Name, Threshold), Vec<Trade>>,
    reads: u64,
    strata: Tally<Stratum>,
    unmeasured: Tally<(Feature, Unmeasured)>,
    refused: Tally<(Name, WalkDecisionRefusal)>,
    banded: Tally<(Name, Symbol)>,
    spanning: u64,
}

impl Walked {
    pub fn point_in_time(&self) -> PointInTime {
        self.point_in_time
    }

    pub fn trades(&self) -> &BTreeMap<(Name, Threshold), Vec<Trade>> {
        &self.trades
    }

    /// The trades `arm` emitted at `threshold`, if both were part of the walk.
    pub fn trades_for(&self, arm: &Name, threshold: Threshold) -> Option<&[Trade]> {
        self.trades
            .get(&(arm.clone(), threshold))
            .map(Vec::as_slice)
    }

    /// `arm`'s trades at `threshold` paired with the walk's `PointInTime`, ready for `compare_trades`.
    pub fn trade_set(&self, arm: &Name, threshold: Threshold) -> Option<TradeSet> {
        self.trades_for(arm, threshold)
            .map(|trades| TradeSet::new(self.point_in_time, trades.to_vec()))
    }

    pub fn reads(&self) -> u64 {
        self.reads
    }

    pub fn strata(&self) -> &Tally<Stratum> {
        &self.strata
    }

    pub fn unmeasured(&self) -> &Tally<(Feature, Unmeasured)> {
        &self.unmeasured
    }

    pub fn refused(&self) -> &Tally<(Name, WalkDecisionRefusal)> {
        &self.refused
    }

    /// Each arm's trades per name whose exit moved past its sizing's price band from the entry, counted and never
    /// refused.
    pub fn banded(&self) -> &Tally<(Name, Symbol)> {
        &self.banded
    }

    /// The horizon and resting labels whose span overlapped a halt or silence of their name, which the walk marks
    /// only by an exit's cause and otherwise counts here.
    pub fn spanning(&self) -> u64 {
        self.spanning
    }

    /// Combines two walks run under equal `PointInTime`s, concatenating trades per key and summing reads and tallies.
    pub fn combine(mut self, other: Self) -> Result<Self, CombineRefusal> {
        if self.point_in_time != other.point_in_time {
            return Err(CombineRefusal::PointInTimeDiffers {
                left: self.point_in_time,
                right: other.point_in_time,
            });
        }
        for (key, trades) in other.trades {
            self.trades.entry(key).or_default().extend(trades);
        }
        Ok(Self {
            point_in_time: self.point_in_time,
            trades: self.trades,
            reads: self
                .reads
                .checked_add(other.reads)
                .expect("combined read count fits u64"),
            strata: self.strata.combine(other.strata),
            unmeasured: self.unmeasured.combine(other.unmeasured),
            refused: self.refused.combine(other.refused),
            banded: self.banded.combine(other.banded),
            spanning: self.spanning + other.spanning,
        })
    }
}

struct PendingDecision {
    arm_index: usize,
    thresholds: Vec<Threshold>,
    side: Side,
    entry: Entry,
    horizon_label: Option<Forward<AtHorizon>>,
    resting_label: Option<Forward<Result<RestingLabels, UnknownCause>>>,
    resolved: bool,
}

/// A read with decisions still awaiting a label; its key is `awaiting`'s symbol, quote and instant.
struct PendingRead {
    /// Which read of the walk this was, so decisions the close completes resolve in the order their reads were tracked.
    ordinal: u64,
    touch: StandingQuote,
    /// The read as the labeler tracked it, against whose touch its close label is measured.
    awaiting: Forward<IndexAtRead>,
    trailing_spread: Spread,
    decisions: Vec<PendingDecision>,
}

/// A label that may complete a pending read's decisions.
#[derive(Clone, Copy)]
enum Resolved<'l> {
    Horizon(&'l Forward<AtHorizon>),
    Resting(&'l Forward<Result<RestingLabels, UnknownCause>>),
}

struct Buffers {
    reads: Vec<Read>,
    labels: Vec<Labeled>,
}

struct Sinks<'a, S: Write + Send, L: Write + Send, R: Write + Send> {
    sample: &'a mut SampleWriter<S>,
    labels: &'a mut LabelWriter<L, R>,
}

/// Mutable state threaded through one session walk's fold steps.
struct WalkState<'a> {
    date: SessionDate,
    arms: &'a [WalkArm],
    design: &'a SampleDesign,
    features: FeatureSet,
    trades: BTreeMap<(Name, Threshold), Vec<Trade>>,
    reads: u64,
    strata: Tally<Stratum>,
    unmeasured: Tally<(Feature, Unmeasured)>,
    refused: Tally<(Name, WalkDecisionRefusal)>,
    banded: Tally<(Name, Symbol)>,
    /// Horizon and resting labels whose span overlapped a halt or silence of their name.
    spanning: u64,
    pending: BTreeMap<ReadKey, PendingRead>,
    /// Close quotes labeled since the last step, held so their reads resolve in tracked order rather than by name.
    closes: BTreeMap<Symbol, CloseQuote>,
    score_buffer: Vec<f64>,
    order_row_buffer: Vec<f64>,
    order_buffer: Vec<f64>,
    /// Whether any event walked so far was a print.
    printed: bool,
}

impl<'a> WalkState<'a> {
    fn tally_refusal(&mut self, arm: &Name, cause: WalkDecisionRefusal) {
        self.refused.add((arm.clone(), cause));
    }

    /// Drops each trade past its arm's entry cap, read in entry-time order per threshold and name, so which trade a
    /// cap keeps does not hang on the order the labels resolved in; a name's entry at one instant is tallied once
    /// however many thresholds drop it.
    fn cap_entries(&mut self) {
        let mut dropped: BTreeSet<(Name, Symbol, DateTime<Utc>)> = BTreeSet::new();
        for ((name, _), trades) in self.trades.iter_mut() {
            let arm = self
                .arms
                .iter()
                .find(|arm| &arm.name == name)
                .expect("every keyed arm is walked");
            dropped.extend(
                within_cap(trades, arm.sizing.entries())
                    .into_iter()
                    .map(|(symbol, entered_at)| (name.clone(), symbol, entered_at)),
            );
        }
        for (name, _, _) in dropped {
            self.refused.add((name, WalkDecisionRefusal::EntryCapped));
        }
    }

    fn step<S: Write + Send, L: Write + Send, R: Write + Send>(
        &mut self,
        event: &FoldEvent,
        fold: &mut EventFold,
        labeler: &mut Labeler,
        sinks: &mut Sinks<'_, S, L, R>,
        buffers: &mut Buffers,
    ) -> Result<(), WalkRefusal> {
        match (event, self.features) {
            (FoldEvent::Print(_), _) => self.printed = true,
            (FoldEvent::Depth(update), FeatureSet::WithoutDepth) => {
                return Err(WalkRefusal::BookWithoutDepth {
                    known_at: update.known_at(),
                });
            }
            (FoldEvent::Depth(_), FeatureSet::WithDepth)
            | (FoldEvent::Quote(_) | FoldEvent::Halt(_) | FoldEvent::Clock(_), _) => {}
        }
        buffers.reads.clear();
        fold.apply(event, |read| buffers.reads.push(read))?;
        for read in buffers.reads.drain(..) {
            self.on_read(read, labeler, sinks)?;
        }
        buffers.labels.clear();
        labeler.observe(event, |labeled| buffers.labels.push(labeled));
        for labeled in buffers.labels.drain(..) {
            labeler.count_span(&labeled);
            self.on_labeled(labeled, sinks.labels)?;
        }
        self.resolve_closed()
    }

    fn finish<S: Write + Send, L: Write + Send, R: Write + Send>(
        &mut self,
        fold: EventFold,
        mut labeler: Labeler,
        sinks: &mut Sinks<'_, S, L, R>,
        buffers: &mut Buffers,
    ) -> Result<(), WalkRefusal> {
        buffers.reads.clear();
        fold.close(|read| buffers.reads.push(read));
        for read in buffers.reads.drain(..) {
            self.on_read(read, &mut labeler, sinks)?;
        }
        buffers.labels.clear();
        labeler.close(|labeled| buffers.labels.push(labeled));
        for labeled in buffers.labels.drain(..) {
            labeler.count_span(&labeled);
            self.on_labeled(labeled, sinks.labels)?;
        }
        self.spanning = labeler.spanning();
        self.resolve_closed()?;
        self.cap_entries();
        match self.pending.is_empty() {
            true => Ok(()),
            false => Err(WalkRefusal::Unresolved {
                reads: self.pending.len(),
                decisions: self
                    .pending
                    .values()
                    .flat_map(|read| &read.decisions)
                    .filter(|decision| !decision.resolved)
                    .count(),
            }),
        }
    }

    fn on_read<S: Write + Send, L: Write + Send, R: Write + Send>(
        &mut self,
        read: Read,
        labeler: &mut Labeler,
        sinks: &mut Sinks<'_, S, L, R>,
    ) -> Result<(), WalkRefusal> {
        self.reads += 1;
        for (feature, value) in read.features().iter(self.features) {
            match value {
                Ok(_) => {}
                Err(cause) => self.unmeasured.add((feature, cause)),
            }
        }
        let is_sampled = match included(self.design, self.date, &read) {
            Some(inclusion) => {
                self.strata.add(inclusion.stratum());
                sinks.sample.push(self.date, &read, inclusion)?;
                true
            }
            None => false,
        };
        let touch = read.touch().standing();
        let trailing = touch
            .as_ref()
            .and_then(|touch| read_trailing_spread(&read, touch));
        let mut decisions = Vec::new();
        for (arm_index, arm) in self.arms.iter().enumerate() {
            let expected = match assess(&arm.model, &arm.cost, &read, &mut self.score_buffer) {
                Ok(admitted) => admitted.expected().clone(),
                Err(declined) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::from(&declined));
                    continue;
                }
            };
            let cleared: Vec<Threshold> = arm
                .thresholds
                .thresholds()
                .iter()
                .copied()
                .filter(|threshold| expected.clears(*threshold))
                .collect();
            if cleared.is_empty() {
                continue;
            }
            let entry = match arm.entry.entry_for(
                &read,
                expected.side(),
                &mut self.order_row_buffer,
                &mut self.order_buffer,
            ) {
                Ok(entry) => entry,
                Err(_) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::ExecutionForecast);
                    continue;
                }
            };
            decisions.push(PendingDecision {
                arm_index,
                thresholds: cleared,
                side: expected.side(),
                entry,
                horizon_label: None,
                resting_label: None,
                resolved: false,
            });
        }
        if !is_sampled && decisions.is_empty() {
            return Ok(());
        }
        let awaiting = labeler.track(&read)?;
        sinks
            .labels
            .push(self.date, &Labeled::AwaitingClose(awaiting.clone()))?;
        if !decisions.is_empty() {
            let key: ReadKey = (awaiting.symbol().clone(), awaiting.quote(), awaiting.at());
            self.pending.insert(
                key,
                PendingRead {
                    ordinal: self.reads,
                    touch: touch.expect("decisions require a standing touch"),
                    awaiting,
                    trailing_spread: trailing.expect("decisions require a trailing spread"),
                    decisions,
                },
            );
        }
        Ok(())
    }

    fn on_labeled<L: Write + Send, R: Write + Send>(
        &mut self,
        labeled: Labeled,
        labels: &mut LabelWriter<L, R>,
    ) -> Result<(), WalkRefusal> {
        labels.push(self.date, &labeled)?;
        match &labeled {
            Labeled::Horizon(forward) => self.resolve(Resolved::Horizon(forward)),
            Labeled::Resting(forward) => self.resolve(Resolved::Resting(forward)),
            Labeled::AwaitingClose(_) => Ok(()),
            Labeled::Close(close) => {
                self.closes.insert(close.symbol().clone(), close.clone());
                Ok(())
            }
        }
    }

    /// Completes the decisions of every read whose name has closed, in the order the reads were tracked, so two
    /// trades entered at one instant keep that order into the book, which breaks their tie by it.
    fn resolve_closed(&mut self) -> Result<(), WalkRefusal> {
        let closes = std::mem::take(&mut self.closes);
        if closes.is_empty() {
            return Ok(());
        }
        let mut closed: Vec<(u64, ReadKey)> = self
            .pending
            .iter()
            .filter(|((symbol, _, _), _)| closes.contains_key(symbol))
            .map(|(key, read)| (read.ordinal, key.clone()))
            .collect();
        closed.sort_unstable();
        for (_, key) in closed {
            let (symbol, _, _) = &key;
            let label = close_label(&self.pending[&key].awaiting, &closes[symbol])?;
            self.resolve(Resolved::Horizon(&label))?;
        }
        Ok(())
    }

    /// Completes each of a pending read's decisions that `label` leaves holding both of its labels.
    fn resolve(&mut self, label: Resolved<'_>) -> Result<(), WalkRefusal> {
        let key: ReadKey = match label {
            Resolved::Horizon(forward) => (forward.symbol().clone(), forward.quote(), forward.at()),
            Resolved::Resting(forward) => (forward.symbol().clone(), forward.quote(), forward.at()),
        };
        let mut pending_entry = match self.pending.remove(&key) {
            Some(entry) => entry,
            None => return Ok(()),
        };
        for decision in &mut pending_entry.decisions {
            if decision.resolved {
                continue;
            }
            let arm = &self.arms[decision.arm_index];
            match label {
                Resolved::Horizon(forward) if forward.label().horizon() == arm.horizon => {
                    decision.horizon_label = Some(forward.clone());
                }
                Resolved::Resting(forward) => {
                    decision.resting_label = Some(forward.clone());
                }
                Resolved::Horizon(_) => {}
            }
            let (Some(horizon_forward), Some(resting_forward)) = (
                decision.horizon_label.as_ref(),
                decision.resting_label.as_ref(),
            ) else {
                continue;
            };
            decision.resolved = true;
            let row = match event_row_from_parts(
                pending_entry.awaiting.symbol(),
                pending_entry.awaiting.quote(),
                pending_entry.awaiting.at(),
                &pending_entry.touch,
                pending_entry.trailing_spread,
                horizon_forward,
                resting_forward,
            ) {
                Ok(row) => row,
                Err(EventRowRefusal::TouchAfterArrival(_)) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::TouchAfterArrival);
                    continue;
                }
                Err(
                    seam @ (EventRowRefusal::OtherRead { .. }
                    | EventRowRefusal::Untouched { .. }
                    | EventRowRefusal::TouchDiffers { .. }
                    | EventRowRefusal::TrailingSpread { .. }),
                ) => return Err(WalkRefusal::Seam(seam)),
            };
            // The row's exit is the horizon label's, which `event_row_from_parts` checked; the label also carries
            // the exit quote's displayed sizes.
            let exit_label = match horizon_forward.label().label() {
                Ok(label) => label,
                Err(ExitUnread::PastLastRead) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::ExitUnread);
                    continue;
                }
            };
            let entered = match enter(&row, decision.side, decision.entry) {
                Ok(entered) => entered,
                Err(EntryRefusal::RestingUnknown { .. }) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::RestingUnknown);
                    continue;
                }
            };
            let exited_at = horizon_forward.label().exit_at();
            if entered.at() >= exited_at {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::FilledAfterExit);
                continue;
            }
            let Some(shares) =
                arm.sizing
                    .sizing()
                    .shares(&pending_entry.touch, decision.side, entered.price())
            else {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::ZeroShares);
                continue;
            };
            let exit_quote = exit_label.exit();
            let (exit_side, exit_price) = match decision.side {
                Side::Buy => (Side::Sell, exit_quote.bid()),
                Side::Sell => (Side::Buy, exit_quote.ask()),
            };
            let displayed = exit_label.exit_displayed(exit_side);
            let trade = match Trade::new(
                pending_entry.awaiting.symbol().clone(),
                decision.side,
                shares,
                entered.at(),
                entered,
                exited_at,
                exit_price,
                horizon_forward.label().cause(),
            )
            .and_then(|trade| trade.decided(pending_entry.awaiting.at()))
            {
                Ok(trade) => arm.sizing.exit_capped(trade, displayed),
                Err(
                    TradeShape::NothingTraded
                    | TradeShape::ExitNotAfterEntry { .. }
                    | TradeShape::AcrossSessions { .. }
                    | TradeShape::DecidedAfterEntry { .. },
                ) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::TradeShape);
                    continue;
                }
            };
            if !arm
                .sizing
                .band()
                .holds(trade.entered().price(), trade.exit())
            {
                self.banded.add((arm.name.clone(), trade.symbol().clone()));
            }
            for &threshold in &decision.thresholds {
                self.trades
                    .get_mut(&(arm.name.clone(), threshold))
                    .expect("every arm threshold is pre-populated")
                    .push(trade.clone());
            }
        }
        if !pending_entry
            .decisions
            .iter()
            .all(|decision| decision.resolved)
        {
            self.pending.insert(key, pending_entry);
        }
        Ok(())
    }
}

/// The panel a walk writes beside its sample: every traded member read at each instant of a clock, labeled by a
/// labeler of its own so the sample's reads and labels are untouched, and never scored or sampled.
pub struct Panel<P: Write + Send, H: Write + Send, R: Write + Send> {
    instants: VecDeque<DateTime<Utc>>,
    labeler: Labeler,
    rows: PanelWriter<P>,
    labels: LabelWriter<H, R>,
    refused: Tally<PanelRefusal>,
    labeled: Vec<Labeled>,
}

/// A walk's panel as written: its rows, their horizon and resting labels, and each cause a member's row was refused.
pub struct PanelWritten<P, H, R> {
    pub rows: (P, u64),
    pub labels: WrittenLabels<H, R>,
    pub refused: Tally<PanelRefusal>,
}

impl<P: Write + Send, H: Write + Send, R: Write + Send> Panel<P, H, R> {
    /// Reads every traded member at each instant `reach` admits, with `fold` folded through every event known by that
    /// instant and none after, as a scheduled read at it sees.
    fn read_through(
        &mut self,
        reach: Reach,
        fold: &EventFold,
        date: SessionDate,
    ) -> Result<(), WalkRefusal> {
        while let Some(at) = self.instants.pop_front_if(|at| reach.admits(*at)) {
            for symbol in fold.members().traded() {
                let refusal = match fold.read_gated(symbol, at) {
                    Ok(read) => match read.halted() {
                        HaltState::Halted(HaltSignal::Condition) => PanelRefusal::Halted,
                        HaltState::Halted(HaltSignal::QuoteGap) => PanelRefusal::Silent,
                        HaltState::Trading if read.touch().standing().is_none() => {
                            PanelRefusal::InvalidQuote
                        }
                        HaltState::Trading => {
                            self.rows.push(date, &read)?;
                            let awaiting = self.labeler.track(&read)?;
                            self.labels.push(date, &Labeled::AwaitingClose(awaiting))?;
                            continue;
                        }
                    },
                    Err(ReadRefusal::NoQuoteYet { .. }) => PanelRefusal::Unquoted,
                    Err(ReadRefusal::Unscheduled(Unread::OutsideEntryWindow { .. })) => {
                        PanelRefusal::OutsideEntryWindow
                    }
                    Err(ReadRefusal::Unscheduled(Unread::AfterLastRead { .. })) => {
                        PanelRefusal::AfterLastRead
                    }
                    Err(
                        seam @ (ReadRefusal::BeforeFolded { .. }
                        | ReadRefusal::NotTraded { .. }
                        | ReadRefusal::Unscheduled(
                            Unread::InvalidQuote(_)
                            | Unread::NotTraded
                            | Unread::AlreadyReleased { .. },
                        )),
                    ) => return Err(WalkRefusal::PanelSeam(seam)),
                };
                self.refused.add(refusal);
            }
        }
        Ok(())
    }
}

/// The panel instants a read takes: those before an event that folds a quote, print, book or halt, or those at or
/// before a clock, which folds none, so the state is the same either side of it.
#[derive(Debug, Clone, Copy)]
enum Reach {
    Before(DateTime<Utc>),
    Through(DateTime<Utc>),
}

impl Reach {
    /// The reach of the panel's reads before `event` is folded.
    fn of(event: &FoldEvent) -> Self {
        match event {
            FoldEvent::Clock(now) => Self::Through(*now),
            FoldEvent::Quote(_)
            | FoldEvent::Print(_)
            | FoldEvent::Depth(_)
            | FoldEvent::Halt(_) => Self::Before(instant(event)),
        }
    }

    fn admits(self, at: DateTime<Utc>) -> bool {
        match self {
            Self::Before(bound) => at < bound,
            Self::Through(bound) => at <= bound,
        }
    }
}

/// What a walk writes beside its sample at each event: nothing, or a panel.
pub trait PanelSlot {
    /// What the slot holds once the walk finishes.
    type Written;

    /// Reads the panel's instants before `event`, with `fold` folded through every event before it.
    fn read_before(
        &mut self,
        event: &FoldEvent,
        fold: &EventFold,
        date: SessionDate,
    ) -> Result<(), WalkRefusal>;

    /// Passes `event`, already folded, to the slot's own labeler and writes what it resolves.
    fn observe(&mut self, event: &FoldEvent, date: SessionDate) -> Result<(), WalkRefusal>;

    /// Reads the instants left against the finished `fold` and closes the slot's writers.
    fn finish(self, fold: &EventFold, date: SessionDate) -> Result<Self::Written, WalkRefusal>;
}

/// The slot of a walk that writes no panel.
pub struct Unpaneled;

impl PanelSlot for Unpaneled {
    type Written = ();

    fn read_before(
        &mut self,
        _: &FoldEvent,
        _: &EventFold,
        _: SessionDate,
    ) -> Result<(), WalkRefusal> {
        Ok(())
    }

    fn observe(&mut self, _: &FoldEvent, _: SessionDate) -> Result<(), WalkRefusal> {
        Ok(())
    }

    fn finish(self, _: &EventFold, _: SessionDate) -> Result<(), WalkRefusal> {
        Ok(())
    }
}

impl<P: Write + Send, H: Write + Send, R: Write + Send> PanelSlot for Panel<P, H, R> {
    type Written = PanelWritten<P, H, R>;

    fn read_before(
        &mut self,
        event: &FoldEvent,
        fold: &EventFold,
        date: SessionDate,
    ) -> Result<(), WalkRefusal> {
        self.read_through(Reach::of(event), fold, date)
    }

    fn observe(&mut self, event: &FoldEvent, date: SessionDate) -> Result<(), WalkRefusal> {
        let labeled = &mut self.labeled;
        self.labeler.observe(event, |label| labeled.push(label));
        for label in self.labeled.drain(..) {
            self.labels.push(date, &label)?;
        }
        Ok(())
    }

    /// Reads the instants left, then closes the labeler and both writers.
    fn finish(mut self, fold: &EventFold, date: SessionDate) -> Result<Self::Written, WalkRefusal> {
        self.read_through(Reach::Through(DateTime::<Utc>::MAX_UTC), fold, date)?;
        let labeled = &mut self.labeled;
        self.labeler.close(|label| labeled.push(label));
        for label in self.labeled.drain(..) {
            self.labels.push(date, &label)?;
        }
        Ok(PanelWritten {
            rows: self.rows.finish()?,
            labels: self.labels.finish()?,
            refused: self.refused,
        })
    }
}

/// Walks `tape` through a fold of `members` under `point_in_time` and a labeler at `horizons`, both of `session`,
/// scoring every arm inline at each read, writing sampled reads and their labels, and collecting the trades admitted
/// at each threshold.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one distinct input or sink of a single session walk"
)]
pub fn walk<S: Write + Send, L: Write + Send, R: Write + Send>(
    session: &TradingSession,
    tape: &SessionTape,
    point_in_time: PointInTime,
    members: Members,
    horizons: &ForwardHorizons,
    resting: RestingWindow,
    arms: &[WalkArm],
    design: &SampleDesign,
    sample: &mut SampleWriter<S>,
    labels: &mut LabelWriter<L, R>,
    halts: HaltRule,
) -> Result<Walked, WalkRefusal> {
    let mut walk = Walk::of_tape(
        session,
        tape,
        point_in_time,
        members,
        horizons,
        resting,
        arms,
        design,
        halts,
    )?;
    walk.step(tape.events(), sample, labels)?;
    walk.finish(sample, labels)
}

/// One session's `walk` taken a run of events at a time, so a tape too large to hold is walked as it streams.
pub struct Walk<'a, Slot: PanelSlot = Unpaneled> {
    state: WalkState<'a>,
    fold: EventFold,
    labeler: Labeler,
    buffers: Buffers,
    depth: DepthStream,
    panel: Slot,
}

impl<'a> Walk<'a> {
    /// A walk as `walk` makes one over `tape`, reading its depth where the tape carries it.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one distinct input of a single session walk"
    )]
    pub fn of_tape(
        session: &TradingSession,
        tape: &SessionTape,
        point_in_time: PointInTime,
        members: Members,
        horizons: &ForwardHorizons,
        resting: RestingWindow,
        arms: &'a [WalkArm],
        design: &'a SampleDesign,
        halts: HaltRule,
    ) -> Result<Self, WalkRefusal> {
        let depth = match tape.features() {
            FeatureSet::WithDepth => DepthStream::InTape,
            FeatureSet::WithoutDepth => DepthStream::Absent,
        };
        let fold = EventFold::open(session, point_in_time, members, halts)?;
        let labeler = Labeler::new(horizons, resting, session, halts);
        Self::folded(
            session.date(),
            tape.contents(),
            fold,
            labeler,
            arms,
            design,
            depth,
        )
    }

    /// This walk writing a panel on `clock` beside its sample, to `rows` and `labels`: its instants delayed as the fold's
    /// reads are, labeled by a labeler of the walk's own session, horizons, resting window and halt rule.
    pub fn paneled<P: Write + Send, H: Write + Send, R: Write + Send>(
        self,
        clock: PanelClock,
        rows: PanelWriter<P>,
        labels: LabelWriter<H, R>,
    ) -> Walk<'a, Panel<P, H, R>> {
        let panel = Panel {
            instants: clock
                .instants(
                    self.fold.hours(),
                    self.fold.point_in_time().read_delay().duration(),
                )
                .into(),
            labeler: self.labeler.unobserved(),
            rows,
            labels,
            refused: Tally::empty(),
            labeled: Vec::new(),
        };
        Walk {
            state: self.state,
            fold: self.fold,
            labeler: self.labeler,
            buffers: self.buffers,
            depth: self.depth,
            panel,
        }
    }

    /// Folds the books still pending, then closes the fold and labeler and returns the session's trades and tallies.
    pub fn finish<S: Write + Send, L: Write + Send, R: Write + Send>(
        self,
        sample: &mut SampleWriter<S>,
        labels: &mut LabelWriter<L, R>,
    ) -> Result<Walked, WalkRefusal> {
        let (walked, ()) = self.finish_slot(sample, labels)?;
        Ok(walked)
    }

    /// A walk as `walk` makes one, over a tape declared to hold `contents`, which `finish` refuses unless a print
    /// was walked.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one distinct input of a single session walk"
    )]
    pub fn open(
        session: &TradingSession,
        contents: TapeContents,
        point_in_time: PointInTime,
        members: Members,
        horizons: &ForwardHorizons,
        resting: RestingWindow,
        arms: &'a [WalkArm],
        design: &'a SampleDesign,
        halts: HaltRule,
    ) -> Result<Self, WalkRefusal> {
        let fold = EventFold::open(session, point_in_time, members, halts)?;
        let labeler = Labeler::new(horizons, resting, session, halts);
        Self::folded(
            session.date(),
            contents,
            fold,
            labeler,
            arms,
            design,
            DepthStream::Absent,
        )
    }

    /// `open` with `depth`'s books merged into each run of events stepped, so the walk reads the depth features.
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one distinct input of a single session walk"
    )]
    pub fn open_with_depth(
        session: &TradingSession,
        contents: TapeContents,
        point_in_time: PointInTime,
        members: Members,
        horizons: &ForwardHorizons,
        resting: RestingWindow,
        arms: &'a [WalkArm],
        design: &'a SampleDesign,
        depth: DepthTape,
        halts: HaltRule,
    ) -> Result<Self, WalkRefusal> {
        let fold = EventFold::open(session, point_in_time, members, halts)?;
        let labeler = Labeler::new(horizons, resting, session, halts);
        Self::folded(
            session.date(),
            contents,
            fold,
            labeler,
            arms,
            design,
            DepthStream::Merged(depth),
        )
    }

    /// `open` over a fold and labeler already built, which a test may seed apart to break their seam.
    fn folded(
        date: SessionDate,
        contents: TapeContents,
        fold: EventFold,
        labeler: Labeler,
        arms: &'a [WalkArm],
        design: &'a SampleDesign,
        depth: DepthStream,
    ) -> Result<Self, WalkRefusal> {
        let point_in_time = fold.point_in_time();
        let longest = point_in_time.longest_horizon();
        let flatten_before_close = point_in_time.entry_window().flatten_before_close();
        if longest == LongestHorizon::Within(Horizon::Close)
            && flatten_before_close > 0
            && !arms.is_empty()
        {
            return Err(WalkRefusal::CloseHorizonUnderFlatten {
                flatten_before_close,
            });
        }
        let mut seen_arms = BTreeSet::new();
        let mut trades: BTreeMap<(Name, Threshold), Vec<Trade>> = BTreeMap::new();
        for arm in arms {
            if !seen_arms.insert(arm.name.clone()) {
                return Err(WalkRefusal::DuplicateArm {
                    name: arm.name.clone(),
                });
            }
            if !longest.holds(arm.horizon) {
                return Err(WalkRefusal::HorizonPastDeclared {
                    arm: arm.name.clone(),
                    horizon: arm.horizon,
                    longest,
                });
            }
            if !labeler.tracks(arm.horizon) {
                return Err(WalkRefusal::UntrackedHorizon {
                    arm: arm.name.clone(),
                    horizon: arm.horizon,
                });
            }
            for &threshold in arm.thresholds.thresholds() {
                trades.insert((arm.name.clone(), threshold), Vec::new());
            }
        }
        match contents {
            TapeContents::QuotesOnly => return Err(WalkRefusal::QuotesOnlyTape),
            TapeContents::Complete => {}
        }
        Ok(Self {
            state: WalkState {
                date,
                arms,
                design,
                features: depth.features(),
                trades,
                reads: 0,
                strata: Tally::empty(),
                unmeasured: Tally::empty(),
                refused: Tally::empty(),
                banded: Tally::empty(),
                spanning: 0,
                pending: BTreeMap::new(),
                closes: BTreeMap::new(),
                score_buffer: Vec::new(),
                order_row_buffer: Vec::new(),
                order_buffer: Vec::new(),
                printed: false,
            },
            fold,
            labeler,
            buffers: Buffers {
                reads: Vec::new(),
                labels: Vec::new(),
            },
            depth,
            panel: Unpaneled,
        })
    }
}

impl<'a, P: Write + Send, H: Write + Send, Q: Write + Send> Walk<'a, Panel<P, H, Q>> {
    /// `finish`, returning the panel written beside the sample.
    pub fn finish_paneled<S: Write + Send, L: Write + Send, R: Write + Send>(
        self,
        sample: &mut SampleWriter<S>,
        labels: &mut LabelWriter<L, R>,
    ) -> Result<(Walked, PanelWritten<P, H, Q>), WalkRefusal> {
        self.finish_slot(sample, labels)
    }
}

impl<'a, Slot: PanelSlot> Walk<'a, Slot> {
    /// Each event in turn: the panel's instants before it read, the event walked, then the panel's labeler observing it.
    fn walk_events<S: Write + Send, L: Write + Send, R: Write + Send>(
        &mut self,
        events: &[FoldEvent],
        sinks: &mut Sinks<'_, S, L, R>,
    ) -> Result<(), WalkRefusal> {
        let date = self.state.date;
        for event in events {
            self.panel.read_before(event, &self.fold, date)?;
            self.state.step(
                event,
                &mut self.fold,
                &mut self.labeler,
                sinks,
                &mut self.buffers,
            )?;
            self.panel.observe(event, date)?;
        }
        Ok(())
    }

    /// Walks `events`, which continue the tape from the last event stepped.
    pub fn step<S: Write + Send, L: Write + Send, R: Write + Send>(
        &mut self,
        events: &[FoldEvent],
        sample: &mut SampleWriter<S>,
        labels: &mut LabelWriter<L, R>,
    ) -> Result<(), WalkRefusal> {
        let features = self.state.features;
        if let Some(column) = sample
            .features()
            .iter()
            .find(|feature| !features.holds(**feature))
        {
            return Err(WalkRefusal::DepthColumnWithoutDepth {
                column: column.column(),
            });
        }
        let merged = match &mut self.depth {
            DepthStream::Merged(depth) => depth.merge(events.to_vec()),
            DepthStream::Absent | DepthStream::InTape => Vec::new(),
        };
        let events = match &self.depth {
            DepthStream::Merged(_) => &merged[..],
            DepthStream::Absent | DepthStream::InTape => events,
        };
        self.walk_events(events, &mut Sinks { sample, labels })
    }

    /// Folds the books still pending, reads the panel's instants left, then closes the fold and labeler and returns the
    /// session's trades and tallies with what the panel slot wrote.
    fn finish_slot<S: Write + Send, L: Write + Send, R: Write + Send>(
        mut self,
        sample: &mut SampleWriter<S>,
        labels: &mut LabelWriter<L, R>,
    ) -> Result<(Walked, Slot::Written), WalkRefusal> {
        let rest = match &mut self.depth {
            DepthStream::Merged(depth) => depth.rest(),
            DepthStream::Absent | DepthStream::InTape => Vec::new(),
        };
        self.walk_events(
            &rest,
            &mut Sinks {
                sample: &mut *sample,
                labels: &mut *labels,
            },
        )?;
        let Self {
            mut state,
            fold,
            labeler,
            mut buffers,
            depth: _,
            panel,
        } = self;
        if !state.printed {
            return Err(WalkRefusal::QuotesOnlyTape);
        }
        let point_in_time = fold.point_in_time();
        let written = panel.finish(&fold, state.date)?;
        state.finish(fold, labeler, &mut Sinks { sample, labels }, &mut buffers)?;
        Ok((
            Walked {
                point_in_time,
                trades: state.trades,
                reads: state.reads,
                strata: state.strata,
                unmeasured: state.unmeasured,
                refused: state.refused,
                banded: state.banded,
                spanning: state.spanning,
            },
            written,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};

    use chrono::{NaiveDate, NaiveTime, TimeDelta, TimeZone};

    use super::*;
    use crate::common::cost::PerShare;
    use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
    use crate::common::cost::model::{CostBasis, CostEstimate, CostModel};
    use crate::common::decision::forecast_per_share;
    use crate::common::fold::context::{SessionContext, weekdays_before};
    use crate::common::fold::depth::DepthFeature;
    use crate::common::fold::event::{
        DepthUpdate, EventNumber, PrintUpdate, PrintVenue, QuoteSides, QuoteUpdate,
    };
    use crate::common::fold::lookback::{PrintWindow, QuoteWindow, SecondsBack, UpdatesBack};
    use crate::common::fold::market::{MarketSet, market_set};
    use crate::common::fold::read::IndexName;
    use crate::common::fold::read::{FeatureValue, Features};
    use crate::common::fold::timing::{EntryWindow, KnownAtSource, ReadDelay};
    use crate::common::fold::{FoldEvent, Members};
    use crate::common::laboratory::entry::How;
    use crate::common::laboratory::entry::trailing_spread;
    use crate::common::laboratory::forward::{ForwardHorizons, RestingWindow};
    use crate::common::laboratory::sample::{InclusionRate, SampleSeed, SpikeFloor};
    use crate::common::learning::boosting::ensemble::WidthError;
    use crate::common::learning::boosting::ensemble::{Settings, Stopping};
    use crate::common::learning::boosting::{Fraction, Penalty};
    use crate::common::learning::loss::Loss;
    use crate::common::learning::matrix::{Matrix, Sample};
    use crate::common::learning::recipe::Recipe;
    use crate::common::learning::recipe::{Cutoff, Derivation};
    use crate::common::learning::registry::Inputs;
    use crate::common::learning::ridge::Ridge;
    use crate::common::market::Dollars;
    use crate::common::market::industry::Industry;
    use crate::common::market::order_book::{DepthState, Level, OrderFlow};
    use crate::common::market::quote_conditions::Halt;
    use crate::common::market::state::LastQuote;
    use crate::common::market::trade_bars::{Eligibility, UpdateRules};
    use crate::common::market::{DollarVolume, Price, Shares};
    use crate::common::monoid::Sequential;
    use crate::common::order::DecisionQuote;
    use crate::common::storage::Dataset;
    use crate::common::time::SessionDate;

    /// Halts read by quote conditions alone, a pause no resumption code closes ending a minute in.
    fn halts() -> HaltRule {
        HaltRule::Conditions {
            unresumed_pause: crate::common::fold::halt::HaltSpan::new(TimeDelta::seconds(60))
                .unwrap(),
        }
    }

    /// The declared entry cap is carried as given, `Unlimited` included.
    #[test]
    fn test_a_sizing_carries_its_declared_entry_cap() {
        let notional = DollarVolume::from_units(1_000_000_000_000_000);
        let cap = EntryCap::PerSpan {
            entries: std::num::NonZeroU32::new(3).unwrap(),
            span: Span::new(chrono::TimeDelta::seconds(60)).unwrap(),
        };
        assert_eq!(
            ArmSizing::new(
                Sizing::new(notional, DepthCap::Displayed).unwrap(),
                cap,
                PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap())
            )
            .entries(),
            cap
        );
        assert_eq!(
            ArmSizing::new(
                Sizing::new(notional, DepthCap::Uncapped).unwrap(),
                EntryCap::Unlimited,
                PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap())
            )
            .entries(),
            EntryCap::Unlimited
        );
    }

    /// A cap's span must be positive: zero and negative lengths are refused with the length.
    #[test]
    fn test_an_entry_cap_span_must_be_positive() {
        assert_eq!(
            Span::new(chrono::TimeDelta::seconds(1)).map(Span::length),
            Ok(chrono::TimeDelta::seconds(1))
        );
        for length in [chrono::TimeDelta::zero(), chrono::TimeDelta::seconds(-5)] {
            assert_eq!(Span::new(length), Err(NonPositiveSpan { length }));
        }
    }

    /// The cap reads entries by entry time: three entries of one name collected latest first keep the two earliest
    /// under a cap of two a minute, as collected earliest first would, and another name's entry counts apart.
    #[test]
    fn test_the_entry_cap_reads_entries_in_entry_time_order() {
        let entered = |raw: &str, seconds: i64| {
            let at = instant(seconds);
            let touch = StandingQuote::new(
                at,
                price(1_000),
                price(1_002),
                Shares::whole(100).unwrap(),
                Shares::whole(100).unwrap(),
            )
            .unwrap();
            let row = crate::common::laboratory::entry::EventRow::new(
                symbol(raw),
                at,
                touch,
                Spread::from_ticks(20_000),
                Err(ExitUnread::PastLastRead),
                Err(UnknownCause::WindowPastLastRead),
            )
            .unwrap();
            let entered = enter(&row, Side::Buy, Entry::Cross).unwrap();
            Trade::new(
                symbol(raw),
                Side::Buy,
                Shares::whole(1).unwrap(),
                at,
                entered,
                at + chrono::TimeDelta::seconds(30),
                price(1_000),
                crate::common::laboratory::forward::ExitCause::Horizon,
            )
            .unwrap()
        };
        let cap = EntryCap::PerSpan {
            entries: std::num::NonZeroU32::new(2).unwrap(),
            span: Span::new(chrono::TimeDelta::seconds(60)).unwrap(),
        };
        let mut collected = vec![
            entered("AAA", 30),
            entered("BBB", 25),
            entered("AAA", 20),
            entered("AAA", 10),
        ];
        assert_eq!(
            within_cap(&mut collected, cap),
            [(symbol("AAA"), instant(30))]
        );
        assert_eq!(
            collected
                .iter()
                .map(|trade| (trade.symbol().as_str(), trade.entered_at()))
                .collect::<Vec<_>>(),
            [
                ("AAA", instant(10)),
                ("AAA", instant(20)),
                ("BBB", instant(25))
            ]
        );
        let mut unlimited = vec![entered("AAA", 30), entered("AAA", 20), entered("AAA", 10)];
        assert_eq!(within_cap(&mut unlimited, EntryCap::Unlimited), []);
        assert_eq!(unlimited.len(), 3);
    }

    /// A cap of two entries per ten seconds is full at the third inside the span and frees once the first falls out
    /// of it, the span's far end excluded.
    #[test]
    fn test_an_entry_cap_counts_only_entries_inside_its_span() {
        let start: DateTime<Utc> = "2026-03-02T15:00:00Z".parse().unwrap();
        let second = |seconds| start + chrono::TimeDelta::seconds(seconds);
        let cap = EntryCap::PerSpan {
            entries: std::num::NonZeroU32::new(2).unwrap(),
            span: Span::new(chrono::TimeDelta::seconds(10)).unwrap(),
        };
        let entries = [second(0), second(4)];
        assert!(cap.full(&entries, second(5)));
        assert!(cap.full(&entries, second(9)));
        assert!(!cap.full(&entries, second(10)));
        assert!(!EntryCap::Unlimited.full(&entries, second(5)));
        // Two entries at one instant are two entries.
        assert!(cap.full(&[second(4), second(4)], second(4)));
    }

    /// The band is a backstop read in exact ticks: a ten percent move is inside it and one tick more is out.
    #[test]
    fn test_the_price_band_holds_a_move_up_to_its_width_either_way() {
        let price = |ticks| Price::from_ticks(ticks).unwrap();
        let band = PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap());
        assert!(band.holds(price(10_000_000), price(11_000_000)));
        assert!(band.holds(price(10_000_000), price(9_000_000)));
        assert!(!band.holds(price(10_000_000), price(11_000_001)));
        assert!(!band.holds(price(10_000_000), price(8_999_999)));
        // The band is the declared one: half as wide refuses a six percent move the wider one holds.
        let narrow = PriceBand::from_basis_points(std::num::NonZeroU32::new(500).unwrap());
        assert!(band.holds(price(10_000_000), price(10_600_000)));
        assert!(!narrow.holds(price(10_000_000), price(10_600_000)));
    }

    fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(16, 0)).unwrap()
    }

    fn instant(seconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::seconds(seconds)
    }

    fn price(cents: i64) -> Price {
        Price::from_ticks(cents * 10_000).unwrap()
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn quote(raw: &str, seconds: i64, bid: i64, ask: i64, size: u64) -> FoldEvent {
        sided_quote(raw, seconds, bid, ask, size, size)
    }

    fn sided_quote(
        raw: &str,
        seconds: i64,
        bid: i64,
        ask: i64,
        bid_size: u64,
        ask_size: u64,
    ) -> FoldEvent {
        let at = instant(seconds);
        FoldEvent::Quote(
            QuoteUpdate::new(
                symbol(raw),
                at,
                at,
                QuoteSides::of(
                    Some(price(bid)),
                    Some(price(ask)),
                    Shares::whole(bid_size).unwrap(),
                    Shares::whole(ask_size).unwrap(),
                ),
            )
            .unwrap(),
        )
    }

    fn print(raw: &str, seconds: i64, cents: i64, size: u64) -> FoldEvent {
        let at = instant(seconds);
        FoldEvent::Print(
            PrintUpdate::new(
                symbol(raw),
                at,
                at,
                price(cents),
                Shares::whole(size).unwrap(),
                false,
                PrintVenue::Exchange,
                Eligibility::Resolved(UpdateRules::EVERYTHING),
            )
            .unwrap(),
        )
    }

    /// A tiny ridge predicting `+200 * quote_imbalance` in basis points, so positive imbalance buys and negative sells.
    fn ridge_weights() -> Weights<Ridge> {
        let values = [-1.0, 0.0, 1.0, -0.5, 0.5];
        let labels: Vec<f64> = values.iter().map(|value| 200.0 * value).collect();
        let matrix = Matrix::new(&values, NonZeroUsize::MIN).unwrap();
        let sample = Sample::new(matrix, &labels, Loss::SquaredError).unwrap();
        let ridge = Ridge::fit(&sample, Penalty::new(1e-9).unwrap()).unwrap();
        Weights::new(
            Inputs::try_from(vec!["quote_imbalance".to_string()]).unwrap(),
            ridge,
        )
        .unwrap()
    }

    fn new_label_writer() -> LabelWriter<Vec<u8>> {
        LabelWriter::new(Vec::new(), Vec::new(), write::tests::spill_file()).unwrap()
    }

    fn ridge_model() -> ForecastModel {
        ForecastModel::uncalibrated(
            &ridge_weights(),
            Recipe::raw(&[Feature::QuoteImbalance]).unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn test_a_forecast_is_the_raw_score_times_the_calibration_slope() {
        let trading = session();
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            Horizon::After(NonZeroU32::new(30).unwrap()),
            KnownAtSource::SipStamp,
        );
        let mut fold = EventFold::open(
            &trading,
            point_in_time,
            members(&trading, market_set(&["AAA"])),
            halts(),
        )
        .unwrap();
        // Imbalance (900 - 100) / 1000 = 0.8, which the ridge scores 160 bp.
        fold.apply(&sided_quote("AAA", 0, 1_000, 1_002, 900, 100), |_| {})
            .unwrap();
        let read = fold.read(&symbol("AAA"), instant(1)).unwrap();
        let score = |slope| {
            ForecastModel::new(
                &ridge_weights(),
                Recipe::raw(&[Feature::QuoteImbalance]).unwrap(),
                CalibrationSlope::new(slope).unwrap(),
            )
            .unwrap()
            .score(&read, &mut Vec::new())
            .unwrap()
        };
        assert!((score(1.0) - 160.0).abs() < 1e-6, "{}", score(1.0));
        assert!((score(2.0) - 320.0).abs() < 1e-6, "{}", score(2.0));
    }

    #[test]
    fn test_a_forecast_model_scores_a_derived_input_its_weights_name() {
        let trading = session();
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            Horizon::After(NonZeroU32::new(30).unwrap()),
            KnownAtSource::SipStamp,
        );
        let mut fold = EventFold::open(
            &trading,
            point_in_time,
            members(&trading, market_set(&["AAA"])),
            halts(),
        )
        .unwrap();
        // Imbalance 0.8 again, gated on itself.
        fold.apply(&sided_quote("AAA", 0, 1_000, 1_002, 900, 100), |_| {})
            .unwrap();
        let read = fold.read(&symbol("AAA"), instant(1)).unwrap();
        let gated = |beyond: f64| {
            Recipe::new(vec![Derivation::Gated {
                value: Feature::QuoteImbalance,
                gate: Feature::QuoteImbalance,
                beyond: Cutoff::new(beyond).unwrap(),
            }])
            .unwrap()
        };
        let weights = |recipe: &Recipe| {
            Weights::new(recipe.inputs(), ridge_weights().fitted().clone()).unwrap()
        };
        let score = |beyond| {
            let recipe = gated(beyond);
            ForecastModel::uncalibrated(&weights(&recipe), recipe)
                .unwrap()
                .score(&read, &mut Vec::new())
        };
        assert!(
            (score(0.5).unwrap() - 160.0).abs() < 1e-6,
            "{:?}",
            score(0.5)
        );
        assert_eq!(score(0.8), None);
        assert_eq!(
            ForecastModel::uncalibrated(
                &weights(&gated(0.5)),
                Recipe::raw(&[Feature::QuoteImbalance]).unwrap()
            ),
            Err(ModelRefusal::Weights(WeightsRefusal::Order {
                position: 0,
                expected: "quote_imbalance".into(),
                stored: "gated(quote_imbalance,quote_imbalance,0.5)".into(),
            }))
        );
    }

    #[test]
    fn test_a_forecast_model_is_refused_features_its_weights_do_not_read_in_order() {
        let values = [1.0, 0.0, 0.0, 1.0];
        let matrix = Matrix::new(&values, NonZeroUsize::new(2).unwrap()).unwrap();
        let sample = Sample::new(matrix, &[1.0, -1.0], Loss::SquaredError).unwrap();
        let ridge = Ridge::fit(&sample, Penalty::new(1.0).unwrap()).unwrap();
        let names = ["quote_imbalance", "microprice_offset"].map(String::from);
        let weights = Weights::new(Inputs::try_from(names.to_vec()).unwrap(), ridge).unwrap();
        assert_eq!(
            ForecastModel::new(
                &weights,
                Recipe::raw(&[Feature::MicropriceOffset, Feature::QuoteImbalance]).unwrap(),
                CalibrationSlope::UNIT
            ),
            Err(ModelRefusal::Weights(WeightsRefusal::Order {
                position: 0,
                expected: "microprice_offset".into(),
                stored: "quote_imbalance".into(),
            }))
        );
        assert_eq!(
            ForecastModel::new(
                &weights,
                Recipe::raw(&[Feature::QuoteImbalance]).unwrap(),
                CalibrationSlope::UNIT
            ),
            Err(ModelRefusal::Weights(WeightsRefusal::Count {
                expected: 1,
                stored: 2
            }))
        );
        assert_eq!(
            CalibrationSlope::new(-1.0),
            Err(InvalidSlope { slope: -1.0 })
        );
        assert!(CalibrationSlope::new(f64::INFINITY).is_err());
        let model = ForecastModel::new(
            &weights,
            Recipe::raw(&[Feature::QuoteImbalance, Feature::MicropriceOffset]).unwrap(),
            CalibrationSlope::new(0.5).unwrap(),
        )
        .unwrap();
        assert_eq!(
            model.recipe().inputs().names(),
            ["quote_imbalance", "microprice_offset"]
        );
        assert_eq!(model.scorer(), &Scorer::Ridge(weights.fitted().clone()));
    }

    fn cost_model() -> CostModel {
        // 24 fills alternating $0.009 and $0.011/share -> mean $0.01/share with a small positive error.
        let estimate = (0..24)
            .map(|index| match index % 2 == 0 {
                true => CostEstimate::of(PerShare::from_millionths(9_000).unwrap()),
                false => CostEstimate::of(PerShare::from_millionths(11_000).unwrap()),
            })
            .fold(CostEstimate::empty(), CostEstimate::combine);
        let fees = FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO).unwrap(),
        };
        CostModel::new(
            CostBasis::ByName(BTreeMap::from([
                (symbol("AAA"), estimate),
                (symbol("BBB"), estimate),
            ])),
            fees,
        )
    }

    fn members(trading: &TradingSession, market: MarketSet) -> Members {
        members_of(trading, &["AAA"], market)
    }

    /// A context for each of `traded`, all of them in `market`.
    fn members_of(trading: &TradingSession, traded: &[&str], market: MarketSet) -> Members {
        let contexts = traded.iter().map(|raw| {
            SessionContext::new(
                &weekdays_before(trading.date()),
                &symbol(raw),
                NonZeroU16::MIN,
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap()
        });
        Members::new(contexts, market)
    }

    fn side_signed_features() -> Vec<Feature> {
        vec![
            Feature::QuoteImbalance,
            Feature::MicropriceOffset,
            Feature::OrderFlow(QuoteWindow::Seconds(SecondsBack::Five)),
            Feature::TradeSign(PrintWindow::Prints(UpdatesBack::Ten)),
            Feature::Sweep(PrintWindow::Prints(UpdatesBack::Ten)),
            Feature::IndexLead {
                index: IndexName::Spy,
                back: SecondsBack::Five,
            },
        ]
    }

    /// A one-round booster over `width` inputs descending `loss` toward `labels`, so it scores every row alike.
    fn constant_booster(width: usize, labels: &[f64; 4], loss: Loss) -> Booster {
        let data = vec![0.0; width * 4];
        let matrix = Matrix::new(&data, NonZeroUsize::new(width).unwrap()).unwrap();
        let settings = Settings {
            leaves: NonZeroUsize::MIN,
            learning_rate: Fraction::new(0.1).unwrap(),
            minimum_rows_per_leaf: NonZeroUsize::MIN,
            input_fraction: Fraction::new(1.0).unwrap(),
            row_fraction: Fraction::new(1.0).unwrap(),
            penalty: Penalty::new(1.0).unwrap(),
            seed: 0,
        };
        let sample = Sample::new(matrix, labels, loss).unwrap();
        Booster::fit(
            &sample,
            Stopping::Fixed { rounds: 1 },
            &settings,
            &Sequential,
        )
        .unwrap()
    }

    /// Fill and markout weights reading `names`, predicting fill probability ~0.75 and `markout_millionths`.
    fn constant_execution_weights(
        names: &Inputs,
        markout_millionths: f64,
    ) -> (Weights<Booster>, Weights<Booster>) {
        let fill = constant_booster(names.width(), &[1.0, 1.0, 1.0, 0.0], Loss::Logistic);
        let markout = constant_booster(names.width(), &[markout_millionths; 4], Loss::SquaredError);
        (
            Weights::new(names.clone(), fill).unwrap(),
            Weights::new(names.clone(), markout).unwrap(),
        )
    }

    /// The thirteen order-input names the side-signed features produce.
    fn order_input_names() -> Inputs {
        order_inputs(&feature_inputs(&side_signed_features()).unwrap())
            .unwrap()
            .inputs()
            .clone()
    }

    #[test]
    fn test_an_entry_rule_is_refused_execution_weights_out_of_order_or_off_loss() {
        let mut swapped = order_input_names().names().to_vec();
        swapped.swap(0, 1);
        let (fill, markout) =
            constant_execution_weights(&Inputs::try_from(swapped).unwrap(), 5_000.0);
        assert_eq!(
            EntryRule::choose(
                &fill,
                &markout,
                side_signed_features(),
                FillBound::Optimistic
            ),
            Err(EntryRuleRefusal::Weights(WeightsRefusal::Order {
                position: 0,
                expected: "quote_imbalance".into(),
                stored: "microprice_offset".into(),
            }))
        );
        let (fill, markout) = constant_execution_weights(&order_input_names(), 5_000.0);
        assert_eq!(
            EntryRule::choose(
                &markout,
                &markout,
                side_signed_features(),
                FillBound::Optimistic
            ),
            Err(EntryRuleRefusal::Loss(LossRefusal {
                expected: Loss::Logistic,
                fitted: Loss::SquaredError,
            }))
        );
        assert_eq!(
            EntryRule::choose(&fill, &fill, side_signed_features(), FillBound::Optimistic),
            Err(EntryRuleRefusal::Loss(LossRefusal {
                expected: Loss::SquaredError,
                fitted: Loss::Logistic,
            }))
        );
    }

    /// A scorer is as wide as its model's inputs, and an empty row is refused at that width.
    #[test]
    fn test_a_scorer_reports_its_models_width_and_refuses_an_empty_row_at_it() {
        let scorer = Scorer::from(constant_booster(
            3,
            &[1.0, 1.0, 1.0, 0.0],
            Loss::SquaredError,
        ));
        assert_eq!(scorer.width(), 3);
        assert_eq!(
            scorer.score_row(&[]),
            Err(WidthError {
                expected: 3,
                actual: 0
            })
        );
        assert_eq!(Scorer::from(ridge_weights().fitted().clone()).width(), 1);
    }

    /// A read's trailing spread in basis points is priced at its touch's mid, and an unmeasured one has no spread.
    #[test]
    fn test_a_reads_trailing_spread_is_priced_at_its_touchs_mid() {
        let touch = StandingQuote::new(
            instant(0),
            price(1_000),
            price(1_002),
            Shares::whole(25).unwrap(),
            Shares::whole(40).unwrap(),
        )
        .unwrap();
        let read_spreading = |spread: FeatureValue| {
            Read::new(
                symbol("AAA"),
                EventNumber::new(NonZeroU64::new(1).unwrap()),
                instant(1),
                DecisionQuote::Quoted(LastQuote::of_standing(&touch)),
                Features::measure(|feature| match feature == Feature::ScreenTrailingSpread {
                    true => spread,
                    false => Err(Unmeasured::BeforeFirstLookback),
                }),
                crate::common::fold::halt::HaltState::Trading,
            )
        };
        // Twenty basis points of a 10.01 mid is 20,020 millionths.
        assert_eq!(
            read_trailing_spread(&read_spreading(Ok(20.0)), &touch),
            Some(Spread::from_ticks(20_020))
        );
        assert_eq!(
            read_trailing_spread(
                &read_spreading(Err(Unmeasured::BeforeFirstLookback)),
                &touch
            ),
            None
        );
    }

    /// A sizing rule keeps the notional it was given.
    #[test]
    fn test_a_sizing_rule_keeps_its_notional() {
        let notional = DollarVolume::of(price(1_000), Shares::whole(100).unwrap());
        let sizing = Sizing::new(notional, DepthCap::Displayed).unwrap();
        // 100 shares at 10.00, in ticks times share units.
        assert_eq!(sizing.notional().units(), 1_000_000_000_000_000);
        assert_eq!(sizing.cap(), DepthCap::Displayed);
    }

    #[test]
    fn test_forecast_per_share_and_sizing_cover_depth_cap_and_zero_shares() {
        let touch = StandingQuote::new(
            instant(0),
            price(1_000),
            price(1_002),
            Shares::whole(25).unwrap(),
            Shares::whole(40).unwrap(),
        )
        .unwrap();
        // 160 bp of a 10.01 mid is 160,160 millionths.
        assert_eq!(
            forecast_per_share(160.0, &touch),
            Some(PerShare::from_millionths(160_160).unwrap())
        );
        // Displayed depth caps buy at ask_size (40) and sell at bid_size (25).
        let capped = Sizing::new(
            DollarVolume::of(price(1_000), Shares::whole(100).unwrap()),
            DepthCap::Displayed,
        )
        .unwrap();
        assert_eq!(
            capped.shares(&touch, Side::Buy, price(1_002)),
            Some(Shares::whole(40).unwrap())
        );
        assert_eq!(
            capped.shares(&touch, Side::Sell, price(1_000)),
            Some(Shares::whole(25).unwrap())
        );
        // Notional smaller than one share unit rounds down to zero shares.
        let tiny = Sizing::new(DollarVolume::from_units(1), DepthCap::Uncapped).unwrap();
        assert_eq!(tiny.shares(&touch, Side::Buy, price(1_002)), None);
    }

    #[test]
    fn test_walk_scores_inline_books_buy_sell_choose_and_asserts_exact_tallies() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let members_one = members(&trading, market_set(&["AAA"]));
        let horizons = ForwardHorizons::from_seconds(BTreeSet::from([
            NonZeroU32::new(10).unwrap(),
            NonZeroU32::new(30).unwrap(),
        ]));
        let resting = RestingWindow::from_seconds(NonZeroU32::new(15).unwrap());
        let events = vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            // t=0: bid 900 x ask 100 -> imbalance +0.8 -> Buy forecast +160 bp.
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            // Print at bid fills optimistic resting buy at t=5 s (4 s after the t=1 s read).
            print("AAA", 5, 1_000, 100),
            // t=31: bid 20 x ask 180 -> imbalance -0.8 -> Sell forecast -160 bp; also exit for t=1 read (distinct from 10 s quote 10.00 x 10.02).
            sided_quote("AAA", 31, 1_010, 1_012, 20, 180),
            // Exit quote at t=62 s for the t=32 s sell read: 10.04 x 10.06 (sell exits at ask = 10.06).
            quote("AAA", 62, 1_004, 1_006, 100),
            FoldEvent::Clock(trading.hours().1),
        ];
        let tape = SessionTape::from_events(events).unwrap();
        let thresholds = Thresholds::new(vec![
            Threshold::from_hundredths(5_000),
            Threshold::from_hundredths(1_000),
        ])
        .unwrap();
        let sizing = ArmSizing::new(
            Sizing::new(
                DollarVolume::of(price(1_000), Shares::whole(50).unwrap()),
                DepthCap::Displayed,
            )
            .unwrap(),
            EntryCap::Unlimited,
            PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
        );
        let tiny_sizing = ArmSizing::new(
            Sizing::new(DollarVolume::from_units(1), DepthCap::Uncapped).unwrap(),
            EntryCap::Unlimited,
            PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
        );

        // EntryRule::choose refuses weights that read fewer names than the order inputs (13).
        let one = Inputs::try_from(vec!["quote_imbalance".to_string()]).unwrap();
        let (narrow_fill, narrow_markout) = constant_execution_weights(&one, 5_000.0);
        assert_eq!(
            EntryRule::choose(
                &narrow_fill,
                &narrow_markout,
                side_signed_features(),
                FillBound::Optimistic,
            ),
            Err(EntryRuleRefusal::Weights(WeightsRefusal::Count {
                expected: 13,
                stored: 1,
            }))
        );
        let (fill, markout) = constant_execution_weights(&order_input_names(), 5_000.0);
        let choose_rest = EntryRule::choose(
            &fill,
            &markout,
            side_signed_features(),
            FillBound::Optimistic,
        )
        .unwrap();

        let arms = vec![
            WalkArm::new(
                Name::new("ridge_cross").unwrap(),
                ridge_model(),
                cost_model(),
                thresholds.clone(),
                thirty,
                EntryRule::Cross,
                sizing,
            ),
            WalkArm::new(
                Name::new("ridge_rest").unwrap(),
                ridge_model(),
                cost_model(),
                thresholds.clone(),
                thirty,
                EntryRule::Rest(FillBound::Optimistic),
                sizing,
            ),
            WalkArm::new(
                Name::new("ridge_choose").unwrap(),
                ridge_model(),
                cost_model(),
                thresholds.clone(),
                thirty,
                choose_rest,
                sizing,
            ),
            WalkArm::new(
                Name::new("ridge_zero").unwrap(),
                ridge_model(),
                cost_model(),
                thresholds,
                thirty,
                EntryRule::Cross,
                tiny_sizing,
            ),
        ];
        let design = SampleDesign::new(
            SampleSeed::new(7),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let mut sample_writer = SampleWriter::new(
            &[Feature::QuoteImbalance, Feature::ScreenTrailingSpread],
            Vec::new(),
        )
        .unwrap();
        let mut label_writer = new_label_writer();

        let walked = walk(
            &trading,
            &tape,
            point_in_time,
            members_one,
            &horizons,
            resting,
            &arms,
            &design,
            &mut sample_writer,
            &mut label_writer,
            halts(),
        )
        .unwrap();

        assert_eq!(walked.point_in_time(), point_in_time);
        assert_eq!(walked.reads(), 3);
        assert_eq!(
            walked.strata().counts(),
            &BTreeMap::from([
                (Stratum::Spike, NonZeroU64::new(2).unwrap()),
                (Stratum::Quiet, NonZeroU64::new(1).unwrap()),
            ])
        );
        // Reads 1 and 2 clear; read 3 has imbalance 0 -> ExpectFlat on every arm, and ridge_zero hits ZeroShares on
        // reads 1 and 2.
        assert_eq!(
            walked.refused().counts(),
            &BTreeMap::from([
                (
                    (
                        Name::new("ridge_choose").unwrap(),
                        WalkDecisionRefusal::ExpectFlat
                    ),
                    NonZeroU64::new(1).unwrap()
                ),
                (
                    (
                        Name::new("ridge_cross").unwrap(),
                        WalkDecisionRefusal::ExpectFlat
                    ),
                    NonZeroU64::new(1).unwrap()
                ),
                (
                    (
                        Name::new("ridge_rest").unwrap(),
                        WalkDecisionRefusal::ExpectFlat
                    ),
                    NonZeroU64::new(1).unwrap()
                ),
                (
                    (
                        Name::new("ridge_zero").unwrap(),
                        WalkDecisionRefusal::ExpectFlat
                    ),
                    NonZeroU64::new(1).unwrap()
                ),
                (
                    (
                        Name::new("ridge_zero").unwrap(),
                        WalkDecisionRefusal::ZeroShares
                    ),
                    NonZeroU64::new(2).unwrap()
                ),
            ])
        );
        assert_eq!(
            walked
                .unmeasured()
                .counts()
                .get(&(Feature::Beta, Unmeasured::NoDailyHistory)),
            Some(&NonZeroU64::new(3).unwrap())
        );

        let cross_trades = walked
            .trades_for(
                &Name::new("ridge_cross").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(cross_trades.len(), 2);
        // Buy trade: enters at t=1 s at ask 10.02, exits at t=31 s at bid 10.10.
        assert_eq!(cross_trades[0].side(), Side::Buy);
        assert_eq!(cross_trades[0].entered_at(), instant(1));
        assert_eq!(cross_trades[0].entered().price(), price(1_002));
        assert_eq!(cross_trades[0].exit(), price(1_010));
        assert_eq!(cross_trades[0].exited_at(), instant(31));
        // Sell trade: enters at t=32 s at bid 10.10, capped at displayed bid_size (20), exits at t=62 s at ask 10.06.
        assert_eq!(cross_trades[1].side(), Side::Sell);
        assert_eq!(cross_trades[1].entered_at(), instant(32));
        assert_eq!(cross_trades[1].entered().price(), price(1_010));
        assert_eq!(cross_trades[1].shares(), Shares::whole(20).unwrap());
        assert_eq!(cross_trades[1].exit(), price(1_006));
        assert_eq!(cross_trades[1].exited_at(), instant(62));

        // Resting buy fills at t=5 s (entry instant is fill instant, not read instant).
        let rest_trades = walked
            .trades_for(
                &Name::new("ridge_rest").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(rest_trades.len(), 2);
        assert_eq!(rest_trades[0].entered_at(), instant(5));
        assert_eq!(rest_trades[0].entered().price(), price(1_000));
        assert_eq!(rest_trades[0].entered().how(), How::RestFilled);
        // Unfilled resting sell crosses at window end (32 + 15 = 47 s).
        assert_eq!(rest_trades[1].entered_at(), instant(47));
        assert_eq!(rest_trades[1].entered().how(), How::RestThenCrossed);

        // Choose arm predicts high fill probability and positive markout, so it rests like ridge_rest.
        let choose_trades = walked
            .trades_for(
                &Name::new("ridge_choose").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(choose_trades, rest_trades);

        let trade_set = walked
            .trade_set(
                &Name::new("ridge_cross").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(trade_set.point_in_time(), point_in_time);
        assert_eq!(trade_set.trades().len(), 2);

        // Combining two walks under equal PointInTime concatenates trades and sums reads and tallies.
        let combined = walked.clone().combine(walked.clone()).unwrap();
        assert_eq!(combined.reads(), 6);
        let expected_combined_cross: Vec<Trade> = cross_trades
            .iter()
            .chain(cross_trades.iter())
            .cloned()
            .collect();
        assert_eq!(
            combined
                .trades_for(
                    &Name::new("ridge_cross").unwrap(),
                    Threshold::from_hundredths(5_000),
                )
                .unwrap(),
            expected_combined_cross.as_slice()
        );
        assert_eq!(
            combined.strata().counts(),
            &BTreeMap::from([
                (Stratum::Spike, NonZeroU64::new(4).unwrap()),
                (Stratum::Quiet, NonZeroU64::new(2).unwrap()),
            ])
        );
        assert_eq!(
            combined.refused().counts().get(&(
                Name::new("ridge_zero").unwrap(),
                WalkDecisionRefusal::ZeroShares
            )),
            Some(&NonZeroU64::new(4).unwrap())
        );
        assert_eq!(
            combined
                .unmeasured()
                .counts()
                .get(&(Feature::Beta, Unmeasured::NoDailyHistory)),
            Some(&NonZeroU64::new(6).unwrap())
        );
        let other_point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(500),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let mismatched = Walked {
            point_in_time: other_point_in_time,
            ..walked.clone()
        };
        assert_eq!(
            walked.combine(mismatched),
            Err(CombineRefusal::PointInTimeDiffers {
                left: point_in_time,
                right: other_point_in_time,
            })
        );

        let (_, sample_rows) = sample_writer.finish().unwrap();
        let written_labels = label_writer.finish().unwrap();
        assert_eq!(sample_rows, 3);
        assert_eq!(written_labels.horizons.1, 9);
        assert_eq!(written_labels.resting.1, 3);
    }

    #[test]
    fn test_walk_tracks_unsampled_decided_reads_and_skips_unsampled_undecided_reads() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        // Read 1 (t=1s) is quiet and triggers a Buy; Read 2 (t=31s) is quiet (same mid 10.01) and flat (imbalance 0).
        let tape = SessionTape::from_events(vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            print("SPY", 0, 50_001, 100),
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            quote("AAA", 31, 1_000, 1_002, 100),
            FoldEvent::Clock(trading.hours().1),
        ])
        .unwrap();
        let thresholds = Thresholds::new(vec![Threshold::from_hundredths(1_000)]).unwrap();
        let sizing = ArmSizing::new(
            Sizing::new(
                DollarVolume::of(price(1_000), Shares::whole(10).unwrap()),
                DepthCap::Uncapped,
            )
            .unwrap(),
            EntryCap::Unlimited,
            PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
        );
        let arm = WalkArm::new(
            Name::new("cross").unwrap(),
            ridge_model(),
            cost_model(),
            thresholds,
            thirty,
            EntryRule::Cross,
            sizing,
        );
        // 1-in-1,000,000 quiet rate leaves both quiet reads unsampled.
        let design = SampleDesign::new(
            SampleSeed::new(7),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::per_million(NonZeroU32::MIN).unwrap(),
        );
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut label_writer = new_label_writer();
        let walked = walk(
            &trading,
            &tape,
            point_in_time,
            members(&trading, market_set(&["AAA"])),
            &horizons,
            RestingWindow::from_seconds(NonZeroU32::new(15).unwrap()),
            &[arm],
            &design,
            &mut sample_writer,
            &mut label_writer,
            halts(),
        )
        .unwrap();
        assert_eq!(walked.reads(), 2);
        assert_eq!(walked.strata().total(), 0);
        assert_eq!(
            walked
                .trades_for(
                    &Name::new("cross").unwrap(),
                    Threshold::from_hundredths(1_000)
                )
                .unwrap()
                .len(),
            1
        );
        let (_, sample_rows) = sample_writer.finish().unwrap();
        let written_labels = label_writer.finish().unwrap();
        assert_eq!(sample_rows, 0);
        // Only the 1 decided read is tracked (2 horizon labels: 30s + Close; 1 resting label).
        assert_eq!(written_labels.horizons.1, 2);
        assert_eq!(written_labels.resting.1, 1);
    }

    #[test]
    fn test_walk_tallies_filled_after_exit_and_exit_unread() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let thresholds = Thresholds::new(vec![Threshold::from_hundredths(1_000)]).unwrap();
        let sizing = ArmSizing::new(
            Sizing::new(
                DollarVolume::of(price(1_000), Shares::whole(10).unwrap()),
                DepthCap::Uncapped,
            )
            .unwrap(),
            EntryCap::Unlimited,
            PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
        );
        let design = SampleDesign::new(
            SampleSeed::new(1),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );

        // Case 1: 30 s horizon with a 60 s resting window; print fills at t=45 s (past t=31 s exit).
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let tape = SessionTape::from_events(vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            print("AAA", 45, 1_000, 100),
            FoldEvent::Clock(trading.hours().1),
        ])
        .unwrap();
        let arm = WalkArm::new(
            Name::new("rest_slow").unwrap(),
            ridge_model(),
            cost_model(),
            thresholds.clone(),
            thirty,
            EntryRule::Rest(FillBound::Optimistic),
            sizing,
        );
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut label_writer = new_label_writer();
        let walked = walk(
            &trading,
            &tape,
            point_in_time,
            members(&trading, market_set(&["AAA"])),
            &horizons,
            RestingWindow::from_seconds(NonZeroU32::new(60).unwrap()),
            &[arm],
            &design,
            &mut sample_writer,
            &mut label_writer,
            halts(),
        )
        .unwrap();
        assert_eq!(
            walked
                .trades_for(
                    &Name::new("rest_slow").unwrap(),
                    Threshold::from_hundredths(1_000),
                )
                .unwrap(),
            &[]
        );
        assert_eq!(
            walked.refused().counts(),
            &BTreeMap::from([(
                (
                    Name::new("rest_slow").unwrap(),
                    WalkDecisionRefusal::FilledAfterExit
                ),
                NonZeroU64::new(1).unwrap()
            )])
        );

        // Case 2: Close-declared window with flatten=0 and a 30 s arm near last_read -> ExitUnread.
        let late_point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        // 23,380 s + 1 s read = 23,381 s; + 30 s = 23,411 s > last_read (23,399 s).
        let tape = SessionTape::from_events(vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            print("SPY", 0, 50_001, 100),
            sided_quote("AAA", 23_380, 1_000, 1_002, 900, 100),
            FoldEvent::Clock(trading.hours().1),
        ])
        .unwrap();
        let arm = WalkArm::new(
            Name::new("cross_late").unwrap(),
            ridge_model(),
            cost_model(),
            thresholds,
            thirty,
            EntryRule::Cross,
            sizing,
        );
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut label_writer = new_label_writer();
        let walked = walk(
            &trading,
            &tape,
            late_point_in_time,
            members(&trading, market_set(&["AAA"])),
            &horizons,
            RestingWindow::from_seconds(NonZeroU32::new(10).unwrap()),
            &[arm],
            &design,
            &mut sample_writer,
            &mut label_writer,
            halts(),
        )
        .unwrap();
        assert_eq!(
            walked.refused().counts(),
            &BTreeMap::from([(
                (
                    Name::new("cross_late").unwrap(),
                    WalkDecisionRefusal::ExitUnread
                ),
                NonZeroU64::new(1).unwrap()
            )])
        );
    }

    /// Through a whole walk, a buy whose horizon falls in a pause exits at the first firm quote after the resumption,
    /// at that quote's bid, its walked size kept and marked capped at the bid it displays, and counted out of band;
    /// one whose pause never ends is booked unexited, labeled at the quote before the pause; a read inside the pause
    /// opens nothing, and every label spanning the pause is counted.
    #[test]
    fn test_walk_exits_a_halted_trade_after_resumption_at_displayed_size() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let threshold = Threshold::from_hundredths(1_000);
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let halt = |seconds, halt| {
            FoldEvent::Halt(crate::common::fold::event::HaltUpdate::new(
                symbol("AAA"),
                instant(seconds),
                halt,
            ))
        };
        let walked = |events: Vec<FoldEvent>| {
            let arm = WalkArm::new(
                Name::new("cross").unwrap(),
                ridge_model(),
                cost_model(),
                Thresholds::new(vec![threshold]).unwrap(),
                thirty,
                EntryRule::Cross,
                ArmSizing::new(
                    Sizing::new(
                        DollarVolume::of(price(1_002), Shares::whole(10).unwrap()),
                        DepthCap::Displayed,
                    )
                    .unwrap(),
                    EntryCap::Unlimited,
                    PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
                ),
            );
            let mut sample_writer =
                SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
            let mut label_writer = new_label_writer();
            walk(
                &trading,
                &SessionTape::from_events(events).unwrap(),
                point_in_time,
                members(&trading, market_set(&["AAA"])),
                &ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()])),
                RestingWindow::from_seconds(NonZeroU32::new(10).unwrap()),
                &[arm],
                &SampleDesign::new(
                    SampleSeed::new(1),
                    SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
                    InclusionRate::ALL,
                ),
                &mut sample_writer,
                &mut label_writer,
                halts(),
            )
            .unwrap()
        };
        let opening = || {
            vec![
                quote("SPY", 0, 50_000, 50_002, 100),
                print("SPY", 0, 50_001, 100),
                sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
                halt(10, Halt::Paused),
                // Firm, but inside the pause, so the exit does not take it.
                sided_quote("AAA", 50, 900, 902, 900, 900),
            ]
        };
        let mut resumed = opening();
        resumed.extend([
            halt(100, Halt::Resumed),
            // Balanced, so its own read decides nothing.
            sided_quote("AAA", 101, 1_200, 1_202, 3, 3),
            FoldEvent::Clock(trading.hours().1),
        ]);
        let resumed = walked(resumed);
        let name = Name::new("cross").unwrap();
        let trades = resumed.trades_for(&name, threshold).unwrap();
        assert_eq!(trades.len(), 1, "{trades:?}");
        assert_eq!(
            (
                trades[0].side(),
                trades[0].shares(),
                trades[0].exit_size(),
                trades[0].exited_at(),
                trades[0].exit(),
                trades[0].exit_cause(),
            ),
            (
                Side::Buy,
                Shares::whole(10).unwrap(),
                crate::common::laboratory::trades::ExitSize::Capped {
                    exitable: Shares::whole(3).unwrap()
                },
                instant(101),
                price(1_200),
                crate::common::laboratory::forward::ExitCause::AfterHalt {
                    probed_at: instant(31),
                    signal: crate::common::laboratory::forward::HaltSignal::Condition,
                },
            )
        );
        assert_eq!(
            resumed.banded().counts(),
            &BTreeMap::from([((name.clone(), symbol("AAA")), NonZeroU64::new(1).unwrap())])
        );
        assert_eq!(resumed.spanning(), 4);
        assert_eq!(
            resumed.refused().counts(),
            // The quote inside the pause opens nothing; the balanced one after it reads flat.
            &BTreeMap::from([
                (
                    (name.clone(), WalkDecisionRefusal::Halted),
                    NonZeroU64::new(1).unwrap()
                ),
                (
                    (name.clone(), WalkDecisionRefusal::ExpectFlat),
                    NonZeroU64::new(1).unwrap()
                ),
            ])
        );
        let mut paused = opening();
        paused.push(FoldEvent::Clock(trading.hours().1));
        let paused = walked(paused);
        let trades = paused.trades_for(&name, threshold).unwrap();
        assert_eq!(
            trades
                .iter()
                .map(|trade| (trade.exited_at(), trade.exit(), trade.exit_cause()))
                .collect::<Vec<_>>(),
            // Labeled at the quote in force when the pause began, the firm quote inside it the worst bid since the read.
            [(
                trading.hours().1 - chrono::TimeDelta::seconds(1),
                price(1_000),
                crate::common::laboratory::forward::ExitCause::HaltedThroughClose {
                    probed_at: instant(31),
                    signal: crate::common::laboratory::forward::HaltSignal::Condition,
                    adverse: crate::common::laboratory::forward::Adverse::new(
                        Some(price(900)),
                        Some(price(902))
                    ),
                },
            )]
        );
        assert_eq!(
            paused.refused().counts(),
            &BTreeMap::from([(
                (name, WalkDecisionRefusal::Halted),
                NonZeroU64::new(1).unwrap()
            )])
        );
        assert_eq!(paused.spanning(), 4);
    }

    /// A read on a halted name with no standing touch is tallied halted, not untouched: the halt is why it has none.
    #[test]
    fn test_walk_tallies_a_halted_read_without_a_touch_as_halted() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let threshold = Threshold::from_hundredths(1_000);
        let arm = WalkArm::new(
            Name::new("cross").unwrap(),
            ridge_model(),
            cost_model(),
            Thresholds::new(vec![threshold]).unwrap(),
            thirty,
            EntryRule::Cross,
            ArmSizing::new(
                Sizing::new(
                    DollarVolume::of(price(1_002), Shares::whole(10).unwrap()),
                    DepthCap::Uncapped,
                )
                .unwrap(),
                EntryCap::Unlimited,
                PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
            ),
        );
        let events = vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            print("SPY", 0, 50_001, 100),
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            FoldEvent::Halt(crate::common::fold::event::HaltUpdate::new(
                symbol("AAA"),
                instant(10),
                Halt::Paused,
            )),
            // The crossed quote lands before the first quote's read, which so holds no standing touch.
            sided_quote("AAA", 50, 1_000, 1_002, 900, 100),
            sided_quote("AAA", 50, 1_010, 1_000, 900, 100),
            FoldEvent::Clock(trading.hours().1),
        ];
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut label_writer = new_label_writer();
        let walked = walk(
            &trading,
            &SessionTape::from_events(events).unwrap(),
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 385),
                thirty,
                KnownAtSource::SipStamp,
            ),
            members(&trading, market_set(&["AAA"])),
            &ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()])),
            RestingWindow::from_seconds(NonZeroU32::new(10).unwrap()),
            &[arm],
            &SampleDesign::new(
                SampleSeed::new(1),
                SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
                InclusionRate::ALL,
            ),
            &mut sample_writer,
            &mut label_writer,
            halts(),
        )
        .unwrap();
        assert_eq!(
            walked.refused().counts(),
            &BTreeMap::from([(
                (Name::new("cross").unwrap(), WalkDecisionRefusal::Halted),
                NonZeroU64::new(1).unwrap()
            )])
        );
    }

    #[test]
    fn test_walk_refuses_duplicate_arm_untracked_past_declared_close_under_flatten_and_seam_break()
    {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let sixty = Horizon::After(NonZeroU32::new(60).unwrap());
        let two_minutes = Horizon::After(NonZeroU32::new(120).unwrap());
        let thresholds = Thresholds::new(vec![Threshold::from_hundredths(100)]).unwrap();
        let sizing = ArmSizing::new(
            Sizing::new(
                DollarVolume::of(price(1_000), Shares::whole(10).unwrap()),
                DepthCap::Uncapped,
            )
            .unwrap(),
            EntryCap::Unlimited,
            PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
        );
        let design = SampleDesign::new(
            SampleSeed::new(1),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let members_one = members(&trading, market_set(&["AAA"]));
        let horizons = ForwardHorizons::from_seconds(BTreeSet::from([
            NonZeroU32::new(30).unwrap(),
            NonZeroU32::new(60).unwrap(),
        ]));
        let arm_with = |name: &str, horizon: Horizon| {
            WalkArm::new(
                Name::new(name).unwrap(),
                ridge_model(),
                cost_model(),
                thresholds.clone(),
                horizon,
                EntryRule::Cross,
                sizing,
            )
        };
        let empty_tape = SessionTape::from_events(vec![
            print("SPY", 0, 50_001, 100),
            FoldEvent::Clock(trading.hours().1),
        ])
        .unwrap();
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut label_writer = new_label_writer();

        // Duplicate arm name.
        let close_point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        assert_eq!(
            walk(
                &trading,
                &empty_tape,
                close_point_in_time,
                members_one.clone(),
                &horizons,
                RestingWindow::default(),
                &[arm_with("same", thirty), arm_with("same", thirty)],
                &design,
                &mut sample_writer,
                &mut label_writer,
                halts(),
            ),
            Err(WalkRefusal::DuplicateArm {
                name: Name::new("same").unwrap()
            })
        );

        // Close declaration (with either Close or finite arm) under non-zero flatten_before_close.
        let flatten_point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 10),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        // With no arms, sampling alone under Close + flatten is allowed.
        assert!(
            walk(
                &trading,
                &empty_tape,
                flatten_point_in_time,
                members_one.clone(),
                &horizons,
                RestingWindow::default(),
                &[],
                &design,
                &mut sample_writer,
                &mut label_writer,
                halts(),
            )
            .is_ok()
        );
        for horizon in [Horizon::Close, thirty] {
            assert_eq!(
                walk(
                    &trading,
                    &empty_tape,
                    flatten_point_in_time,
                    members_one.clone(),
                    &horizons,
                    RestingWindow::default(),
                    &[arm_with("flattened", horizon)],
                    &design,
                    &mut sample_writer,
                    &mut label_writer,
                    halts(),
                ),
                Err(WalkRefusal::CloseHorizonUnderFlatten {
                    flatten_before_close: 10,
                })
            );
        }

        // Quotes-only tape is refused before walking.
        let quotes_only = crate::laboratory::tape::quote_tape(
            crate::laboratory::tape::tests::file(crate::common::storage::TickProvider::Alpaca, &[]),
            crate::common::storage::TickProvider::Alpaca,
            &trading,
            trading.unjournaled_pause_window_start(),
            &members_one,
            &crate::laboratory::tape::tests::quote_letters(),
        )
        .unwrap();
        assert_eq!(
            walk(
                &trading,
                &quotes_only,
                close_point_in_time,
                members_one.clone(),
                &horizons,
                RestingWindow::default(),
                &[arm_with("same", thirty)],
                &design,
                &mut sample_writer,
                &mut label_writer,
                halts(),
            ),
            Err(WalkRefusal::QuotesOnlyTape)
        );

        // Arm horizon past declared longest_horizon.
        let thirty_point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 10),
            thirty,
            KnownAtSource::SipStamp,
        );
        assert_eq!(
            walk(
                &trading,
                &empty_tape,
                thirty_point_in_time,
                members_one.clone(),
                &horizons,
                RestingWindow::default(),
                &[arm_with("too_long", sixty)],
                &design,
                &mut sample_writer,
                &mut label_writer,
                halts(),
            ),
            Err(WalkRefusal::HorizonPastDeclared {
                arm: Name::new("too_long").unwrap(),
                horizon: sixty,
                longest: LongestHorizon::Within(thirty),
            })
        );

        // Arm horizon not tracked by the labeler.
        assert_eq!(
            walk(
                &trading,
                &empty_tape,
                close_point_in_time,
                members_one.clone(),
                &horizons,
                RestingWindow::default(),
                &[arm_with("untracked", two_minutes)],
                &design,
                &mut sample_writer,
                &mut label_writer,
                halts(),
            ),
            Err(WalkRefusal::UntrackedHorizon {
                arm: Name::new("untracked").unwrap(),
                horizon: two_minutes,
            })
        );

        // Seam disagreement: a labeler that saw a different touch than the fold fails the walk with WalkRefusal::Seam.
        let mut stale_labeler = Labeler::new(
            &horizons,
            RestingWindow::from_seconds(NonZeroU32::new(10).unwrap()),
            &trading,
            halts(),
        );
        stale_labeler.observe(&sided_quote("AAA", 0, 990, 992, 100, 100), |_| {});
        let mut fold =
            EventFold::open(&trading, thirty_point_in_time, members_one, halts()).unwrap();
        // Pre-seed the fold at t=0 with 10.00 x 10.02 so its read at t=1 differs from stale_labeler's 9.90 x 9.92.
        fold.apply(&sided_quote("AAA", 0, 1_000, 1_002, 900, 100), |_| {})
            .unwrap();
        let tape = SessionTape::from_events(vec![
            print("SPY", 0, 50_001, 100),
            FoldEvent::Clock(trading.hours().1),
        ])
        .unwrap();
        let seam_arms = [arm_with("seam_arm", thirty)];
        let mut seam_walk = Walk::folded(
            trading.date(),
            tape.contents(),
            fold,
            stale_labeler,
            &seam_arms,
            &design,
            DepthStream::Absent,
        )
        .unwrap();
        let seam_result = seam_walk
            .step(tape.events(), &mut sample_writer, &mut label_writer)
            .and_then(|()| seam_walk.finish(&mut sample_writer, &mut label_writer));
        assert!(
            matches!(
                seam_result,
                Err(WalkRefusal::Seam(EventRowRefusal::TouchDiffers { .. }))
            ),
            "{seam_result:?}"
        );
    }

    #[test]
    fn test_a_decision_still_pending_at_the_close_refuses_the_walk() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let fold = EventFold::open(
            &trading,
            point_in_time,
            members(&trading, market_set(&["AAA"])),
            halts(),
        )
        .unwrap();
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let labeler = Labeler::new(&horizons, RestingWindow::default(), &trading, halts());
        let arm = WalkArm::new(
            Name::new("cross").unwrap(),
            ridge_model(),
            cost_model(),
            Thresholds::new(vec![Threshold::from_hundredths(1_000)]).unwrap(),
            thirty,
            EntryRule::Cross,
            ArmSizing::new(
                Sizing::new(
                    DollarVolume::of(price(1_000), Shares::whole(10).unwrap()),
                    DepthCap::Uncapped,
                )
                .unwrap(),
                EntryCap::Unlimited,
                PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
            ),
        );
        let design = SampleDesign::new(
            SampleSeed::new(1),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let arms = [arm];
        let mut state = WalkState {
            date: trading.date(),
            arms: &arms,
            design: &design,
            features: FeatureSet::WithoutDepth,
            trades: BTreeMap::new(),
            reads: 0,
            strata: Tally::empty(),
            unmeasured: Tally::empty(),
            refused: Tally::empty(),
            banded: Tally::empty(),
            spanning: 0,
            pending: BTreeMap::new(),
            closes: BTreeMap::new(),
            score_buffer: Vec::new(),
            order_row_buffer: Vec::new(),
            order_buffer: Vec::new(),
            printed: true,
        };
        let touch = StandingQuote::new(
            instant(0),
            price(1_000),
            price(1_002),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        let decision = |resolved| PendingDecision {
            arm_index: 0,
            thresholds: vec![Threshold::from_hundredths(1_000)],
            side: Side::Buy,
            entry: Entry::Cross,
            horizon_label: None,
            resting_label: None,
            resolved,
        };
        // A read no labeler tracked, so no label ever resolves its decisions.
        state.pending.insert(
            (symbol("AAA"), EventNumber::FIRST, instant(1)),
            PendingRead {
                ordinal: 1,
                touch: touch.clone(),
                awaiting: Forward::awaiting(
                    symbol("AAA"),
                    EventNumber::FIRST,
                    instant(1),
                    touch.clone(),
                    IndexAtRead::new(None),
                ),
                trailing_spread: trailing_spread(20.0, 20_020_000).unwrap(),
                decisions: vec![decision(true), decision(false), decision(false)],
            },
        );
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut label_writer = new_label_writer();
        // The close quote of A, which sorts before AAA, leaves AAA's read waiting.
        let mut other = Labeler::new(&horizons, RestingWindow::default(), &trading, halts());
        other.observe(&quote("A", 0, 1_000, 1_002, 100), |_| {});
        let other_read = Read::new(
            symbol("A"),
            EventNumber::FIRST,
            instant(1),
            DecisionQuote::Quoted(LastQuote::of_standing(&touch)),
            Features::measure(|_| Err(Unmeasured::NoDailyHistory)),
            crate::common::fold::halt::HaltState::Trading,
        );
        other.track(&other_read).unwrap();
        let mut closes = Vec::new();
        other.close(|labeled| closes.push(labeled));
        for labeled in closes {
            state.on_labeled(labeled, &mut label_writer).unwrap();
        }
        let mut sinks = Sinks {
            sample: &mut sample_writer,
            labels: &mut label_writer,
        };
        let mut buffers = Buffers {
            reads: Vec::new(),
            labels: Vec::new(),
        };
        assert_eq!(
            state.finish(fold, labeler, &mut sinks, &mut buffers),
            Err(WalkRefusal::Unresolved {
                reads: 1,
                decisions: 2
            })
        );
    }

    /// Buys, a sell and a flat read of AAA through the session, with SPY quoted and printed, the close declared.
    fn chunked_events() -> Vec<FoldEvent> {
        vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            print("AAA", 5, 1_000, 100),
            sided_quote("AAA", 31, 1_010, 1_012, 20, 180),
            quote("SPY", 40, 50_010, 50_012, 100),
            print("AAA", 45, 1_011, 100),
            quote("AAA", 62, 1_004, 1_006, 100),
            print("SPY", 70, 50_011, 100),
            sided_quote("AAA", 90, 1_003, 1_005, 800, 200),
            print("AAA", 95, 1_004, 100),
            quote("AAA", 23_390, 1_020, 1_022, 100),
            FoldEvent::Clock(session().hours().1),
        ]
    }

    fn chunked_arms() -> Vec<WalkArm> {
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let thresholds = Thresholds::new(vec![Threshold::from_hundredths(1_000)]).unwrap();
        let sizing = ArmSizing::new(
            Sizing::new(
                DollarVolume::of(price(1_000), Shares::whole(10).unwrap()),
                DepthCap::Uncapped,
            )
            .unwrap(),
            EntryCap::Unlimited,
            PriceBand::from_basis_points(std::num::NonZeroU32::new(1_000).unwrap()),
        );
        [
            ("cross_thirty", thirty, EntryRule::Cross),
            ("cross_close", Horizon::Close, EntryRule::Cross),
            (
                "rest_close",
                Horizon::Close,
                EntryRule::Rest(FillBound::Optimistic),
            ),
        ]
        .into_iter()
        .map(|(name, horizon, entry)| {
            WalkArm::new(
                Name::new(name).unwrap(),
                ridge_model(),
                cost_model(),
                thresholds.clone(),
                horizon,
                entry,
                sizing,
            )
        })
        .collect()
    }

    /// The walk of `chunks` in turn over AAA, with its sample and both label files.
    fn walk_chunks(chunks: &[&[FoldEvent]]) -> (Walked, Vec<u8>, write::WrittenLabels<Vec<u8>>) {
        walk_chunks_of(&["AAA"], chunks)
    }

    /// The walk of `chunks` in turn over `traded`, with its sample and both label files.
    fn walk_chunks_of(
        traded: &[&str],
        chunks: &[&[FoldEvent]],
    ) -> (Walked, Vec<u8>, write::WrittenLabels<Vec<u8>>) {
        let trading = session();
        let arms = chunked_arms();
        let design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let mut sample = SampleWriter::with_batch_rows(
            &[Feature::QuoteImbalance],
            Vec::new(),
            NonZeroUsize::new(2).unwrap(),
        )
        .unwrap();
        let mut labels = LabelWriter::with_batch_rows(
            Vec::new(),
            Vec::new(),
            write::tests::spill_file(),
            NonZeroUsize::new(2).unwrap(),
        )
        .unwrap();
        let mut walk = Walk::open(
            &trading,
            TapeContents::Complete,
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::Close,
                KnownAtSource::SipStamp,
            ),
            members_of(&trading, traded, market_set(traded)),
            &ForwardHorizons::from_seconds(BTreeSet::from([
                NonZeroU32::new(10).unwrap(),
                NonZeroU32::new(30).unwrap(),
            ])),
            RestingWindow::from_seconds(NonZeroU32::new(15).unwrap()),
            &arms,
            &design,
            halts(),
        )
        .unwrap();
        for chunk in chunks {
            walk.step(chunk, &mut sample, &mut labels).unwrap();
        }
        let walked = walk.finish(&mut sample, &mut labels).unwrap();
        (walked, sample.finish().unwrap().0, labels.finish().unwrap())
    }

    #[test]
    fn test_a_close_arm_completes_from_its_names_close_quote() {
        let events = chunked_events();
        let (walked, _, labels) = walk_chunks(&[&events]);
        let close_trades = walked
            .trades_for(
                &Name::new("cross_close").unwrap(),
                Threshold::from_hundredths(1_000),
            )
            .unwrap();
        // The buys at 1 s and 91 s cross the ask and exit at the last quote's bid, $10.20, and the sell at 32 s crosses
        // the bid and exits at its ask, $10.22, all at the last read.
        assert_eq!(
            close_trades
                .iter()
                .map(|trade| (
                    trade.entered_at(),
                    trade.entered().price(),
                    trade.exit(),
                    trade.exited_at()
                ))
                .collect::<Vec<_>>(),
            [
                (instant(1), price(1_002), price(1_020), instant(23_399)),
                (instant(32), price(1_010), price(1_022), instant(23_399)),
                (instant(91), price(1_005), price(1_020), instant(23_399)),
            ]
        );
        // Five reads, the last at 23,391 s, each label 10 s, 30 s and the close.
        assert_eq!(
            (walked.reads(), labels.horizons.1, labels.resting.1),
            (5, 15, 5)
        );
    }

    #[test]
    fn test_close_trades_keep_the_order_their_reads_were_tracked_across_names() {
        // BBB is quoted, so read and tracked, before AAA at the same instant; both buys exit at the close.
        let events = [
            quote("SPY", 0, 50_000, 50_002, 100),
            sided_quote("BBB", 0, 1_000, 1_002, 900, 100),
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            print("BBB", 5, 1_000, 100),
            print("AAA", 5, 1_000, 100),
            quote("BBB", 23_390, 1_020, 1_022, 100),
            quote("AAA", 23_390, 1_020, 1_022, 100),
            FoldEvent::Clock(session().hours().1),
        ];
        let (walked, _, _) = walk_chunks_of(&["AAA", "BBB"], &[&events]);
        let close_trades = walked
            .trades_for(
                &Name::new("cross_close").unwrap(),
                Threshold::from_hundredths(1_000),
            )
            .unwrap();
        // Both enter at 1 s, so the book breaks their tie by this order: the read tracked first is funded first.
        assert_eq!(
            close_trades
                .iter()
                .map(|trade| (trade.symbol().as_str(), trade.entered_at()))
                .collect::<Vec<_>>(),
            [("BBB", instant(1)), ("AAA", instant(1))]
        );
    }

    /// A one-sided book of AAA at the open with no flow counted, so every depth feature reads unmeasured.
    fn one_sided_book() -> FoldEvent {
        let level = Level::new(price(1_000), Shares::whole(100).unwrap());
        let state = DepthState::new(
            instant(0),
            instant(0),
            vec![level],
            vec![],
            OrderFlow::default(),
        )
        .unwrap();
        FoldEvent::Depth(DepthUpdate::new(
            symbol("AAA"),
            Dataset::new("XNAS.ITCH").unwrap(),
            state,
        ))
    }

    /// `walk` over `events` with no arm, writing `columns`.
    fn walked_writing(events: Vec<FoldEvent>, columns: &[Feature]) -> Result<Walked, WalkRefusal> {
        walk_tape_writing(&SessionTape::from_events(events).unwrap(), columns)
    }

    /// `walk` over `tape` with no arm, writing `columns`.
    fn walk_tape_writing(tape: &SessionTape, columns: &[Feature]) -> Result<Walked, WalkRefusal> {
        let trading = session();
        let design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        walk(
            &trading,
            tape,
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::Close,
                KnownAtSource::SipStamp,
            ),
            members(&trading, market_set(&["AAA"])),
            &ForwardHorizons::default(),
            RestingWindow::default(),
            &[],
            &design,
            &mut SampleWriter::new(columns, Vec::new()).unwrap(),
            &mut new_label_writer(),
            halts(),
        )
    }

    /// The depth features a walk tallied unmeasured.
    fn tallied_depth(walked: &Walked) -> BTreeSet<Feature> {
        walked
            .unmeasured()
            .counts()
            .keys()
            .map(|(feature, _)| *feature)
            .filter(|feature| !FeatureSet::WithoutDepth.holds(*feature))
            .collect()
    }

    #[test]
    fn test_only_a_walk_with_a_depth_stream_reads_and_writes_the_depth_features() {
        let without = walked_writing(chunked_events(), Feature::all()).unwrap();
        assert_eq!(without.reads(), 5);
        assert_eq!(tallied_depth(&without), BTreeSet::new());
        let depth_column = Feature::Depth(DepthFeature::ImbalanceTouch);
        assert_eq!(
            walked_writing(chunked_events(), &[Feature::QuoteImbalance, depth_column]),
            Err(WalkRefusal::DepthColumnWithoutDepth {
                column: "depth_imbalance_touch".into()
            })
        );
        let mut events = chunked_events();
        events.insert(2, one_sided_book());
        let with = walked_writing(events, FeatureSet::WithDepth.features()).unwrap();
        assert_eq!(with.reads(), 5);
        let every_depth: BTreeSet<Feature> = DepthFeature::all().map(Feature::Depth).collect();
        assert_eq!(every_depth.len(), 23);
        assert_eq!(tallied_depth(&with), every_depth);
        assert_eq!(
            with.unmeasured()
                .counts()
                .get(&(depth_column, Unmeasured::DepthOneSided)),
            Some(&NonZeroU64::new(5).unwrap())
        );
    }

    #[test]
    fn test_a_tape_given_a_depth_stream_with_no_books_reads_the_depth_features_unmeasured() {
        let trading = session();
        let no_books =
            DepthTape::of([], &trading, &members(&trading, market_set(&["AAA"]))).unwrap();
        let tape = SessionTape::from_events(chunked_events())
            .unwrap()
            .with_depth(no_books);
        assert_eq!(tape.features(), FeatureSet::WithDepth);
        let walked = walk_tape_writing(&tape, FeatureSet::WithDepth.features()).unwrap();
        let every_depth: BTreeSet<Feature> = DepthFeature::all().map(Feature::Depth).collect();
        assert_eq!(tallied_depth(&walked), every_depth);
        for feature in every_depth {
            assert_eq!(
                walked
                    .unmeasured()
                    .counts()
                    .get(&(feature, Unmeasured::NoDepthYet)),
                Some(&NonZeroU64::new(5).unwrap()),
                "{feature:?}"
            );
        }
        // A tape holding a book carries the stream it came from, so no tape holds one without it.
        let mut events = chunked_events();
        events.insert(2, one_sided_book());
        assert_eq!(
            SessionTape::from_events(events).unwrap().features(),
            FeatureSet::WithDepth
        );
        assert_eq!(
            SessionTape::from_events(chunked_events())
                .unwrap()
                .features(),
            FeatureSet::WithoutDepth
        );
    }

    #[test]
    fn test_a_book_still_pending_at_finish_reaches_the_reads_the_close_releases() {
        let trading = session();
        let members_one = || members(&trading, market_set(&["AAA"]));
        let level =
            |cents: i64, shares: u64| Level::new(price(cents), Shares::whole(shares).unwrap());
        // Known half a second after the quote, before the read it schedules one second after.
        let known_at = instant(0) + TimeDelta::milliseconds(500);
        let book = DepthState::new(
            known_at,
            known_at,
            vec![level(1_000, 3)],
            vec![level(1_002, 1)],
            OrderFlow::default(),
        )
        .unwrap();
        let mut writer = crate::laboratory::depth::write::DepthWriter::new().unwrap();
        writer.push(symbol("AAA"), book).unwrap();
        let file = bytes::Bytes::from(writer.finish().unwrap().0);
        let depth = DepthTape::of(
            [(Dataset::new("XNAS.ITCH").unwrap(), file)],
            &trading,
            &members_one(),
        )
        .unwrap();
        let design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let mut walk = Walk::open_with_depth(
            &trading,
            TapeContents::Complete,
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::Close,
                KnownAtSource::SipStamp,
            ),
            members_one(),
            &ForwardHorizons::default(),
            RestingWindow::default(),
            &[],
            &design,
            depth,
            halts(),
        )
        .unwrap();
        let mut sample = SampleWriter::new(FeatureSet::WithDepth.features(), Vec::new()).unwrap();
        let mut labels = new_label_writer();
        walk.step(
            &[
                sided_quote("AAA", 0, 1_000, 1_002, 100, 100),
                print("AAA", 0, 1_001, 100),
            ],
            &mut sample,
            &mut labels,
        )
        .unwrap();
        let walked = walk.finish(&mut sample, &mut labels).unwrap();
        assert_eq!(walked.reads(), 1);
        let touch = Feature::Depth(DepthFeature::ImbalanceTouch);
        assert_eq!(
            walked
                .unmeasured()
                .counts()
                .get(&(touch, Unmeasured::NoDepthYet)),
            None
        );
        // Nothing rests behind the touch, so this reads unmeasured only because the book arrived.
        assert_eq!(
            walked.unmeasured().counts().get(&(
                Feature::Depth(DepthFeature::ImbalanceBehindBandTen),
                Unmeasured::ZeroDenominator
            )),
            Some(&NonZeroU64::new(1).unwrap())
        );
    }

    #[test]
    fn test_a_book_reaching_a_walk_without_a_depth_stream_is_refused() {
        let trading = session();
        let design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let open = |depth: Option<DepthTape>| {
            let point_in_time = PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::Close,
                KnownAtSource::SipStamp,
            );
            let members = members(&trading, market_set(&["AAA"]));
            let (horizons, resting) = (ForwardHorizons::default(), RestingWindow::default());
            match depth {
                Some(depth) => Walk::open_with_depth(
                    &trading,
                    TapeContents::Complete,
                    point_in_time,
                    members,
                    &horizons,
                    resting,
                    &[],
                    &design,
                    depth,
                    halts(),
                ),
                None => Walk::open(
                    &trading,
                    TapeContents::Complete,
                    point_in_time,
                    members,
                    &horizons,
                    resting,
                    &[],
                    &design,
                    halts(),
                ),
            }
            .unwrap()
        };
        let mut sample = SampleWriter::new(Feature::all(), Vec::new()).unwrap();
        let mut labels = new_label_writer();
        assert_eq!(
            open(None).step(&[one_sided_book()], &mut sample, &mut labels),
            Err(WalkRefusal::BookWithoutDepth {
                known_at: instant(0)
            })
        );
        // A depth stream holding no book still reads the depth features, as unmeasured until a book arrives.
        let no_books =
            DepthTape::of([], &trading, &members(&trading, market_set(&["AAA"]))).unwrap();
        let mut walk = open(Some(no_books));
        let mut sample = SampleWriter::new(FeatureSet::WithDepth.features(), Vec::new()).unwrap();
        walk.step(&chunked_events(), &mut sample, &mut labels)
            .unwrap();
        let walked = walk.finish(&mut sample, &mut labels).unwrap();
        assert_eq!(
            walked.unmeasured().counts().get(&(
                Feature::Depth(DepthFeature::ImbalanceTouch),
                Unmeasured::NoDepthYet
            )),
            Some(&NonZeroU64::new(5).unwrap())
        );
    }

    #[test]
    fn test_a_walk_declared_complete_is_refused_at_finish_when_no_print_was_walked() {
        let trading = session();
        let design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let mut walk = Walk::open(
            &trading,
            TapeContents::Complete,
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::Close,
                KnownAtSource::SipStamp,
            ),
            members(&trading, market_set(&["AAA"])),
            &ForwardHorizons::default(),
            RestingWindow::default(),
            &[],
            &design,
            halts(),
        )
        .unwrap();
        let mut sample = SampleWriter::new(&[Feature::QuoteImbalance], Vec::new()).unwrap();
        let mut labels = new_label_writer();
        walk.step(
            &[
                quote("AAA", 0, 1_000, 1_002, 100),
                FoldEvent::Clock(trading.hours().1),
            ],
            &mut sample,
            &mut labels,
        )
        .unwrap();
        assert_eq!(
            walk.finish(&mut sample, &mut labels),
            Err(WalkRefusal::QuotesOnlyTape)
        );
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(64))]

        /// Walking the tape in chunks cut between any events, two at one instant included, gives the walk, sample
        /// and labels of one pass.
        #[test]
        fn property_a_walk_in_chunks_equals_one_pass(
            cuts in proptest::collection::vec(proptest::prelude::any::<bool>(), chunked_events().len() - 1)
        ) {
            let events = chunked_events();
            let mut chunks: Vec<&[FoldEvent]> = Vec::new();
            let mut start = 0;
            for (boundary, cut) in (1..events.len()).zip(cuts) {
                if cut {
                    chunks.push(&events[start..boundary]);
                    start = boundary;
                }
            }
            chunks.push(&events[start..]);
            let (walked, sample, labels) = walk_chunks(&chunks);
            let (whole_walked, whole_sample, whole_labels) = walk_chunks(&[&events]);
            proptest::prop_assert_eq!(walked, whole_walked);
            proptest::prop_assert_eq!(sample, whole_sample);
            proptest::prop_assert_eq!(labels, whole_labels);
        }
    }

    /// The sample tables' parallel walk writes, shard for shard, the bytes and tallies `walk` writes over the same tape
    /// and members, in shard order, each shard distinct; no workers asked still walks every shard.
    #[test]
    fn test_walk_tables_writes_what_walk_writes_for_each_shard() {
        use std::num::NonZeroUsize;

        use crate::common::laboratory::sample_table::{ShardPartition, TableDesign};
        use crate::laboratory::sample_table::walk_tables;
        let trading = session();
        let sample_design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let features = [Feature::QuoteImbalance];
        let design = |shards: usize| {
            TableDesign::new(
                None,
                point_in_time,
                ForwardHorizons::default(),
                sample_design,
                PanelClock::Unwritten,
                features.to_vec(),
                halts(),
                NonZeroUsize::new(shards).unwrap(),
                ShardPartition::AlphabeticalRanges,
                [("test", "seam".to_string())],
            )
        };
        // Each shard's one name picks how many of AAA's mid-session quotes its tape drops, so each walks its own reads.
        let index = |names: &[Symbol]| match names[0].as_str() {
            "AAA" => 0,
            "BBB" => 1,
            _ => 2,
        };
        let tape = |index: usize| {
            let mut events = chunked_events();
            for dropped in [6, 3].into_iter().skip(2 - index) {
                events.remove(dropped);
            }
            SessionTape::from_events(events).unwrap()
        };
        let shard =
            |names: &[Symbol]| (tape(index(names)), members(&trading, market_set(&["AAA"])));
        let direct: Vec<(Vec<u8>, Vec<u8>, u64)> = (0..3)
            .map(|index| {
                let mut sample = SampleWriter::new(&features, Vec::new()).unwrap();
                let mut labels = new_label_writer();
                walk(
                    &trading,
                    &tape(index),
                    point_in_time,
                    members(&trading, market_set(&["AAA"])),
                    &ForwardHorizons::default(),
                    RestingWindow::default(),
                    &[],
                    &sample_design,
                    &mut sample,
                    &mut labels,
                    halts(),
                )
                .unwrap();
                let (sample, rows) = sample.finish().unwrap();
                (sample, labels.finish().unwrap().horizons.0, rows)
            })
            .collect();
        let names = ["CCC", "AAA", "BBB"].map(symbol).to_vec();
        let tables = walk_tables(&design(3), &trading, names.clone(), 2, shard).unwrap();
        assert_eq!(
            (tables.digest(), tables.session()),
            (&design(3).digest(), trading.date())
        );
        assert_eq!(tables.shards().len(), 3);
        for (shard, (sample, horizons, rows)) in tables.shards().iter().zip(&direct) {
            assert_eq!(
                (
                    shard.sample(),
                    shard.horizons(),
                    shard.tallies().sample_rows()
                ),
                (&sample[..], &horizons[..], *rows)
            );
            assert!(shard.tallies().reads() > 0);
        }
        assert!(
            direct[0].0 != direct[1].0 && direct[1].0 != direct[2].0 && direct[0].0 != direct[2].0
        );
        assert_eq!(
            tables.sample_rows(),
            direct.iter().map(|(_, _, rows)| rows).sum::<u64>()
        );
        let unthreaded = walk_tables(&design(2), &trading, names[..2].to_vec(), 0, shard).unwrap();
        assert_eq!(unthreaded.shards().len(), 2);
    }

    /// Two traded names on a 30-second panel: AAA quoted from the open and at a panel instant, its ask withdrawn from
    /// 400 s to 500 s, BBB first quoted at 100 s and paused from 200 s to 260 s with its ask withdrawn in the pause, and
    /// prints so the tape is not quotes only.
    fn panel_events() -> Vec<FoldEvent> {
        let halt = |seconds, halt| {
            FoldEvent::Halt(crate::common::fold::event::HaltUpdate::new(
                symbol("BBB"),
                instant(seconds),
                halt,
            ))
        };
        vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            sided_quote("AAA", 0, 1_000, 1_002, 900, 100),
            print("AAA", 5, 1_000, 100),
            // Known at 30 s, so its scheduled read lands on the panel's first instant, where the next update is known.
            sided_quote("AAA", 30, 1_010, 1_012, 20, 180),
            sided_quote("AAA", 31, 1_010, 1_012, 180, 20),
            quote("SPY", 40, 50_010, 50_012, 100),
            sided_quote("BBB", 100, 2_000, 2_004, 300, 100),
            print("BBB", 110, 2_002, 100),
            quote("AAA", 150, 1_004, 1_006, 100),
            halt(200, Halt::Paused),
            // A halted name's quote one-sided, which the panel tallies as the halt rather than the missing touch.
            FoldEvent::Quote(
                QuoteUpdate::new(
                    symbol("BBB"),
                    instant(205),
                    instant(205),
                    QuoteSides::of(
                        Some(price(2_000)),
                        None,
                        Shares::whole(100).unwrap(),
                        Shares::whole(100).unwrap(),
                    ),
                )
                .unwrap(),
            ),
            halt(260, Halt::Resumed),
            sided_quote("BBB", 260, 2_010, 2_014, 100, 300),
            print("AAA", 300, 1_005, 100),
            // The ask withdrawn from 400 s to 500 s, so the three instants between have no touch to read.
            FoldEvent::Quote(
                QuoteUpdate::new(
                    symbol("AAA"),
                    instant(400),
                    instant(400),
                    QuoteSides::of(
                        Some(price(1_004)),
                        None,
                        Shares::whole(100).unwrap(),
                        Shares::whole(100).unwrap(),
                    ),
                )
                .unwrap(),
            ),
            quote("AAA", 500, 1_006, 1_008, 100),
            quote("AAA", 23_390, 1_020, 1_022, 100),
            FoldEvent::Clock(session().hours().1),
        ]
    }

    /// One shard's tables over `panel_events` under a design on `clock`, with a 30-second horizon.
    fn panel_tables(
        clock: crate::common::laboratory::panel::PanelClock,
        halts: HaltRule,
    ) -> crate::common::laboratory::sample_table::SessionTables {
        panel_tables_at(clock, halts, &[30])
    }

    /// One shard's tables over `panel_events` under `panel_design`.
    fn panel_tables_at(
        clock: crate::common::laboratory::panel::PanelClock,
        halts: HaltRule,
        seconds: &[u32],
    ) -> crate::common::laboratory::sample_table::SessionTables {
        use crate::laboratory::sample_table::walk_tables;

        let trading = session();
        let shard = |names: &[Symbol]| {
            let traded: Vec<&str> = names.iter().map(Symbol::as_str).collect();
            (
                SessionTape::from_events(panel_events()).unwrap(),
                members_of(&trading, &traded, market_set(&["AAA", "BBB"])),
            )
        };
        walk_tables(
            &panel_design(clock, halts, seconds),
            &trading,
            ["AAA", "BBB"].map(symbol).to_vec(),
            1,
            shard,
        )
        .unwrap()
    }

    /// A one-shard design on `clock` reading two features, labeled at each of `seconds` and the close.
    fn panel_design(
        clock: crate::common::laboratory::panel::PanelClock,
        halts: HaltRule,
        seconds: &[u32],
    ) -> crate::common::laboratory::sample_table::TableDesign {
        use std::num::NonZeroUsize;

        use crate::common::laboratory::sample_table::{ShardPartition, TableDesign};

        TableDesign::new(
            None,
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::After(NonZeroU32::new(30).unwrap()),
                KnownAtSource::SipStamp,
            ),
            ForwardHorizons::from_seconds(
                seconds
                    .iter()
                    .map(|seconds| NonZeroU32::new(*seconds).unwrap())
                    .collect(),
            ),
            SampleDesign::new(
                SampleSeed::new(3),
                SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
                InclusionRate::ALL,
            ),
            clock,
            vec![Feature::QuoteImbalance, Feature::MicropriceOffset],
            halts,
            NonZeroUsize::MIN,
            ShardPartition::AlphabeticalRanges,
            [("test", "panel".to_string())],
        )
    }

    /// A shard's panel rows and refusals, which a written panel must have tallied.
    fn panel_tallies(
        shard: &crate::common::laboratory::sample_table::ShardTables,
    ) -> (
        u64,
        Vec<(crate::common::laboratory::panel::PanelRefusal, u64)>,
    ) {
        use crate::common::laboratory::panel::PanelTallies;

        match shard.tallies().panel() {
            PanelTallies::Written { rows, refused } => (*rows, refused.clone()),
            PanelTallies::Unwritten => panic!("a written panel is tallied"),
        }
    }

    fn every(seconds: u32) -> crate::common::laboratory::panel::PanelClock {
        crate::common::laboratory::panel::PanelClock::Every {
            seconds: NonZeroU32::new(seconds).unwrap(),
        }
    }

    /// A Parquet file's rows read back, each as its `(ticker, at)` key and its values rendered exactly, floats by bits.
    fn parquet_rows(bytes: &[u8]) -> Vec<((String, i64), Vec<String>)> {
        use arrow_array::{
            Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampNanosecondArray,
            UInt32Array, UInt64Array,
        };
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let render = |column: &dyn Array, row: usize| -> String {
            let any = column.as_any();
            if column.is_null(row) {
                return "null".to_string();
            }
            if let Some(values) = any.downcast_ref::<StringArray>() {
                return values.value(row).to_string();
            }
            if let Some(values) = any.downcast_ref::<Float64Array>() {
                return format!("{:016x}", values.value(row).to_bits());
            }
            if let Some(values) = any.downcast_ref::<Int64Array>() {
                return values.value(row).to_string();
            }
            if let Some(values) = any.downcast_ref::<UInt64Array>() {
                return values.value(row).to_string();
            }
            if let Some(values) = any.downcast_ref::<UInt32Array>() {
                return values.value(row).to_string();
            }
            if let Some(values) = any.downcast_ref::<TimestampNanosecondArray>() {
                return values.value(row).to_string();
            }
            if let Some(values) = any.downcast_ref::<BooleanArray>() {
                return values.value(row).to_string();
            }
            panic!("no rendering for {:?}", column.data_type());
        };
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut rows = Vec::new();
        for batch in reader {
            let batch = batch.unwrap();
            for row in 0..batch.num_rows() {
                let values: Vec<String> = batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .map(|(field, column)| format!("{}={}", field.name(), render(column, row)))
                    .collect();
                let ticker = render(batch.column(0), row);
                let at = render(batch.column(3), row).parse().unwrap();
                rows.push(((ticker, at), values));
            }
        }
        rows
    }

    /// The SHA-256 of a Parquet file's schema, each field's name, type and nullability, then its rows as `parquet_rows`
    /// renders them in file order, so the writer's version stamp does not move it.
    fn row_digest(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};

        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let mut hasher = Sha256::new();
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes)).unwrap();
        for field in builder.schema().fields() {
            hasher.update(format!(
                "{}:{}:{}\u{1f}",
                field.name(),
                field.data_type(),
                field.is_nullable()
            ));
        }
        hasher.update("\u{1e}");
        for (_, values) in parquet_rows(bytes) {
            hasher.update(values.join("\u{1f}"));
            hasher.update("\u{1e}");
        }
        hasher
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    /// Writing the panel leaves the sampled reads and their labels byte for byte as they were, on a 30-second clock
    /// and on a one-second clock whose instants land on scheduled reads, so no quote-update read moves.
    #[test]
    fn test_writing_the_panel_leaves_every_sampled_row_unchanged() {
        use crate::common::laboratory::panel::{PanelClock, PanelTallies};
        use crate::common::laboratory::sample_table::ShardPanel;

        let unwritten = panel_tables(PanelClock::Unwritten, halts());
        let [alone] = unwritten.shards() else {
            panic!("one shard")
        };
        assert_eq!(alone.panel(), &ShardPanel::Unwritten);
        assert!(alone.tallies().sample_rows() > 0);
        for seconds in [30, 1] {
            let paneled = panel_tables(every(seconds), halts());
            let [shard] = paneled.shards() else {
                panic!("one shard")
            };
            assert!(matches!(shard.panel(), ShardPanel::Written { .. }));
            assert!(panel_tallies(shard).0 > 0);
            assert_eq!(
                (shard.sample(), shard.horizons()),
                (alone.sample(), alone.horizons()),
                "a {seconds}-second panel moved the sample"
            );
            assert_eq!(
                shard.tallies().clone().with_panel(PanelTallies::Unwritten),
                alone.tallies().clone()
            );
        }
    }

    /// Every traded member is read at each of the 779 instants of a 30-second clock or tallied by cause: AAA with no
    /// touch at 421 s, 451 s and 481 s, BBB unquoted before 100 s and paused through 241 s (tallied as halted though its
    /// quote is one-sided), both outside the entry window at the last instant, no row without a touch, and each row
    /// labeled once at each horizon.
    #[test]
    fn test_the_panel_reads_every_member_at_each_instant_or_tallies_why_not() {
        use crate::common::laboratory::panel::PanelRefusal;
        use crate::common::laboratory::sample_table::ShardPanel;

        let tables = panel_tables(every(30), halts());
        let [shard] = tables.shards() else {
            panic!("one shard")
        };
        let ShardPanel::Written { rows, horizons } = shard.panel() else {
            panic!("a panel is written")
        };
        let open = session().hours().0;
        let at = |multiple: i64| {
            (open + TimeDelta::seconds(30 * multiple + 1))
                .timestamp_nanos_opt()
                .unwrap()
        };
        let mut expected = BTreeSet::new();
        for multiple in 1..779 {
            if !(14..=16).contains(&multiple) {
                expected.insert(("AAA".to_string(), at(multiple)));
            }
            if multiple >= 4 && !(7..=8).contains(&multiple) {
                expected.insert(("BBB".to_string(), at(multiple)));
            }
        }
        let read = parquet_rows(rows);
        let keys: BTreeSet<(String, i64)> = read.iter().map(|(key, _)| key.clone()).collect();
        assert_eq!(keys.len(), read.len(), "a key repeats");
        assert_eq!(keys, expected);
        let (panel_rows, panel_refused) = panel_tallies(shard);
        assert_eq!(panel_rows, 1_548);
        assert_eq!(
            panel_refused,
            [
                (PanelRefusal::Unquoted, 3),
                (PanelRefusal::InvalidQuote, 3),
                (PanelRefusal::Halted, 2),
                (PanelRefusal::OutsideEntryWindow, 2),
            ]
        );
        let total: u64 = panel_rows + panel_refused.iter().map(|(_, count)| count).sum::<u64>();
        assert_eq!(total, 2 * 779);
        assert_eq!(read.len(), 1_548);
        assert_eq!(
            read.iter()
                .filter(|(_, values)| values.contains(&"screen_bid_ticks=null".to_string()))
                .count(),
            0
        );
        let labeled = parquet_rows(horizons);
        let horizon = |values: &[String]| {
            values
                .iter()
                .find_map(|value| value.strip_prefix("horizon="))
                .unwrap()
                .to_string()
        };
        let labeled_keys: BTreeSet<(String, i64, String)> = labeled
            .iter()
            .map(|((ticker, at), values)| (ticker.clone(), *at, horizon(values)))
            .collect();
        assert_eq!(labeled.len(), labeled_keys.len(), "a label repeats");
        let expected_labels: BTreeSet<(String, i64, String)> = expected
            .iter()
            .flat_map(|(ticker, at)| {
                ["seconds_30", "close"].map(|horizon| (ticker.clone(), *at, horizon.to_string()))
            })
            .collect();
        assert_eq!(labeled_keys, expected_labels);
        let first = read
            .iter()
            .find(|(key, _)| *key == ("AAA".to_string(), at(1)))
            .unwrap();
        // AAA's update known at 31 s is read at 31 s, as a scheduled read then is: imbalance (180 - 20) / 200.
        assert!(
            first
                .1
                .contains(&format!("quote_imbalance={:016x}", 0.8f64.to_bits()))
        );
    }

    /// Under a 60-second quote-gap rule a name with no firm quote or print for the gap is refused as silent, apart from
    /// a condition's halt: AAA 770 times (91 s, 121 s, 211 s to 271 s, 361 s to 481 s under its one-sided quote, and
    /// every instant from 571 s) and BBB 769 (181 s and every instant from 331 s), leaving AAA 8 rows and BBB 4.
    #[test]
    fn test_a_silent_member_is_refused_apart_from_a_halted_one() {
        use crate::common::fold::halt::HaltSpan;
        use crate::common::laboratory::panel::PanelRefusal;

        let tables = panel_tables(
            every(30),
            HaltRule::QuoteGap(HaltSpan::new(TimeDelta::seconds(60)).unwrap()),
        );
        let [shard] = tables.shards() else {
            panic!("one shard")
        };
        let (panel_rows, panel_refused) = panel_tallies(shard);
        assert_eq!(panel_rows, 12);
        assert_eq!(
            panel_refused,
            [
                (PanelRefusal::Unquoted, 3),
                (PanelRefusal::Halted, 2),
                (PanelRefusal::Silent, 1_539),
                (PanelRefusal::OutsideEntryWindow, 2),
            ]
        );
        assert_eq!(
            panel_rows + panel_refused.iter().map(|(_, count)| count).sum::<u64>(),
            2 * 779
        );
    }

    /// A Parquet file's batches rewritten by `edit`, under the schema the edit leaves.
    fn rewritten(
        bytes: &[u8],
        edit: impl Fn(arrow_array::RecordBatch) -> Vec<arrow_array::RecordBatch>,
    ) -> Vec<u8> {
        use parquet::arrow::ArrowWriter;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let batches: Vec<arrow_array::RecordBatch> =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                .unwrap()
                .build()
                .unwrap()
                .flat_map(|batch| edit(batch.unwrap()))
                .collect();
        let mut writer = ArrowWriter::try_new(Vec::new(), batches[0].schema(), None).unwrap();
        for batch in &batches {
            writer.write(batch).unwrap();
        }
        writer.into_inner().unwrap()
    }

    /// A Parquet file with its column `name` replaced by `replace`'s array, typed as the array is; `replace` reads
    /// each batch's column and the file row its first row is.
    fn recolumned(
        bytes: &[u8],
        name: &str,
        replace: impl Fn(&dyn arrow_array::Array, usize) -> arrow_array::ArrayRef,
    ) -> Vec<u8> {
        use std::cell::Cell;
        use std::sync::Arc;

        use arrow_schema::{Field, Schema};

        let offset = Cell::new(0);
        rewritten(bytes, |batch| {
            let schema = batch.schema();
            let place = schema.index_of(name).unwrap();
            let mut columns = batch.columns().to_vec();
            columns[place] = replace(columns[place].as_ref(), offset.get());
            offset.set(offset.get() + batch.num_rows());
            let mut fields: Vec<Field> = schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect();
            fields[place] = Field::new(name, columns[place].data_type().clone(), true);
            vec![arrow_array::RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()]
        })
    }

    /// A Parquet file whose rows `keep` refuses are dropped.
    fn filtered(bytes: &[u8], keep: impl Fn(&arrow_array::RecordBatch, usize) -> bool) -> Vec<u8> {
        rewritten(bytes, |batch| {
            let mask: arrow_array::BooleanArray = (0..batch.num_rows())
                .map(|row| Some(keep(&batch, row)))
                .collect();
            vec![arrow_select::filter::filter_record_batch(&batch, &mask).unwrap()]
        })
    }

    /// The reader refuses what the walk never writes, each refusal naming the shard, column or read: another design, a
    /// horizon the design never labels, no shards, an untallied or truncated panel, an unreadable file, a missing or
    /// mistyped column, a ticker that is no symbol, a quote numbered zero, a read labeled twice or not at all at a
    /// written horizon, a label for a read the panel lacks, a move not finite, an exit with no cause it names, a touch
    /// that is one-sided or crossed, a locked one reading, and a name read by two shards.
    #[test]
    fn test_the_panel_reader_refuses_what_the_walk_never_writes() {
        use std::sync::Arc;

        use arrow_array::{Array, Float64Array, Int64Array, StringArray, UInt64Array};
        use arrow_schema::DataType;

        use crate::common::cost::SignedBasisPointsRefusal;
        use crate::common::fold::timing::Horizon;
        use crate::common::laboratory::entry::TouchCrossed;
        use crate::common::laboratory::forward::ExitCauseKind;
        use crate::common::laboratory::panel::{PanelTallies, RepeatedName};
        use crate::common::laboratory::sample_table::{
            SessionTables, ShardPanel, ShardTables, WalkTallies,
        };
        use crate::common::market::Price;
        use crate::laboratory::column::ColumnRefusal;
        use crate::laboratory::panel::{PanelReadRefusal, TouchUnread, panel_instants};

        let design = panel_design(every(30), halts(), &[30]);
        let tables = panel_tables(every(30), halts());
        let shard = &tables.shards()[0];
        let ShardPanel::Written { rows, horizons } = shard.panel() else {
            panic!("the design writes a panel");
        };
        let shards = |panels: Vec<(Vec<u8>, Vec<u8>)>, tallies: &WalkTallies| {
            SessionTables::new(
                tables.digest().clone(),
                tables.session(),
                panels
                    .into_iter()
                    .map(|(rows, horizons)| {
                        ShardTables::new(
                            shard.sample().to_vec(),
                            shard.horizons().to_vec(),
                            ShardPanel::Written { rows, horizons },
                            tallies.clone(),
                        )
                    })
                    .collect(),
            )
        };
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let read = |panels| panel_instants(&shards(panels, shard.tallies()), &design, thirty);
        let at = |seconds: i64| DateTime::from_timestamp(seconds, 0).unwrap();
        let other = panel_design(every(30), halts(), &[60]);
        assert_eq!(
            panel_instants(&tables, &other, thirty),
            Err(PanelReadRefusal::Undesigned {
                expected: other.digest(),
                found: tables.digest().clone(),
            })
        );
        let minute = Horizon::After(NonZeroU32::new(60).unwrap());
        assert_eq!(
            panel_instants(&tables, &design, minute),
            Err(PanelReadRefusal::HorizonUnwritten {
                horizon: minute,
                written: vec![thirty, Horizon::Close],
            })
        );
        assert_eq!(
            panel_instants(&shards(vec![], shard.tallies()), &design, thirty),
            Err(PanelReadRefusal::NoShards)
        );
        let untallied = shard.tallies().clone().with_panel(PanelTallies::Unwritten);
        assert_eq!(
            panel_instants(
                &shards(vec![(rows.clone(), horizons.clone())], &untallied),
                &design,
                thirty
            ),
            Err(PanelReadRefusal::Untallied { shard: 0 })
        );
        assert_eq!(panel_tallies(shard).0, 1_548);
        let kept = std::sync::atomic::AtomicBool::new(false);
        let truncated = filtered(rows, |_, _| {
            kept.swap(true, std::sync::atomic::Ordering::Relaxed)
        });
        assert_eq!(
            read(vec![(truncated, horizons.clone())]),
            Err(PanelReadRefusal::Truncated {
                shard: 0,
                rows: 1_547,
                tallied: 1_548,
            })
        );
        assert_eq!(
            read(vec![(b"PAR1 not a file".to_vec(), horizons.clone())]),
            Err(PanelReadRefusal::Parquet {
                shard: 0,
                reason: "Parquet error: Invalid Parquet file. Corrupt footer".to_string(),
            })
        );
        let unfeatured = rewritten(rows, |batch| {
            let mut batch = batch;
            batch.remove_column(batch.num_columns() - 1);
            vec![batch]
        });
        assert_eq!(
            read(vec![(unfeatured, horizons.clone())]),
            Err(PanelReadRefusal::Column {
                shard: 0,
                cause: ColumnRefusal::Missing {
                    name: "microprice_offset".to_string()
                },
            })
        );
        let floated = recolumned(rows, "screen_bid_ticks", |column, _| {
            let ticks = column.as_any().downcast_ref::<Int64Array>().unwrap();
            Arc::new(Float64Array::from_iter(
                ticks.iter().map(|tick| tick.map(|tick| tick as f64)),
            ))
        });
        assert_eq!(
            read(vec![(floated, horizons.clone())]),
            Err(PanelReadRefusal::Column {
                shard: 0,
                cause: ColumnRefusal::Mistyped {
                    name: "screen_bid_ticks".to_string(),
                    expected: "integer ticks",
                    found: DataType::Float64,
                },
            })
        );
        let lowercase = recolumned(rows, "ticker", |column, _| {
            let tickers = column.as_any().downcast_ref::<StringArray>().unwrap();
            Arc::new(StringArray::from_iter(
                tickers.iter().map(|ticker| ticker.map(str::to_lowercase)),
            ))
        });
        assert_eq!(
            read(vec![(lowercase, horizons.clone())]),
            Err(PanelReadRefusal::Symbol {
                shard: 0,
                ticker: "aaa".to_string(),
            })
        );
        let unnumbered = recolumned(rows, "quote_number", |column, _| {
            Arc::new(UInt64Array::from(vec![0; column.len()]))
        });
        assert_eq!(
            read(vec![(unnumbered, horizons.clone())]),
            Err(PanelReadRefusal::Unnumbered {
                shard: 0,
                symbol: symbol("AAA"),
            })
        );
        let twice = rewritten(horizons, |batch| vec![batch.clone(), batch]);
        assert_eq!(
            read(vec![(rows.clone(), twice)]),
            Err(PanelReadRefusal::Relabeled {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
            })
        );
        let first = std::sync::atomic::AtomicBool::new(true);
        let dropped = filtered(horizons, |batch, row| {
            let horizon = batch
                .column_by_name("horizon")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row);
            !(horizon == "seconds_30" && first.swap(false, std::sync::atomic::Ordering::Relaxed))
        });
        assert_eq!(
            read(vec![(rows.clone(), dropped)]),
            Err(PanelReadRefusal::Unlabeled {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
            })
        );
        let strayed = std::sync::atomic::AtomicBool::new(false);
        let stray = rewritten(horizons, |batch| {
            if strayed.swap(true, std::sync::atomic::Ordering::Relaxed) {
                return vec![batch];
            }
            let horizon = batch
                .column_by_name("horizon")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .position(|horizon| horizon == Some("seconds_30"))
                .unwrap();
            let instants = batch.schema().index_of("at").unwrap();
            let mut columns = batch.slice(horizon, 1).columns().to_vec();
            let first = columns[instants]
                .as_any()
                .downcast_ref::<arrow_array::TimestampNanosecondArray>()
                .unwrap();
            columns[instants] = Arc::new(
                arrow_array::TimestampNanosecondArray::from_iter_values([
                    first.value(0) + 1_000_000_000
                ])
                .with_data_type(first.data_type().clone()),
            );
            let moved = arrow_array::RecordBatch::try_new(batch.schema(), columns).unwrap();
            vec![batch, moved]
        });
        assert_eq!(
            read(vec![(rows.clone(), stray)]),
            Err(PanelReadRefusal::Stray {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_832),
            })
        );
        for (name, unbounded) in [("raw", f64::INFINITY), ("net", f64::NEG_INFINITY)] {
            let rewritten = recolumned(horizons, name, |column, _| {
                let values = column.as_any().downcast_ref::<Float64Array>().unwrap();
                Arc::new(Float64Array::from_iter(
                    values.iter().map(|value| value.map(|_| unbounded)),
                ))
            });
            assert_eq!(
                read(vec![(rows.clone(), rewritten)]),
                Err(PanelReadRefusal::Unmoved {
                    shard: 0,
                    symbol: symbol("AAA"),
                    at: at(1_772_461_831),
                    cause: SignedBasisPointsRefusal { value: unbounded },
                }),
                "{name}"
            );
        }
        let caused = |cause: Option<&str>| {
            recolumned(horizons, "cause", |column, _| {
                Arc::new(StringArray::from_iter((0..column.len()).map(|_| cause)))
            })
        };
        assert_eq!(
            read(vec![(rows.clone(), caused(Some("halted")))]),
            Err(PanelReadRefusal::Uncaused {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
                written: Some("halted".to_string()),
            })
        );
        assert_eq!(
            read(vec![(rows.clone(), caused(None))]),
            Err(PanelReadRefusal::Uncaused {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
                written: None,
            })
        );
        // A spelling read back is the kind it names, for every name the panel labels.
        let halted = read(vec![(rows.clone(), caused(Some("halted_through_close")))]).unwrap();
        let causes: Vec<ExitCauseKind> = halted
            .instants()
            .iter()
            .flat_map(|instant| instant.names().iter().map(|name| name.cause()))
            .collect();
        assert_eq!(causes.len(), 1_548);
        assert!(
            causes
                .iter()
                .all(|cause| *cause == ExitCauseKind::HaltedThroughClose),
            "{causes:?}"
        );
        // A row with no raw move is refused when it carries a net, a cause or both.
        let nulled = |bytes: &[u8], name: &str| {
            recolumned(bytes, name, |column, _| {
                Arc::new(Float64Array::from_iter(
                    (0..column.len()).map(|_| None::<f64>),
                ))
            })
        };
        let unexited = nulled(horizons, "raw");
        let uncaused = recolumned(&unexited, "cause", |column, _| {
            Arc::new(StringArray::from_iter(
                (0..column.len()).map(|_| None::<&str>),
            ))
        });
        for horizons in [unexited.clone(), nulled(&unexited, "net"), uncaused] {
            assert_eq!(
                read(vec![(rows.clone(), horizons)]),
                Err(PanelReadRefusal::Unexited {
                    shard: 0,
                    symbol: symbol("AAA"),
                    at: at(1_772_461_831),
                })
            );
        }
        let asks = rows_column::<Int64Array>(rows, "screen_ask_ticks");
        let touched = |bid: &dyn Fn(i64) -> Option<i64>| {
            recolumned(rows, "screen_bid_ticks", |column, offset| {
                let bids = (0..column.len()).map(|row| bid(asks.value(offset + row)));
                Arc::new(bids.collect::<Int64Array>())
            })
        };
        assert!(read(vec![(touched(&Some), horizons.clone())]).is_ok());
        assert_eq!(
            read(vec![(touched(&|ask| Some(ask + 1)), horizons.clone())]),
            Err(PanelReadRefusal::Untouched {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
                cause: TouchUnread::Crossed {
                    cause: TouchCrossed {
                        bid: Price::from_ticks(10_120_001).unwrap(),
                        ask: Price::from_ticks(10_120_000).unwrap(),
                    },
                },
            })
        );
        assert_eq!(
            read(vec![(touched(&|_| None), horizons.clone())]),
            Err(PanelReadRefusal::Untouched {
                shard: 0,
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
                cause: TouchUnread::OneSided,
            })
        );
        assert_eq!(
            read(vec![
                (rows.clone(), horizons.clone()),
                (rows.clone(), horizons.clone())
            ]),
            Err(PanelReadRefusal::Repeated(RepeatedName {
                symbol: symbol("AAA"),
                at: at(1_772_461_831),
            }))
        );
    }

    /// The column `name` of a Parquet file, its batches concatenated.
    fn rows_column<A: arrow_array::Array + Clone + 'static>(bytes: &[u8], name: &str) -> A {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let batches: Vec<arrow_array::RecordBatch> =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                .unwrap()
                .build()
                .unwrap()
                .map(Result::unwrap)
                .collect();
        arrow_select::concat::concat_batches(&batches[0].schema(), &batches)
            .unwrap()
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<A>()
            .unwrap()
            .clone()
    }

    /// The panel reads back as the cross-section at each instant: every written row is a labeled name at its instant,
    /// carrying its touch, features and the 30-second label's moves exactly as written, nulls included, or counted as
    /// exiting past the last read, as the last rows do at two minutes; a design with no panel is refused.
    #[test]
    fn test_the_panel_reads_back_as_instants_joined_to_their_labels() {
        use std::sync::Arc;

        use arrow_array::{Array, Float64Array, StringArray};

        use crate::common::fold::timing::Horizon;
        use crate::common::laboratory::forward::IndexUnquoted;
        use crate::common::laboratory::panel::PanelClock;
        use crate::common::laboratory::sample_table::{SessionTables, ShardPanel, ShardTables};
        use crate::laboratory::panel::{PanelReadRefusal, panel_instants};

        let design = panel_design(every(30), halts(), &[30]);
        let tables = panel_tables(every(30), halts());
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let shard = &tables.shards()[0];
        let ShardPanel::Written { rows, horizons } = shard.panel() else {
            panic!("the design writes a panel");
        };
        // The first row's first feature and the first 30-second label's net rewritten null, so the read must see both.
        let rows = recolumned(rows, "quote_imbalance", |column, offset| {
            let values = column.as_any().downcast_ref::<Float64Array>().unwrap();
            Arc::new(Float64Array::from_iter(
                values
                    .iter()
                    .enumerate()
                    .map(|(row, value)| value.filter(|_| offset + row != 0)),
            ))
        });
        let thirties = rows_column::<StringArray>(horizons, "horizon");
        let first_thirty = (0..thirties.len())
            .find(|row| thirties.value(*row) == "seconds_30")
            .unwrap();
        let horizons = recolumned(horizons, "net", |column, offset| {
            let values = column.as_any().downcast_ref::<Float64Array>().unwrap();
            Arc::new(Float64Array::from_iter(values.iter().enumerate().map(
                |(row, value)| value.filter(|_| offset + row != first_thirty),
            )))
        });
        let tables = SessionTables::new(
            tables.digest().clone(),
            tables.session(),
            vec![ShardTables::new(
                shard.sample().to_vec(),
                shard.horizons().to_vec(),
                ShardPanel::Written {
                    rows: rows.clone(),
                    horizons: horizons.clone(),
                },
                shard.tallies().clone(),
            )],
        );
        let read = panel_instants(&tables, &design, thirty).unwrap();
        assert_eq!(read.horizon(), thirty);
        assert_eq!(
            read.features(),
            [Feature::QuoteImbalance, Feature::MicropriceOffset]
        );
        let written = parquet_rows(&rows);
        let labels: BTreeMap<(String, i64), Vec<String>> = parquet_rows(&horizons)
            .into_iter()
            .filter(|(_, values)| values.contains(&"horizon=seconds_30".to_string()))
            .collect();
        let value = |values: &[String], name: &str| -> String {
            values
                .iter()
                .find_map(|value| value.strip_prefix(&format!("{name}=")))
                .unwrap()
                .to_string()
        };
        let bits = |value: f64| format!("{:016x}", value.to_bits());
        let mut read_keys = BTreeSet::new();
        let (mut unquoted, mut unfeatured) = (0, 0);
        let mut causes: BTreeMap<String, u64> = BTreeMap::new();
        for instant in read.instants() {
            let symbols: Vec<&Symbol> = instant.names().iter().map(|name| name.symbol()).collect();
            assert!(
                symbols.windows(2).all(|pair| pair[0] < pair[1]),
                "{symbols:?}"
            );
            for name in instant.names() {
                let key = (
                    name.symbol().as_str().to_string(),
                    instant.at().timestamp_nanos_opt().unwrap(),
                );
                let row = &written
                    .iter()
                    .find(|(written, _)| *written == key)
                    .unwrap()
                    .1;
                let label = &labels[&key];
                assert_eq!(
                    value(row, "screen_bid_ticks"),
                    name.touch().bid().ticks().to_string()
                );
                assert_eq!(
                    value(row, "screen_ask_ticks"),
                    name.touch().ask().ticks().to_string()
                );
                let features: Vec<String> = name
                    .features()
                    .iter()
                    .map(|feature| feature.map_or("null".to_string(), bits))
                    .collect();
                assert_eq!(
                    features,
                    read.features()
                        .iter()
                        .map(|feature| value(row, &feature.column()))
                        .collect::<Vec<_>>()
                );
                assert_eq!(value(label, "raw"), bits(name.raw().value()));
                assert_eq!(
                    value(label, "net"),
                    name.net()
                        .map_or("null".to_string(), |net| bits(net.value()))
                );
                assert_eq!(value(label, "cause"), name.cause().to_string());
                unquoted += u64::from(name.net() == Err(IndexUnquoted));
                unfeatured += u64::from(name.features()[0].is_none());
                *causes.entry(name.cause().to_string()).or_default() += 1;
                assert!(read_keys.insert(key), "a read repeats");
            }
        }
        // Every panel row is labeled at 30 seconds, as the reads test pins, and the two rewritten nulls read back.
        assert_eq!(
            (read_keys.len(), read.past_last_read(), unquoted, unfeatured),
            (1_548, 0, 1, 1)
        );
        assert_eq!(written.len(), 1_548);
        // The one read whose 30 s probe falls in the pause from 200 s to 260 s exits after it.
        assert_eq!(
            causes,
            BTreeMap::from([
                ("after_halt".to_string(), 1),
                ("horizon".to_string(), 1_547)
            ])
        );
        // At two minutes the rows read at 23,281 s, 23,311 s and 23,341 s exit past the last read at 23,399 s.
        let long = panel_tables_at(every(30), halts(), &[30, 120]);
        let ShardPanel::Written { horizons, .. } = long.shards()[0].panel() else {
            panic!("the design writes a panel");
        };
        let unexited = parquet_rows(horizons)
            .into_iter()
            .filter(|(_, values)| {
                values.contains(&"horizon=2".to_string())
                    && values.contains(&"raw=null".to_string())
            })
            .count();
        let two_minutes = panel_instants(
            &long,
            &panel_design(every(30), halts(), &[30, 120]),
            Horizon::After(NonZeroU32::new(120).unwrap()),
        )
        .unwrap();
        let labeled: usize = two_minutes
            .instants()
            .iter()
            .map(|instant| instant.names().len())
            .sum();
        assert_eq!((labeled, two_minutes.past_last_read()), (1_542, 6));
        assert_eq!(unexited, 6);
        let unwritten = panel_design(PanelClock::Unwritten, halts(), &[30]);
        assert_eq!(
            panel_instants(
                &panel_tables(PanelClock::Unwritten, halts()),
                &unwritten,
                thirty
            ),
            Err(PanelReadRefusal::Unwritten { shard: 0 })
        );
    }

    /// A clock at the last read with an instant of a one-second panel on it reads that instant before the panel's
    /// labeler sees the clock and closes, so the walk finishes and writes the row there rather than refusing it.
    #[test]
    fn test_a_clock_on_a_panel_instant_reads_the_instant_before_the_close() {
        use crate::common::laboratory::panel::PanelClock;
        use crate::laboratory::walk::write::PanelWriter;

        let trading = session();
        let close = trading.hours().1;
        let last = close - TimeDelta::seconds(1);
        let tape = SessionTape::from_events(vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            quote("AAA", 0, 1_000, 1_002, 100),
            print("AAA", 5, 1_000, 100),
            FoldEvent::Clock(last),
            FoldEvent::Clock(close),
        ])
        .unwrap();
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(0),
            EntryWindow::new(0, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let sample_design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let mut sample = SampleWriter::new(&[], Vec::new()).unwrap();
        let mut labels = new_label_writer();
        let mut walk = Walk::of_tape(
            &trading,
            &tape,
            point_in_time,
            members_of(&trading, &["AAA"], market_set(&["AAA"])),
            &ForwardHorizons::default(),
            RestingWindow::default(),
            &[],
            &sample_design,
            halts(),
        )
        .unwrap()
        .paneled(
            PanelClock::Every {
                seconds: NonZeroU32::MIN,
            },
            PanelWriter::new(&[], Vec::new()).unwrap(),
            new_label_writer(),
        );
        walk.step(tape.events(), &mut sample, &mut labels).unwrap();
        let (_, panel) = walk.finish_paneled(&mut sample, &mut labels).unwrap();
        let rows = parquet_rows(&panel.rows.0);
        assert_eq!(
            rows.last().map(|(key, _)| key.clone()),
            Some(("AAA".to_string(), 1_772_485_199_000_000_000))
        );
    }

    /// The rows a fixed design writes are pinned, so a change to any of them without a raised `WALK_OUTPUT_VERSION`
    /// fails here; the version itself is pinned beside them.
    #[test]
    fn test_the_walk_output_is_pinned_to_its_version() {
        use crate::common::laboratory::sample_table::{ShardPanel, WALK_OUTPUT_VERSION};

        assert_eq!(serde_json::to_string(&WALK_OUTPUT_VERSION).unwrap(), "3");
        let tables = panel_tables(every(30), halts());
        let [shard] = tables.shards() else {
            panic!("one shard")
        };
        let ShardPanel::Written { rows, horizons } = shard.panel() else {
            panic!("a panel is written")
        };
        assert_eq!(
            [
                row_digest(shard.sample()),
                row_digest(shard.horizons()),
                row_digest(rows),
                row_digest(horizons),
            ],
            [
                "c941e8d129cbaecc45841d3ecf86852bae8542a110ec0d79c4d92f457d1a83dd",
                "a59aff00bdf6ebce06fedf479951730184d09b55f2379e93b66e1e78d3092e4a",
                "1544941ee8296609d000b3844635cfd08da7af1ecfe7a6273bc23ee3d97e16cc",
                "2e0258d123c97ab41363e1c0d807ca6492534564d0ebca02e9a8f4d33260dfb6",
            ]
        );
    }
}
