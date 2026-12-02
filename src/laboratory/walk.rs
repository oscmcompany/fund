//! The replay interpreter: walks one session's tape through the event fold and labeler, scores each arm inline at every
//! read without ever seeing a forward value, writes the stratified sample and its labels, and collects each arm's trades.

pub mod write;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use chrono::{DateTime, TimeDelta, Utc};

use self::write::{LabelWriter, SampleWriter, WriteRefusal};
use crate::common::book::Side;
use crate::common::cost::model::{AdmissionRefusal, CostModel};
use crate::common::cost::{FillBound, PerShare};
use crate::common::fold::event::EventNumber;
use crate::common::fold::read::{Feature, Read, Unmeasured};
use crate::common::fold::timing::{PointInTime, last_read};
use crate::common::fold::{EventFold, FoldRefusal};
use crate::common::laboratory::admission::{ExpectRefusal, Threshold, Thresholds, expect};
use crate::common::laboratory::entry::{
    Entry, EntryRefusal, EventRow, ExitUnread, RestingLabels, UnknownCause, displayed, enter,
    trailing_spread,
};
use crate::common::laboratory::experiment::Name;
use crate::common::laboratory::forward::{
    AtHorizon, EventRowRefusal, Forward, Horizon, HorizonLabel, Labeled, Labeler, TrackRefusal,
    event_row,
};
use crate::common::laboratory::sample::{SampleDesign, Stratum, included};
use crate::common::laboratory::trades::{Trade, TradeShape};
use crate::common::learning::boosting::ensemble::{Booster, WidthError};
use crate::common::learning::component::{Component, Diagnostics};
use crate::common::learning::execution::{
    ExecutionPair, ExecutionRefusal, OrderInputs, OrderInputsRefusal, order_inputs,
};
use crate::common::learning::matrix::Matrix;
use crate::common::learning::registry::{Inputs, InputsRefusal};
use crate::common::learning::ridge::Ridge;
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{DollarVolume, Price, Shares, Symbol};
use crate::common::order::DecisionQuote;
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingSession;
use crate::laboratory::compare::TradeSet;
use crate::laboratory::tape::SessionTape;

/// A fitted model read inline on one read's feature vector, dispatched statically over the closed model set.
#[derive(Debug, Clone, PartialEq)]
pub enum Scorer {
    Ridge(Ridge),
    Booster(Booster),
}

impl Scorer {
    pub fn width(&self) -> usize {
        match self {
            Self::Ridge(ridge) => ridge.coefficients().len(),
            Self::Booster(booster) => booster.width(),
        }
    }

    /// Scores one row of inputs; a ridge model returns `NaN` when any input is `NaN`, while a booster branches on it.
    pub fn score_row(&self, row: &[f64]) -> Result<f64, WidthError> {
        let Some(width) = NonZeroUsize::new(row.len()) else {
            return Err(WidthError {
                expected: self.width(),
                actual: 0,
            });
        };
        let matrix = Matrix::new(row, width).expect("one row of its own length is rectangular");
        let predictions = match self {
            Self::Ridge(ridge) => ridge.predict(&matrix)?,
            Self::Booster(booster) => booster.predict(&matrix)?,
        };
        Ok(predictions[0].get())
    }
}

/// Why a forecast model could not be assembled.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum ModelRefusal {
    #[error(transparent)]
    Width(#[from] WidthError),
    #[error("a calibration slope must be finite and non-negative, got {slope}")]
    InvalidSlope { slope: f64 },
}

/// A fitted `Scorer` bound to the `Feature` order it expects and its calibration slope, predicting returns in basis
/// points.
#[derive(Debug, Clone, PartialEq)]
pub struct ForecastModel {
    scorer: Scorer,
    inputs: Vec<Feature>,
    calibration_slope: f64,
}

impl ForecastModel {
    pub fn new(
        scorer: Scorer,
        inputs: Vec<Feature>,
        calibration_slope: f64,
    ) -> Result<Self, ModelRefusal> {
        if inputs.len() != scorer.width() {
            return Err(ModelRefusal::Width(WidthError {
                expected: scorer.width(),
                actual: inputs.len(),
            }));
        }
        if !calibration_slope.is_finite() || calibration_slope < 0.0 {
            return Err(ModelRefusal::InvalidSlope {
                slope: calibration_slope,
            });
        }
        Ok(Self {
            scorer,
            inputs,
            calibration_slope,
        })
    }

    pub fn uncalibrated(scorer: Scorer, inputs: Vec<Feature>) -> Result<Self, ModelRefusal> {
        Self::new(scorer, inputs, 1.0)
    }

    /// Calibrated basis-points forecast for `read`, or `None` when the raw score is missing or non-finite.
    fn score(&self, read: &Read, buffer: &mut Vec<f64>) -> Option<f64> {
        buffer.clear();
        buffer.extend(
            self.inputs
                .iter()
                .map(|feature| read.features().get(*feature).unwrap_or(f64::NAN)),
        );
        let raw = self
            .scorer
            .score_row(buffer)
            .expect("input width is checked at construction");
        let calibrated = raw * self.calibration_slope;
        calibrated.is_finite().then_some(calibrated)
    }
}

/// Why an execution-pair entry rule could not be assembled.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EntryRuleRefusal {
    #[error(transparent)]
    Inputs(#[from] InputsRefusal),
    #[error(transparent)]
    OrderInputs(#[from] OrderInputsRefusal),
    #[error(transparent)]
    Width(#[from] WidthError),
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
    /// Chooses between crossing and resting under `bound` by scoring `pair` inline on `inputs` at each admitted read.
    pub fn choose(
        pair: ExecutionPair,
        inputs: Vec<Feature>,
        bound: FillBound,
    ) -> Result<Self, EntryRuleRefusal> {
        let names = Inputs::try_from(
            inputs
                .iter()
                .map(|feature| feature.column())
                .collect::<Vec<_>>(),
        )?;
        let order_inputs = order_inputs(&names)?;
        let actual = order_inputs.inputs().names().len();
        if actual != pair.width() {
            return Err(EntryRuleRefusal::Width(WidthError {
                expected: pair.width(),
                actual,
            }));
        }
        Ok(Self::Choose(Box::new(ExecutionChoice {
            pair,
            inputs,
            order_inputs,
            bound,
        })))
    }

    fn needs_resting(&self) -> bool {
        match self {
            Self::Cross => false,
            Self::Rest(_) | Self::Choose(_) => true,
        }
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

/// Whether each trade's share ask is capped at the touch's displayed depth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepthCap {
    Uncapped,
    Displayed,
}

/// How an arm sizes each admitted trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sizing {
    notional: DollarVolume,
    cap: DepthCap,
}

/// Why a sizing rule was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a trade sizing rule needs positive notional")]
pub struct ZeroNotional;

impl Sizing {
    pub fn new(notional: DollarVolume, cap: DepthCap) -> Result<Self, ZeroNotional> {
        match notional.units() > 0 {
            true => Ok(Self { notional, cap }),
            false => Err(ZeroNotional),
        }
    }

    pub fn notional(self) -> DollarVolume {
        self.notional
    }

    pub fn cap(self) -> DepthCap {
        self.cap
    }

    /// Share count for `side` at `entry_price` against `touch`, or `None` when capped or rounded down to zero shares.
    fn shares(self, touch: &StandingQuote, side: Side, entry_price: Price) -> Option<Shares> {
        // `DollarVolume` stores `price.ticks() * shares.units()`, so dividing by ticks yields exact share units.
        let units = self.notional.units() / u128::from(entry_price.ticks_unsigned());
        let raw = u64::try_from(units).ok().map(Shares::from_units)?;
        let sized = match self.cap {
            DepthCap::Uncapped => raw,
            DepthCap::Displayed => {
                let limit = displayed(touch, side);
                match raw.units() <= limit.units() {
                    true => raw,
                    false => limit,
                }
            }
        };
        (!sized.is_zero()).then_some(sized)
    }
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
    sizing: Sizing,
}

impl WalkArm {
    pub fn new(
        name: Name,
        model: ForecastModel,
        cost: CostModel,
        thresholds: Thresholds,
        horizon: Horizon,
        entry: EntryRule,
        sizing: Sizing,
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
    EventRowRefused,
    ZeroShares,
    TradeShape,
}

/// Why walking a session failed whole.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum WalkRefusal {
    #[error("two arms share the name `{}`", .name.as_str())]
    DuplicateArm { name: Name },
    #[error("arm `{}` asks for horizon {horizon:?}, which the labeler does not track", .arm.as_str())]
    UntrackedHorizon { arm: Name, horizon: Horizon },
    #[error("the fold refused an event: {0}")]
    Fold(#[from] FoldRefusal),
    #[error("the labeler refused a read: {0}")]
    Track(#[from] TrackRefusal),
    #[error("the sample or label writer failed: {0}")]
    Write(#[from] WriteRefusal),
}

/// A session's walked trades, read count and tallies, carrying the `PointInTime` it ran under.
#[derive(Debug, Clone, PartialEq)]
pub struct Walked {
    point_in_time: PointInTime,
    trades: BTreeMap<(Name, Threshold), Vec<Trade>>,
    reads: u64,
    strata: BTreeMap<Stratum, u64>,
    unmeasured: BTreeMap<(Feature, Unmeasured), u64>,
    refused: BTreeMap<(Name, WalkDecisionRefusal), u64>,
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

    pub fn strata(&self) -> &BTreeMap<Stratum, u64> {
        &self.strata
    }

    pub fn unmeasured(&self) -> &BTreeMap<(Feature, Unmeasured), u64> {
        &self.unmeasured
    }

    pub fn refused(&self) -> &BTreeMap<(Name, WalkDecisionRefusal), u64> {
        &self.refused
    }
}

type ReadKey = (Symbol, EventNumber, DateTime<Utc>);

struct PendingDecision {
    arm_index: usize,
    thresholds: Vec<Threshold>,
    side: Side,
    entry: Entry,
    horizon_label: Option<Forward<AtHorizon>>,
    resting_label: Option<Forward<Result<RestingLabels, UnknownCause>>>,
    resolved: bool,
}

struct PendingRead {
    read: Read,
    decisions: Vec<PendingDecision>,
}

fn forecast_per_share(basis_points: f64, touch: &StandingQuote) -> Option<PerShare> {
    let doubled_mid = touch.bid().ticks() + touch.ask().ticks();
    let millionths = (basis_points * doubled_mid as f64 / 20_000.0).round();
    if !millionths.is_finite() || millionths <= i64::MIN as f64 || millionths >= i64::MAX as f64 {
        return None;
    }
    PerShare::from_millionths(millionths as i64).ok()
}

fn read_touch(read: &Read) -> Option<StandingQuote> {
    match read.touch() {
        DecisionQuote::Quoted(last) => Some(
            StandingQuote::new(
                last.quoted_at(),
                last.bid(),
                last.ask(),
                last.bid_size(),
                last.ask_size(),
            )
            .expect("a last quote is uncrossed"),
        ),
        DecisionQuote::OneSided { .. }
        | DecisionQuote::Crossed { .. }
        | DecisionQuote::Unquoted { .. } => None,
    }
}

fn read_trailing_spread(read: &Read, touch: &StandingQuote) -> Option<Spread> {
    let doubled_mid = touch.bid().ticks() + touch.ask().ticks();
    read.features()
        .get(Feature::ScreenTrailingSpread)
        .ok()
        .and_then(|basis_points| trailing_spread(basis_points, doubled_mid))
}

fn exit_instant(read_at: DateTime<Utc>, horizon: Horizon, close: DateTime<Utc>) -> DateTime<Utc> {
    match horizon {
        Horizon::After(seconds) => read_at + TimeDelta::seconds(i64::from(seconds.get())),
        Horizon::Close => last_read(close),
    }
}

/// Mutable state threaded through one session walk's read and label callbacks.
struct WalkState<'a> {
    date: SessionDate,
    close: DateTime<Utc>,
    arms: &'a [WalkArm],
    design: &'a SampleDesign,
    trades: BTreeMap<(Name, Threshold), Vec<Trade>>,
    reads: u64,
    strata: BTreeMap<Stratum, u64>,
    unmeasured: BTreeMap<(Feature, Unmeasured), u64>,
    refused: BTreeMap<(Name, WalkDecisionRefusal), u64>,
    sampled_keys: BTreeSet<ReadKey>,
    pending: BTreeMap<ReadKey, PendingRead>,
    score_buffer: Vec<f64>,
    order_row_buffer: Vec<f64>,
    order_buffer: Vec<f64>,
}

impl<'a> WalkState<'a> {
    fn tally_refusal(&mut self, arm: &Name, cause: WalkDecisionRefusal) {
        *self.refused.entry((arm.clone(), cause)).or_insert(0) += 1;
    }

    fn on_read(
        &mut self,
        read: Read,
        labeler: &mut Labeler,
        sample: &mut SampleWriter,
    ) -> Result<(), WalkRefusal> {
        self.reads += 1;
        for (feature, value) in read.features().iter() {
            match value {
                Ok(_) => {}
                Err(cause) => *self.unmeasured.entry((feature, cause)).or_insert(0) += 1,
            }
        }
        let key: ReadKey = (read.symbol().clone(), read.quote(), read.at());
        let is_sampled = match included(self.design, self.date, &read) {
            Some(inclusion) => {
                *self.strata.entry(inclusion.stratum()).or_insert(0) += 1;
                sample.push(self.date, &read, inclusion)?;
                self.sampled_keys.insert(key.clone());
                true
            }
            None => false,
        };
        let mut decisions = Vec::new();
        for (arm_index, arm) in self.arms.iter().enumerate() {
            let Some(touch) = read_touch(&read) else {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::Untouched);
                continue;
            };
            let Some(trailing) = read_trailing_spread(&read, &touch) else {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::UnmeasuredTrailingSpread);
                continue;
            };
            let Some(basis_points) = arm.model.score(&read, &mut self.score_buffer) else {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::Unscored);
                continue;
            };
            let Some(forecast) = forecast_per_share(basis_points, &touch) else {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::ForecastOutOfRange);
                continue;
            };
            let expected = match expect(&arm.cost, read.symbol(), &touch, trailing, forecast) {
                Ok(expected) => expected,
                Err(ExpectRefusal::Flat { .. }) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::ExpectFlat);
                    continue;
                }
                Err(ExpectRefusal::Pricing(_)) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::ExpectPricing);
                    continue;
                }
                Err(ExpectRefusal::OutOfRange(_)) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::ExpectOutOfRange);
                    continue;
                }
            };
            match expected.admit() {
                Ok(_) => {}
                Err(AdmissionRefusal::InsideFloor { .. }) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::BelowCostFloor);
                    continue;
                }
                Err(AdmissionRefusal::OutOfRange(_)) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::AdmissionOutOfRange);
                    continue;
                }
            }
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
        let needs_tracking = is_sampled || !decisions.is_empty();
        if !decisions.is_empty() {
            self.pending.insert(
                key,
                PendingRead {
                    read: read.clone(),
                    decisions,
                },
            );
        }
        if needs_tracking {
            labeler.track(&read)?;
        }
        Ok(())
    }

    fn on_labeled(
        &mut self,
        labeled: Labeled,
        labels: &mut LabelWriter,
    ) -> Result<(), WalkRefusal> {
        let key: ReadKey = match &labeled {
            Labeled::Horizon(forward) => (forward.symbol().clone(), forward.quote(), forward.at()),
            Labeled::Resting(forward) => (forward.symbol().clone(), forward.quote(), forward.at()),
        };
        if self.sampled_keys.contains(&key) {
            labels.push(self.date, &labeled)?;
            match &labeled {
                Labeled::Horizon(forward) if forward.label().horizon() == Horizon::Close => {
                    self.sampled_keys.remove(&key);
                }
                Labeled::Horizon(_) | Labeled::Resting(_) => {}
            }
        }
        let mut pending_entry = match self.pending.remove(&key) {
            Some(entry) => entry,
            None => return Ok(()),
        };
        for decision in &mut pending_entry.decisions {
            if decision.resolved {
                continue;
            }
            let arm = &self.arms[decision.arm_index];
            match &labeled {
                Labeled::Horizon(forward) if forward.label().horizon() == arm.horizon => {
                    decision.horizon_label = Some(forward.clone());
                }
                Labeled::Resting(forward) if arm.entry.needs_resting() => {
                    decision.resting_label = Some(forward.clone());
                }
                Labeled::Horizon(_) | Labeled::Resting(_) => {}
            }
            let ready = match arm.entry.needs_resting() {
                true => decision.horizon_label.is_some() && decision.resting_label.is_some(),
                false => decision.horizon_label.is_some(),
            };
            if !ready {
                continue;
            }
            decision.resolved = true;
            let horizon_forward = decision
                .horizon_label
                .as_ref()
                .expect("ready requires horizon label");
            let exit_label: HorizonLabel = match horizon_forward.label().label() {
                Ok(label) => label,
                Err(ExitUnread::PastLastRead) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::ExitUnread);
                    continue;
                }
            };
            let entered = match &decision.resting_label {
                Some(resting_forward) => {
                    let row = match event_row(&pending_entry.read, horizon_forward, resting_forward)
                    {
                        Ok(row) => row,
                        Err(
                            EventRowRefusal::OtherRead { .. }
                            | EventRowRefusal::Untouched { .. }
                            | EventRowRefusal::TouchDiffers { .. }
                            | EventRowRefusal::TrailingSpread { .. }
                            | EventRowRefusal::TouchAfterArrival(_),
                        ) => {
                            self.tally_refusal(&arm.name, WalkDecisionRefusal::EventRowRefused);
                            continue;
                        }
                    };
                    match enter(&row, decision.side, decision.entry) {
                        Ok(entered) => entered,
                        Err(EntryRefusal::RestingUnknown { .. }) => {
                            self.tally_refusal(&arm.name, WalkDecisionRefusal::RestingUnknown);
                            continue;
                        }
                    }
                }
                None => {
                    let touch = horizon_forward.touch();
                    let row = EventRow::new(
                        pending_entry.read.symbol().clone(),
                        pending_entry.read.at(),
                        touch.clone(),
                        read_trailing_spread(&pending_entry.read, touch)
                            .expect("trailing spread was checked before scheduling"),
                        Ok(exit_label.exit()),
                        Err(UnknownCause::WindowPastLastRead),
                    )
                    .expect("a folded touch precedes its read");
                    enter(&row, decision.side, Entry::Cross)
                        .expect("crossing never fails on unknown resting labels")
                }
            };
            let touch = horizon_forward.touch();
            let Some(shares) = arm.sizing.shares(touch, decision.side, entered.price()) else {
                self.tally_refusal(&arm.name, WalkDecisionRefusal::ZeroShares);
                continue;
            };
            let exit_price = match decision.side {
                Side::Buy => exit_label.exit().bid(),
                Side::Sell => exit_label.exit().ask(),
            };
            let exited_at = exit_instant(pending_entry.read.at(), arm.horizon, self.close);
            let trade = match Trade::new(
                pending_entry.read.symbol().clone(),
                decision.side,
                shares,
                pending_entry.read.at(),
                entered,
                exited_at,
                exit_price,
            ) {
                Ok(trade) => trade,
                Err(
                    TradeShape::NothingTraded
                    | TradeShape::ExitNotAfterEntry { .. }
                    | TradeShape::AcrossSessions { .. },
                ) => {
                    self.tally_refusal(&arm.name, WalkDecisionRefusal::TradeShape);
                    continue;
                }
            };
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

/// Walks `tape` through `fold` and `labeler`, scoring every arm inline at each read, writing sampled reads and their
/// labels, and collecting the trades admitted at each threshold.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one distinct input or sink of a single session walk"
)]
pub fn walk(
    session: &TradingSession,
    tape: &SessionTape,
    mut fold: EventFold,
    mut labeler: Labeler,
    arms: &[WalkArm],
    design: &SampleDesign,
    sample: &mut SampleWriter,
    labels: &mut LabelWriter,
) -> Result<Walked, WalkRefusal> {
    let mut seen_arms = BTreeSet::new();
    let mut trades: BTreeMap<(Name, Threshold), Vec<Trade>> = BTreeMap::new();
    for arm in arms {
        if !seen_arms.insert(arm.name.clone()) {
            return Err(WalkRefusal::DuplicateArm {
                name: arm.name.clone(),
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

    let point_in_time = fold.point_in_time();
    let (_, close) = session.hours();
    let mut state = WalkState {
        date: session.date(),
        close,
        arms,
        design,
        trades,
        reads: 0,
        strata: BTreeMap::new(),
        unmeasured: BTreeMap::new(),
        refused: BTreeMap::new(),
        sampled_keys: BTreeSet::new(),
        pending: BTreeMap::new(),
        score_buffer: Vec::new(),
        order_row_buffer: Vec::new(),
        order_buffer: Vec::new(),
    };

    let mut error: Option<WalkRefusal> = None;
    for event in tape.events() {
        fold.apply(event, |read| {
            if error.is_none()
                && let Err(failure) = state.on_read(read, &mut labeler, sample)
            {
                error = Some(failure);
            }
        })?;
        if let Some(failure) = error {
            return Err(failure);
        }
        labeler.observe(event, |labeled| {
            if error.is_none()
                && let Err(failure) = state.on_labeled(labeled, labels)
            {
                error = Some(failure);
            }
        });
        if let Some(failure) = error {
            return Err(failure);
        }
    }
    fold.close(|read| {
        if error.is_none()
            && let Err(failure) = state.on_read(read, &mut labeler, sample)
        {
            error = Some(failure);
        }
    });
    if let Some(failure) = error {
        return Err(failure);
    }
    labeler.close(|labeled| {
        if error.is_none()
            && let Err(failure) = state.on_labeled(labeled, labels)
        {
            error = Some(failure);
        }
    });
    if let Some(failure) = error {
        return Err(failure);
    }

    Ok(Walked {
        point_in_time,
        trades: state.trades,
        reads: state.reads,
        strata: state.strata,
        unmeasured: state.unmeasured,
        refused: state.refused,
    })
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use chrono::{NaiveDate, NaiveTime, TimeZone};

    use super::*;
    use crate::common::cost::PerShare;
    use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
    use crate::common::cost::model::{CostBasis, CostEstimate, CostModel};
    use crate::common::fold::context::{SessionContext, weekdays_before};
    use crate::common::fold::event::{PrintUpdate, PrintVenue, QuoteSides, QuoteUpdate};
    use crate::common::fold::market::{MarketSet, market_set};
    use crate::common::fold::timing::{EntryWindow, KnownAtSource, ReadDelay};
    use crate::common::fold::{FoldEvent, Members};
    use crate::common::laboratory::forward::{ForwardHorizons, RestingWindow};
    use crate::common::laboratory::sample::{InclusionRate, SampleSeed, SpikeFloor};
    use crate::common::learning::boosting::Penalty;
    use crate::common::learning::loss::Loss;
    use crate::common::learning::matrix::{Matrix, Sample};
    use crate::common::market::Dollars;
    use crate::common::market::industry::Industry;
    use crate::common::market::trade_bars::{Eligibility, UpdateRules};
    use crate::common::monoid::Monoid;
    use crate::common::time::SessionDate;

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
        let at = instant(seconds);
        FoldEvent::Quote(
            QuoteUpdate::new(
                symbol(raw),
                at,
                at,
                QuoteSides::of(
                    Some(price(bid)),
                    Some(price(ask)),
                    Shares::whole(size).unwrap(),
                    Shares::whole(size).unwrap(),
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

    /// A tiny ridge predicting `+200 * quote_imbalance` in basis points, so positive imbalance buys strongly.
    fn ridge_model() -> ForecastModel {
        let values = [-1.0, 0.0, 1.0, -0.5, 0.5];
        let labels: Vec<f64> = values.iter().map(|value| 200.0 * value).collect();
        let matrix = Matrix::new(&values, NonZeroUsize::MIN).unwrap();
        let sample = Sample::new(matrix, &labels, Loss::SquaredError).unwrap();
        let ridge = Ridge::fit(&sample, Penalty::new(1e-9).unwrap()).unwrap();
        ForecastModel::uncalibrated(Scorer::Ridge(ridge), vec![Feature::QuoteImbalance]).unwrap()
    }

    fn cost_model() -> CostModel {
        // 24 fills alternating $0.009 and $0.011/share -> mean $0.01/share with a small positive error.
        let estimate = (0..24)
            .map(|index| match index % 2 {
                0 => CostEstimate::of(PerShare::from_millionths(9_000).unwrap()),
                _ => CostEstimate::of(PerShare::from_millionths(11_000).unwrap()),
            })
            .fold(CostEstimate::empty(), CostEstimate::combine);
        let fees = FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO).unwrap(),
        };
        CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAA"), estimate)])),
            fees,
        )
    }

    fn members(trading: &TradingSession, market: MarketSet) -> Members {
        let context = SessionContext::new(
            &weekdays_before(trading.date()),
            &symbol("AAA"),
            NonZeroU16::MIN,
            Industry::Other,
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .unwrap();
        Members::new([context], market)
    }

    #[test]
    fn test_walk_scores_inline_books_crossing_and_resting_trades_and_writes_sample_and_labels() {
        let trading = session();
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            thirty,
            KnownAtSource::SipStamp,
        );
        let members = members(&trading, market_set(&["AAA"]));
        let fold = EventFold::open(&trading, point_in_time, members).unwrap();
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let labeler = Labeler::new(
            &horizons,
            RestingWindow::from_seconds(NonZeroU32::new(15).unwrap()),
            &trading,
        );
        // At t=0 AAA has bid size 900, ask size 100 -> imbalance +0.8 -> forecast ~ +160 bp (+$0.16/share at $10).
        // That clears both thresholds (50 bp and 10 bp) and the ~$0.01/share cost + error floor.
        let bid_heavy = FoldEvent::Quote(
            QuoteUpdate::new(
                symbol("AAA"),
                instant(0),
                instant(0),
                QuoteSides::of(
                    Some(price(1_000)),
                    Some(price(1_002)),
                    Shares::whole(900).unwrap(),
                    Shares::whole(100).unwrap(),
                ),
            )
            .unwrap(),
        );
        let events = vec![
            quote("SPY", 0, 50_000, 50_002, 100),
            bid_heavy,
            // Print at the bid fills optimistic resting buy at t=5 s.
            print("AAA", 5, 1_000, 100),
            // Exit quote at t=31 s: 10.10 x 10.12.
            quote("AAA", 31, 1_010, 1_012, 100),
            FoldEvent::Clock(trading.hours().1),
        ];
        let tape = SessionTape::from_events(events);
        let thresholds = Thresholds::new(vec![
            Threshold::from_hundredths(5_000),
            Threshold::from_hundredths(1_000),
        ])
        .unwrap();
        let sizing = Sizing::new(
            DollarVolume::of(price(1_000), Shares::whole(50).unwrap()),
            DepthCap::Displayed,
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
                thresholds,
                thirty,
                EntryRule::Rest(FillBound::Optimistic),
                sizing,
            ),
        ];
        let design = SampleDesign::new(
            SampleSeed::new(7),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let mut sample_writer =
            SampleWriter::new(&[Feature::QuoteImbalance, Feature::ScreenTrailingSpread]).unwrap();
        let mut label_writer = LabelWriter::new().unwrap();

        let walked = walk(
            &trading,
            &tape,
            fold,
            labeler,
            &arms,
            &design,
            &mut sample_writer,
            &mut label_writer,
        )
        .unwrap();

        assert_eq!(walked.point_in_time(), point_in_time);
        assert_eq!(walked.reads(), 2);
        let cross_trades = walked
            .trades_for(
                &Name::new("ridge_cross").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(cross_trades.len(), 1);
        assert_eq!(cross_trades[0].side(), Side::Buy);
        assert_eq!(cross_trades[0].entered().price(), price(1_002));
        assert_eq!(cross_trades[0].exit(), price(1_010));
        assert_eq!(cross_trades[0].exited_at(), instant(31));

        let rest_trades = walked
            .trades_for(
                &Name::new("ridge_rest").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(rest_trades.len(), 1);
        assert_eq!(rest_trades[0].entered().price(), price(1_000));
        assert_eq!(rest_trades[0].exit(), price(1_010));

        let trade_set = walked
            .trade_set(
                &Name::new("ridge_cross").unwrap(),
                Threshold::from_hundredths(5_000),
            )
            .unwrap();
        assert_eq!(trade_set.point_in_time(), point_in_time);
        assert_eq!(trade_set.trades().len(), 1);

        let (_, sample_rows) = sample_writer.finish().unwrap();
        let written_labels = label_writer.finish().unwrap();
        assert_eq!(sample_rows, 2);
        assert_eq!(written_labels.horizons.1, 4);
        assert_eq!(written_labels.resting.1, 2);
    }

    #[test]
    fn test_walk_refuses_duplicate_arm_names_and_untracked_horizons() {
        let trading = session();
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 385),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let members_one = members(&trading, market_set(&["AAA"]));
        let fold = EventFold::open(&trading, point_in_time, members_one.clone()).unwrap();
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let labeler = Labeler::new(&horizons, RestingWindow::default(), &trading);
        let thresholds = Thresholds::new(vec![Threshold::from_hundredths(100)]).unwrap();
        let sizing = Sizing::new(
            DollarVolume::of(price(1_000), Shares::whole(10).unwrap()),
            DepthCap::Uncapped,
        )
        .unwrap();
        let tracked = WalkArm::new(
            Name::new("same").unwrap(),
            ridge_model(),
            cost_model(),
            thresholds.clone(),
            Horizon::After(NonZeroU32::new(30).unwrap()),
            EntryRule::Cross,
            sizing,
        );
        let untracked = WalkArm::new(
            Name::new("same").unwrap(),
            ridge_model(),
            cost_model(),
            thresholds,
            Horizon::After(NonZeroU32::new(120).unwrap()),
            EntryRule::Cross,
            sizing,
        );
        let design = SampleDesign::new(
            SampleSeed::new(1),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        );
        let tape = SessionTape::from_events(vec![]);
        let mut sample_writer = SampleWriter::new(&[Feature::QuoteImbalance]).unwrap();
        let mut label_writer = LabelWriter::new().unwrap();
        assert_eq!(
            walk(
                &trading,
                &tape,
                fold,
                labeler,
                &[tracked.clone(), tracked],
                &design,
                &mut sample_writer,
                &mut label_writer,
            ),
            Err(WalkRefusal::DuplicateArm {
                name: Name::new("same").unwrap()
            })
        );
        let fold = EventFold::open(&trading, point_in_time, members_one).unwrap();
        let labeler = Labeler::new(&horizons, RestingWindow::default(), &trading);
        assert_eq!(
            walk(
                &trading,
                &tape,
                fold,
                labeler,
                &[untracked],
                &design,
                &mut sample_writer,
                &mut label_writer,
            ),
            Err(WalkRefusal::UntrackedHorizon {
                arm: Name::new("same").unwrap(),
                horizon: Horizon::After(NonZeroU32::new(120).unwrap()),
            })
        );
    }
}
