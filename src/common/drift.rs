//! What a forecast said at each read and how far it moved past its own read-to-read noise, each session's drift
//! read against its markouts, and the boot fold of prior sessions' drift for a forecast model.
//! Drift is journaled as a decision input and gates nothing yet.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::{Cash, Side};
use crate::common::cost::PerShare;
use crate::common::cost::admission::Expected;
use crate::common::cost::model::PricedCost;
use crate::common::cost::refit::realized;
use crate::common::journal::SinceSchema;
use crate::common::journal::{self, Observation, ReadLine, RunId};
use crate::common::learning::registry::ModelKey;
use crate::common::market::{MAXIMUM_PRICE_TICKS, Price, Shares};
use crate::common::monoid::{Monoid, Tally};
use crate::common::order::{ClientOrderId, EntrySpread, FillId, Marked};
use crate::common::time::SessionDate;
use crate::common::viability::{Coverage, ViabilityRead, per_share_times};

/// A candidate's priced terms per share: its edge net of the entry, and its exit's priced cost with that cost's floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Priced {
    edge: PerShare,
    #[serde(flatten)]
    exit: PricedCost,
}

impl Priced {
    pub fn of(expected: &Expected) -> Self {
        Self {
            edge: expected.edge(),
            exit: expected.priced(),
        }
    }

    /// Whether `PricedCost::admit` admits the edge against the exit, derived so it cannot disagree with the terms.
    pub fn admitted(self) -> bool {
        self.exit.admit(self.edge).is_ok()
    }
}

/// A read's forecast per share at its touch, positive for a rise, and its priced terms when it named a side and priced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forecast {
    forecast: PerShare,
    priced: Option<Priced>,
}

impl Forecast {
    pub fn new(forecast: PerShare, priced: Option<Priced>) -> Self {
        Self { forecast, priced }
    }

    pub fn forecast(self) -> PerShare {
        self.forecast
    }
}

/// Why a read's forecast was journaled: its decision was, or the decision repeated the last but the forecast had not
/// been journaled for its name or had moved past its own noise since it last was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ForecastJournaled {
    Decided,
    First,
    Moved { from: PerShare, noise: PerShare },
}

/// A read's forecast as journaled beside its decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForecastRead {
    #[serde(flatten)]
    forecast: Forecast,
    journaled: ForecastJournaled,
}

impl ForecastRead {
    pub fn new(forecast: Forecast, journaled: ForecastJournaled) -> Self {
        Self {
            forecast,
            journaled,
        }
    }

    pub fn forecast(&self) -> Forecast {
        self.forecast
    }
}

/// One name's forecasts over a run, which starts them afresh: the last read, the last journaled, and the read-to-read
/// changes whose root mean square is the forecast's own noise, in millionths squared.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ForecastNoise {
    last: Option<PerShare>,
    journaled: Option<PerShare>,
    changes: u64,
    squared: u128,
}

impl ForecastNoise {
    /// Takes `forecast` as the name's next read, and says why a repeated decision should journal it: `First` before
    /// any was journaled, `Moved` once its distance from the last journaled exceeds the root mean square of every
    /// read-to-read change so far, this one included, and `None` inside that noise.
    pub fn observe(&mut self, forecast: PerShare) -> Option<ForecastJournaled> {
        if let Some(last) = self.last.replace(forecast) {
            self.changes += 1;
            self.squared = self.squared.saturating_add(squared(forecast, last));
        }
        let from = match self.journaled {
            Some(from) => from,
            None => return Some(ForecastJournaled::First),
        };
        // Past the root mean square exactly when the squared distance times the count exceeds the sum of squares.
        let moved = self.changes > 0
            && squared(forecast, from).saturating_mul(u128::from(self.changes)) > self.squared;
        moved.then(|| ForecastJournaled::Moved {
            from,
            noise: self.noise(),
        })
    }

    /// The root mean square of the read-to-read changes, rounded down and saturating at a per share's bound.
    fn noise(&self) -> PerShare {
        let root = (self.squared / u128::from(self.changes.max(1))).isqrt();
        let millionths =
            i64::try_from(root).map_or(MAXIMUM_PRICE_TICKS, |root| root.min(MAXIMUM_PRICE_TICKS));
        PerShare::from_millionths(millionths).expect("a root within the per share bound")
    }

    /// Marks `forecast` as the name's last journaled.
    pub fn journaled(&mut self, forecast: PerShare) {
        self.journaled = Some(forecast);
    }
}

/// Entry fills that read no markout, by why.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unmarked {
    /// The fill was learned after the fold had passed its horizon.
    missed: u64,
    /// The run stopped folding before its horizon.
    ended: u64,
    /// The horizon's quote was one-sided, crossed or absent.
    unquoted: u64,
    /// The move to the horizon's mid fell outside a per share's range.
    unrealized: u64,
    /// No markout was journaled for the fill.
    unjournaled: u64,
}

impl Monoid for Unmarked {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        Self {
            missed: self.missed.saturating_add(other.missed),
            ended: self.ended.saturating_add(other.ended),
            unquoted: self.unquoted.saturating_add(other.unquoted),
            unrealized: self.unrealized.saturating_add(other.unrealized),
            unjournaled: self.unjournaled.saturating_add(other.unjournaled),
        }
    }
}

/// Fewest marked fills required to estimate a delta-method standard error on the drift ratio.
const MINIMUM_ERROR_FILLS: u64 = 2;

/// Relative tolerance below which a quadratic residual sum is treated as floating-point cancellation around zero.
const RESIDUAL_ZERO_TOLERANCE: f64 = 16.0 * f64::EPSILON;

/// A signed product of two `Cash` amounts in `Cash` units squared (`(PRICE_SCALE * SHARE_SCALE)^2` per dollar squared).
// Written as a decimal string, since serde's buffer for a tagged journal record cannot hold an i128.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CashSquared(i128);

impl TryFrom<String> for CashSquared {
    type Error = std::num::ParseIntError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        raw.parse().map(Self)
    }
}

impl From<CashSquared> for String {
    fn from(value: CashSquared) -> Self {
        value.0.to_string()
    }
}

impl CashSquared {
    pub fn from_units(units: i128) -> Self {
        Self(units)
    }

    pub fn units(self) -> i128 {
        self.0
    }
}

/// Per-fill squared and cross-product sums of share-weighted markout and edge in `Cash` units squared, or `Overflowed`
/// if any fill or combination exceeded `i128`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum DriftMoments {
    Exact {
        markout_squared: CashSquared,
        edge_squared: CashSquared,
        markout_edge: CashSquared,
    },
    Overflowed,
}

impl DriftMoments {
    /// One marked fill's squared markout, squared edge, and cross product.
    fn of(markout: Cash, edge: Cash) -> Self {
        let markout = markout.units();
        let edge = edge.units();
        markout
            .checked_mul(markout)
            .zip(edge.checked_mul(edge))
            .zip(markout.checked_mul(edge))
            .map_or(
                Self::Overflowed,
                |((markout_squared, edge_squared), markout_edge)| Self::Exact {
                    markout_squared: CashSquared(markout_squared),
                    edge_squared: CashSquared(edge_squared),
                    markout_edge: CashSquared(markout_edge),
                },
            )
    }
}

impl Monoid for DriftMoments {
    fn empty() -> Self {
        Self::Exact {
            markout_squared: CashSquared(0),
            edge_squared: CashSquared(0),
            markout_edge: CashSquared(0),
        }
    }

    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (
                Self::Exact {
                    markout_squared,
                    edge_squared,
                    markout_edge,
                },
                Self::Exact {
                    markout_squared: other_markout_squared,
                    edge_squared: other_edge_squared,
                    markout_edge: other_markout_edge,
                },
            ) => markout_squared
                .0
                .checked_add(other_markout_squared.0)
                .zip(edge_squared.0.checked_add(other_edge_squared.0))
                .zip(markout_edge.0.checked_add(other_markout_edge.0))
                .map_or(
                    Self::Overflowed,
                    |((markout_squared, edge_squared), markout_edge)| Self::Exact {
                        markout_squared: CashSquared(markout_squared),
                        edge_squared: CashSquared(edge_squared),
                        markout_edge: CashSquared(markout_edge),
                    },
                ),
            (Self::Overflowed, Self::Exact { .. } | Self::Overflowed)
            | (Self::Exact { .. }, Self::Overflowed) => Self::Overflowed,
        }
    }
}

fn combine_moments(
    left: SinceSchema<DriftMoments>,
    right: SinceSchema<DriftMoments>,
) -> SinceSchema<DriftMoments> {
    match (left, right) {
        (SinceSchema::Recorded(left), SinceSchema::Recorded(right)) => {
            SinceSchema::Recorded(left.combine(right))
        }
        (SinceSchema::Predated, SinceSchema::Recorded(_) | SinceSchema::Predated)
        | (SinceSchema::Recorded(_), SinceSchema::Predated) => SinceSchema::Predated,
    }
}

/// Half-width of a drift ratio interval in standard errors: finite and strictly positive.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct IntervalWidth(f64);

/// An interval width refused for being non-finite or not strictly positive, with the value offered.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("{standard_errors} is not a finite positive number of standard errors")]
pub struct IntervalWidthRefusal {
    pub standard_errors: f64,
}

impl IntervalWidth {
    /// Declared two-standard-error half-width used by boot drift reads and the `drift` view.
    pub const DEFAULT: Self = Self(2.0);

    pub fn new(standard_errors: f64) -> Result<Self, IntervalWidthRefusal> {
        match standard_errors.is_finite() && standard_errors > 0.0 {
            true => Ok(Self(standard_errors)),
            false => Err(IntervalWidthRefusal { standard_errors }),
        }
    }

    pub fn standard_errors(self) -> f64 {
        self.0
    }
}

impl TryFrom<f64> for IntervalWidth {
    type Error = IntervalWidthRefusal;

    fn try_from(standard_errors: f64) -> Result<Self, Self::Error> {
        Self::new(standard_errors)
    }
}

impl From<IntervalWidth> for f64 {
    fn from(width: IntervalWidth) -> Self {
        width.0
    }
}

/// Why a tally's drift ratio or its standard error could not be read.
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
pub enum DriftUnread {
    /// The tally was decoded from a record written before squared sums were journaled.
    Predated,
    /// A squared sum overflowed `i128` or produced a non-finite variance.
    Overflowed,
    /// Fewer than two marked fills were tallied, so no error can be estimated.
    TooFewFills,
    /// The marked fills' forecast edge summed to zero, so the ratio is undefined.
    ZeroEdge,
    /// Every marked fill realized the same ratio of markout to edge, measuring zero variance.
    NoVariance,
}

/// Realized-over-forecast ratio and its delta-method standard error derived from a `DriftTally`, judged against one at
/// a declared interval width.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum DriftRatio {
    Unread {
        cause: DriftUnread,
        marked: u64,
    },
    /// The closed interval `[ratio - width * standard_error, ratio + width * standard_error]` contains one.
    Inside {
        ratio: f64,
        standard_error: f64,
        marked: u64,
    },
    /// The interval lies strictly above one (`ratio - width * standard_error > 1`).
    Over {
        ratio: f64,
        standard_error: f64,
        marked: u64,
    },
    /// The interval lies strictly below one (`ratio + width * standard_error < 1`).
    Under {
        ratio: f64,
        standard_error: f64,
        marked: u64,
    },
}

/// A session's entry fills against what their admissions priced, in `Cash` units of share-weighted sums and their
/// per-fill squared moments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftTally {
    /// Entry fills whose markout read a standing quote at their decision's horizon.
    marked: u64,
    unmarked: Unmarked,
    /// The admissions' edge net of the entry times the marked fills' shares.
    edge: Cash,
    /// The exits' priced cost times the marked fills' shares.
    priced: Cash,
    /// The move from each marked fill's price to the horizon's mid on its side, rounded down, times its shares.
    markout: Cash,
    /// Per-fill squared markout, squared edge, and cross product; absent on records predating this schema.
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    moments: SinceSchema<DriftMoments>,
}

impl Default for DriftTally {
    fn default() -> Self {
        Self::empty()
    }
}

impl Monoid for DriftTally {
    fn empty() -> Self {
        Self {
            marked: 0,
            unmarked: Unmarked::empty(),
            edge: Cash::default(),
            priced: Cash::default(),
            markout: Cash::default(),
            moments: SinceSchema::Recorded(DriftMoments::empty()),
        }
    }

    fn combine(self, other: Self) -> Self {
        let sum = |left: Cash, right: Cash| Cash::from_units(left.units() + right.units());
        Self {
            marked: self.marked.saturating_add(other.marked),
            unmarked: self.unmarked.combine(other.unmarked),
            edge: sum(self.edge, other.edge),
            priced: sum(self.priced, other.priced),
            markout: sum(self.markout, other.markout),
            moments: combine_moments(self.moments, other.moments),
        }
    }
}

/// The squared distance between two amounts, in millionths squared.
fn squared(left: PerShare, right: PerShare) -> u128 {
    let distance = (i128::from(left.millionths()) - i128::from(right.millionths())).unsigned_abs();
    distance * distance
}

impl DriftTally {
    /// Derives the realized-over-forecast ratio, its delta-method standard error across marked fills, and whether its
    /// interval at `width` excludes one.
    pub fn ratio(&self, width: IntervalWidth) -> DriftRatio {
        let unread = |cause: DriftUnread| DriftRatio::Unread {
            cause,
            marked: self.marked,
        };
        let (markout_squared, edge_squared, markout_edge) = match self.moments {
            SinceSchema::Predated => return unread(DriftUnread::Predated),
            SinceSchema::Recorded(DriftMoments::Overflowed) => {
                return unread(DriftUnread::Overflowed);
            }
            SinceSchema::Recorded(DriftMoments::Exact {
                markout_squared,
                edge_squared,
                markout_edge,
            }) => (markout_squared, edge_squared, markout_edge),
        };
        if self.marked < MINIMUM_ERROR_FILLS {
            return unread(DriftUnread::TooFewFills);
        }
        if self.edge.units() == 0 {
            return unread(DriftUnread::ZeroEdge);
        }
        let marked_float = self.marked as f64;
        let edge = self.edge.units() as f64;
        let markout = self.markout.units() as f64;
        let ratio = if self.markout.units() == 0 {
            0.0
        } else {
            markout / edge
        };
        let markout_squared = markout_squared.units() as f64;
        let edge_squared = edge_squared.units() as f64;
        let markout_edge = markout_edge.units() as f64;
        let scale = markout_squared + ratio * ratio * edge_squared;
        let residual_sum = scale - 2.0 * ratio * markout_edge;
        if !ratio.is_finite() || !residual_sum.is_finite() || !scale.is_finite() {
            return unread(DriftUnread::Overflowed);
        }
        if residual_sum <= 0.0 || residual_sum <= RESIDUAL_ZERO_TOLERANCE * scale {
            return unread(DriftUnread::NoVariance);
        }
        let variance = (marked_float / (marked_float - 1.0)) * residual_sum / (edge * edge);
        let standard_error = variance.sqrt();
        if !standard_error.is_finite() {
            return unread(DriftUnread::Overflowed);
        }
        if standard_error == 0.0 {
            return unread(DriftUnread::NoVariance);
        }
        let half_width = width.standard_errors() * standard_error;
        if ratio - half_width > 1.0 {
            DriftRatio::Over {
                ratio,
                standard_error,
                marked: self.marked,
            }
        } else if ratio + half_width < 1.0 {
            DriftRatio::Under {
                ratio,
                standard_error,
                marked: self.marked,
            }
        } else {
            DriftRatio::Inside {
                ratio,
                standard_error,
                marked: self.marked,
            }
        }
    }

    /// One entry fill of `shares` on `side` at `price` under `priced`, marked out at `marked`.
    fn of(priced: Priced, side: Side, shares: Shares, price: Price, marked: Marked) -> Self {
        let unmarked = |unmarked: Unmarked| Self {
            unmarked,
            ..Self::default()
        };
        let horizon = match marked {
            Marked::Read { quote } => quote.standing(),
            Marked::Missed { .. } => {
                return unmarked(Unmarked {
                    missed: 1,
                    ..Unmarked::default()
                });
            }
            Marked::Ended { .. } => {
                return unmarked(Unmarked {
                    ended: 1,
                    ..Unmarked::default()
                });
            }
        };
        let Some(horizon) = horizon else {
            return unmarked(Unmarked {
                unquoted: 1,
                ..Unmarked::default()
            });
        };
        // The markout is the cost of filling at the horizon's mid negated, so its rounding never flatters either.
        let markout = realized(side, &horizon, price)
            .ok()
            .and_then(|cost| PerShare::ZERO.minus(cost).ok());
        match markout {
            Some(markout) => {
                let edge_cash = per_share_times(priced.edge, shares);
                let markout_cash = per_share_times(markout, shares);
                Self {
                    marked: 1,
                    unmarked: Unmarked::default(),
                    edge: edge_cash,
                    priced: per_share_times(priced.exit.point(), shares),
                    markout: markout_cash,
                    moments: SinceSchema::Recorded(DriftMoments::of(markout_cash, edge_cash)),
                }
            }
            None => unmarked(Unmarked {
                unrealized: 1,
                ..Unmarked::default()
            }),
        }
    }
}

/// How many decisions a viability reading admitted, or the instant a resumed run's tally starts from, which leaves the
/// session's count unread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmittedCount {
    Session(u64),
    ResumedAt(DateTime<Utc>),
}

/// A session's net and admitted decisions as a viability reading valued them; the net is `None` while unvalued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Valued {
    net: Option<Cash>,
    admitted: AdmittedCount,
}

impl Valued {
    fn of(reading: &ViabilityRead) -> Self {
        let admitted = match reading.coverage() {
            Coverage::Session => AdmittedCount::Session(reading.tally().admitted_count()),
            Coverage::ResumedAt(at) => AdmittedCount::ResumedAt(at),
        };
        Self {
            net: reading.net(),
            admitted,
        }
    }
}

/// Why a session or playbook carries no single forecast model key for drift.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DriftUnkeyed {
    /// No entry of the playbook trades a forecast (flat or noise only).
    Unforecast,
    /// The playbook's forecast entries trade more than one pinned model.
    Multiple { models: BTreeSet<ModelKey> },
}

/// The forecast model a session's drift read belongs to, or why the session is keyed to none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DriftModel {
    Keyed { key: ModelKey },
    Unforecast,
    Multiple { models: BTreeSet<ModelKey> },
}

impl DriftModel {
    /// Classifies the distinct pinned forecast models read by a playbook's entries.
    pub fn of_models(models: BTreeSet<ModelKey>) -> Self {
        match models.len() {
            0 => Self::Unforecast,
            1 => Self::Keyed {
                key: models.into_iter().next().expect("one model present"),
            },
            2.. => Self::Multiple { models },
        }
    }
}

/// One session's drift read, journaled at its close: its forecast model key, its entries' tally, and its last
/// viability reading's valuation, `None` when no reading was journaled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftRead {
    session: SessionDate,
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    model: SinceSchema<DriftModel>,
    tally: DriftTally,
    valued: Option<Valued>,
    /// Lines the read could not parse or type, so a partial journal never reads as a whole one.
    unread: u64,
}

impl DriftRead {
    pub fn model(&self) -> &SinceSchema<DriftModel> {
        &self.model
    }

    pub fn tally(&self) -> &DriftTally {
        &self.tally
    }
}

/// The drift read of `session` under `model` from its journal `lines`: an order journaled with the admission that
/// licensed it is that admission's entry, and each of its fills is read at its markout, a markout read or missed by a
/// run that resumed the session standing over one an earlier run ended unread.
pub fn drift(session: SessionDate, model: DriftModel, lines: &[ReadLine]) -> DriftRead {
    let mut entries: BTreeMap<ClientOrderId, (Side, Priced)> = BTreeMap::new();
    let mut fills: BTreeMap<FillId, (Side, Priced, Shares, Price)> = BTreeMap::new();
    let mut markouts: BTreeMap<FillId, Marked> = BTreeMap::new();
    let mut tally = DriftTally::empty();
    let mut valued: Option<Valued> = None;
    let unread = journal::observations(lines, |_, observation| match observation {
        Observation::OrderSubmitted(submitted) => match submitted.entry_spread() {
            SinceSchema::Recorded(EntrySpread::Admitted(entry)) => match entry.priced() {
                SinceSchema::Recorded(priced) => {
                    entries.insert(submitted.client_order_id(), (submitted.side(), priced));
                }
                SinceSchema::Predated => {}
            },
            SinceSchema::Recorded(
                EntrySpread::Exercised(_)
                | EntrySpread::Unmeasured
                | EntrySpread::Unpriced
                | EntrySpread::Reducing,
            )
            | SinceSchema::Predated => {}
        },
        Observation::OrderFilled(filled) => {
            if let Some(&(side, priced)) = entries.get(&filled.client_order_id()) {
                let entry = (side, priced, filled.shares(), filled.price());
                fills.insert(filled.fill_id().clone(), entry);
            }
        }
        Observation::MarkoutRead(markout) => {
            let standing = markouts.get(markout.fill_id()).copied();
            if superseded(standing, markout.marked()) {
                markouts.insert(markout.fill_id().clone(), markout.marked());
            }
        }
        Observation::ViabilityRead(reading) => valued = Some(Valued::of(&reading)),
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
        | Observation::TargetDecided(_)
        | Observation::OrderAcknowledged(_)
        | Observation::OrderClosed(_)
        | Observation::FillUncosted(_)
        | Observation::OrderFillsUnmatched(_)
        | Observation::OrderRefused(_)
        | Observation::OrderUnresolved(_)
        | Observation::OrderGuarded(_)
        | Observation::TradabilityRead(_)
        | Observation::TradabilityUnread(_)
        | Observation::BookReconciled(_)
        | Observation::DecisionSkipped(_)
        | Observation::SessionOpened(_)
        | Observation::NamesWatched(_)
        | Observation::StreamSubscribed(_)
        | Observation::StreamResubscribed(_)
        | Observation::ArrivalBoundsDerived(_)
        | Observation::ArrivalLagRead(_)
        | Observation::BarBuilt(_)
        | Observation::MinuteAbandoned(_)
        | Observation::PlaybookRead(_)
        | Observation::PlaybookUploaded(_)
        | Observation::ModelUploaded(_)
        | Observation::CostModelUploaded(_)
        | Observation::CostModelRefitted(_)
        | Observation::CostModelFollowed(_)
        | Observation::CostModelRefitRefused(_)
        | Observation::SessionHalted(_)
        | Observation::BookFlattened(_)
        | Observation::ReadsTallied(_)
        | Observation::HorizonsHeld(_)
        | Observation::ViabilityTallied(_)
        | Observation::DriftRead(_)
        | Observation::DriftFollowed(_)
        | Observation::EquityObserved(_)
        | Observation::CapitalFlowsRead(_)
        | Observation::LedgerFolded(_)
        | Observation::LedgerRefused(_)
        | Observation::IndexSharpeRead(_)
        | Observation::CouplingsFitted(_)
        | Observation::TradedSessionsCompared(_)
        | Observation::LiveRecordRead(_)
        | Observation::SessionClosed(_) => {}
    });
    let mut unmarked = 0_u64;
    for (fill, (side, priced, shares, price)) in fills {
        match markouts.get(&fill) {
            Some(marked) => {
                tally = tally.combine(DriftTally::of(priced, side, shares, price, *marked));
            }
            None => unmarked += 1,
        }
    }
    let unjournaled = DriftTally {
        unmarked: Unmarked {
            unjournaled: unmarked,
            ..Unmarked::default()
        },
        ..DriftTally::default()
    };
    let unread = u64::try_from(unread.len()).unwrap_or(u64::MAX);
    DriftRead {
        session,
        model: SinceSchema::Recorded(model),
        tally: tally.combine(unjournaled),
        valued,
        unread,
    }
}

/// Why a prior session's latest `drift_read` was left out of a model's boot drift fold.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum DriftSkipped {
    /// The session traded under a different pinned model version.
    OtherModel,
    /// The session's playbook traded no forecast model (flat or noise only).
    Unforecast,
    /// The session's playbook traded more than one forecast model.
    MultipleModels,
    /// The session's `drift_read` predates recording its model key.
    Predated,
}

/// What the boot drift fold found for the session's playbook.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "reading", rename_all = "snake_case")]
pub enum DriftFollowReading {
    /// Prior sessions' `drift_read` tallies for `model` combined under the monoid and read at `width`.
    Followed {
        model: ModelKey,
        sessions: BTreeSet<SessionDate>,
        skipped: Tally<DriftSkipped>,
        unread: u64,
        width: IntervalWidth,
        ratio: DriftRatio,
    },
    /// The playbook has no single forecast model to key drift against.
    Unkeyed { cause: DriftUnkeyed },
    /// Prior journals could not be listed, so no history was folded.
    SessionsUnlisted { model: ModelKey, cause: String },
    /// A prior session's journal could not be read, so a partial history was refused.
    JournalUnread {
        model: ModelKey,
        session: SessionDate,
        cause: String,
    },
}

/// The drift reading a run followed at boot, journaled as a decision input.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DriftFollowed {
    session: SessionDate,
    reading: DriftFollowReading,
}

impl DriftFollowed {
    pub fn unkeyed(session: SessionDate, cause: DriftUnkeyed) -> Self {
        Self {
            session,
            reading: DriftFollowReading::Unkeyed { cause },
        }
    }

    pub fn sessions_unlisted(session: SessionDate, model: ModelKey, cause: String) -> Self {
        Self {
            session,
            reading: DriftFollowReading::SessionsUnlisted { model, cause },
        }
    }

    pub fn journal_unread(
        session: SessionDate,
        model: ModelKey,
        unread_session: SessionDate,
        cause: String,
    ) -> Self {
        Self {
            session,
            reading: DriftFollowReading::JournalUnread {
                model,
                session: unread_session,
                cause,
            },
        }
    }

    pub fn reading(&self) -> &DriftFollowReading {
        &self.reading
    }
}

/// Total order on journaled records of a session, newest last: timestamp, sequence, then run id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct RecordOrder {
    timestamp: DateTime<Utc>,
    sequence: u64,
    run_id: RunId,
}

/// Incrementally folds prior sessions' journals into a boot `DriftFollowed` reading for one model key, keeping only
/// each session's latest `drift_read` in memory at once.
#[derive(Debug, Clone)]
pub struct DriftFollower {
    today: SessionDate,
    model: ModelKey,
    latest: BTreeMap<SessionDate, (RecordOrder, DriftRead)>,
    unread: u64,
}

impl DriftFollower {
    pub fn new(today: SessionDate, model: ModelKey) -> Self {
        Self {
            today,
            model,
            latest: BTreeMap::new(),
            unread: 0,
        }
    }

    /// Reads one session journal's `lines`, retaining the latest `drift_read` per prior session (`< today`).
    pub fn read_lines(&mut self, lines: &[ReadLine]) {
        let unread = journal::observations(lines, |line, observation| match observation {
            Observation::DriftRead(read) => {
                if read.session >= self.today {
                    return;
                }
                let order = RecordOrder {
                    timestamp: line.timestamp(),
                    sequence: line.sequence(),
                    run_id: line.run_id(),
                };
                let replace = self
                    .latest
                    .get(&read.session)
                    .is_none_or(|(standing, _)| order >= *standing);
                if replace {
                    self.latest.insert(read.session, (order, read));
                }
            }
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
            | Observation::TargetDecided(_)
            | Observation::OrderSubmitted(_)
            | Observation::OrderAcknowledged(_)
            | Observation::OrderClosed(_)
            | Observation::OrderFilled(_)
            | Observation::FillUncosted(_)
            | Observation::OrderFillsUnmatched(_)
            | Observation::OrderRefused(_)
            | Observation::OrderUnresolved(_)
            | Observation::OrderGuarded(_)
            | Observation::TradabilityRead(_)
            | Observation::TradabilityUnread(_)
            | Observation::BookReconciled(_)
            | Observation::DecisionSkipped(_)
            | Observation::SessionOpened(_)
            | Observation::NamesWatched(_)
            | Observation::StreamSubscribed(_)
            | Observation::StreamResubscribed(_)
            | Observation::ArrivalBoundsDerived(_)
            | Observation::ArrivalLagRead(_)
            | Observation::BarBuilt(_)
            | Observation::MinuteAbandoned(_)
            | Observation::PlaybookRead(_)
            | Observation::PlaybookUploaded(_)
            | Observation::ModelUploaded(_)
            | Observation::CostModelUploaded(_)
            | Observation::CostModelRefitted(_)
            | Observation::CostModelFollowed(_)
            | Observation::CostModelRefitRefused(_)
            | Observation::SessionHalted(_)
            | Observation::BookFlattened(_)
            | Observation::ViabilityRead(_)
            | Observation::ReadsTallied(_)
            | Observation::HorizonsHeld(_)
            | Observation::ViabilityTallied(_)
            | Observation::MarkoutRead(_)
            | Observation::DriftFollowed(_)
            | Observation::EquityObserved(_)
            | Observation::CapitalFlowsRead(_)
            | Observation::LedgerFolded(_)
            | Observation::LedgerRefused(_)
            | Observation::IndexSharpeRead(_)
            | Observation::CouplingsFitted(_)
            | Observation::TradedSessionsCompared(_)
            | Observation::LiveRecordRead(_)
            | Observation::SessionClosed(_) => {}
        });
        let added = u64::try_from(unread.len()).unwrap_or(u64::MAX);
        self.unread = self.unread.saturating_add(added);
    }

    /// Combines every matching prior session's latest `drift_read` tally and derives its `DriftRatio` at `width`.
    pub fn finish(self, width: IntervalWidth) -> DriftFollowed {
        let mut tally = DriftTally::empty();
        let mut sessions = BTreeSet::new();
        let mut skipped = Tally::empty();
        for (session, (_, read)) in self.latest {
            match &read.model {
                SinceSchema::Recorded(DriftModel::Keyed { key }) if key == &self.model => {
                    tally = tally.combine(read.tally);
                    sessions.insert(session);
                }
                SinceSchema::Recorded(DriftModel::Keyed { .. }) => {
                    skipped.add(DriftSkipped::OtherModel);
                }
                SinceSchema::Recorded(DriftModel::Unforecast) => {
                    skipped.add(DriftSkipped::Unforecast);
                }
                SinceSchema::Recorded(DriftModel::Multiple { .. }) => {
                    skipped.add(DriftSkipped::MultipleModels);
                }
                SinceSchema::Predated => {
                    skipped.add(DriftSkipped::Predated);
                }
            }
        }
        let ratio = tally.ratio(width);
        DriftFollowed {
            session: self.today,
            reading: DriftFollowReading::Followed {
                model: self.model,
                sessions,
                skipped,
                unread: self.unread,
                width,
                ratio,
            },
        }
    }
}

/// Folds prior sessions' `drift_read` records for `model` into one boot `DriftFollowed` reading at `width`.
pub fn follow_drift<'a>(
    today: SessionDate,
    model: ModelKey,
    width: IntervalWidth,
    journals: impl IntoIterator<Item = &'a [ReadLine]>,
) -> DriftFollowed {
    let mut follower = DriftFollower::new(today, model);
    for lines in journals {
        follower.read_lines(lines);
    }
    follower.finish(width)
}

/// Whether `marked` replaces the markout `standing` for its fill: the first one journaled, or a read or missed one over
/// one a stopping run ended unread, never the reverse.
fn superseded(standing: Option<Marked>, marked: Marked) -> bool {
    match (standing, marked) {
        (None, _) => true,
        (Some(Marked::Ended { .. }), Marked::Read { .. } | Marked::Missed { .. }) => true,
        (Some(Marked::Ended { .. }), Marked::Ended { .. })
        | (Some(Marked::Read { .. } | Marked::Missed { .. }), _) => false,
    }
}

/// Priced terms for tests elsewhere in the crate, which cannot reach a `PricedCost`'s fields.
#[cfg(test)]
pub(crate) fn priced_fixture(edge: i64, point: i64, floor: i64) -> Priced {
    let written = serde_json::json!({"edge": edge, "point": point, "floor": floor});
    serde_json::from_value(written).expect("per share amounts in range")
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroU64};

    use proptest::prelude::*;
    use strum::IntoEnumIterator;
    use uuid::Uuid;

    use super::*;
    use crate::common::book::{Book, Fill, ValuationRefusal};
    use crate::common::fold::event::EventNumber;
    use crate::common::journal::{Record, RunId, read, read_one};
    use crate::common::learning::registry::{ModelKey, ModelName};
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::market::{DollarVolume, Symbol};
    use crate::common::monoid::laws;
    use crate::common::order::{
        AdmittedEntry, DecisionQuote, MarkoutHorizon, MarkoutRead, OrderFilled, OrderRequest,
        OrderSubmitted, Pricing,
    };
    use crate::common::risk::{DecideLatency, DecisionTrigger, TargetDecided};
    use crate::common::solver::Solver;
    use crate::common::standing::SessionEnding;
    use crate::common::strategy::{Holding, Target, orders};
    use crate::common::viability::{
        CoverageRead, CoverageSource, Fees, Gross, IsoLine, ModeledFees, ViabilityTally,
    };

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn price(ticks: i64) -> Price {
        Price::from_ticks(ticks).unwrap()
    }

    fn at(text: &str) -> DateTime<Utc> {
        format!("2026-10-06T{text}Z").parse().unwrap()
    }

    fn day() -> SessionDate {
        SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 6).unwrap())
    }

    fn run(id: u128) -> RunId {
        RunId::new(Uuid::from_u128(id))
    }

    fn touch(bid: i64, ask: i64) -> DecisionQuote {
        let size = Shares::whole(100).unwrap();
        let standing = StandingQuote::new(at("14:00:00"), price(bid), price(ask), size, size);
        DecisionQuote::Quoted(LastQuote::of_standing(&standing.unwrap()))
    }

    fn priced(edge: i64, point: i64, floor: i64) -> Priced {
        priced_fixture(edge, point, floor)
    }

    fn admitted(edge: i64, point: i64, floor: i64) -> EntrySpread {
        EntrySpread::Admitted(AdmittedEntry::new(
            crate::common::market::quote_bars::Spread::from_ticks(20_000),
            priced(edge, point, floor),
        ))
    }

    /// A read decision on `raw` journaling `forecast`, wanting nothing and refused, which drift does not read.
    fn decided(raw: &str, forecast: Forecast) -> Observation {
        let trigger = DecisionTrigger::Read {
            symbol: symbol(raw),
            quote: EventNumber::FIRST,
            touch: touch(50_000_000, 50_020_000),
        };
        let decision = TargetDecided::new(
            at("14:00:00"),
            trigger,
            DecideLatency::new(0, None),
            None,
            Target::default(),
            Vec::new(),
            Solver::Clip,
            Err(ValuationRefusal::Unpriced {
                symbol: symbol(raw),
            }),
        );
        Observation::TargetDecided(
            decision.with_forecast(ForecastRead::new(forecast, ForecastJournaled::Decided)),
        )
    }

    /// An order from `run` taking `book` to `shares` of `raw`, positive long and negative short, keyed by `entry`.
    fn submitted(
        run: RunId,
        sequence: u32,
        book: &Book,
        raw: &str,
        shares: i64,
        entry: EntrySpread,
    ) -> Observation {
        let target = match shares {
            0 => Target::default(),
            _ => {
                let whole = Shares::whole(shares.unsigned_abs()).unwrap();
                let holding = match shares > 0 {
                    true => Holding::Long(whole),
                    false => Holding::short(whole).unwrap(),
                };
                Target::new(BTreeMap::from([(symbol(raw), holding)]))
            }
        };
        let order = orders(book, &target).remove(0);
        let decision = touch(50_000_000, 50_020_000);
        let pricing = Pricing::of(&order, decision).unwrap();
        let request = OrderRequest::priced(order, ClientOrderId::new(run, sequence), pricing);
        Observation::OrderSubmitted(OrderSubmitted::of(&request, decision, entry))
    }

    /// A book holding ten shares of `raw` long.
    fn holding(raw: &str) -> Book {
        let fill = Fill::new(
            at("13:00:00"),
            symbol(raw),
            Side::Buy,
            Shares::whole(10).unwrap(),
            price(50_000_000),
            DollarVolume::from_units(0),
        );
        Book::of(&fill.unwrap())
    }

    fn filled(run: RunId, sequence: u32, fill: &str, shares: u64, ticks: i64) -> OrderFilled {
        OrderFilled::new(
            ClientOrderId::new(run, sequence),
            FillId::new(fill.to_string()),
            at("14:00:01"),
            Shares::whole(shares).unwrap(),
            price(ticks),
        )
    }

    fn marked(filled: &OrderFilled, marked: Marked) -> Observation {
        Observation::MarkoutRead(MarkoutRead::new(
            filled,
            MarkoutHorizon::from_seconds(60),
            marked,
        ))
    }

    /// A viability reading valuing the session at `net` units with `admitted` admissions over `coverage`.
    fn viability(net: i128, admitted: u64, coverage: Coverage) -> Observation {
        use crate::common::decision::assess;
        use crate::common::decision::fixtures::{cost, model, read};
        let one = assess(&model(), &cost(), &read("AAA", 1, 1.0), &mut Vec::new()).unwrap();
        let tally = (0..admitted)
            .map(|_| ViabilityTally::admitted(&one, Shares::whole(1).unwrap()))
            .fold(ViabilityTally::empty(), ViabilityTally::combine);
        let line = IsoLine::new(Cash::from_units(1), DollarVolume::from_units(1));
        Observation::ViabilityRead(Box::new(ViabilityRead::new(
            day(),
            tally,
            CoverageRead::new(coverage, CoverageSource::Journal),
            Gross::Valued(Cash::from_units(net)),
            Fees::Modeled(ModeledFees::default()),
            line.unwrap(),
            None,
        )))
    }

    fn lines(observations: Vec<(RunId, Observation)>) -> Vec<ReadLine> {
        let text = observations
            .into_iter()
            .enumerate()
            .map(|(index, (run, observation))| {
                Record::new(
                    run,
                    NonZeroU64::new(index as u64 + 1).unwrap(),
                    at("15:00:00"),
                    None,
                    observation,
                )
                .encode()
            })
            .collect::<Vec<_>>()
            .join("\n");
        read(&text)
    }

    /// A forecast's first read is journaled; a read inside the root mean square of its read-to-read changes is not,
    /// however many there are; one past it is, with the noise rounded down; and a flat forecast never moves.
    #[test]
    fn test_a_forecast_moves_only_past_its_own_read_to_read_noise() {
        let mut noise = ForecastNoise::default();
        assert_eq!(
            noise.observe(per_share(100)),
            Some(ForecastJournaled::First)
        );
        noise.journaled(per_share(100));
        assert_eq!(noise.observe(per_share(110)), None);
        assert_eq!(noise.observe(per_share(100)), None);
        assert_eq!(
            noise.observe(per_share(130)),
            Some(ForecastJournaled::Moved {
                from: per_share(100),
                noise: per_share(19),
            })
        );
        noise.journaled(per_share(130));
        assert_eq!(noise.observe(per_share(130)), None);
        let mut flat = ForecastNoise::default();
        flat.journaled(per_share(-50));
        for _ in 0..5 {
            assert_eq!(flat.observe(per_share(-50)), None);
        }
    }

    /// Admission is read off the priced terms: an edge whose net of the exit lies on the floor is not admitted, one a
    /// millionth past it is, and an edge below the exit is not.
    #[test]
    fn test_admission_is_derived_from_the_priced_terms() {
        let admitted = [
            priced(15_000, 5_000, 10_000),
            priced(15_000, 5_000, 9_999),
            priced(4_000, 5_000, 0),
        ]
        .map(Priced::admitted);
        assert_eq!(admitted, [false, true, false]);
    }

    /// The forecast journals beside its decision with its priced terms and why it was journaled.
    #[test]
    fn test_a_forecast_read_journals_flat_beside_its_cause() {
        let read = ForecastRead::new(
            Forecast::new(per_share(130), Some(priced(15, 5, 2))),
            ForecastJournaled::Moved {
                from: per_share(100),
                noise: per_share(19),
            },
        );
        let written = serde_json::to_value(read).unwrap();
        assert_eq!(
            written,
            serde_json::json!({
                "forecast": 130,
                "priced": {"edge": 15, "point": 5, "floor": 2},
                "journaled": {"kind": "moved", "from": 100, "noise": 19},
            })
        );
        assert_eq!(
            serde_json::from_value::<ForecastRead>(written).unwrap(),
            read
        );
    }

    fn model_key(name: &str, version: u32) -> ModelKey {
        ModelKey::new(
            ModelName::new(name).unwrap(),
            NonZeroU32::new(version).unwrap(),
        )
    }

    fn keyed_model(name: &str, version: u32) -> DriftModel {
        DriftModel::Keyed {
            key: model_key(name, version),
        }
    }

    fn any_moments() -> impl Strategy<Value = SinceSchema<DriftMoments>> {
        prop_oneof![
            (
                0i128..1_000_000_000,
                0i128..1_000_000_000,
                -1_000_000_000i128..1_000_000_000,
            )
                .prop_map(|(markout_squared, edge_squared, markout_edge)| {
                    SinceSchema::Recorded(DriftMoments::Exact {
                        markout_squared: CashSquared::from_units(markout_squared),
                        edge_squared: CashSquared::from_units(edge_squared),
                        markout_edge: CashSquared::from_units(markout_edge),
                    })
                }),
            Just(SinceSchema::Recorded(DriftMoments::Overflowed)),
            Just(SinceSchema::Predated),
        ]
    }

    /// Built field by field rather than through `combine`, so the law test does not lean on what it checks.
    fn any_tally() -> impl Strategy<Value = DriftTally> {
        (
            0u64..100,
            [0u64..100, 0u64..100, 0u64..100, 0u64..100, 0u64..100],
            -1_000_000i128..1_000_000,
            0i128..1_000_000,
            -1_000_000i128..1_000_000,
            any_moments(),
        )
            .prop_map(
                |(marked, causes, edge, priced, markout, moments)| DriftTally {
                    marked,
                    unmarked: Unmarked {
                        missed: causes[0],
                        ended: causes[1],
                        unquoted: causes[2],
                        unrealized: causes[3],
                        unjournaled: causes[4],
                    },
                    edge: Cash::from_units(edge),
                    priced: Cash::from_units(priced),
                    markout: Cash::from_units(markout),
                    moments,
                },
            )
    }

    proptest! {
        #[test]
        fn property_a_drift_tally_is_a_commutative_monoid(
            first in any_tally(),
            second in any_tally(),
            third in any_tally(),
        ) {
            laws::check(first, second, third)?;
        }
    }

    /// One marked buy fill of `shares` at $50.00 with `edge` per share and `markout` per share.
    fn marked_fill(shares: u64, edge: i64, markout: i64) -> DriftTally {
        let horizon = Marked::Read {
            quote: touch(50_000_000 + markout - 5_000, 50_000_000 + markout + 5_000),
        };
        DriftTally::of(
            priced(edge, 5_000, 2_000),
            Side::Buy,
            Shares::whole(shares).unwrap(),
            price(50_000_000),
            horizon,
        )
    }

    /// Three fills with known edges and markouts (10sh @ 0.02/0.01, 20sh @ 0.015/0.005, 10sh @ 0.05/0.04) give
    /// exact ratio 0.6 and delta-method standard error sqrt(0.0252) = 0.15874507866387544: Under at width 2, Inside
    /// at width 3; mirroring above 1 gives ratio 1.4 with the same standard error and verdict Over at width 2.
    #[test]
    fn test_three_fills_derive_their_hand_computed_ratio_standard_error_and_verdict() {
        let under = [
            marked_fill(10, 20_000, 10_000),
            marked_fill(20, 15_000, 5_000),
            marked_fill(10, 50_000, 40_000),
        ]
        .into_iter()
        .fold(DriftTally::empty(), Monoid::combine);
        match under.ratio(IntervalWidth::DEFAULT) {
            DriftRatio::Under {
                ratio,
                standard_error,
                marked,
            } => {
                assert_eq!(marked, 3);
                assert!((ratio - 0.6).abs() < 1e-12, "{ratio}");
                assert!(
                    (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12,
                    "{standard_error}"
                );
            }
            other @ (DriftRatio::Unread { .. }
            | DriftRatio::Inside { .. }
            | DriftRatio::Over { .. }) => panic!("expected Under, got {other:?}"),
        }
        let wide = IntervalWidth::new(3.0).unwrap();
        match under.ratio(wide) {
            DriftRatio::Inside {
                ratio,
                standard_error,
                marked,
            } => {
                assert_eq!(marked, 3);
                assert!((ratio - 0.6).abs() < 1e-12, "{ratio}");
                assert!(
                    (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12,
                    "{standard_error}"
                );
            }
            other @ (DriftRatio::Unread { .. }
            | DriftRatio::Over { .. }
            | DriftRatio::Under { .. }) => panic!("expected Inside at width 3, got {other:?}"),
        }
        let over = [
            marked_fill(10, 20_000, 30_000),
            marked_fill(20, 15_000, 25_000),
            marked_fill(10, 50_000, 60_000),
        ]
        .into_iter()
        .fold(DriftTally::empty(), Monoid::combine);
        match over.ratio(IntervalWidth::DEFAULT) {
            DriftRatio::Over {
                ratio,
                standard_error,
                marked,
            } => {
                assert_eq!(marked, 3);
                assert!((ratio - 1.4).abs() < 1e-12, "{ratio}");
                assert!(
                    (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12,
                    "{standard_error}"
                );
            }
            other @ (DriftRatio::Unread { .. }
            | DriftRatio::Inside { .. }
            | DriftRatio::Under { .. }) => panic!("expected Over, got {other:?}"),
        }
    }

    /// A predated tally, a tally with fewer than two fills, a zero-edge tally, an identical-ratio tally (even with a
    /// repeating binary fraction like 1/7), and an overflowed tally each derive `Unread` with their own cause.
    #[test]
    fn test_unread_drift_ratios_record_each_cause() {
        let predated_json = serde_json::json!({
            "marked": 5,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "1000000000000",
            "priced": "200000000000",
            "markout": "500000000000"
        });
        let predated: DriftTally = serde_json::from_value(predated_json).unwrap();
        assert_eq!(predated.moments, SinceSchema::Predated);
        assert_eq!(
            predated.ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::Predated,
                marked: 5,
            }
        );
        let combined_predated = marked_fill(10, 20_000, 10_000).combine(predated);
        assert_eq!(
            combined_predated.ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::Predated,
                marked: 6,
            }
        );
        assert_eq!(
            DriftTally::empty().ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::TooFewFills,
                marked: 0,
            }
        );
        let single = marked_fill(10, 20_000, 10_000);
        assert_eq!(
            single.ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::TooFewFills,
                marked: 1,
            }
        );
        let zero_edge = marked_fill(10, 20_000, 10_000).combine(marked_fill(10, -20_000, 5_000));
        assert_eq!(
            zero_edge.ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::ZeroEdge,
                marked: 2,
            }
        );
        // Repeating binary fraction 1/7 across two fills of different sizes must still read NoVariance.
        let identical = marked_fill(10, 70_000, 10_000).combine(marked_fill(20, 70_000, 10_000));
        assert_eq!(
            identical.ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::NoVariance,
                marked: 2,
            }
        );
        let overflowed = DriftTally {
            marked: 2,
            edge: Cash::from_units(100),
            markout: Cash::from_units(50),
            moments: SinceSchema::Recorded(DriftMoments::Overflowed),
            ..DriftTally::empty()
        };
        assert_eq!(
            overflowed.ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::Overflowed,
                marked: 2,
            }
        );
        // `DriftMoments::of` and `DriftMoments::combine` both transition cleanly into `Overflowed` past `i128::MAX`.
        assert_eq!(
            DriftMoments::of(Cash::from_units(1_i128 << 64), Cash::from_units(1)),
            DriftMoments::Overflowed
        );
        let near_max = DriftMoments::Exact {
            markout_squared: CashSquared::from_units(i128::MAX),
            edge_squared: CashSquared::from_units(0),
            markout_edge: CashSquared::from_units(0),
        };
        let unit = DriftMoments::Exact {
            markout_squared: CashSquared::from_units(1),
            edge_squared: CashSquared::from_units(0),
            markout_edge: CashSquared::from_units(0),
        };
        assert_eq!(near_max.combine(unit), DriftMoments::Overflowed);
    }

    /// A zero total markout over negative total edge normalizes its ratio to positive zero rather than `-0.0`, and
    /// an interval whose endpoint lands exactly on one reads `Inside`.
    #[test]
    fn test_ratio_normalizes_negative_zero_and_treats_interval_endpoints_as_inside() {
        let zero_over_negative =
            marked_fill(10, -20_000, 10_000).combine(marked_fill(10, -10_000, -10_000));
        match zero_over_negative.ratio(IntervalWidth::DEFAULT) {
            DriftRatio::Inside {
                ratio,
                standard_error,
                marked,
            } => {
                assert_eq!(marked, 2);
                assert_eq!(ratio, 0.0);
                assert!(!ratio.is_sign_negative());
                assert!(
                    (standard_error - 2.0 / 3.0).abs() < 1e-12,
                    "{standard_error}"
                );
            }
            other @ (DriftRatio::Unread { .. }
            | DriftRatio::Over { .. }
            | DriftRatio::Under { .. }) => panic!("expected Inside, got {other:?}"),
        }
        // Two equal-edge fills with markouts 0 and 1 give ratio = 0.5 and standard_error = 0.5, so width = 1.0 puts
        // the upper endpoint at exactly 1.0 (`Inside`).
        let boundary = marked_fill(10, 10_000, 0).combine(marked_fill(10, 10_000, 10_000));
        match boundary.ratio(IntervalWidth::new(1.0).unwrap()) {
            DriftRatio::Inside {
                ratio,
                standard_error,
                marked,
            } => {
                assert_eq!(marked, 2);
                assert_eq!(ratio, 0.5);
                assert_eq!(standard_error, 0.5);
            }
            other @ (DriftRatio::Unread { .. }
            | DriftRatio::Over { .. }
            | DriftRatio::Under { .. }) => panic!("expected Inside on boundary, got {other:?}"),
        }
    }

    #[test]
    fn test_interval_width_refuses_non_positive_and_non_finite() {
        assert_eq!(IntervalWidth::new(2.0).unwrap().standard_errors(), 2.0);
        for refused in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(IntervalWidth::new(refused).is_err(), "{refused}");
        }
        assert!(serde_json::from_str::<IntervalWidth>("0.0").is_err());
        assert_eq!(
            serde_json::from_str::<IntervalWidth>("1.96").unwrap(),
            IntervalWidth::new(1.96).unwrap()
        );
    }

    #[test]
    fn test_drift_enums_agree_between_strum_and_serde() {
        assert_eq!(
            DriftUnread::iter().map(<&str>::from).collect::<Vec<_>>(),
            [
                "predated",
                "overflowed",
                "too_few_fills",
                "zero_edge",
                "no_variance"
            ]
        );
        for cause in DriftUnread::iter() {
            assert_eq!(
                serde_json::to_string(&cause).unwrap(),
                format!("\"{cause}\"")
            );
            assert_eq!(cause.to_string().parse(), Ok(cause));
        }
        assert_eq!(
            DriftSkipped::iter().map(<&str>::from).collect::<Vec<_>>(),
            ["other_model", "unforecast", "multiple_models", "predated"]
        );
        for skipped in DriftSkipped::iter() {
            assert_eq!(
                serde_json::to_string(&skipped).unwrap(),
                format!("\"{skipped}\"")
            );
            assert_eq!(skipped.to_string().parse(), Ok(skipped));
        }
    }

    /// A predated `drift_read` JSON record without `model` or `moments` decodes cleanly with both predated.
    #[test]
    fn test_a_predated_drift_read_decodes_with_predated_model_and_moments() {
        let predated_json = serde_json::json!({
            "session": "2026-10-05",
            "tally": {
                "marked": 2,
                "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
                "edge": "2000000000000",
                "priced": "500000000000",
                "markout": "1500000000000"
            },
            "valued": null,
            "unread": 0
        });
        let decoded: DriftRead = serde_json::from_value(predated_json).unwrap();
        assert_eq!(decoded.model(), &SinceSchema::Predated);
        assert_eq!(
            decoded.tally().ratio(IntervalWidth::DEFAULT),
            DriftRatio::Unread {
                cause: DriftUnread::Predated,
                marked: 2,
            }
        );
    }

    /// Boot follow combines two prior sessions under the target model (keeping only the latest `drift_read` of a
    /// restarted session), leaves out another model, unforecast, multi-model, predated, and today's sessions with
    /// each skipped cause counted, and pins the journaled `drift_followed` JSON shape.
    #[test]
    fn test_boot_follow_combines_matching_sessions_counts_skipped_causes_and_pins_json() {
        let session = |day: u32| {
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
        };
        let target = model_key("short_ridge", 1);
        let other = model_key("short_ridge", 2);
        let second_model = model_key("long_ridge", 1);
        let drift_line = |run_id: u128, sequence: u64, instant: &str, read: DriftRead| {
            let text = Record::new(
                run(run_id),
                NonZeroU64::new(sequence).unwrap(),
                instant.parse().unwrap(),
                None,
                Observation::DriftRead(read),
            )
            .encode();
            read_one(sequence as usize, &text)
        };
        let make_read = |day: SessionDate, model: DriftModel, tally: DriftTally| DriftRead {
            session: day,
            model: SinceSchema::Recorded(model),
            tally,
            valued: None,
            unread: 0,
        };
        // Session 1 has a later full read (2 fills) arriving before an earlier partial read (1 fill) and a same-instant
        // lower-sequence read, verifying `RecordOrder` selects the newest regardless of input order.
        let session_one_early = make_read(
            session(1),
            DriftModel::Keyed {
                key: target.clone(),
            },
            marked_fill(10, 20_000, 10_000),
        );
        let session_one_same_instant_earlier_sequence = make_read(
            session(1),
            DriftModel::Keyed {
                key: target.clone(),
            },
            marked_fill(10, 20_000, 90_000),
        );
        let session_one_late = make_read(
            session(1),
            DriftModel::Keyed {
                key: target.clone(),
            },
            marked_fill(10, 20_000, 10_000).combine(marked_fill(20, 15_000, 5_000)),
        );
        // Session 2 adds the third fill under the same model -> combined tally equals our 3-fill hand example.
        let session_two = make_read(
            session(2),
            DriftModel::Keyed {
                key: target.clone(),
            },
            marked_fill(10, 50_000, 40_000),
        );
        // Session 3 is under another model version -> skipped as other_model.
        let session_three = make_read(
            session(3),
            DriftModel::Keyed { key: other },
            marked_fill(10, 20_000, 40_000),
        );
        // Session 4 is unforecast (flat/noise) -> skipped as unforecast.
        let session_four = make_read(session(4), DriftModel::Unforecast, DriftTally::empty());
        // Session 5 is multiple models -> skipped as multiple_models.
        let session_five = make_read(
            session(5),
            DriftModel::Multiple {
                models: BTreeSet::from([target.clone(), second_model]),
            },
            marked_fill(10, 20_000, 20_000),
        );
        // Session 6 is a predated record -> skipped as predated.
        let session_six_predated: DriftRead = serde_json::from_value(serde_json::json!({
            "session": "2026-10-06",
            "tally": {
                "marked": 2,
                "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
                "edge": "1000000000000",
                "priced": "100000000000",
                "markout": "1000000000000"
            },
            "valued": null,
            "unread": 0
        }))
        .unwrap();
        // Session 7 is today (must never fold into today's boot read).
        let session_seven_today = make_read(
            session(7),
            DriftModel::Keyed {
                key: target.clone(),
            },
            marked_fill(10, 20_000, 90_000),
        );

        let journal_session_one = vec![
            drift_line(2, 2, "2026-10-01T20:05:00Z", session_one_late),
            drift_line(
                2,
                1,
                "2026-10-01T20:05:00Z",
                session_one_same_instant_earlier_sequence,
            ),
            drift_line(1, 1, "2026-10-01T16:00:00Z", session_one_early),
        ];
        let journal_rest = vec![
            drift_line(3, 1, "2026-10-02T20:05:00Z", session_two),
            drift_line(4, 1, "2026-10-03T20:05:00Z", session_three),
            drift_line(5, 1, "2026-10-04T20:05:00Z", session_four),
            drift_line(6, 1, "2026-10-05T20:05:00Z", session_five),
            drift_line(7, 1, "2026-10-06T20:05:00Z", session_six_predated),
            drift_line(8, 1, "2026-10-07T15:00:00Z", session_seven_today),
            read_one(99, "not json"),
        ];

        let followed = follow_drift(
            session(7),
            target.clone(),
            IntervalWidth::DEFAULT,
            [journal_session_one.as_slice(), journal_rest.as_slice()],
        );
        let written =
            serde_json::to_value(Observation::DriftFollowed(Box::new(followed.clone()))).unwrap();
        assert_eq!(written["event_type"], "drift_followed");
        let payload = &written["payload"];
        assert_eq!(payload["session"], "2026-10-07");
        assert_eq!(payload["reading"]["reading"], "followed");
        assert_eq!(
            payload["reading"]["model"],
            serde_json::json!({"name": "short_ridge", "version": 1})
        );
        assert_eq!(
            payload["reading"]["sessions"],
            serde_json::json!(["2026-10-01", "2026-10-02"])
        );
        assert_eq!(
            payload["reading"]["skipped"],
            serde_json::json!({
                "other_model": 1,
                "unforecast": 1,
                "multiple_models": 1,
                "predated": 1
            })
        );
        assert_eq!(payload["reading"]["unread"], 1);
        assert_eq!(payload["reading"]["width"], 2.0);
        assert_eq!(payload["reading"]["ratio"]["verdict"], "under");
        assert_eq!(payload["reading"]["ratio"]["marked"], 3);
        let ratio = payload["reading"]["ratio"]["ratio"].as_f64().unwrap();
        let standard_error = payload["reading"]["ratio"]["standard_error"]
            .as_f64()
            .unwrap();
        assert!((ratio - 0.6).abs() < 1e-12, "{ratio}");
        assert!(
            (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12,
            "{standard_error}"
        );
        assert_eq!(
            serde_json::from_value::<Observation>(written).unwrap(),
            Observation::DriftFollowed(Box::new(followed))
        );
    }

    #[test]
    fn test_unkeyed_and_refused_drift_followed_json_shapes() {
        let today = day();
        let key = model_key("short_ridge", 1);
        let unkeyed = DriftFollowed::unkeyed(today, DriftUnkeyed::Unforecast);
        assert_eq!(
            serde_json::to_value(Observation::DriftFollowed(Box::new(unkeyed.clone()))).unwrap(),
            serde_json::json!({
                "event_type": "drift_followed",
                "payload": {
                    "session": "2026-10-06",
                    "reading": {
                        "reading": "unkeyed",
                        "cause": {"kind": "unforecast"}
                    }
                }
            })
        );
        let unlisted =
            DriftFollowed::sessions_unlisted(today, key.clone(), "throttled".to_string());
        assert_eq!(
            serde_json::to_value(Observation::DriftFollowed(Box::new(unlisted))).unwrap(),
            serde_json::json!({
                "event_type": "drift_followed",
                "payload": {
                    "session": "2026-10-06",
                    "reading": {
                        "reading": "sessions_unlisted",
                        "model": {"name": "short_ridge", "version": 1},
                        "cause": "throttled"
                    }
                }
            })
        );
        let unread_day =
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 5).unwrap());
        let unread =
            DriftFollowed::journal_unread(today, key, unread_day, "listed but gone".to_string());
        assert_eq!(
            serde_json::to_value(Observation::DriftFollowed(Box::new(unread))).unwrap(),
            serde_json::json!({
                "event_type": "drift_followed",
                "payload": {
                    "session": "2026-10-06",
                    "reading": {
                        "reading": "journal_unread",
                        "model": {"name": "short_ridge", "version": 1},
                        "session": "2026-10-05",
                        "cause": "listed but gone"
                    }
                }
            })
        );
    }

    /// An order journaled with the admission that licensed it is that admission's entry: a buy of AAA filled at 50.01
    /// and marked at a 50.025 mid reads 0.015 a share on ten shares against a 0.015 edge and a 0.005 exit, and its
    /// other fills are unmarked by cause. BBB's unpriced sell is no entry, nor is the reducing sell closing a held AAA
    /// long, though an admitted sell forecast for AAA was journaled before it and the sell was handed an admission, nor
    /// CCC's, admitted before admissions journaled their terms. The valuation is the last viability reading's.
    #[test]
    fn test_a_session_reads_its_entries_by_the_admission_journaled_on_each_order() {
        let first = run(1);
        let flat = Book::default();
        let entry = filled(first, 0, "entry", 10, 50_010_000);
        let missed = filled(first, 0, "missed", 5, 50_012_000);
        let ended = filled(first, 0, "ended", 5, 50_012_000);
        let one_sided = filled(first, 0, "one_sided", 5, 50_012_000);
        let unjournaled = filled(first, 0, "unjournaled", 5, 50_012_000);
        let unadmitted = filled(first, 1, "unadmitted", 10, 50_000_000);
        let exit = filled(first, 2, "exit", 10, 50_000_000);
        let bare = filled(first, 3, "bare", 10, 50_000_000);
        let journaled_bare: EntrySpread = serde_json::from_str(r#"{"admitted":20000}"#).unwrap();
        let horizon = Marked::Read {
            quote: touch(50_020_000, 50_030_000),
        };
        let lines = lines(vec![
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(entry.clone())),
            (first, marked(&entry, horizon)),
            (first, Observation::OrderFilled(missed.clone())),
            (
                first,
                marked(
                    &missed,
                    Marked::Missed {
                        folded_through: at("14:02:00"),
                    },
                ),
            ),
            (first, Observation::OrderFilled(ended.clone())),
            (
                first,
                marked(
                    &ended,
                    Marked::Ended {
                        ended_at: at("14:00:30"),
                        ending: SessionEnding::StoppedTrading,
                    },
                ),
            ),
            (first, Observation::OrderFilled(one_sided.clone())),
            (
                first,
                marked(
                    &one_sided,
                    Marked::Read {
                        quote: DecisionQuote::OneSided {
                            quoted_at: at("14:01:00"),
                        },
                    },
                ),
            ),
            (first, Observation::OrderFilled(unjournaled.clone())),
            (
                first,
                submitted(first, 1, &flat, "BBB", -10, EntrySpread::Unpriced),
            ),
            (first, Observation::OrderFilled(unadmitted.clone())),
            (first, marked(&unadmitted, horizon)),
            (
                first,
                decided(
                    "AAA",
                    Forecast::new(per_share(-20_000), Some(priced(15_000, 5_000, 2_000))),
                ),
            ),
            (
                first,
                submitted(
                    first,
                    2,
                    &holding("AAA"),
                    "AAA",
                    0,
                    admitted(15_000, 5_000, 2_000),
                ),
            ),
            (first, Observation::OrderFilled(exit.clone())),
            (first, marked(&exit, horizon)),
            (first, submitted(first, 3, &flat, "CCC", 10, journaled_bare)),
            (first, Observation::OrderFilled(bare.clone())),
            (first, marked(&bare, horizon)),
            (first, viability(7, 1, Coverage::Session)),
            (run(2), viability(9_000, 3, Coverage::Session)),
        ]);
        let ten = 10 * 1_000_000;
        let units = 15_000 * ten;
        assert_eq!(
            drift(day(), keyed_model("short_ridge", 1), &lines),
            DriftRead {
                session: day(),
                model: SinceSchema::Recorded(keyed_model("short_ridge", 1)),
                tally: DriftTally {
                    marked: 1,
                    unmarked: Unmarked {
                        missed: 1,
                        ended: 1,
                        unquoted: 1,
                        unrealized: 0,
                        unjournaled: 1,
                    },
                    edge: Cash::from_units(units),
                    priced: Cash::from_units(5_000 * ten),
                    markout: Cash::from_units(units),
                    moments: SinceSchema::Recorded(DriftMoments::Exact {
                        markout_squared: CashSquared::from_units(units * units),
                        edge_squared: CashSquared::from_units(units * units),
                        markout_edge: CashSquared::from_units(units * units),
                    }),
                },
                valued: Some(Valued {
                    net: Some(Cash::from_units(9_000)),
                    admitted: AdmittedCount::Session(3),
                }),
                unread: 0,
            }
        );
    }

    /// A fill whose markout a stopping run ended unread and the run that resumed the session read is marked, in
    /// whichever order the journals hold the two, and an ended markout never displaces a read one.
    #[test]
    fn test_a_markout_read_after_a_restart_stands_over_the_one_ended_before_it() {
        let (first, second) = (run(1), run(2));
        let flat = Book::default();
        let resumed = filled(first, 0, "resumed", 10, 50_010_000);
        let kept = filled(first, 0, "kept", 10, 50_010_000);
        let ended = Marked::Ended {
            ended_at: at("14:00:30"),
            ending: SessionEnding::StoppedTrading,
        };
        let read = Marked::Read {
            quote: touch(50_020_000, 50_030_000),
        };
        let drifted = |markouts: Vec<(RunId, Observation)>| {
            let mut observations = vec![
                (
                    first,
                    submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
                ),
                (first, Observation::OrderFilled(resumed.clone())),
                (first, Observation::OrderFilled(kept.clone())),
            ];
            observations.extend(markouts);
            let tally = drift(day(), DriftModel::Unforecast, &lines(observations)).tally;
            (tally.marked, tally.unmarked)
        };
        let marked_both = (2, Unmarked::default());
        assert_eq!(
            drifted(vec![
                (first, marked(&resumed, ended)),
                (first, marked(&kept, read)),
                (second, marked(&resumed, read)),
                (second, marked(&kept, ended)),
            ]),
            marked_both
        );
        assert_eq!(
            drifted(vec![
                (second, marked(&resumed, read)),
                (first, marked(&resumed, ended)),
                (first, marked(&kept, read)),
            ]),
            marked_both
        );
    }

    /// A reading of a resumed run leaves the session's admitted count unread, naming where the run resumed, since its
    /// tally misses the admissions before it.
    #[test]
    fn test_a_resumed_reading_leaves_the_admitted_count_unread() {
        let resumed = Coverage::ResumedAt(at("14:30:00"));
        let read = drift(
            day(),
            DriftModel::Unforecast,
            &lines(vec![(run(1), viability(9_000, 3, resumed))]),
        );
        assert_eq!(
            read.valued,
            Some(Valued {
                net: Some(Cash::from_units(9_000)),
                admitted: AdmittedCount::ResumedAt(at("14:30:00")),
            })
        );
        assert_eq!(
            serde_json::to_value(Observation::DriftRead(read)).unwrap()["payload"]["valued"],
            serde_json::json!({"net": "9000", "admitted": {"resumed_at": "2026-10-06T14:30:00Z"}})
        );
    }

    /// A session with no viability reading reads no valuation rather than zero admissions, and an empty tally.
    #[test]
    fn test_a_session_with_no_reading_reads_no_valuation() {
        let read = drift(day(), DriftModel::Unforecast, &[]);
        assert_eq!(
            read,
            DriftRead {
                session: day(),
                model: SinceSchema::Recorded(DriftModel::Unforecast),
                tally: DriftTally::empty(),
                valued: None,
                unread: 0,
            }
        );
        assert_eq!(
            serde_json::to_value(Observation::DriftRead(read)).unwrap()["payload"]["valued"],
            serde_json::Value::Null
        );
    }

    /// A line that does not read is counted, so a partial journal never reads as a whole one.
    #[test]
    fn test_an_unreadable_line_is_counted() {
        let lines = [read_one(1, "not a journal line")];
        assert_eq!(drift(day(), DriftModel::Unforecast, &lines).unread, 1);
    }

    /// Drift, the refit and unfollowed all read a session's lines through `journal::observations` and agree on the
    /// unread total.
    #[test]
    fn test_drift_refit_and_unfollowed_agree_on_unread_lines() {
        use std::collections::BTreeSet;

        use crate::common::cost::refit::{Uncosted, costed};
        use crate::common::order::{
            BrokerFill, BrokerOrderId, FillUncosted, UncostedCause, unfollowed,
        };

        let first = run(1);
        let broker_fill = |fill_id: &str, order_id: &str| {
            BrokerFill::new(
                FillId::new(fill_id.to_string()),
                BrokerOrderId::new(order_id.to_string()),
                Fill::new(
                    at("14:00:01"),
                    symbol("AAA"),
                    Side::Buy,
                    Shares::whole(1).unwrap(),
                    price(50_000_000),
                    DollarVolume::default(),
                )
                .unwrap(),
            )
        };
        let already_uncosted = broker_fill("already-uncosted", "broker-close");
        let late_unacknowledged = broker_fill("late-unacknowledged", "broker-late");
        let valid_submitted = Record::new(
            first,
            NonZeroU64::new(1).unwrap(),
            at("14:00:00"),
            None,
            submitted(
                first,
                0,
                &Book::default(),
                "AAA",
                10,
                admitted(15_000, 5_000, 2_000),
            ),
        )
        .encode();
        let valid_uncosted = Record::new(
            first,
            NonZeroU64::new(2).unwrap(),
            at("14:01:00"),
            None,
            Observation::FillUncosted(FillUncosted::new(
                &already_uncosted,
                UncostedCause::Unacknowledged,
                Vec::new(),
            )),
        )
        .encode();
        let torn_non_json = "not json".to_string();
        let torn_no_version = r#"{"event_type":"order_filled"}"#.to_string();
        let torn_malformed =
            r#"{"schema_version":1,"event_type":"order_acknowledged"}"#.to_string();
        let untyped_payload = serde_json::json!({
            "schema_version": 1,
            "run_id": first,
            "sequence": 3,
            "timestamp": "2026-10-06T14:02:00Z",
            "event_type": "order_filled",
            "payload": {"unexpected": true},
        })
        .to_string();
        let mixed = read(
            &[
                valid_submitted,
                valid_uncosted,
                torn_non_json,
                torn_no_version,
                torn_malformed,
                untyped_payload,
            ]
            .join("\n"),
        );

        assert_eq!(journal::observations(&mixed, |_, _| {}).len(), 4);
        assert_eq!(drift(day(), DriftModel::Unforecast, &mixed).unread, 4);

        let costed_read = costed(&[(day(), mixed.clone())], &BTreeSet::new());
        let counts: Vec<(Uncosted, u64)> = costed_read
            .uncosted()
            .counts()
            .iter()
            .map(|(cause, count)| (*cause, count.get()))
            .collect();
        assert_eq!(
            counts,
            [
                (Uncosted::Unacknowledged, 1),
                (Uncosted::Unreadable, 1),
                (Uncosted::Torn, 3),
            ]
        );

        let unfollowed_records = unfollowed(&mixed, &[late_unacknowledged]);
        assert_eq!(unfollowed_records.len(), 1);
        let unfollowed_unread =
            serde_json::to_value(&unfollowed_records[0]).unwrap()["payload"]["unread"].clone();
        assert_eq!(
            unfollowed_unread,
            serde_json::json!([
                {"event_type": null, "lines": 2},
                {"event_type": "order_acknowledged", "lines": 1},
                {"event_type": "order_filled", "lines": 1},
            ])
        );
        let unfollowed_total: u64 = unfollowed_unread
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["lines"].as_u64().unwrap())
            .sum();
        assert_eq!(unfollowed_total, 4);
    }

    /// The `drift` view's fixture is these reads as journaled: a session's earlier and later reads, the next
    /// session's resumed one, and a three-fill session with a measurable standard error, so the view is tested against
    /// the payload the trader writes.
    #[test]
    fn test_the_view_fixture_is_the_journaled_payload() {
        let first = run(1);
        let flat = Book::default();
        let entry = filled(first, 0, "entry", 100, 50_010_000);
        let unjournaled = filled(first, 0, "unjournaled", 5, 50_012_000);
        let horizon = Marked::Read {
            quote: touch(50_020_000, 50_030_000),
        };
        let entered = vec![
            (
                first,
                submitted(first, 0, &flat, "AAA", 100, admitted(20_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(entry.clone())),
            (first, marked(&entry, horizon)),
            (first, Observation::OrderFilled(unjournaled)),
        ];
        let mut later = entered.clone();
        later.push((first, viability(3_000_000_000_000, 4, Coverage::Session)));
        let mut lines_later = lines(later);
        lines_later.push(read_one(99, "not a journal line"));
        let resumed = vec![(
            first,
            viability(-1_000_000_000_000, 2, Coverage::ResumedAt(at("15:00:00"))),
        )];
        let fill_one = filled(first, 0, "m1", 10, 50_000_000);
        let fill_two = filled(first, 1, "m2", 20, 50_000_000);
        let fill_three = filled(first, 2, "m3", 10, 50_000_000);
        let three_fills = vec![
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(20_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_one.clone())),
            (
                first,
                marked(
                    &fill_one,
                    Marked::Read {
                        quote: touch(50_005_000, 50_015_000),
                    },
                ),
            ),
            (
                first,
                submitted(first, 1, &flat, "BBB", 20, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_two.clone())),
            (
                first,
                marked(
                    &fill_two,
                    Marked::Read {
                        quote: touch(50_000_000, 50_010_000),
                    },
                ),
            ),
            (
                first,
                submitted(first, 2, &flat, "CCC", 10, admitted(50_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_three.clone())),
            (
                first,
                marked(
                    &fill_three,
                    Marked::Read {
                        quote: touch(50_035_000, 50_045_000),
                    },
                ),
            ),
        ];
        let session = |day: u32| {
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 11, day).unwrap())
        };
        let reads = [
            drift(session(2), keyed_model("short_ridge", 1), &lines(entered)),
            drift(session(2), keyed_model("short_ridge", 1), &lines_later),
            drift(session(3), DriftModel::Unforecast, &lines(resumed)),
            drift(
                session(4),
                keyed_model("short_ridge", 1),
                &lines(three_fills),
            ),
        ]
        .map(Observation::DriftRead)
        .map(|read| serde_json::to_value(read).unwrap()["payload"].clone());
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/drift_reads.json")).unwrap();
        assert_eq!(serde_json::Value::Array(reads.to_vec()), fixture);
    }
}
