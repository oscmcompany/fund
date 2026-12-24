//! What a forecast said at each read, each session's drift read against its markouts, and the boot fold of prior
//! sessions' drift for a forecast specification; drift is descriptive and gates nothing yet.

mod follow;
mod model;
mod ratio;

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

pub use follow::{DriftFollowReading, DriftFollowed, DriftFollower, DriftSkipped};
pub use model::{DriftKey, DriftModel, DriftUnkeyed, MultipleModels, MultipleModelsRefusal};
pub use ratio::{DriftRatio, DriftReading, DriftUnread, DriftVerdict, drift_ratio};

use crate::common::book::{Cash, Side};
use crate::common::cost::PerShare;
use crate::common::cost::admission::Expected;
use crate::common::cost::model::PricedCost;
use crate::common::cost::refit::realized;
use crate::common::journal::{self, Observation, ReadLine, RunId, SinceSchema};
use crate::common::market::{MAXIMUM_PRICE_TICKS, Price, Shares};
use crate::common::monoid::Monoid;
use crate::common::order::{ClientOrderId, EntrySpread, FillId, Marked};
use crate::common::playbook::Playbook;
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

/// A session's entry fills against what their admissions priced, in `Cash` units of share-weighted sums.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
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
}

impl Monoid for DriftTally {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        Self {
            marked: self.marked.saturating_add(other.marked),
            unmarked: self.unmarked.combine(other.unmarked),
            edge: self.edge.combine(other.edge),
            priced: self.priced.combine(other.priced),
            markout: self.markout.combine(other.markout),
        }
    }
}

impl DriftTally {
    pub fn marked(&self) -> u64 {
        self.marked
    }

    pub fn unmarked(&self) -> Unmarked {
        self.unmarked
    }

    pub fn edge(&self) -> Cash {
        self.edge
    }

    pub fn priced(&self) -> Cash {
        self.priced
    }

    pub fn markout(&self) -> Cash {
        self.markout
    }

    #[cfg(test)]
    pub(crate) fn from_parts(
        marked: u64,
        unmarked: Unmarked,
        edge: Cash,
        priced: Cash,
        markout: Cash,
    ) -> Self {
        Self {
            marked,
            unmarked,
            edge,
            priced,
            markout,
        }
    }

    /// One entry fill of `shares` on `side` at `price` under `priced`, marked out at `marked`.
    pub(crate) fn of_fill(
        priced: Priced,
        side: Side,
        shares: Shares,
        price: Price,
        marked: Marked,
    ) -> Self {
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
            Some(markout) => Self {
                marked: 1,
                unmarked: Unmarked::default(),
                edge: per_share_times(priced.edge, shares),
                priced: per_share_times(priced.exit.point(), shares),
                markout: per_share_times(markout, shares),
            },
            None => unmarked(Unmarked {
                unrealized: 1,
                ..Unmarked::default()
            }),
        }
    }
}

/// The squared distance between two amounts, in millionths squared.
fn squared(left: PerShare, right: PerShare) -> u128 {
    let distance = (i128::from(left.millionths()) - i128::from(right.millionths())).unsigned_abs();
    distance * distance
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

/// One session's drift read, journaled at its close: its forecast specification attributed from each trading run's
/// `playbook_read`, its entries' tally, and its last viability reading's valuation, `None` when none was journaled.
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
    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn model(&self) -> &SinceSchema<DriftModel> {
        &self.model
    }

    pub fn tally(&self) -> &DriftTally {
        &self.tally
    }

    pub fn unread(&self) -> u64 {
        self.unread
    }

    #[cfg(test)]
    pub(crate) fn from_parts(
        session: SessionDate,
        model: SinceSchema<DriftModel>,
        tally: DriftTally,
        valued: Option<Valued>,
        unread: u64,
    ) -> Self {
        Self {
            session,
            model,
            tally,
            valued,
            unread,
        }
    }
}

/// What a run's journaled `playbook_read` parsed into.
enum RunPlaybook {
    Parsed(BTreeSet<DriftKey>),
    Unreadable,
}

/// Attributes a session's `DriftModel` from the `playbook_read` records of runs whose admitted entries filled, falling
/// back to all runs that journaled a `playbook_read` when no admitted entry filled.
fn attribute_model(
    filled_runs: &BTreeSet<RunId>,
    run_playbooks: &BTreeMap<RunId, RunPlaybook>,
) -> DriftModel {
    if !filled_runs.is_empty() {
        let mut keys = BTreeSet::new();
        let mut unreadable = false;
        for run_id in filled_runs {
            match run_playbooks.get(run_id) {
                None => {
                    return DriftModel::Unkeyed {
                        unkeyed: DriftUnkeyed::PlaybookAbsent,
                    };
                }
                Some(RunPlaybook::Unreadable) => unreadable = true,
                Some(RunPlaybook::Parsed(run_keys)) => keys.extend(run_keys.iter().cloned()),
            }
        }
        if unreadable {
            return DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::PlaybookUnreadable,
            };
        }
        return DriftModel::of(keys);
    }
    if run_playbooks.is_empty() {
        return DriftModel::Unkeyed {
            unkeyed: DriftUnkeyed::PlaybookAbsent,
        };
    }
    let mut keys = BTreeSet::new();
    for parsed in run_playbooks.values() {
        match parsed {
            RunPlaybook::Unreadable => {
                return DriftModel::Unkeyed {
                    unkeyed: DriftUnkeyed::PlaybookUnreadable,
                };
            }
            RunPlaybook::Parsed(run_keys) => keys.extend(run_keys.iter().cloned()),
        }
    }
    DriftModel::of(keys)
}

/// The drift read of `session` from its journal `lines`: an order journaled with the admission that licensed it is that
/// admission's entry, each of its fills is read at its markout (a markout read or missed by a run that resumed the
/// session standing over one an earlier run ended unread), and the session's forecast specification is attributed from
/// the `playbook_read` records of the runs whose admitted entries filled.
pub fn drift(session: SessionDate, lines: &[ReadLine]) -> DriftRead {
    let mut run_playbooks: BTreeMap<RunId, RunPlaybook> = BTreeMap::new();
    let mut entries: BTreeMap<ClientOrderId, (RunId, Side, Priced)> = BTreeMap::new();
    let mut fills: BTreeMap<FillId, (Side, Priced, Shares, Price)> = BTreeMap::new();
    let mut filled_runs: BTreeSet<RunId> = BTreeSet::new();
    let mut markouts: BTreeMap<FillId, Marked> = BTreeMap::new();
    let mut tally = DriftTally::empty();
    let mut valued: Option<Valued> = None;
    let unread = journal::observations(lines, |line, observation| match observation {
        Observation::PlaybookRead(playbook_read) => {
            let parsed = match Playbook::parse(playbook_read.contents()) {
                Ok(playbook) => RunPlaybook::Parsed(DriftKey::of_playbook(&playbook)),
                Err(_) => RunPlaybook::Unreadable,
            };
            run_playbooks.insert(line.run_id(), parsed);
        }
        Observation::OrderSubmitted(submitted) => match submitted.entry_spread() {
            SinceSchema::Recorded(EntrySpread::Admitted(entry)) => match entry.priced() {
                SinceSchema::Recorded(priced) => {
                    entries.insert(
                        submitted.client_order_id(),
                        (line.run_id(), submitted.side(), priced),
                    );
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
            if let Some(&(order_run, side, priced)) = entries.get(&filled.client_order_id()) {
                let entry = (side, priced, filled.shares(), filled.price());
                fills.insert(filled.fill_id().clone(), entry);
                filled_runs.insert(order_run);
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
        | Observation::TradedSessionsUnlisted(_)
        | Observation::LossAttributed(_)
        | Observation::LiveRecordRead(_)
        | Observation::SessionClosed(_) => {}
    });
    let mut unmarked = 0_u64;
    for (fill, (side, priced, shares, price)) in fills {
        match markouts.get(&fill) {
            Some(marked) => {
                tally = tally.combine(DriftTally::of_fill(priced, side, shares, price, *marked));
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
        model: SinceSchema::Recorded(attribute_model(&filled_runs, &run_playbooks)),
        tally: tally.combine(unjournaled),
        valued,
        unread,
    }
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
    use uuid::Uuid;

    use super::*;
    use crate::common::book::{Book, Fill, ValuationRefusal};
    use crate::common::decision::CalibrationSlope;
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
    use crate::common::playbook::PlaybookRead;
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

    fn forecast_playbook(
        name: &str,
        version: u32,
        horizon_seconds: u32,
        slope: f64,
    ) -> Observation {
        let digest = "a".repeat(64);
        let toml = format!(
            r#"roll_off_minutes = 5

[[entries]]
from = "09:30"
until = "16:00"
strategy = {{ kind = "forecast", model = "{name}", scorer = "ridge", calibration_slope = {slope}, horizon_seconds = {horizon_seconds}, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }}
note = "test"

[cost]
name = "spread_deciles"
version = 1
sha256 = "{digest}"

[[models]]
name = "{name}"
version = {version}
manifest_sha256 = "{digest}"
"#
        );
        Observation::PlaybookRead(PlaybookRead::new(toml))
    }

    fn flat_playbook() -> Observation {
        let digest = "a".repeat(64);
        let toml = format!(
            r#"roll_off_minutes = 5

[[entries]]
from = "09:30"
until = "16:00"
strategy = {{ kind = "flat" }}
note = "wind down"

[cost]
name = "spread_deciles"
version = 1
sha256 = "{digest}"
"#
        );
        Observation::PlaybookRead(PlaybookRead::new(toml))
    }

    fn drift_key(name: &str, version: u32, horizon: u32, slope: f64) -> DriftKey {
        DriftKey::new(
            ModelKey::new(
                ModelName::new(name).unwrap(),
                NonZeroU32::new(version).unwrap(),
            ),
            NonZeroU32::new(horizon).unwrap(),
            CalibrationSlope::new(slope).unwrap(),
        )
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

    /// Built field by field rather than through `combine`, so the law test does not lean on what it checks.
    fn any_tally() -> impl Strategy<Value = DriftTally> {
        (
            0u64..100,
            [0u64..100, 0u64..100, 0u64..100, 0u64..100, 0u64..100],
            -1_000_000i128..1_000_000,
            0i128..1_000_000,
            -1_000_000i128..1_000_000,
        )
            .prop_map(|(marked, causes, edge, priced, markout)| DriftTally {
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
            })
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

    /// A predated `drift_read` JSON record without `model` decodes as `SinceSchema::Predated` and omits `model` when
    /// re-serialized (`skip_serializing_if`).
    #[test]
    fn test_a_predated_drift_read_decodes_and_reserializes_without_model() {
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
        let decoded: DriftRead = serde_json::from_value(predated_json.clone()).unwrap();
        assert_eq!(decoded.model(), &SinceSchema::Predated);
        let rewritten = serde_json::to_value(&decoded).unwrap();
        assert_eq!(rewritten, predated_json);
        assert!(rewritten.get("model").is_none());
    }

    /// An order journaled with the admission that licensed it is that admission's entry, and its forecast
    /// specification is attributed from its run's `playbook_read`.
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
            (first, forecast_playbook("short_ridge", 1, 900, 0.5)),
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
            drift(day(), &lines),
            DriftRead {
                session: day(),
                model: SinceSchema::Recorded(DriftModel::Keyed {
                    key: drift_key("short_ridge", 1, 900, 0.5),
                }),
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
                },
                valued: Some(Valued {
                    net: Some(Cash::from_units(9_000)),
                    admitted: AdmittedCount::Session(3),
                }),
                unread: 0,
            }
        );
    }

    /// Intraday playbook switches attribute strictly from the runs that actually filled admitted entries: a flat
    /// afternoon wind-down preserves the morning forecast key, switching to a second forecast model that also fills
    /// records `MultipleModels`, and absent or unreadable playbooks record their own unkeyed causes.
    #[test]
    fn test_intraday_playbook_changes_attribute_from_journaled_playbooks() {
        let (first, second) = (run(1), run(2));
        let flat = Book::default();
        let horizon = Marked::Read {
            quote: touch(50_020_000, 50_030_000),
        };
        let fill_one = filled(first, 0, "f1", 10, 50_010_000);
        let fill_two = filled(second, 0, "f2", 10, 50_010_000);

        // Run 1 trades short_ridge v1; Run 2 winds down under Flat (no admitted entry fills) -> stays keyed to v1.
        let wind_down = lines(vec![
            (first, forecast_playbook("short_ridge", 1, 900, 0.5)),
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_one.clone())),
            (first, marked(&fill_one, horizon)),
            (second, flat_playbook()),
            (
                second,
                submitted(second, 0, &holding("AAA"), "AAA", 0, EntrySpread::Reducing),
            ),
        ]);
        assert_eq!(
            drift(day(), &wind_down).model(),
            &SinceSchema::Recorded(DriftModel::Keyed {
                key: drift_key("short_ridge", 1, 900, 0.5),
            })
        );

        // Run 1 trades short_ridge v1 and fills; Run 2 switches to short_ridge v2 and also fills -> MultipleModels.
        let switched = lines(vec![
            (first, forecast_playbook("short_ridge", 1, 900, 0.5)),
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_one.clone())),
            (first, marked(&fill_one, horizon)),
            (second, forecast_playbook("short_ridge", 2, 900, 0.5)),
            (
                second,
                submitted(second, 0, &flat, "BBB", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (second, Observation::OrderFilled(fill_two.clone())),
            (second, marked(&fill_two, horizon)),
        ]);
        assert_eq!(
            drift(day(), &switched).model(),
            &SinceSchema::Recorded(DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::MultipleModels {
                    models: MultipleModels::new(BTreeSet::from([
                        drift_key("short_ridge", 1, 900, 0.5),
                        drift_key("short_ridge", 2, 900, 0.5),
                    ]))
                    .unwrap(),
                },
            })
        );

        // Run 1 trades short_ridge v1 with fills; Run 2 has v2 but zero fills -> attributed strictly to v1.
        let unused_second = lines(vec![
            (first, forecast_playbook("short_ridge", 1, 900, 0.5)),
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_one.clone())),
            (first, marked(&fill_one, horizon)),
            (second, forecast_playbook("short_ridge", 2, 900, 0.5)),
        ]);
        assert_eq!(
            drift(day(), &unused_second).model(),
            &SinceSchema::Recorded(DriftModel::Keyed {
                key: drift_key("short_ridge", 1, 900, 0.5),
            })
        );

        // Fills from a run with no PlaybookRead -> PlaybookAbsent.
        let absent = lines(vec![
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_one.clone())),
            (first, marked(&fill_one, horizon)),
        ]);
        assert_eq!(
            drift(day(), &absent).model(),
            &SinceSchema::Recorded(DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::PlaybookAbsent,
            })
        );

        // Unreadable PlaybookRead -> PlaybookUnreadable.
        let unreadable = lines(vec![
            (
                first,
                Observation::PlaybookRead(PlaybookRead::new("not valid toml {{{".to_string())),
            ),
            (
                first,
                submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
            ),
            (first, Observation::OrderFilled(fill_one)),
        ]);
        assert_eq!(
            drift(day(), &unreadable).model(),
            &SinceSchema::Recorded(DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::PlaybookUnreadable,
            })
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
                (first, flat_playbook()),
                (
                    first,
                    submitted(first, 0, &flat, "AAA", 10, admitted(15_000, 5_000, 2_000)),
                ),
                (first, Observation::OrderFilled(resumed.clone())),
                (first, Observation::OrderFilled(kept.clone())),
            ];
            observations.extend(markouts);
            let tally = drift(day(), &lines(observations)).tally;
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
            &lines(vec![
                (run(1), flat_playbook()),
                (run(1), viability(9_000, 3, resumed)),
            ]),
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

    /// A session with no journal lines reads `PlaybookAbsent`, no valuation, and an empty tally; one with a flat
    /// playbook reads `Unforecast`.
    #[test]
    fn test_a_session_with_no_reading_reads_no_valuation() {
        let empty = drift(day(), &[]);
        assert_eq!(
            empty,
            DriftRead {
                session: day(),
                model: SinceSchema::Recorded(DriftModel::Unkeyed {
                    unkeyed: DriftUnkeyed::PlaybookAbsent,
                }),
                tally: DriftTally::empty(),
                valued: None,
                unread: 0,
            }
        );
        let flat = drift(day(), &lines(vec![(run(1), flat_playbook())]));
        assert_eq!(
            flat.model(),
            &SinceSchema::Recorded(DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::Unforecast,
            })
        );
        assert_eq!(
            serde_json::to_value(Observation::DriftRead(empty)).unwrap()["payload"]["valued"],
            serde_json::Value::Null
        );
    }

    /// A line that does not read is counted, so a partial journal never reads as a whole one.
    #[test]
    fn test_an_unreadable_line_is_counted() {
        let lines = [read_one(1, "not a journal line")];
        assert_eq!(drift(day(), &lines).unread, 1);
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
        assert_eq!(drift(day(), &mixed).unread, 4);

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

    /// The `drift` view's fixture is these reads as journaled: a session's earlier and later reads, an unforecast
    /// resumed session, and a three-fill session, so the view is tested against the payload the trader writes.
    #[test]
    fn test_the_view_fixture_is_the_journaled_payload() {
        let first = run(1);
        let flat = Book::default();
        let entry = filled(first, 0, "entry", 100, 50_010_000);
        let missed = filled(first, 0, "missed", 5, 50_012_000);
        let ended = filled(first, 0, "ended", 5, 50_012_000);
        let one_sided = filled(first, 0, "one_sided", 5, 50_012_000);
        let unjournaled = filled(first, 0, "unjournaled", 5, 50_012_000);
        let horizon = Marked::Read {
            quote: touch(50_020_000, 50_030_000),
        };
        let entered = vec![
            (first, forecast_playbook("short_ridge", 1, 900, 0.5)),
            (
                first,
                submitted(first, 0, &flat, "AAA", 100, admitted(20_000, 5_000, 2_000)),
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
            (first, Observation::OrderFilled(unjournaled)),
        ];
        let mut later = entered.clone();
        later.push((first, viability(3_000_000_000_000, 4, Coverage::Session)));
        let mut lines_later = lines(later);
        lines_later.push(read_one(99, "not a journal line"));
        let resumed = vec![
            (first, flat_playbook()),
            (
                first,
                viability(-1_000_000_000_000, 2, Coverage::ResumedAt(at("15:00:00"))),
            ),
        ];
        let fill_one = filled(first, 0, "m1", 10, 50_000_000);
        let fill_two = filled(first, 1, "m2", 20, 50_000_000);
        let fill_three = filled(first, 2, "m3", 10, 50_000_000);
        let three_fills = vec![
            (first, forecast_playbook("short_ridge", 1, 900, 0.5)),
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
            drift(session(2), &lines(entered)),
            drift(session(2), &lines_later),
            drift(session(3), &lines(resumed)),
            drift(session(4), &lines(three_fills)),
        ]
        .map(Observation::DriftRead)
        .map(|read| serde_json::to_value(read).unwrap()["payload"].clone());
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/drift_reads.json")).unwrap();
        assert_eq!(serde_json::Value::Array(reads.to_vec()), fixture);
    }

    /// A decision journaled with its couplings fallen back, its relaxation capped, or its delta refused inside its floor,
    /// as the journal writes each.
    fn mechanism(raw: &str, fallback: bool, capped: bool, refused: bool) -> Observation {
        use crate::common::cost::admission::DeltaRefusal;
        use crate::common::couplings::{CouplingsReading, PricingRefusal};
        use crate::common::strategy::Unlicensed;

        let Observation::TargetDecided(decision) = decided(raw, Forecast::new(per_share(1), None))
        else {
            unreachable!("a decision fixture")
        };
        let decision = match fallback {
            true => decision.with_couplings(CouplingsReading::Fallback {
                cause: PricingRefusal::IndexUnread,
            }),
            false => decision,
        };
        let mut value = serde_json::to_value(&decision).unwrap();
        // A capped relaxation and a licence each come only with a solution, so either replaces the refusal with one.
        if capped || refused {
            let object = value.as_object_mut().unwrap();
            assert!(object.remove("refused").is_some(), "{object:?}");
            let relaxation = match capped {
                true => serde_json::json!({"capped": {"sweeps": 256}}),
                false => serde_json::json!({"converged": {"sweeps": 1}}),
            };
            object.insert(
                "solution".to_string(),
                serde_json::json!({
                    "target": {},
                    "cuts": [],
                    "risk": {"capped": {"per_name": "5", "gross": "7"}},
                    "relaxation": relaxation,
                }),
            );
        }
        if refused {
            let refusal = Unlicensed::Refused(DeltaRefusal::InsideFloor {
                net: Cash::from_units(1),
                quadrature_floor: Cash::from_units(2),
            });
            value.as_object_mut().unwrap().insert(
                "licensed".to_string(),
                serde_json::json!({"target": {}, "licensing": {"unlicensed": refusal}}),
            );
        }
        Observation::TargetDecided(serde_json::from_value(value).unwrap())
    }

    /// A viability reading netting `net` units over one admission and two candidates the tally priced and did not
    /// admit, which no cause counts, since a candidate priced past its floor may still trade nothing.
    fn viable(net: i128) -> Observation {
        use crate::common::decision::assess;
        use crate::common::decision::fixtures::{cost, model, read};
        let refused = 2;
        let one = assess(&model(), &cost(), &read("AAA", 1, 1.0), &mut Vec::new()).unwrap();
        let tally = (0..refused)
            .map(|_| ViabilityTally::priced(per_share(100)))
            .fold(
                ViabilityTally::admitted(&one, Shares::whole(1).unwrap()),
                ViabilityTally::combine,
            );
        let line = IsoLine::new(Cash::from_units(1), DollarVolume::from_units(1)).unwrap();
        Observation::ViabilityRead(Box::new(ViabilityRead::new(
            day(),
            tally,
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
            Gross::Valued(Cash::from_units(net)),
            Fees::Modeled(ModeledFees::default()),
            line,
            None,
        )))
    }

    /// A losing session counts each cause its journal holds and is attributed to those it counted; one that lost with
    /// none counted is nominal, one that won is attributed nothing, and one no reading valued is unvalued, each with every
    /// cause keyed.
    #[test]
    fn test_a_losing_session_is_attributed_to_the_causes_its_journal_counts() {
        use crate::common::order::{BrokerFill, BrokerOrderId, FillUncosted, UncostedCause};
        use crate::common::viability::{LossAttributed, LossAttribution, LossCause};

        let fill = |filled_at: DateTime<Utc>| {
            BrokerFill::new(
                FillId::new("uncosted".to_string()),
                BrokerOrderId::new("broker-close".to_string()),
                Fill::new(
                    filled_at,
                    symbol("AAA"),
                    Side::Sell,
                    Shares::whole(1).unwrap(),
                    price(50_000_000),
                    DollarVolume::default(),
                )
                .unwrap(),
            )
        };
        let uncosted_at = |filled_at| {
            Observation::FillUncosted(FillUncosted::new(
                &fill(filled_at),
                UncostedCause::Unacknowledged,
                Vec::new(),
            ))
        };
        let uncosted = || uncosted_at(at("14:00:01"));
        let first = run(1);
        let lost = LossAttributed::of(
            day(),
            &lines(vec![
                (first, mechanism("AAA", true, true, true)),
                (first, mechanism("BBB", true, true, true)),
                (first, mechanism("CCC", false, true, true)),
                (first, mechanism("DDD", false, false, true)),
                (first, mechanism("EEE", false, false, false)),
                (first, uncosted()),
                // A fill of the session before, recovered into this journal, is not this session's cause.
                (
                    first,
                    uncosted_at(at("14:00:01") - chrono::TimeDelta::days(1)),
                ),
                (first, viable(-5)),
            ]),
        );
        let keys: Vec<LossCause> = lost.counts().keys().copied().collect();
        assert_eq!(
            keys,
            [
                LossCause::CouplingsFallback,
                LossCause::RelaxationCapped,
                LossCause::FillUncosted,
                LossCause::RefusedInsideFloor,
            ]
        );
        assert_eq!(
            lost.counts().values().copied().collect::<Vec<_>>(),
            [2, 3, 1, 4]
        );
        assert_eq!(
            (lost.net(), lost.attribution()),
            (
                Some(Cash::from_units(-5)),
                LossAttribution::Lost {
                    causes: vec![
                        LossCause::CouplingsFallback,
                        LossCause::RelaxationCapped,
                        LossCause::FillUncosted,
                        LossCause::RefusedInsideFloor,
                    ]
                }
            )
        );
        let nominal = LossAttributed::of(day(), &lines(vec![(first, viable(-5))]));
        assert_eq!(nominal.counts().len(), 4);
        assert_eq!(nominal.attribution(), LossAttribution::Nominal);
        // A lost session whose journal held an unreadable line is not nominal, since that line may have held a cause.
        let mut torn = lines(vec![(first, viable(-5))]);
        torn.extend(read("not json"));
        let unread = LossAttributed::of(day(), &torn);
        assert_eq!(unread.attribution(), LossAttribution::Unread { lines: 1 });
        // The last reading of the session is the one read, a net of zero, which is no loss.
        let won = LossAttributed::of(day(), &lines(vec![(first, viable(-5)), (first, viable(0))]));
        assert_eq!(won.attribution(), LossAttribution::Won);
        // The newest reading by timestamp is read though an older run's reading follows it, as a merge leaves them.
        let stamped = |entries: Vec<(RunId, u64, &str, Observation)>| {
            let text = entries
                .into_iter()
                .map(|(run, sequence, time, observation)| {
                    Record::new(
                        run,
                        NonZeroU64::new(sequence).unwrap(),
                        at(time),
                        None,
                        observation,
                    )
                    .encode()
                })
                .collect::<Vec<_>>()
                .join("\n");
            read(&text)
        };
        let reversed = LossAttributed::of(
            day(),
            &stamped(vec![
                (run(2), 1, "15:30:00", viable(0)),
                (first, 9, "15:00:00", viable(-5)),
            ]),
        );
        assert_eq!(
            (reversed.net(), reversed.attribution()),
            (Some(Cash::from_units(0)), LossAttribution::Won)
        );
        let unvalued = LossAttributed::of(day(), &lines(vec![(first, uncosted())]));
        assert_eq!(
            (
                unvalued.net(),
                unvalued.attribution(),
                unvalued.counts().len()
            ),
            (None, LossAttribution::Unvalued, 4)
        );
        let journaled = serde_json::to_string(&lost).unwrap();
        assert!(
            journaled.ends_with(
                r#""unread":0,"attribution":{"kind":"lost","causes":["couplings_fallback","relaxation_capped","fill_uncosted","refused_inside_floor"]}}"#
            ),
            "{journaled}"
        );
        assert_eq!(
            serde_json::from_str::<LossAttributed>(&journaled).unwrap(),
            lost
        );
    }

    #[test]
    fn test_a_loss_cause_round_trips_through_its_spelling() {
        use strum::IntoEnumIterator;

        use crate::common::viability::LossCause;

        let spellings: Vec<&str> = LossCause::iter().map(Into::into).collect();
        assert_eq!(
            spellings,
            [
                "couplings_fallback",
                "relaxation_capped",
                "fill_uncosted",
                "refused_inside_floor"
            ]
        );
        for cause in LossCause::iter() {
            assert_eq!(cause.to_string().parse::<LossCause>(), Ok(cause));
            assert_eq!(
                serde_json::to_string(&cause).unwrap(),
                format!("\"{cause}\"")
            );
        }
    }
}
