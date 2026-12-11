//! What a forecast said at each read and how far it moved past its own read-to-read noise, and each session's drift
//! read: its entries' forecast and priced cost against what they marked out at, read from the session's journal.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::book::{Cash, Side};
use crate::common::cost::PerShare;
use crate::common::cost::admission::Expected;
use crate::common::cost::refit::realized;
use crate::common::journal::{Observation, ReadLine, RunId};
use crate::common::market::{MAXIMUM_PRICE_TICKS, Price, Shares, Symbol};
use crate::common::monoid::Monoid;
use crate::common::order::{ClientOrderId, FillId, Marked};
use crate::common::risk::{DecisionTrigger, SinceSchema};
use crate::common::time::SessionDate;
use crate::common::viability::per_share_times;

/// A candidate's priced terms per share: its edge net of the entry, its exit's priced cost and that cost's error, and
/// whether `PricedCost::admit` admitted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Priced {
    edge: PerShare,
    exit: PerShare,
    floor: PerShare,
    admitted: bool,
}

impl Priced {
    pub fn of(expected: &Expected, admitted: bool) -> Self {
        Self {
            edge: expected.edge(),
            exit: expected.priced().point(),
            floor: expected.priced().floor(),
            admitted,
        }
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

    /// The side an admitted forecast enters on, `None` when it was not admitted.
    pub fn admitted_side(self) -> Option<Side> {
        let admitted = self.priced.is_some_and(|priced| priced.admitted);
        match (admitted, self.forecast.cmp(&PerShare::ZERO)) {
            (true, Ordering::Greater) => Some(Side::Buy),
            (true, Ordering::Less) => Some(Side::Sell),
            (true, Ordering::Equal) | (false, _) => None,
        }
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

/// One name's forecasts over a session: the last read, the last journaled, and the read-to-read changes whose root mean
/// square is the forecast's own noise, in millionths squared.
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

/// A session's entry fills against what their admissions forecast and priced, in `Cash` units of share-weighted sums.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftTally {
    /// Entry fills whose markout read a standing quote at their decision's horizon.
    marked: u64,
    /// Entry fills whose markout was missed, ended before its horizon, never journaled, or read no standing quote.
    unmarked: u64,
    /// The admissions' edge net of the entry times the marked fills' shares.
    forecast: Cash,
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
        let sum = |left: Cash, right: Cash| Cash::from_units(left.units() + right.units());
        Self {
            marked: self.marked.saturating_add(other.marked),
            unmarked: self.unmarked.saturating_add(other.unmarked),
            forecast: sum(self.forecast, other.forecast),
            priced: sum(self.priced, other.priced),
            markout: sum(self.markout, other.markout),
        }
    }
}

/// The squared distance between two amounts, in millionths squared.
fn squared(left: PerShare, right: PerShare) -> u128 {
    let distance = (i128::from(left.millionths()) - i128::from(right.millionths())).unsigned_abs();
    distance * distance
}

impl DriftTally {
    /// One entry fill of `shares` on `side` at `price` under `priced`, marked out at `marked`.
    fn of(priced: Priced, side: Side, shares: Shares, price: Price, marked: Marked) -> Self {
        let horizon = match marked {
            Marked::Read { quote } => quote.standing(),
            Marked::Missed { .. } | Marked::Ended { .. } => None,
        };
        // The markout is the cost of filling at the horizon's mid negated, so its rounding never flatters either.
        let markout = horizon
            .and_then(|horizon| realized(side, &horizon, price).ok())
            .and_then(|cost| PerShare::ZERO.minus(cost).ok());
        match markout {
            Some(markout) => Self {
                marked: 1,
                unmarked: 0,
                forecast: per_share_times(priced.edge, shares),
                priced: per_share_times(priced.exit, shares),
                markout: per_share_times(markout, shares),
            },
            None => Self {
                unmarked: 1,
                ..Self::default()
            },
        }
    }
}

/// One session's drift read, journaled at its close: its entries' tally, and its net and admitted decisions as its last
/// viability reading valued them, `None` when none did; decay is read across sessions and never gated on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftRead {
    session: SessionDate,
    tally: DriftTally,
    net: Option<Cash>,
    admitted: u64,
    /// Lines the read could not parse or type, so a partial journal never reads as a whole one.
    unread: u64,
}

/// The drift read of `session` from its journal `lines`: an order on the side of its run's last journaled admitted
/// forecast for its name is that admission's entry, and each of its fills is read at its markout.
pub fn drift(session: SessionDate, lines: &[ReadLine]) -> DriftRead {
    let mut run: Option<RunId> = None;
    let mut admitted: BTreeMap<Symbol, (Side, Priced)> = BTreeMap::new();
    let mut entries: BTreeMap<ClientOrderId, (Side, Priced)> = BTreeMap::new();
    let mut fills: BTreeMap<FillId, (Side, Priced, Shares, Price)> = BTreeMap::new();
    let mut tally = DriftTally::empty();
    let mut valued: (Option<Cash>, u64) = (None, 0);
    let mut unread: u64 = 0;
    for line in lines {
        let line = match line {
            ReadLine::Read(line) => line,
            ReadLine::Unreadable { .. } => {
                unread = unread.saturating_add(1);
                continue;
            }
        };
        if run.replace(line.run_id()) != Some(line.run_id()) {
            admitted.clear();
        }
        let Ok(observation) = line.typed() else {
            unread = unread.saturating_add(1);
            continue;
        };
        match observation {
            Observation::TargetDecided(decided) => match (decided.trigger(), decided.forecast()) {
                (SinceSchema::Recorded(DecisionTrigger::Read { symbol, .. }), Some(read)) => {
                    let forecast = read.forecast();
                    match (forecast.admitted_side(), forecast.priced) {
                        (Some(side), Some(priced)) => {
                            admitted.insert(symbol.clone(), (side, priced));
                        }
                        (Some(_), None) | (None, _) => {
                            admitted.remove(symbol);
                        }
                    }
                }
                (SinceSchema::Recorded(DecisionTrigger::Read { .. }), None)
                | (SinceSchema::Recorded(DecisionTrigger::Bar), _)
                | (SinceSchema::Predated, _) => {}
            },
            Observation::OrderSubmitted(submitted) => match admitted.get(submitted.symbol()) {
                Some(&(side, priced)) if side == submitted.side() => {
                    entries.insert(submitted.client_order_id(), (side, priced));
                }
                Some(_) | None => {}
            },
            Observation::OrderFilled(filled) => {
                if let Some(&(side, priced)) = entries.get(&filled.client_order_id()) {
                    let entry = (side, priced, filled.shares(), filled.price());
                    fills.insert(filled.fill_id().clone(), entry);
                }
            }
            Observation::MarkoutRead(markout) => {
                if let Some((side, priced, shares, price)) = fills.remove(markout.fill_id()) {
                    let marked = DriftTally::of(priced, side, shares, price, markout.marked());
                    tally = tally.combine(marked);
                }
            }
            Observation::ViabilityRead(reading) => {
                valued = (reading.net(), reading.tally().admitted_count());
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
            | Observation::BarBuilt(_)
            | Observation::MinuteAbandoned(_)
            | Observation::PlaybookRead(_)
            | Observation::PlaybookUploaded(_)
            | Observation::ModelUploaded(_)
            | Observation::CostModelUploaded(_)
            | Observation::CostModelRefitted(_)
            | Observation::CostModelRefitRefused(_)
            | Observation::SessionHalted(_)
            | Observation::BookFlattened(_)
            | Observation::ReadsTallied(_)
            | Observation::DriftRead(_)
            | Observation::SessionClosed(_) => {}
        }
    }
    // An entry fill no markout was journaled for is counted unmarked, as one whose horizon was missed.
    let unjournaled = DriftTally {
        unmarked: u64::try_from(fills.len()).unwrap_or(u64::MAX),
        ..DriftTally::default()
    };
    let (net, admitted) = valued;
    DriftRead {
        session,
        tally: tally.combine(unjournaled),
        net,
        admitted,
        unread,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use proptest::prelude::*;
    use uuid::Uuid;

    use super::*;
    use crate::common::book::{Book, ValuationRefusal};
    use crate::common::fold::event::EventNumber;
    use crate::common::journal::{Record, read};
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::monoid::laws;
    use crate::common::order::{
        DecisionQuote, EntrySpread, MarkoutHorizon, MarkoutRead, OrderFilled, OrderRequest,
        OrderSubmitted, Pricing,
    };
    use crate::common::risk::{DecideLatency, TargetDecided};
    use crate::common::solver::Solver;
    use crate::common::strategy::{Holding, Target, orders};
    use crate::common::viability::{
        Coverage, CoverageRead, CoverageSource, Fees, Gross, IsoLine, ModeledFees, ViabilityRead,
        ViabilityTally,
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

    fn at(text: &str) -> chrono::DateTime<chrono::Utc> {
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

    fn priced(edge: i64, exit: i64, floor: i64, admitted: bool) -> Option<Priced> {
        Some(Priced {
            edge: per_share(edge),
            exit: per_share(exit),
            floor: per_share(floor),
            admitted,
        })
    }

    fn forecast(forecast: i64, priced: Option<Priced>) -> Forecast {
        Forecast::new(per_share(forecast), priced)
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

    /// An order from `run` of `shares` of `raw`, positive buying and negative selling short.
    fn submitted(run: RunId, sequence: u32, raw: &str, shares: i64) -> Observation {
        let whole = Shares::whole(shares.unsigned_abs()).unwrap();
        let holding = match shares > 0 {
            true => Holding::Long(whole),
            false => Holding::short(whole).unwrap(),
        };
        let target = Target::new(BTreeMap::from([(symbol(raw), holding)]));
        let order = orders(&Book::default(), &target).remove(0);
        let decision = touch(50_000_000, 50_020_000);
        let pricing = Pricing::of(&order, decision).unwrap();
        let request = OrderRequest::priced(order, ClientOrderId::new(run, sequence), pricing);
        Observation::OrderSubmitted(OrderSubmitted::of(
            &request,
            decision,
            EntrySpread::Unpriced,
        ))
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

    fn viability(net: i128, admitted: u64) -> Observation {
        use crate::common::decision::assess;
        use crate::common::decision::fixtures::{cost, model, read};
        let one = assess(&model(), &cost(), &read("AAA", 1, 1.0), &mut Vec::new()).unwrap();
        let tally = (0..admitted)
            .map(|_| ViabilityTally::admitted(&one, Shares::whole(1).unwrap()))
            .fold(ViabilityTally::empty(), ViabilityTally::combine);
        let line = IsoLine::new(
            Cash::from_units(1),
            crate::common::market::DollarVolume::from_units(1),
        );
        Observation::ViabilityRead(Box::new(ViabilityRead::new(
            day(),
            tally,
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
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

    /// Only an admitted forecast names a side, the side its sign says.
    #[test]
    fn test_only_an_admitted_forecast_names_its_side() {
        let sides = [
            forecast(20, priced(15, 5, 2, true)),
            forecast(-20, priced(15, 5, 2, true)),
            forecast(20, priced(15, 5, 20, false)),
            forecast(20, None),
        ]
        .map(Forecast::admitted_side);
        assert_eq!(sides, [Some(Side::Buy), Some(Side::Sell), None, None]);
    }

    /// The forecast journals beside its decision with its priced terms and why it was journaled.
    #[test]
    fn test_a_forecast_read_journals_flat_beside_its_cause() {
        let read = ForecastRead::new(
            forecast(130, priced(15, 5, 2, true)),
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
                "priced": {"edge": 15, "exit": 5, "floor": 2, "admitted": true},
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
            0u64..100,
            -1_000_000i128..1_000_000,
            0i128..1_000_000,
            -1_000_000i128..1_000_000,
        )
            .prop_map(|(marked, unmarked, forecast, priced, markout)| DriftTally {
                marked,
                unmarked,
                forecast: Cash::from_units(forecast),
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

    /// An order on the side of its run's last admitted forecast for its name is that admission's entry: a buy of AAA
    /// filled at 50.01 and marked at a 50.025 mid reads 0.015 a share on ten shares against a 0.015 edge and a 0.005
    /// exit, and its second fill missed its horizon. BBB's sell had no admission, AAA's sell came after AAA's forecast
    /// was refused, and a later run's CCC sell does not inherit the first run's CCC admission. The net and admitted
    /// decisions are the last viability reading's.
    #[test]
    fn test_a_session_reads_its_entries_against_their_admissions() {
        let (first, later) = (run(1), run(2));
        let entry = filled(first, 0, "entry", 10, 50_010_000);
        let missed = filled(first, 0, "missed", 5, 50_012_000);
        let unadmitted = filled(first, 1, "unadmitted", 10, 50_000_000);
        let exit = filled(first, 2, "exit", 10, 50_000_000);
        let inherited = filled(later, 0, "inherited", 10, 50_000_000);
        let horizon = Marked::Read {
            quote: touch(50_020_000, 50_030_000),
        };
        let missed_horizon = Marked::Missed {
            folded_through: at("14:02:00"),
        };
        let lines = lines(vec![
            (
                first,
                decided("AAA", forecast(20_000, priced(15_000, 5_000, 2_000, true))),
            ),
            (
                first,
                decided("CCC", forecast(-20_000, priced(8_000, 3_000, 1_000, true))),
            ),
            (first, submitted(first, 0, "AAA", 10)),
            (first, Observation::OrderFilled(entry.clone())),
            (first, marked(&entry, horizon)),
            (first, Observation::OrderFilled(missed.clone())),
            (first, marked(&missed, missed_horizon)),
            (first, submitted(first, 1, "BBB", -10)),
            (first, Observation::OrderFilled(unadmitted.clone())),
            (first, marked(&unadmitted, horizon)),
            (
                first,
                decided("AAA", forecast(-5_000, priced(1_000, 5_000, 2_000, false))),
            ),
            (first, submitted(first, 2, "AAA", -10)),
            (first, Observation::OrderFilled(exit.clone())),
            (first, marked(&exit, horizon)),
            (first, viability(7, 1)),
            (later, submitted(later, 0, "CCC", -10)),
            (later, Observation::OrderFilled(inherited.clone())),
            (later, marked(&inherited, horizon)),
            (later, viability(9_000, 3)),
        ]);
        let read = drift(day(), &lines);
        let ten = 10 * 1_000_000;
        assert_eq!(
            read,
            DriftRead {
                session: day(),
                tally: DriftTally {
                    marked: 1,
                    unmarked: 1,
                    forecast: Cash::from_units(15_000 * ten),
                    priced: Cash::from_units(5_000 * ten),
                    markout: Cash::from_units(15_000 * ten),
                },
                net: Some(Cash::from_units(9_000)),
                admitted: 3,
                unread: 0,
            }
        );
        assert_eq!(
            serde_json::to_value(Observation::DriftRead(read)).unwrap()["payload"],
            serde_json::json!({
                "session": "2026-10-06",
                "tally": {
                    "marked": 1,
                    "unmarked": 1,
                    "forecast": "150000000000",
                    "priced": "50000000000",
                    "markout": "150000000000",
                },
                "net": "9000",
                "admitted": 3,
                "unread": 0,
            })
        );
    }

    /// A session with nothing journaled reads an empty tally and no net.
    #[test]
    fn test_an_empty_session_reads_nothing() {
        assert_eq!(
            drift(day(), &[]),
            DriftRead {
                session: day(),
                tally: DriftTally::empty(),
                net: None,
                admitted: 0,
                unread: 0,
            }
        );
    }

    /// A line that does not read is counted, so a partial journal never reads as a whole one.
    #[test]
    fn test_an_unreadable_line_is_counted() {
        let lines = [crate::common::journal::read_one(1, "not a journal line")];
        assert_eq!(
            drift(day(), &lines),
            DriftRead {
                session: day(),
                tally: DriftTally::empty(),
                net: None,
                admitted: 0,
                unread: 1,
            }
        );
    }
}
