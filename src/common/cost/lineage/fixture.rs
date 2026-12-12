//! Shared lineage simulator and test fixtures: a synthetic cost model, run journals, and single- or two-host
//! refit sequences written under the lineage rule.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroU64};

use chrono::{DateTime, NaiveDate, Utc};
use uuid::Uuid;

use super::{Followed, Journaled, follow};
use crate::common::book::{Book, Fill, Side};
use crate::common::cost::PerShare;
use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
use crate::common::cost::model::{CostBasis, CostEstimate, CostKey, CostModel, CostPin};
use crate::common::cost::refit::{Reach, RefitRefusal, Refitting};
use crate::common::drift::priced_fixture;
use crate::common::journal::{Observation, ReadLine, Record, RunId, read};
use crate::common::learning::registry::ModelName;
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::state::LastQuote;
use crate::common::market::{DollarVolume, Dollars, Price, Shares, Symbol};
use crate::common::monoid::concatenate;
use crate::common::order::{
    AdmittedEntry, ClientOrderId, DecisionQuote, EntrySpread, FillId, OrderFilled, OrderRequest,
    OrderSubmitted, Pricing,
};
use crate::common::strategy::{Target, orders};
use crate::common::time::SessionDate;

pub(crate) fn per_share(millionths: i64) -> PerShare {
    PerShare::from_millionths(millionths).unwrap()
}

pub(crate) fn price(millionths: i64) -> Price {
    Price::from_ticks(millionths).unwrap()
}

pub(crate) fn symbol() -> Symbol {
    Symbol::new("AAA").unwrap()
}

pub(crate) fn run(id: u128) -> RunId {
    RunId::new(Uuid::from_u128(id))
}

pub(crate) fn session(day: u32) -> SessionDate {
    SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
}

pub(crate) fn name() -> ModelName {
    ModelName::new("by_name").unwrap()
}

pub(crate) fn key(version: u32) -> CostKey {
    CostKey::new(name(), NonZeroU32::new(version).unwrap())
}

pub(crate) fn version(number: u32) -> NonZeroU32 {
    NonZeroU32::new(number).unwrap()
}

pub(crate) fn at() -> DateTime<Utc> {
    "2026-10-06T15:00:00Z".parse().unwrap()
}

pub(crate) fn model() -> CostModel {
    let free = FeeRegime::CommissionFree {
        regulatory: RegulatoryFees::new(Dollars::from_millionths(0), per_share(0)).unwrap(),
    };
    let costs = [1_000, 3_000].repeat(10);
    CostModel::new(
        CostBasis::ByName(BTreeMap::from([(
            symbol(),
            concatenate(
                costs
                    .into_iter()
                    .map(|cost| CostEstimate::of(per_share(cost))),
            ),
        )])),
        free,
    )
}

/// The operator's uploaded root, version 1, and its pin.
pub(crate) fn root() -> ((CostKey, Vec<u8>), CostPin) {
    let bytes = model().encode();
    let pin = CostPin::of(key(1), &bytes);
    ((key(1), bytes), pin)
}

/// The journal of `day` holding `lines`, as the refit reads it.
pub(crate) fn journal(day: u32, lines: &[String]) -> (SessionDate, Vec<ReadLine>) {
    (session(day), read(&lines.join("\n")))
}

pub(crate) fn line(run: RunId, sequence: u64, observation: Observation) -> String {
    Record::new(
        run,
        NonZeroU64::new(sequence).unwrap(),
        at(),
        None,
        observation,
    )
    .encode()
}

/// One run's journal: an entry into AAA admitted at a 2 cent spread, then its exit at that touch filled at the
/// mirror of each of `prices` about the mid, so each fill costs what a buy at its price would.
pub(crate) fn run_lines(id: RunId, prices: &[i64]) -> Vec<String> {
    let quote = StandingQuote::new(
        at(),
        price(50_000_000),
        price(50_020_000),
        Shares::whole(1).unwrap(),
        Shares::whole(1).unwrap(),
    )
    .unwrap();
    let decision = DecisionQuote::Quoted(LastQuote::of_standing(&quote));
    let submitted = |book: &Book, target: BTreeMap<Symbol, Shares>, sequence, spread| {
        let order = orders(book, &Target::new(target)).remove(0);
        let pricing = Pricing::of(&order, decision).unwrap();
        let request = OrderRequest::priced(order, ClientOrderId::new(id, sequence), pricing);
        Observation::OrderSubmitted(OrderSubmitted::of(&request, decision, spread))
    };
    let held = BTreeMap::from([(symbol(), Shares::whole(1).unwrap())]);
    let entry = submitted(
        &Book::default(),
        held,
        0,
        EntrySpread::Admitted(AdmittedEntry::new(
            Spread::from_ticks(20_000),
            priced_fixture(20_000, 5_000, 1_000),
        )),
    );
    let bought = Fill::new(
        at(),
        symbol(),
        Side::Buy,
        Shares::whole(1).unwrap(),
        price(50_020_000),
        DollarVolume::default(),
    )
    .unwrap();
    let exit = submitted(
        &Book::of(&bought),
        BTreeMap::new(),
        1,
        EntrySpread::Reducing,
    );
    let fills = prices.iter().enumerate().map(|(index, ticks)| {
        let filled = OrderFilled::new(
            ClientOrderId::new(id, 1),
            FillId::new(format!("fill-{index}")),
            at(),
            Shares::whole(1).unwrap(),
            price(100_020_000 - ticks),
        );
        line(id, index as u64 + 3, Observation::OrderFilled(filled))
    });
    [line(id, 1, entry), line(id, 2, exit)]
        .into_iter()
        .chain(fills)
        .collect()
}

/// A lineage as the trader's refit writes it: the stored versions, root first, each session's journal lines as the
/// hosts that wrote them together hold them, and each host's own.
#[derive(Debug, Clone)]
pub(crate) struct Written {
    stored: Vec<(CostKey, Vec<u8>)>,
    sessions: Vec<Vec<String>>,
    hosts: Vec<[Vec<String>; 2]>,
}

impl Written {
    pub(crate) fn stored(&self) -> &[(CostKey, Vec<u8>)] {
        &self.stored
    }

    pub(crate) fn sessions(&self) -> &[Vec<String>] {
        &self.sessions
    }

    pub(crate) fn hosts(&self) -> &[[Vec<String>; 2]] {
        &self.hosts
    }

    pub(crate) fn journaled(&self) -> Journaled {
        journaled_of(self.sessions())
    }

    /// What `host`'s own journals hold, as a host that read no other's would follow from.
    pub(crate) fn journaled_by(&self, host: usize) -> Journaled {
        let own: Vec<Vec<String>> = self.hosts().iter().map(|by| by[host].clone()).collect();
        journaled_of(&own)
    }

    pub(crate) fn pin(&self, index: usize) -> CostPin {
        let (key, bytes) = &self.stored()[index];
        CostPin::of(key.clone(), bytes)
    }
}

/// What the journals of `sessions`, the first on 2026-10-01, hold.
pub(crate) fn journaled_of(sessions: &[Vec<String>]) -> Journaled {
    concatenate(sessions.iter().enumerate().map(|(day, lines)| {
        let (session, lines) = journal(day as u32 + 1, lines);
        Journaled::of(session, &lines)
    }))
}

/// `followed`'s refit on `day` into the version after the newest of `stored`, journaled at that day's midnight.
pub(crate) fn refit_on(
    followed: &Followed,
    stored: &[(CostKey, Vec<u8>)],
    reach: Reach,
    journals: &[(SessionDate, Vec<ReadLine>)],
    day: u32,
) -> Result<Refitting, RefitRefusal> {
    let newest = stored
        .iter()
        .map(|(key, _)| key)
        .max_by_key(|key| key.version())
        .expect("a lineage stores its root");
    followed.next_version(
        newest,
        reach,
        BTreeSet::new(),
        journals,
        session(day),
        session(day).midnight(),
    )
}

/// Runs that follow the lineage at once, each its host, 0 or 1, and its fill prices.
pub(crate) type Wave = Vec<(usize, Vec<i64>)>;

/// Writes `sessions`, each a list of runs' fill prices, as one host running them one after another does.
pub(crate) fn written(sessions: &[Vec<Vec<i64>>]) -> Written {
    let waves: Vec<Vec<Wave>> = sessions
        .iter()
        .map(|runs| {
            runs.iter()
                .map(|prices| vec![(0, prices.clone())])
                .collect()
        })
        .collect();
    written_by(&waves)
}

/// Writes `sessions`, each a list of waves of runs, each run its host, 0 or 1, and its fill prices, as the trader
/// does under the lineage rule: every run of a wave follows the lineage at its start before any of the wave
/// refits, as hosts running at once do, and at its end refits the version it followed from the journals its walk
/// reaches into the version after the newest stored, journals the record in its host's journal and stores the
/// version unless its key is stored already, as `Bucket::create` refuses.
pub(crate) fn written_by(sessions: &[Vec<Wave>]) -> Written {
    let (root_version, root_pin) = root();
    let mut stored = vec![root_version];
    let mut journals: Vec<Vec<String>> = Vec::new();
    let mut hosts: Vec<[Vec<String>; 2]> = Vec::new();
    let mut next_run = 1;
    for (day, waves) in sessions.iter().enumerate() {
        let today = day as u32 + 1;
        let mut lines = Vec::new();
        let mut by_host: [Vec<String>; 2] = Default::default();
        for wave in waves {
            let so_far: Vec<Vec<String>> =
                journals.iter().cloned().chain([lines.clone()]).collect();
            let journaled = journaled_of(&so_far);
            let lineages: Vec<Followed> = wave
                .iter()
                .map(|_| follow(&root_pin, &stored, &journaled).unwrap())
                .collect();
            for ((host, prices), lineage) in wave.iter().zip(lineages) {
                let id = run(next_run);
                next_run += 1;
                let mut ran = run_lines(id, prices);
                let followed = Observation::CostModelFollowed(Box::new(lineage.record().clone()));
                ran.push(line(id, prices.len() as u64 + 3, followed));
                lines.extend(ran.iter().cloned());
                by_host[*host].extend(ran);
                let read: Vec<_> = journals
                    .iter()
                    .chain([&lines])
                    .enumerate()
                    .map(|(day, lines)| journal(day as u32 + 1, lines))
                    .collect();
                let reach = lineage.walk(session(today)).reach(&read);
                match refit_on(&lineage, &stored, reach, &read, today) {
                    Ok(Refitting::Next(next)) => {
                        let record = Observation::CostModelRefitted(Box::new(next.refitted));
                        let record = line(id, prices.len() as u64 + 4, record);
                        lines.push(record.clone());
                        by_host[*host].push(record);
                        if stored.iter().all(|(key, _)| *key != next.key) {
                            stored.push((next.key, next.bytes));
                        }
                    }
                    Ok(Refitting::NothingCosted { .. }) => {}
                    Err(refusal) => panic!("{refusal}"),
                }
            }
        }
        journals.push(lines);
        hosts.push(by_host);
    }
    Written {
        stored,
        sessions: journals,
        hosts,
    }
}
