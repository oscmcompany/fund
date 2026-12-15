//! The account's capital: the flows Alpaca reports, the founders' attribution of each, and the unit ledger folded from
//! them and the equity each session's runs observed. Trading moves the price per unit; flows move the count.

mod attribution;
mod flow;
mod ledger;

pub use attribution::{
    AttributedFlow, Attribution, AttributionRefusal, Founder, FounderRefusal, Inception, Unmatched,
};
pub use flow::{
    CapitalFlow, FlowId, FlowIdRefusal, FlowKind, FlowRefusal, ReportedSign, UnmodelledCapital,
    UnmodelledKind,
};
pub use ledger::{
    Backfill, BackfillRefusal, EquityObserved, Folded, Ledger, LedgerFolded, LedgerRefusal,
    LedgerRow, Observer, UNIT_SCALE, Units, base_unit_value, fold,
};

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::journal::{Observation, ReadLine};
use crate::common::time::SessionDate;

/// Why a session's books were not kept, as journaled; a run that journals one fails, which raises the host's alarm.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum BooksRefusal {
    #[error("the account's equity was not read: {cause}")]
    EquityUnread { cause: String },
    #[error("the account's flows were not read: {cause}")]
    FlowsUnread { cause: String },
    /// Capital moved by an activity the ledger does not model, which it will not read as return.
    #[error("{} activities moved capital the ledger does not model", .unmodelled.len())]
    CapitalUnmodelled { unmodelled: Vec<UnmodelledCapital> },
    #[error("the attribution file was not read: {cause}")]
    AttributionUnread { cause: String },
    #[error("{0}")]
    Attribution(AttributionRefusal),
    #[error("{0}")]
    Unmatched(Unmatched),
    #[error("the shipped journals were not listed: {cause}")]
    JournalsUnlisted { cause: String },
    #[error("the journal of {session} did not read: {cause}")]
    JournalUnread { session: SessionDate, cause: String },
    #[error("the {event_type} record was not journaled: {cause}")]
    JournalUnwritten { event_type: String, cause: String },
    #[error("the calendar from inception was not read: {cause}")]
    CalendarUnread { cause: String },
    #[error("{0}")]
    Ledger(LedgerRefusal),
}

/// Every external flow Alpaca reported for the account when read, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapitalFlowsRead {
    flows: Vec<CapitalFlow>,
}

/// A session whose books were not kept, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRefused {
    session: SessionDate,
    cause: BooksRefusal,
}

/// What the ledger folds, read from the journals: each session's equity a run observed, each an operator backfilled,
/// and every distinct flow a read reported, so two reads disagreeing over one id reach the fold to be refused.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournaledBooks {
    observed: BTreeMap<SessionDate, EquityObserved>,
    backfilled: BTreeMap<SessionDate, EquityObserved>,
    flows: Vec<CapitalFlow>,
}

impl JournaledBooks {
    /// Reads `session`'s trader journal, oldest line first: a later run's equity replaces an earlier one's, and an
    /// operator's equity there is not read, since no run writes one.
    pub fn read_trader(&mut self, session: SessionDate, lines: &[ReadLine]) {
        for line in lines {
            match typed(line) {
                Some(Observation::EquityObserved(observed)) => match observed.observer() {
                    Observer::Run(_) => {
                        self.observed.insert(session, observed);
                    }
                    Observer::Operator(_) => {}
                },
                Some(Observation::CapitalFlowsRead(read)) => {
                    for flow in read.flows {
                        if !self.flows.contains(&flow) {
                            self.flows.push(flow);
                        }
                    }
                }
                Some(_) | None => {}
            }
        }
    }

    /// Reads an operator's journal, oldest first: each backfill keyed by the session it names, a later replacing an
    /// earlier; a run's equity there is not read, since no operator observes one.
    pub fn read_operator(&mut self, lines: &[ReadLine]) {
        let equity = lines.iter().filter_map(|line| match typed(line) {
            Some(Observation::EquityObserved(observed)) => Some(observed),
            Some(_) | None => None,
        });
        for observed in equity {
            match observed.observer() {
                Observer::Operator(_) => {
                    self.backfilled.insert(observed.session(), observed);
                }
                Observer::Run(_) => {}
            }
        }
    }

    /// Each session's equity: the one a run observed, else an operator's backfill, so a backfill never displaces a run.
    pub fn equity(&self) -> BTreeMap<SessionDate, EquityObserved> {
        let mut equity = self.backfilled.clone();
        equity.extend(self.observed.clone());
        equity
    }

    /// Every distinct flow read, in the order first read.
    pub fn flows(&self) -> &[CapitalFlow] {
        &self.flows
    }
}

/// The observation `line` holds, `None` when it does not read.
fn typed(line: &ReadLine) -> Option<Observation> {
    match line {
        ReadLine::Read(line) => line.typed().ok(),
        ReadLine::Unreadable { .. } => None,
    }
}

impl CapitalFlowsRead {
    pub fn new(flows: Vec<CapitalFlow>) -> Self {
        Self { flows }
    }
}

impl LedgerRefused {
    pub fn new(session: SessionDate, cause: BooksRefusal) -> Self {
        Self { session, cause }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use chrono::{NaiveDate, NaiveTime};

    use super::*;
    use crate::common::book::Cash;
    use crate::common::journal::{Record, RunId, read_one};
    use crate::common::standing::SessionEnding;
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::{TradingCalendar, TradingSession};

    const CLOSED: SessionEnding = SessionEnding::ToTheClose;

    /// January 2027, whose 1st is a Friday; weekends and the 1st do not trade.
    fn day(of: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, of).unwrap())
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    fn calendar() -> TradingCalendar {
        let (open, close) = (
            NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        let sessions = (2..=31)
            .map(day)
            .filter(|session| !session.is_weekend())
            .map(|session| TradingSession::new(session, open, close).unwrap())
            .collect();
        TradingCalendar::new(sessions, SessionRange::new(day(1), day(31)).unwrap()).unwrap()
    }

    /// The `sequence`th line of a run's journal holding `observation`.
    fn line(sequence: u64, observation: Observation) -> ReadLine {
        let record = Record::new(
            RunId::new(uuid::Uuid::nil()),
            NonZeroU64::new(sequence).unwrap(),
            day(4).regular_close(),
            None,
            observation,
        );
        read_one(1, &record.encode())
    }

    fn observed(session: SessionDate, equity: i128) -> Observation {
        Observation::EquityObserved(EquityObserved::new(
            session,
            dollars(equity),
            session.regular_close(),
            CLOSED,
        ))
    }

    fn backfilled(session: SessionDate, equity: i128) -> Observation {
        let written_at = session.plus_calendar_days(1).midnight();
        Observation::EquityObserved(
            EquityObserved::backfilled(session, dollars(equity), written_at).unwrap(),
        )
    }

    fn deposit(raw: &str, date: SessionDate, amount: i128) -> CapitalFlow {
        let id = FlowId::new(raw.to_string()).unwrap();
        CapitalFlow::new(id, FlowKind::Deposit, date, None, dollars(amount)).unwrap()
    }

    fn read(flows: &[CapitalFlow]) -> Observation {
        Observation::CapitalFlowsRead(CapitalFlowsRead::new(flows.to_vec()))
    }

    fn equity_of(books: &JournaledBooks) -> Vec<(SessionDate, i128)> {
        books
            .equity()
            .values()
            .map(|observed| {
                (
                    observed.session(),
                    observed.equity().units() / Cash::PER_DOLLAR,
                )
            })
            .collect()
    }

    #[test]
    fn test_the_equity_is_the_sessions_last_observation() {
        let mut books = JournaledBooks::default();
        books.read_trader(day(4), &[]);
        assert_eq!(equity_of(&books), []);
        books.read_trader(
            day(4),
            &[
                line(1, observed(day(4), 1000)),
                line(2, observed(day(4), 1050)),
            ],
        );
        assert_eq!(equity_of(&books), [(day(4), 1050)]);
    }

    /// A backfill fills only a session no run observed, and each producer's journal is read only for what it writes.
    #[test]
    fn test_a_backfill_fills_only_a_session_no_run_observed() {
        let mut books = JournaledBooks::default();
        books.read_trader(
            day(4),
            &[
                line(1, observed(day(4), 1050)),
                line(2, backfilled(day(4), 9)),
            ],
        );
        books.read_trader(day(5), &[line(1, backfilled(day(5), 9))]);
        books.read_operator(&[
            line(1, backfilled(day(4), 1000)),
            line(2, backfilled(day(6), 1100)),
            line(3, observed(day(7), 9)),
            line(4, backfilled(day(6), 1200)),
        ]);
        assert_eq!(equity_of(&books), [(day(4), 1050), (day(6), 1200)]);
    }

    /// Each read lists every flow ever reported, so a flow is folded once however many reads hold it, and two reads
    /// disagreeing over one id are both kept for the fold to refuse.
    #[test]
    fn test_each_distinct_flow_is_kept_once() {
        let mut books = JournaledBooks::default();
        books.read_trader(day(4), &[line(1, read(&[deposit("a-1", day(1), 600)]))]);
        books.read_trader(
            day(5),
            &[line(
                1,
                read(&[deposit("a-1", day(1), 600), deposit("b-1", day(5), 400)]),
            )],
        );
        books.read_trader(day(6), &[line(1, read(&[deposit("b-1", day(5), 500)]))]);
        let flows: Vec<(&str, i128)> = books
            .flows()
            .iter()
            .map(|flow| (flow.id().as_str(), flow.amount().units() / Cash::PER_DOLLAR))
            .collect();
        assert_eq!(flows, [("a-1", 600), ("b-1", 400), ("b-1", 500)]);
    }

    /// The backfill's wire form: a run's ending is written as before, an operator's as `backfilled`, and each reads
    /// back to itself.
    #[test]
    fn test_a_backfill_is_written_where_a_run_writes_its_ending() {
        let run = EquityObserved::new(day(4), dollars(1), day(4).regular_close(), CLOSED);
        let operator =
            EquityObserved::backfilled(day(5), dollars(1), day(5).regular_close()).unwrap();
        let written = [
            serde_json::to_string(&run).unwrap(),
            serde_json::to_string(&operator).unwrap(),
        ];
        assert_eq!(
            written,
            [
                r#"{"session":"2027-01-04","equity":"1000000000000","observed_at":"2027-01-04T21:00:00Z","ending":"to_the_close"}"#,
                r#"{"session":"2027-01-05","equity":"1000000000000","observed_at":"2027-01-05T21:00:00Z","ending":"backfilled"}"#,
            ]
        );
        assert_eq!(
            serde_json::from_str::<EquityObserved>(&written[0]).unwrap(),
            run
        );
        assert_eq!(
            serde_json::from_str::<EquityObserved>(&written[1]).unwrap(),
            operator
        );
        let held = r#"{"session":"2027-01-04","equity":"1","observed_at":"2027-01-04T21:00:00Z","ending":{"held_at_the_close":{"positions":2}}}"#;
        assert_eq!(
            serde_json::from_str::<EquityObserved>(held)
                .unwrap()
                .observer(),
            Observer::Run(SessionEnding::HeldAtTheClose { positions: 2 })
        );
        let unknown = written[1].replace("backfilled", "guessed");
        assert!(serde_json::from_str::<EquityObserved>(&unknown).is_err());
        let early = "2027-01-05T20:59:59Z".parse().unwrap();
        assert_eq!(
            EquityObserved::backfilled(day(5), dollars(1), early),
            Err(BackfillRefusal::NotClosed {
                session: day(5),
                written_at: early
            })
        );
    }

    /// A day no run observed refuses the ledger folded from the trader's journals, and an operator's backfill of that
    /// day, read from its own journal, lets it fold: $600 and $400 open 10.5 units at $100 on the 4th, the 5th's
    /// backfilled $1,155 prices a unit at $110, and the $110 founder-b deposits on the 6th buys exactly one.
    #[test]
    fn test_a_missed_day_refuses_the_ledger_until_an_operator_backfills_it() {
        let opening = [deposit("a-1", day(1), 600), deposit("b-1", day(2), 400)];
        let mut later = opening.to_vec();
        later.push(deposit("b-2", day(6), 110));
        let mut books = JournaledBooks::default();
        books.read_trader(
            day(4),
            &[line(1, read(&opening)), line(2, observed(day(4), 1050))],
        );
        books.read_trader(day(5), &[]);
        books.read_trader(
            day(6),
            &[line(1, read(&later)), line(2, observed(day(6), 1265))],
        );
        let attribution = Attribution::parse(
            "inception = 2027-01-04\n\
             [[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\
             [[flow]]\nid = \"b-1\"\nfounder = \"founder-b\"\n\
             [[flow]]\nid = \"b-2\"\nfounder = \"founder-b\"\n",
        )
        .unwrap();
        let folded = |books: &JournaledBooks| {
            let attributed = attribution.attribute(books.flows()).unwrap();
            fold(
                &attributed,
                attribution.inception(),
                &books.equity(),
                &calendar(),
                day(6),
            )
        };
        assert_eq!(
            folded(&books),
            Err(LedgerRefusal::EquityMissing { session: day(5) })
        );
        books.read_operator(&[line(1, backfilled(day(5), 1155))]);
        let ledger = match folded(&books) {
            Ok(Ledger::Folded(ledger)) => ledger,
            other => panic!("{other:?}"),
        };
        let holdings: Vec<(&str, i128)> = ledger
            .holdings()
            .iter()
            .map(|(founder, units)| (founder.as_str(), units.millionths()))
            .collect();
        assert_eq!(
            holdings,
            [("founder-a", 6_300_000), ("founder-b", 5_200_000)]
        );
        let rows: Vec<(SessionDate, i128, i128)> = ledger
            .rows()
            .iter()
            .map(|row| {
                (
                    row.session(),
                    row.equity().units() / Cash::PER_DOLLAR,
                    row.units().millionths(),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (day(4), 1050, 10_500_000),
                (day(5), 1155, 10_500_000),
                (day(6), 1265, 11_500_000)
            ]
        );
    }
}
