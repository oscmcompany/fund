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

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::common::journal::{Observation, ReadLine};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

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
    /// No equity read for `session` while `equity_observed` lines did not read, one of which may hold it.
    #[error("no equity read for {session}, and {} equity_observed lines did not read", .unreadable.len())]
    EquityUnreadable {
        session: SessionDate,
        unreadable: Vec<EquityUnreadable>,
    },
}

/// An `equity_observed` line that did not read, as written, and the session it was written in when that reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EquityUnreadable {
    written: Option<SessionDate>,
    text: String,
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

/// The equity the ledger folds, read from the journals: each session's a run observed and each an operator backfilled,
/// keyed by the session each names, and every `equity_observed` line that did not read. Flows are never read from the
/// journals, since only the broker's latest read retracts a cancelled or corrected one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournaledBooks {
    observed: BTreeMap<SessionDate, EquityObserved>,
    backfilled: BTreeMap<SessionDate, EquityObserved>,
    unreadable: Vec<EquityUnreadable>,
}

impl JournaledBooks {
    /// Reads a trader journal, oldest line first: a later run's equity replaces an earlier one's, and an operator's
    /// equity there is not read, since no run writes one.
    pub fn read_trader(&mut self, lines: &[ReadLine]) {
        for observed in self.equity_lines(lines) {
            match observed.observer() {
                Observer::Run(_) => {
                    self.observed.insert(observed.session(), observed);
                }
                Observer::Operator(_) => {}
            }
        }
    }

    /// Reads an operator's journal, oldest first: a later backfill replacing an earlier; a run's equity there is not
    /// read, since no operator observes one.
    pub fn read_operator(&mut self, lines: &[ReadLine]) {
        for observed in self.equity_lines(lines) {
            match observed.observer() {
                Observer::Operator(_) => {
                    self.backfilled.insert(observed.session(), observed);
                }
                Observer::Run(_) => {}
            }
        }
    }

    /// The equity `lines` hold, in order, each `equity_observed` line that did not read kept as unreadable.
    fn equity_lines(&mut self, lines: &[ReadLine]) -> Vec<EquityObserved> {
        let mut equity = Vec::new();
        for line in lines {
            match line {
                ReadLine::Read(read) => match (read.event_type(), read.typed()) {
                    (_, Ok(Observation::EquityObserved(observed))) => equity.push(observed),
                    ("equity_observed", Ok(_) | Err(_)) => self.unreadable.push(EquityUnreadable {
                        written: Some(read.session()),
                        text: read.payload().to_string(),
                    }),
                    (_, Ok(_) | Err(_)) => {}
                },
                ReadLine::Unreadable { text, .. } => match line.observation() {
                    Err(unread) if unread.event_type() == Some("equity_observed") => {
                        self.unreadable.push(EquityUnreadable {
                            written: None,
                            text: text.clone(),
                        })
                    }
                    Ok(_) | Err(_) => {}
                },
            }
        }
        equity
    }

    /// Each session's equity: the one a run observed, else an operator's backfill, so a backfill never displaces a run.
    pub fn equity(&self) -> BTreeMap<SessionDate, EquityObserved> {
        let mut equity = self.backfilled.clone();
        equity.extend(self.observed.clone());
        equity
    }

    /// Refuses a backfill of `session` that a run's observation would displace.
    pub fn backfillable(&self, session: SessionDate) -> Result<(), BackfillRefusal> {
        match self.observed.get(&session) {
            Some(observed) => Err(BackfillRefusal::RunObserved {
                session,
                observed_at: observed.observed_at(),
            }),
            None => Ok(()),
        }
    }

    /// Every backfilled session the fold does not read: one a run observed, or one `calendar` does not trade.
    pub fn ignored_backfills(&self, calendar: &TradingCalendar) -> BTreeSet<SessionDate> {
        self.backfilled
            .keys()
            .filter(|session| {
                self.observed.contains_key(session) || !calendar.is_trading_day(**session)
            })
            .copied()
            .collect()
    }

    /// The unit ledger through `through` of `flows`, the broker's latest read, attributed by `attribution` and priced
    /// by the journaled equity; a session missing equity while an `equity_observed` line did not read names that line.
    pub fn fold(
        &self,
        attribution: &Attribution,
        flows: &[CapitalFlow],
        calendar: &TradingCalendar,
        through: SessionDate,
    ) -> Result<Ledger, BooksRefusal> {
        let attributed = attribution
            .attribute(flows)
            .map_err(BooksRefusal::Unmatched)?;
        match fold(
            &attributed,
            attribution.inception(),
            &self.equity(),
            calendar,
            through,
        ) {
            Ok(ledger) => Ok(ledger),
            Err(LedgerRefusal::EquityMissing { session }) => {
                let unreadable: Vec<EquityUnreadable> = self
                    .unreadable
                    .iter()
                    .filter(|line| match line.written {
                        Some(written) => {
                            written == session || written == session.plus_calendar_days(1)
                        }
                        None => true,
                    })
                    .cloned()
                    .collect();
                match unreadable.is_empty() {
                    true => Err(BooksRefusal::Ledger(LedgerRefusal::EquityMissing {
                        session,
                    })),
                    false => Err(BooksRefusal::EquityUnreadable {
                        session,
                        unreadable,
                    }),
                }
            }
            Err(refusal) => Err(BooksRefusal::Ledger(refusal)),
        }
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

    /// The `sequence`th line of a run's journal holding `observation`, written at the 4th's close.
    fn line(sequence: u64, observation: Observation) -> ReadLine {
        line_at(sequence, day(4).regular_close(), observation)
    }

    /// The `sequence`th line of a run's journal holding `observation`, written `at`.
    fn line_at(
        sequence: u64,
        at: chrono::DateTime<chrono::Utc>,
        observation: Observation,
    ) -> ReadLine {
        let record = Record::new(
            RunId::new(uuid::Uuid::nil()),
            NonZeroU64::new(sequence).unwrap(),
            at,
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
        books.read_trader(&[]);
        assert_eq!(equity_of(&books), []);
        books.read_trader(&[
            line(1, observed(day(4), 1000)),
            line(2, observed(day(4), 1050)),
        ]);
        assert_eq!(equity_of(&books), [(day(4), 1050)]);
    }

    /// A close kept past Eastern midnight files the session's equity in the next day's journal, where it reads under
    /// the session it names.
    #[test]
    fn test_the_equity_is_keyed_by_the_session_it_names() {
        let mut books = JournaledBooks::default();
        books.read_trader(&[line_at(
            1,
            day(5).midnight() + chrono::Duration::minutes(5),
            observed(day(4), 1000),
        )]);
        let keys: Vec<SessionDate> = books.equity().keys().copied().collect();
        assert_eq!(keys, [day(4)]);
    }

    /// A backfill fills only a session no run observed, and each producer's journal is read only for what it writes.
    #[test]
    fn test_a_backfill_fills_only_a_session_no_run_observed() {
        let mut books = JournaledBooks::default();
        books.read_trader(&[
            line(1, observed(day(4), 1050)),
            line(2, backfilled(day(4), 9)),
        ]);
        books.read_trader(&[line(1, backfilled(day(5), 9))]);
        books.read_operator(&[
            line(1, backfilled(day(4), 1000)),
            line(2, backfilled(day(6), 1100)),
            line(3, observed(day(7), 9)),
            line(4, backfilled(day(6), 1200)),
        ]);
        assert_eq!(equity_of(&books), [(day(4), 1050), (day(6), 1200)]);
    }

    /// The founders' attribution of each of `flows`, as id and founder, from inception on the 4th.
    fn attribution(flows: &[(&str, &str)]) -> Attribution {
        let mut text = "inception = 2027-01-04\n".to_string();
        for (id, founder) in flows {
            text.push_str(&format!(
                "[[flow]]\nid = \"{id}\"\nfounder = \"{founder}\"\n"
            ));
        }
        Attribution::parse(&text).unwrap()
    }

    /// The ledger folds the broker's latest read alone: `x-9`, journaled on the 4th and cancelled since, is not
    /// deposited, so an attribution still naming it is refused, and `a-1`, re-reported with a later posting, neither
    /// refuses as reported twice nor reads twice.
    #[test]
    fn test_the_ledger_folds_only_the_latest_read_of_the_flows() {
        let posted = |at: &str| {
            let id = FlowId::new("a-1".to_string()).unwrap();
            CapitalFlow::new(
                id,
                FlowKind::Deposit,
                day(1),
                Some(at.parse().unwrap()),
                dollars(600),
            )
            .unwrap()
        };
        let mut books = JournaledBooks::default();
        books.read_trader(&[
            line(
                1,
                read(&[posted("2027-01-01T15:00:00Z"), deposit("x-9", day(1), 50)]),
            ),
            line(2, observed(day(4), 1000)),
        ]);
        books.read_trader(&[
            line(1, read(&[posted("2027-01-01T16:00:00Z")])),
            line(2, observed(day(5), 1010)),
        ]);
        let latest = [posted("2027-01-01T16:00:00Z"), deposit("b-1", day(1), 400)];
        let founders = [("a-1", "founder-a"), ("b-1", "founder-b")];
        let stale = attribution(&[founders[0], founders[1], ("x-9", "founder-b")]);
        match books.fold(&stale, &latest, &calendar(), day(5)) {
            Err(BooksRefusal::Unmatched(unmatched)) => assert_eq!(
                format!("{unmatched:?}"),
                r#"Unmatched { unattributed: [], unknown: [FlowId("x-9")] }"#
            ),
            other => panic!("{other:?}"),
        }
        let ledger = match books.fold(&attribution(&founders), &latest, &calendar(), day(5)) {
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
            [("founder-a", 6_000_000), ("founder-b", 4_000_000)]
        );
    }

    /// A session whose only `equity_observed` line does not read refuses the books naming that line, never as missing.
    #[test]
    fn test_an_unreadable_equity_line_is_carried_into_the_refusal() {
        let written = day(5).regular_close();
        let record = Record::new(
            RunId::new(uuid::Uuid::nil()),
            NonZeroU64::MIN,
            written,
            None,
            observed(day(5), 1010),
        )
        .encode()
        .replace(
            r#""equity":"1010000000000000""#,
            r#""equity":"newer shape""#,
        );
        let mut books = JournaledBooks::default();
        books.read_trader(&[line(1, observed(day(4), 1000)), read_one(2, &record)]);
        books.read_trader(&[line(3, observed(day(6), 1020))]);
        assert_eq!(
            books.fold(
                &attribution(&[("a-1", "founder-a")]),
                &[deposit("a-1", day(1), 600)],
                &calendar(),
                day(6)
            ),
            Err(BooksRefusal::EquityUnreadable {
                session: day(5),
                unreadable: vec![EquityUnreadable {
                    written: Some(day(5)),
                    text: r#"{"ending":"to_the_close","equity":"newer shape","observed_at":"2027-01-05T21:00:00Z","session":"2027-01-05"}"#
                        .to_string(),
                }],
            })
        );
        let mut readable = JournaledBooks::default();
        readable.read_trader(&[line(1, observed(day(4), 1000))]);
        readable.read_trader(&[line(3, observed(day(6), 1020))]);
        assert_eq!(
            readable.fold(
                &attribution(&[("a-1", "founder-a")]),
                &[deposit("a-1", day(1), 600)],
                &calendar(),
                day(6)
            ),
            Err(BooksRefusal::Ledger(LedgerRefusal::EquityMissing {
                session: day(5)
            }))
        );
    }

    /// A backfill of a session a run observed is refused with the run's instant, and one the fold does not read, a
    /// run's session or a holiday, is named.
    #[test]
    fn test_a_backfill_a_run_displaces_is_refused_and_one_ignored_is_named() {
        let mut books = JournaledBooks::default();
        books.read_trader(&[line(1, observed(day(4), 1000))]);
        assert_eq!(
            books.backfillable(day(4)),
            Err(BackfillRefusal::RunObserved {
                session: day(4),
                observed_at: "2027-01-04T21:00:00Z".parse().unwrap(),
            })
        );
        assert_eq!(books.backfillable(day(5)), Ok(()));
        books.read_operator(&[
            line(1, backfilled(day(4), 9)),
            line(2, backfilled(day(5), 1010)),
            line(3, backfilled(day(18), 9)),
        ]);
        let holiday = {
            let (open, close) = (
                NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            );
            let sessions = (2..=31)
                .map(day)
                .filter(|session| !session.is_weekend() && *session != day(18))
                .map(|session| TradingSession::new(session, open, close).unwrap())
                .collect();
            TradingCalendar::new(sessions, SessionRange::new(day(1), day(31)).unwrap()).unwrap()
        };
        assert_eq!(
            books.ignored_backfills(&holiday),
            BTreeSet::from([day(4), day(18)])
        );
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
        assert_eq!(
            EquityObserved::backfilled(day(9), dollars(1), day(12).midnight()),
            Err(BackfillRefusal::Weekend { session: day(9) })
        );
        let off_the_close = written[1].replace("21:00:00Z", "20:00:00Z");
        assert_eq!(
            serde_json::from_str::<EquityObserved>(&off_the_close)
                .unwrap_err()
                .to_string(),
            "a backfill of 2027-01-05 states 2027-01-05 20:00:00 UTC, not the session's regular close"
        );
        let early_run = written[0].replace("21:00:00Z", "20:00:00Z");
        assert!(serde_json::from_str::<EquityObserved>(&early_run).is_ok());
    }

    /// The backfill's sources agree between strum and serde, so a later source lands beside today's typed one.
    #[test]
    fn test_backfill_names_agree_with_their_journaled_form() {
        use strum::IntoEnumIterator;

        let names: Vec<&str> = Backfill::iter().map(Into::into).collect();
        assert_eq!(names, ["backfilled"]);
        for backfill in Backfill::iter() {
            assert_eq!(
                serde_json::to_string(&backfill).unwrap(),
                format!("\"{backfill}\"")
            );
            assert_eq!(backfill.to_string().parse(), Ok(backfill));
            assert_eq!(
                serde_json::from_str::<Backfill>(&format!("\"{backfill}\"")).unwrap(),
                backfill
            );
        }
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
        books.read_trader(&[line(1, read(&opening)), line(2, observed(day(4), 1050))]);
        books.read_trader(&[]);
        books.read_trader(&[line(1, read(&later)), line(2, observed(day(6), 1265))]);
        let attribution = Attribution::parse(
            "inception = 2027-01-04\n\
             [[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\
             [[flow]]\nid = \"b-1\"\nfounder = \"founder-b\"\n\
             [[flow]]\nid = \"b-2\"\nfounder = \"founder-b\"\n",
        )
        .unwrap();
        let folded = |books: &JournaledBooks| books.fold(&attribution, &later, &calendar(), day(6));
        assert_eq!(
            folded(&books),
            Err(BooksRefusal::Ledger(LedgerRefusal::EquityMissing {
                session: day(5)
            }))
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
