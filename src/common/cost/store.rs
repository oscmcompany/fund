//! Pure session and journal selection for reading and refitting stored cost models: listing shipped sessions, merging
//! local and shipped lines, dividing found sessions against the trading calendar, and choosing which earlier journals a
//! walk searches.

use std::collections::BTreeSet;

use crate::common::cost::lineage::Walk;
use crate::common::journal::{ReadLine, merge};
use crate::common::storage::Key;
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

/// The session of each journal key among `paths`, every other path left out.
pub fn listed_sessions(paths: &[String]) -> BTreeSet<SessionDate> {
    paths
        .iter()
        .filter_map(|path| match path.parse::<Key>() {
            Ok(Key::Journal(key)) => Some(key.session()),
            Ok(
                Key::Quotes(_)
                | Key::Trades(_)
                | Key::Reference(_)
                | Key::RawQuotes { .. }
                | Key::RawTrades { .. }
                | Key::RawReference(_)
                | Key::Ticks(_)
                | Key::Logs(_),
            )
            | Err(_) => None,
        })
        .collect()
}

/// A session's journal lines, or that neither this host nor the shipped copies hold any.
#[derive(Debug, PartialEq)]
pub enum SessionLines {
    Found(Vec<ReadLine>),
    Absent,
}

impl SessionLines {
    /// The shipped copy's lines with each of `local`'s it lacks after them, a record known by its run and sequence;
    /// absent when neither holds a line.
    pub fn of(local: Vec<ReadLine>, shipped: Option<Vec<ReadLine>>) -> Self {
        match (local.is_empty(), shipped) {
            (true, None) => Self::Absent,
            (false, None) => Self::Found(local),
            (true | false, Some(shipped)) => Self::Found(merge(shipped, local)),
        }
    }

    /// The lines found, none when absent.
    pub fn lines(self) -> Vec<ReadLine> {
        match self {
            Self::Found(lines) => lines,
            Self::Absent => Vec::new(),
        }
    }
}

/// The lines a refit folds from `found`, each by its session, and the trading days of `calendar` found in neither
/// place, which held no runs to fold and are skipped; an absent day the calendar does not trade is not named.
pub fn fold_sessions(
    found: Vec<(SessionDate, SessionLines)>,
    calendar: &TradingCalendar,
) -> (Vec<(SessionDate, Vec<ReadLine>)>, BTreeSet<SessionDate>) {
    let mut journals = Vec::new();
    let mut absent = BTreeSet::new();
    for (session, lines) in found {
        match (lines, calendar.is_trading_day(session)) {
            (SessionLines::Absent, true) => {
                absent.insert(session);
            }
            (SessionLines::Absent, false) => {}
            (SessionLines::Found(lines), true | false) => {
                journals.push((session, lines));
            }
        }
    }
    (journals, absent)
}

/// The held sessions before `today` that `walk` searches, empty when `walk` does not search earlier journals.
pub fn reach_sessions(
    walk: &Walk,
    held: impl IntoIterator<Item = SessionDate>,
    today: SessionDate,
) -> Vec<SessionDate> {
    match walk.searches() {
        true => held
            .into_iter()
            .filter(|session| *session < today)
            .collect(),
        false => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroU64};

    use chrono::{NaiveDate, NaiveTime};
    use uuid::Uuid;

    use super::*;
    use crate::common::cost::lineage::{CostModelFollowed, Step};
    use crate::common::cost::model::{CostKey, CostPin, Origin};
    use crate::common::journal::{Observation, Record, RunId, read};
    use crate::common::learning::registry::ModelName;
    use crate::common::market::record::BarInterval;
    use crate::common::storage::{Host, JournalKey, Provider, TradesKey};
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
    }

    /// Monday 2026-10-05 trades; Saturday 2026-10-10 does not.
    fn monday_only() -> TradingCalendar {
        let monday = TradingSession::new(
            session(5),
            NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        )
        .unwrap();
        TradingCalendar::new(
            vec![monday],
            SessionRange::new(session(5), session(10)).unwrap(),
        )
        .unwrap()
    }

    fn lines(text: &str) -> Vec<ReadLine> {
        read(text)
    }

    fn cost_key(version: u32) -> CostKey {
        CostKey::new(
            ModelName::new("by_name").unwrap(),
            NonZeroU32::new(version).unwrap(),
        )
    }

    /// A journal line of run `run` at `sequence`.
    fn record_line(run: u128, sequence: u64) -> ReadLine {
        let pin = CostPin::of(cost_key(1), b"upload");
        let record = Record::new(
            RunId::new(Uuid::from_u128(run)),
            NonZeroU64::new(sequence).unwrap(),
            "2026-10-06T15:00:00Z".parse().unwrap(),
            None,
            Observation::CostModelFollowed(Box::new(CostModelFollowed::pinned(&pin))),
        );
        lines(&record.encode()).remove(0)
    }

    #[test]
    fn test_listed_sessions_keeps_only_journal_keys() {
        let paths = [
            Key::from(JournalKey::new(Host::Trader, session(6))).path(),
            Key::from(JournalKey::new(Host::Trader, session(8))).path(),
            Key::from(TradesKey::new(
                Provider::Alpaca,
                BarInterval::OneMinute,
                session(7),
            ))
            .path(),
            "records/journal/producer=trader/year=2026/month=10/day=09/data.parquet.metadata"
                .to_string(),
            "not/a/key".to_string(),
        ];
        assert_eq!(
            listed_sessions(&paths),
            BTreeSet::from([session(6), session(8)])
        );
    }

    #[test]
    fn test_session_lines_merges_local_and_shipped_and_marks_neither_absent() {
        assert_eq!(SessionLines::of(Vec::new(), None), SessionLines::Absent);
        assert_eq!(SessionLines::Absent.lines(), Vec::new());

        let local = vec![record_line(1, 1), record_line(1, 2)];
        assert_eq!(
            SessionLines::of(local.clone(), None),
            SessionLines::Found(local.clone())
        );
        assert_eq!(SessionLines::Found(local.clone()).lines(), local);

        let shipped = vec![record_line(1, 1), record_line(1, 2)];
        let extra = vec![record_line(1, 2), record_line(2, 1)];
        assert_eq!(
            SessionLines::of(extra, Some(shipped)),
            SessionLines::Found(vec![
                record_line(1, 1),
                record_line(1, 2),
                record_line(2, 1),
            ])
        );
    }

    #[test]
    fn test_reach_sessions_filters_to_earlier_sessions_only_when_walking_past_an_upload() {
        let held = [session(5), session(6), session(7), session(8)];
        let mut walk = Walk::new(session(7));
        assert_eq!(reach_sessions(&walk, held, session(7)), Vec::new());

        let upload = CostPin::of(cost_key(1), b"upload");
        assert_eq!(walk.step(&upload, &Origin::Uploaded), Step::Continue);
        assert_eq!(
            reach_sessions(&walk, held, session(7)),
            vec![session(5), session(6)]
        );
    }

    #[test]
    fn test_a_refit_skips_and_names_a_trading_session_found_in_neither_place() {
        let found = vec![
            (session(5), SessionLines::Absent),
            (session(6), SessionLines::Found(lines("shipped"))),
            (session(7), SessionLines::Found(lines("local"))),
            (session(10), SessionLines::Absent),
        ];
        assert_eq!(
            fold_sessions(found, &monday_only()),
            (
                vec![(session(6), lines("shipped")), (session(7), lines("local"))],
                BTreeSet::from([session(5)])
            )
        );
    }
}
