//! Pure cost-store selection for reading and refitting stored cost models: dividing found session journals against the
//! trading calendar and ordering listed cost-model keys newest first.

use std::collections::BTreeSet;

use crate::common::cost::model::CostKey;
use crate::common::journal::{ReadLine, SessionLines};
use crate::common::storage::ConfigurationKey;
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

/// The lines a refit folds from `found`, each by its session, and the trading days of `calendar` found in neither
/// place, which held no runs to fold and are skipped; an absent day the calendar does not trade is not named.
pub fn fold_sessions(
    found: Vec<(SessionDate, SessionLines)>,
    calendar: &TradingCalendar,
) -> (Vec<(SessionDate, Vec<ReadLine>)>, BTreeSet<SessionDate>) {
    let mut journals = Vec::new();
    let mut absent = BTreeSet::new();
    for (session, lines) in found {
        match (lines.into_lines(), calendar.is_trading_day(session)) {
            (None, true) => {
                absent.insert(session);
            }
            (None, false) => {}
            (Some(lines), true | false) => {
                journals.push((session, lines));
            }
        }
    }
    (journals, absent)
}

/// Every stored cost model key among `paths`, newest version first, every other path left out.
pub fn listed_versions(paths: &[String]) -> Vec<CostKey> {
    let mut keys: Vec<CostKey> = paths
        .iter()
        .filter_map(|path| ConfigurationKey::cost_model(path))
        .collect();
    keys.sort_by_key(|key| std::cmp::Reverse(key.version()));
    keys
}

/// The newest version among `paths` with a root record stored beside it, `None` when none has one.
pub fn newest_root(paths: &[String]) -> Option<CostKey> {
    paths
        .iter()
        .filter_map(|path| ConfigurationKey::cost_root(path))
        .max_by_key(|key| key.version())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use chrono::{NaiveDate, NaiveTime};

    use super::*;
    use crate::common::journal::read;
    use crate::common::learning::registry::ModelName;
    use crate::common::storage::ObjectKey;
    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
    }

    /// Monday 2026-10-05 and Tuesday 2026-10-06 trade; Wednesday 2026-10-07 and Saturday 2026-10-10 do not.
    fn monday_and_tuesday() -> TradingCalendar {
        let day = |number| {
            TradingSession::new(
                session(number),
                NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            )
            .unwrap()
        };
        TradingCalendar::new(
            vec![day(5), day(6)],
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

    #[test]
    fn test_a_refit_skips_and_names_a_trading_session_found_in_neither_place() {
        let found = vec![
            (session(5), SessionLines::of(Vec::new(), None)),
            (
                session(6),
                SessionLines::of(Vec::new(), Some(lines("shipped"))),
            ),
            (session(7), SessionLines::of(lines("local"), None)),
            (session(10), SessionLines::of(Vec::new(), None)),
        ];
        assert_eq!(
            fold_sessions(found, &monday_and_tuesday()),
            (
                vec![(session(6), lines("shipped")), (session(7), lines("local"))],
                BTreeSet::from([session(5)])
            )
        );
    }

    #[test]
    fn test_listed_versions_sorts_newest_first_and_ignores_other_keys() {
        let paths = [
            ConfigurationKey::CostModel(cost_key(1)).path(),
            ConfigurationKey::Playbook.path(),
            ConfigurationKey::CostModel(cost_key(3)).path(),
            ConfigurationKey::CostModel(cost_key(2)).path(),
            "not/a/cost/key".to_string(),
        ];
        assert_eq!(
            listed_versions(&paths),
            vec![cost_key(3), cost_key(2), cost_key(1)]
        );
    }

    /// Root records list beside the versions, and only the newest is the root, whatever order they list in; versions
    /// alone hold none.
    #[test]
    fn test_newest_root_reads_only_root_records() {
        let versions = [
            ConfigurationKey::CostModel(cost_key(1)).path(),
            ConfigurationKey::CostModel(cost_key(9)).path(),
        ];
        assert_eq!(newest_root(&versions), None);
        let paths = [
            ConfigurationKey::CostRoot(cost_key(4)).path(),
            versions[0].clone(),
            ConfigurationKey::CostRoot(cost_key(7)).path(),
            versions[1].clone(),
            ConfigurationKey::CostRoot(cost_key(2)).path(),
        ];
        assert_eq!(newest_root(&paths), Some(cost_key(7)));
        assert_eq!(listed_versions(&paths), vec![cost_key(9), cost_key(1)]);
        // Version 10 sorts before 9 as text, so only a numeric order names it the newest.
        let past_nine = [
            ConfigurationKey::CostRoot(cost_key(10)).path(),
            ConfigurationKey::CostRoot(cost_key(9)).path(),
            ConfigurationKey::CostModel(cost_key(9)).path(),
            ConfigurationKey::CostModel(cost_key(10)).path(),
        ];
        assert_eq!(newest_root(&past_nine), Some(cost_key(10)));
        assert_eq!(listed_versions(&past_nine), vec![cost_key(10), cost_key(9)]);
    }
}
