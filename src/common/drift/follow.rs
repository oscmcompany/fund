//! Boot drift folding across prior sessions' `drift_read` records for one forecast specification, writing derived
//! totals and block-error fields for readers while storing only canonical per-session tallies.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::drift::model::{DriftKey, DriftModel, DriftUnkeyed};
use crate::common::drift::ratio::{DriftRatio, DriftUnread, drift_ratio};
use crate::common::drift::{DriftRead, DriftTally};
use crate::common::journal::{self, Observation, ReadLine, RunId, SinceSchema};
use crate::common::laboratory::blocks::Grouping;
use crate::common::monoid::{Monoid, Tally};
use crate::common::time::SessionDate;

/// Why a prior session's latest `drift_read` was left out of a forecast specification's boot drift fold.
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
    /// The session traded under a different forecast specification (model, horizon, or calibration slope).
    OtherModel,
    /// The session's playbook traded no forecast model (flat or noise only).
    Unforecast,
    /// The session traded more than one forecast specification.
    MultipleModels,
    /// The session's journal lacked a `playbook_read` for the runs that traded.
    PlaybookAbsent,
    /// The session's `playbook_read` could not be parsed.
    PlaybookUnreadable,
    /// The session's `drift_read` predates recording its forecast specification.
    Predated,
}

/// What the boot drift fold found for the session's playbook.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reading", rename_all = "snake_case")]
pub enum DriftFollowReading {
    /// Prior sessions' `drift_read` tallies matching `key`, keyed by session so totals and block ratio derive on read.
    Followed {
        key: DriftKey,
        sessions: BTreeMap<SessionDate, DriftTally>,
        skipped: Tally<DriftSkipped>,
        unread: u64,
        /// Prior candidate sessions older than the boot lookback window that were not scanned.
        unscanned_sessions: u64,
    },
    /// The playbook has no single forecast specification to key drift against.
    Unkeyed { unkeyed: DriftUnkeyed },
    /// Shipped prior journals in the profile bucket could not be listed, so no history was folded.
    ShippedJournalsUnlisted { key: DriftKey, reason: String },
    /// Local prior journals on this host could not be listed, so no history was folded.
    LocalJournalsUnlisted { key: DriftKey, reason: String },
    /// A prior session's journal could not be read, so a partial history was refused.
    JournalUnread {
        key: DriftKey,
        unread_session: SessionDate,
        reason: String,
    },
    /// The boot startup time budget ran out before every candidate session was read.
    BudgetExhausted {
        key: DriftKey,
        read_sessions: u64,
        candidate_sessions: u64,
        budget_milliseconds: u64,
    },
}

impl DriftFollowReading {
    /// Combined tally across every matched session, `None` when no history was followed.
    pub fn tally(&self) -> Option<DriftTally> {
        match self {
            Self::Followed { sessions, .. } => Some(
                sessions
                    .values()
                    .copied()
                    .fold(DriftTally::empty(), Monoid::combine),
            ),
            Self::Unkeyed { .. }
            | Self::ShippedJournalsUnlisted { .. }
            | Self::LocalJournalsUnlisted { .. }
            | Self::JournalUnread { .. }
            | Self::BudgetExhausted { .. } => None,
        }
    }

    /// Block-error drift ratio derived from matched sessions, `None` when no history was followed.
    pub fn ratio(&self) -> Option<DriftRatio> {
        match self {
            Self::Followed { sessions, .. } => Some(drift_ratio(sessions)),
            Self::Unkeyed { .. }
            | Self::ShippedJournalsUnlisted { .. }
            | Self::LocalJournalsUnlisted { .. }
            | Self::JournalUnread { .. }
            | Self::BudgetExhausted { .. } => None,
        }
    }
}

/// The drift reading a run followed at boot; derived totals and block-error ratio fields are written for readers and
/// derived again when read back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "DriftFollowedWritten")]
pub struct DriftFollowed {
    session: SessionDate,
    reading: DriftFollowReading,
}

#[derive(Serialize)]
struct DriftFollowedWritten {
    session: SessionDate,
    reading: DriftFollowReadingWritten,
}

#[derive(Serialize)]
struct DriftFollowedFields {
    key: DriftKey,
    sessions: BTreeMap<SessionDate, DriftTally>,
    skipped: Tally<DriftSkipped>,
    unread: u64,
    unscanned_sessions: u64,
    tally: DriftTally,
    active_sessions: u64,
    realized: Option<f64>,
    standard_error: Option<f64>,
    half_width: Option<f64>,
    grouping: Option<Grouping>,
    blocks: Option<u64>,
    degrees_of_freedom: Option<f64>,
    verdict: &'static str,
    verdict_cause: Option<DriftUnread>,
}

#[derive(Serialize)]
#[serde(tag = "reading", rename_all = "snake_case")]
enum DriftFollowReadingWritten {
    Followed(Box<DriftFollowedFields>),
    Unkeyed {
        unkeyed: DriftUnkeyed,
    },
    ShippedJournalsUnlisted {
        key: DriftKey,
        reason: String,
    },
    LocalJournalsUnlisted {
        key: DriftKey,
        reason: String,
    },
    JournalUnread {
        key: DriftKey,
        unread_session: SessionDate,
        reason: String,
    },
    BudgetExhausted {
        key: DriftKey,
        read_sessions: u64,
        candidate_sessions: u64,
        budget_milliseconds: u64,
    },
}

impl From<DriftFollowed> for DriftFollowedWritten {
    fn from(followed: DriftFollowed) -> Self {
        let reading = match followed.reading {
            DriftFollowReading::Followed {
                key,
                sessions,
                skipped,
                unread,
                unscanned_sessions,
            } => {
                let tally = sessions
                    .values()
                    .copied()
                    .fold(DriftTally::empty(), Monoid::combine);
                let ratio = drift_ratio(&sessions);
                let fields = match ratio {
                    DriftRatio::Read(reading) => DriftFollowedFields {
                        key,
                        sessions,
                        skipped,
                        unread,
                        unscanned_sessions,
                        tally,
                        active_sessions: reading.active_sessions(),
                        realized: Some(reading.realized()),
                        standard_error: Some(reading.standard_error()),
                        half_width: Some(reading.half_width()),
                        grouping: Some(reading.clustered().grouping()),
                        blocks: Some(reading.clustered().blocks()),
                        degrees_of_freedom: Some(reading.clustered().degrees_of_freedom().value()),
                        verdict: reading.verdict().into(),
                        verdict_cause: None,
                    },
                    DriftRatio::Unread {
                        cause,
                        active_sessions,
                        ..
                    } => DriftFollowedFields {
                        key,
                        sessions,
                        skipped,
                        unread,
                        unscanned_sessions,
                        tally,
                        active_sessions,
                        realized: None,
                        standard_error: None,
                        half_width: None,
                        grouping: None,
                        blocks: None,
                        degrees_of_freedom: None,
                        verdict: "unread",
                        verdict_cause: Some(cause),
                    },
                };
                DriftFollowReadingWritten::Followed(Box::new(fields))
            }
            DriftFollowReading::Unkeyed { unkeyed } => {
                DriftFollowReadingWritten::Unkeyed { unkeyed }
            }
            DriftFollowReading::ShippedJournalsUnlisted { key, reason } => {
                DriftFollowReadingWritten::ShippedJournalsUnlisted { key, reason }
            }
            DriftFollowReading::LocalJournalsUnlisted { key, reason } => {
                DriftFollowReadingWritten::LocalJournalsUnlisted { key, reason }
            }
            DriftFollowReading::JournalUnread {
                key,
                unread_session,
                reason,
            } => DriftFollowReadingWritten::JournalUnread {
                key,
                unread_session,
                reason,
            },
            DriftFollowReading::BudgetExhausted {
                key,
                read_sessions,
                candidate_sessions,
                budget_milliseconds,
            } => DriftFollowReadingWritten::BudgetExhausted {
                key,
                read_sessions,
                candidate_sessions,
                budget_milliseconds,
            },
        };
        Self {
            session: followed.session,
            reading,
        }
    }
}

impl DriftFollowed {
    pub fn unkeyed(session: SessionDate, unkeyed: DriftUnkeyed) -> Self {
        Self {
            session,
            reading: DriftFollowReading::Unkeyed { unkeyed },
        }
    }

    pub fn shipped_journals_unlisted(session: SessionDate, key: DriftKey, reason: String) -> Self {
        Self {
            session,
            reading: DriftFollowReading::ShippedJournalsUnlisted { key, reason },
        }
    }

    pub fn local_journals_unlisted(session: SessionDate, key: DriftKey, reason: String) -> Self {
        Self {
            session,
            reading: DriftFollowReading::LocalJournalsUnlisted { key, reason },
        }
    }

    pub fn journal_unread(
        session: SessionDate,
        key: DriftKey,
        unread_session: SessionDate,
        reason: String,
    ) -> Self {
        Self {
            session,
            reading: DriftFollowReading::JournalUnread {
                key,
                unread_session,
                reason,
            },
        }
    }

    pub fn budget_exhausted(
        session: SessionDate,
        key: DriftKey,
        read_sessions: u64,
        candidate_sessions: u64,
        budget_milliseconds: u64,
    ) -> Self {
        Self {
            session,
            reading: DriftFollowReading::BudgetExhausted {
                key,
                read_sessions,
                candidate_sessions,
                budget_milliseconds,
            },
        }
    }

    pub fn session(&self) -> SessionDate {
        self.session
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

/// Incrementally folds prior sessions' journals into a boot `DriftFollowed` reading for one forecast specification,
/// keeping only each session's latest `drift_read` in memory at once.
#[derive(Debug, Clone)]
pub struct DriftFollower {
    today: SessionDate,
    key: DriftKey,
    latest: BTreeMap<SessionDate, (RecordOrder, DriftRead)>,
    unread: u64,
}

impl DriftFollower {
    pub fn new(today: SessionDate, key: DriftKey) -> Self {
        Self {
            today,
            key,
            latest: BTreeMap::new(),
            unread: 0,
        }
    }

    /// Reads one session journal's `lines`, retaining the latest `drift_read` per prior session (`< today`).
    pub fn read_lines(&mut self, lines: &[ReadLine]) {
        let unread = journal::observations(lines, |line, observation| match observation {
            Observation::DriftRead(read) => {
                if read.session() >= self.today {
                    return;
                }
                let order = RecordOrder {
                    timestamp: line.timestamp(),
                    sequence: line.sequence(),
                    run_id: line.run_id(),
                };
                let replace = self
                    .latest
                    .get(&read.session())
                    .is_none_or(|(standing, _)| order >= *standing);
                if replace {
                    self.latest.insert(read.session(), (order, read));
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
            | Observation::TradedSessionsUnlisted(_)
            | Observation::LossAttributed(_)
            | Observation::LiveRecordRead(_)
            | Observation::SessionClosed(_) => {}
        });
        let added = u64::try_from(unread.len()).unwrap_or(u64::MAX);
        self.unread = self.unread.saturating_add(added);
    }

    /// Collects every matching prior session's latest `drift_read` tally (propagating matched reads' own unread line
    /// counts) and returns the boot `DriftFollowed` record with `unscanned_sessions` recorded.
    pub fn finish(self, unscanned_sessions: u64) -> DriftFollowed {
        let mut sessions = BTreeMap::new();
        let mut skipped = Tally::empty();
        let mut unread = self.unread;
        for (session, (_, read)) in self.latest {
            match read.model() {
                SinceSchema::Recorded(DriftModel::Keyed { key }) if key == &self.key => {
                    sessions.insert(session, *read.tally());
                    unread = unread.saturating_add(read.unread());
                }
                SinceSchema::Recorded(DriftModel::Keyed { .. }) => {
                    skipped.add(DriftSkipped::OtherModel);
                }
                SinceSchema::Recorded(DriftModel::Unkeyed { unkeyed }) => match unkeyed {
                    DriftUnkeyed::Unforecast => skipped.add(DriftSkipped::Unforecast),
                    DriftUnkeyed::MultipleModels { .. } => {
                        skipped.add(DriftSkipped::MultipleModels)
                    }
                    DriftUnkeyed::PlaybookAbsent => skipped.add(DriftSkipped::PlaybookAbsent),
                    DriftUnkeyed::PlaybookUnreadable => {
                        skipped.add(DriftSkipped::PlaybookUnreadable)
                    }
                },
                SinceSchema::Predated => {
                    skipped.add(DriftSkipped::Predated);
                }
            }
        }
        DriftFollowed {
            session: self.today,
            reading: DriftFollowReading::Followed {
                key: self.key,
                sessions,
                skipped,
                unread,
                unscanned_sessions,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::{NonZeroU32, NonZeroU64};

    use chrono::NaiveDate;
    use proptest::prelude::*;
    use strum::IntoEnumIterator;
    use uuid::Uuid;

    use super::*;
    use crate::common::book::Cash;
    use crate::common::decision::CalibrationSlope;
    use crate::common::drift::Unmarked;
    use crate::common::drift::model::MultipleModels;
    use crate::common::drift::ratio::DriftVerdict;
    use crate::common::journal::{Record, read_one};
    use crate::common::learning::registry::{ModelKey, ModelName};

    fn key(name: &str, version: u32, horizon: u32, slope: f64) -> DriftKey {
        DriftKey::new(
            ModelKey::new(
                ModelName::new(name).unwrap(),
                NonZeroU32::new(version).unwrap(),
            ),
            NonZeroU32::new(horizon).unwrap(),
            CalibrationSlope::new(slope).unwrap(),
        )
    }

    fn trading_day(index: i64) -> SessionDate {
        let weeks = index / 5;
        let weekday = index % 5;
        let start = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
        SessionDate::from_date(start + chrono::TimeDelta::days(weeks * 7 + weekday))
    }

    fn run(id: u128) -> RunId {
        RunId::new(Uuid::from_u128(id))
    }

    fn tally_of(marked: u64, edge: i128, markout: i128) -> DriftTally {
        DriftTally::from_parts(
            marked,
            Unmarked::default(),
            Cash::from_units(edge),
            Cash::from_units(edge / 5),
            Cash::from_units(markout),
        )
    }

    fn drift_read(
        session: SessionDate,
        model: SinceSchema<DriftModel>,
        tally: DriftTally,
        unread: u64,
    ) -> DriftRead {
        DriftRead::from_parts(session, model, tally, None, unread)
    }

    fn drift_line(run_id: u128, sequence: u64, instant: &str, read: DriftRead) -> ReadLine {
        let text = Record::new(
            run(run_id),
            NonZeroU64::new(sequence).unwrap(),
            instant.parse().unwrap(),
            None,
            Observation::DriftRead(read),
        )
        .encode();
        read_one(sequence as usize, &text)
    }

    #[test]
    fn test_drift_skipped_agrees_between_strum_and_serde() {
        assert_eq!(
            DriftSkipped::iter().map(<&str>::from).collect::<Vec<_>>(),
            [
                "other_model",
                "unforecast",
                "multiple_models",
                "playbook_absent",
                "playbook_unreadable",
                "predated",
            ]
        );
        for skipped in DriftSkipped::iter() {
            assert_eq!(
                serde_json::to_string(&skipped).unwrap(),
                format!("\"{skipped}\"")
            );
            assert_eq!(skipped.to_string().parse(), Ok(skipped));
        }
    }

    /// `DriftFollower` keeps the newest `drift_read` by `(timestamp, sequence, run_id)` whether records arrive
    /// ascending or descending, ignores today and future sessions, accumulates both scan unread lines and matched
    /// reads' own `unread` counts across multiple calls, counts every skipped cause, and pins the derived written JSON
    /// while ignoring tampered derived fields on deserialization.
    #[test]
    fn test_follower_selects_latest_accumulates_unread_counts_skips_and_ignores_tampered_derived() {
        let target = key("short_ridge", 1, 300, 0.5);
        let other = key("short_ridge", 2, 300, 0.5);
        let recalibrated = key("short_ridge", 1, 300, 0.75);
        let today = trading_day(30);

        let mut follower = DriftFollower::new(today, target.clone());
        // Twenty matching sessions with alternating markouts -> Under verdict.
        // Session 0 arrives in ascending order (timestamp, then sequence, then run_id) so a false comparator fails.
        let first_session = trading_day(0);
        let first_session_lines = vec![
            drift_line(
                1,
                1,
                "2026-01-05T19:00:00Z",
                drift_read(
                    first_session,
                    SinceSchema::Recorded(DriftModel::Keyed {
                        key: target.clone(),
                    }),
                    tally_of(1, 100, 999),
                    99,
                ),
            ),
            drift_line(
                1,
                1,
                "2026-01-05T20:05:00Z",
                drift_read(
                    first_session,
                    SinceSchema::Recorded(DriftModel::Keyed {
                        key: target.clone(),
                    }),
                    tally_of(1, 100, 888),
                    88,
                ),
            ),
            drift_line(
                1,
                2,
                "2026-01-05T20:05:00Z",
                drift_read(
                    first_session,
                    SinceSchema::Recorded(DriftModel::Keyed {
                        key: target.clone(),
                    }),
                    tally_of(1, 100, 777),
                    77,
                ),
            ),
            // Same timestamp and sequence, higher run_id wins.
            drift_line(
                2,
                2,
                "2026-01-05T20:05:00Z",
                drift_read(
                    first_session,
                    SinceSchema::Recorded(DriftModel::Keyed {
                        key: target.clone(),
                    }),
                    tally_of(1, 100, 50),
                    2,
                ),
            ),
            read_one(100, "not json"),
        ];
        follower.read_lines(&first_session_lines);

        // Remaining 19 matching sessions (sessions 1..20), plus a second torn scan line.
        let mut batch_two = Vec::new();
        for index in 1..20 {
            let markout = if index % 2 == 0 { 50 } else { 70 };
            let read_unread = if index == 1 { 3 } else { 0 };
            batch_two.push(drift_line(
                10 + index as u128,
                1,
                "2026-01-20T20:05:00Z",
                drift_read(
                    trading_day(index),
                    SinceSchema::Recorded(DriftModel::Keyed {
                        key: target.clone(),
                    }),
                    tally_of(1, 100, markout),
                    read_unread,
                ),
            ));
        }
        // Every skipped cause (including recalibrated slope as other_model) plus today and a future session.
        batch_two.push(drift_line(
            40,
            1,
            "2026-02-02T20:05:00Z",
            drift_read(
                trading_day(20),
                SinceSchema::Recorded(DriftModel::Keyed { key: other.clone() }),
                tally_of(1, 100, 200),
                50, // skipped read's unread must NOT leak into matched unread
            ),
        ));
        batch_two.push(drift_line(
            41,
            1,
            "2026-02-03T20:05:00Z",
            drift_read(
                trading_day(21),
                SinceSchema::Recorded(DriftModel::Keyed {
                    key: recalibrated.clone(),
                }),
                tally_of(1, 100, 200),
                0,
            ),
        ));
        batch_two.push(drift_line(
            42,
            1,
            "2026-02-04T20:05:00Z",
            drift_read(
                trading_day(22),
                SinceSchema::Recorded(DriftModel::Unkeyed {
                    unkeyed: DriftUnkeyed::Unforecast,
                }),
                DriftTally::empty(),
                0,
            ),
        ));
        batch_two.push(drift_line(
            43,
            1,
            "2026-02-05T20:05:00Z",
            drift_read(
                trading_day(23),
                SinceSchema::Recorded(DriftModel::Unkeyed {
                    unkeyed: DriftUnkeyed::MultipleModels {
                        models: MultipleModels::new(BTreeSet::from([target.clone(), other]))
                            .unwrap(),
                    },
                }),
                tally_of(1, 100, 100),
                0,
            ),
        ));
        batch_two.push(drift_line(
            44,
            1,
            "2026-02-06T20:05:00Z",
            drift_read(
                trading_day(24),
                SinceSchema::Recorded(DriftModel::Unkeyed {
                    unkeyed: DriftUnkeyed::PlaybookAbsent,
                }),
                tally_of(1, 100, 100),
                0,
            ),
        ));
        batch_two.push(drift_line(
            45,
            1,
            "2026-02-09T20:05:00Z",
            drift_read(
                trading_day(25),
                SinceSchema::Recorded(DriftModel::Unkeyed {
                    unkeyed: DriftUnkeyed::PlaybookUnreadable,
                }),
                tally_of(1, 100, 100),
                0,
            ),
        ));
        batch_two.push(drift_line(
            46,
            1,
            "2026-02-10T20:05:00Z",
            drift_read(
                trading_day(26),
                SinceSchema::Predated,
                tally_of(1, 100, 100),
                0,
            ),
        ));
        // Today and future sessions must be ignored completely.
        batch_two.push(drift_line(
            47,
            1,
            "2026-02-16T20:05:00Z",
            drift_read(
                today,
                SinceSchema::Recorded(DriftModel::Keyed {
                    key: target.clone(),
                }),
                tally_of(1, 100, 999),
                0,
            ),
        ));
        batch_two.push(drift_line(
            48,
            1,
            "2026-02-17T20:05:00Z",
            drift_read(
                trading_day(31),
                SinceSchema::Recorded(DriftModel::Keyed {
                    key: target.clone(),
                }),
                tally_of(1, 100, 999),
                0,
            ),
        ));
        batch_two.push(read_one(200, "second torn line"));
        follower.read_lines(&batch_two);

        let followed = follower.finish(7);
        // Unread = 2 torn scan lines + 2 (from s0) + 3 (from s1) = 7.
        let written =
            serde_json::to_value(Observation::DriftFollowed(Box::new(followed.clone()))).unwrap();
        assert_eq!(written["event_type"], "drift_followed");
        let reading = &written["payload"]["reading"];
        assert_eq!(reading["reading"], "followed");
        assert_eq!(reading["unread"], 7);
        assert_eq!(reading["unscanned_sessions"], 7);
        assert_eq!(reading["active_sessions"], 20);
        assert_eq!(reading["tally"]["marked"], 20);
        assert_eq!(reading["verdict"], "under");
        assert_eq!(reading["verdict_cause"], serde_json::Value::Null);
        assert!((reading["realized"].as_f64().unwrap() - 0.6).abs() < 1e-12);
        assert_eq!(reading["blocks"], 20);
        assert_eq!(reading["degrees_of_freedom"], 19.0);
        assert_eq!(
            reading["skipped"],
            serde_json::json!({
                "other_model": 2,
                "unforecast": 1,
                "multiple_models": 1,
                "playbook_absent": 1,
                "playbook_unreadable": 1,
                "predated": 1,
            })
        );

        // Round-trip restores canonical `DriftFollowed`, and tampered derived fields in JSON are ignored.
        let mut tampered = written.clone();
        tampered["payload"]["reading"]["verdict"] = serde_json::json!("over");
        tampered["payload"]["reading"]["realized"] = serde_json::json!(99.0);
        tampered["payload"]["reading"]["tally"]["marked"] = serde_json::json!(999);
        let decoded: Observation = serde_json::from_value(tampered).unwrap();
        assert_eq!(
            decoded,
            Observation::DriftFollowed(Box::new(followed.clone()))
        );
        assert!(matches!(
            followed.reading().ratio(),
            Some(DriftRatio::Read(reading)) if reading.verdict() == DriftVerdict::Under
        ));
    }

    /// Every `DriftFollowed` variant round-trips cleanly through `Observation::DriftFollowed` with distinct schema
    /// fields (`unkeyed` object vs string `reason`).
    #[test]
    fn test_all_drift_followed_variants_round_trip_through_observation() {
        let today = trading_day(10);
        let first = key("short_ridge", 1, 300, 0.5);
        let second = key("long_ridge", 1, 300, 0.5);
        let empty_followed = DriftFollower::new(today, first.clone()).finish(0);
        let cases = [
            empty_followed,
            DriftFollowed::unkeyed(today, DriftUnkeyed::Unforecast),
            DriftFollowed::unkeyed(
                today,
                DriftUnkeyed::MultipleModels {
                    models: MultipleModels::new(BTreeSet::from([first.clone(), second])).unwrap(),
                },
            ),
            DriftFollowed::unkeyed(today, DriftUnkeyed::PlaybookAbsent),
            DriftFollowed::unkeyed(today, DriftUnkeyed::PlaybookUnreadable),
            DriftFollowed::shipped_journals_unlisted(today, first.clone(), "throttled".to_string()),
            DriftFollowed::local_journals_unlisted(
                today,
                first.clone(),
                "permission denied".to_string(),
            ),
            DriftFollowed::journal_unread(
                today,
                first.clone(),
                trading_day(9),
                "listed but gone".to_string(),
            ),
            DriftFollowed::budget_exhausted(today, first, 12, 120, 10_000),
        ];
        for followed in cases {
            let observation = Observation::DriftFollowed(Box::new(followed));
            let written = serde_json::to_value(&observation).unwrap();
            assert_eq!(
                serde_json::from_value::<Observation>(written).unwrap(),
                observation
            );
        }
    }

    proptest! {
        /// Folding the same set of `drift_read` lines in any permutation yields the exact same `DriftFollowed`.
        #[test]
        fn property_drift_follower_is_independent_of_input_order(
            order in Just((0usize..8).collect::<Vec<_>>()).prop_shuffle(),
        ) {
            let target = key("short_ridge", 1, 300, 0.5);
            let today = trading_day(10);
            let session_one = trading_day(1);
            let session_two = trading_day(2);
            let all = vec![
                drift_line(1, 1, "2026-01-06T19:00:00Z", drift_read(session_one, SinceSchema::Recorded(DriftModel::Keyed { key: target.clone() }), tally_of(1, 100, 10), 1)),
                drift_line(1, 2, "2026-01-06T20:00:00Z", drift_read(session_one, SinceSchema::Recorded(DriftModel::Keyed { key: target.clone() }), tally_of(1, 100, 20), 2)),
                drift_line(2, 2, "2026-01-06T20:00:00Z", drift_read(session_one, SinceSchema::Recorded(DriftModel::Keyed { key: target.clone() }), tally_of(1, 100, 30), 3)),
                drift_line(1, 1, "2026-01-07T18:00:00Z", drift_read(session_two, SinceSchema::Recorded(DriftModel::Keyed { key: target.clone() }), tally_of(1, 100, 40), 0)),
                drift_line(3, 1, "2026-01-07T20:00:00Z", drift_read(session_two, SinceSchema::Recorded(DriftModel::Keyed { key: target.clone() }), tally_of(1, 100, 50), 1)),
                drift_line(4, 1, "2026-01-08T20:00:00Z", drift_read(trading_day(3), SinceSchema::Predated, tally_of(1, 100, 60), 0)),
                drift_line(5, 1, "2026-01-19T20:00:00Z", drift_read(today, SinceSchema::Recorded(DriftModel::Keyed { key: target.clone() }), tally_of(1, 100, 99), 0)),
                read_one(99, "torn"),
            ];
            let mut baseline = DriftFollower::new(today, target.clone());
            baseline.read_lines(&all);
            let expected = baseline.finish(0);

            let permuted: Vec<ReadLine> = order.into_iter().map(|index| all[index].clone()).collect();
            let mut shuffled = DriftFollower::new(today, target);
            shuffled.read_lines(&permuted);
            prop_assert_eq!(shuffled.finish(0), expected);
        }
    }
}
