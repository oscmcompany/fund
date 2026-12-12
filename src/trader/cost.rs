//! Reading, following, and refitting the profile bucket's cost model versions against this host's and shipped
//! journals.

use std::collections::BTreeSet;

use chrono::Utc;

use crate::broker::Broker;
use crate::common::cost::lineage::{
    CostModelFollowed, Followed, Journaled, LineageRead, RootRefusal, Step, Walk, follow, sessions,
};
use crate::common::cost::model::{CostKey, CostModel, CostPin};
use crate::common::cost::refit::{Reach, RefitRefusal, Refitting, next_version, origin};
use crate::common::cost::store::{SessionLines, fold_sessions, listed_sessions, reach_sessions};
use crate::common::journal::{Observation, ReadLine};
use crate::common::learning::registry::ModelName;
use crate::common::monoid::Monoid;
use crate::common::order::unfollowed;
use crate::common::storage::{ConfigurationKey, Host, JournalKey, Key, SeriesPrefix};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;
use crate::journal::Journal;
use crate::storage::{Bucket, BucketError};

/// The cost model version a run prices with, as its playbook's rule reached it, which the run's refit folds into.
pub enum CostChosen {
    Pinned { pin: CostPin, model: CostModel },
    Lineage(Box<Followed>),
}

impl CostChosen {
    /// The model every decision of the run is priced with.
    pub fn model(&self) -> &CostModel {
        match self {
            Self::Pinned { model, .. } => model,
            Self::Lineage(followed) => followed.model(),
        }
    }

    /// The record journaled at the run's start, naming the version chosen.
    pub fn record(&self) -> CostModelFollowed {
        match self {
            Self::Pinned { pin, .. } => CostModelFollowed::pinned(pin),
            Self::Lineage(followed) => followed.record().clone(),
        }
    }

    /// The name the run's refit writes under, which a refused refit's record names.
    pub fn name(&self) -> &ModelName {
        match self {
            Self::Pinned { pin, .. } => pin.key().name(),
            Self::Lineage(followed) => followed.record().chosen().key().name(),
        }
    }
}

/// Why following a cost lineage at boot failed: its stored versions did not read, or its root was refused.
#[derive(Debug, thiserror::Error)]
pub enum CostFollowRefusal {
    #[error("the cost model's versions were not read: {0}")]
    VersionsUnread(RefitRefusal),
    #[error("the cost lineage's root was refused: {0}")]
    Root(RootRefusal),
}

/// The newest version a verified chain reaches from `root`, read newest first through the root and the versions below it
/// written in its session, each refit's runs and journaled bytes checked against the journals of the sessions the
/// versions name.
pub async fn follow_lineage(
    profile: &Bucket,
    journal: &Journal,
    root: &CostPin,
) -> Result<Followed, CostFollowRefusal> {
    let mut read = LineageRead::new(root);
    let versions = stored_costs(profile, root.key().name(), |key, bytes| {
        Ok(read.step(key, bytes))
    })
    .await
    .map_err(CostFollowRefusal::VersionsUnread)?;
    let shipped = shipped_sessions(profile).await;
    let journaled = boot_journaled(
        sessions(root, &versions),
        shipped,
        async |shipped, session| session_journal(profile, journal, shipped, session).await,
    )
    .await;
    follow(root, &versions, &journaled).map_err(CostFollowRefusal::Root)
}

/// What the journals of `sessions` hold for following a lineage at boot, each read by `read` beside the sessions
/// `shipped` lists. A failed listing leaves this host's own journals, and a journal that does not read holds nothing,
/// each logged: a link it vouched for is then refused at its own version and the run follows the version below, where
/// refusing the run would repeat on every boot until an operator re-rooted.
async fn boot_journaled(
    sessions: BTreeSet<SessionDate>,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(&BTreeSet<SessionDate>, SessionDate) -> Result<SessionLines, String>,
) -> Journaled {
    let shipped = shipped.unwrap_or_else(|error| {
        tracing::error!(%error, "Cost lineage reads this host's journals alone: the shipped ones were not listed");
        BTreeSet::new()
    });
    let mut journaled = Journaled::default();
    for session in sessions {
        let lines = match read(&shipped, session).await {
            Ok(lines) => lines.lines(),
            Err(cause) => {
                tracing::error!(%cause, %session, "Cost lineage reads a journal as holding nothing: it did not read");
                Vec::new()
            }
        };
        journaled = journaled.combine(Journaled::of(session, &lines));
    }
    journaled
}

/// The sessions whose journal this host shipped to the profile bucket, listed rather than probed, since a read of a
/// session never shipped is refused under the trader's grant rather than answered absent.
pub async fn shipped_sessions(profile: &Bucket) -> Result<BTreeSet<SessionDate>, BucketError> {
    let listed = profile.list(&SeriesPrefix::journals(Host::Trader)).await?;
    Ok(listed_sessions(&listed))
}

/// `session`'s journal as this host's own file and the shipped copy together hold it, the shipped copy read only when
/// `shipped` lists it.
pub async fn session_journal(
    profile: &Bucket,
    journal: &Journal,
    shipped: &BTreeSet<SessionDate>,
    session: SessionDate,
) -> Result<SessionLines, String> {
    let local = journal
        .session_lines(session)
        .map_err(|error| error.to_string())?;
    let fetch = async |session| {
        let key = JournalKey::new(Host::Trader, session);
        match profile.get(&Key::from(key)).await {
            Ok(Some(bytes)) => crate::storage::journal::decode(&key, bytes)
                .map_err(|refusal| format!("{refusal:?}")),
            Ok(None) => Err(format!("the journal of {session} was listed but is gone")),
            Err(error) => Err(error.to_string()),
        }
    };
    session_lines(local, shipped, session, fetch).await
}

/// `session`'s lines from `local`, this host's own, merged with the shipped copy `fetch` reads, which is asked for only
/// when `shipped` lists the session, so a host replacing another within a session still reads the records the earlier
/// one shipped; a failed read of a listed session is an error, never absence.
pub async fn session_lines(
    local: Vec<ReadLine>,
    shipped: &BTreeSet<SessionDate>,
    session: SessionDate,
    fetch: impl AsyncFnOnce(SessionDate) -> Result<Vec<ReadLine>, String>,
) -> Result<SessionLines, String> {
    let shipped = match shipped.contains(&session) {
        true => Some(fetch(session).await?),
        false => None,
    };
    Ok(SessionLines::of(local, shipped))
}

/// Journals each fill the account reports from `since` through `today` that no run journaled, as `unfollowed` sorts it
/// against every session's lines in that span, so the refit costs a late fill of an acknowledged order, one a run that
/// died before its tail left included, and counts any other, the backstop's close among them; a failed read or refused
/// write is logged, and the next run's end reads those fills again.
async fn journal_unfollowed(
    broker: &impl Broker,
    since: SessionDate,
    today: SessionDate,
    journal: &mut Journal,
) {
    let fills = match broker.fills_after(since.midnight()).await {
        Ok(fills) => fills,
        Err(error) => {
            tracing::error!(%error, "Unfollowed fills not read");
            return;
        }
    };
    let mut lines = Vec::new();
    let mut session = since;
    while session <= today {
        match journal.session_lines(session) {
            Ok(read) => lines.extend(read),
            Err(error) => {
                tracing::error!(%error, %session, "Unfollowed fills not read: the journal did not read");
                return;
            }
        }
        session = session.plus_calendar_days(1);
    }
    for observation in unfollowed(&lines, &fills) {
        if let Err(error) = journal.append(Utc::now(), observation) {
            tracing::error!(%error, "Unfollowed fill was not journaled");
        }
    }
}

/// Refits `chosen` through `today`, journaling unfollowed fills of the sessions it reads (or of `today` alone when
/// stored versions do not read) and the refit record before writing the new version to `profile`.
pub async fn refit_and_write(
    broker: &impl Broker,
    profile: &Bucket,
    chosen: &CostChosen,
    calendar: &TradingCalendar,
    today: SessionDate,
    journal: &mut Journal,
) -> Result<(), RefitRefusal> {
    let refitting = match chosen {
        CostChosen::Pinned { pin, .. } => {
            let mut walk = Walk::new(today);
            let stored = match stored_costs(profile, pin.key().name(), |key, bytes| {
                Ok(walk.step(&CostPin::of(key.clone(), bytes), &origin(key, bytes)?))
            })
            .await
            {
                Ok(versions) => reach(&walk, journal, today).map(|reach| (versions, reach)),
                Err(refusal) => Err(refusal),
            };
            let since = stored.as_ref().map_or(today, |(_, reach)| reach.since());
            journal_unfollowed(broker, since, today, journal).await;
            let (versions, reach) = stored?;
            let (journals, absent) =
                session_journals(profile, journal, calendar, reach.since(), today).await?;
            next_version(pin, &versions, reach, absent, &journals, today, Utc::now())?
        }
        CostChosen::Lineage(followed) => {
            let reach = reach(&followed.walk(today), journal, today);
            let since = reach.as_ref().map_or(today, |reach| reach.since());
            journal_unfollowed(broker, since, today, journal).await;
            let reach = reach?;
            let (journals, absent) =
                session_journals(profile, journal, calendar, reach.since(), today).await?;
            let newest = newest_cost(profile, followed.record().chosen().key()).await?;
            followed.next_version(&newest, reach, absent, &journals, today, Utc::now())?
        }
    };
    let next = match refitting {
        Refitting::Next(next) => next,
        Refitting::NothingCosted { uncosted } => {
            tracing::info!(?uncosted, "Cost model not refit: no fill was costed");
            return Ok(());
        }
    };
    let version = next.key.version();
    let reach = next.refitted.reach().cloned();
    // Journaled at the instant whose session the version names, so the record is filed in a journal the lineage reads.
    journal
        .append(
            next.at,
            Observation::CostModelRefitted(Box::new(next.refitted)),
        )
        .map_err(|error| RefitRefusal::NotJournaled {
            version,
            cause: error.to_string(),
        })?;
    profile
        .create(&ConfigurationKey::CostModel(next.key), next.bytes)
        .await
        .map_err(|error| RefitRefusal::NotWritten {
            version,
            cause: error.to_string(),
        })?;
    tracing::info!(version = version.get(), ?reach, "Cost model refit");
    Ok(())
}

/// Where `walk`'s refit begins reading, from every journal this host holds before `today` when the walk searches them.
fn reach(walk: &Walk, journal: &Journal, today: SessionDate) -> Result<Reach, RefitRefusal> {
    let mut journals = Vec::new();
    if walk.searches() {
        let held = journal
            .sessions()
            .map_err(|error| RefitRefusal::JournalUnread {
                session: today,
                cause: error.to_string(),
            })?;
        for session in reach_sessions(walk, held, today) {
            let lines =
                journal
                    .session_lines(session)
                    .map_err(|error| RefitRefusal::JournalUnread {
                        session,
                        cause: error.to_string(),
                    })?;
            journals.push((session, lines));
        }
    }
    let reach = walk.reach(&journals);
    match &reach {
        Reach::Refitted { .. } | Reach::Followed { .. } => {}
        Reach::Unfollowed { session } => {
            tracing::warn!(%session, "Cost model refit reads only its own session: no journal names the upload")
        }
    }
    Ok(reach)
}

/// The lines of each session's journal from `since` through `today`, read as `session_journal` reads them, and the
/// trading days of `calendar` found in neither place, as `fold_sessions` divides them.
async fn session_journals(
    profile: &Bucket,
    journal: &Journal,
    calendar: &TradingCalendar,
    since: SessionDate,
    today: SessionDate,
) -> Result<(Vec<(SessionDate, Vec<ReadLine>)>, BTreeSet<SessionDate>), RefitRefusal> {
    let shipped =
        shipped_sessions(profile)
            .await
            .map_err(|error| RefitRefusal::JournalsUnlisted {
                cause: error.to_string(),
            })?;
    let mut found = Vec::new();
    let mut session = since;
    while session <= today {
        let lines = session_journal(profile, journal, &shipped, session)
            .await
            .map_err(|cause| RefitRefusal::JournalUnread { session, cause })?;
        found.push((session, lines));
        session = session.plus_calendar_days(1);
    }
    let (journals, absent) = fold_sessions(found, calendar);
    if !absent.is_empty() {
        tracing::warn!(
            ?absent,
            "Cost model refit skips trading days with no journal"
        );
    }
    Ok((journals, absent))
}

/// The newest version stored under `chosen`'s name, `chosen` itself when none newer is listed, listed when the refit
/// runs so a version another host stored since the run followed its lineage is written after rather than onto.
async fn newest_cost(profile: &Bucket, chosen: &CostKey) -> Result<CostKey, RefitRefusal> {
    let listed = profile
        .list(&SeriesPrefix::cost_versions(chosen.name()))
        .await
        .map_err(|error| RefitRefusal::VersionsUnlisted {
            cause: error.to_string(),
        })?;
    Ok(listed
        .iter()
        .filter_map(|path| ConfigurationKey::cost_model(path))
        .fold(chosen.clone(), |newest, key| {
            match key.version() > newest.version() {
                true => key,
                false => newest,
            }
        }))
}

/// The stored versions under `name` with their bytes, newest first, read down to the first at which `walk` ends, so the
/// reads grow with the versions the caller needs rather than with every version stored.
async fn stored_costs(
    profile: &Bucket,
    name: &ModelName,
    mut walk: impl FnMut(&CostKey, &[u8]) -> Result<Step, RefitRefusal>,
) -> Result<Vec<(CostKey, Vec<u8>)>, RefitRefusal> {
    let listed = profile
        .list(&SeriesPrefix::cost_versions(name))
        .await
        .map_err(|error| RefitRefusal::VersionsUnlisted {
            cause: error.to_string(),
        })?;
    let mut keys: Vec<CostKey> = listed
        .iter()
        .filter_map(|path| ConfigurationKey::cost_model(path))
        .collect();
    keys.sort_by_key(|key| std::cmp::Reverse(key.version()));
    let mut versions = Vec::new();
    for key in keys {
        let version = key.version();
        let bytes = profile
            .get(&ConfigurationKey::CostModel(key.clone()))
            .await
            .map_err(|error| RefitRefusal::VersionUnread {
                version,
                cause: error.to_string(),
            })?
            .ok_or(RefitRefusal::VersionAbsent { version })?;
        let step = walk(&key, &bytes)?;
        versions.push((key, bytes));
        match step {
            Step::Continue => {}
            Step::End => break,
        }
    }
    Ok(versions)
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, NaiveDate};

    use super::*;
    use crate::broker::{BrokerError, BrokerOrder, BrokerOrderId};
    use crate::common::book::{Book, Fill, Side};
    use crate::common::cost::model::Origin;
    use crate::common::guard::TradabilityRead;
    use crate::common::journal::{Record, RunId, read};
    use crate::common::market::{DollarVolume, Price, Shares, Symbol};
    use crate::common::order::{
        Acknowledgement, BrokerFill, ClientOrderId, FillId, OrderAcknowledged, OrderRequest,
    };

    /// A broker error for tests that need one, whose display reads `timed out`.
    fn unanswered() -> BrokerError {
        BrokerError::Unanswered {
            cause: "timed out".to_string(),
        }
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
    }

    fn lines(text: &str) -> Vec<ReadLine> {
        read(text)
    }

    fn cost_key(version: u32) -> CostKey {
        CostKey::new(
            ModelName::new("by_name").unwrap(),
            std::num::NonZeroU32::new(version).unwrap(),
        )
    }

    /// A journal line of run `run` at `sequence`.
    fn record_line(run: u128, sequence: u64) -> ReadLine {
        let pin = CostPin::of(cost_key(1), b"upload");
        let record = Record::new(
            RunId::new(uuid::Uuid::from_u128(run)),
            std::num::NonZeroU64::new(sequence).unwrap(),
            "2026-10-06T15:00:00Z".parse().unwrap(),
            None,
            Observation::CostModelFollowed(Box::new(CostModelFollowed::pinned(&pin))),
        );
        lines(&record.encode()).remove(0)
    }

    /// A broker that reports `fills` and answers nothing else.
    struct Reporting {
        fills: Vec<BrokerFill>,
    }

    impl Broker for Reporting {
        async fn submit(&self, _: &OrderRequest) -> Result<BrokerOrder, BrokerError> {
            Err(unanswered())
        }

        async fn order(&self, _: ClientOrderId) -> Result<BrokerOrder, BrokerError> {
            Err(unanswered())
        }

        async fn cancel(&self, _: &BrokerOrderId) -> Result<(), BrokerError> {
            Err(unanswered())
        }

        async fn tradability(&self, _: &[Symbol]) -> Result<TradabilityRead, BrokerError> {
            Err(unanswered())
        }

        async fn book(&self) -> Result<Book, BrokerError> {
            Err(unanswered())
        }

        async fn close_all(&self) -> Result<(), BrokerError> {
            Err(unanswered())
        }

        async fn any_order_open(&self) -> Result<bool, BrokerError> {
            Err(unanswered())
        }

        async fn fills_after(&self, after: DateTime<Utc>) -> Result<Vec<BrokerFill>, BrokerError> {
            Ok(self
                .fills
                .iter()
                .filter(|fill| fill.fill().filled_against() > after)
                .cloned()
                .collect())
        }
    }

    /// A fill of an order an earlier session's run acknowledged and died before journaling is journaled by a later
    /// session's tail, costed under its order, since the tail reads every session the refit does.
    #[tokio::test]
    async fn test_a_fill_an_earlier_session_left_is_journaled_by_a_later_tail() {
        let directory =
            std::env::temp_dir().join(format!("fund-unfollowed-{}", uuid::Uuid::new_v4()));
        let run = RunId::new(uuid::Uuid::from_u128(1));
        let mut journal = Journal::open(&directory, run).unwrap();
        let earlier: DateTime<Utc> = "2026-10-06T15:00:00Z".parse().unwrap();
        let id = ClientOrderId::new(run, 0);
        let order = BrokerOrderId::new("broker-1".to_string());
        journal
            .append(
                earlier,
                Observation::OrderAcknowledged(OrderAcknowledged::new(
                    id,
                    order.clone(),
                    earlier,
                    1_000,
                    Acknowledgement::Answered,
                )),
            )
            .unwrap();
        let fill = Fill::new(
            earlier,
            symbol("AAA"),
            Side::Sell,
            Shares::whole(1).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
            DollarVolume::default(),
        )
        .unwrap();
        let broker = Reporting {
            fills: vec![BrokerFill::new(
                FillId::new("late".to_string()),
                order,
                fill,
            )],
        };
        journal_unfollowed(&broker, session(6), session(7), &mut journal).await;
        let journaled: Vec<serde_json::Value> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "jsonl")
            })
            .flat_map(|path| {
                let contents = std::fs::read_to_string(path).unwrap();
                contents
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .collect::<Vec<_>>()
            })
            .filter(|record| record["event_type"] == "order_filled")
            .collect();
        assert_eq!(journaled.len(), 1);
        assert_eq!(
            (
                journaled[0]["payload"]["client_order_id"].as_str(),
                journaled[0]["payload"]["fill_id"].as_str()
            ),
            (
                Some("fund:00000000-0000-0000-0000-000000000001:0"),
                Some("late")
            )
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// At boot a shipped listing that failed leaves this host's journals alone to read, and a journal that did not read
    /// holds nothing, so a link it vouched for is refused at its own version and the run follows the version below
    /// rather than refusing to start on every boot.
    #[tokio::test]
    async fn test_a_journal_unread_at_boot_holds_nothing_rather_than_refusing_the_run() {
        let journaled = boot_journaled(
            BTreeSet::from([session(5), session(6)]),
            Err(BucketError::List {
                series: SeriesPrefix::journals(Host::Trader),
                reason: "listing the journals failed".to_string(),
            }),
            async |shipped: &BTreeSet<SessionDate>, read: SessionDate| match (
                shipped.is_empty(),
                read == session(5),
            ) {
                (true, true) => Err("the journal of 2026-10-05 did not read".to_string()),
                (true, false) => Ok(SessionLines::Found(vec![record_line(1, 1)])),
                (false, true | false) => panic!("no session was listed"),
            },
        )
        .await;
        assert_eq!(journaled, Journaled::of(session(6), &[record_line(1, 1)]));
    }

    /// A host started within a session another host shipped reads both hosts' records, each once, and its own alone
    /// when nothing was shipped.
    #[tokio::test]
    async fn test_a_sessions_lines_merge_this_hosts_with_the_shipped_copy() {
        let listed = BTreeSet::from([session(6)]);
        let shipped = async |_| Ok(vec![record_line(1, 1), record_line(1, 2)]);
        assert_eq!(
            session_lines(vec![record_line(2, 1)], &listed, session(6), shipped).await,
            Ok(SessionLines::Found(vec![
                record_line(1, 1),
                record_line(1, 2),
                record_line(2, 1)
            ]))
        );
        let local = vec![record_line(1, 1), record_line(1, 2), record_line(1, 3)];
        assert_eq!(
            session_lines(local.clone(), &listed, session(6), shipped).await,
            Ok(SessionLines::Found(local.clone()))
        );
        assert_eq!(
            session_lines(local.clone(), &BTreeSet::new(), session(6), shipped).await,
            Ok(SessionLines::Found(local))
        );
        assert_eq!(
            session_lines(Vec::new(), &BTreeSet::new(), session(6), shipped).await,
            Ok(SessionLines::Absent)
        );
        assert_eq!(SessionLines::Found(lines("found")).lines(), lines("found"));
        assert_eq!(SessionLines::Absent.lines(), Vec::new());
    }

    /// A session the listing does not name is absent without a read, since the trader's grant answers such a read 403;
    /// a listed session is read, and a refused read of it is an error rather than absence.
    #[tokio::test]
    async fn test_only_a_listed_session_is_read_from_the_shipped_copies() {
        let listed = listed_sessions(&[
            Key::from(JournalKey::new(Host::Trader, session(6))).path(),
            "records/journal/producer=trader/year=2026/month=10/day=07/data.parquet.metadata"
                .to_string(),
        ]);
        assert_eq!(listed, BTreeSet::from([session(6)]));
        assert_eq!(
            SeriesPrefix::journals(Host::Trader).as_str(),
            "records/journal/producer=trader/"
        );
        let refused = async |_| Err::<Vec<ReadLine>, _>("refused with 403".to_string());
        assert_eq!(
            session_lines(Vec::new(), &listed, session(10), refused).await,
            Ok(SessionLines::Absent)
        );
        assert_eq!(
            session_lines(Vec::new(), &listed, session(6), refused).await,
            Err("refused with 403".to_string())
        );
        let fetched = async |_| Ok(lines("shipped"));
        assert_eq!(
            session_lines(Vec::new(), &listed, session(6), fetched).await,
            Ok(SessionLines::Found(lines("shipped")))
        );
    }

    /// A walk past an upload with no refit searches only the journals of sessions before today for the run that
    /// followed it.
    #[test]
    fn test_a_searching_reach_reads_only_the_sessions_before_today() {
        let upload = CostPin::of(cost_key(1), b"upload");
        let reached = |followed_on: &[&str]| {
            let directory =
                std::env::temp_dir().join(format!("fund-trader-reach-{}", uuid::Uuid::new_v4()));
            let mut journal =
                Journal::open(&directory, RunId::new(uuid::Uuid::from_u128(3))).unwrap();
            for day in followed_on {
                journal
                    .append(
                        format!("2026-10-{day}T15:00:00Z").parse().unwrap(),
                        Observation::CostModelFollowed(Box::new(CostModelFollowed::pinned(
                            &upload,
                        ))),
                    )
                    .unwrap();
            }
            let mut walk = Walk::new(session(7));
            assert_eq!(walk.step(&upload, &Origin::Uploaded), Step::Continue);
            let reach = reach(&walk, &journal, session(7)).unwrap();
            std::fs::remove_dir_all(&directory).unwrap();
            reach
        };
        assert_eq!(
            reached(&["06", "07", "08"]),
            Reach::Followed {
                upload: upload.clone(),
                session: session(6)
            }
        );
        assert_eq!(
            reached(&["07", "08"]),
            Reach::Unfollowed {
                session: session(7)
            }
        );
    }
}
