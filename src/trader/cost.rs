//! Reading, following, and refitting the profile bucket's cost model versions against this host's and shipped
//! journals.

use std::collections::BTreeSet;

use chrono::Utc;

use crate::broker::Broker;
use crate::common::cost::lineage::{
    CostModelFollowed, CostRooted, Followed, Journaled, LineageRead, Rerooting, RootRefusal,
    RootedRefusal, Step, Unrecorded, Walk, follow, sessions,
};
use crate::common::cost::model::{CostKey, CostModel, CostOpenRefusal, CostPin};
use crate::common::cost::refit::{
    CostModelRefitRefused, Reach, RefitRefusal, Refitting, next_version, origin,
};
use crate::common::cost::store::{fold_sessions, listed_versions, newest_root};
use crate::common::journal::{Observation, ReadLine, SessionLines};
use crate::common::learning::registry::ModelName;
use crate::common::monoid::Monoid;
use crate::common::order::unfollowed;
use crate::common::storage::{ConfigurationKey, Host, SeriesPrefix};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;
use crate::journal::Journal;
use crate::records::{SessionJournalRefusal, session_journal, shipped_sessions};
use crate::storage::{Bucket, BucketError};

/// The cost model version a run prices with, as its playbook's rule reached it, which the run's refit folds into.
/// Guaranteed by construction to pair a pin only with the model opened against it.
pub struct CostChosen(Chosen);

enum Chosen {
    Pinned { pin: CostPin, model: CostModel },
    Lineage(Box<Followed>),
}

impl CostChosen {
    /// Opens `bytes` against `pin`, guaranteeing the pin and model agree.
    pub fn open_pinned(pin: CostPin, bytes: &[u8]) -> Result<Self, CostOpenRefusal> {
        let model = CostModel::open(&pin, bytes)?;
        Ok(Self(Chosen::Pinned { pin, model }))
    }

    /// The version a verified lineage walk reached.
    pub fn lineage(followed: Followed) -> Self {
        Self(Chosen::Lineage(Box::new(followed)))
    }

    /// The model every decision of the run is priced with.
    pub fn model(&self) -> &CostModel {
        match &self.0 {
            Chosen::Pinned { model, .. } => model,
            Chosen::Lineage(followed) => followed.model(),
        }
    }

    /// The record journaled at the run's start, naming the version chosen.
    pub fn record(&self) -> CostModelFollowed {
        match &self.0 {
            Chosen::Pinned { pin, .. } => CostModelFollowed::pinned(pin),
            Chosen::Lineage(followed) => followed.record().clone(),
        }
    }

    /// The name the run's refit writes under, which a refused refit's record names.
    pub fn name(&self) -> &ModelName {
        match &self.0 {
            Chosen::Pinned { pin, .. } => pin.key().name(),
            Chosen::Lineage(followed) => followed.record().chosen().key().name(),
        }
    }
}

/// Why following a cost lineage at boot failed: its stored versions did not read, no root was derived, or its root was
/// refused.
#[derive(Debug, thiserror::Error)]
pub enum CostFollowRefusal {
    #[error("the cost model's versions were not read: {0}")]
    VersionsUnread(RefitRefusal),
    /// None of the versions listed under the name was uploaded or recorded as a root.
    #[error(
        "no root was derived under {name}: none of its {listed} versions was uploaded or recorded as a root"
    )]
    Underived { name: ModelName, listed: usize },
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
    verified(profile, journal, root, &versions).await
}

/// The newest version a verified chain reaches from the root derived under `name`, followed as `follow_lineage` follows
/// a stated root, and the chosen version recorded as the next root once the chain passes `REROOTING_LENGTH`; a root
/// record that is not trusted is logged and the root derived from the uploads alone.
pub async fn follow_derived(
    profile: &Bucket,
    journal: &Journal,
    name: &ModelName,
) -> Result<Followed, CostFollowRefusal> {
    let listed = listed_costs(profile, name)
        .await
        .map_err(CostFollowRefusal::VersionsUnread)?;
    let shipped = shipped_sessions(profile, Host::Trader)
        .await
        .unwrap_or_else(|error| {
            tracing::error!(%error, "Cost lineage's root record is checked against this host's journals alone: the shipped ones were not listed");
            BTreeSet::new()
        });
    let fetch = async |key: &CostKey| profile.get(&ConfigurationKey::CostRoot(key.clone())).await;
    let read =
        async |session| session_journal(profile, Host::Trader, journal, &shipped, session).await;
    let rooted = newest_rooted(&listed, &fetch, &read).await;
    let mut lineage = LineageRead::derived(rooted);
    let versions = read_costs(profile, &listed, |key, bytes| Ok(lineage.step(key, bytes)))
        .await
        .map_err(CostFollowRefusal::VersionsUnread)?;
    let root = lineage
        .root()
        .cloned()
        .ok_or(CostFollowRefusal::Underived {
            name: name.clone(),
            listed: versions.len(),
        })?;
    let followed = verified(profile, journal, &root, &versions).await?;
    let rerooting = match followed.rooted(SessionDate::at(Utc::now())) {
        None => Rerooting::Within,
        Some(rooted) => {
            let write = async |key: &CostKey, bytes: Vec<u8>| {
                profile
                    .create(&ConfigurationKey::CostRoot(key.clone()), bytes)
                    .await
            };
            reroot(&listed, rooted, &fetch, &read, write).await
        }
    };
    Ok(followed.rerooted(rerooting))
}

/// The pin the newest root record among `listed` names, `None` when none is listed or the newest is not trusted, which
/// is logged.
async fn newest_rooted(
    listed: &[String],
    fetch: impl AsyncFn(&CostKey) -> Result<Option<Vec<u8>>, BucketError>,
    read: impl AsyncFn(SessionDate) -> Result<SessionLines, SessionJournalRefusal>,
) -> Option<CostPin> {
    let key = newest_root(listed)?;
    match rooted_at(&key, fetch, read).await {
        Ok(root) => Some(root),
        Err(refusal) => {
            tracing::error!(%refusal, version = key.version().get(), "Cost lineage's root record was refused; the root is derived from the uploads alone");
            None
        }
    }
}

/// The root the record stored beside `key` names, as `fetch` returns it, trusted only when the journal of the session
/// it names, as `read` returns it, holds the run that recorded it.
async fn rooted_at(
    key: &CostKey,
    fetch: impl AsyncFn(&CostKey) -> Result<Option<Vec<u8>>, BucketError>,
    read: impl AsyncFn(SessionDate) -> Result<SessionLines, SessionJournalRefusal>,
) -> Result<CostPin, RootedRefusal> {
    let bytes = fetch(key)
        .await
        .map_err(|error| RootedRefusal::Unfetched {
            stored: key.clone(),
            cause: error.to_string(),
        })?
        .ok_or_else(|| RootedRefusal::Vanished {
            stored: key.clone(),
        })?;
    let rooted = CostRooted::decode(key, &bytes)?;
    let session = rooted.session();
    let lines = read(session)
        .await
        .map_err(|cause| RootedRefusal::JournalUnread {
            session,
            cause: cause.to_string(),
        })?;
    Ok(rooted.journaled(&lines.lines())?.root().clone())
}

/// Records `rooted` beside its version by `write`, unless `listed` already holds a record there: one trusted stands
/// as recorded, and one refused is left for an operator to repair rather than written over, since the write would
/// only be refused again.
async fn reroot(
    listed: &[String],
    rooted: CostRooted,
    fetch: impl AsyncFn(&CostKey) -> Result<Option<Vec<u8>>, BucketError>,
    read: impl AsyncFn(SessionDate) -> Result<SessionLines, SessionJournalRefusal>,
    write: impl AsyncFn(&CostKey, Vec<u8>) -> Result<(), BucketError>,
) -> Rerooting {
    let key = rooted.root().key().clone();
    let present = listed
        .iter()
        .any(|path| ConfigurationKey::cost_root(path).as_ref() == Some(&key));
    let unrecorded = match present {
        true => match rooted_at(&key, fetch, read).await {
            Ok(_) => return Rerooting::Recorded,
            Err(refusal) => Unrecorded::Present { refusal },
        },
        false => match write(&key, rooted.encode()).await {
            Ok(()) => return Rerooting::Recorded,
            Err(error) => Unrecorded::Absent {
                cause: error.to_string(),
            },
        },
    };
    tracing::error!(
        ?unrecorded,
        present = unrecorded.present(),
        version = key.version().get(),
        "Cost lineage's next root was not recorded"
    );
    Rerooting::Unrecorded(unrecorded)
}

/// The lineage from `root` through `versions`, each refit's runs and journaled bytes checked against the journals of
/// the sessions the versions name.
async fn verified(
    profile: &Bucket,
    journal: &Journal,
    root: &CostPin,
    versions: &[(CostKey, Vec<u8>)],
) -> Result<Followed, CostFollowRefusal> {
    let shipped = shipped_sessions(profile, Host::Trader).await;
    let journaled = boot_journaled(
        sessions(root, versions),
        shipped,
        async |shipped, session| {
            session_journal(profile, Host::Trader, journal, shipped, session).await
        },
    )
    .await;
    follow(root, versions, &journaled).map_err(CostFollowRefusal::Root)
}

/// What the journals of `sessions` hold for following a lineage at boot, each read by `read` beside the sessions
/// `shipped` lists. A failed listing leaves this host's own journals, and a journal that does not read holds nothing,
/// each logged: a link it vouched for is then refused at its own version and the run follows the version below, where
/// refusing the run would repeat on every boot until an operator re-rooted.
async fn boot_journaled(
    sessions: BTreeSet<SessionDate>,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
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

/// Journals each fill the account reports from `since` through `today` that no run journaled, as `unfollowed` sorts it
/// against every session's lines in that span as `read` merges this host's with the shipped copies, so the refit costs a
/// late fill of an acknowledged order, one a run that died before its tail left included, and counts any other, the
/// backstop's close among them; a failed read or refused write is logged, and the next run's end reads those fills again.
async fn journal_unfollowed(
    broker: &impl Broker,
    since: SessionDate,
    today: SessionDate,
    journal: &mut Journal,
    read: impl AsyncFn(&Journal, SessionDate) -> Result<SessionLines, SessionJournalRefusal>,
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
        match read(journal, session).await {
            Ok(read) => lines.extend(read.lines()),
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
/// its reach cannot be determined) and the refit record before writing the new version to `profile`; every journal is
/// read as this host's merged with the shipped copies, so a shipped listing that fails refuses the refit before any fill
/// is journaled, and a refit that costed no fill is refused as `RefitRefusal::NothingCosted`.
pub async fn refit_and_write(
    broker: &impl Broker,
    profile: &Bucket,
    chosen: &CostChosen,
    calendar: &TradingCalendar,
    today: SessionDate,
    journal: &mut Journal,
) -> Result<(), RefitRefusal> {
    let shipped = shipped_sessions(profile, Host::Trader)
        .await
        .map_err(|error| RefitRefusal::JournalsUnlisted {
            cause: error.to_string(),
        })?;
    let read = async |journal: &Journal, session| {
        session_journal(profile, Host::Trader, journal, &shipped, session).await
    };
    let refitting = match &chosen.0 {
        Chosen::Pinned { pin, .. } => {
            let mut walk = Walk::new(today);
            let stored = match stored_costs(profile, pin.key().name(), |key, bytes| {
                Ok(walk.step(&CostPin::of(key.clone(), bytes), &origin(key, bytes)?))
            })
            .await
            {
                Ok(versions) => reach(&walk, journal, &shipped, today, &read)
                    .await
                    .map(|reach| (versions, reach)),
                Err(refusal) => Err(refusal),
            };
            let since = stored.as_ref().map_or(today, |(_, reach)| reach.since());
            journal_unfollowed(broker, since, today, journal, &read).await;
            let (versions, reach) = stored?;
            let (journals, absent) =
                session_journals(journal, calendar, reach.since(), today, &read).await?;
            next_version(pin, &versions, reach, absent, &journals, today, Utc::now())?
        }
        Chosen::Lineage(followed) => {
            let reach = reach(&followed.walk(today), journal, &shipped, today, &read).await;
            let since = reach.as_ref().map_or(today, |reach| reach.since());
            journal_unfollowed(broker, since, today, journal, &read).await;
            let reach = reach?;
            let (journals, absent) =
                session_journals(journal, calendar, reach.since(), today, &read).await?;
            let newest = newest_cost(profile, followed.record().chosen().key()).await?;
            followed.next_version(&newest, reach, absent, &journals, today, Utc::now())?
        }
    };
    let next = match refitting {
        Refitting::Next(next) => next,
        Refitting::NothingCosted { uncosted } => {
            return Err(RefitRefusal::NothingCosted { uncosted });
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

/// Journals `refused`, the refusal of the refit of the cost model named `name`, and logs it, returning it when it
/// fails the run; a refusal the journal does not take is logged.
pub fn journal_refused(
    name: &ModelName,
    refused: RefitRefusal,
    journal: &mut Journal,
) -> Result<(), RefitRefusal> {
    let record = CostModelRefitRefused::new(name.clone(), refused.clone());
    if let Err(error) = journal.append(Utc::now(), Observation::CostModelRefitRefused(record)) {
        tracing::error!(%error, "Cost model refit refusal was not journaled");
    }
    match refused.fails_run() {
        true => {
            tracing::error!(%refused, "Cost model not refit");
            Err(refused)
        }
        false => {
            tracing::info!(%refused, "Cost model not refit");
            Ok(())
        }
    }
}

/// Where `walk`'s refit begins reading, from every journal before `today` that this host holds or `shipped` lists,
/// each as `read` merges the two, when the walk searches them.
async fn reach(
    walk: &Walk,
    journal: &Journal,
    shipped: &BTreeSet<SessionDate>,
    today: SessionDate,
    read: impl AsyncFn(&Journal, SessionDate) -> Result<SessionLines, SessionJournalRefusal>,
) -> Result<Reach, RefitRefusal> {
    let mut journals = Vec::new();
    if walk.searches() {
        let held = journal
            .sessions()
            .map_err(|error| RefitRefusal::JournalUnread {
                session: today,
                cause: error.to_string(),
            })?;
        let held: BTreeSet<SessionDate> = held.into_iter().chain(shipped.iter().copied()).collect();
        for session in held.into_iter().filter(|session| *session < today) {
            let lines =
                read(journal, session)
                    .await
                    .map_err(|cause| RefitRefusal::JournalUnread {
                        session,
                        cause: cause.to_string(),
                    })?;
            journals.push((session, lines.lines()));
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

/// The lines of each session's journal from `since` through `today`, as `read` merges this host's with the shipped
/// copies, and the trading days of `calendar` found in neither place, as `fold_sessions` divides them.
async fn session_journals(
    journal: &Journal,
    calendar: &TradingCalendar,
    since: SessionDate,
    today: SessionDate,
    read: impl AsyncFn(&Journal, SessionDate) -> Result<SessionLines, SessionJournalRefusal>,
) -> Result<(Vec<(SessionDate, Vec<ReadLine>)>, BTreeSet<SessionDate>), RefitRefusal> {
    let mut found = Vec::new();
    let mut session = since;
    while session <= today {
        let lines = read(journal, session)
            .await
            .map_err(|cause| RefitRefusal::JournalUnread {
                session,
                cause: cause.to_string(),
            })?;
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
    Ok(listed_versions(&listed)
        .into_iter()
        .next()
        .filter(|key| key.version() > chosen.version())
        .unwrap_or_else(|| chosen.clone()))
}

/// The stored versions under `name` with their bytes, newest first, read down to the first at which `walk` ends, so the
/// reads grow with the versions the caller needs rather than with every version stored.
async fn stored_costs(
    profile: &Bucket,
    name: &ModelName,
    walk: impl FnMut(&CostKey, &[u8]) -> Result<Step, RefitRefusal>,
) -> Result<Vec<(CostKey, Vec<u8>)>, RefitRefusal> {
    let listed = listed_costs(profile, name).await?;
    read_costs(profile, &listed, walk).await
}

/// Every path stored under the cost model `name`: its versions and their root records.
async fn listed_costs(profile: &Bucket, name: &ModelName) -> Result<Vec<String>, RefitRefusal> {
    profile
        .list(&SeriesPrefix::cost_versions(name))
        .await
        .map_err(|error| RefitRefusal::VersionsUnlisted {
            cause: error.to_string(),
        })
}

/// The versions among `listed` with their bytes, newest first, read down to the first at which `walk` ends.
async fn read_costs(
    profile: &Bucket,
    listed: &[String],
    mut walk: impl FnMut(&CostKey, &[u8]) -> Result<Step, RefitRefusal>,
) -> Result<Vec<(CostKey, Vec<u8>)>, RefitRefusal> {
    let mut versions = Vec::new();
    for key in listed_versions(listed) {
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
    use crate::common::cost::refit::Uncosted;
    use crate::common::guard::TradabilityRead;
    use crate::common::journal::{Record, RunId, read};
    use crate::common::market::{DollarVolume, Price, Shares, Symbol};
    use crate::common::monoid::Tally;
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

    /// This host's own journal of `session`, as a read finds it when nothing was shipped.
    async fn local(
        journal: &Journal,
        session: SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal> {
        journal
            .session_lines(session)
            .map(|lines| SessionLines::of(lines, None))
            .map_err(SessionJournalRefusal::Local)
    }

    /// The line `observation` makes as run `run` at `sequence`, journaled at `at`.
    fn observed_line(run: u128, sequence: u64, at: &str, observation: Observation) -> ReadLine {
        let record = Record::new(
            RunId::new(uuid::Uuid::from_u128(run)),
            std::num::NonZeroU64::new(sequence).unwrap(),
            at.parse().unwrap(),
            None,
            observation,
        );
        lines(&record.encode()).remove(0)
    }

    /// The `event_type` and payload of every record journaled under `directory`.
    fn journaled_records(directory: &std::path::Path) -> Vec<serde_json::Value> {
        std::fs::read_dir(directory)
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
            .collect()
    }

    /// A host replacing one whose disk held an earlier session reaches back to the run that followed the upload there,
    /// which only the shipped copy of that session holds, rather than reading its own session alone.
    #[tokio::test]
    async fn test_a_replaced_host_reaches_back_to_a_session_only_the_shipped_copy_holds() {
        let upload = CostPin::of(cost_key(1), b"upload");
        let directory =
            std::env::temp_dir().join(format!("fund-replaced-reach-{}", uuid::Uuid::new_v4()));
        let journal = Journal::open(&directory, RunId::new(uuid::Uuid::from_u128(9))).unwrap();
        let followed = observed_line(
            2,
            1,
            "2026-10-06T15:00:00Z",
            Observation::CostModelFollowed(Box::new(CostModelFollowed::pinned(&upload))),
        );
        let mut walk = Walk::new(session(7));
        assert_eq!(walk.step(&upload, &Origin::Uploaded), Step::Continue);
        let reached = reach(
            &walk,
            &journal,
            &BTreeSet::from([session(6)]),
            session(7),
            async |journal: &Journal, read: SessionDate| {
                let shipped = (read == session(6)).then(|| vec![followed.clone()]);
                local(journal, read)
                    .await
                    .map(|lines| SessionLines::of(lines.lines(), shipped))
            },
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(&directory).ok();
        assert_eq!(
            reached,
            Reach::Followed {
                upload,
                session: session(6)
            }
        );
    }

    /// A host replacing one whose disk held an earlier session journals a late fill of an order acknowledged there under
    /// its order, as the shipped copy of that session shows it, rather than as a fill no run acknowledged.
    #[tokio::test]
    async fn test_a_replaced_host_costs_a_fill_of_an_order_only_the_shipped_copy_acknowledged() {
        let directory =
            std::env::temp_dir().join(format!("fund-replaced-unfollowed-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(uuid::Uuid::from_u128(9))).unwrap();
        let earlier: DateTime<Utc> = "2026-10-06T15:00:00Z".parse().unwrap();
        let id = ClientOrderId::new(RunId::new(uuid::Uuid::from_u128(1)), 0);
        let order = BrokerOrderId::new("broker-1".to_string());
        let acknowledged = observed_line(
            1,
            1,
            "2026-10-06T15:00:00Z",
            Observation::OrderAcknowledged(OrderAcknowledged::new(
                id,
                order.clone(),
                earlier,
                1_000,
                Acknowledgement::Answered,
            )),
        );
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
        journal_unfollowed(
            &broker,
            session(6),
            session(7),
            &mut journal,
            async |journal: &Journal, read: SessionDate| {
                let shipped = (read == session(6)).then(|| vec![acknowledged.clone()]);
                local(journal, read)
                    .await
                    .map(|lines| SessionLines::of(lines.lines(), shipped))
            },
        )
        .await;
        let journaled = journaled_records(&directory);
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(
            journaled
                .iter()
                .map(|record| (
                    record["event_type"].as_str(),
                    record["payload"]["client_order_id"].as_str()
                ))
                .collect::<Vec<_>>(),
            [(
                Some("order_filled"),
                Some("fund:00000000-0000-0000-0000-000000000001:0")
            )]
        );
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
        journal_unfollowed(&broker, session(6), session(7), &mut journal, local).await;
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
                (true, true) => Err(SessionJournalRefusal::ListedButGone { session: read }),
                (true, false) => Ok(SessionLines::of(vec![record_line(1, 1)], None)),
                (false, true | false) => panic!("no session was listed"),
            },
        )
        .await;
        assert_eq!(journaled, Journaled::of(session(6), &[record_line(1, 1)]));
    }

    /// A refit that costed no fill journals why with its tally and lets the run succeed, where any other refusal is
    /// journaled and fails it, so a session's journal says why it holds no `cost_model_refitted`.
    #[test]
    fn test_a_refit_that_costed_nothing_is_journaled_with_its_tally_and_fails_nothing() {
        let directory =
            std::env::temp_dir().join(format!("fund-refit-refused-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(uuid::Uuid::from_u128(4))).unwrap();
        let name = ModelName::new("by_name").unwrap();
        let uncosted = [
            Uncosted::Increasing,
            Uncosted::Increasing,
            Uncosted::UnmeasuredSpread,
        ]
        .into_iter()
        .map(Tally::of)
        .fold(Tally::empty(), Tally::combine);
        let quiet = journal_refused(
            &name,
            RefitRefusal::NothingCosted { uncosted },
            &mut journal,
        );
        let spent = RefitRefusal::VersionsSpent {
            version: std::num::NonZeroU32::MAX,
        };
        let failed = journal_refused(&name, spent.clone(), &mut journal);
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
            .collect();
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(quiet, Ok(()));
        assert_eq!(failed, Err(spent));
        assert_eq!(
            journaled
                .iter()
                .map(|line| (line["event_type"].clone(), line["payload"].clone()))
                .collect::<Vec<_>>(),
            [
                (
                    serde_json::json!("cost_model_refit_refused"),
                    serde_json::json!({
                        "name": "by_name",
                        "refusal": {
                            "refusal": "nothing_costed",
                            "uncosted": {"increasing": 2, "unmeasured_spread": 1}
                        }
                    })
                ),
                (
                    serde_json::json!("cost_model_refit_refused"),
                    serde_json::json!({
                        "name": "by_name",
                        "refusal": {"refusal": "versions_spent", "version": 4294967295_u32}
                    })
                ),
            ]
        );
    }

    #[test]
    fn test_cost_chosen_validates_pinned_bytes_and_reports_followed_lineage() {
        use crate::common::cost::PerShare;
        use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
        use crate::common::cost::model::CostBasis;
        use crate::common::market::Dollars;

        let free = FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(
                Dollars::from_millionths(0),
                PerShare::from_millionths(0).unwrap(),
            )
            .unwrap(),
        };
        let model = CostModel::new(CostBasis::ByName(std::collections::BTreeMap::new()), free);
        let bytes = model.encode();
        let pin = CostPin::of(cost_key(1), &bytes);

        let expected_name = ModelName::new("by_name").unwrap();
        let chosen = CostChosen::open_pinned(pin.clone(), &bytes).unwrap();
        assert_eq!(chosen.model(), &model);
        assert_eq!(chosen.record(), CostModelFollowed::pinned(&pin));
        assert_eq!(chosen.name(), &expected_name);
        assert!(matches!(
            CostChosen::open_pinned(pin.clone(), b"corrupted"),
            Err(CostOpenRefusal::Digest { .. })
        ));

        let followed = follow(&pin, &[(cost_key(1), bytes)], &Journaled::default()).unwrap();
        let expected_record = followed.record().clone();
        let lineage = CostChosen::lineage(followed);
        assert_eq!(lineage.model(), &model);
        assert_eq!(lineage.record(), expected_record);
        assert_eq!(lineage.name(), &expected_name);
    }

    /// A walk past an upload with no refit searches only the journals of sessions before today for the run that
    /// followed it; a walk that does not search earlier journals never reads the journal directory.
    #[tokio::test]
    async fn test_a_searching_reach_reads_only_the_sessions_before_today() {
        let upload = CostPin::of(cost_key(1), b"upload");
        let reached = async |followed_on: &[&str]| {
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
            let reach = reach(&walk, &journal, &BTreeSet::new(), session(7), local)
                .await
                .unwrap();
            std::fs::remove_dir_all(&directory).unwrap();
            reach
        };
        assert_eq!(
            reached(&["06", "07", "08"]).await,
            Reach::Followed {
                upload: upload.clone(),
                session: session(6)
            }
        );
        assert_eq!(
            reached(&["07", "08"]).await,
            Reach::Unfollowed {
                session: session(7)
            }
        );

        let missing =
            std::env::temp_dir().join(format!("fund-trader-reach-gone-{}", uuid::Uuid::new_v4()));
        let journal = Journal::open(&missing, RunId::new(uuid::Uuid::from_u128(4))).unwrap();
        std::fs::remove_dir_all(&missing).unwrap();
        assert_eq!(
            reach(
                &Walk::new(session(7)),
                &journal,
                &BTreeSet::new(),
                session(7),
                local
            )
            .await
            .unwrap(),
            Reach::Unfollowed {
                session: session(7)
            }
        );
    }

    /// A root record naming version 22 over a chain of 22, recorded in `session(23)`, and its bytes.
    fn root_record() -> (CostPin, Vec<u8>) {
        let pin = CostPin::of(cost_key(22), b"chosen");
        let bytes = serde_json::to_vec(&serde_json::json!({
            "root": serde_json::to_value(&pin).unwrap(),
            "length": 22,
            "session": "2026-10-23",
        }))
        .unwrap();
        (pin, bytes)
    }

    /// The journal line of a run that chose `pin` over a chain of 22 and journaled `rerooting` for it.
    fn followed_line(pin: &CostPin, rerooting: &str) -> ReadLine {
        let mut followed = serde_json::to_value(CostModelFollowed::pinned(pin)).unwrap();
        followed["length"] = serde_json::json!(22);
        followed["rerooting"] = serde_json::json!({ "outcome": rerooting });
        let record = Record::new(
            RunId::new(uuid::Uuid::from_u128(5)),
            std::num::NonZeroU64::new(1).unwrap(),
            "2026-10-23T15:00:00Z".parse().unwrap(),
            None,
            Observation::CostModelFollowed(Box::new(serde_json::from_value(followed).unwrap())),
        );
        lines(&record.encode()).remove(0)
    }

    fn path(key: ConfigurationKey) -> String {
        crate::common::storage::ObjectKey::path(&key)
    }

    fn unfetched() -> BucketError {
        BucketError::Get {
            path: "configuration/costs/by_name/22/root.json".to_string(),
            reason: "throttled".to_string(),
        }
    }

    /// A root record is the root only when it is fetched, reads, and the journal of the session it names holds the run
    /// that recorded it; one listed but gone, unfetched, garbled, unjournaled or beside an unread journal is refused
    /// with its cause, and with no record listed there is none.
    #[tokio::test]
    async fn test_a_root_record_is_trusted_only_when_its_session_journaled_recording_it() {
        let (pin, bytes) = root_record();
        let stored = cost_key(22);
        let listed = [
            path(ConfigurationKey::CostModel(cost_key(22))),
            path(ConfigurationKey::CostRoot(cost_key(22))),
        ];
        let journaled = async |read: SessionDate| match read == session(23) {
            true => Ok(SessionLines::of(
                Vec::new(),
                Some(vec![followed_line(&pin, "recorded")]),
            )),
            false => panic!("only the named session is read"),
        };
        let fetched = async |_: &CostKey| Ok(Some(bytes.clone()));
        assert_eq!(
            rooted_at(&stored, fetched, journaled).await,
            Ok(pin.clone())
        );
        assert_eq!(
            newest_rooted(&listed, fetched, journaled).await,
            Some(pin.clone())
        );
        assert_eq!(newest_rooted(&listed[..1], fetched, journaled).await, None);
        let within =
            async |_: SessionDate| Ok(SessionLines::of(vec![followed_line(&pin, "within")], None));
        assert_eq!(
            rooted_at(&stored, fetched, within).await,
            Err(RootedRefusal::Unjournaled {
                root: cost_key(22),
                session: session(23)
            })
        );
        assert_eq!(newest_rooted(&listed, fetched, within).await, None);
        let unread =
            async |read: SessionDate| Err(SessionJournalRefusal::ListedButGone { session: read });
        assert_eq!(
            rooted_at(&stored, fetched, unread).await,
            Err(RootedRefusal::JournalUnread {
                session: session(23),
                cause: "the journal of 2026-10-23 was listed but is gone".to_string()
            })
        );
        assert_eq!(
            rooted_at(&stored, async |_: &CostKey| Ok(None), journaled).await,
            Err(RootedRefusal::Vanished {
                stored: cost_key(22)
            })
        );
        assert_eq!(
            rooted_at(&stored, async |_: &CostKey| Err(unfetched()), journaled).await,
            Err(RootedRefusal::Unfetched {
                stored: cost_key(22),
                cause: "reading configuration/costs/by_name/22/root.json failed: throttled"
                    .to_string()
            })
        );
        assert!(matches!(
            rooted_at(
                &stored,
                async |_: &CostKey| Ok(Some(b"garbage".to_vec())),
                journaled
            )
            .await,
            Err(RootedRefusal::Unreadable { .. })
        ));
    }

    /// An owed root record is written only where none is listed; one listed and refused is never written over, so the
    /// run journals it present for an operator, and a refused write journals it absent.
    #[tokio::test]
    async fn test_a_root_record_listed_and_refused_is_not_written_again() {
        let (pin, bytes) = root_record();
        let rooted = CostRooted::decode(&cost_key(22), &bytes).unwrap();
        let listed = [path(ConfigurationKey::CostRoot(cost_key(22)))];
        let fetched = async |_: &CostKey| Ok(Some(bytes.clone()));
        let silent = async |_: SessionDate| Ok(SessionLines::of(Vec::new(), None));
        let vouched = async |_: SessionDate| {
            Ok(SessionLines::of(
                vec![followed_line(&pin, "recorded")],
                None,
            ))
        };
        let never = async |_: &CostKey, _: Vec<u8>| -> Result<(), BucketError> {
            panic!("a listed root record is never written over")
        };
        assert_eq!(
            reroot(&listed, rooted.clone(), fetched, silent, never).await,
            Rerooting::Unrecorded(Unrecorded::Present {
                refusal: RootedRefusal::Unjournaled {
                    root: cost_key(22),
                    session: session(23)
                }
            })
        );
        assert_eq!(
            reroot(&listed, rooted.clone(), fetched, vouched, never).await,
            Rerooting::Recorded
        );
        let written = std::sync::Mutex::new(Vec::new());
        let write = async |key: &CostKey, body: Vec<u8>| {
            written.lock().unwrap().push((key.clone(), body));
            Ok(())
        };
        assert_eq!(
            reroot(&[], rooted.clone(), fetched, silent, write).await,
            Rerooting::Recorded
        );
        assert_eq!(
            *written.lock().unwrap(),
            vec![(cost_key(22), rooted.encode())]
        );
        let refused = async |_: &CostKey, _: Vec<u8>| {
            Err(BucketError::Contended {
                path: "configuration/costs/by_name/22/root.json".to_string(),
            })
        };
        let unrecorded = reroot(&[], rooted, fetched, silent, refused).await;
        assert_eq!(
            unrecorded,
            Rerooting::Unrecorded(Unrecorded::Absent {
                cause: "configuration/costs/by_name/22/root.json was written by someone else first; read it again"
                    .to_string()
            })
        );
    }
}
