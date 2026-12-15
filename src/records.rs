//! Starts a run's log file, journal and lock, and ships or reads a host's journal and log files in its profile bucket.
//! Recent sessions ship again on every run: a journal merges into its session's object, so another host's records of
//! the session stay, and a log replaces its object whole.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Mutex;

use chrono::Utc;
use tracing::{Level, Span};
use tracing_subscriber::filter::{EnvFilter, LevelFilter, Targets};
use tracing_subscriber::fmt;
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use uuid::Uuid;

use crate::common::journal::{
    ConfigurationResolved, Observation, ReadLine, RunId, SessionLines, listed_sessions, merge, read,
};
use crate::common::storage::{Host, JournalKey, Key, LogsKey, SeriesPrefix, Service};
use crate::common::time::SessionDate;
use crate::journal::{Journal, UNKNOWN_COMMIT, built_commit, lock};
use crate::parameter::log_directory_from_environment;
use crate::storage::{self, Bucket, BucketError, logs};

/// The exit code of a run that could not start.
const REFUSED_TO_START: u8 = 2;

/// A run that could not start, its cause already logged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedToStart;

impl From<RefusedToStart> for ExitCode {
    fn from(_: RefusedToStart) -> Self {
        ExitCode::from(REFUSED_TO_START)
    }
}

/// A run whose subscriber is installed: its service, id and span, and why its log file did not open, if it did not.
pub struct Started {
    service: Service,
    run_id: RunId,
    span: Span,
    log_file_error: Option<std::io::Error>,
}

/// Installs the subscriber, logging to stdout and to `service`'s file for `today` in the resolved log directory, and
/// draws the run's id. A log file that did not open is reported by `Started::open`, inside the run's span.
pub fn start(service: Service, today: SessionDate) -> Started {
    let log_file = log_directory_from_environment().map(|directory| {
        std::fs::create_dir_all(&directory).and_then(|()| {
            File::options()
                .create(true)
                .append(true)
                .open(directory.join(log_file_name(&service, today)))
        })
    });
    // A refused log directory is reported with the other parameters; only a directory that resolved can fail to open.
    let (log_writer, log_file_error) = match log_file {
        Ok(Ok(file)) => (Some(Mutex::new(file)), None),
        Ok(Err(error)) => (None, Some(error)),
        Err(_) => (None, None),
    };
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(
            fmt::layer()
                .json()
                .with_current_span(true)
                .with_span_list(false),
        )
        .with(log_writer.map(|writer| {
            fmt::layer()
                .json()
                .with_current_span(true)
                .with_span_list(false)
                .with_writer(writer)
                .with_filter(shipped_filter())
        }))
        .init();
    let run_id = RunId::new(Uuid::new_v4());
    let span = tracing::info_span!(
        "run",
        %run_id,
        commit = built_commit().map_or_else(|| UNKNOWN_COMMIT.to_string(), |commit| commit.to_string()),
    );
    Started {
        service,
        run_id,
        span,
        log_file_error,
    }
}

/// The parameters a binary resolved, or, once the refusal is logged, a refused start.
pub fn resolved<Parameters, Refusal: std::fmt::Display>(
    resolved: Result<(Parameters, ConfigurationResolved), Refusal>,
) -> Result<(Parameters, ConfigurationResolved), RefusedToStart> {
    resolved.map_err(|refusal| {
        tracing::error!(%refusal, "Parameters refused");
        RefusedToStart
    })
}

impl Started {
    /// The span every record of the run is logged under.
    pub fn span(&self) -> Span {
        self.span.clone()
    }

    /// Opens the run's journal in `journal_directory`, takes the service's lock, and journals `configuration` first;
    /// the lock is held while the returned file lives.
    pub fn open(
        self,
        journal_directory: &Path,
        configuration: ConfigurationResolved,
    ) -> Result<(Journal, File), RefusedToStart> {
        if let Some(error) = self.log_file_error {
            tracing::error!(%error, "Log file did not open");
            return Err(RefusedToStart);
        }
        let mut journal = Journal::open(journal_directory, self.run_id).map_err(|error| {
            tracing::error!(%error, "Journal did not open");
            RefusedToStart
        })?;
        let held = lock(journal_directory, &self.service).map_err(|refusal| {
            tracing::error!(%refusal, "Another run is under way or the lock is unavailable");
            RefusedToStart
        })?;
        journal
            .append(
                Utc::now(),
                Observation::ConfigurationResolved(configuration),
            )
            .map_err(|error| {
                tracing::error!(%error, "Configuration was not journaled");
                RefusedToStart
            })?;
        Ok((journal, held))
    }
}

/// Calendar days of local files shipped each run, today included, so a week of failed shipments heals by itself.
pub const RESHIPPED_DAYS: i64 = 7;

/// What the shipped log file keeps: everything the process logs, except the SDK's credential chain below a warning,
/// which does not belong in a bucket whatever `RUST_LOG` asks stdout for.
pub fn shipped_filter() -> Targets {
    Targets::new()
        .with_default(LevelFilter::TRACE)
        .with_target("aws_config", Level::WARN)
}

/// The file one service's runs log to in a session, named for the session the run started in.
pub fn log_file_name(service: &Service, session: SessionDate) -> String {
    format!("{}-{session}.log", service.as_str())
}

/// Why one records file did not land in the bucket.
#[derive(Debug, thiserror::Error)]
pub enum ShipFailure {
    #[error("reading {} failed: {error}", .path.display())]
    Read {
        path: PathBuf,
        error: std::io::Error,
    },
    #[error("{0}")]
    Encode(storage::EncodeRefusal),
    #[error("{0}")]
    Decode(storage::DecodeRefusal),
    #[error("{0}")]
    Bucket(BucketError),
    /// Another writer changed the object on each of this many attempts.
    #[error("another writer changed the object on each of {attempts} attempts")]
    Contended { attempts: u32 },
    /// A create found the key taken, and reading it back returned other bytes or none.
    #[error("{path} was taken, and reading it back did not return these bytes")]
    Unmatched { path: String },
    /// A file in a run's notes directory whose name cannot be a note's key.
    #[error(transparent)]
    Unnamed(crate::common::storage::NoteNameRefusal),
    /// An entry under the notes directory that is not a directory or regular file where one belongs, or whose
    /// directory name reads as no digest or run.
    #[error("{} names no note", .path.display())]
    Unkeyed { path: PathBuf },
}

/// One recent file to ship: a journal's text, merged into its session's object, or a log encoded to replace its own.
enum Shipment {
    Journal(JournalKey, Result<String, ShipFailure>),
    Logs(LogsKey, Result<Vec<u8>, ShipFailure>),
}

/// Each recent journal and log file that exists, read or encoded for its key, or why it could not be.
fn shipments(
    host: Host,
    service: &Service,
    journal_directory: &Path,
    log_directory: &Path,
    today: SessionDate,
) -> Vec<Shipment> {
    let mut shipments = Vec::new();
    for days in 0..RESHIPPED_DAYS {
        let session = today.plus_calendar_days(-days);
        let journal_path = journal_directory.join(crate::journal::file_name(session));
        if let Some(contents) = contents(&journal_path) {
            shipments.push(Shipment::Journal(JournalKey::new(host, session), contents));
        }
        shipments.extend(log_shipment(host, service, log_directory, session));
    }
    shipments
}

/// `service`'s log file of `session`, encoded for its key, or why it could not be; none when there is no file.
fn log_shipment(
    host: Host,
    service: &Service,
    log_directory: &Path,
    session: SessionDate,
) -> Option<Shipment> {
    let encoded =
        contents(&log_directory.join(log_file_name(service, session)))?.and_then(|text| {
            logs::encode(&logs::parse(&text)).map_err(|refusal| ShipFailure::Encode(refusal.into()))
        });
    Some(Shipment::Logs(
        LogsKey::new(host, service.clone(), session),
        encoded,
    ))
}

/// Each recent log file of `service` that exists, encoded for its key, or why it could not be.
fn log_shipments(
    host: Host,
    service: &Service,
    log_directory: &Path,
    today: SessionDate,
) -> Vec<Shipment> {
    (0..RESHIPPED_DAYS)
        .filter_map(|days| {
            log_shipment(
                host,
                service,
                log_directory,
                today.plus_calendar_days(-days),
            )
        })
        .collect()
}

/// The file's text, or `None` when there is no file, which is nothing to ship rather than a failure.
pub(crate) fn contents(path: &Path) -> Option<Result<String, ShipFailure>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Some(Ok(text)),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => Some(Err(ShipFailure::Read {
            path: path.to_path_buf(),
            error,
        })),
    }
}

/// Ships each of `shipments`, returning each key with whether it landed.
async fn ship(profile: &Bucket, shipments: Vec<Shipment>) -> Vec<(Key, Result<(), ShipFailure>)> {
    let mut shipped = Vec::new();
    for shipment in shipments {
        shipped.push(match shipment {
            Shipment::Journal(key, Ok(text)) => (key.into(), merge_into(profile, key, &text).await),
            Shipment::Journal(key, Err(failure)) => (key.into(), Err(failure)),
            Shipment::Logs(key, Ok(body)) => {
                let key = Key::from(key);
                let outcome = profile.put(&key, body).await.map_err(ShipFailure::Bucket);
                (key, outcome)
            }
            Shipment::Logs(key, Err(failure)) => (key.into(), Err(failure)),
        });
    }
    shipped
}

/// Ships every recent file whatever the run did, since a failed run's records are the ones most worth reading, and
/// logs each key's outcome; true when every file landed.
pub async fn ship_logged(
    profile: &Bucket,
    host: Host,
    service: &Service,
    journal_directory: &Path,
    log_directory: &Path,
) -> bool {
    // Taken now, so a run that crossed midnight ships the journal file its last records went to.
    let today = SessionDate::at(Utc::now());
    let shipments = shipments(host, service, journal_directory, log_directory, today);
    let nothing = NothingToShip {
        directories: vec![journal_directory.to_path_buf(), log_directory.to_path_buf()],
        service: service.clone(),
        today,
    };
    logged(ship(profile, shipments).await, nothing)
}

/// Ships `service`'s recent log files alone, for a host whose runs journal elsewhere, and logs each key's outcome; true
/// when every file landed.
pub async fn ship_logs_logged(
    profile: &Bucket,
    host: Host,
    service: &Service,
    log_directory: &Path,
) -> bool {
    let today = SessionDate::at(Utc::now());
    let nothing = NothingToShip {
        directories: vec![log_directory.to_path_buf()],
        service: service.clone(),
        today,
    };
    logged(
        ship(profile, log_shipments(host, service, log_directory, today)).await,
        nothing,
    )
}

/// Where a ship looked and found no file of `service` from the `RESHIPPED_DAYS` days through `today`.
#[derive(Debug)]
struct NothingToShip {
    directories: Vec<PathBuf>,
    service: Service,
    today: SessionDate,
}

/// Logs each key's outcome; true when every file landed and there was one, `nothing` logged when there was none.
fn logged(shipped: Vec<(Key, Result<(), ShipFailure>)>, nothing: NothingToShip) -> bool {
    if shipped.is_empty() {
        tracing::error!(
            directories = ?nothing.directories,
            service = nothing.service.as_str(),
            today = %nothing.today,
            "Records not shipped: no file was found"
        );
        return false;
    }
    let mut all_shipped = true;
    for (key, outcome) in &shipped {
        match outcome {
            Ok(()) => tracing::info!(path = key.path(), "Records shipped"),
            Err(cause) => {
                all_shipped = false;
                tracing::error!(path = key.path(), %cause, "Records not shipped");
            }
        }
    }
    all_shipped
}

/// Attempts at merging into a session's object before giving up to whoever keeps rewriting it.
const MERGE_ATTEMPTS: u32 = 5;

/// Reads `key`'s object, adds the lines of `text` it lacks, and writes it back only over the version read.
pub async fn merge_into(profile: &Bucket, key: JournalKey, text: &str) -> Result<(), ShipFailure> {
    let object = Key::from(key);
    for _ in 0..MERGE_ATTEMPTS {
        let (held, tag) = match profile
            .get_tagged(&object)
            .await
            .map_err(ShipFailure::Bucket)?
        {
            Some((body, tag)) => (
                storage::journal::decode(&key, body).map_err(|refusal| {
                    ShipFailure::Decode(storage::DecodeRefusal::from(refusal))
                })?,
                Some(tag),
            ),
            None => (Vec::new(), None),
        };
        let body = storage::journal::encode(&key, &merge(held, read(text)))
            .map_err(|refusal| ShipFailure::Encode(storage::EncodeRefusal::from(refusal)))?;
        let written = match tag {
            Some(tag) => profile.replace(&object, body, &tag).await,
            None => profile.create(&object, body).await,
        };
        match written {
            Ok(()) => return Ok(()),
            Err(BucketError::Contended { .. }) => continue,
            Err(error) => return Err(ShipFailure::Bucket(error)),
        }
    }
    Err(ShipFailure::Contended {
        attempts: MERGE_ATTEMPTS,
    })
}

/// Why a session's journal did not read from this host or the shipped copies.
#[derive(Debug, thiserror::Error)]
pub enum SessionJournalRefusal {
    #[error("{0}")]
    Local(std::io::Error),
    #[error("{0}")]
    Bucket(BucketError),
    #[error("the journal of {session} was listed but is gone")]
    ListedButGone { session: SessionDate },
    #[error("{0:?}")]
    Decode(storage::journal::DecodeRefusal),
}

/// The sessions whose journal `host` shipped to the profile bucket, listed rather than probed, since a read of a
/// session never shipped is refused under a host's grant rather than answered absent.
pub async fn shipped_sessions(
    profile: &Bucket,
    host: Host,
) -> Result<BTreeSet<SessionDate>, BucketError> {
    let listed = profile.list(&SeriesPrefix::journals(host)).await?;
    Ok(listed_sessions(&listed))
}

/// `session`'s journal as this host's own file and `host`'s shipped copy together hold it, the shipped copy read only
/// when `shipped` lists it.
pub async fn session_journal(
    profile: &Bucket,
    host: Host,
    journal: &Journal,
    shipped: &BTreeSet<SessionDate>,
    session: SessionDate,
) -> Result<SessionLines, SessionJournalRefusal> {
    let local = journal
        .session_lines(session)
        .map_err(SessionJournalRefusal::Local)?;
    let fetch = async |session| shipped_journal(profile, JournalKey::new(host, session)).await;
    session_lines(local, shipped, session, fetch).await
}

/// The sessions an operator journaled a change in, listed as `shipped_sessions` lists a host's.
pub async fn operator_sessions(profile: &Bucket) -> Result<BTreeSet<SessionDate>, BucketError> {
    let listed = profile.list(&SeriesPrefix::operator_journals()).await?;
    Ok(listed_sessions(&listed))
}

/// The lines of `key`'s journal as shipped, refused when it is listed but gone or does not decode.
pub async fn shipped_journal(
    profile: &Bucket,
    key: JournalKey,
) -> Result<Vec<ReadLine>, SessionJournalRefusal> {
    match profile.get(&Key::from(key)).await {
        Ok(Some(bytes)) => {
            storage::journal::decode(&key, bytes).map_err(SessionJournalRefusal::Decode)
        }
        Ok(None) => Err(SessionJournalRefusal::ListedButGone {
            session: key.session(),
        }),
        Err(error) => Err(SessionJournalRefusal::Bucket(error)),
    }
}

/// `session`'s lines from `local`, this host's own, merged with the shipped copy `fetch` reads, which is asked for only
/// when `shipped` lists the session, so a host replacing another within a session still reads the records the earlier
/// one shipped; a failed read of a listed session is an error, never absence.
async fn session_lines(
    local: Vec<ReadLine>,
    shipped: &BTreeSet<SessionDate>,
    session: SessionDate,
    fetch: impl AsyncFnOnce(SessionDate) -> Result<Vec<ReadLine>, SessionJournalRefusal>,
) -> Result<SessionLines, SessionJournalRefusal> {
    let shipped = match shipped.contains(&session) {
        true => Some(fetch(session).await?),
        false => None,
    };
    Ok(SessionLines::of(local, shipped))
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;

    fn date(text: &str) -> SessionDate {
        SessionDate::from_date(text.parse::<NaiveDate>().unwrap())
    }

    fn started(log_file_error: Option<std::io::Error>) -> Started {
        Started {
            service: Service::new("archive_nightly").unwrap(),
            run_id: RunId::new(Uuid::new_v4()),
            span: Span::none(),
            log_file_error,
        }
    }

    fn event_types(directory: &Path) -> Vec<&'static str> {
        Journal::open(directory, RunId::new(Uuid::new_v4()))
            .unwrap()
            .history()
            .iter()
            .map(|record| record.observation().event_type())
            .collect()
    }

    /// A ship that found no file reports failure, so a study whose log directory was never written is not read as
    /// shipped.
    #[test]
    fn test_nothing_to_ship_is_not_shipped() {
        let directory = std::env::temp_dir().join(format!("fund-records-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let service = Service::new("a_study").unwrap();
        let today = date("2026-10-06");
        let shipments = log_shipments(Host::Researcher, &service, &directory, today);
        assert_eq!(shipments.len(), 0);
        let nothing = NothingToShip {
            directories: vec![directory.clone()],
            service,
            today,
        };
        assert!(!logged(Vec::new(), nothing));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A run refuses while another holds the lock, and so does a run whose log file did not open; neither journals.
    #[test]
    fn test_a_run_journals_its_configuration_only_once_it_may_start() {
        let directory = std::env::temp_dir().join(format!("fund-records-{}", Uuid::new_v4()));
        let configuration = || ConfigurationResolved::new(std::collections::BTreeMap::new());
        let (_journal, _held) = started(None).open(&directory, configuration()).unwrap();
        assert_eq!(event_types(&directory), ["configuration_resolved"]);
        let refused = started(None).open(&directory, configuration());
        assert_eq!(refused.err(), Some(RefusedToStart));
        let unlogged = started(Some(std::io::Error::other("read-only")));
        assert_eq!(
            unlogged.open(&directory, configuration()).err(),
            Some(RefusedToStart)
        );
        assert_eq!(event_types(&directory), ["configuration_resolved"]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_the_shipped_log_leaves_out_the_credential_chain() {
        let filter = shipped_filter();
        assert!(!filter.would_enable("aws_config::profile::credentials", &Level::INFO));
        assert!(filter.would_enable("aws_config::profile::credentials", &Level::WARN));
        assert!(filter.would_enable("fund::heal", &Level::INFO));
        assert!(filter.would_enable("archive_nightly", &Level::DEBUG));
    }

    #[test]
    fn test_only_the_last_week_of_files_that_exist_ships() {
        let directory = std::env::temp_dir().join(format!("fund-records-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let service = Service::new("archive_nightly").unwrap();
        let today = date("2026-09-30");
        for session in ["2026-09-30", "2026-09-24", "2026-09-23"] {
            std::fs::write(
                directory.join(crate::journal::file_name(date(session))),
                format!("torn {session}"),
            )
            .unwrap();
        }
        std::fs::write(
            directory.join(log_file_name(&service, date("2026-09-29"))),
            "torn",
        )
        .unwrap();
        // A journal ships its text to merge into the session's object, never bytes that would replace it.
        let shipped: Vec<(String, Option<String>, bool)> =
            shipments(Host::Archiver, &service, &directory, &directory, today)
                .into_iter()
                .map(|shipment| match shipment {
                    Shipment::Journal(key, text) => {
                        (Key::from(key).path(), Some(text.unwrap()), true)
                    }
                    Shipment::Logs(key, encoded) => (Key::from(key).path(), None, encoded.is_ok()),
                })
                .collect();
        assert_eq!(
            shipped,
            [
                (
                    "records/journal/producer=archiver/year=2026/month=09/day=30/data.parquet".to_string(),
                    Some("torn 2026-09-30".to_string()),
                    true
                ),
                (
                    "records/logs/producer=archiver/service=archive_nightly/year=2026/month=09/day=29/data.parquet"
                        .to_string(),
                    None,
                    true
                ),
                (
                    "records/journal/producer=archiver/year=2026/month=09/day=24/data.parquet".to_string(),
                    Some("torn 2026-09-24".to_string()),
                    true
                ),
            ]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A study's log ships under the researcher with the study as its service, a study's text kept line by line, while
    /// the journal files beside it and another study's log stay behind.
    #[test]
    fn test_a_study_log_ships_alone_under_the_researcher() {
        let directory = std::env::temp_dir().join(format!("fund-records-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let study = Service::new("short_horizon").unwrap();
        let today = date("2026-12-14");
        std::fs::write(
            directory.join(log_file_name(&study, today)),
            "haircut 1.9\nnull refused\n",
        )
        .unwrap();
        std::fs::write(
            directory.join(log_file_name(&study, date("2026-12-01"))),
            "too old",
        )
        .unwrap();
        std::fs::write(
            directory.join(log_file_name(&Service::new("other").unwrap(), today)),
            "another study",
        )
        .unwrap();
        std::fs::write(directory.join(crate::journal::file_name(today)), "journal").unwrap();
        let shipped: Vec<(String, Vec<logs::LogLine>)> =
            log_shipments(Host::Researcher, &study, &directory, today)
                .into_iter()
                .map(|shipment| match shipment {
                    Shipment::Logs(key, encoded) => (
                        Key::from(key).path(),
                        logs::decode(encoded.unwrap()).unwrap(),
                    ),
                    Shipment::Journal(key, _) => panic!("{key:?} shipped"),
                })
                .collect();
        std::fs::remove_dir_all(&directory).unwrap();
        let text = |shipped: &[logs::LogLine]| {
            shipped
                .iter()
                .map(|line| match line {
                    logs::LogLine::Unreadable { line, text, .. } => format!("{line} {text}"),
                    logs::LogLine::Read { line, .. } => panic!("line {line} read as tracing's"),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            shipped
                .iter()
                .map(|(path, lines)| (path.as_str(), text(lines)))
                .collect::<Vec<_>>(),
            [(
                "records/logs/producer=researcher/service=short_horizon/year=2026/month=12/day=14/data.parquet",
                vec!["1 haircut 1.9".to_string(), "2 null refused".to_string()]
            )]
        );
    }

    #[test]
    fn test_a_file_that_cannot_be_read_is_a_failed_shipment() {
        let directory = std::env::temp_dir().join(format!("fund-records-{}", uuid::Uuid::new_v4()));
        let service = Service::new("archive_nightly").unwrap();
        let today = date("2026-09-30");
        // A directory where the journal file should be reads as an error, not as no file.
        std::fs::create_dir_all(directory.join(crate::journal::file_name(today))).unwrap();
        let shipped = shipments(Host::Archiver, &service, &directory, &directory, today);
        assert_eq!(shipped.len(), 1);
        assert!(matches!(&shipped[0], Shipment::Journal(_, Err(_))));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A journal line of run `run` at `sequence`.
    fn record_line(run: u128, sequence: u64) -> ReadLine {
        let record = crate::common::journal::Record::new(
            RunId::new(Uuid::from_u128(run)),
            std::num::NonZeroU64::new(sequence).unwrap(),
            "2026-10-06T15:00:00Z".parse().unwrap(),
            None,
            Observation::ConfigurationResolved(ConfigurationResolved::new(
                std::collections::BTreeMap::new(),
            )),
        );
        read(&record.encode()).remove(0)
    }

    /// A host started within a session another host shipped reads both hosts' records, each once, and its own alone
    /// when nothing was shipped.
    #[tokio::test]
    async fn test_a_sessions_lines_merge_this_hosts_with_the_shipped_copy() {
        let session = date("2026-10-06");
        let listed = BTreeSet::from([session]);
        let shipped = async |_| Ok(vec![record_line(1, 1), record_line(1, 2)]);
        assert_eq!(
            session_lines(vec![record_line(2, 1)], &listed, session, shipped)
                .await
                .unwrap(),
            SessionLines::of(
                vec![record_line(1, 1), record_line(1, 2), record_line(2, 1)],
                None
            )
        );
        let local = vec![record_line(1, 1), record_line(1, 2), record_line(1, 3)];
        assert_eq!(
            session_lines(local.clone(), &listed, session, shipped)
                .await
                .unwrap(),
            SessionLines::of(local.clone(), None)
        );
        assert_eq!(
            session_lines(local.clone(), &BTreeSet::new(), session, shipped)
                .await
                .unwrap(),
            SessionLines::of(local, None)
        );
        assert!(
            session_lines(Vec::new(), &BTreeSet::new(), session, shipped)
                .await
                .unwrap()
                .is_absent()
        );
    }

    /// A session the listing does not name is absent without a read, since the trader's grant answers such a read 403;
    /// a listed session is read, and a refused read of it is an error rather than absence.
    #[tokio::test]
    async fn test_only_a_listed_session_is_read_from_the_shipped_copies() {
        let listed = listed_sessions(&[
            Key::from(JournalKey::new(Host::Trader, date("2026-10-06"))).path(),
            "records/journal/producer=trader/year=2026/month=10/day=07/data.parquet.metadata"
                .to_string(),
        ]);
        assert_eq!(listed, BTreeSet::from([date("2026-10-06")]));
        assert_eq!(
            SeriesPrefix::journals(Host::Trader).as_str(),
            "records/journal/producer=trader/"
        );
        let refused = async |_| {
            Err::<Vec<ReadLine>, _>(SessionJournalRefusal::Bucket(BucketError::Get {
                path: "records/journal".to_string(),
                reason: "refused with 403".to_string(),
            }))
        };
        assert!(
            session_lines(Vec::new(), &listed, date("2026-10-10"), refused)
                .await
                .unwrap()
                .is_absent()
        );
        let error = session_lines(Vec::new(), &listed, date("2026-10-06"), refused)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "reading records/journal failed: refused with 403"
        );
        let fetched = async |fetched_session| {
            assert_eq!(fetched_session, date("2026-10-06"));
            Ok(read("shipped"))
        };
        assert_eq!(
            session_lines(Vec::new(), &listed, date("2026-10-06"), fetched)
                .await
                .unwrap(),
            SessionLines::of(read("shipped"), None)
        );
        assert_eq!(
            SessionJournalRefusal::ListedButGone {
                session: date("2026-10-06"),
            }
            .to_string(),
            "the journal of 2026-10-06 was listed but is gone"
        );
    }
}
