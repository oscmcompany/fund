//! Appends journal records to one JSONL file per session. A record is on disk when `append` returns: the line is
//! written and `sync_data` has run, and every file or directory the journal created has its parent's entry synced.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use crate::common::journal::{Commit, Observation, Record, RunId};
use crate::common::storage::Service;
use crate::common::time::SessionDate;
use chrono::{DateTime, Utc};

/// Writes one run's records.
pub struct Journal {
    directory: PathBuf,
    run_id: RunId,
    commit: Option<Commit>,
    next_sequence: NonZeroU64,
    open: Option<(SessionDate, File)>,
    /// The sequences whose appends are refused, as a failing disk would.
    #[cfg(test)]
    refuses: Option<std::ops::RangeInclusive<u64>>,
}

impl Journal {
    /// Starts run `run_id` writing into `directory`, creating it if needed; the caller draws the id so it can stamp
    /// logs before anything here can fail.
    pub fn open(directory: impl Into<PathBuf>, run_id: RunId) -> io::Result<Self> {
        let directory = directory.into();
        let missing: Vec<PathBuf> = directory
            .ancestors()
            .take_while(|path| !path.as_os_str().is_empty() && !path.exists())
            .map(Path::to_path_buf)
            .collect();
        std::fs::create_dir_all(&directory)?;
        // Outermost first, so each entry lands in a parent whose own entry is already durable.
        for created in missing.iter().rev() {
            sync_parent(created)?;
        }
        Ok(Self {
            directory,
            run_id,
            commit: built_commit(),
            next_sequence: NonZeroU64::MIN,
            open: None,
            #[cfg(test)]
            refuses: None,
        })
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn commit(&self) -> Option<&Commit> {
        self.commit.as_ref()
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// Every line `session`'s file holds, from every run, none when no run has written it yet.
    pub fn session_lines(
        &self,
        session: SessionDate,
    ) -> io::Result<Vec<crate::common::journal::ReadLine>> {
        match std::fs::read_to_string(self.directory.join(file_name(session))) {
            Ok(contents) => Ok(crate::common::journal::read(&contents)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    /// The sessions whose files this journal's directory holds, oldest first.
    pub fn sessions(&self) -> io::Result<Vec<SessionDate>> {
        let mut sessions = Vec::new();
        for entry in std::fs::read_dir(&self.directory)? {
            let name = entry?.file_name();
            sessions.extend(name.to_str().and_then(session_of_file_name));
        }
        sessions.sort();
        Ok(sessions)
    }

    /// Refuses every append from the `sequence`th record on.
    #[cfg(test)]
    pub fn refuse_from(&mut self, sequence: u64) {
        self.refuses = Some(sequence..=u64::MAX);
    }

    /// Refuses the `sequence`th record's append alone, as a disk failing once would.
    #[cfg(test)]
    pub fn refuse_only(&mut self, sequence: u64) {
        self.refuses = Some(sequence..=sequence);
    }

    /// Every record in this journal's directory, from every run, oldest file first, skipping a line that is not JSON
    /// since a crash can tear the last line it wrote; panics on any other line that does not type.
    #[cfg(test)]
    pub fn history(&self) -> Vec<Record> {
        use crate::common::journal::{ReadLine, UnreadableCause, read};
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&self.directory).unwrap() {
            let path = entry.unwrap().path();
            let session = path
                .file_name()
                .and_then(|name| session_of_file_name(name.to_str()?));
            if let Some(session) = session {
                files.push((session, path));
            }
        }
        files.sort();
        let mut records = Vec::new();
        for (_, file) in files {
            for line in read(&std::fs::read_to_string(&file).unwrap()) {
                match line {
                    ReadLine::Read(read) => records.push(read.record()),
                    ReadLine::Unreadable {
                        cause: UnreadableCause::NotJson { .. },
                        ..
                    } => {}
                    ReadLine::Unreadable { line, cause, .. } => {
                        panic!("{} line {line}: {cause:?}", file.display())
                    }
                }
            }
        }
        records
    }

    /// Returns once the record is durable, so a caller that waits before acting knows the observation survives the
    /// crash the action might cause. Every append consumes a sequence, so a failure leaves a gap, never a duplicate.
    pub fn append(&mut self, timestamp: DateTime<Utc>, observation: Observation) -> io::Result<()> {
        let sequence = self.next_sequence;
        self.next_sequence = sequence
            .checked_add(1)
            .expect("a run appends fewer than u64::MAX records");
        let record = Record::new(
            self.run_id,
            sequence,
            timestamp,
            self.commit.clone(),
            observation,
        );
        #[cfg(test)]
        if self
            .refuses
            .as_ref()
            .is_some_and(|refuses| refuses.contains(&sequence.get()))
        {
            return Err(io::Error::other("the journal refuses this write"));
        }
        let written = self.write(&record);
        if written.is_err() {
            self.open = None;
        }
        written
    }

    fn write(&mut self, record: &Record) -> io::Result<()> {
        let session = record.session();
        if self
            .open
            .as_ref()
            .is_none_or(|(open_session, _)| *open_session != session)
        {
            self.open = None;
            let file = open_session_file(&self.directory.join(file_name(session)))?;
            self.open = Some((session, file));
        }
        let (_, file) = self.open.as_mut().expect("a session file was opened above");
        let mut line = record.encode();
        line.push('\n');
        file.write_all(line.as_bytes())?;
        file.sync_data()
    }
}

/// Opens a session file for appending, ending a torn last line so the next record starts on a line of its own.
///
/// The directory is synced on every open, not only on creation, so a sync that failed once is not skipped on retry.
fn open_session_file(path: &Path) -> io::Result<File> {
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    sync_parent(path)?;
    if ends_mid_line(&mut file)? {
        file.write_all(b"\n")?;
    }
    Ok(file)
}

fn ends_mid_line(file: &mut File) -> io::Result<bool> {
    let length = file.metadata()?.len();
    if length == 0 {
        return Ok(false);
    }
    let mut last = [0_u8];
    file.seek(SeekFrom::Start(length - 1))?;
    file.read_exact(&mut last)?;
    Ok(last != *b"\n")
}

/// Syncs the directory holding `path`, which is what makes a newly created entry survive a power cut.
fn sync_parent(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    File::open(parent)?.sync_all()
}

/// Why a run did not start: another holds the lock, or the lock could not be taken at all.
#[derive(Debug, thiserror::Error)]
pub enum LockRefusal {
    #[error("another run holds {}", .path.display())]
    Held { path: PathBuf },
    #[error("locking {} failed: {error}", .path.display())]
    Unavailable { path: PathBuf, error: io::Error },
}

/// Takes the lock each run of `service` must hold, so two runs never act at once; the operating system releases it
/// when the returned file closes, including when the process dies.
pub fn lock(directory: &Path, service: &Service) -> Result<File, LockRefusal> {
    let path = directory.join(format!("{}.lock", service.as_str()));
    let unavailable = |error| LockRefusal::Unavailable {
        path: path.clone(),
        error,
    };
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(unavailable)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(LockRefusal::Held { path }),
        Err(std::fs::TryLockError::Error(error)) => Err(unavailable(error)),
    }
}

/// The file one session's records live in.
pub fn file_name(session: SessionDate) -> String {
    format!("session-{}.jsonl", session.date())
}

/// The session whose records `name` holds, as `file_name` writes it; `None` for any other file.
fn session_of_file_name(name: &str) -> Option<SessionDate> {
    let date = name.strip_prefix("session-")?.strip_suffix(".jsonl")?;
    let session = SessionDate::from_date(date.parse().ok()?);
    (file_name(session) == name).then_some(session)
}

/// What a run's span records as its commit when `built_commit` is `None`.
pub const UNKNOWN_COMMIT: &str = "unknown";

/// The commit `build.rs` stamped, or `None` when the build could not ask git.
pub fn built_commit() -> Option<Commit> {
    option_env!("FUND_COMMIT")
        .map(|raw| Commit::new(raw).expect("build.rs stamps a 40-character sha"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use uuid::Uuid;

    use super::*;
    use crate::common::journal::{ConfigurationResolved, ReadLine, UnreadableCause, read};

    fn observation() -> Observation {
        Observation::ConfigurationResolved(ConfigurationResolved::new(BTreeMap::new()))
    }

    #[test]
    fn test_a_second_run_is_refused_until_the_first_releases_the_lock() {
        let directory = std::env::temp_dir().join(format!("fund-lock-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let (nightly, trader) = (
            Service::new("archive_nightly").unwrap(),
            Service::new("trader").unwrap(),
        );
        let first = lock(&directory, &nightly).unwrap();
        assert!(matches!(
            lock(&directory, &nightly),
            Err(LockRefusal::Held { .. })
        ));
        let other = lock(&directory, &trader).unwrap();
        drop(first);
        assert!(lock(&directory, &nightly).is_ok());
        drop(other);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_records_land_in_their_session_file_in_sequence() {
        let directory = std::env::temp_dir().join(format!("fund-journal-{}", Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        for timestamp in [
            "2026-07-31T14:30:00Z",
            // 23:00 Eastern, still July 31.
            "2026-08-01T03:00:00Z",
            "2026-08-03T14:30:00Z",
        ] {
            journal
                .append(timestamp.parse().unwrap(), observation())
                .unwrap();
        }
        let mut files: Vec<String> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        files.sort();
        assert_eq!(
            files,
            ["session-2026-07-31.jsonl", "session-2026-08-03.jsonl"]
        );
        let sequences = |file: &str| -> Vec<(u64, RunId, Option<Commit>)> {
            read(&std::fs::read_to_string(directory.join(file)).unwrap())
                .into_iter()
                .map(|line| match line {
                    ReadLine::Read(read) => {
                        (read.sequence(), read.run_id(), read.commit().cloned())
                    }
                    ReadLine::Unreadable { line, cause, .. } => panic!("line {line}: {cause:?}"),
                })
                .collect()
        };
        let run = journal.run_id();
        assert_eq!(
            sequences("session-2026-07-31.jsonl"),
            [(1, run, built_commit()), (2, run, built_commit())]
        );
        assert_eq!(
            sequences("session-2026-08-03.jsonl"),
            [(3, run, built_commit())]
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A torn fragment is a lost record and is skipped, and a stray file beside the journal is not read.
    #[test]
    fn test_history_skips_a_torn_line() {
        let directory = temporary_directory();
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        journal
            .append("2026-07-31T14:30:00Z".parse().unwrap(), observation())
            .unwrap();
        let mut handle = std::fs::OpenOptions::new()
            .append(true)
            .open(directory.join("session-2026-07-31.jsonl"))
            .unwrap();
        handle.write_all(b"{\"torn\n").unwrap();
        std::fs::write(directory.join("heal.lock"), "").unwrap();
        assert_eq!(journal.history().len(), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A complete record without an envelope is not a torn line, so the history refuses it rather than drop it.
    #[test]
    #[should_panic(expected = "line 2: Malformed")]
    fn test_history_refuses_a_record_without_an_envelope() {
        let directory = temporary_directory();
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        journal
            .append("2026-07-31T14:30:00Z".parse().unwrap(), observation())
            .unwrap();
        let mut handle = std::fs::OpenOptions::new()
            .append(true)
            .open(directory.join("session-2026-07-31.jsonl"))
            .unwrap();
        handle
            .write_all(b"{\"schema_version\":1,\"event_type\":\"heal_finished\"}\n")
            .unwrap();
        journal.history();
    }

    /// A record written under a later schema version reads with the version it was written under.
    #[test]
    fn test_history_reads_a_later_schema_version() {
        let directory = temporary_directory();
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        journal
            .append("2026-07-31T14:30:00Z".parse().unwrap(), observation())
            .unwrap();
        let file = directory.join("session-2026-07-31.jsonl");
        let written = std::fs::read_to_string(&file).unwrap();
        let later = written.replace(r#""schema_version":1"#, r#""schema_version":2"#);
        std::fs::write(&file, format!("{written}{later}")).unwrap();
        let versions: Vec<u64> = journal
            .history()
            .iter()
            .map(Record::schema_version)
            .collect();
        assert_eq!(versions, [1, 2]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    fn temporary_directory() -> PathBuf {
        std::env::temp_dir().join(format!("fund-journal-{}", Uuid::new_v4()))
    }

    fn lines(directory: &std::path::Path) -> Vec<ReadLine> {
        read(&std::fs::read_to_string(directory.join("session-2026-07-31.jsonl")).unwrap())
    }

    /// A session no run has written reads as no lines, while a file that exists but does not read is an error.
    #[test]
    fn test_session_lines_tells_a_missing_file_from_an_unreadable_one() {
        let directory = temporary_directory();
        let journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 7, 31).unwrap());
        assert_eq!(journal.session_lines(session).unwrap(), Vec::new());
        std::fs::create_dir(directory.join("session-2026-07-31.jsonl")).unwrap();
        assert!(journal.session_lines(session).is_err());
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_a_torn_line_stays_its_own_line() {
        let directory = temporary_directory();
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("session-2026-07-31.jsonl"),
            r#"{"schema_version":1,"run"#,
        )
        .unwrap();
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        journal
            .append("2026-07-31T14:30:00Z".parse().unwrap(), observation())
            .unwrap();
        let lines = lines(&directory);
        assert!(
            matches!(
                lines.as_slice(),
                [
                    ReadLine::Unreadable {
                        line: 1,
                        cause: UnreadableCause::NotJson { .. },
                        ..
                    },
                    ReadLine::Read(record)
                ] if record.sequence() == 1
            ),
            "{lines:?}"
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn test_a_failed_append_consumes_its_sequence() {
        let directory = temporary_directory();
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        let blocker = directory.join("session-2026-07-31.jsonl");
        std::fs::create_dir(&blocker).unwrap();
        assert!(
            journal
                .append("2026-07-31T14:30:00Z".parse().unwrap(), observation())
                .is_err()
        );
        std::fs::remove_dir(&blocker).unwrap();
        journal
            .append("2026-07-31T14:31:00Z".parse().unwrap(), observation())
            .unwrap();
        let sequences: Vec<u64> = lines(&directory)
            .iter()
            .map(|line| match line {
                ReadLine::Read(read) => read.sequence(),
                ReadLine::Unreadable { line, cause, .. } => panic!("line {line}: {cause:?}"),
            })
            .collect();
        assert_eq!(sequences, [2]);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Only a name `file_name` writes is a session's file, so a stray look-alike is never read as history.
    #[test]
    fn test_history_reads_only_files_named_for_a_session() {
        let directory = temporary_directory();
        let mut journal = Journal::open(&directory, RunId::new(Uuid::new_v4())).unwrap();
        journal
            .append("2026-07-31T14:30:00Z".parse().unwrap(), observation())
            .unwrap();
        for stray in [
            "session-garbage.jsonl",
            "session-2026-7-31.jsonl",
            "session-2026-07-31.jsonl.bak",
        ] {
            std::fs::write(directory.join(stray), "{\"schema_version\":99}\n").unwrap();
        }
        assert_eq!(journal.history().len(), 1);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    proptest::proptest! {
        /// Every session's file name reads back as that session.
        #[test]
        fn property_a_file_name_reads_back_as_its_session(days in -40_000_i64..40_000) {
            let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap())
                .plus_calendar_days(days);
            proptest::prop_assert_eq!(session_of_file_name(&file_name(session)), Some(session));
        }
    }
}
