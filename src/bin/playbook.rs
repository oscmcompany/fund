//! Uploads a playbook, or a model or cost model version it pins, to the profile bucket for the trader, or backfills a
//! session's equity no run observed, journaling each under `producer=operator`: `playbook upload <path>`, `upload-model
//! <ridge|booster> <directory>`, `upload-cost <name> <version> <path>` or `backfill-equity <session> <dollars>`.

use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use chrono::{DateTime, NaiveDate, Utc};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use fund::common::book::Cash;
use fund::common::capital::{EquityObserved, JournaledBooks};
use fund::common::cost::model::{CostKey, CostModel, CostPin};
use fund::common::journal::{Observation, Record, RunId};
use fund::common::learning::boosting::ensemble::Booster;
use fund::common::learning::registry::{
    Digest, MANIFEST_FILE, ManifestRefusal, Model, ModelName, ModelPin, ModelRefusal,
    TrainingRefusal, WEIGHTS_FILE,
};
use fund::common::learning::ridge::Ridge;
use fund::common::market::Dollars;
use fund::common::playbook::{Playbook, PlaybookUploaded, ScorerKind, VersionUploaded};
use fund::common::storage::{
    ConfigurationKey, EntityTag, Host, JournalKey, Key, ModelFile, ObjectKey,
};
use fund::common::time::SessionDate;
use fund::journal::built_commit;
use fund::records::{RefusedToStart, merge_into, shipped_journal, shipped_sessions};
use fund::storage::Bucket;

const USAGE: &str = "playbook upload <path> | upload-model <ridge|booster> <directory> | upload-cost <name> <version> <path> | backfill-equity <yyyy-mm-dd> <dollars>";

/// What the operator asked to upload or record.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Playbook(PathBuf),
    Model {
        scorer: ScorerKind,
        directory: PathBuf,
    },
    Cost {
        name: ModelName,
        version: NonZeroU32,
        path: PathBuf,
    },
    /// The account's equity at `session`'s close, for the ledger to read where no run observed it.
    Backfill {
        session: SessionDate,
        equity: Cash,
    },
}

/// The command `arguments` name, or `None` when they name none.
fn command(arguments: &[String]) -> Option<Command> {
    match arguments {
        [command, path] if command == "upload" => Some(Command::Playbook(PathBuf::from(path))),
        [command, scorer, directory] if command == "upload-model" => Some(Command::Model {
            scorer: scorer.parse().ok()?,
            directory: PathBuf::from(directory),
        }),
        [command, name, version, path] if command == "upload-cost" => Some(Command::Cost {
            name: ModelName::new(name).ok()?,
            version: version.parse().ok()?,
            path: PathBuf::from(path),
        }),
        [command, session, equity] if command == "backfill-equity" => Some(Command::Backfill {
            session: SessionDate::from_date(NaiveDate::parse_from_str(session, "%Y-%m-%d").ok()?),
            equity: Cash::from(equity.parse::<Dollars>().ok()?),
        }),
        _ => None,
    }
}

/// What uploading a pinned version does: a version is written once, so only the same bytes may already be there.
#[derive(Debug, PartialEq, Eq)]
enum Versioned {
    Create,
    Unchanged,
    /// Other bytes hold the version, which a refit must take a new version for.
    Taken,
}

fn versioned(held: Option<&[u8]>, contents: &[u8]) -> Versioned {
    match held {
        None => Versioned::Create,
        Some(bytes) if bytes == contents => Versioned::Unchanged,
        Some(_) => Versioned::Taken,
    }
}

/// What uploading a playbook does to the one held now.
#[derive(Debug, PartialEq, Eq)]
enum Upload<'a> {
    /// Nothing is held, so the write must still find the key empty.
    Create,
    /// The held playbook is byte for byte the one given.
    Unchanged,
    /// The write must still find the version this tag names, so a concurrent upload is refused rather than lost.
    Replace(&'a EntityTag),
}

fn upload<'a>(held: Option<&'a (Vec<u8>, EntityTag)>, contents: &[u8]) -> Upload<'a> {
    match held {
        None => Upload::Create,
        Some((bytes, _)) if bytes == contents => Upload::Unchanged,
        Some((_, tag)) => Upload::Replace(tag),
    }
}

/// The upload's record, the first and only of its own run, and the operator journal of the session it happened in.
fn uploaded(observation: Observation, run: RunId, at: DateTime<Utc>) -> (JournalKey, Record) {
    let record = Record::new(run, NonZeroU64::MIN, at, built_commit(), observation);
    (JournalKey::operator(SessionDate::at(at)), record)
}

#[tokio::main]
async fn main() -> ExitCode {
    // An operator's command that ships nothing, so it logs to standard output alone rather than to a file.
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let Some(command) = command(&arguments) else {
        tracing::error!(?arguments, usage = USAGE, "Usage refused");
        return RefusedToStart.into();
    };
    let profile = match Bucket::profile(&aws_config::load_from_env().await) {
        Ok(profile) => profile,
        Err(refusal) => {
            tracing::error!(%refusal, "Records configuration refused");
            return RefusedToStart.into();
        }
    };
    match command {
        Command::Playbook(path) => upload_playbook(&profile, &path).await,
        Command::Model { scorer, directory } => upload_model(&profile, scorer, &directory).await,
        Command::Cost {
            name,
            version,
            path,
        } => upload_cost(&profile, CostKey::new(name, version), &path).await,
        Command::Backfill { session, equity } => backfill_equity(&profile, session, equity).await,
    }
}

/// Journals `equity` as `session`'s, refused on a weekend, before its close, or when a run's shipped journal of the
/// session or the day after holds its equity, which the ledger reads over any backfill.
async fn backfill_equity(profile: &Bucket, session: SessionDate, equity: Cash) -> ExitCode {
    let backfilled = match EquityObserved::backfilled(session, equity, Utc::now()) {
        Ok(backfilled) => backfilled,
        Err(refusal) => {
            tracing::error!(%refusal, "Backfill refused");
            return RefusedToStart.into();
        }
    };
    let shipped = match shipped_sessions(profile, Host::Trader).await {
        Ok(shipped) => shipped,
        Err(error) => {
            tracing::error!(%error, "Trader journals not listed");
            return ExitCode::FAILURE;
        }
    };
    let mut books = JournaledBooks::default();
    for day in [session, session.plus_calendar_days(1)] {
        if !shipped.contains(&day) {
            continue;
        }
        match shipped_journal(profile, JournalKey::new(Host::Trader, day)).await {
            Ok(lines) => books.read_trader(&lines),
            Err(refusal) => {
                tracing::error!(%refusal, %day, "Trader journal not read");
                return ExitCode::FAILURE;
            }
        }
    }
    match books.backfillable(session) {
        Ok(()) => journal_upload(profile, Observation::EquityObserved(backfilled)).await,
        Err(refusal) => {
            tracing::error!(%refusal, "Backfill refused");
            RefusedToStart.into()
        }
    }
}

/// Uploads the playbook at `path`, refused unless it parses as the trader would read it.
async fn upload_playbook(profile: &Bucket, path: &Path) -> ExitCode {
    let contents = match std::fs::read_to_string(path) {
        Ok(contents) => contents,
        Err(error) => {
            tracing::error!(path = %path.display(), %error, "Playbook not read");
            return RefusedToStart.into();
        }
    };
    // The trader refuses a playbook it cannot parse, so one is never uploaded.
    if let Err(refusal) = Playbook::parse(&contents) {
        tracing::error!(path = %path.display(), %refusal, "Playbook refused");
        return RefusedToStart.into();
    }
    let key = ConfigurationKey::Playbook;
    let held = match profile.get_tagged(&key).await {
        Ok(held) => held,
        Err(error) => {
            tracing::error!(%error, "Uploaded playbook not read");
            return ExitCode::FAILURE;
        }
    };
    let body = contents.clone().into_bytes();
    let written = match upload(held.as_ref(), &body) {
        Upload::Unchanged => {
            tracing::info!(path = key.path(), "Playbook unchanged");
            return ExitCode::SUCCESS;
        }
        Upload::Create => profile.create(&key, body).await,
        Upload::Replace(tag) => profile.replace(&key, body, tag).await,
    };
    match written {
        Ok(()) => {}
        Err(error) => {
            tracing::error!(%error, "Playbook not uploaded");
            return ExitCode::FAILURE;
        }
    }
    let replaced = held.map(|(_, tag)| tag);
    tracing::info!(
        path = key.path(),
        replaced = replaced.is_some(),
        "Playbook uploaded"
    );
    journal_upload(
        profile,
        Observation::PlaybookUploaded(PlaybookUploaded::new(contents, replaced)),
    )
    .await
}

/// Writes each of `files` under its key once, in order, refusing before any write when other bytes hold one of them.
async fn write_once(profile: &Bucket, files: &[(ConfigurationKey, &[u8])]) -> Result<(), ExitCode> {
    let mut absent = Vec::with_capacity(files.len());
    for (key, bytes) in files {
        let held = profile.get(key).await.map_err(|error| {
            tracing::error!(path = key.path(), %error, "Held version not read");
            ExitCode::FAILURE
        })?;
        match versioned(held.as_deref(), bytes) {
            Versioned::Create => absent.push((key, *bytes)),
            Versioned::Unchanged => tracing::info!(path = key.path(), "Version unchanged"),
            Versioned::Taken => {
                tracing::error!(path = key.path(), "Version already holds other bytes");
                return Err(ExitCode::FAILURE);
            }
        }
    }
    for (key, bytes) in absent {
        profile.create(key, bytes.to_vec()).await.map_err(|error| {
            tracing::error!(path = key.path(), %error, "Version not uploaded");
            ExitCode::FAILURE
        })?;
    }
    Ok(())
}

fn read_bytes(path: &Path) -> Result<Vec<u8>, ExitCode> {
    std::fs::read(path).map_err(|error| {
        tracing::error!(path = %path.display(), %error, "File not read");
        ExitCode::from(RefusedToStart)
    })
}

/// Why a model version was refused upload.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
enum ModelUploadRefusal {
    #[error("the manifest was refused: {0}")]
    Manifest(ManifestRefusal),
    #[error("the model was refused: {0}")]
    Model(ModelRefusal),
    #[error("the model's training record was refused: {0}")]
    Training(TrainingRefusal),
}

/// The pin of the model `manifest` and `weights` hold, refused unless it opens as `scorer`'s family from that pin and
/// its manifest records what it was trained under, which the trader refuses a model at play without.
fn uploadable(
    scorer: ScorerKind,
    manifest: &[u8],
    weights: &[u8],
) -> Result<ModelPin, ModelUploadRefusal> {
    let pin = ModelPin::of(manifest).map_err(ModelUploadRefusal::Manifest)?;
    let trained = match scorer {
        ScorerKind::Ridge => Model::<Ridge>::open_as_stored(&pin, manifest, weights)
            .map(|model| model.manifest().trained_under()),
        ScorerKind::Booster => Model::<Booster>::open_as_stored(&pin, manifest, weights)
            .map(|model| model.manifest().trained_under()),
    };
    match trained {
        Ok(Ok(_)) => Ok(pin),
        Ok(Err(refusal)) => Err(ModelUploadRefusal::Training(refusal)),
        Err(refusal) => Err(ModelUploadRefusal::Model(refusal)),
    }
}

/// Uploads the model version in `directory`, weights before manifest, refused as `uploadable` refuses it.
async fn upload_model(profile: &Bucket, scorer: ScorerKind, directory: &Path) -> ExitCode {
    let (manifest, weights) = match (
        read_bytes(&directory.join(MANIFEST_FILE)),
        read_bytes(&directory.join(WEIGHTS_FILE)),
    ) {
        (Ok(manifest), Ok(weights)) => (manifest, weights),
        (Err(code), _) | (_, Err(code)) => return code,
    };
    let pin = match uploadable(scorer, &manifest, &weights) {
        Ok(pin) => pin,
        Err(refusal) => {
            tracing::error!(%refusal, "Model refused");
            return RefusedToStart.into();
        }
    };
    let key = |file| ConfigurationKey::Model {
        key: pin.key().clone(),
        file,
    };
    let manifest_key = key(ModelFile::Manifest);
    if let Err(code) = write_once(
        profile,
        &[
            (key(ModelFile::Weights), weights.as_slice()),
            (manifest_key.clone(), manifest.as_slice()),
        ],
    )
    .await
    {
        return code;
    }
    tracing::info!(
        path = manifest_key.path(),
        manifest_sha256 = pin.manifest().as_str(),
        "Model uploaded"
    );
    journal_upload(
        profile,
        Observation::ModelUploaded(VersionUploaded::new(
            manifest_key.path(),
            pin.manifest().clone(),
        )),
    )
    .await
}

/// Uploads the cost model at `path` as `key`, refused unless it opens from its own bytes.
async fn upload_cost(profile: &Bucket, key: CostKey, path: &Path) -> ExitCode {
    let bytes = match read_bytes(path) {
        Ok(bytes) => bytes,
        Err(code) => return code,
    };
    let pin = CostPin::of(key.clone(), &bytes);
    if let Err(refusal) = CostModel::open(&pin, &bytes) {
        tracing::error!(%refusal, "Cost model refused");
        return RefusedToStart.into();
    }
    let stored = ConfigurationKey::CostModel(key);
    if let Err(code) = write_once(profile, &[(stored.clone(), bytes.as_slice())]).await {
        return code;
    }
    tracing::info!(
        path = stored.path(),
        sha256 = pin.digest().as_str(),
        "Cost model uploaded"
    );
    journal_upload(
        profile,
        Observation::CostModelUploaded(VersionUploaded::new(stored.path(), Digest::of(&bytes))),
    )
    .await
}

/// Journals `observation` as its own run's only record under the operator's session it happened in.
async fn journal_upload(profile: &Bucket, observation: Observation) -> ExitCode {
    let (journal, record) = uploaded(observation, RunId::new(Uuid::new_v4()), Utc::now());
    let journal_path = Key::from(journal).path();
    match merge_into(profile, journal, &record.encode()).await {
        Ok(()) => {
            tracing::info!(path = journal_path, "Operator record journaled");
            ExitCode::SUCCESS
        }
        // An upload is already written, so this fails only the record of it.
        Err(failure) => {
            tracing::error!(path = journal_path, %failure, "Operator record not journaled");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_version_is_created_kept_or_refused_but_never_replaced() {
        assert_eq!(versioned(None, b"new"), Versioned::Create);
        assert_eq!(versioned(Some(b"old"), b"old"), Versioned::Unchanged);
        assert_eq!(versioned(Some(b"old"), b"new"), Versioned::Taken);
    }

    #[test]
    fn test_each_upload_command_reads_its_arguments() {
        let arguments = |raw: &[&str]| raw.iter().map(|text| text.to_string()).collect::<Vec<_>>();
        assert_eq!(
            command(&arguments(&["upload", "playbook.toml"])),
            Some(Command::Playbook(PathBuf::from("playbook.toml")))
        );
        assert_eq!(
            command(&arguments(&["upload-model", "booster", "models/fill/2"])),
            Some(Command::Model {
                scorer: ScorerKind::Booster,
                directory: PathBuf::from("models/fill/2"),
            })
        );
        assert_eq!(
            command(&arguments(&[
                "upload-cost",
                "spread_deciles",
                "3",
                "cost.json"
            ])),
            Some(Command::Cost {
                name: ModelName::new("spread_deciles").unwrap(),
                version: NonZeroU32::new(3).unwrap(),
                path: PathBuf::from("cost.json"),
            })
        );
        assert_eq!(
            command(&arguments(&["backfill-equity", "2026-12-11", "1234.56"])),
            Some(Command::Backfill {
                session: SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 12, 11).unwrap()),
                equity: Cash::from_units(1_234_560_000_000_000),
            })
        );
        for refused in [
            &["backfill-equity", "2026-12-32", "1234.56"][..],
            &["backfill-equity", "2026-12-11", "-5"],
            &["backfill-equity", "2026-12-11", "1,234.56"],
            &["backfill", "2026-12-11", "1234.56"],
            &["upload-model", "forest", "models"],
            &["upload-cost", "Spread", "3", "cost.json"],
            &["upload-cost", "spread_deciles", "0", "cost.json"],
            &["upload"],
        ] {
            assert_eq!(command(&arguments(refused)), None, "{refused:?}");
        }
    }

    #[test]
    fn test_an_upload_creates_keeps_or_replaces_what_is_held() {
        let tag = EntityTag::new("\"abc\"");
        let held = (b"old".to_vec(), tag.clone());
        assert_eq!(upload(None, b"new"), Upload::Create);
        assert_eq!(upload(Some(&held), b"old"), Upload::Unchanged);
        assert_eq!(upload(Some(&held), b"new"), Upload::Replace(&tag));
    }

    /// An upload is journaled under the operator's session it happened in, as its own run's first record, with the
    /// playbook whole and the version it replaced.
    #[test]
    fn test_an_upload_is_journaled_to_the_operator_session_it_happened_in() {
        let run = RunId::new(Uuid::from_u128(3));
        // 23:30 Eastern on 2026-10-14, so the session is the Eastern date, not the UTC one.
        let at = "2026-10-15T03:30:00Z".parse().unwrap();
        let tag = EntityTag::new("\"abc\"");
        let (journal, record) = uploaded(
            Observation::PlaybookUploaded(PlaybookUploaded::new(
                "roll_off_minutes = 5\n".to_string(),
                Some(tag.clone()),
            )),
            run,
            at,
        );
        assert_eq!(
            Key::from(journal).path(),
            "records/journal/producer=operator/year=2026/month=10/day=14/data.parquet"
        );
        assert_eq!(
            (record.run_id(), record.sequence(), record.timestamp()),
            (run, 1, at)
        );
        assert_eq!(
            record.observation(),
            &Observation::PlaybookUploaded(PlaybookUploaded::new(
                "roll_off_minutes = 5\n".to_string(),
                Some(tag)
            ))
        );
    }

    /// A backfill is journaled under the operator's session it was written in, naming the session it backfills, and
    /// the ledger's reader of operator journals reads that session's equity back from the shipped line.
    #[test]
    fn test_a_backfill_is_journaled_where_the_ledger_reads_it() {
        let backfilled = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 12, 11).unwrap());
        let at = "2026-12-14T15:00:00Z".parse().unwrap();
        let equity = Cash::from_units(1_234_560_000_000_000);
        let observed = EquityObserved::backfilled(backfilled, equity, at).unwrap();
        let (journal, record) = uploaded(
            Observation::EquityObserved(observed),
            RunId::new(Uuid::from_u128(4)),
            at,
        );
        assert_eq!(
            Key::from(journal).path(),
            "records/journal/producer=operator/year=2026/month=12/day=14/data.parquet"
        );
        let mut books = JournaledBooks::default();
        books.read_operator(&fund::common::journal::read(&record.encode()));
        let read: Vec<(SessionDate, Cash)> = books
            .equity()
            .values()
            .map(|observed| (observed.session(), observed.equity()))
            .collect();
        assert_eq!(read, [(backfilled, equity)]);
    }

    /// A model whose manifest records what it was trained under uploads, and the same model's manifest without the
    /// record is refused, since the trader refuses such a model at play.
    #[test]
    fn test_a_model_without_what_it_was_trained_under_is_refused_upload() {
        let weights = br#"{"inputs":["spread"],"fitted":{"intercept":0.5,"coefficients":[1.0]}}"#;
        let manifest = |trained_under: &str| {
            format!(
                r#"{{"name":"tick_fill","version":1,"architecture":"0123456789abcdef0123456789abcdef01234567","training":"00000000-0000-0000-0000-000000000000","first_session":"2026-03-02","last_session":"2026-03-06","known_at":"2026-03-07T01:00:00Z",{trained_under}"weights_sha256":"{}"}}"#,
                Digest::of(weights).as_str()
            )
            .into_bytes()
        };
        let recorded = manifest(
            r#""trained_under":{"read_delay_milliseconds":1000,"halt_rule":"conditions_unresumed_pause_milliseconds=60000","market_universe_size":500},"#,
        );
        assert_eq!(
            uploadable(ScorerKind::Ridge, &recorded, weights).map(|pin| pin.key().clone()),
            Ok(ModelPin::of(&recorded).unwrap().key().clone())
        );
        assert_eq!(
            uploadable(ScorerKind::Ridge, &manifest(""), weights),
            Err(ModelUploadRefusal::Training(TrainingRefusal::Unrecorded))
        );
    }
}
