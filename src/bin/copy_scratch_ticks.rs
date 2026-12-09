//! Copies every session of cleaned ticks in a bucket's `scratch/ticks/` into the archive's ticks family, once, on a
//! held archiver: `copy_scratch_ticks <source-bucket>`. Each copy is journaled, and a session already in the family is
//! journaled as found when its footer counts the scratch file's rows, else deleted and copied again, so a rerun resumes.

use std::collections::BTreeMap;
use std::process::ExitCode;

use bytes::Bytes;
use chrono::Utc;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tracing::Instrument;

use fund::common::heal::{FoldVersion, Leg};
use fund::common::journal::{Observation, TicksCopied, TicksDeleted, TicksFound};
use fund::common::market::ticks::RefusedCasts;
use fund::common::storage::{
    Host, Key, ObjectKey, ScratchTicksKey, SeriesPrefix, Service, TickKind, TickProvider, TicksKey,
};
use fund::common::time::SessionDate;
use fund::heal;
use fund::journal::Journal;
use fund::records::{RefusedToStart, resolved, ship_logged, start};
use fund::storage::Bucket;
use fund::storage::provenance::Provenance;
use fund::storage::ticks::scratch::{Found, from_scratch, verify_found};
use fund::storage::ticks::{MinuteStage, TicksError, scratch_footer, store_minutes, stored_footer};

const USAGE: &str = "copy_scratch_ticks <source-bucket>";
const SERVICE: &str = "copy_scratch_ticks";

/// Why one session was not copied.
#[derive(Debug, thiserror::Error)]
enum CopyRefusal {
    #[error("{0}")]
    Bucket(fund::storage::BucketError),
    #[error("the scratch file is gone")]
    Absent,
    #[error("the raw object {path} records no {entry}")]
    Unprovenanced { path: String, entry: &'static str },
    #[error("the scratch file is not readable Parquet: {reason}")]
    Unreadable { reason: String },
    #[error("{0}")]
    Ticks(TicksError),
    #[error("the footer counts {read} rows and {staged} were staged")]
    Rows { read: u64, staged: u64 },
    #[error("journaling the copy failed: {0}")]
    Journal(std::io::Error),
}

/// The raw object the session's ticks were cleaned from, whose metadata says which subscription fetched it and when.
fn raw_key(key: &ScratchTicksKey) -> Key {
    let (provider, session) = (
        key.archived().provider().provider(),
        key.archived().session(),
    );
    match key.archived().kind() {
        TickKind::Quotes => Key::RawQuotes { provider, session },
        TickKind::Trades => Key::RawTrades { provider, session },
    }
}

/// The fold version a copied session is stamped with: the Alpaca leg's, whose cast `test_clean_seam` holds equal to
/// the copy's, and none for Massive's ticks, which no leg derives.
fn fold_version(key: &TicksKey) -> Option<FoldVersion> {
    match (key.kind(), key.provider()) {
        (TickKind::Quotes, TickProvider::Alpaca) => Leg::AlpacaQuotes.fold_version(),
        (TickKind::Trades, TickProvider::Alpaca) => Leg::AlpacaTrades.fold_version(),
        (TickKind::Quotes | TickKind::Trades, TickProvider::Massive) => None,
    }
}

async fn provenance(
    archive: &Bucket,
    key: &ScratchTicksKey,
    journal: &Journal,
) -> Result<Provenance, CopyRefusal> {
    let raw = raw_key(key);
    let unprovenanced = |entry| CopyRefusal::Unprovenanced {
        path: raw.path(),
        entry,
    };
    let stored = archive
        .stored(&raw)
        .await
        .map_err(CopyRefusal::Bucket)?
        .ok_or_else(|| unprovenanced("object"))?;
    let subscription = stored
        .subscription()
        .ok_or_else(|| unprovenanced("subscription"))?;
    let fetched_at = stored
        .fetched_at()
        .ok_or_else(|| unprovenanced("fetch time"))?;
    Ok(Provenance::new(
        subscription,
        fetched_at,
        journal.run_id(),
        journal.commit().cloned(),
    )
    .folded(fold_version(&key.archived())))
}

/// Copies one session and journals it: the footer's row count must match the rows staged, and `store_minutes` refuses
/// minutes whose rows or millionths sums differ from what was staged.
async fn copy(
    source: &Bucket,
    archive: &Bucket,
    key: &ScratchTicksKey,
    journal: &mut Journal,
) -> Result<u64, CopyRefusal> {
    let provenance = provenance(archive, key, journal).await?;
    let file = Bytes::from(
        source
            .get(key)
            .await
            .map_err(CopyRefusal::Bucket)?
            .ok_or(CopyRefusal::Absent)?,
    );
    let unreadable = |error: parquet::errors::ParquetError| CopyRefusal::Unreadable {
        reason: error.to_string(),
    };
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(unreadable)?;
    let counted = builder.metadata().file_metadata().num_rows();
    let read = u64::try_from(counted).map_err(|_| CopyRefusal::Unreadable {
        reason: format!("the footer counts {counted} rows"),
    })?;
    let target = key.archived();
    let mut stage = MinuteStage::new(target.kind(), target.provider());
    for batch in builder.build().map_err(unreadable)? {
        let batch = batch.map_err(|error| CopyRefusal::Unreadable {
            reason: error.to_string(),
        })?;
        let recast =
            from_scratch(&batch, target.kind(), target.provider()).map_err(CopyRefusal::Ticks)?;
        stage.push(&recast).map_err(CopyRefusal::Ticks)?;
    }
    let staged = stage.rows();
    if staged != read {
        return Err(CopyRefusal::Rows { read, staged });
    }
    let (_, written) = store_minutes(
        archive,
        target,
        &provenance,
        // No count of absent values: the DuckDB clean that wrote scratch failed a whole session on a bad cast.
        &RefusedCasts::default(),
        stage,
    )
    .await
    .map_err(CopyRefusal::Ticks)?;
    journal
        .append(
            Utc::now(),
            Observation::TicksCopied(TicksCopied::new(target, written.rows())),
        )
        .map_err(CopyRefusal::Journal)?;
    Ok(written.rows())
}

#[tokio::main]
async fn main() -> ExitCode {
    let service = Service::new(SERVICE).expect("the service name is one path segment");
    let parameters = heal::Parameters::from_environment();
    let started = start(service.clone(), SessionDate::at(Utc::now()));
    let span = started.span();
    async move {
        let arguments: Vec<String> = std::env::args().skip(1).collect();
        let [source_name] = arguments.as_slice() else {
            tracing::error!(usage = USAGE, "Usage refused");
            return RefusedToStart.into();
        };
        let (parameters, configuration) = match resolved(parameters) {
            Ok(resolved) => resolved,
            Err(refused) => return refused.into(),
        };
        // The lock is held until the process exits.
        let (mut journal, _lock) = match started.open(parameters.journal_directory(), configuration)
        {
            Ok(opened) => opened,
            Err(refused) => return refused.into(),
        };
        let sdk_configuration = aws_config::load_from_env().await;
        let (archive, profile) = match (
            Bucket::archive(&sdk_configuration),
            Bucket::profile(&sdk_configuration),
        ) {
            (Ok(archive), Ok(profile)) => (archive, profile),
            (Err(refusal), _) | (_, Err(refusal)) => {
                tracing::error!(%refusal, "Bucket configuration refused");
                return RefusedToStart.into();
            }
        };
        let source = Bucket::named_by(&sdk_configuration, source_name.clone());
        let refused = copy_all(&source, &archive, &mut journal).await;
        let all_shipped = ship_logged(
            &profile,
            Host::Archiver,
            &service,
            parameters.journal_directory(),
            parameters.log_directory(),
        )
        .await;
        match (refused, all_shipped) {
            (Some(0), true) => ExitCode::SUCCESS,
            (Some(_) | None, true | false) => ExitCode::FAILURE,
        }
    }
    .instrument(span)
    .await
}

/// Copies every scratch session not yet in the family, returning how many were refused, or `None` when the scratch
/// ticks could not be listed or a journal append failed.
async fn copy_all(source: &Bucket, archive: &Bucket, journal: &mut Journal) -> Option<usize> {
    let paths = match source.list(&SeriesPrefix::scratch_ticks()).await {
        Ok(paths) => paths,
        Err(error) => {
            tracing::error!(%error, "Scratch ticks not listed");
            return None;
        }
    };
    let (keys, others): (Vec<_>, Vec<_>) = paths
        .iter()
        .map(|path| (path, ScratchTicksKey::from_path(path)))
        .partition(|(_, key)| key.is_some());
    tracing::info!(
        sessions = keys.len(),
        passed_over = others.len(),
        "Scratch ticks listed"
    );
    let mut refused = BTreeMap::new();
    let (mut copied, mut skipped) = (0_u64, 0_u64);
    for key in keys.into_iter().filter_map(|(_, key)| key) {
        let path = key.archived().path();
        match archive.stored(&Key::from(key.archived())).await {
            Ok(Some(stored)) => {
                let footers = match (
                    stored_footer(archive, &key.archived()).await,
                    scratch_footer(source, &key).await,
                ) {
                    (Ok(archived), Ok(scratch)) => (archived, scratch),
                    (Err(error), _) | (_, Err(error)) => {
                        refused.insert(path, CopyRefusal::Bucket(error).to_string());
                        continue;
                    }
                };
                match verify_found(&footers.0, &footers.1) {
                    Found::Verified { rows } => {
                        let found = TicksFound::new(
                            key.archived(),
                            stored.length(),
                            rows,
                            stored.run_id(),
                            stored.fetched_at(),
                        );
                        if let Err(error) =
                            journal.append(Utc::now(), Observation::TicksFound(found))
                        {
                            tracing::error!(path, %error, "Found session not journaled; stopping");
                            return None;
                        }
                        skipped += 1;
                        continue;
                    }
                    Found::Unverifiable { reason } => {
                        refused.insert(path, reason);
                        continue;
                    }
                    Found::Unverified(cause) => {
                        tracing::warn!(
                            path,
                            ?cause,
                            "Found session unverified; deleting and copying again"
                        );
                        // Journaled before the delete is sent, so every delete sent is on record even if the run stops after it.
                        let deleted = TicksDeleted::new(key.archived(), cause);
                        if let Err(error) =
                            journal.append(Utc::now(), Observation::TicksDeleted(deleted))
                        {
                            tracing::error!(path, %error, "Deletion not journaled; stopping");
                            return None;
                        }
                        if let Err(error) = archive.delete(&Key::from(key.archived())).await {
                            refused.insert(path, CopyRefusal::Bucket(error).to_string());
                            continue;
                        }
                    }
                }
            }
            Ok(None) => {}
            Err(error) => {
                refused.insert(path, CopyRefusal::Bucket(error).to_string());
                continue;
            }
        }
        match copy(source, archive, &key, journal).await {
            Ok(rows) => {
                copied += 1;
                tracing::info!(path, rows, "Session copied");
            }
            Err(CopyRefusal::Journal(error)) => {
                tracing::error!(path, %error, "Copy not journaled; stopping");
                return None;
            }
            Err(refusal) => {
                tracing::warn!(path, %refusal, "Session not copied");
                refused.insert(path, refusal.to_string());
            }
        }
    }
    tracing::info!(
        copied,
        skipped,
        refused = refused.len(),
        ?refused,
        "Copy finished"
    );
    Some(refused.len())
}
