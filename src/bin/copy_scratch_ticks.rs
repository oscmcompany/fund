//! Copies every session of cleaned ticks in a bucket's `scratch/ticks/` into the archive's ticks family, once, on a
//! held archiver: `copy_scratch_ticks <source-bucket>`. A session already in the family is skipped, so a run resumes.

use std::collections::BTreeMap;
use std::process::ExitCode;

use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use fund::common::heal::{FoldVersion, Leg};
use fund::common::journal::RunId;
use fund::common::storage::{
    Key, ObjectKey, ScratchTicksKey, SeriesPrefix, TickKind, TickProvider, TicksKey,
};
use fund::journal::built_commit;
use fund::records::RefusedToStart;
use fund::storage::Bucket;
use fund::storage::provenance::Provenance;
use fund::storage::ticks::scratch::from_scratch;
use fund::storage::ticks::{MinuteStage, TicksError, store_minutes};

const USAGE: &str = "copy_scratch_ticks <source-bucket>";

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
    #[error("{read} rows were read and {written} written")]
    Rows { read: u64, written: u64 },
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
    run: RunId,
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
    Ok(
        Provenance::new(subscription, fetched_at, run, built_commit())
            .folded(fold_version(&key.archived())),
    )
}

/// Copies one session, its rows read and written counted against each other before it is reported copied.
async fn copy(
    source: &Bucket,
    archive: &Bucket,
    key: &ScratchTicksKey,
    run: RunId,
) -> Result<u64, CopyRefusal> {
    let provenance = provenance(archive, key, run).await?;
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
        return Err(CopyRefusal::Rows {
            read,
            written: staged,
        });
    }
    let (_, written) = store_minutes(archive, target, &provenance, stage)
        .await
        .map_err(CopyRefusal::Ticks)?;
    match written == read {
        true => Ok(written),
        false => Err(CopyRefusal::Rows { read, written }),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    // An operator's one-time command that ships nothing, so it logs to standard output alone.
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let [source_name] = arguments.as_slice() else {
        tracing::error!(usage = USAGE, "Usage refused");
        return RefusedToStart.into();
    };
    let configuration = aws_config::load_from_env().await;
    let archive = match Bucket::archive(&configuration) {
        Ok(archive) => archive,
        Err(refusal) => {
            tracing::error!(%refusal, "Archive bucket configuration refused");
            return RefusedToStart.into();
        }
    };
    let source = Bucket::named_by(&configuration, source_name.clone());
    let paths = match source.list(&SeriesPrefix::scratch_ticks()).await {
        Ok(paths) => paths,
        Err(error) => {
            tracing::error!(%error, "Scratch ticks not listed");
            return ExitCode::FAILURE;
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
    let run = RunId::new(Uuid::new_v4());
    let mut refused = BTreeMap::new();
    let (mut copied, mut skipped) = (0_u64, 0_u64);
    for key in keys.into_iter().filter_map(|(_, key)| key) {
        let path = key.archived().path();
        match archive.stored(&Key::from(key.archived())).await {
            Ok(Some(_)) => {
                skipped += 1;
                continue;
            }
            Ok(None) => {}
            Err(error) => {
                refused.insert(path, CopyRefusal::Bucket(error).to_string());
                continue;
            }
        }
        match copy(&source, &archive, &key, run).await {
            Ok(rows) => {
                copied += 1;
                tracing::info!(path, rows, "Session copied");
            }
            Err(refusal) => {
                tracing::warn!(path, %refusal, "Session not copied");
                refused.insert(path, refusal.to_string());
            }
        }
    }
    tracing::info!(copied, skipped, refused = refused.len(), ?refused, %run, "Copy finished");
    match refused.is_empty() {
        true => ExitCode::SUCCESS,
        false => ExitCode::FAILURE,
    }
}
