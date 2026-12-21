//! A session's sample tables in the profile bucket's scratch: walked once per design from the session's tapes, stored
//! shard by shard with the sidecar last, and read back thereafter only when the sidecar vouches for the design asked.

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::fold::Members;
use crate::common::fold::read::Feature;
use crate::common::fold::timing::PointInTime;
use crate::common::laboratory::forward::{ForwardHorizons, HaltRule, RestingWindow};
use crate::common::laboratory::sample::SampleDesign;
use crate::common::laboratory::sample_table::{
    Sidecar, TableDesign, TableFile, TableKey, TableRead, Unvouched,
};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingSession;
use crate::laboratory::tape::SessionTape;
use crate::laboratory::walk::write::{LabelWriter, SampleWriter, WriteRefusal};
use crate::laboratory::walk::{WalkRefusal, walk};
use crate::storage::{Bucket, BucketError};

/// One shard's sampled reads and horizon labels, each one Parquet file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardTables {
    sample: Vec<u8>,
    horizons: Vec<u8>,
}

impl ShardTables {
    pub fn sample(&self) -> &[u8] {
        &self.sample
    }

    pub fn horizons(&self) -> &[u8] {
        &self.horizons
    }
}

/// A session's tables in shard order, with the rows its walk sampled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionTables {
    shards: Vec<ShardTables>,
    sample_rows: u64,
}

impl SessionTables {
    pub fn shards(&self) -> &[ShardTables] {
        &self.shards
    }

    pub fn sample_rows(&self) -> u64 {
        self.sample_rows
    }
}

/// Why a session's tables were not walked.
#[derive(Debug, thiserror::Error)]
pub enum TableBuildRefusal {
    #[error("shard {shard}: {refusal}")]
    Walk { shard: usize, refusal: WalkRefusal },
    #[error("shard {shard}: {refusal}")]
    Write { shard: usize, refusal: WriteRefusal },
    #[error("shard {shard}: the label spill did not open: {reason}")]
    Spill { shard: usize, reason: String },
}

/// A shard's index beside its tables and sampled rows, or why it was not walked.
type ShardWalked = (usize, Result<(ShardTables, u64), TableBuildRefusal>);

/// The inputs of one session's walk that every shard shares.
pub struct TableWalk<'a> {
    pub session: &'a TradingSession,
    pub point_in_time: PointInTime,
    pub horizons: &'a ForwardHorizons,
    pub design: &'a SampleDesign,
    pub features: &'a [Feature],
    pub halts: HaltRule,
}

/// Walks `shards` shards on `workers` threads with no arms, `shard` handing each its tape and members, and keeps each
/// shard's tables; a worker drops its tape as its shard ends, so it holds one tape at a time.
pub fn walk_tables(
    inputs: &TableWalk<'_>,
    shards: NonZeroUsize,
    workers: usize,
    shard: impl Fn(usize) -> (SessionTape, Members) + Sync,
) -> Result<SessionTables, TableBuildRefusal> {
    let shards = shards.get();
    let next = AtomicUsize::new(0);
    let walked: Mutex<Vec<ShardWalked>> = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..workers.clamp(1, shards) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::SeqCst);
                    if index >= shards {
                        break;
                    }
                    let (tape, members) = shard(index);
                    let result = walk_shard(inputs, index, &tape, members);
                    drop(tape);
                    walked
                        .lock()
                        .expect("no worker panics holding the lock")
                        .push((index, result));
                }
            });
        }
    });
    let mut walked = walked.into_inner().expect("no worker panicked");
    walked.sort_by_key(|(index, _)| *index);
    let mut tables = SessionTables {
        shards: Vec::with_capacity(shards),
        sample_rows: 0,
    };
    for (_, result) in walked {
        let (shard, rows) = result?;
        tables.shards.push(shard);
        tables.sample_rows += rows;
    }
    Ok(tables)
}

fn walk_shard(
    inputs: &TableWalk<'_>,
    shard: usize,
    tape: &SessionTape,
    members: Members,
) -> Result<(ShardTables, u64), TableBuildRefusal> {
    let write = |refusal| TableBuildRefusal::Write { shard, refusal };
    let spill = spill_file().map_err(|error| TableBuildRefusal::Spill {
        shard,
        reason: error.to_string(),
    })?;
    let mut sample = SampleWriter::new(inputs.features, Vec::new()).map_err(write)?;
    let mut labels = LabelWriter::new(Vec::new(), Vec::new(), spill).map_err(write)?;
    walk(
        inputs.session,
        tape,
        inputs.point_in_time,
        members,
        inputs.horizons,
        RestingWindow::default(),
        &[],
        inputs.design,
        &mut sample,
        &mut labels,
        inputs.halts,
    )
    .map_err(|refusal| TableBuildRefusal::Walk { shard, refusal })?;
    let (sample, rows) = sample.finish().map_err(write)?;
    let labelled = labels.finish().map_err(write)?;
    Ok((
        ShardTables {
            sample,
            horizons: labelled.horizons.0,
        },
        rows,
    ))
}

/// An empty file open to read and write for a label writer's spill, unlinked at once so a crash leaves nothing behind.
fn spill_file() -> std::io::Result<std::fs::File> {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "sample-table-spill-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

/// What the bucket holds for a session's tables under a design.
#[derive(Debug)]
pub enum Fetched {
    Absent,
    Vouched(SessionTables),
    Unvouched(Unvouched),
}

/// The session's tables stored under `design`, read only once their sidecar vouches for it and every shard it names is
/// present.
pub async fn fetch(
    bucket: &Bucket,
    design: &TableDesign,
    session: SessionDate,
) -> Result<Fetched, BucketError> {
    let key = TableKey::new(design.digest(), session);
    let Some(encoded) = bucket.get(&key.object(TableFile::Sidecar)).await? else {
        return Ok(Fetched::Absent);
    };
    let sidecar: Sidecar = match serde_json::from_slice(&encoded) {
        Ok(sidecar) => sidecar,
        Err(error) => {
            return Ok(Fetched::Unvouched(Unvouched::Undecoded {
                reason: error.to_string(),
            }));
        }
    };
    if let Err(mismatch) = sidecar.vouches(design, &key) {
        return Ok(Fetched::Unvouched(Unvouched::Mismatch(mismatch)));
    }
    let mut shards = Vec::with_capacity(sidecar.shards());
    for shard in 0..sidecar.shards() {
        let sample = bucket.get(&key.object(TableFile::Sample { shard })).await?;
        let horizons = bucket
            .get(&key.object(TableFile::Horizons { shard }))
            .await?;
        match (sample, horizons) {
            (Some(sample), Some(horizons)) => shards.push(ShardTables { sample, horizons }),
            (None, _) | (_, None) => {
                return Ok(Fetched::Unvouched(Unvouched::MissingShard { shard }));
            }
        }
    }
    Ok(Fetched::Vouched(SessionTables {
        shards,
        sample_rows: sidecar.sample_rows(),
    }))
}

/// Removes any sidecar under `design`, writes every shard of `tables`, then the sidecar that vouches for them.
pub async fn store(
    bucket: &Bucket,
    design: &TableDesign,
    session: SessionDate,
    tables: &SessionTables,
) -> Result<(), BucketError> {
    let key = TableKey::new(design.digest(), session);
    // A stale sidecar left in place would vouch for shards half-overwritten by a write that stops partway.
    bucket.delete(&key.object(TableFile::Sidecar)).await?;
    for (shard, tables) in tables.shards.iter().enumerate() {
        bucket
            .put(
                &key.object(TableFile::Sample { shard }),
                tables.sample.clone(),
            )
            .await?;
        bucket
            .put(
                &key.object(TableFile::Horizons { shard }),
                tables.horizons.clone(),
            )
            .await?;
    }
    let sidecar = Sidecar::new(
        design.clone(),
        session,
        tables.shards.len(),
        tables.sample_rows,
    );
    let encoded = serde_json::to_vec(&sidecar).expect("a sidecar always serializes");
    bucket.put(&key.object(TableFile::Sidecar), encoded).await
}

/// Why a session's tables were neither read nor built.
#[derive(Debug, thiserror::Error)]
pub enum ObtainRefusal<E> {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("building the tables failed: {0}")]
    Build(E),
}

/// The session's tables under `design`: read when stored and vouched for, else built by `build`, stored and returned,
/// with how they were come by logged and returned.
pub async fn fetch_or_build<E, Built>(
    bucket: &Bucket,
    design: &TableDesign,
    session: SessionDate,
    build: impl FnOnce() -> Built,
) -> Result<(SessionTables, TableRead), ObtainRefusal<E>>
where
    Built: Future<Output = Result<SessionTables, E>>,
{
    let (tables, read) = match fetch(bucket, design, session).await? {
        Fetched::Vouched(tables) => (tables, TableRead::Read),
        Fetched::Absent => {
            let tables = build().await.map_err(ObtainRefusal::Build)?;
            store(bucket, design, session, &tables).await?;
            (tables, TableRead::Built)
        }
        Fetched::Unvouched(cause) => {
            let tables = build().await.map_err(ObtainRefusal::Build)?;
            store(bucket, design, session, &tables).await?;
            (tables, TableRead::Rebuilt { cause })
        }
    };
    tracing::info!(
        %session,
        digest = %design.digest(),
        obtained = ?read,
        shards = tables.shards.len(),
        sample_rows = tables.sample_rows,
        "Sample tables obtained"
    );
    Ok((tables, read))
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;
    use crate::common::laboratory::sample_table::Mismatch;

    fn tables(seed: u8) -> SessionTables {
        SessionTables {
            shards: vec![
                ShardTables {
                    sample: vec![seed, 1],
                    horizons: vec![seed, 2],
                },
                ShardTables {
                    sample: vec![seed, 3],
                    horizons: vec![seed, 4],
                },
            ],
            sample_rows: 9,
        }
    }

    /// Tables stored under a design are read back whole without building; a sidecar left under the key by another
    /// design is not trusted, so the tables are rebuilt with the mismatch as the cause and then read as built.
    #[tokio::test]
    #[ignore = "writes scratch objects to the bucket AWS_S3_PROFILE_BUCKET_NAME names, which must be a development \
                bucket"]
    async fn live_tables_round_trip_and_an_unvouched_sidecar_is_rebuilt() {
        use futures_util::FutureExt;

        let name = std::env::var("AWS_S3_PROFILE_BUCKET_NAME").unwrap();
        assert!(
            name.contains("development"),
            "refusing to write test objects into {name}"
        );
        let bucket = Bucket::profile(&aws_config::load_from_env().await).unwrap();
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2025, 12, 15).unwrap());
        let run = uuid::Uuid::new_v4().to_string();
        let design = TableDesign::new(None, [("live_test_run", run.clone())]);
        let other = TableDesign::new(None, [("live_test_run", format!("{run}-other"))]);
        let key = TableKey::new(design.digest(), session);
        let exercised = std::panic::AssertUnwindSafe(async {
            assert!(matches!(
                fetch(&bucket, &design, session).await.unwrap(),
                Fetched::Absent
            ));
            let (built, read) = fetch_or_build(&bucket, &design, session, async || {
                Ok::<_, std::convert::Infallible>(tables(1))
            })
            .await
            .unwrap();
            assert_eq!((built, read), (tables(1), TableRead::Built));
            let (stored, read) = fetch_or_build(&bucket, &design, session, async || {
                Err::<SessionTables, _>("a vouched table is never built")
            })
            .await
            .unwrap();
            assert_eq!((stored, read), (tables(1), TableRead::Read));
            let foreign = Sidecar::new(other.clone(), session, 2, 9);
            bucket
                .put(
                    &key.object(TableFile::Sidecar),
                    serde_json::to_vec(&foreign).unwrap(),
                )
                .await
                .unwrap();
            let (rebuilt, read) = fetch_or_build(&bucket, &design, session, async || {
                Ok::<_, std::convert::Infallible>(tables(2))
            })
            .await
            .unwrap();
            assert_eq!(
                (rebuilt, read),
                (
                    tables(2),
                    TableRead::Rebuilt {
                        cause: Unvouched::Mismatch(Mismatch::Digest {
                            asked: design.digest(),
                            found: other.digest(),
                        })
                    }
                )
            );
            assert!(matches!(
                fetch(&bucket, &design, session).await.unwrap(),
                Fetched::Vouched(read) if read == tables(2)
            ));
        })
        .catch_unwind()
        .await;
        for file in [
            TableFile::Sidecar,
            TableFile::Sample { shard: 0 },
            TableFile::Horizons { shard: 0 },
            TableFile::Sample { shard: 1 },
            TableFile::Horizons { shard: 1 },
        ] {
            bucket.delete(&key.object(file)).await.unwrap();
        }
        if let Err(panic) = exercised {
            std::panic::resume_unwind(panic);
        }
    }
}
