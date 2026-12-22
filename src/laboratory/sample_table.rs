//! A session's sample tables in the profile bucket's scratch: walked once per design from the session's tapes, stored
//! as one generation of shards with the sidecar naming it written last, and read back thereafter only when the sidecar
//! vouches for the design asked.

use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::fold::Members;
use crate::common::laboratory::forward::RestingWindow;
use crate::common::laboratory::panel::{PanelClock, PanelTallies};
use crate::common::laboratory::sample_table::{
    BuildId, DesignDigest, Fetched, FetchedShard, Judged, PartitionRefusal, Plan, SessionTables,
    ShardPanel, ShardTables, Sidecar, TableDesign, TableFile, TableKey, TableRead, WalkTallies,
    assemble, judge, plan,
};
use crate::common::market::Symbol;
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingSession;
use crate::laboratory::tape::SessionTape;
use crate::laboratory::walk::write::{LabelWriter, PanelWriter, SampleWriter, WriteRefusal};
use crate::laboratory::walk::{Walk, WalkRefusal, Walked, walk};
use crate::storage::{Bucket, BucketError};

/// Why a session's tables were not walked.
#[derive(Debug, thiserror::Error)]
pub enum TableBuildRefusal {
    #[error(transparent)]
    Partition(#[from] PartitionRefusal),
    #[error("shard {shard}: {refusal}")]
    Walk { shard: usize, refusal: WalkRefusal },
    #[error("shard {shard}: {refusal}")]
    Write { shard: usize, refusal: WriteRefusal },
    #[error("shard {shard}: the label spill did not open")]
    Spill {
        shard: usize,
        #[source]
        error: std::io::Error,
    },
}

/// A shard's index beside its tables, or why it was not walked.
type ShardWalked = (usize, Result<ShardTables, TableBuildRefusal>);

/// Walks `session` under `design` with no arms: `names` split into the design's shards by its partition, each walked on
/// one of `workers` threads with the tape and members `shard` builds for its names. A worker drops its tape as its
/// shard ends, so it holds one tape at a time.
pub fn walk_tables(
    design: &TableDesign,
    session: &TradingSession,
    names: Vec<Symbol>,
    workers: usize,
    shard: impl Fn(&[Symbol]) -> (SessionTape, Members) + Sync,
) -> Result<SessionTables, TableBuildRefusal> {
    let parts = design.partition().split(names, design.shards())?;
    let next = AtomicUsize::new(0);
    let walked: Mutex<Vec<ShardWalked>> = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for _ in 0..workers.clamp(1, parts.len()) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::SeqCst);
                    let Some(names) = parts.get(index) else {
                        break;
                    };
                    let (tape, members) = shard(names);
                    let result = walk_shard(design, session, index, &tape, members);
                    drop(tape);
                    walked
                        .lock()
                        .expect("no worker panics holding the lock")
                        .push((index, result));
                }
            });
        }
    });
    let walked = walked.into_inner().expect("no worker panicked");
    Ok(SessionTables::new(
        design.digest(),
        session.date(),
        in_shard_order(walked)?,
    ))
}

/// Each shard's tables in shard order, however the workers finished, or the lowest shard's refusal.
fn in_shard_order(mut walked: Vec<ShardWalked>) -> Result<Vec<ShardTables>, TableBuildRefusal> {
    walked.sort_by_key(|(index, _)| *index);
    walked.into_iter().map(|(_, result)| result).collect()
}

fn walk_shard(
    design: &TableDesign,
    session: &TradingSession,
    shard: usize,
    tape: &SessionTape,
    members: Members,
) -> Result<ShardTables, TableBuildRefusal> {
    let write = |refusal| TableBuildRefusal::Write { shard, refusal };
    let walk_refused = |refusal| TableBuildRefusal::Walk { shard, refusal };
    let spilled = || spill_file().map_err(|error| TableBuildRefusal::Spill { shard, error });
    let mut sample = SampleWriter::new(design.features(), Vec::new()).map_err(write)?;
    // Resting labels are discarded, since a table holds only the reads and their horizon labels.
    let mut labels = LabelWriter::new(Vec::new(), std::io::sink(), spilled()?).map_err(write)?;
    let walked = match design.panel() {
        PanelClock::Unwritten => {
            let walked = walk(
                session,
                tape,
                design.point_in_time(),
                members,
                design.horizons(),
                RestingWindow::default(),
                &[],
                design.sample(),
                &mut sample,
                &mut labels,
                design.halts(),
            )
            .map_err(walk_refused)?;
            (walked, ShardPanel::Unwritten, PanelTallies::Unwritten)
        }
        clock @ PanelClock::Every { .. } => {
            let mut walk = Walk::of_tape(
                session,
                tape,
                design.point_in_time(),
                members,
                design.horizons(),
                RestingWindow::default(),
                &[],
                design.sample(),
                design.halts(),
            )
            .map_err(walk_refused)?
            .paneled(
                clock,
                PanelWriter::new(design.features(), Vec::new()).map_err(write)?,
                LabelWriter::new(Vec::new(), std::io::sink(), spilled()?).map_err(write)?,
            );
            walk.step(tape.events(), &mut sample, &mut labels)
                .map_err(walk_refused)?;
            let (walked, panel) = walk
                .finish_paneled(&mut sample, &mut labels)
                .map_err(walk_refused)?;
            let refused = panel
                .refused
                .counts()
                .iter()
                .map(|(cause, count)| (*cause, count.get()))
                .collect();
            let written = ShardPanel::Written {
                rows: panel.rows.0,
                horizons: panel.labels.horizons.0,
            };
            (
                walked,
                written,
                PanelTallies::Written {
                    rows: panel.rows.1,
                    refused,
                },
            )
        }
    };
    let (walked, panel, panel_tallies) = walked;
    let (sample, rows) = sample.finish().map_err(write)?;
    let labelled = labels.finish().map_err(write)?;
    let tallies = tallies(&walked, rows).with_panel(panel_tallies);
    Ok(ShardTables::new(
        sample,
        labelled.horizons.0,
        panel,
        tallies,
    ))
}

fn tallies(walked: &Walked, sample_rows: u64) -> WalkTallies {
    WalkTallies::new(
        walked.reads(),
        sample_rows,
        walked.spanning(),
        walked
            .strata()
            .counts()
            .iter()
            .map(|(stratum, count)| (*stratum, count.get())),
        walked
            .unmeasured()
            .counts()
            .iter()
            .map(|((feature, cause), count)| (*feature, *cause, count.get())),
    )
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

/// The session's tables stored under `design`, read from the generation their sidecar names once it vouches.
pub async fn fetch(
    bucket: &Bucket,
    design: &TableDesign,
    session: SessionDate,
) -> Result<Fetched, BucketError> {
    let key = TableKey::new(design.digest(), session);
    let encoded = bucket.get(&key.object(TableFile::Sidecar)).await?;
    let sidecar = match judge(encoded.as_deref(), design, session) {
        Judged::Absent => return Ok(Fetched::Absent),
        Judged::Unvouched(cause) => return Ok(Fetched::Unvouched(cause)),
        Judged::Vouched(sidecar) => sidecar,
    };
    let build = sidecar.build();
    let mut shards = Vec::with_capacity(sidecar.shards());
    for shard in 0..sidecar.shards() {
        let get = async |file| bucket.get(&key.object(file)).await;
        let mut fetched = FetchedShard {
            sample: get(TableFile::Sample { build, shard }).await?,
            horizons: get(TableFile::Horizons { build, shard }).await?,
            ..FetchedShard::default()
        };
        match design.panel() {
            PanelClock::Unwritten => {}
            PanelClock::Every { .. } => {
                fetched.panel = get(TableFile::Panel { build, shard }).await?;
                fetched.panel_horizons = get(TableFile::PanelHorizons { build, shard }).await?;
            }
        }
        shards.push(fetched);
    }
    Ok(match assemble(sidecar, design.panel(), shards) {
        Ok(tables) => Fetched::Vouched(tables),
        Err(cause) => Fetched::Unvouched(cause),
    })
}

/// Writes `tables` under `design` as generation `build`, then the sidecar naming it; a superseded generation's shards
/// are left for the researcher's `scratch/samples/` expiry. Tables with no shard write nothing.
pub async fn store(
    bucket: &Bucket,
    design: &TableDesign,
    build: BuildId,
    tables: &SessionTables,
) -> Result<(), BucketError> {
    let Some(sidecar) = Sidecar::new(design, build, tables) else {
        return Ok(());
    };
    let key = TableKey::new(design.digest(), tables.session());
    for (shard, tables) in tables.shards().iter().enumerate() {
        bucket
            .put(
                &key.object(TableFile::Sample { build, shard }),
                tables.sample().to_vec(),
            )
            .await?;
        bucket
            .put(
                &key.object(TableFile::Horizons { build, shard }),
                tables.horizons().to_vec(),
            )
            .await?;
        match tables.panel() {
            ShardPanel::Unwritten => {}
            ShardPanel::Written { rows, horizons } => {
                bucket
                    .put(&key.object(TableFile::Panel { build, shard }), rows.clone())
                    .await?;
                bucket
                    .put(
                        &key.object(TableFile::PanelHorizons { build, shard }),
                        horizons.clone(),
                    )
                    .await?;
            }
        }
    }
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
    #[error("tables built under design {built} were asked under {asked}")]
    WrongDesign {
        asked: DesignDigest,
        built: DesignDigest,
    },
    #[error("tables built in {built} shards were asked in {asked}")]
    WrongShards { asked: NonZeroUsize, built: usize },
    #[error("tables built for session {built} were asked for session {asked}")]
    WrongSession {
        asked: SessionDate,
        built: SessionDate,
    },
    #[error(
        "shard {shard}'s panel or its tallies are not what the design's clock {clock:?} writes"
    )]
    WrongPanel { clock: PanelClock, shard: usize },
}

/// `tables` when they were walked under `design`, in its shard count, from the session `asked` for, each shard holding
/// the panel and panel tallies the design's clock writes, or the first that did not.
fn checked<E>(
    tables: SessionTables,
    design: &TableDesign,
    asked: SessionDate,
) -> Result<SessionTables, ObtainRefusal<E>> {
    let digest = design.digest();
    let clock = design.panel();
    let unpaneled = tables.shards().iter().position(|shard| {
        match (clock, shard.panel(), shard.tallies().panel()) {
            (PanelClock::Unwritten, ShardPanel::Unwritten, PanelTallies::Unwritten)
            | (
                PanelClock::Every { .. },
                ShardPanel::Written { .. },
                PanelTallies::Written { .. },
            ) => false,
            (
                PanelClock::Unwritten,
                ShardPanel::Written { .. },
                PanelTallies::Unwritten | PanelTallies::Written { .. },
            )
            | (PanelClock::Unwritten, ShardPanel::Unwritten, PanelTallies::Written { .. })
            | (
                PanelClock::Every { .. },
                ShardPanel::Unwritten,
                PanelTallies::Unwritten | PanelTallies::Written { .. },
            )
            | (PanelClock::Every { .. }, ShardPanel::Written { .. }, PanelTallies::Unwritten) => {
                true
            }
        }
    });
    match (
        *tables.digest() == digest,
        tables.shards().len() == design.shards().get(),
        tables.session() == asked,
        unpaneled,
    ) {
        (true, true, true, None) => Ok(tables),
        (false, _, _, _) => Err(ObtainRefusal::WrongDesign {
            asked: digest,
            built: tables.digest().clone(),
        }),
        (true, false, _, _) => Err(ObtainRefusal::WrongShards {
            asked: design.shards(),
            built: tables.shards().len(),
        }),
        (true, true, false, _) => Err(ObtainRefusal::WrongSession {
            asked,
            built: tables.session(),
        }),
        (true, true, true, Some(shard)) => Err(ObtainRefusal::WrongPanel { clock, shard }),
    }
}

/// The session's tables under `design`: read when stored and vouched for, else built by `build`, checked to be the
/// design, shard count and session asked, stored as a new generation and returned, with how they were come by logged and returned.
pub async fn fetch_or_build<E, Built>(
    bucket: &Bucket,
    design: &TableDesign,
    session: SessionDate,
    build: impl FnOnce() -> Built,
) -> Result<(SessionTables, TableRead), ObtainRefusal<E>>
where
    Built: Future<Output = Result<SessionTables, E>>,
{
    let (tables, read) = match plan(fetch(bucket, design, session).await?) {
        Plan::Use(tables) => (tables, TableRead::Read),
        Plan::Build(read) => {
            let tables = checked(
                build().await.map_err(ObtainRefusal::Build)?,
                design,
                session,
            )?;
            store(bucket, design, BuildId::new(uuid::Uuid::new_v4()), &tables).await?;
            (tables, read)
        }
    };
    tracing::info!(
        %session,
        digest = %design.digest(),
        obtained = ?read,
        shards = tables.shards().len(),
        sample_rows = tables.sample_rows(),
        panel_rows = tables.panel_rows(),
        "Sample tables obtained"
    );
    Ok((tables, read))
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2025, 12, day).unwrap())
    }

    fn shard(marker: u8) -> ShardTables {
        ShardTables::new(
            vec![marker],
            vec![marker],
            ShardPanel::Unwritten,
            WalkTallies::default(),
        )
    }

    /// Shards come back in index order whatever order the workers finished in, and a refusal is not skipped.
    #[test]
    fn test_shards_are_ordered_by_index_not_finish() {
        let scrambled = vec![(2, Ok(shard(2))), (0, Ok(shard(0))), (1, Ok(shard(1)))];
        assert_eq!(
            in_shard_order(scrambled).unwrap(),
            [shard(0), shard(1), shard(2)]
        );
        let refused = vec![
            (1, Ok(shard(1))),
            (
                0,
                Err(TableBuildRefusal::Spill {
                    shard: 0,
                    error: std::io::Error::other("full"),
                }),
            ),
        ];
        assert!(matches!(
            in_shard_order(refused),
            Err(TableBuildRefusal::Spill { shard: 0, .. })
        ));
    }

    fn design(seed: u32, shards: usize, panel: PanelClock) -> TableDesign {
        use std::num::NonZeroU32;

        use crate::common::fold::halt::HaltSpan;
        use crate::common::fold::read::Feature;
        use crate::common::fold::timing::{
            EntryWindow, Horizon, KnownAtSource, PointInTime, ReadDelay,
        };
        use crate::common::laboratory::forward::{ForwardHorizons, HaltRule};
        use crate::common::laboratory::sample::{
            InclusionRate, SampleDesign, SampleSeed, SpikeFloor,
        };
        use crate::common::laboratory::sample_table::ShardPartition;

        TableDesign::new(
            None,
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(0, 0),
                Horizon::Close,
                KnownAtSource::SipStamp,
            ),
            ForwardHorizons::default(),
            SampleDesign::new(
                SampleSeed::new(seed),
                SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
                InclusionRate::ALL,
            ),
            panel,
            vec![Feature::QuoteImbalance],
            HaltRule::Conditions {
                unresumed_pause: HaltSpan::new(chrono::TimeDelta::seconds(60)).unwrap(),
            },
            NonZeroUsize::new(shards).unwrap(),
            ShardPartition::AlphabeticalRanges,
            [("test", "checked".to_string())],
        )
    }

    /// Built tables are kept only when walked under the design, in its shard count, from the session asked and holding
    /// the panel its clock writes; each other build is refused naming both sides, the design checked first.
    #[test]
    fn test_tables_built_for_another_design_shard_count_or_session_are_refused() {
        use std::num::NonZeroU32;

        let asked = design(3, 1, PanelClock::Unwritten);
        let tables = SessionTables::new(asked.digest(), session(16), vec![shard(0)]);
        assert!(matches!(
            checked::<std::convert::Infallible>(tables.clone(), &asked, session(16)),
            Ok(kept) if kept == tables
        ));
        assert!(matches!(
            checked::<std::convert::Infallible>(tables.clone(), &asked, session(15)),
            Err(ObtainRefusal::WrongSession { asked, built })
                if asked == session(15) && built == session(16)
        ));
        let other = design(4, 1, PanelClock::Unwritten);
        assert!(matches!(
            checked::<std::convert::Infallible>(tables.clone(), &other, session(15)),
            Err(ObtainRefusal::WrongDesign { asked, built })
                if asked == other.digest() && built == design(3, 1, PanelClock::Unwritten).digest()
        ));
        let paneled = SessionTables::new(
            asked.digest(),
            session(16),
            vec![ShardTables::new(
                vec![0],
                vec![0],
                ShardPanel::Written {
                    rows: vec![0],
                    horizons: vec![0],
                },
                WalkTallies::default(),
            )],
        );
        assert!(matches!(
            checked::<std::convert::Infallible>(paneled, &asked, session(16)),
            Err(ObtainRefusal::WrongPanel {
                clock: PanelClock::Unwritten,
                shard: 0
            })
        ));
        let every = design(
            3,
            2,
            PanelClock::Every {
                seconds: NonZeroU32::new(30).unwrap(),
            },
        );
        let written = || {
            ShardTables::new(
                vec![0],
                vec![0],
                ShardPanel::Written {
                    rows: vec![0],
                    horizons: vec![0],
                },
                WalkTallies::default().with_panel(PanelTallies::Written {
                    rows: 1,
                    refused: Vec::new(),
                }),
            )
        };
        let second_unwritten =
            SessionTables::new(every.digest(), session(16), vec![written(), shard(1)]);
        assert!(matches!(
            checked::<std::convert::Infallible>(second_unwritten, &every, session(16)),
            Err(ObtainRefusal::WrongPanel {
                clock: PanelClock::Every { .. },
                shard: 1
            })
        ));
        let untallied = ShardTables::new(
            vec![0],
            vec![0],
            ShardPanel::Written {
                rows: vec![0],
                horizons: vec![0],
            },
            WalkTallies::default(),
        );
        let tallies_disagree =
            SessionTables::new(every.digest(), session(16), vec![written(), untallied]);
        assert!(matches!(
            checked::<std::convert::Infallible>(tallies_disagree, &every, session(16)),
            Err(ObtainRefusal::WrongPanel {
                clock: PanelClock::Every { .. },
                shard: 1
            })
        ));
        let both = SessionTables::new(every.digest(), session(16), vec![written(), written()]);
        assert!(checked::<std::convert::Infallible>(both, &every, session(16)).is_ok());
        let empty = SessionTables::new(asked.digest(), session(16), Vec::new());
        assert!(matches!(
            checked::<std::convert::Infallible>(empty, &asked, session(15)),
            Err(ObtainRefusal::WrongShards { asked, built: 0 }) if asked.get() == 1
        ));
    }

    /// Tables stored under a paneled design are read back whole, panel included, without building; a sidecar left under
    /// the key by another design is not trusted, so the tables are rebuilt as a new generation with the mismatch as the
    /// cause; an unpaneled design's tables store no panel object.
    #[tokio::test]
    #[ignore = "writes scratch objects to the bucket AWS_S3_PROFILE_BUCKET_NAME names, which must be a development \
                bucket"]
    async fn live_tables_round_trip_and_an_unvouched_sidecar_is_rebuilt() {
        use std::collections::BTreeSet;
        use std::num::{NonZeroU32, NonZeroUsize};

        use futures_util::FutureExt;

        use crate::common::fold::halt::HaltSpan;
        use crate::common::fold::read::Feature;
        use crate::common::fold::timing::{
            EntryWindow, Horizon, KnownAtSource, PointInTime, ReadDelay,
        };
        use crate::common::laboratory::forward::{ForwardHorizons, HaltRule};
        use crate::common::laboratory::sample::{
            InclusionRate, SampleDesign, SampleSeed, SpikeFloor,
        };
        use crate::common::laboratory::sample_table::{Mismatch, ShardPartition, Unvouched};

        let paneled = |marker: u8| {
            ShardTables::new(
                vec![marker],
                vec![marker],
                ShardPanel::Written {
                    rows: vec![marker, 3],
                    horizons: vec![marker, 4],
                },
                WalkTallies::default().with_panel(PanelTallies::Written {
                    rows: 1,
                    refused: Vec::new(),
                }),
            )
        };

        let name = std::env::var("AWS_S3_PROFILE_BUCKET_NAME").unwrap();
        assert!(
            name.contains("development"),
            "refusing to write test objects into {name}"
        );
        let bucket = Bucket::profile(&aws_config::load_from_env().await).unwrap();
        let run = uuid::Uuid::new_v4().to_string();
        let design = |run: String, panel: PanelClock| {
            TableDesign::new(
                None,
                PointInTime::new(
                    ReadDelay::from_milliseconds(1_000),
                    EntryWindow::new(0, 0),
                    Horizon::Close,
                    KnownAtSource::SipStamp,
                ),
                ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()])),
                SampleDesign::new(
                    SampleSeed::new(3),
                    SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
                    InclusionRate::ALL,
                ),
                panel,
                vec![Feature::QuoteImbalance],
                HaltRule::Conditions {
                    unresumed_pause: HaltSpan::new(chrono::TimeDelta::seconds(60)).unwrap(),
                },
                NonZeroUsize::new(2).unwrap(),
                ShardPartition::AlphabeticalRanges,
                [("live_test_run", run)],
            )
        };
        let every = PanelClock::Every {
            seconds: NonZeroU32::new(30).unwrap(),
        };
        let (asked, other) = (
            design(run.clone(), every),
            design(format!("{run}-other"), every),
        );
        let unpaneled = design(run.clone(), PanelClock::Unwritten);
        let tables = |marker: u8| {
            SessionTables::new(
                asked.digest(),
                session(15),
                vec![paneled(marker), paneled(marker + 1)],
            )
        };
        let unpaneled_key = TableKey::new(unpaneled.digest(), session(15));
        let unpaneled_build = BuildId::new(uuid::Uuid::new_v4());
        let key = TableKey::new(asked.digest(), session(15));
        let foreign = BuildId::new(uuid::Uuid::new_v4());
        let builds = std::sync::Mutex::new(Vec::new());
        let current = async || {
            let encoded = bucket
                .get(&key.object(TableFile::Sidecar))
                .await
                .unwrap()
                .unwrap();
            let sidecar: Sidecar = serde_json::from_slice(&encoded).unwrap();
            builds.lock().unwrap().push(sidecar.build());
        };
        let exercised = std::panic::AssertUnwindSafe(async {
            assert!(matches!(
                fetch(&bucket, &asked, session(15)).await.unwrap(),
                Fetched::Absent
            ));
            let (built, read) = fetch_or_build(&bucket, &asked, session(15), async || {
                Ok::<_, std::convert::Infallible>(tables(1))
            })
            .await
            .unwrap();
            assert_eq!((built, read), (tables(1), TableRead::Built));
            current().await;
            let (stored, read) = fetch_or_build(&bucket, &asked, session(15), async || {
                Err::<SessionTables, _>("a vouched table is never built")
            })
            .await
            .unwrap();
            assert_eq!((stored, read), (tables(1), TableRead::Read));
            let sidecar = Sidecar::new(&other, foreign, &tables(5)).unwrap();
            bucket
                .put(
                    &key.object(TableFile::Sidecar),
                    serde_json::to_vec(&sidecar).unwrap(),
                )
                .await
                .unwrap();
            let (rebuilt, read) = fetch_or_build(&bucket, &asked, session(15), async || {
                Ok::<_, std::convert::Infallible>(tables(3))
            })
            .await
            .unwrap();
            assert_eq!(
                (rebuilt, read),
                (
                    tables(3),
                    TableRead::Rebuilt {
                        cause: Unvouched::Mismatch(Mismatch::Digest {
                            asked: asked.digest(),
                            found: other.digest(),
                        })
                    }
                )
            );
            assert!(matches!(
                fetch(&bucket, &asked, session(15)).await.unwrap(),
                Fetched::Vouched(read) if read == tables(3)
            ));
            current().await;
            let builds = builds.lock().unwrap().clone();
            assert_eq!(builds.len(), 2);
            assert_ne!(builds[0], builds[1]);
            let bare =
                SessionTables::new(unpaneled.digest(), session(15), vec![shard(7), shard(8)]);
            store(&bucket, &unpaneled, unpaneled_build, &bare)
                .await
                .unwrap();
            for shard in 0..2 {
                let build = unpaneled_build;
                for file in [
                    TableFile::Panel { build, shard },
                    TableFile::PanelHorizons { build, shard },
                ] {
                    assert_eq!(bucket.get(&unpaneled_key.object(file)).await.unwrap(), None);
                }
            }
            assert!(matches!(
                fetch(&bucket, &unpaneled, session(15)).await.unwrap(),
                Fetched::Vouched(read) if read == bare
            ));
        })
        .catch_unwind()
        .await;
        bucket
            .delete(&key.object(TableFile::Sidecar))
            .await
            .unwrap();
        bucket
            .delete(&unpaneled_key.object(TableFile::Sidecar))
            .await
            .unwrap();
        let generations = builds
            .into_inner()
            .unwrap()
            .into_iter()
            .map(|build| (&key, build))
            .chain([(&unpaneled_key, unpaneled_build)]);
        for (key, build) in generations {
            for shard in 0..2 {
                for file in [
                    TableFile::Sample { build, shard },
                    TableFile::Horizons { build, shard },
                    TableFile::Panel { build, shard },
                    TableFile::PanelHorizons { build, shard },
                ] {
                    bucket.delete(&key.object(file)).await.unwrap();
                }
            }
        }
        if let Err(panic) = exercised {
            std::panic::resume_unwind(panic);
        }
    }
}
