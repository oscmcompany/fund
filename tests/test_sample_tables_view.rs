//! The `sample_tables` view of `views.sql` run by a real `duckdb` over local sidecars serialized from `Sidecar` and
//! placed under `TableObject::path`, verifying multi-shard sums, panel absence vs zero, dynamic refusal maps, raw
//! `tallies`/`design` JSON, column types, and Hive partition pruning.

use std::collections::BTreeSet;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::{NaiveDate, TimeDelta};
use fund::common::fold::halt::HaltSpan;
use fund::common::fold::read::{Feature, Unmeasured};
use fund::common::fold::timing::{EntryWindow, Horizon, KnownAtSource, PointInTime, ReadDelay};
use fund::common::laboratory::forward::{ForwardHorizons, HaltRule};
use fund::common::laboratory::sample::{
    InclusionRate, SampleDesign, SampleSeed, SpikeFloor, Stratum,
};
use fund::common::laboratory::sample_table::{
    BuildId, SessionTables, ShardPartition, ShardTables, Sidecar, TableDesign, TableFile, TableKey,
    WalkTallies,
};
use fund::common::storage::ObjectKey;
use fund::common::time::SessionDate;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// A temporary directory removed when dropped, even if a DuckDB call panics.
struct ScratchDirectory(PathBuf);

impl ScratchDirectory {
    fn new(prefix: &str) -> Self {
        Self(std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4())))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The statement opening on `opening`, through its first line ending in `;`, as `check-views` reads a view.
fn statement(views: &str, opening: &str) -> String {
    let start = views
        .find(opening)
        .unwrap_or_else(|| panic!("views.sql holds {opening}"));
    let mut statement = String::new();
    for line in views[start..].lines() {
        statement.push_str(line);
        statement.push('\n');
        if line.trim_end().ends_with(';') {
            return statement;
        }
    }
    panic!("{opening} never ends a line in `;`")
}

/// The `sample_tables` view pointed at a local directory in place of `profile_bucket`.
fn pointed(profile_bucket: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n",
        profile_bucket.display(),
        statement(&views, "CREATE OR REPLACE VIEW sample_tables AS\n"),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

fn session(day: u32) -> SessionDate {
    SessionDate::from_date(NaiveDate::from_ymd_opt(2025, 12, day).unwrap())
}

fn design(seed: u32, horizons_seconds: &[u32], shards: usize) -> TableDesign {
    let horizons = ForwardHorizons::from_seconds(
        horizons_seconds
            .iter()
            .map(|&seconds| NonZeroU32::new(seconds).unwrap())
            .collect::<BTreeSet<_>>(),
    );
    TableDesign::new(
        None,
        PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(0, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        ),
        horizons,
        SampleDesign::new(
            SampleSeed::new(seed),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        ),
        vec![Feature::QuoteImbalance],
        HaltRule::Conditions {
            unresumed_pause: HaltSpan::new(TimeDelta::seconds(60)).unwrap(),
        },
        NonZeroUsize::new(shards).unwrap(),
        ShardPartition::AlphabeticalRanges,
        [("universe", "top 100".to_string())],
    )
}

fn build(id: u128) -> BuildId {
    BuildId::new(uuid::Uuid::from_u128(id))
}

fn make_sidecar(
    table_design: &TableDesign,
    build_id: BuildId,
    session_date: SessionDate,
    shard_tallies: Vec<WalkTallies>,
) -> Sidecar {
    let shards = shard_tallies
        .into_iter()
        .map(|tallies| ShardTables::new(vec![1], vec![2], tallies))
        .collect();
    let tables = SessionTables::new(table_design.digest(), session_date, shards);
    Sidecar::new(table_design, build_id, &tables).unwrap()
}

fn write_sidecar(
    bucket: &Path,
    table_design: &TableDesign,
    session_date: SessionDate,
    bytes: &[u8],
) {
    let key = TableKey::new(table_design.digest(), session_date);
    let path = bucket.join(key.object(TableFile::Sidecar).path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, bytes).unwrap();
}

fn run_duckdb(bucket: &Path, query: &str) -> String {
    let script = format!("SET TimeZone = 'UTC';\n{}\n{query}\n", pointed(bucket));
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output()
        .expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

/// Pre-panel and `unwritten` sidecars report NULL for every panel column (absence is never zero), a paneled build with
/// zero rows and zero refusals reports literal 0 and an empty map, multi-shard paneled builds sum `panel_rows` and
/// aggregate `panel_refused` dynamically by cause, and partial or non-conforming shard panel tallies report NULL rather
/// than fabricating zero or failing the query.
#[test]
fn test_sample_tables_distinguishes_panel_absence_from_zero_and_aggregates_shards() {
    let directory = ScratchDirectory::new("sample-tables");
    let bucket = directory.path().join("profile");

    // 1. Real pre-panel sidecar serialized directly from `Sidecar::new` (2 shards).
    let pre_panel_design = design(1, &[30, 300], 2);
    let pre_panel_sidecar = make_sidecar(
        &pre_panel_design,
        build(1),
        session(15),
        vec![
            WalkTallies::new(
                10,
                4,
                1,
                [(Stratum::Quiet, 4)],
                [(Feature::QuoteImbalance, Unmeasured::ZeroDenominator, 2)],
            ),
            WalkTallies::new(20, 6, 2, [(Stratum::Spike, 6)], []),
        ],
    );
    write_sidecar(
        &bucket,
        &pre_panel_design,
        session(15),
        &serde_json::to_vec(&pre_panel_sidecar).unwrap(),
    );

    // 2. Sidecar with `"unwritten"` panel shape and default-zero shard tallies.
    let unwritten_design = design(2, &[30], 1);
    let mut unwritten_value = serde_json::to_value(make_sidecar(
        &unwritten_design,
        build(2),
        session(16),
        vec![WalkTallies::new(15, 5, 0, [], [])],
    ))
    .unwrap();
    unwritten_value["design"]["walk"] = serde_json::json!(2);
    unwritten_value["design"]["panel"] = serde_json::json!("unwritten");
    unwritten_value["tallies"][0]["panel_rows"] = serde_json::json!(0);
    unwritten_value["tallies"][0]["panel_refused"] = serde_json::json!([]);
    write_sidecar(
        &bucket,
        &unwritten_design,
        session(16),
        &serde_json::to_vec(&unwritten_value).unwrap(),
    );

    // 3. Paneled build with genuine zero panel rows and zero refusals.
    let zero_panel_design = design(3, &[60], 1);
    let mut zero_panel_value = serde_json::to_value(make_sidecar(
        &zero_panel_design,
        build(3),
        session(17),
        vec![WalkTallies::new(50, 20, 0, [], [])],
    ))
    .unwrap();
    zero_panel_value["design"]["walk"] = serde_json::json!(2);
    zero_panel_value["design"]["panel"] = serde_json::json!({"every": {"seconds": 30}});
    zero_panel_value["tallies"][0]["panel_rows"] = serde_json::json!(0);
    zero_panel_value["tallies"][0]["panel_refused"] = serde_json::json!([]);
    write_sidecar(
        &bucket,
        &zero_panel_design,
        session(17),
        &serde_json::to_vec(&zero_panel_value).unwrap(),
    );

    // 4. Multi-shard paneled build summing `panel_rows` and aggregating overlapping causes dynamically.
    let paneled_design = design(4, &[60, 300], 2);
    let mut paneled_value = serde_json::to_value(make_sidecar(
        &paneled_design,
        build(4),
        session(18),
        vec![
            WalkTallies::new(100, 40, 3, [], []),
            WalkTallies::new(200, 60, 4, [], []),
        ],
    ))
    .unwrap();
    paneled_value["design"]["walk"] = serde_json::json!(2);
    paneled_value["design"]["panel"] = serde_json::json!({"every": {"seconds": 30}});
    paneled_value["tallies"][0]["panel_rows"] = serde_json::json!(100);
    paneled_value["tallies"][0]["panel_refused"] =
        serde_json::json!([["unquoted", 4], ["halted", 2], ["outside_entry_window", 1]]);
    paneled_value["tallies"][1]["panel_rows"] = serde_json::json!(250);
    paneled_value["tallies"][1]["panel_refused"] = serde_json::json!([
        ["unquoted", 6],
        ["silent", 3],
        ["after_last_read", 5],
        ["crossed_quote", 7]
    ]);
    write_sidecar(
        &bucket,
        &paneled_design,
        session(18),
        &serde_json::to_vec(&paneled_value).unwrap(),
    );

    // 5. Multi-shard paneled build where only shard 0 carries panel tallies must read NULL, never a partial sum.
    let partial_tallies_design = design(5, &[60], 2);
    let mut partial_tallies_value = serde_json::to_value(make_sidecar(
        &partial_tallies_design,
        build(5),
        session(19),
        vec![
            WalkTallies::new(12, 3, 0, [], []),
            WalkTallies::new(8, 2, 0, [], []),
        ],
    ))
    .unwrap();
    partial_tallies_value["design"]["walk"] = serde_json::json!(2);
    partial_tallies_value["design"]["panel"] = serde_json::json!({"every": {"seconds": 60}});
    partial_tallies_value["tallies"][0]["panel_rows"] = serde_json::json!(40);
    partial_tallies_value["tallies"][0]["panel_refused"] = serde_json::json!([["unquoted", 4]]);
    write_sidecar(
        &bucket,
        &partial_tallies_design,
        session(19),
        &serde_json::to_vec(&partial_tallies_value).unwrap(),
    );

    // 6. Paneled build with non-conforming panel tally types must read NULL rather than raise a conversion error.
    let non_conforming_design = design(6, &[60], 1);
    let mut non_conforming_value = serde_json::to_value(make_sidecar(
        &non_conforming_design,
        build(6),
        session(20),
        vec![WalkTallies::new(9, 1, 0, [], [])],
    ))
    .unwrap();
    non_conforming_value["design"]["walk"] = serde_json::json!(2);
    non_conforming_value["design"]["panel"] = serde_json::json!({"every": {"seconds": 60}});
    non_conforming_value["tallies"][0]["panel_rows"] = serde_json::json!("unwritten");
    non_conforming_value["tallies"][0]["panel_refused"] = serde_json::json!({});
    write_sidecar(
        &bucket,
        &non_conforming_design,
        session(20),
        &serde_json::to_vec(&non_conforming_value).unwrap(),
    );

    let rows = run_duckdb(
        &bucket,
        "SELECT \
             session, \
             right(build, 1), \
             shards, \
             reads, \
             sample_rows, \
             spanning, \
             coalesce(CAST(panel_clock_seconds AS VARCHAR), 'none'), \
             coalesce(CAST(panel_rows AS VARCHAR), 'none'), \
             coalesce(CAST(panel_refused_total AS VARCHAR), 'none'), \
             coalesce(CAST(panel_refused AS VARCHAR), 'none'), \
             walk_version, \
             CAST(horizons AS VARCHAR), \
             coalesce(tallies ->> '$[0].strata[0][0]', 'none'), \
             design ->> '$.partition' \
         FROM sample_tables \
         ORDER BY session;",
    );
    let types = run_duckdb(
        &bucket,
        "SELECT column_name, column_type FROM (DESCRIBE sample_tables);",
    );

    assert_eq!(
        rows.lines().collect::<Vec<_>>(),
        [
            "2025-12-15,1,2,30,10,3,none,none,none,none,1,\"[30, 300]\",quiet,alphabetical_ranges",
            "2025-12-16,2,1,15,5,0,none,none,none,none,2,[30],none,alphabetical_ranges",
            "2025-12-17,3,1,50,20,0,30,0,0,{},2,[60],none,alphabetical_ranges",
            "2025-12-18,4,2,300,100,7,30,350,28,\"{after_last_read=5, crossed_quote=7, halted=2, outside_entry_window=1, silent=3, unquoted=10}\",2,\"[60, 300]\",none,alphabetical_ranges",
            "2025-12-19,5,2,20,5,0,60,none,none,none,2,[60],none,alphabetical_ranges",
            "2025-12-20,6,1,9,1,0,60,none,none,none,2,[60],none,alphabetical_ranges",
        ]
    );
    assert_eq!(
        types.lines().collect::<Vec<_>>(),
        [
            "digest,VARCHAR",
            "session,DATE",
            "build,VARCHAR",
            "shards,UINTEGER",
            "reads,UBIGINT",
            "sample_rows,UBIGINT",
            "spanning,UBIGINT",
            "panel_clock_seconds,UINTEGER",
            "panel_rows,UBIGINT",
            "panel_refused_total,UBIGINT",
            "panel_refused,\"MAP(VARCHAR, UBIGINT)\"",
            "walk_version,USMALLINT",
            "horizons,UINTEGER[]",
            "tallies,JSON",
            "design,JSON",
        ]
    );
}

/// Filtering `sample_tables` on a `session` range or a `digest` pushes Hive file filters down into `READ_JSON_OBJECTS`,
/// scanning only the matching sidecars rather than every sidecar under `scratch/samples/`.
#[test]
fn test_sample_tables_prunes_files_on_digest_and_session() {
    let directory = ScratchDirectory::new("sample-tables-prune");
    let bucket = directory.path().join("profile");
    let first = design(10, &[30], 1);
    let second = design(11, &[60], 1);
    write_sidecar(
        &bucket,
        &first,
        session(15),
        &serde_json::to_vec(&make_sidecar(
            &first,
            build(10),
            session(15),
            vec![WalkTallies::new(10, 4, 0, [], [])],
        ))
        .unwrap(),
    );
    write_sidecar(
        &bucket,
        &second,
        session(20),
        &serde_json::to_vec(&make_sidecar(
            &second,
            build(11),
            session(20),
            vec![WalkTallies::new(20, 8, 0, [], [])],
        ))
        .unwrap(),
    );

    let session_plan = run_duckdb(
        &bucket,
        "EXPLAIN SELECT * FROM sample_tables WHERE session >= DATE '2025-12-18';",
    );
    let digest_plan = run_duckdb(
        &bucket,
        &format!(
            "EXPLAIN SELECT * FROM sample_tables WHERE digest = '{}';",
            first.digest()
        ),
    );
    let session_rows = run_duckdb(
        &bucket,
        "SELECT digest, session FROM sample_tables WHERE session >= DATE '2025-12-18';",
    );
    let digest_rows = run_duckdb(
        &bucket,
        &format!(
            "SELECT digest, session FROM sample_tables WHERE digest = '{}';",
            first.digest()
        ),
    );

    assert!(
        session_plan.contains("Scanning Files: 1/2"),
        "expected session range filter to prune sidecars:\n{session_plan}"
    );
    assert!(
        digest_plan.contains("Scanning Files: 1/2"),
        "expected digest filter to prune sidecars:\n{digest_plan}"
    );
    assert_eq!(
        session_rows.lines().collect::<Vec<_>>(),
        [format!("{},2025-12-20", second.digest())]
    );
    assert_eq!(
        digest_rows.lines().collect::<Vec<_>>(),
        [format!("{},2025-12-15", first.digest())]
    );
}
