//! The `net_beta` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile bucket
//! is, its exposures checked against the records the trader journals before the view reads them.

use std::path::{Path, PathBuf};
use std::process::Command;

use fund::common::couplings::NetExposure;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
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

/// The macros `net_beta` calls and the view itself, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE MACRO trillionths("),
        statement(&views, "CREATE OR REPLACE VIEW net_beta AS\n"),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

fn record(instant: &str, payload: &str) -> String {
    format!(
        "SELECT 'fixture' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         'target_decided' AS event_type, '{payload}' AS payload"
    )
}

/// A decision's payload carrying its instant, couplings and, when journaled, its net exposure, the fields the view
/// reads; the exposure is checked to be one the trader writes.
fn decided(bar: &str, couplings: &str, exposure: Option<&str>) -> String {
    match exposure {
        Some(exposure) => {
            let read: NetExposure = serde_json::from_str(exposure).unwrap();
            assert_eq!(serde_json::to_string(&read).unwrap(), exposure);
            format!(
                r#"{{"bar":"{bar}","couplings":{{"couplings":"{couplings}"}},"net_exposure":{exposure}}}"#
            )
        }
        None => format!(r#"{{"bar":"{bar}","couplings":{{"couplings":"{couplings}"}}}}"#),
    }
}

/// A read decision's exposures come out in dollars and as fractions of its equity with its licensed target's uncovered
/// worth and names, zero when it covered every name, an unpriced or unsolved one by its kind alone, and one journaled
/// before exposures has no row.
#[test]
fn test_each_decision_reads_its_net_exposure() {
    let read = concat!(
        r#"{"exposure":"read","equity":"20000000000000000","ground":{"net":"1000000000000000","#,
        r#""uncovered":{"NC":{"uncovered":"unfinite","worth":"50000000000000"}}},"#,
        r#""licensed":{"net":"500000000000000","uncovered":{"NB":{"uncovered":"unquoted"},"#,
        r#""QQQX":{"uncovered":"unloaded","worth":"-300000000000000","cause":{"unseen":{"symbol":"QQQX"}}}}}}"#,
    );
    let covered = concat!(
        r#"{"exposure":"read","equity":"20000000000000000","ground":{"net":"-2000000000000000"},"#,
        r#""licensed":{"net":"0"}}"#,
    );
    let directory = std::env::temp_dir().join(format!("net-beta-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=trader/year=2026/month=11/day=02");
    std::fs::create_dir_all(&journal).unwrap();
    let decisions = [
        record(
            "2026-11-02 15:00:00",
            &decided("2026-11-02T15:00:00Z", "priced", Some(read)),
        ),
        record(
            "2026-11-02 15:01:00",
            &decided(
                "2026-11-02T15:01:00Z",
                "declared",
                Some(r#"{"exposure":"unpriced"}"#),
            ),
        ),
        record(
            "2026-11-02 15:02:00",
            &decided(
                "2026-11-02T15:02:00Z",
                "priced",
                Some(r#"{"exposure":"unsolved"}"#),
            ),
        ),
        record(
            "2026-11-02 15:03:00",
            &decided("2026-11-02T15:03:00Z", "priced", None),
        ),
        record(
            "2026-11-02 15:04:00",
            &decided("2026-11-02T15:04:00Z", "priced", Some(covered)),
        ),
    ];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, decided_at, couplings, exposure, \
         coalesce(CAST(round(ground_dollars, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(round(ground_fraction, 4) AS VARCHAR), 'none'), \
         coalesce(CAST(round(ground_uncovered_dollars, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(ground_uncovered_names AS VARCHAR), 'none'), \
         coalesce(CAST(round(licensed_dollars, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(round(licensed_fraction, 4) AS VARCHAR), 'none'), \
         coalesce(CAST(round(licensed_uncovered_dollars, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(licensed_uncovered_names AS VARCHAR), 'none') \
         FROM net_beta ORDER BY decided_at;\n",
        decisions.join(" UNION ALL "),
        journal.display(),
        pointed(&records),
    );
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "2026-11-02,2026-11-02 15:00:00+00,priced,read,1000.00,0.05,50.00,1,500.00,0.025,-300.00,2",
            "2026-11-02,2026-11-02 15:01:00+00,declared,unpriced,none,none,none,none,none,none,none,none",
            "2026-11-02,2026-11-02 15:02:00+00,priced,unsolved,none,none,none,none,none,none,none,none",
            "2026-11-02,2026-11-02 15:04:00+00,priced,read,-2000.00,-0.1,0.00,0,0.00,0.0,0.00,0",
        ]
    );
}
