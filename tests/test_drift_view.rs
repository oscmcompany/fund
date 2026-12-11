//! The `drift` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile bucket
//! is, so its dollars, its ratios and its choice of a session's last read are read rather than stubbed.

use std::path::{Path, PathBuf};
use std::process::Command;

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

/// The macros `drift` calls and the view itself, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE MACRO trillionths("),
        statement(&views, "CREATE OR REPLACE VIEW drift AS\n"),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

/// The drift reads the trader journals, as `drift`'s own unit test pins them from `Observation::DriftRead`.
fn payloads() -> Vec<String> {
    let fixture = std::fs::read_to_string(root().join("tests/fixtures/drift_reads.json")).unwrap();
    let reads: Vec<serde_json::Value> = serde_json::from_str(&fixture).unwrap();
    reads.iter().map(serde_json::Value::to_string).collect()
}

fn line(instant: &str, event_type: &str, payload: &str) -> String {
    format!(
        "SELECT 'fixture' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         '{event_type}' AS event_type, '{payload}' AS payload"
    )
}

/// A session's later drift read stands in for its earlier one; its dollars are its `Cash` units over a trillion, the
/// markout's share of the edge is the realized share, its unmarked fills and unread lines are read by cause, and a
/// session whose resumed run left the admitted count unread reads no net per decision but where the run resumed.
#[test]
fn test_each_session_reads_its_last_drift_in_dollars() {
    let directory = std::env::temp_dir().join(format!("drift-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let day = |number: u32| {
        let journal = records.join(format!(
            "records/journal/producer=trader/year=2026/month=11/day={number:02}"
        ));
        std::fs::create_dir_all(&journal).unwrap();
        journal
    };
    let payloads = payloads();
    assert_eq!(payloads.len(), 3, "{payloads:?}");
    let second = [
        line("2026-11-02 20:00:00", "drift_read", &payloads[0]),
        line("2026-11-02 20:05:00", "drift_read", &payloads[1]),
        line("2026-11-02 21:00:00", "session_closed", "{}"),
    ];
    let third = [line("2026-11-03 20:00:00", "drift_read", &payloads[2])];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, marked, missed, ended, unquoted, unrealized, unjournaled, edge, priced, markout, \
         coalesce(CAST(realized AS VARCHAR), 'none'), coalesce(CAST(net AS VARCHAR), 'none'), \
         coalesce(CAST(admitted AS VARCHAR), 'none'), coalesce(CAST(resumed_at AS VARCHAR), 'none'), \
         coalesce(CAST(net_per_decision AS VARCHAR), 'none'), unread \
         FROM drift ORDER BY session;\n",
        second.join(" UNION ALL "),
        day(2).display(),
        third.join(" UNION ALL "),
        day(3).display(),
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
            "2026-11-02,1,0,0,0,0,1,2.000000000000,0.500000000000,1.500000000000,0.75,3.000000000000,4,none,0.75,1",
            "2026-11-03,0,0,0,0,0,0,0.000000000000,0.000000000000,0.000000000000,none,-1.000000000000,none,2026-10-06 15:00:00+00,none,0",
        ]
    );
}
