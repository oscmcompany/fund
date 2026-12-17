//! The `relaxations` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile
//! bucket is, so its counts and its capped share are read rather than stubbed.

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

/// The macros `relaxations` calls and the view itself, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE VIEW relaxations AS\n"),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

fn line(instant: &str, event_type: &str, relaxation: Option<&str>) -> String {
    let payload = match relaxation {
        Some(relaxation) => format!(r#"{{"solution":{{"relaxation":{relaxation}}}}}"#),
        None => r#"{"solution":{}}"#.to_string(),
    };
    record(instant, event_type, &payload)
}

fn record(instant: &str, event_type: &str, payload: &str) -> String {
    format!(
        "SELECT 'fixture' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         '{event_type}' AS event_type, '{payload}' AS payload"
    )
}

/// A session's solves are counted by how each relaxation ended, the capped share taken over the relaxed ones alone and
/// the most sweeps over the converged; a session with no relaxed solve reads no share, and neither other events nor a
/// refused decision are solves.
#[test]
fn test_each_session_reads_its_capped_share() {
    let directory = std::env::temp_dir().join(format!("relaxations-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let day = |number: u32| {
        let journal = records.join(format!(
            "records/journal/producer=trader/year=2026/month=11/day={number:02}"
        ));
        std::fs::create_dir_all(&journal).unwrap();
        journal
    };
    let second = [
        line(
            "2026-11-02 15:00:00",
            "target_decided",
            Some(r#""skipped""#),
        ),
        line(
            "2026-11-02 15:01:00",
            "target_decided",
            Some(r#"{"converged":{"sweeps":17}}"#),
        ),
        line(
            "2026-11-02 15:02:00",
            "target_decided",
            Some(r#"{"converged":{"sweeps":92}}"#),
        ),
        line(
            "2026-11-02 15:03:00",
            "target_decided",
            Some(r#"{"capped":{"sweeps":256}}"#),
        ),
        line("2026-11-02 15:04:00", "target_decided", None),
        record(
            "2026-11-02 15:05:00",
            "target_decided",
            // A refused decision's whole payload, copied from the one `journal.rs` round-trips.
            concat!(
                r#"{"bar":"2026-10-07T14:05:01Z","trigger":{"kind":"read","symbol":"SPY","quote":12,"#,
                r#""touch":{"unquoted":{"cause":"none_folded"}}},"#,
                r#""latency":{"step_microseconds":2500,"read_lag_microseconds":40000},"stretch":null,"#,
                r#""wanted":{"SPY":5000000},"solver":"clip","refused":{"unpriced":{"symbol":"SPY"}}}"#,
            ),
        ),
        line("2026-11-02 21:00:00", "session_closed", None),
    ];
    let third = [line(
        "2026-11-03 15:00:00",
        "target_decided",
        Some(r#""skipped""#),
    )];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, solves, predated, skipped, converged, capped, \
         coalesce(CAST(round(capped_share, 4) AS VARCHAR), 'none'), \
         coalesce(CAST(most_sweeps AS VARCHAR), 'none') \
         FROM relaxations ORDER BY session;\n",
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
            "2026-11-02,5,1,1,2,1,0.3333,92",
            "2026-11-03,1,0,1,0,0,none,none",
        ]
    );
}
