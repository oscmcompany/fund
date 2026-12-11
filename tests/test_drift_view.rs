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

/// A trader journal line at `instant` UTC holding a drift read of `Cash` units, two fills marked and one not.
fn drift(instant: &str, forecast: &str, markout: &str, net: &str, admitted: u64) -> String {
    let payload = format!(
        r#"{{"session":"{}","tally":{{"marked":2,"unmarked":1,"forecast":"{forecast}","priced":"500000000000","markout":"{markout}"}},"net":{net},"admitted":{admitted}}}"#,
        &instant[..10]
    );
    line(instant, "drift_read", &payload)
}

fn line(instant: &str, event_type: &str, payload: &str) -> String {
    format!(
        "SELECT 'fixture' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         '{event_type}' AS event_type, '{payload}' AS payload"
    )
}

/// A session's later drift read stands in for its earlier one; its dollars are its `Cash` units over a trillion, the
/// markout's share of the forecast is the realized share, and a session that forecast or admitted nothing reads no
/// ratio rather than a division by zero.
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
    let second = [
        drift(
            "2026-11-02 20:00:00",
            "9000000000000",
            "1000000000000",
            "null",
            0,
        ),
        drift(
            "2026-11-02 20:05:00",
            "2000000000000",
            "1500000000000",
            r#""3000000000000""#,
            4,
        ),
        line("2026-11-02 21:00:00", "session_closed", "{}"),
    ];
    let third = [drift("2026-11-03 20:00:00", "0", "0", "null", 0)];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, marked, unmarked, forecast, priced, markout, coalesce(CAST(realized AS VARCHAR), 'none'), \
         coalesce(CAST(net AS VARCHAR), 'none'), admitted, coalesce(CAST(net_per_decision AS VARCHAR), 'none') \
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
            "2026-11-02,2,1,2.000000000000,0.500000000000,1.500000000000,0.75,3.000000000000,4,0.75",
            "2026-11-03,2,1,0.000000000000,0.500000000000,0.000000000000,none,none,0,none",
        ]
    );
}
