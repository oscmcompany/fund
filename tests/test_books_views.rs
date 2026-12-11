//! The bookkeeping views of `views.sql` (`trades`, `equity`, `capital_flows`, `ledger`) run by a real `duckdb` over a
//! local trader journal laid out as the profile bucket is, so their joins and dedupes are read rather than stubbed.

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

/// The macros the views call and the views themselves, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let mut script = format!("SET VARIABLE profile_bucket = '{}';\n", records.display());
    for opening in [
        "CREATE OR REPLACE MACRO partitions(",
        "CREATE OR REPLACE MACRO sessions(",
        "CREATE OR REPLACE MACRO millionths(",
        "CREATE OR REPLACE MACRO trillionths(",
        "CREATE OR REPLACE VIEW trades AS\n",
        "CREATE OR REPLACE VIEW equity AS\n",
        "CREATE OR REPLACE VIEW capital_flows AS\n",
        "CREATE OR REPLACE VIEW ledger AS\n",
    ] {
        script.push_str(&statement(&views, opening));
    }
    let script = script.replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

/// A trader journal line at `time` on 2027-01-04 UTC from `run` built at `commit`.
fn line(time: &str, run: &str, commit: &str, event_type: &str, payload: &str) -> String {
    format!(
        "SELECT '{run}' AS run_id, TIMESTAMPTZ '2027-01-04 {time}+00' AS timestamp, '{commit}' AS \"commit\", \
         '{event_type}' AS event_type, '{payload}' AS payload"
    )
}

/// Runs `queries` over a journal of `lines`, returning each output line.
fn read(lines: &[String], queries: &str) -> Vec<String> {
    let directory = std::env::temp_dir().join(format!("books-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=trader/year=2027/month=01/day=04");
    std::fs::create_dir_all(&journal).unwrap();
    let script = format!(
        "SET TimeZone = 'UTC';\nCOPY ({}) TO '{journal}/data.parquet';\n{}\n{queries}\n",
        lines.join(" UNION ALL "),
        pointed(&records),
        journal = journal.display(),
    );
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout.lines().map(str::to_string).collect()
}

/// A fill reads its symbol and side from its order's submission and the commit that decided it; a fill a later run
/// journaled again keeps its first record; a fill no run followed carries its own symbol and side and no deciding
/// commit.
#[test]
fn test_trades_hold_each_fill_once_with_the_commit_that_decided_it() {
    let order = r#""client_order_id":"fund:run-a:1""#;
    let lines = [
        line(
            "15:00:00",
            "run-a",
            "decider",
            "order_submitted",
            &format!(r#"{{{order},"symbol":"SPY","side":"sell","shares":2000000}}"#),
        ),
        line(
            "15:00:01",
            "run-a",
            "decider",
            "order_filled",
            &format!(
                r#"{{{order},"fill_id":"fill-1","filled_at":"2027-01-04T15:00:01Z","shares":2000000,"price":10500000}}"#
            ),
        ),
        line(
            "20:00:00",
            "run-b",
            "later",
            "order_filled",
            &format!(
                r#"{{{order},"fill_id":"fill-1","filled_at":"2027-01-04T15:00:01Z","shares":2000000,"price":10500000}}"#
            ),
        ),
        line(
            "20:59:00",
            "run-b",
            "later",
            "fill_uncosted",
            r#"{"fill_id":"fill-2","broker_order_id":"broker-9","symbol":"QQQ","side":"buy","filled_at":"2027-01-04T20:58:00Z","shares":500000,"price":400000000,"cause":"unacknowledged","unread":[]}"#,
        ),
    ];
    assert_eq!(
        read(
            &lines,
            "SELECT fill_id, symbol, side, shares, price, coalesce(decided_commit, 'none'), journaled_commit, run_id \
             FROM trades ORDER BY fill_id;"
        ),
        [
            "fill-1,SPY,sell,2.000000,10.500000,decider,decider,run-a",
            "fill-2,QQQ,buy,0.500000,400.000000,none,later,run-b",
        ]
    );
}

/// Equity reads in dollars, a flow read by two runs is one row with the first read's instant, and the ledger's price
/// per unit is its equity over its units.
#[test]
fn test_the_books_read_in_dollars_once_per_flow_with_the_price_derived() {
    let flows = r#"{"flows":[{"id":"flow-1","kind":"JNLC","date":"2027-01-02","amount":"1050000000000000"}]}"#;
    let lines = [
        line(
            "21:00:00",
            "run-a",
            "abc",
            "equity_observed",
            r#"{"session":"2027-01-04","equity":"1155000000000000"}"#,
        ),
        line("21:00:01", "run-a", "abc", "capital_flows_read", flows),
        line("21:30:01", "run-b", "abc", "capital_flows_read", flows),
        line(
            "21:00:02",
            "run-a",
            "abc",
            "ledger_folded",
            r#"{"inception":"2027-01-04","row":{"session":"2027-01-04","equity":"1155000000000000","net_flow":"0","units":"10500000"},"holdings":{"founder-a":"10500000"}}"#,
        ),
    ];
    assert_eq!(
        read(
            &lines,
            "SELECT session, equity FROM equity;\n\
             SELECT id, kind, date, amount, strftime(first_read_at, '%H:%M') FROM capital_flows;\n\
             SELECT session, inception, units, round(nav_per_unit, 6), holdings ->> '$.\"founder-a\"' FROM ledger;"
        ),
        [
            "2027-01-04,1155.000000000000",
            "flow-1,JNLC,2027-01-02,1050.000000000000,21:00",
            "2027-01-04,2027-01-04,10.500000,110.0,10500000",
        ]
    );
}
