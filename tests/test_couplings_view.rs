//! The `couplings` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile
//! bucket is, its payloads checked against the records the trader journals before the view reads them.

use std::path::{Path, PathBuf};
use std::process::Command;

use fund::common::couplings::{CouplingsFitted, CouplingsReading};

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

/// The macros `couplings` calls and the view itself, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE VIEW couplings AS\n"),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

fn record(instant: &str, event_type: &str, payload: &str) -> String {
    format!(
        "SELECT 'fixture' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         '{event_type}' AS event_type, '{payload}' AS payload"
    )
}

const PRICED: &str = concat!(
    r#"{"known_at":"2026-11-02T13:00:00Z","duration_milliseconds":2400,"reading":{"reading":"priced","#,
    r#""size":200,"lookback":120,"names":198,"unmeasured":{"ZZZ":"no_industry"},"periods":120,"#,
    r#""covariance_known_at":"2026-10-30T20:00:00Z","explained":0.31,"#,
    r#""clearance":{"cleared":{"margin":0.12,"error":0.02}},"market_variance_error":7071068,"#,
    r#""covariance":{"symbols":["AAA"],"entries":[100]}}}"#,
);

const REFUSED: &str = concat!(
    r#"{"known_at":"2026-11-03T13:00:00Z","duration_milliseconds":900,"reading":{"reading":"refused","#,
    r#""size":200,"lookback":120,"cause":{"refusal":"uncleared","#,
    r#""clearance":{"uncleared":{"margin":-0.01,"error":0.02,"reached":40}}}}}"#,
);

/// A decision's payload carrying only its couplings, the field the view reads.
fn decided(couplings: Option<&str>) -> String {
    match couplings {
        Some(couplings) => {
            let reading: CouplingsReading = serde_json::from_str(couplings).unwrap();
            assert_eq!(serde_json::to_string(&reading).unwrap(), couplings);
            format!(r#"{{"couplings":{couplings}}}"#)
        }
        None => "{}".to_string(),
    }
}

/// A session's latest fit is read with its null's margin and spread beside its decisions' couplings, counted by kind
/// with the commonest fallback; a session whose fit was refused reads its refusal, and a decision journaled before
/// couplings were is predated.
#[test]
fn test_each_session_reads_its_fit_and_its_decisions_couplings() {
    for payload in [PRICED, REFUSED] {
        let fitted: CouplingsFitted = serde_json::from_str(payload).unwrap();
        assert_eq!(serde_json::to_string(&fitted).unwrap(), payload);
    }
    let directory = std::env::temp_dir().join(format!("couplings-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let day = |number: u32| {
        let journal = records.join(format!(
            "records/journal/producer=trader/year=2026/month=11/day={number:02}"
        ));
        std::fs::create_dir_all(&journal).unwrap();
        journal
    };
    let priced = r#"{"couplings":"priced","names":["AAA"],"index_sharpe":150,"equity":"20000000000000000","net":null}"#;
    let unread = r#"{"couplings":"fallback","cause":{"refusal":"index_unread"}}"#;
    let second = [
        record("2026-11-02 13:00:00", "couplings_fitted", PRICED),
        record(
            "2026-11-02 15:00:00",
            "target_decided",
            &decided(Some(priced)),
        ),
        record(
            "2026-11-02 15:01:00",
            "target_decided",
            &decided(Some(unread)),
        ),
        record(
            "2026-11-02 15:02:00",
            "target_decided",
            &decided(Some(unread)),
        ),
        record("2026-11-02 15:03:00", "target_decided", &decided(None)),
    ];
    let third = [
        record("2026-11-03 13:00:00", "couplings_fitted", REFUSED),
        record(
            "2026-11-03 15:00:00",
            "target_decided",
            &decided(Some(r#"{"couplings":"declared"}"#)),
        ),
    ];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, fit, fit_milliseconds, coalesce(CAST(names AS VARCHAR), 'none'), \
         coalesce(CAST(round(null_margin / null_spread, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(market_variance_error AS VARCHAR), 'none'), coalesce(fit_refusal, 'none'), \
         decisions, predated, declared, priced, fallback, coalesce(commonest_fallback, 'none') \
         FROM couplings ORDER BY session;\n",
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
            "2026-11-02,priced,2400,198,6.0,7071068,none,4,1,0,1,2,index_unread",
            "2026-11-03,refused,900,none,-0.5,none,uncleared,1,0,1,0,0,none",
        ]
    );
}
