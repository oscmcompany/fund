//! The `drift` and `drift_followed` views of `views.sql` run by a real `duckdb` over local trader journals laid out as
//! the profile bucket is, verifying dollars, ratios, delta-method standard errors, verdicts against one, predated
//! records, and boot readings against Rust's own `DriftTally::ratio`.

use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::NaiveDate;
use fund::common::drift::{
    DriftFollowed, DriftRatio, DriftRead, DriftUnkeyed, DriftUnread, IntervalWidth, follow_drift,
};
use fund::common::journal::{Observation, Record, RunId, read_one};
use fund::common::learning::registry::{ModelKey, ModelName};
use fund::common::time::SessionDate;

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

/// The macros and both drift views, pointed at `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE MACRO trillionths("),
        statement(&views, "CREATE OR REPLACE VIEW drift AS\n"),
        statement(&views, "CREATE OR REPLACE VIEW drift_followed AS\n"),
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
    let escaped = payload.replace('\'', "''");
    format!(
        "SELECT 'fixture' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         '{event_type}' AS event_type, '{escaped}' AS payload"
    )
}

fn run_duckdb(script: &str) -> String {
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", script])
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

/// A session's later drift read stands in for its earlier one; dollars, realized ratio, delta-method standard error,
/// verdict, and unread cause (predated, too_few_fills, zero_edge, no_variance, overflowed) match Rust's own
/// `DriftTally::ratio`.
#[test]
fn test_each_session_reads_its_last_drift_with_error_and_verdict() {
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
    assert_eq!(payloads.len(), 4, "{payloads:?}");

    // Day 1: a predated `drift_read` (no model, no moments).
    let predated = serde_json::json!({
        "session": "2026-11-01",
        "tally": {
            "marked": 3,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "1000000000000",
            "priced": "200000000000",
            "markout": "600000000000"
        },
        "valued": null,
        "unread": 0
    })
    .to_string();
    // Day 5: over (ratio 1.4, standard error sqrt(0.0252)).
    let over = serde_json::json!({
        "session": "2026-11-05",
        "model": {"kind": "keyed", "key": {"name": "short_ridge", "version": 1}},
        "tally": {
            "marked": 3,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "1000000000000",
            "priced": "200000000000",
            "markout": "1400000000000",
            "moments": {
                "state": "exact",
                "markout_squared": "700000000000000000000000",
                "edge_squared": "380000000000000000000000",
                "markout_edge": "510000000000000000000000"
            }
        },
        "valued": null,
        "unread": 0
    })
    .to_string();
    // Day 6: inside (ratio 0.9, standard error sqrt(0.0252) -> [0.5825, 1.2175] contains 1).
    // Fills (in 1e11): (E, M) = (2, 1.6), (3, 1.9), (5, 5.5) -> E=10, M=9, d=(-0.2, -0.8, 1.0), sum d^2 = 1.68.
    let inside = serde_json::json!({
        "session": "2026-11-06",
        "model": {"kind": "keyed", "key": {"name": "short_ridge", "version": 1}},
        "tally": {
            "marked": 3,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "1000000000000",
            "priced": "200000000000",
            "markout": "900000000000",
            "moments": {
                "state": "exact",
                "markout_squared": "364200000000000000000000",
                "edge_squared": "380000000000000000000000",
                "markout_edge": "364000000000000000000000"
            }
        },
        "valued": null,
        "unread": 0
    })
    .to_string();
    // Day 7: identical ratios (1/7 across two fills) -> no_variance.
    let identical = serde_json::json!({
        "session": "2026-11-07",
        "model": {"kind": "keyed", "key": {"name": "short_ridge", "version": 1}},
        "tally": {
            "marked": 2,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "2100000000000",
            "priced": "100000000000",
            "markout": "300000000000",
            "moments": {
                "state": "exact",
                "markout_squared": "50000000000000000000000",
                "edge_squared": "2450000000000000000000000",
                "markout_edge": "350000000000000000000000"
            }
        },
        "valued": null,
        "unread": 0
    })
    .to_string();
    // Day 8: overflowed moments -> overflowed.
    let overflowed = serde_json::json!({
        "session": "2026-11-08",
        "model": {"kind": "keyed", "key": {"name": "short_ridge", "version": 1}},
        "tally": {
            "marked": 2,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "1000000000000",
            "priced": "100000000000",
            "markout": "500000000000",
            "moments": {"state": "overflowed"}
        },
        "valued": null,
        "unread": 0
    })
    .to_string();
    // Day 9: two marked fills whose edges sum to zero -> zero_edge.
    let zero_edge = serde_json::json!({
        "session": "2026-11-09",
        "model": {"kind": "keyed", "key": {"name": "short_ridge", "version": 1}},
        "tally": {
            "marked": 2,
            "unmarked": {"missed": 0, "ended": 0, "unquoted": 0, "unrealized": 0, "unjournaled": 0},
            "edge": "0",
            "priced": "100000000000",
            "markout": "150000000000",
            "moments": {
                "state": "exact",
                "markout_squared": "12500000000000000000000",
                "edge_squared": "80000000000000000000000",
                "markout_edge": "10000000000000000000000"
            }
        },
        "valued": null,
        "unread": 0
    })
    .to_string();

    // Verify every single day's Rust `DriftTally::ratio` agrees with the expectations below.
    let check_rust = |raw: &str| -> DriftRatio {
        serde_json::from_str::<DriftRead>(raw)
            .unwrap()
            .tally()
            .ratio(IntervalWidth::DEFAULT)
    };
    assert_eq!(
        check_rust(&predated),
        DriftRatio::Unread {
            cause: DriftUnread::Predated,
            marked: 3,
        }
    );
    assert_eq!(
        check_rust(&payloads[1]),
        DriftRatio::Unread {
            cause: DriftUnread::TooFewFills,
            marked: 1,
        }
    );
    assert_eq!(
        check_rust(&payloads[2]),
        DriftRatio::Unread {
            cause: DriftUnread::TooFewFills,
            marked: 0,
        }
    );
    assert!(matches!(
        check_rust(&payloads[3]),
        DriftRatio::Under {
            ratio,
            standard_error,
            marked: 3,
        } if (ratio - 0.6).abs() < 1e-12 && (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12
    ));
    assert!(matches!(
        check_rust(&over),
        DriftRatio::Over {
            ratio,
            standard_error,
            marked: 3,
        } if (ratio - 1.4).abs() < 1e-12 && (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12
    ));
    assert!(matches!(
        check_rust(&inside),
        DriftRatio::Inside {
            ratio,
            standard_error,
            marked: 3,
        } if (ratio - 0.9).abs() < 1e-12 && (standard_error - 0.158_745_078_663_875_44).abs() < 1e-12
    ));
    assert_eq!(
        check_rust(&identical),
        DriftRatio::Unread {
            cause: DriftUnread::NoVariance,
            marked: 2,
        }
    );
    assert_eq!(
        check_rust(&overflowed),
        DriftRatio::Unread {
            cause: DriftUnread::Overflowed,
            marked: 2,
        }
    );
    assert_eq!(
        check_rust(&zero_edge),
        DriftRatio::Unread {
            cause: DriftUnread::ZeroEdge,
            marked: 2,
        }
    );

    let day_entries: [(u32, Vec<String>); 9] = [
        (
            1,
            vec![line("2026-11-01 20:00:00", "drift_read", &predated)],
        ),
        (
            2,
            vec![
                line("2026-11-02 20:00:00", "drift_read", &payloads[0]),
                line("2026-11-02 20:05:00", "drift_read", &payloads[1]),
                line("2026-11-02 21:00:00", "session_closed", "{}"),
            ],
        ),
        (
            3,
            vec![line("2026-11-03 20:00:00", "drift_read", &payloads[2])],
        ),
        (
            4,
            vec![line("2026-11-04 20:00:00", "drift_read", &payloads[3])],
        ),
        (5, vec![line("2026-11-05 20:00:00", "drift_read", &over)]),
        (6, vec![line("2026-11-06 20:00:00", "drift_read", &inside)]),
        (
            7,
            vec![line("2026-11-07 20:00:00", "drift_read", &identical)],
        ),
        (
            8,
            vec![line("2026-11-08 20:00:00", "drift_read", &overflowed)],
        ),
        (
            9,
            vec![line("2026-11-09 20:00:00", "drift_read", &zero_edge)],
        ),
    ];
    let mut copies = String::new();
    for (number, rows) in day_entries {
        copies.push_str(&format!(
            "COPY ({}) TO '{}/data.parquet';\n",
            rows.join(" UNION ALL "),
            day(number).display()
        ));
    }
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         {copies}\
         {}\n\
         SELECT session, coalesce(model_kind, 'none'), coalesce(model_name, 'none'), \
         coalesce(CAST(model_version AS VARCHAR), 'none'), marked, unjournaled, edge, priced, markout, \
         coalesce(CAST(round(realized, 6) AS VARCHAR), 'none'), \
         coalesce(CAST(round(standard_error, 9) AS VARCHAR), 'none'), \
         verdict, coalesce(verdict_cause, 'none'), \
         coalesce(CAST(net AS VARCHAR), 'none'), coalesce(CAST(admitted AS VARCHAR), 'none'), \
         coalesce(CAST(resumed_at AS VARCHAR), 'none'), coalesce(CAST(net_per_decision AS VARCHAR), 'none'), unread \
         FROM drift ORDER BY session;\n",
        pointed(&records),
    );
    let stdout = run_duckdb(&script);
    std::fs::remove_dir_all(&directory).unwrap();
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "2026-11-01,none,none,none,3,0,1.000000000000,0.200000000000,0.600000000000,0.6,none,unread,predated,none,none,none,none,0",
            "2026-11-02,keyed,short_ridge,1,1,1,2.000000000000,0.500000000000,1.500000000000,0.75,none,unread,too_few_fills,3.000000000000,4,none,0.75,1",
            "2026-11-03,unforecast,none,none,0,0,0.000000000000,0.000000000000,0.000000000000,none,none,unread,too_few_fills,-1.000000000000,none,2026-10-06 15:00:00+00,none,0",
            "2026-11-04,keyed,short_ridge,1,3,0,1.000000000000,0.200000000000,0.600000000000,0.6,0.158745079,under,none,none,none,none,none,0",
            "2026-11-05,keyed,short_ridge,1,3,0,1.000000000000,0.200000000000,1.400000000000,1.4,0.158745079,over,none,none,none,none,none,0",
            "2026-11-06,keyed,short_ridge,1,3,0,1.000000000000,0.200000000000,0.900000000000,0.9,0.158745079,inside,none,none,none,none,none,0",
            "2026-11-07,keyed,short_ridge,1,2,0,2.100000000000,0.100000000000,0.300000000000,0.142857,none,unread,no_variance,none,none,none,none,0",
            "2026-11-08,keyed,short_ridge,1,2,0,1.000000000000,0.100000000000,0.500000000000,0.5,none,unread,overflowed,none,none,none,none,0",
            "2026-11-09,keyed,short_ridge,1,2,0,0.000000000000,0.100000000000,0.150000000000,none,none,unread,zero_edge,none,none,none,none,0",
        ]
    );
}

/// The `drift_followed` view exposes each run's boot reading across followed, unkeyed, unlisted, and unread outcomes,
/// built from real `Observation::DriftFollowed` payloads.
#[test]
fn test_drift_followed_view_reads_each_boot_outcome() {
    let directory = std::env::temp_dir().join(format!("drift-followed-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=trader/year=2026/month=11/day=05");
    std::fs::create_dir_all(&journal).unwrap();

    let session =
        |day: u32| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, day).unwrap());
    let key = ModelKey::new(ModelName::new("short_ridge").unwrap(), NonZeroU32::MIN);
    let fixtures = payloads();
    let run_id = RunId::new(uuid::Uuid::from_u128(1));
    let drift_record = |sequence: u64, instant: &str, raw: &str| {
        let parsed: DriftRead = serde_json::from_str(raw).unwrap();
        let encoded = Record::new(
            run_id,
            std::num::NonZeroU64::new(sequence).unwrap(),
            instant.parse().unwrap(),
            None,
            Observation::DriftRead(parsed),
        )
        .encode();
        read_one(sequence as usize, &encoded)
    };
    let prior_lines = vec![
        drift_record(1, "2026-11-03T20:00:00Z", &fixtures[2]),
        drift_record(2, "2026-11-04T20:00:00Z", &fixtures[3]),
    ];
    let followed = follow_drift(
        session(5),
        key.clone(),
        IntervalWidth::DEFAULT,
        [prior_lines.as_slice()],
    );
    let followed_unread = follow_drift(session(5), key.clone(), IntervalWidth::DEFAULT, []);
    let unkeyed = DriftFollowed::unkeyed(session(5), DriftUnkeyed::Unforecast);
    let other_key = ModelKey::new(ModelName::new("long_ridge").unwrap(), NonZeroU32::MIN);
    let multiple = DriftFollowed::unkeyed(
        session(5),
        DriftUnkeyed::Multiple {
            models: BTreeSet::from([key.clone(), other_key]),
        },
    );
    let unlisted =
        DriftFollowed::sessions_unlisted(session(5), key.clone(), "throttled".to_string());
    let unread =
        DriftFollowed::journal_unread(session(5), key, session(4), "listed but gone".to_string());

    let payload_of = |followed: DriftFollowed| {
        serde_json::to_value(Observation::DriftFollowed(Box::new(followed))).unwrap()["payload"]
            .to_string()
    };
    let rows = [
        line(
            "2026-11-05 13:30:00",
            "drift_followed",
            &payload_of(followed),
        ),
        line(
            "2026-11-05 13:30:30",
            "drift_followed",
            &payload_of(followed_unread),
        ),
        line(
            "2026-11-05 13:31:00",
            "drift_followed",
            &payload_of(unkeyed),
        ),
        line(
            "2026-11-05 13:31:30",
            "drift_followed",
            &payload_of(multiple),
        ),
        line(
            "2026-11-05 13:32:00",
            "drift_followed",
            &payload_of(unlisted),
        ),
        line("2026-11-05 13:33:00", "drift_followed", &payload_of(unread)),
    ];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, reading, coalesce(model_name, 'none'), \
         coalesce(CAST(model_version AS VARCHAR), 'none'), \
         coalesce(CAST(sessions AS VARCHAR), 'none'), \
         coalesce(CAST(marked AS VARCHAR), 'none'), \
         coalesce(CAST(round(ratio, 6) AS VARCHAR), 'none'), \
         coalesce(CAST(round(standard_error, 9) AS VARCHAR), 'none'), \
         coalesce(CAST(width AS VARCHAR), 'none'), \
         coalesce(verdict, 'none'), coalesce(cause, 'none'), \
         coalesce(CAST(unread_session AS VARCHAR), 'none'), \
         coalesce(CAST(skipped ->> '$.unforecast' AS VARCHAR), 'none'), \
         coalesce(CAST(unread AS VARCHAR), 'none') \
         FROM drift_followed ORDER BY timestamp;\n",
        rows.join(" UNION ALL "),
        journal.display(),
        pointed(&records),
    );
    let stdout = run_duckdb(&script);
    std::fs::remove_dir_all(&directory).unwrap();
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "2026-11-05,followed,short_ridge,1,1,3,0.6,0.158745079,2.0,under,none,none,1,0",
            "2026-11-05,followed,short_ridge,1,0,0,none,none,2.0,unread,too_few_fills,none,none,0",
            "2026-11-05,unkeyed,none,none,none,none,none,none,none,none,unforecast,none,none,none",
            "2026-11-05,unkeyed,none,none,none,none,none,none,none,none,multiple,none,none,none",
            "2026-11-05,sessions_unlisted,short_ridge,1,none,none,none,none,none,none,throttled,none,none,none",
            "2026-11-05,journal_unread,short_ridge,1,none,none,none,none,none,none,listed but gone,2026-11-04,none,none",
        ]
    );
}
