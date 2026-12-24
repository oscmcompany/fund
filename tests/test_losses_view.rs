//! The `losses` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile bucket
//! is, so its latest record per session, counts and attribution are read rather than stubbed.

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

/// The macros `losses` calls and the view itself, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE MACRO trillionths("),
        statement(&views, "CREATE OR REPLACE VIEW losses AS\n"),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

/// A `loss_attributed` line of `session` at `instant`, its net in trillionths, its four counts, its unread lines and
/// its attribution.
fn attributed(
    instant: &str,
    sequence: u64,
    session: &str,
    net: &str,
    counts: [u64; 4],
    unread: u64,
    attribution: &str,
) -> String {
    let [fallback, capped, uncosted, refused] = counts;
    let payload = format!(
        r#"{{"session":"{session}","net":{net},"counts":{{"couplings_fallback":{fallback},"relaxation_capped":{capped},"fill_uncosted":{uncosted},"refused_inside_floor":{refused}}},"unread":{unread},"attribution":{attribution}}}"#
    );
    format!(
        "SELECT 'fixture' AS run_id, {sequence} AS sequence, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         'loss_attributed' AS event_type, '{payload}' AS payload"
    )
}

/// Each session reads its latest record, its net in dollars and each count, a lost session its causes and a won one
/// none, an unvalued session no net and an unread one its unread lines, and other events are not losses.
#[test]
fn test_each_session_reads_its_latest_loss_attribution() {
    let directory = std::env::temp_dir().join(format!("losses-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let day = |number: u32| {
        let journal = records.join(format!(
            "records/journal/producer=trader/year=2026/month=12/day={number:02}"
        ));
        std::fs::create_dir_all(&journal).unwrap();
        journal
    };
    let lost = r#"{"kind":"lost","causes":["couplings_fallback","fill_uncosted"]}"#;
    let sessions = [
        (
            day(22),
            [
                attributed("2026-12-22 21:00:00", 1, "2026-12-22", r#""-1000000000000""#, [0; 4], 0, r#"{"kind":"nominal"}"#),
                attributed("2026-12-22 21:05:00", 2, "2026-12-22", r#""-2500000000000""#, [3, 0, 1, 0], 0, lost),
                "SELECT 'fixture' AS run_id, 3 AS sequence, TIMESTAMPTZ '2026-12-22 21:06:00+00' AS timestamp, \
                 'abc' AS \"commit\", 'drift_read' AS event_type, '{}' AS payload"
                    .to_string(),
            ]
            .join(" UNION ALL "),
        ),
        (
            day(23),
            attributed("2026-12-23 21:00:00", 1, "2026-12-23", r#""4000000000000""#, [0, 1, 0, 2], 0, r#"{"kind":"won"}"#),
        ),
        (
            day(24),
            attributed("2026-12-24 21:00:00", 1, "2026-12-24", "null", [1, 0, 0, 0], 0, r#"{"kind":"unvalued"}"#),
        ),
        (
            day(25),
            attributed("2026-12-25 21:00:00", 1, "2026-12-25", r#""-3000000000000""#, [0; 4], 2, r#"{"kind":"unread","lines":2}"#),
        ),
    ];
    let mut copies = String::new();
    for (journal, lines) in &sessions {
        copies.push_str(&format!(
            "COPY ({lines}) TO '{}/data.parquet';\n",
            journal.display()
        ));
    }
    let script = format!(
        "SET TimeZone = 'UTC';\n{copies}{}\n\
         SELECT session, net, couplings_fallback, relaxation_capped, fill_uncosted, refused_inside_floor, \
         attribution, coalesce(array_to_string(causes, '|'), 'none'), unread FROM losses ORDER BY session;\n",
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
            "2026-12-22,-2.500000000000,3,0,1,0,lost,couplings_fallback|fill_uncosted,0",
            "2026-12-23,4.000000000000,0,1,0,2,won,none,0",
            "2026-12-24,NULL,1,0,0,0,unvalued,none,0",
            "2026-12-25,-3.000000000000,0,0,0,0,unread,none,2",
        ]
    );
}
