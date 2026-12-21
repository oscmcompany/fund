//! The `net_exposure` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile
//! bucket is, its exposures checked against the records the trader journals before the view reads them.

use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::{NaiveDate, TimeDelta};
use fund::common::book::{Book, Cash, ValuationRefusal};
use fund::common::couplings::{CouplingsReading, NetExposure};
use fund::common::journal::SessionOpened;
use fund::common::market::{Price, Symbol};
use fund::common::problem::{Objective, Venue, formulate};
use fund::common::risk::{DecideLatency, DecisionTrigger, Limits, NameLosses, TargetDecided};
use fund::common::solver::{Solution, Solver};
use fund::common::strategy::Target;
use fund::common::time::SessionDate;
use fund::common::time::calendar::SessionPhase;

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

/// The macros `net_exposure` calls and the view itself, reading `records` in place of the profile bucket.
fn pointed(records: &Path) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, "CREATE OR REPLACE MACRO trillionths("),
        statement(&views, "CREATE OR REPLACE VIEW net_exposure AS\n"),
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

/// A decision as the trader journals it at `bar` under `couplings`, solved when `solution` is; the view reads only its
/// instant, its couplings and a solution's exposure.
fn decided(
    bar: &str,
    couplings: CouplingsReading,
    solution: Result<Solution, ValuationRefusal>,
) -> TargetDecided {
    TargetDecided::new(
        bar.parse().unwrap(),
        DecisionTrigger::Bar,
        DecideLatency::new(1_200, None),
        None,
        Target::default(),
        Vec::new(),
        Solver::Clip,
        solution,
    )
    .with_couplings(couplings)
}

fn refused(bar: &str, couplings: CouplingsReading) -> String {
    let refusal = ValuationRefusal::Unpriced {
        symbol: Symbol::new("SPY").unwrap(),
    };
    serde_json::to_string(&decided(bar, couplings, Err(refusal))).unwrap()
}

/// The same decision solved by the clip arm, holding `exposure`, which is checked to be one the trader writes, or
/// predating exposures when `None`.
fn solved(bar: &str, couplings: CouplingsReading, exposure: Option<&str>) -> String {
    let limits = Limits::new(
        dollars(10_000),
        dollars(10_000),
        dollars(1_000),
        dollars(1_000),
        TimeDelta::minutes(15),
    )
    .unwrap();
    let price = |_: &Symbol| Some(Price::from_ticks(500_000_000).unwrap());
    let problem = formulate(
        &limits,
        SessionPhase::Open {
            until_close: TimeDelta::hours(2),
        },
        dollars(10_000),
        &Book::funded(dollars(10_000)),
        Ok(&NameLosses::default()),
        price,
        Objective::Nearest(Target::default()),
        &Venue::Unrestricted,
    )
    .unwrap();
    let record = decided(bar, couplings, Ok(Solver::Clip.solve(&problem)));
    let record = match exposure {
        Some(exposure) => {
            let read: NetExposure = serde_json::from_str(exposure).unwrap();
            assert_eq!(serde_json::to_string(&read).unwrap(), exposure);
            record.with_net_exposure(read)
        }
        None => record,
    };
    serde_json::to_string(&record).unwrap()
}

fn dollars(count: i128) -> Cash {
    Cash::from_units(count * 1_000_000_000_000)
}

/// A read decision's exposures come out in dollars and as fractions of its run's opening equity, with each side's
/// uncovered worth and names apart from its unquoted names, zero when it covered every name, an unpriced one by its
/// kind alone, and a refused one or one journaled before exposures has no row.
#[test]
fn test_each_decision_reads_its_net_exposure() {
    let read = concat!(
        r#"{"exposure":"read","ground":{"net":"1000000000000000","#,
        r#""uncovered":{"NC":{"uncovered":"not_finite","worth":"50000000000000","loading":"NaN"}}},"#,
        r#""licensed":{"net":"500000000000000","uncovered":{"NB":{"uncovered":"unquoted"},"#,
        r#""QQQX":{"uncovered":"unloaded","worth":"-300000000000000","cause":{"unseen":{"symbol":"QQQX"}}}}}}"#,
    );
    let covered =
        r#"{"exposure":"read","ground":{"net":"-2000000000000000"},"licensed":{"net":"0"}}"#;
    let unquoted = concat!(
        r#"{"exposure":"read","ground":{"net":"0"},"#,
        r#""licensed":{"net":"0","uncovered":{"NB":{"uncovered":"unquoted"}}}}"#,
    );
    let opened = serde_json::to_string(&SessionOpened::new(
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, 2).unwrap()),
        &Book::reported(dollars(20_000), []),
        dollars(20_000),
    ))
    .unwrap();
    let directory = std::env::temp_dir().join(format!("net-exposure-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=trader/year=2026/month=11/day=02");
    std::fs::create_dir_all(&journal).unwrap();
    let declared = || CouplingsReading::Declared;
    let decisions = [
        record("2026-11-02 14:00:00", "session_opened", &opened),
        record(
            "2026-11-02 15:00:00",
            "target_decided",
            &solved("2026-11-02T15:00:00Z", declared(), Some(read)),
        ),
        record(
            "2026-11-02 15:01:00",
            "target_decided",
            &solved(
                "2026-11-02T15:01:00Z",
                declared(),
                Some(r#"{"exposure":"unpriced"}"#),
            ),
        ),
        record(
            "2026-11-02 15:02:00",
            "target_decided",
            &refused("2026-11-02T15:02:00Z", declared()),
        ),
        record(
            "2026-11-02 15:03:00",
            "target_decided",
            &solved("2026-11-02T15:03:00Z", declared(), None),
        ),
        record(
            "2026-11-02 15:04:00",
            "target_decided",
            &solved("2026-11-02T15:04:00Z", declared(), Some(covered)),
        ),
        record(
            "2026-11-02 15:05:00",
            "target_decided",
            &solved("2026-11-02T15:05:00Z", declared(), Some(unquoted)),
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
         coalesce(CAST(ground_unquoted_names AS VARCHAR), 'none'), \
         coalesce(CAST(round(licensed_dollars, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(round(licensed_fraction, 4) AS VARCHAR), 'none'), \
         coalesce(CAST(round(licensed_uncovered_dollars, 2) AS VARCHAR), 'none'), \
         coalesce(CAST(licensed_uncovered_names AS VARCHAR), 'none'), \
         coalesce(CAST(licensed_unquoted_names AS VARCHAR), 'none') \
         FROM net_exposure ORDER BY decided_at;\n",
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
            "2026-11-02,2026-11-02 15:00:00+00,declared,read,1000.00,0.05,50.00,1,0,500.00,0.025,-300.00,1,1",
            "2026-11-02,2026-11-02 15:01:00+00,declared,unpriced,none,none,none,none,none,none,none,none,none,none",
            "2026-11-02,2026-11-02 15:04:00+00,declared,read,-2000.00,-0.1,0.00,0,0,0.00,0.0,0.00,0,0",
            "2026-11-02,2026-11-02 15:05:00+00,declared,read,0.00,0.0,0.00,0,0,0.00,0.0,0.00,0,1",
        ]
    );
}
