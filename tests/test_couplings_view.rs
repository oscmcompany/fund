//! The `couplings` view of `views.sql` run by a real `duckdb` over a local trader journal laid out as the profile
//! bucket is, its payloads checked against the records the trader journals before the view reads them.

use std::path::{Path, PathBuf};
use std::process::Command;

use std::collections::BTreeMap;

use chrono::{DateTime, Datelike, NaiveDate, NaiveTime, TimeDelta, Utc, Weekday};
use fund::common::couplings::{
    CouplingsFit, CouplingsFitted, CouplingsReading, FitWindow, LookbackSessions, UniverseSize,
};
use fund::common::covariance::Period;
use fund::common::laboratory::residual::SimpleReturn;
use fund::common::market::Symbol;
use fund::common::market::industry::Industry;
use fund::common::time::SessionDate;
use fund::common::time::SessionRange;
use fund::common::time::calendar::{TradingCalendar, TradingSession};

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

/// A sequence in [-1, 1] mixed by splitmix64, so the fixture's names carry their own noise without a generator.
fn noise(seed: u64, index: u64) -> f64 {
    let mut mixed = (seed << 32 | index).wrapping_add(0x9E37_79B9_7F4A_7C15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^= mixed >> 31;
    (mixed >> 11) as f64 / (1_u64 << 53) as f64 * 2.0 - 1.0
}

/// The window of 120 weekday sessions through the session `closed` closes, on a calendar of weekdays.
fn weekdays_through(closed: DateTime<Utc>) -> FitWindow {
    let through = SessionDate::at(closed);
    let weekday = |date: &NaiveDate| !matches!(date.weekday(), Weekday::Sat | Weekday::Sun);
    let mut dates: Vec<NaiveDate> =
        std::iter::successors(Some(through.date()), NaiveDate::pred_opt)
            .filter(weekday)
            .take(121)
            .collect();
    dates.reverse();
    let today = std::iter::successors(through.date().succ_opt(), NaiveDate::succ_opt)
        .find(weekday)
        .unwrap();
    dates.push(today);
    let sessions: Vec<SessionDate> = dates.into_iter().map(SessionDate::from_date).collect();
    let (open, close) = (
        NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
        NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
    );
    let calendar = TradingCalendar::new(
        sessions
            .iter()
            .map(|session| TradingSession::new(*session, open, close).unwrap())
            .collect(),
        SessionRange::new(sessions[0], *sessions.last().unwrap()).unwrap(),
    )
    .unwrap();
    FitWindow::of(
        &calendar,
        *sessions.last().unwrap(),
        LookbackSessions::try_from(120).unwrap(),
    )
    .unwrap()
}

/// The record of a fit over eight synthetic names moving on the market across forty daily periods, and ZZZ placed in
/// no industry and read against the market alone, finished at 13:00 on 2026-11-02 after 2.4 seconds.
fn priced() -> String {
    let closed: DateTime<Utc> = "2026-10-30T20:00:00Z".parse().unwrap();
    let names = ["NA", "NB", "NC", "ND", "NE", "NF", "NG", "NH", "ZZZ"];
    let periods: Vec<Period> = (0..40_u64)
        .map(|index| {
            let market = 0.01 * noise(1, index);
            let returns = names
                .iter()
                .enumerate()
                .map(|(position, name)| {
                    let own = 0.01 * noise(10 + position as u64, index);
                    (
                        Symbol::new(name).unwrap(),
                        SimpleReturn::new(market + own).unwrap(),
                    )
                })
                .collect();
            let days = i64::try_from(39 - index).unwrap();
            Period::new(
                closed - TimeDelta::days(days),
                SimpleReturn::new(market).unwrap(),
                returns,
            )
        })
        .collect();
    let industries: BTreeMap<Symbol, Industry> = names[..8]
        .iter()
        .map(|name| (Symbol::new(name).unwrap(), Industry::Energy))
        .collect();
    let fit = CouplingsFit::of(
        &periods,
        &industries,
        &Symbol::new("SPY").unwrap(),
        &weekdays_through(closed),
        UniverseSize::try_from(200).unwrap(),
    );
    let record = CouplingsFitted::new(
        "2026-11-02T13:00:00Z".parse().unwrap(),
        TimeDelta::milliseconds(2_400),
        &fit,
    );
    serde_json::to_string(&record).unwrap()
}

/// An earlier fit the same session, refused before the null was read, which the session's latest fit replaces.
const EARLIER: &str = concat!(
    r#"{"known_at":"2026-11-02T12:00:00Z","duration_milliseconds":100,"reading":{"reading":"refused","#,
    r#""size":200,"lookback":120,"cause":{"refusal":"filed_codes_absent"}}}"#,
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

/// A session's latest fit, not an earlier one that day, is read with its model's measured names and periods, its
/// explained share and its null's margin and spread beside its decisions' couplings, counted by kind with the commonest
/// fallback; a session whose fit was refused reads its refusal, and a decision journaled before couplings were is
/// predated.
#[test]
fn test_each_session_reads_its_fit_and_its_decisions_couplings() {
    let priced_fit = priced();
    assert!(priced_fit.contains(r#""reading":"priced""#), "{priced_fit}");
    for payload in [priced_fit.as_str(), EARLIER, REFUSED] {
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
    let priced = concat!(
        r#"{"couplings":"priced","names":["AAA"],"index_sharpe":150,"equity":"20000000000000000","#,
        r#""horizon":120,"net":{"bound":"9000000000000000"}}"#
    );
    let unread = r#"{"couplings":"fallback","cause":{"refusal":"index_unread"}}"#;
    let second = [
        record("2026-11-02 12:00:00", "couplings_fitted", EARLIER),
        record("2026-11-02 13:00:00", "couplings_fitted", &priced_fit),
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
         coalesce(CAST(periods AS VARCHAR), 'none'), coalesce(CAST(round(explained, 6) AS VARCHAR), 'none'), \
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
            "2026-11-02,priced,2400,9,40,0.351556,27.06,6473623,none,4,1,0,1,2,index_unread",
            "2026-11-03,refused,900,none,none,none,-0.5,none,uncleared,1,0,1,0,0,none",
        ]
    );
}
