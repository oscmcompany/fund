//! The `drift` and `drift_followed` views of `views.sql` run by a real `duckdb` over local trader journals laid out as
//! the profile bucket is, verifying session identity across post-midnight closes, `(timestamp, sequence, run_id)`
//! tie-breaking, exact dollars, unmarked counts, and boot block-error readings against Rust's own `DriftFollower`.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::{DateTime, NaiveDate, Utc};
use fund::common::book::Book;
use fund::common::decision::CalibrationSlope;
use fund::common::drift::{
    DriftFollowed, DriftFollower, DriftKey, DriftRatio, DriftRead, DriftUnkeyed, MultipleModels,
    Priced, drift,
};
use fund::common::journal::{Observation, Record, RunId, read, read_one};
use fund::common::learning::registry::{ModelKey, ModelName};
use fund::common::market::quote_bars::{Spread, StandingQuote};
use fund::common::market::state::LastQuote;
use fund::common::market::{Price, Shares, Symbol};
use fund::common::order::{
    AdmittedEntry, ClientOrderId, DecisionQuote, EntrySpread, FillId, Marked, MarkoutHorizon,
    MarkoutRead, OrderFilled, OrderRequest, OrderSubmitted, Pricing,
};
use fund::common::playbook::PlaybookRead;
use fund::common::strategy::{Holding, Target, orders};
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

fn line(run_id: &str, sequence: u64, instant: &str, event_type: &str, payload: &str) -> String {
    let escaped = payload.replace('\'', "''");
    format!(
        "SELECT '{run_id}' AS run_id, CAST({sequence} AS UBIGINT) AS sequence, \
         TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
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

fn forecast_playbook_toml(name: &str, version: u32, horizon: u32, slope: f64) -> String {
    let digest = "a".repeat(64);
    format!(
        r#"roll_off_minutes = 5

[[entries]]
from = "09:30"
until = "16:00"
strategy = {{ kind = "forecast", model = "{name}", scorer = "ridge", calibration_slope = {slope}, horizon_seconds = {horizon}, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }}
note = "view test"

[cost]
name = "spread_deciles"
version = 1
sha256 = "{digest}"

[[models]]
name = "{name}"
version = {version}
manifest_sha256 = "{digest}"
"#
    )
}

/// Builds a real `DriftRead` from `drift(...)` with one marked buy fill of 10 shares at $50.00 under `edge` and
/// `markout` per share (in price ticks / millionths).
fn session_drift_read(
    session: SessionDate,
    model_name: &str,
    version: u32,
    edge_per_share: i64,
    markout_per_share: i64,
) -> DriftRead {
    let run_id = RunId::new(uuid::Uuid::from_u128(1));
    let at: DateTime<Utc> = "2026-10-06T14:00:00Z".parse().unwrap();
    let quote = |bid: i64, ask: i64| {
        let size = Shares::whole(100).unwrap();
        let standing = StandingQuote::new(
            at,
            Price::from_ticks(bid).unwrap(),
            Price::from_ticks(ask).unwrap(),
            size,
            size,
        )
        .unwrap();
        DecisionQuote::Quoted(LastQuote::of_standing(&standing))
    };
    let touch = quote(50_000_000, 50_020_000);
    let target = Target::new(BTreeMap::from([(
        Symbol::new("AAA").unwrap(),
        Holding::Long(Shares::whole(10).unwrap()),
    )]));
    let order = orders(&Book::default(), &target).remove(0);
    let pricing = Pricing::of(&order, touch).unwrap();
    let request = OrderRequest::priced(order, ClientOrderId::new(run_id, 0), pricing);
    let priced: Priced = serde_json::from_value(
        serde_json::json!({"edge": edge_per_share, "point": 5_000, "floor": 2_000}),
    )
    .unwrap();
    let fill = OrderFilled::new(
        ClientOrderId::new(run_id, 0),
        FillId::new(format!("fill-{session}")),
        at,
        Shares::whole(10).unwrap(),
        Price::from_ticks(50_000_000).unwrap(),
    );
    let horizon = Marked::Read {
        quote: quote(
            50_000_000 + markout_per_share - 5_000,
            50_000_000 + markout_per_share + 5_000,
        ),
    };
    let observations = [
        Observation::PlaybookRead(PlaybookRead::new(forecast_playbook_toml(
            model_name, version, 900, 0.5,
        ))),
        Observation::OrderSubmitted(OrderSubmitted::of(
            &request,
            touch,
            EntrySpread::Admitted(AdmittedEntry::new(Spread::from_ticks(20_000), priced)),
        )),
        Observation::OrderFilled(fill.clone()),
        Observation::MarkoutRead(MarkoutRead::new(
            &fill,
            MarkoutHorizon::from_seconds(900),
            horizon,
        )),
    ];
    let text = observations
        .into_iter()
        .enumerate()
        .map(|(index, observation)| {
            Record::new(
                run_id,
                NonZeroU64::new(index as u64 + 1).unwrap(),
                at,
                None,
                observation,
            )
            .encode()
        })
        .collect::<Vec<_>>()
        .join("\n");
    drift(session, &read(&text))
}

fn drift_read_payload(read: &DriftRead) -> String {
    serde_json::to_value(Observation::DriftRead(read.clone())).unwrap()["payload"].to_string()
}

/// Each session's latest `drift_read` is keyed by `payload.session` (so a post-midnight close filed under `day = D+1`
/// still reads under `D` without being overwritten by `D+1`), breaks equal-timestamp ties by `sequence DESC,
/// run_id DESC`, exposes all five unmarked causes and specification fields, and leaves `realized` NULL when
/// `edge <= 0`.
#[test]
fn test_drift_view_keys_by_payload_session_breaks_ties_and_preserves_unmarked_causes() {
    let directory = std::env::temp_dir().join(format!("drift-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let day = |number: u32| {
        let journal = records.join(format!(
            "records/journal/producer=trader/year=2026/month=11/day={number:02}"
        ));
        std::fs::create_dir_all(&journal).unwrap();
        journal
    };
    let session =
        |number: u32| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, number).unwrap());
    let payloads = payloads();
    assert_eq!(payloads.len(), 4, "{payloads:?}");

    // Day 1: a predated `drift_read` (no model).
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

    // Day 5: post-midnight close for 2026-11-05 filed inside day=06 partition alongside 2026-11-06's own close.
    let day_five_read = drift_read_payload(&session_drift_read(
        session(5),
        "short_ridge",
        1,
        20_000,
        30_000,
    ));
    let day_six_read = drift_read_payload(&session_drift_read(
        session(6),
        "short_ridge",
        1,
        20_000,
        10_000,
    ));

    // Day 7: equal-timestamp tie-breaking by `sequence DESC`, then `run_id DESC`.
    let day_seven_low_sequence = drift_read_payload(&session_drift_read(
        session(7),
        "short_ridge",
        1,
        20_000,
        10_000,
    ));
    let day_seven_low_run = drift_read_payload(&session_drift_read(
        session(7),
        "short_ridge",
        1,
        20_000,
        20_000,
    ));
    let day_seven_winner = drift_read_payload(&session_drift_read(
        session(7),
        "short_ridge",
        1,
        20_000,
        40_000,
    ));

    // Day 8: negative total edge -> `realized` must be NULL (never -0.0 or negative-edge ratio).
    let day_eight_negative_edge = drift_read_payload(&session_drift_read(
        session(8),
        "short_ridge",
        1,
        -20_000,
        -40_000,
    ));

    // Day 9: two runs with different models filling -> `unkeyed_reason = 'multiple_models'`.
    let day_nine_multi = {
        let first_run = RunId::new(uuid::Uuid::from_u128(1));
        let second_run = RunId::new(uuid::Uuid::from_u128(2));
        let at: DateTime<Utc> = "2026-11-09T14:00:00Z".parse().unwrap();
        let size = Shares::whole(100).unwrap();
        let standing = StandingQuote::new(
            at,
            Price::from_ticks(50_000_000).unwrap(),
            Price::from_ticks(50_020_000).unwrap(),
            size,
            size,
        )
        .unwrap();
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&standing));
        let priced: Priced = serde_json::from_value(
            serde_json::json!({"edge": 20_000, "point": 5_000, "floor": 2_000}),
        )
        .unwrap();
        let submit = |run_id: RunId, raw: &str| {
            let target = Target::new(BTreeMap::from([(
                Symbol::new(raw).unwrap(),
                Holding::Long(Shares::whole(10).unwrap()),
            )]));
            let order = orders(&Book::default(), &target).remove(0);
            let pricing = Pricing::of(&order, touch).unwrap();
            let request = OrderRequest::priced(order, ClientOrderId::new(run_id, 0), pricing);
            Observation::OrderSubmitted(OrderSubmitted::of(
                &request,
                touch,
                EntrySpread::Admitted(AdmittedEntry::new(Spread::from_ticks(20_000), priced)),
            ))
        };
        let first_fill = OrderFilled::new(
            ClientOrderId::new(first_run, 0),
            FillId::new("m1".to_string()),
            at,
            Shares::whole(10).unwrap(),
            Price::from_ticks(50_000_000).unwrap(),
        );
        let second_fill = OrderFilled::new(
            ClientOrderId::new(second_run, 0),
            FillId::new("m2".to_string()),
            at,
            Shares::whole(10).unwrap(),
            Price::from_ticks(50_000_000).unwrap(),
        );
        let records_text = [
            (
                first_run,
                Observation::PlaybookRead(PlaybookRead::new(forecast_playbook_toml(
                    "short_ridge",
                    1,
                    900,
                    0.5,
                ))),
            ),
            (first_run, submit(first_run, "AAA")),
            (first_run, Observation::OrderFilled(first_fill)),
            (
                second_run,
                Observation::PlaybookRead(PlaybookRead::new(forecast_playbook_toml(
                    "short_ridge",
                    2,
                    900,
                    0.5,
                ))),
            ),
            (second_run, submit(second_run, "BBB")),
            (second_run, Observation::OrderFilled(second_fill)),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (run_id, observation))| {
            Record::new(
                run_id,
                NonZeroU64::new(index as u64 + 1).unwrap(),
                at,
                None,
                observation,
            )
            .encode()
        })
        .collect::<Vec<_>>()
        .join("\n");
        drift_read_payload(&drift(session(9), &read(&records_text)))
    };

    let day_entries: [(u32, Vec<String>); 8] = [
        (
            1,
            vec![line(
                "00000000-0000-0000-0000-000000000001",
                1,
                "2026-11-01 20:00:00",
                "drift_read",
                &predated,
            )],
        ),
        (
            2,
            vec![
                line(
                    "00000000-0000-0000-0000-000000000001",
                    1,
                    "2026-11-02 20:00:00",
                    "drift_read",
                    &payloads[0],
                ),
                line(
                    "00000000-0000-0000-0000-000000000001",
                    2,
                    "2026-11-02 20:05:00",
                    "drift_read",
                    &payloads[1],
                ),
                line(
                    "00000000-0000-0000-0000-000000000001",
                    3,
                    "2026-11-02 21:00:00",
                    "session_closed",
                    "{}",
                ),
            ],
        ),
        (
            3,
            vec![line(
                "00000000-0000-0000-0000-000000000001",
                1,
                "2026-11-03 20:00:00",
                "drift_read",
                &payloads[2],
            )],
        ),
        (
            4,
            vec![line(
                "00000000-0000-0000-0000-000000000001",
                1,
                "2026-11-04 20:00:00",
                "drift_read",
                &payloads[3],
            )],
        ),
        // Partition day=06 holds BOTH day 5's post-midnight close AND day 6's close.
        (
            6,
            vec![
                line(
                    "00000000-0000-0000-0000-000000000001",
                    1,
                    "2026-11-06 05:05:00",
                    "drift_read",
                    &day_five_read,
                ),
                line(
                    "00000000-0000-0000-0000-000000000002",
                    1,
                    "2026-11-06 21:05:00",
                    "drift_read",
                    &day_six_read,
                ),
            ],
        ),
        // Day 7: identical timestamps; sequence 2 beats sequence 1, and run_id ...0002 beats ...0001 at sequence 2.
        (
            7,
            vec![
                line(
                    "00000000-0000-0000-0000-000000000009",
                    1,
                    "2026-11-07 20:00:00",
                    "drift_read",
                    &day_seven_low_sequence,
                ),
                line(
                    "00000000-0000-0000-0000-000000000001",
                    2,
                    "2026-11-07 20:00:00",
                    "drift_read",
                    &day_seven_low_run,
                ),
                line(
                    "00000000-0000-0000-0000-000000000002",
                    2,
                    "2026-11-07 20:00:00",
                    "drift_read",
                    &day_seven_winner,
                ),
            ],
        ),
        (
            8,
            vec![line(
                "00000000-0000-0000-0000-000000000001",
                1,
                "2026-11-08 20:00:00",
                "drift_read",
                &day_eight_negative_edge,
            )],
        ),
        (
            9,
            vec![line(
                "00000000-0000-0000-0000-000000000001",
                1,
                "2026-11-09 20:00:00",
                "drift_read",
                &day_nine_multi,
            )],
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
         coalesce(CAST(model_version AS VARCHAR), 'none'), \
         coalesce(CAST(horizon_seconds AS VARCHAR), 'none'), \
         coalesce(CAST(calibration_slope AS VARCHAR), 'none'), \
         coalesce(unkeyed_reason, 'none'), \
         marked, missed, ended, unquoted, unrealized, unjournaled, \
         edge, priced, markout, \
         coalesce(CAST(round(realized, 6) AS VARCHAR), 'none'), \
         coalesce(CAST(net AS VARCHAR), 'none'), coalesce(CAST(admitted AS VARCHAR), 'none'), \
         coalesce(CAST(resumed_at AS VARCHAR), 'none'), \
         coalesce(CAST(net_per_decision AS VARCHAR), 'none'), unread \
         FROM drift ORDER BY session;\n",
        pointed(&records),
    );
    let stdout = run_duckdb(&script);
    std::fs::remove_dir_all(&directory).unwrap();
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "2026-11-01,none,none,none,none,none,none,3,0,0,0,0,0,1.000000000000,0.200000000000,0.600000000000,0.6,none,none,none,none,0",
            "2026-11-02,keyed,short_ridge,1,900,0.5,none,1,1,1,1,0,1,2.000000000000,0.500000000000,1.500000000000,0.75,3.000000000000,4,none,0.75,1",
            "2026-11-03,unkeyed,none,none,none,none,unforecast,0,0,0,0,0,0,0.000000000000,0.000000000000,0.000000000000,none,-1.000000000000,none,2026-10-06 15:00:00+00,none,0",
            "2026-11-04,keyed,short_ridge,1,900,0.5,none,3,0,0,0,0,0,1.000000000000,0.200000000000,0.600000000000,0.6,none,none,none,none,0",
            "2026-11-05,keyed,short_ridge,1,900,0.5,none,1,0,0,0,0,0,0.200000000000,0.050000000000,0.300000000000,1.5,none,none,none,none,0",
            "2026-11-06,keyed,short_ridge,1,900,0.5,none,1,0,0,0,0,0,0.200000000000,0.050000000000,0.100000000000,0.5,none,none,none,none,0",
            "2026-11-07,keyed,short_ridge,1,900,0.5,none,1,0,0,0,0,0,0.200000000000,0.050000000000,0.400000000000,2.0,none,none,none,none,0",
            "2026-11-08,keyed,short_ridge,1,900,0.5,none,1,0,0,0,0,0,-0.200000000000,0.050000000000,-0.400000000000,none,none,none,none,none,0",
            "2026-11-09,unkeyed,none,none,none,none,multiple_models,0,0,0,0,0,2,0.000000000000,0.000000000000,0.000000000000,none,none,none,none,none,0",
        ]
    );
}

/// The `drift_followed` view reads every boot outcome from real `Observation::DriftFollowed` payloads (Under, Over,
/// Inside across 20 active sessions, TooFewBlocks with sessions > 1 and unread > 0, empty journal, all unkeyed causes,
/// shipped/local listing refusals, journal unread, and budget exhausted), filters out non-`drift_followed` rows, and
/// keys by `payload.session`.
#[test]
fn test_drift_followed_view_reads_each_boot_outcome() {
    let directory = std::env::temp_dir().join(format!("drift-followed-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=trader/year=2026/month=11/day=05");
    std::fs::create_dir_all(&journal).unwrap();

    let trading_day = |index: i64| {
        let weeks = index / 5;
        let weekday = index % 5;
        let start = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
        SessionDate::from_date(start + chrono::TimeDelta::days(weeks * 7 + weekday))
    };
    let key = DriftKey::new(
        ModelKey::new(ModelName::new("short_ridge").unwrap(), NonZeroU32::MIN),
        NonZeroU32::new(900).unwrap(),
        CalibrationSlope::new(0.5).unwrap(),
    );
    let other_key = DriftKey::new(
        ModelKey::new(ModelName::new("long_ridge").unwrap(), NonZeroU32::MIN),
        NonZeroU32::new(900).unwrap(),
        CalibrationSlope::new(0.5).unwrap(),
    );
    let run_id = RunId::new(uuid::Uuid::from_u128(1));
    let fold_twenty = |today: SessionDate, low_markout: i64, high_markout: i64| -> DriftFollowed {
        let mut follower = DriftFollower::new(today, key.clone());
        let mut batch = Vec::new();
        for index in 0..20 {
            let markout = if index % 2 == 0 {
                low_markout
            } else {
                high_markout
            };
            let read = session_drift_read(trading_day(index), "short_ridge", 1, 100_000, markout);
            let encoded = Record::new(
                run_id,
                NonZeroU64::new(index as u64 + 1).unwrap(),
                "2026-02-01T20:05:00Z".parse().unwrap(),
                None,
                Observation::DriftRead(read),
            )
            .encode();
            batch.push(read_one(index as usize + 1, &encoded));
        }
        follower.read_lines(&batch);
        follower.finish(0)
    };

    let today = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, 5).unwrap());
    let prior_session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, 4).unwrap());

    let followed_under = fold_twenty(today, 50_000, 70_000);
    let followed_over = fold_twenty(today, 130_000, 150_000);
    let followed_inside = fold_twenty(today, 60_000, 120_000);
    // Verify Rust's own `DriftRatio` agrees with the literal expectations pinned below.
    let DriftRatio::Read(under_reading) = followed_under.reading().ratio().unwrap() else {
        panic!("expected Read for 20-session Under");
    };
    assert!(
        (under_reading.standard_error() - 0.022_941_573_387).abs() < 1e-11,
        "{}",
        under_reading.standard_error()
    );
    assert!(
        (under_reading.half_width() - 0.048_017_264_952).abs() < 1e-8,
        "{}",
        under_reading.half_width()
    );

    // Two matching sessions + 1 skipped other-model session + 1 torn line + unscanned_sessions = 4 -> TooFewBlocks.
    let followed_too_few = {
        let mut follower = DriftFollower::new(today, key.clone());
        let batch = [
            read_one(
                1,
                &Record::new(
                    run_id,
                    NonZeroU64::new(1).unwrap(),
                    "2026-01-06T20:05:00Z".parse().unwrap(),
                    None,
                    Observation::DriftRead(session_drift_read(
                        trading_day(0),
                        "short_ridge",
                        1,
                        100_000,
                        80_000,
                    )),
                )
                .encode(),
            ),
            read_one(
                2,
                &Record::new(
                    run_id,
                    NonZeroU64::new(2).unwrap(),
                    "2026-01-07T20:05:00Z".parse().unwrap(),
                    None,
                    Observation::DriftRead(session_drift_read(
                        trading_day(1),
                        "short_ridge",
                        1,
                        100_000,
                        90_000,
                    )),
                )
                .encode(),
            ),
            read_one(
                3,
                &Record::new(
                    run_id,
                    NonZeroU64::new(3).unwrap(),
                    "2026-01-08T20:05:00Z".parse().unwrap(),
                    None,
                    Observation::DriftRead(session_drift_read(
                        trading_day(2),
                        "long_ridge",
                        1,
                        100_000,
                        90_000,
                    )),
                )
                .encode(),
            ),
            read_one(4, "torn"),
        ];
        follower.read_lines(&batch);
        follower.finish(4)
    };
    let followed_empty = DriftFollower::new(today, key.clone()).finish(0);
    let unkeyed_unforecast = DriftFollowed::unkeyed(today, DriftUnkeyed::Unforecast);
    let unkeyed_multiple = DriftFollowed::unkeyed(
        today,
        DriftUnkeyed::MultipleModels {
            models: MultipleModels::new(BTreeSet::from([key.clone(), other_key])).unwrap(),
        },
    );
    let shipped_unlisted =
        DriftFollowed::shipped_journals_unlisted(today, key.clone(), "throttled".to_string());
    let local_unlisted =
        DriftFollowed::local_journals_unlisted(today, key.clone(), "permission denied".to_string());
    let journal_unread = DriftFollowed::journal_unread(
        today,
        key.clone(),
        prior_session,
        "listed but gone".to_string(),
    );
    // Stamp budget_exhausted with `prior_session` inside day=05 partition to verify `payload.session` extraction.
    let budget_exhausted = DriftFollowed::budget_exhausted(prior_session, key, 15, 120, 10_000);

    let payload_of = |followed: DriftFollowed| {
        serde_json::to_value(Observation::DriftFollowed(Box::new(followed))).unwrap()["payload"]
            .to_string()
    };
    let rows = [
        line(
            "r1",
            1,
            "2026-11-05 13:30:00",
            "drift_followed",
            &payload_of(followed_under),
        ),
        line(
            "r1",
            2,
            "2026-11-05 13:30:10",
            "drift_followed",
            &payload_of(followed_over),
        ),
        line(
            "r1",
            3,
            "2026-11-05 13:30:20",
            "drift_followed",
            &payload_of(followed_inside),
        ),
        line(
            "r1",
            4,
            "2026-11-05 13:30:30",
            "drift_followed",
            &payload_of(followed_too_few),
        ),
        line(
            "r1",
            5,
            "2026-11-05 13:30:40",
            "drift_followed",
            &payload_of(followed_empty),
        ),
        line(
            "r1",
            6,
            "2026-11-05 13:31:00",
            "drift_followed",
            &payload_of(unkeyed_unforecast),
        ),
        line(
            "r1",
            7,
            "2026-11-05 13:31:10",
            "drift_followed",
            &payload_of(unkeyed_multiple),
        ),
        line(
            "r1",
            8,
            "2026-11-05 13:31:20",
            "drift_followed",
            &payload_of(shipped_unlisted),
        ),
        line(
            "r1",
            9,
            "2026-11-05 13:31:30",
            "drift_followed",
            &payload_of(local_unlisted),
        ),
        line(
            "r1",
            10,
            "2026-11-05 13:31:40",
            "drift_followed",
            &payload_of(journal_unread),
        ),
        line(
            "r1",
            11,
            "2026-11-05 13:31:50",
            "drift_followed",
            &payload_of(budget_exhausted),
        ),
        // Non-drift_followed row must be filtered out by WHERE event_type = 'drift_followed'.
        line("r1", 12, "2026-11-05 13:32:00", "session_closed", "{}"),
    ];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{}/data.parquet';\n\
         {}\n\
         SELECT session, reading, coalesce(model_name, 'none'), \
         coalesce(CAST(model_version AS VARCHAR), 'none'), \
         coalesce(CAST(horizon_seconds AS VARCHAR), 'none'), \
         coalesce(CAST(calibration_slope AS VARCHAR), 'none'), \
         coalesce(CAST(sessions AS VARCHAR), 'none'), \
         coalesce(CAST(active_sessions AS VARCHAR), 'none'), \
         coalesce(CAST(unscanned_sessions AS VARCHAR), 'none'), \
         coalesce(CAST(marked AS VARCHAR), 'none'), \
         coalesce(CAST(edge AS VARCHAR), 'none'), \
         coalesce(CAST(priced AS VARCHAR), 'none'), \
         coalesce(CAST(markout AS VARCHAR), 'none'), \
         coalesce(CAST(round(realized, 6) AS VARCHAR), 'none'), \
         coalesce(CAST(round(standard_error, 9) AS VARCHAR), 'none'), \
         coalesce(CAST(round(half_width, 9) AS VARCHAR), 'none'), \
         coalesce(grouping, 'none'), \
         coalesce(CAST(blocks AS VARCHAR), 'none'), \
         coalesce(CAST(degrees_of_freedom AS VARCHAR), 'none'), \
         coalesce(verdict, 'none'), \
         coalesce(verdict_cause, 'none'), \
         coalesce(unkeyed_reason, 'none'), \
         coalesce(refusal_reason, 'none'), \
         coalesce(CAST(unread_session AS VARCHAR), 'none'), \
         coalesce(CAST(read_sessions AS VARCHAR), 'none'), \
         coalesce(CAST(candidate_sessions AS VARCHAR), 'none'), \
         coalesce(CAST(budget_milliseconds AS VARCHAR), 'none'), \
         coalesce(CAST(skipped AS VARCHAR), 'none'), \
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
            "2026-11-05,followed,short_ridge,1,900,0.5,20,20,0,20,20.000000000000,1.000000000000,12.000000000000,0.6,0.022941573,0.048017265,name_session,20,19.0,under,none,none,none,none,none,none,none,{},0",
            "2026-11-05,followed,short_ridge,1,900,0.5,20,20,0,20,20.000000000000,1.000000000000,28.000000000000,1.4,0.022941573,0.048017265,name_session,20,19.0,over,none,none,none,none,none,none,none,{},0",
            "2026-11-05,followed,short_ridge,1,900,0.5,20,20,0,20,20.000000000000,1.000000000000,18.000000000000,0.9,0.06882472,0.144051795,name_session,20,19.0,inside,none,none,none,none,none,none,none,{},0",
            "2026-11-05,followed,short_ridge,1,900,0.5,2,2,4,2,2.000000000000,0.100000000000,1.700000000000,none,none,none,none,none,none,unread,too_few_blocks,none,none,none,none,none,none,\"{\"\"other_model\"\":1}\",1",
            "2026-11-05,followed,short_ridge,1,900,0.5,0,0,0,0,0.000000000000,0.000000000000,0.000000000000,none,none,none,none,none,none,unread,too_few_blocks,none,none,none,none,none,none,{},0",
            "2026-11-05,unkeyed,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,unforecast,none,none,none,none,none,none,none",
            "2026-11-05,unkeyed,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,multiple_models,none,none,none,none,none,none,none",
            "2026-11-05,shipped_journals_unlisted,short_ridge,1,900,0.5,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,throttled,none,none,none,none,none,none",
            "2026-11-05,local_journals_unlisted,short_ridge,1,900,0.5,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,permission denied,none,none,none,none,none,none",
            "2026-11-05,journal_unread,short_ridge,1,900,0.5,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,listed but gone,2026-11-04,none,none,none,none,none",
            "2026-11-04,budget_exhausted,short_ridge,1,900,0.5,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,none,15,120,10000,none,none",
        ]
    );
}
