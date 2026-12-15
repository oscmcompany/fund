//! The bookkeeping views of `views.sql` (`trades`, `equity`, `capital_flows`, `ledger`) run by a real `duckdb` over a
//! trader journal of real records, encoded and exported to parquet as the host ships it, so a change to a record's
//! wire shape reaches the views it feeds.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::Command;

use chrono::{NaiveDate, NaiveTime};
use fund::common::book::{Book, Cash, Fill, Side};
use fund::common::capital::{
    Attribution, CapitalFlow, CapitalFlowsRead, EquityObserved, FlowId, FlowKind, Ledger,
    LedgerFolded, fold,
};
use fund::common::journal::{Commit, Observation, ReadLine, Record, RunId, read_one};
use fund::common::market::{DollarVolume, Price, Shares, Symbol};
use fund::common::order::{
    Acknowledgement, BrokerFill, BrokerOrderId, ClientOrderId, DecisionQuote, EntrySpread, FillId,
    FillUncosted, MarketCause, OrderAcknowledged, OrderFilled, OrderRequest, OrderSubmitted,
    Pricing, UncostedCause,
};
use fund::common::standing::SessionEnding;
use fund::common::storage::{Host, JournalKey, Key, ObjectKey};
use fund::common::strategy::{Target, orders};
use fund::common::time::calendar::{TradingCalendar, TradingSession};
use fund::common::time::{SessionDate, SessionRange};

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

/// Monday 2027-01-04, the one session every record is journaled in.
fn monday() -> SessionDate {
    SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, 4).unwrap())
}

/// The line `observation` makes as run `run`, built at a commit of `digit` repeated, journals it at `time` on Monday.
fn line(run: u128, digit: char, sequence: u64, time: &str, observation: Observation) -> ReadLine {
    let record = Record::new(
        RunId::new(uuid::Uuid::from_u128(run)),
        NonZeroU64::new(sequence).unwrap(),
        format!("2027-01-04T{time}Z").parse().unwrap(),
        Some(Commit::new(&digit.to_string().repeat(40)).unwrap()),
        observation,
    );
    read_one(1, &record.encode())
}

/// Runs `queries` over Monday's journal of `lines`, exported to parquet as the host ships it, returning each output line.
fn read(lines: &[ReadLine], queries: &str) -> Vec<String> {
    read_journals(&[(JournalKey::new(Host::Trader, monday()), lines)], queries)
}

/// Runs `queries` over each of `journals`, its lines exported to parquet under its key, returning each output line.
fn read_journals(journals: &[(JournalKey, &[ReadLine])], queries: &str) -> Vec<String> {
    let directory = std::env::temp_dir().join(format!("books-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    for (key, lines) in journals {
        let path = records.join(ObjectKey::path(&Key::from(*key)));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, fund::storage::journal::encode(key, lines).unwrap()).unwrap();
    }
    let script = format!("SET TimeZone = 'UTC';\n{}\n{queries}\n", pointed(&records));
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

fn symbol(raw: &str) -> Symbol {
    Symbol::new(raw).unwrap()
}

fn dollars(amount: i128) -> Cash {
    Cash::from_units(amount * Cash::PER_DOLLAR)
}

/// A fill reads its symbol and side from its order's submission, Alpaca's order id from its acknowledgement and the
/// commit that decided it; a fill a later run journaled again keeps its first record; a fill no run followed carries
/// its own symbol, side and order id and no deciding commit.
#[test]
fn test_trades_hold_each_fill_once_with_the_commit_that_decided_it() {
    let run = RunId::new(uuid::Uuid::from_u128(1));
    let target = Target::new(BTreeMap::from([(symbol("SPY"), Shares::whole(2).unwrap())]));
    let order = orders(&Book::default(), &target).remove(0);
    let client_order_id = ClientOrderId::new(run, 1);
    let request = OrderRequest::priced(
        order,
        client_order_id,
        Pricing::Market(MarketCause::Unquoted),
    );
    let quote = DecisionQuote::OneSided {
        quoted_at: "2027-01-04T14:59:00Z".parse().unwrap(),
    };
    let filled = || {
        Observation::OrderFilled(OrderFilled::new(
            client_order_id,
            FillId::new("fill-1".to_string()),
            "2027-01-04T15:00:01Z".parse().unwrap(),
            Shares::whole(2).unwrap(),
            Price::from_ticks(10_500_000).unwrap(),
        ))
    };
    let unfollowed = BrokerFill::new(
        FillId::new("fill-2".to_string()),
        BrokerOrderId::new("broker-9".to_string()),
        Fill::new(
            "2027-01-04T20:58:00Z".parse().unwrap(),
            symbol("QQQ"),
            Side::Buy,
            Shares::whole(1).unwrap(),
            Price::from_ticks(400_000_000).unwrap(),
            DollarVolume::default(),
        )
        .unwrap(),
    );
    let lines = [
        line(
            1,
            'd',
            1,
            "15:00:00",
            Observation::OrderSubmitted(OrderSubmitted::of(&request, quote, EntrySpread::Unpriced)),
        ),
        line(
            1,
            'd',
            2,
            "15:00:00.5",
            Observation::OrderAcknowledged(OrderAcknowledged::new(
                client_order_id,
                BrokerOrderId::new("broker-1".to_string()),
                "2027-01-04T15:00:00Z".parse().unwrap(),
                500,
                Acknowledgement::Answered,
            )),
        ),
        line(1, 'd', 3, "15:00:01", filled()),
        line(2, 'e', 1, "20:00:00", filled()),
        line(
            2,
            'e',
            2,
            "20:59:00",
            Observation::FillUncosted(FillUncosted::new(
                &unfollowed,
                UncostedCause::Unacknowledged,
                Vec::new(),
            )),
        ),
    ];
    assert_eq!(
        read(
            &lines,
            "SELECT fill_id, symbol, side, shares, price, broker_order_id, \
             left(coalesce(decided_commit, 'none'), 4), left(journaled_commit, 4), right(run_id, 1) \
             FROM trades ORDER BY fill_id;"
        ),
        [
            "fill-1,SPY,buy,2.000000,10.500000,broker-1,dddd,dddd,1",
            "fill-2,QQQ,buy,1.000000,400.000000,broker-9,none,eeee,2",
        ]
    );
}

/// Equity reads in dollars with when and how its run ended, a flow read by two runs is one row with the first read's
/// instant, and the ledger folded from them prices a unit at equity over units.
#[test]
fn test_the_books_read_in_dollars_once_per_flow_with_the_price_derived() {
    let flow = CapitalFlow::new(
        FlowId::new("flow-1".to_string()).unwrap(),
        FlowKind::Journal,
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, 2).unwrap()),
        Some("2027-01-02T15:00:00Z".parse().unwrap()),
        dollars(1050),
    )
    .unwrap();
    let observed = EquityObserved::new(
        monday(),
        dollars(1155),
        "2027-01-04T21:00:00Z".parse().unwrap(),
        SessionEnding::ToTheClose,
    );
    let attribution = Attribution::parse(
        "inception = 2027-01-04\n[[flow]]\nid = \"flow-1\"\nfounder = \"founder-a\"\n",
    )
    .unwrap();
    let calendar = TradingCalendar::new(
        vec![
            TradingSession::new(
                monday(),
                NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
            )
            .unwrap(),
        ],
        SessionRange::single(monday()),
    )
    .unwrap();
    let folded = match fold(
        &attribution.attribute(std::slice::from_ref(&flow)).unwrap(),
        attribution.inception(),
        &BTreeMap::from([(monday(), observed.clone())]),
        &calendar,
        monday(),
    )
    .unwrap()
    {
        Ledger::Folded(folded) => folded,
        Ledger::Listed { .. } => panic!("inception is Monday"),
    };
    let read_flows = || Observation::CapitalFlowsRead(CapitalFlowsRead::new(vec![flow.clone()]));
    let lines = [
        line(1, 'a', 1, "21:00:00", Observation::EquityObserved(observed)),
        line(1, 'a', 2, "21:00:01", read_flows()),
        line(2, 'a', 1, "21:30:01", read_flows()),
        line(
            1,
            'a',
            3,
            "21:00:02",
            Observation::LedgerFolded(Box::new(LedgerFolded::of(
                &folded,
                std::collections::BTreeSet::new(),
            ))),
        ),
    ];
    assert_eq!(
        read(
            &lines,
            "SELECT session, equity, strftime(observed_at, '%H:%M'), ending FROM equity;\n\
             SELECT id, kind, date, strftime(known_at, '%H:%M'), amount, reported_sign, strftime(first_read_at, '%H:%M') \
             FROM capital_flows;\n\
             SELECT session, inception, units, net_flow, round(price_per_unit, 6), \
             holdings ->> '$.\"founder-a\"', priced_before_close FROM ledger;"
        ),
        [
            "2027-01-04,1155.000000000000,21:00,to_the_close",
            "flow-1,journal,2027-01-02,15:00,1050.000000000000,positive,21:00",
            "2027-01-04,2027-01-04,11.550000,1050.000000000000,100.0,11550000,[]",
        ]
    );
}

/// An operator's backfill of a session no run observed reads in the equity view beside a run's observation, each named
/// by its producer, the backfill under the session it backfills rather than the one it was written in; an equity line
/// a third producer journaled is not the account's and is dropped.
#[test]
fn test_equity_holds_an_operator_backfill_beside_a_run_observation() {
    let tuesday = SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, 5).unwrap());
    let observed = EquityObserved::new(
        tuesday,
        dollars(1200),
        "2027-01-05T21:00:00Z".parse().unwrap(),
        SessionEnding::ToTheClose,
    );
    let backfilled = EquityObserved::backfilled(
        monday(),
        dollars(1155),
        "2027-01-05T15:00:00Z".parse().unwrap(),
    )
    .unwrap();
    let record = |time: &str, observation| {
        let record = Record::new(
            RunId::new(uuid::Uuid::from_u128(5)),
            NonZeroU64::new(1).unwrap(),
            format!("2027-01-05T{time}Z").parse().unwrap(),
            None,
            observation,
        );
        vec![read_one(1, &record.encode())]
    };
    let stray = EquityObserved::new(
        tuesday,
        dollars(9),
        "2027-01-05T20:00:00Z".parse().unwrap(),
        SessionEnding::ToTheClose,
    );
    let trader = record("21:00:00", Observation::EquityObserved(observed));
    let operator = record("15:00:00", Observation::EquityObserved(backfilled));
    let researcher = record("20:00:00", Observation::EquityObserved(stray));
    assert_eq!(
        read_journals(
            &[
                (JournalKey::new(Host::Trader, tuesday), &trader),
                (JournalKey::operator(tuesday), &operator),
                (JournalKey::new(Host::Researcher, tuesday), &researcher),
            ],
            "SELECT session, equity, strftime(observed_at, '%H:%M'), ending, producer FROM equity ORDER BY session;"
        ),
        [
            "2027-01-04,1155.000000000000,21:00,backfilled,operator",
            "2027-01-05,1200.000000000000,21:00,to_the_close,trader",
        ]
    );
}
