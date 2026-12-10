//! The seam between the DuckDB clean that wrote scratch and the Rust clean the archiver runs: the same Alpaca pages
//! cast by each, DuckDB's recast to the family's columns, hold the same rows, value for value.

use std::path::{Path, PathBuf};
use std::process::Command;

use arrow_array::RecordBatch;
use fund::common::storage::{TickKind, TickProvider};
use fund::ingest::alpaca::ticks::{quote_ticks, trade_ticks};
use fund::storage::ticks::scratch::from_scratch;
use fund::storage::ticks::{
    MinuteStage, quote_batch, schema, sorted_by_name_then_stamp, trade_batch,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// The SELECT `clean_ticks.sh` ran for Alpaca's pages of `kind`, over `source`, verbatim but for the path.
fn duckdb_select(kind: TickKind, source: &Path) -> String {
    let source = source.display();
    match kind {
        TickKind::Trades => format!(
            "WITH pages AS (SELECT trades AS map FROM read_json('{source}', format='newline_delimited',
              columns={{'trades': 'MAP(VARCHAR, STRUCT(t VARCHAR, p DOUBLE, s DOUBLE, c VARCHAR[], x VARCHAR, z VARCHAR,
                i UBIGINT, u VARCHAR)[])'}})),
            entries AS (SELECT unnest(map_entries(map)) AS entry FROM pages),
            ticks AS (SELECT entry.key AS ticker, unnest(entry.value) AS tick FROM entries)
            SELECT ticker, replace(tick.t, 'Z', '')::TIMESTAMP_NS AS timestamp, tick.p::DECIMAL(18,6) AS price,
              tick.s::DECIMAL(20,6) AS size, tick.c AS conditions, tick.x AS exchange, tick.z AS tape, tick.i AS id,
              tick.u AS update FROM ticks"
        ),
        TickKind::Quotes => format!(
            "WITH pages AS (SELECT quotes AS map FROM read_json('{source}', format='newline_delimited',
              columns={{'quotes': 'MAP(VARCHAR, STRUCT(t VARCHAR, bp DOUBLE, bs DOUBLE, ap DOUBLE, \"as\" DOUBLE,
                bx VARCHAR, ax VARCHAR, c VARCHAR[], z VARCHAR)[])'}})),
            entries AS (SELECT unnest(map_entries(map)) AS entry FROM pages),
            ticks AS (SELECT entry.key AS ticker, unnest(entry.value) AS tick FROM entries)
            SELECT ticker, replace(tick.t, 'Z', '')::TIMESTAMP_NS AS timestamp, tick.bp::DECIMAL(18,6) AS bid_price,
              tick.bs::DECIMAL(20,6) AS bid_size, tick.ap::DECIMAL(18,6) AS ask_price,
              tick.\"as\"::DECIMAL(20,6) AS ask_size, tick.bx AS bid_exchange, tick.ax AS ask_exchange,
              tick.c AS conditions, tick.z AS tape FROM ticks"
        ),
    }
}

fn read(path: &Path) -> Vec<RecordBatch> {
    ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn whole(kind: TickKind, batches: &[RecordBatch]) -> RecordBatch {
    let family = std::sync::Arc::new(schema(kind, TickProvider::Alpaca));
    let joined = arrow_select::concat::concat_batches(&family, batches).unwrap();
    sorted_by_name_then_stamp(&joined, TickProvider::Alpaca).unwrap()
}

/// `pages` cast by DuckDB as the clean did and recast to the family's columns, sorted by name then stamp.
fn duckdb_clean(kind: TickKind, pages: &Path) -> RecordBatch {
    let output = std::env::temp_dir().join(format!("clean-seam-{}.parquet", uuid::Uuid::new_v4()));
    let statement = format!(
        "SET TimeZone='UTC'; COPY ({}) TO '{}' (FORMAT parquet, COMPRESSION zstd);",
        duckdb_select(kind, pages),
        output.display()
    );
    let ran = Command::new("duckdb")
        .args(["-c", &statement])
        .output()
        .expect("duckdb is on the path, as devenv provides it");
    assert!(
        ran.status.success(),
        "{}",
        String::from_utf8_lossy(&ran.stderr)
    );
    let recast: Vec<RecordBatch> = read(&output)
        .iter()
        .map(|batch| from_scratch(batch, kind, TickProvider::Alpaca).unwrap())
        .collect();
    std::fs::remove_file(&output).unwrap();
    whole(kind, &recast)
}

/// `pages` cast by the archiver's clean and staged by minute, every minute taken back, sorted by name then stamp.
fn rust_clean(kind: TickKind, pages: &Path) -> RecordBatch {
    let mut stage = MinuteStage::new(kind, TickProvider::Alpaca);
    for page in std::fs::read_to_string(pages).unwrap().lines() {
        let batch = match kind {
            TickKind::Quotes => quote_batch(&quote_ticks(page.as_bytes()).unwrap().ticks),
            TickKind::Trades => trade_batch(&trade_ticks(page.as_bytes()).unwrap().ticks),
        };
        stage.push(&batch).unwrap();
    }
    let minutes: Vec<RecordBatch> = stage
        .minutes()
        .map(|minute| minute.map(|(_, batch)| batch))
        .collect::<Result<_, _>>()
        .unwrap();
    whole(kind, &minutes)
}

fn assert_cleans_agree(kind: TickKind, pages: &Path) -> usize {
    let (duckdb, rust) = (duckdb_clean(kind, pages), rust_clean(kind, pages));
    assert_eq!(duckdb.num_rows(), rust.num_rows(), "{}", pages.display());
    assert!(duckdb.num_rows() > 0, "{}", pages.display());
    for (field, (left, right)) in duckdb
        .schema()
        .fields()
        .iter()
        .zip(duckdb.columns().iter().zip(rust.columns()))
    {
        assert_eq!(
            left,
            right,
            "{} differs in {}",
            field.name(),
            pages.display()
        );
    }
    duckdb.num_rows()
}

fn written(lines: &[&str]) -> PathBuf {
    let path = std::env::temp_dir().join(format!("clean-seam-{}.jsonl", uuid::Uuid::new_v4()));
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

/// Half-millionths, a stamp at the nanosecond and one without a fraction, absent fields, an empty condition list and
/// names out of order across pages.
#[test]
fn test_synthetic_quote_pages_clean_alike() {
    let pages = written(&[
        r#"{"quotes":{"BBB":[{"t":"2026-12-04T14:30:00.000000001Z","bp":10.0000005,"bs":2,"ap":10.0000025,"as":3,"bx":"P","ax":"Q","c":["R"],"z":"C"},{"t":"2026-12-04T14:31:00Z","bp":0.1234565,"bs":0,"ap":0,"as":0,"c":[]}]},"next_page_token":"a"}"#,
        r#"{"quotes":{"AAA":[{"t":"2026-12-04T14:30:00.5Z","bp":187.42,"bs":100,"ap":187.43,"as":200,"bx":"V","ax":"V","c":["R","Y"],"z":"A"},{"t":"2026-12-04T23:59:59.999999999Z","ap":2.0000025}]},"next_page_token":null}"#,
    ]);
    assert_eq!(assert_cleans_agree(TickKind::Quotes, &pages), 4);
    std::fs::remove_file(pages).unwrap();
}

#[test]
fn test_synthetic_trade_pages_clean_alike() {
    let pages = written(&[
        r#"{"trades":{"AAA":[{"t":"2026-12-04T14:30:00.123456789Z","p":10.0000015,"s":100,"c":["@","I"],"x":"V","z":"C","i":52983525029461},{"t":"2026-12-04T14:30:00.123456789Z","p":10.5,"s":0.5,"c":[" "],"x":"D","z":"C","i":7,"u":"canceled"}]},"next_page_token":"b"}"#,
        r#"{"trades":{"AAA":[{"t":"2026-12-04T13:59:59Z","p":9.99,"s":1,"z":"B"}],"BBB":[{"t":"2026-12-04T14:00:00Z","p":0.0000005,"s":3}]},"next_page_token":null}"#,
    ]);
    assert_eq!(assert_cleans_agree(TickKind::Trades, &pages), 4);
    std::fs::remove_file(pages).unwrap();
}

/// The real check: Alpaca pages pulled through its REST API into `quotes.*.jsonl` and `trades.*.jsonl` under the
/// directory `FUND_CLEAN_CHECK_DIRECTORY` names, one page per line as the tee stores them.
#[test]
#[ignore = "reads Alpaca pages pulled beforehand into the directory FUND_CLEAN_CHECK_DIRECTORY names"]
fn live_alpaca_pages_clean_alike() {
    let directory = PathBuf::from(std::env::var("FUND_CLEAN_CHECK_DIRECTORY").unwrap());
    let mut checked = 0;
    for entry in std::fs::read_dir(&directory).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        let kind = match name.split('.').next() {
            Some("quotes") if name.ends_with(".jsonl") => TickKind::Quotes,
            Some("trades") if name.ends_with(".jsonl") => TickKind::Trades,
            Some(_) | None => continue,
        };
        let rows = assert_cleans_agree(kind, &path);
        println!("{name}: {rows} rows agree");
        checked += 1;
    }
    assert!(checked > 0);
}
