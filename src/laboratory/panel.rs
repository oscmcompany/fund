//! Reads a session's panel back from its tables as the cross-section at each clock instant, each traded name joined to
//! its label at one declared horizon, and counts by cause the names that had none.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
    UInt64Array,
};
use arrow_schema::Schema;
use chrono::{DateTime, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::common::fold::timing::Horizon;
use crate::common::laboratory::forward::IndexUnquoted;
use crate::common::laboratory::panel::{PanelInstant, PanelName, RepeatedName};
use crate::common::laboratory::sample_table::{SessionTables, ShardPanel};
use crate::common::market::{Price, Symbol};

/// The last column a panel row holds before its features.
const LAST_TOUCH_COLUMN: &str = "screen_quoted_at";

/// A session's panel at one horizon: the feature columns in order, each instant's labeled names, and how many reads
/// had no label there, either no row at the horizon or one whose exit fell past the session's last read.
#[derive(Debug, Clone, PartialEq)]
pub struct PanelRead {
    features: Vec<String>,
    instants: Vec<PanelInstant>,
    unlabeled: u64,
    past_last_read: u64,
}

impl PanelRead {
    pub fn features(&self) -> &[String] {
        &self.features
    }

    pub fn instants(&self) -> &[PanelInstant] {
        &self.instants
    }

    pub fn unlabeled(&self) -> u64 {
        self.unlabeled
    }

    pub fn past_last_read(&self) -> u64 {
        self.past_last_read
    }
}

/// Why a session's panel was not read back, naming the shard, column or row that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PanelReadRefusal {
    #[error("shard {shard} wrote no panel")]
    Unwritten { shard: usize },
    #[error("the tables hold no shard to read a panel from")]
    NoShards,
    #[error("shard {shard}'s Parquet is unreadable: {cause}")]
    Parquet { shard: usize, cause: String },
    #[error("shard {shard} has no {column} column of the type it is written as")]
    Column { shard: usize, column: String },
    #[error("shard {shard} reads the features {found:?}, not {expected:?}")]
    Features {
        shard: usize,
        expected: Vec<String>,
        found: Vec<String>,
    },
    #[error("shard {shard} reads {ticker}, which is not a symbol")]
    Symbol { shard: usize, ticker: String },
    #[error("shard {shard} read {ticker} at {at} with no valid touch")]
    Untouched {
        shard: usize,
        ticker: String,
        at: DateTime<Utc>,
    },
    #[error("shard {shard} labels {ticker}'s read at {at} twice at one horizon")]
    Relabeled {
        shard: usize,
        ticker: String,
        at: DateTime<Utc>,
    },
    #[error(transparent)]
    Repeated(#[from] RepeatedName),
}

/// A read's key within its session.
type ReadKey = (String, u64, i64);

/// A read's raw and net move at one horizon, each null where the walk wrote none.
type Moves = (Option<f64>, Option<f64>);

/// `tables`' panel at `horizon`, every shard's reads joined to their labels on ticker, quote number and instant;
/// refused when a shard wrote no panel or its files are not the shape the walk writes.
pub fn panel_instants(
    tables: &SessionTables,
    horizon: Horizon,
) -> Result<PanelRead, PanelReadRefusal> {
    let suffix = horizon.suffix();
    let mut features: Option<Vec<String>> = None;
    let mut reads = Vec::new();
    let (mut unlabeled, mut past_last_read) = (0, 0);
    for (shard, tables) in tables.shards().iter().enumerate() {
        let (rows, horizons) = match tables.panel() {
            ShardPanel::Written { rows, horizons } => (rows, horizons),
            ShardPanel::Unwritten => return Err(PanelReadRefusal::Unwritten { shard }),
        };
        let labels = labels(shard, horizons, &suffix)?;
        let (schema, batches) = batches(shard, rows)?;
        let names = feature_names(shard, &schema)?;
        match &features {
            Some(expected) if *expected != names => {
                return Err(PanelReadRefusal::Features {
                    shard,
                    expected: expected.clone(),
                    found: names,
                });
            }
            Some(_) => {}
            None => features = Some(names.clone()),
        }
        for batch in batches {
            let tickers: &StringArray = column(shard, &batch, "ticker")?;
            let quotes: &UInt64Array = column(shard, &batch, "quote_number")?;
            let instants: &TimestampNanosecondArray = column(shard, &batch, "at")?;
            let bids: &Int64Array = column(shard, &batch, "screen_bid_ticks")?;
            let asks: &Int64Array = column(shard, &batch, "screen_ask_ticks")?;
            let values = names
                .iter()
                .map(|name| column::<Float64Array>(shard, &batch, name))
                .collect::<Result<Vec<_>, _>>()?;
            for row in 0..batch.num_rows() {
                let (ticker, nanoseconds) = (tickers.value(row), instants.value(row));
                let at = DateTime::from_timestamp_nanos(nanoseconds);
                let key = (ticker.to_string(), quotes.value(row), nanoseconds);
                let (raw, net) = match labels.get(&key) {
                    None => {
                        unlabeled += 1;
                        continue;
                    }
                    Some((None, _)) => {
                        past_last_read += 1;
                        continue;
                    }
                    Some((Some(raw), net)) => (*raw, net.ok_or(IndexUnquoted)),
                };
                let touch = match (bids.is_null(row), asks.is_null(row)) {
                    // A locked touch reads, a crossed one does not, as a standing quote is uncrossed.
                    (false, false) => Price::from_ticks(bids.value(row))
                        .ok()
                        .zip(Price::from_ticks(asks.value(row)).ok())
                        .filter(|(bid, ask)| bid <= ask),
                    (true, _) | (_, true) => None,
                };
                let touch = touch.ok_or_else(|| PanelReadRefusal::Untouched {
                    shard,
                    ticker: ticker.to_string(),
                    at,
                })?;
                let symbol = Symbol::new(ticker).map_err(|_| PanelReadRefusal::Symbol {
                    shard,
                    ticker: ticker.to_string(),
                })?;
                let inputs = values
                    .iter()
                    .map(|values| (!values.is_null(row)).then(|| values.value(row)))
                    .collect();
                reads.push((at, PanelName::new(symbol, touch, inputs, raw, net)));
            }
        }
    }
    Ok(PanelRead {
        features: features.ok_or(PanelReadRefusal::NoShards)?,
        instants: PanelInstant::gathered(reads)?,
        unlabeled,
        past_last_read,
    })
}

/// Each read's raw and net move at the horizon whose column suffix is `suffix`, keyed by the read.
fn labels(
    shard: usize,
    horizons: &[u8],
    suffix: &str,
) -> Result<BTreeMap<ReadKey, Moves>, PanelReadRefusal> {
    let mut labels = BTreeMap::new();
    for batch in batches(shard, horizons)?.1 {
        let tickers: &StringArray = column(shard, &batch, "ticker")?;
        let quotes: &UInt64Array = column(shard, &batch, "quote_number")?;
        let instants: &TimestampNanosecondArray = column(shard, &batch, "at")?;
        let horizons: &StringArray = column(shard, &batch, "horizon")?;
        let raws: &Float64Array = column(shard, &batch, "raw")?;
        let nets: &Float64Array = column(shard, &batch, "net")?;
        let read = |values: &Float64Array, row| (!values.is_null(row)).then(|| values.value(row));
        for row in (0..batch.num_rows()).filter(|row| horizons.value(*row) == suffix) {
            let (ticker, nanoseconds) = (tickers.value(row), instants.value(row));
            let key = (ticker.to_string(), quotes.value(row), nanoseconds);
            if labels
                .insert(key, (read(raws, row), read(nets, row)))
                .is_some()
            {
                return Err(PanelReadRefusal::Relabeled {
                    shard,
                    ticker: ticker.to_string(),
                    at: DateTime::from_timestamp_nanos(nanoseconds),
                });
            }
        }
    }
    Ok(labels)
}

/// A Parquet file's schema and batches, the schema read from its footer so a file with no rows still names its columns.
fn batches(
    shard: usize,
    bytes: &[u8],
) -> Result<(Arc<Schema>, Vec<RecordBatch>), PanelReadRefusal> {
    let unreadable = |cause: String| PanelReadRefusal::Parquet { shard, cause };
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .map_err(|error| unreadable(error.to_string()))?;
    let schema = builder.schema().clone();
    let batches = builder
        .build()
        .map_err(|error| unreadable(error.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| unreadable(error.to_string()))?;
    Ok((schema, batches))
}

/// The feature columns, every column after the screen touch's, in the order the walk wrote them.
fn feature_names(shard: usize, schema: &Schema) -> Result<Vec<String>, PanelReadRefusal> {
    let fields = schema.fields();
    let last = fields
        .iter()
        .position(|field| field.name() == LAST_TOUCH_COLUMN)
        .ok_or_else(|| PanelReadRefusal::Column {
            shard,
            column: LAST_TOUCH_COLUMN.to_string(),
        })?;
    Ok(fields[last + 1..]
        .iter()
        .map(|field| field.name().clone())
        .collect())
}

fn column<'b, A: Array + 'static>(
    shard: usize,
    batch: &'b RecordBatch,
    name: &str,
) -> Result<&'b A, PanelReadRefusal> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<A>())
        .ok_or_else(|| PanelReadRefusal::Column {
            shard,
            column: name.to_string(),
        })
}
