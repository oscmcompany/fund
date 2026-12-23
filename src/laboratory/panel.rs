//! Reads a session's panel back from its tables as the cross-section at each clock instant, each traded name joined to
//! its label at one horizon the design wrote, refusing a file the walk did not write whole.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use arrow_array::{
    Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
    UInt64Array,
};
use chrono::{DateTime, Utc};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::common::cost::{SignedBasisPoints, SignedBasisPointsRefusal};
use crate::common::fold::event::EventNumber;
use crate::common::fold::read::Feature;
use crate::common::fold::timing::Horizon;
use crate::common::laboratory::entry::{Touch, TouchCrossed};
use crate::common::laboratory::forward::{ExitCauseKind, IndexUnquoted};
use crate::common::laboratory::panel::{
    PanelInstant, PanelName, PanelTallies, ReadKey, RepeatedName,
};
use crate::common::laboratory::sample_table::{
    DesignDigest, SessionTables, ShardPanel, TableDesign,
};
use crate::common::market::{Price, PriceRefusal, Symbol};
use crate::laboratory::column::{ColumnRefusal, typed};

/// A session's panel at one horizon: the design's features in order, each instant's labeled names, and how many reads
/// had no label because their exit fell past the session's last read.
#[derive(Debug, Clone, PartialEq)]
pub struct PanelRead {
    horizon: Horizon,
    features: Vec<Feature>,
    instants: Vec<PanelInstant>,
    past_last_read: u64,
}

impl PanelRead {
    pub fn horizon(&self) -> Horizon {
        self.horizon
    }

    pub fn features(&self) -> &[Feature] {
        &self.features
    }

    pub fn instants(&self) -> &[PanelInstant] {
        &self.instants
    }

    pub fn past_last_read(&self) -> u64 {
        self.past_last_read
    }
}

/// Why a read had no touch to stand at.
#[derive(Debug, Clone, PartialEq)]
pub enum TouchUnread {
    /// The bid or the ask is null.
    OneSided,
    Price {
        cause: PriceRefusal,
    },
    Crossed {
        cause: TouchCrossed,
    },
}

/// Why a session's panel was not read back, naming the horizon, shard, column or read that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PanelReadRefusal {
    #[error("the tables were walked under design {found}, not {expected}")]
    Undesigned {
        expected: DesignDigest,
        found: DesignDigest,
    },
    #[error("the design labels no horizon {horizon:?}, only {written:?}")]
    HorizonUnwritten {
        horizon: Horizon,
        written: Vec<Horizon>,
    },
    #[error("the tables hold no shard to read a panel from")]
    NoShards,
    #[error("shard {shard} wrote no panel")]
    Unwritten { shard: usize },
    #[error("shard {shard} wrote a panel its tallies do not count")]
    Untallied { shard: usize },
    #[error("shard {shard} reads {rows} panel rows where its walk tallied {tallied}")]
    Truncated {
        shard: usize,
        rows: u64,
        tallied: u64,
    },
    #[error("shard {shard}'s Parquet is unreadable: {reason}")]
    Parquet { shard: usize, reason: String },
    #[error("shard {shard}: {cause}")]
    Column { shard: usize, cause: ColumnRefusal },
    #[error("shard {shard} reads {ticker}, which is not a symbol")]
    Symbol { shard: usize, ticker: String },
    #[error("shard {shard} reads {symbol} at quote number zero, which no quote is numbered")]
    Unnumbered { shard: usize, symbol: Symbol },
    #[error("shard {shard} read {symbol} at {at} with no touch: {cause:?}")]
    Untouched {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
        cause: TouchUnread,
    },
    #[error("shard {shard} labels {symbol}'s read at {at} twice at one horizon")]
    Relabeled {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
    },
    #[error("shard {shard} read {symbol} at {at} with no label at a horizon the design wrote")]
    Unlabeled {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
    },
    #[error("shard {shard} labels {symbol}'s read at {at}, which its panel never read")]
    Stray {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
    },
    #[error("shard {shard} labels {symbol}'s read at {at} with a move that is not finite: {cause}")]
    Unmoved {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
        cause: SignedBasisPointsRefusal,
    },
    #[error(
        "shard {shard} labels {symbol}'s read at {at} past the last read, yet with a net move or a cause"
    )]
    Unexited {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
    },
    #[error(
        "shard {shard} labels {symbol}'s read at {at} with an exit but no cause it names: {written:?}"
    )]
    Uncaused {
        shard: usize,
        symbol: Symbol,
        at: DateTime<Utc>,
        written: Option<String>,
    },
    #[error(transparent)]
    Repeated(#[from] RepeatedName),
}

/// A read's label at one horizon: none where its exit fell past the last read, else its moves and how it exited.
#[derive(Debug, Clone, Copy)]
enum Label {
    PastLastRead,
    Exited {
        raw: SignedBasisPoints,
        net: Result<SignedBasisPoints, IndexUnquoted>,
        cause: ExitCauseKind,
    },
}

/// `tables`' panel at `horizon`, every shard's reads joined to their labels on symbol, quote number and instant and
/// read at `design`'s features; refused for tables walked under another design, a horizon it never labels, or a shard
/// whose files are not the shape, or the row count, its walk wrote, or that label a read its panel lacks.
pub fn panel_instants(
    tables: &SessionTables,
    design: &TableDesign,
    horizon: Horizon,
) -> Result<PanelRead, PanelReadRefusal> {
    let expected = design.digest();
    if *tables.digest() != expected {
        return Err(PanelReadRefusal::Undesigned {
            expected,
            found: tables.digest().clone(),
        });
    }
    let written: Vec<Horizon> = design.horizons().horizons().collect();
    if !written.contains(&horizon) {
        return Err(PanelReadRefusal::HorizonUnwritten { horizon, written });
    }
    if tables.shards().is_empty() {
        return Err(PanelReadRefusal::NoShards);
    }
    let (suffix, features) = (horizon.suffix(), design.features());
    let columns: Vec<String> = features.iter().map(|feature| feature.column()).collect();
    let mut reads = Vec::new();
    let mut past_last_read = 0;
    for (shard, tables) in tables.shards().iter().enumerate() {
        let (rows, horizons) = match tables.panel() {
            ShardPanel::Written { rows, horizons } => (rows, horizons),
            ShardPanel::Unwritten => return Err(PanelReadRefusal::Unwritten { shard }),
        };
        let tallied = match tables.tallies().panel() {
            PanelTallies::Written { rows, .. } => *rows,
            PanelTallies::Unwritten => return Err(PanelReadRefusal::Untallied { shard }),
        };
        let mut labels = labels(shard, horizons, &suffix)?;
        let batches = batches(shard, rows)?;
        let read = batches.iter().map(|batch| batch.num_rows() as u64).sum();
        if read != tallied {
            return Err(PanelReadRefusal::Truncated {
                shard,
                rows: read,
                tallied,
            });
        }
        for batch in &batches {
            let ticks = |name: &str| column::<Int64Array>(shard, batch, name, "integer ticks");
            let (bids, asks) = (ticks("screen_bid_ticks")?, ticks("screen_ask_ticks")?);
            let values = columns
                .iter()
                .map(|name| column::<Float64Array>(shard, batch, name, "a float"))
                .collect::<Result<Vec<_>, _>>()?;
            for (row, key) in keys(shard, batch)?.into_iter().enumerate() {
                let label = labels
                    .remove(&key)
                    .ok_or_else(|| PanelReadRefusal::Unlabeled {
                        shard,
                        symbol: key.0.clone(),
                        at: key.2,
                    })?;
                let (raw, net, cause) = match label {
                    Label::PastLastRead => {
                        past_last_read += 1;
                        continue;
                    }
                    Label::Exited { raw, net, cause } => (raw, net, cause),
                };
                let (symbol, _, at) = key;
                let touch =
                    touch(bids, asks, row).map_err(|cause| PanelReadRefusal::Untouched {
                        shard,
                        symbol: symbol.clone(),
                        at,
                        cause,
                    })?;
                let inputs = values
                    .iter()
                    .map(|values| (!values.is_null(row)).then(|| values.value(row)))
                    .collect();
                reads.push((at, PanelName::new(symbol, touch, inputs, raw, net, cause)));
            }
        }
        if let Some(((symbol, _, at), _)) = labels.pop_first() {
            return Err(PanelReadRefusal::Stray { shard, symbol, at });
        }
    }
    Ok(PanelRead {
        horizon,
        features: features.to_vec(),
        instants: PanelInstant::gathered(reads)?,
        past_last_read,
    })
}

/// The touch at `row`, refused where a side is null, out of the price range or the bid above the ask; a locked touch
/// reads, as a standing quote may lock.
fn touch(bids: &Int64Array, asks: &Int64Array, row: usize) -> Result<Touch, TouchUnread> {
    match (bids.is_null(row), asks.is_null(row)) {
        (false, false) => {}
        (true, _) | (_, true) => return Err(TouchUnread::OneSided),
    }
    let price = |ticks| Price::from_ticks(ticks).map_err(|cause| TouchUnread::Price { cause });
    Touch::new(price(bids.value(row))?, price(asks.value(row))?)
        .map_err(|cause| TouchUnread::Crossed { cause })
}

/// Each row's read key, its ticker parsed as a symbol and its quote number as a quote's.
fn keys(shard: usize, batch: &RecordBatch) -> Result<Vec<ReadKey>, PanelReadRefusal> {
    let tickers = column::<StringArray>(shard, batch, "ticker", "a string")?;
    let quotes = column::<UInt64Array>(shard, batch, "quote_number", "an unsigned integer")?;
    let instants = column::<TimestampNanosecondArray>(shard, batch, "at", "a timestamp")?;
    (0..batch.num_rows())
        .map(|row| {
            let ticker = tickers.value(row);
            let symbol = Symbol::new(ticker).map_err(|_| PanelReadRefusal::Symbol {
                shard,
                ticker: ticker.to_string(),
            })?;
            let quote = NonZeroU64::new(quotes.value(row))
                .map(EventNumber::new)
                .ok_or_else(|| PanelReadRefusal::Unnumbered {
                    shard,
                    symbol: symbol.clone(),
                })?;
            Ok((
                symbol,
                quote,
                DateTime::from_timestamp_nanos(instants.value(row)),
            ))
        })
        .collect()
}

/// Each read's label at the horizon whose column suffix is `suffix`, keyed by the read; a row with a raw move must
/// name its cause, a null net reads as the index unquoted, and a row with no raw move carries neither.
fn labels(
    shard: usize,
    horizons: &[u8],
    suffix: &str,
) -> Result<BTreeMap<ReadKey, Label>, PanelReadRefusal> {
    let mut labels = BTreeMap::new();
    for batch in batches(shard, horizons)? {
        let horizons = column::<StringArray>(shard, &batch, "horizon", "a string")?;
        let raws = column::<Float64Array>(shard, &batch, "raw", "a float")?;
        let nets = column::<Float64Array>(shard, &batch, "net", "a float")?;
        let causes = column::<StringArray>(shard, &batch, "cause", "a string")?;
        for (row, key) in keys(shard, &batch)?.into_iter().enumerate() {
            if horizons.value(row) != suffix {
                continue;
            }
            let (symbol, at) = (key.0.clone(), key.2);
            let moved = |values: &Float64Array| {
                SignedBasisPoints::new(values.value(row)).map_err(|cause| {
                    PanelReadRefusal::Unmoved {
                        shard,
                        symbol: symbol.clone(),
                        at,
                        cause,
                    }
                })
            };
            let written = (!causes.is_null(row)).then(|| causes.value(row));
            let label = match raws.is_null(row) {
                true if nets.is_null(row) && written.is_none() => Label::PastLastRead,
                true => return Err(PanelReadRefusal::Unexited { shard, symbol, at }),
                false => Label::Exited {
                    raw: moved(raws)?,
                    net: match nets.is_null(row) {
                        true => Err(IndexUnquoted),
                        false => Ok(moved(nets)?),
                    },
                    cause: written
                        .and_then(|written| written.parse().ok())
                        .ok_or_else(|| PanelReadRefusal::Uncaused {
                            shard,
                            symbol: symbol.clone(),
                            at,
                            written: written.map(str::to_string),
                        })?,
                },
            };
            if labels.insert(key, label).is_some() {
                return Err(PanelReadRefusal::Relabeled { shard, symbol, at });
            }
        }
    }
    Ok(labels)
}

/// A Parquet file's batches.
fn batches(shard: usize, bytes: &[u8]) -> Result<Vec<RecordBatch>, PanelReadRefusal> {
    let unreadable = |reason: String| PanelReadRefusal::Parquet { shard, reason };
    ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .map_err(|error| unreadable(error.to_string()))?
        .build()
        .map_err(|error| unreadable(error.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| unreadable(error.to_string()))
}

fn column<'b, A: Array + 'static>(
    shard: usize,
    batch: &'b RecordBatch,
    name: &str,
    expected: &'static str,
) -> Result<&'b A, PanelReadRefusal> {
    typed::<A>(batch, name, expected).map_err(|cause| PanelReadRefusal::Column { shard, cause })
}
