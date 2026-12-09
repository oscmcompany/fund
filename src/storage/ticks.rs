//! A session's ticks as one Parquet file in Glacier Instant Retrieval: every row and column a vendor served, cast, each
//! row group one minute of the whole market in time order, rows inside sorted by name then stamp, unstamped rows last.
//! Every byte read is billed, so only a study's tape reads rows; the nightly heal and survey read metadata alone.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::{
    Int64Builder, ListBuilder, StringBuilder, TimestampNanosecondBuilder, UInt64Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use super::parquet::LAYOUT_VERSION_KEY;
use super::provenance::Provenance;
use super::raw::{Stored, TeeError, Upload};
use super::{Bucket, BucketError};
use crate::common::market::ticks::{AlpacaQuoteTick, AlpacaTradeTick, Millionths, Placement};
use crate::common::storage::{TickKind, TickProvider, TicksKey};

pub mod scratch;

/// The layout every session file of the family is written under.
pub(crate) const LAYOUT_VERSION: &str = "1";

/// The length the written bytes reach before they are uploaded as a part.
const PART_LENGTH: usize = 64 * 1024 * 1024;

/// Rows staged uncompressed before every minute's are sealed into a compressed chunk.
const SEAL_ROWS: usize = 1 << 23;

/// The most compressed bytes a session may stage before it is refused, kept well inside an archiver's memory.
pub const STAGED_BYTES_CAP: usize = 24 << 30;

/// The column each row's SIP stamp is stored in, which places it in its minute.
pub fn stamp_column(provider: TickProvider) -> &'static str {
    match provider {
        TickProvider::Massive => "sip_timestamp",
        TickProvider::Alpaca => "timestamp",
    }
}

fn instant() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

fn letters() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
}

/// The exact columns of a provider's ticks of `kind`, in the order its vendor serves them; every column may be null,
/// since a row is kept whatever it omits.
pub fn schema(kind: TickKind, provider: TickProvider) -> Schema {
    let column = |name: &str, data_type: DataType| Field::new(name, data_type, true);
    let (text, count, millionths) = (DataType::Utf8, DataType::Int64, DataType::Int64);
    let fields = match (kind, provider) {
        (TickKind::Quotes, TickProvider::Alpaca) => vec![
            column("ticker", text.clone()),
            column("timestamp", instant()),
            column("bid_price", millionths.clone()),
            column("bid_size", millionths.clone()),
            column("ask_price", millionths.clone()),
            column("ask_size", millionths),
            column("bid_exchange", text.clone()),
            column("ask_exchange", text.clone()),
            column("conditions", letters()),
            column("tape", text),
        ],
        (TickKind::Trades, TickProvider::Alpaca) => vec![
            column("ticker", text.clone()),
            column("timestamp", instant()),
            column("price", millionths.clone()),
            column("size", millionths),
            column("conditions", letters()),
            column("exchange", text.clone()),
            column("tape", text.clone()),
            column("id", DataType::UInt64),
            column("update", text),
        ],
        (TickKind::Quotes, TickProvider::Massive) => vec![
            column("ticker", text.clone()),
            column("ask_exchange", text.clone()),
            column("ask_price", millionths.clone()),
            column("ask_size", millionths.clone()),
            column("bid_exchange", text.clone()),
            column("bid_price", millionths.clone()),
            column("bid_size", millionths),
            column("conditions", text.clone()),
            column("indicators", text.clone()),
            column("participant_timestamp", instant()),
            column("sequence_number", count),
            column("sip_timestamp", instant()),
            column("tape", text),
            column("trf_timestamp", instant()),
        ],
        (TickKind::Trades, TickProvider::Massive) => vec![
            column("ticker", text.clone()),
            column("conditions", text.clone()),
            column("correction", text.clone()),
            column("exchange", text.clone()),
            column("id", text.clone()),
            column("participant_timestamp", instant()),
            column("price", millionths.clone()),
            column("sequence_number", count),
            column("sip_timestamp", instant()),
            column("size", millionths),
            column("tape", text.clone()),
            column("trf_id", text),
            column("trf_timestamp", instant()),
        ],
    };
    Schema::new(fields)
}

/// Why ticks were not staged, sorted or written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TicksError {
    #[error("the batch holds other columns than the family's: {found}")]
    Schema { found: String },
    #[error("staging {staged} compressed bytes passes the cap of {cap}")]
    OverCap { staged: usize, cap: usize },
    #[error("the ticks could not be encoded or decoded: {reason}")]
    Parquet { reason: String },
    #[error("{0}")]
    Upload(TeeError),
    /// The minutes written do not hold what was staged, so the upload is abandoned before it completes.
    #[error("{0}")]
    Tally(TallyMismatch),
}

/// The rows a session's ticks hold and each millionths column's sum, counted where the rows enter and leave.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TicksTally {
    rows: u64,
    sums: BTreeMap<String, i128>,
}

/// Where two tallies of one session first differ: the rows, or a column with both of its sums.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TallyMismatch {
    #[error("{staged} rows were staged and {written} written")]
    Rows { staged: u64, written: u64 },
    #[error("{column} sums to {staged} staged and {written} written")]
    Sum {
        column: String,
        staged: i128,
        written: i128,
    },
}

/// Whether `field` holds prices or sizes in millionths.
fn counts_millionths(field: &Field) -> bool {
    field.data_type() == &DataType::Int64
        && (field.name().ends_with("price") || field.name().ends_with("size"))
}

impl TicksTally {
    /// Counts `batch`'s rows and adds each millionths column's values, an absent value adding nothing.
    pub fn add(&mut self, batch: &RecordBatch) {
        self.rows += batch.num_rows() as u64;
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if counts_millionths(field) {
                let sum: i128 = column
                    .as_primitive::<Int64Type>()
                    .iter()
                    .flatten()
                    .map(i128::from)
                    .sum();
                *self.sums.entry(field.name().clone()).or_default() += sum;
            }
        }
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Refuses `written` unless it holds the rows and every column sum this tally of what was staged holds.
    pub fn vouch(&self, written: &Self) -> Result<(), TallyMismatch> {
        if self.rows != written.rows {
            return Err(TallyMismatch::Rows {
                staged: self.rows,
                written: written.rows,
            });
        }
        let columns: std::collections::BTreeSet<&String> =
            self.sums.keys().chain(written.sums.keys()).collect();
        for column in columns {
            let (staged, written) = (
                self.sums.get(column).copied().unwrap_or(0),
                written.sums.get(column).copied().unwrap_or(0),
            );
            if staged != written {
                return Err(TallyMismatch::Sum {
                    column: column.clone(),
                    staged,
                    written,
                });
            }
        }
        Ok(())
    }
}

fn parquet_error(error: impl std::fmt::Display) -> TicksError {
    TicksError::Parquet {
        reason: error.to_string(),
    }
}

fn nanoseconds(stamp: Option<chrono::DateTime<chrono::Utc>>) -> Option<i64> {
    stamp.and_then(|stamp| stamp.timestamp_nanos_opt())
}

fn texts<'a>(values: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(values.collect::<StringArray>())
}

fn counts(values: impl Iterator<Item = Option<Millionths>>) -> ArrayRef {
    let mut builder = Int64Builder::new();
    values.for_each(|value| builder.append_option(value.map(Millionths::value)));
    Arc::new(builder.finish())
}

fn instants(values: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    let mut builder = TimestampNanosecondBuilder::new().with_timezone("UTC");
    values.for_each(|value| builder.append_option(value));
    Arc::new(builder.finish())
}

fn letter_lists<'a>(values: impl Iterator<Item = Option<&'a Vec<String>>>) -> ArrayRef {
    let mut builder = ListBuilder::new(StringBuilder::new());
    for value in values {
        match value {
            Some(letters) => {
                letters
                    .iter()
                    .for_each(|letter| builder.values().append_value(letter));
                builder.append(true);
            }
            None => builder.append(false),
        }
    }
    Arc::new(builder.finish())
}

/// Alpaca's quotes as a batch of the family's columns.
pub fn quote_batch(ticks: &[AlpacaQuoteTick]) -> RecordBatch {
    let columns = vec![
        texts(ticks.iter().map(|tick| Some(tick.ticker.as_str()))),
        instants(ticks.iter().map(|tick| nanoseconds(tick.timestamp))),
        counts(ticks.iter().map(|tick| tick.bid_price)),
        counts(ticks.iter().map(|tick| tick.bid_size)),
        counts(ticks.iter().map(|tick| tick.ask_price)),
        counts(ticks.iter().map(|tick| tick.ask_size)),
        texts(ticks.iter().map(|tick| tick.bid_exchange.as_deref())),
        texts(ticks.iter().map(|tick| tick.ask_exchange.as_deref())),
        letter_lists(ticks.iter().map(|tick| tick.conditions.as_ref())),
        texts(ticks.iter().map(|tick| tick.tape.as_deref())),
    ];
    RecordBatch::try_new(
        Arc::new(schema(TickKind::Quotes, TickProvider::Alpaca)),
        columns,
    )
    .expect("the columns are built to the schema")
}

/// Alpaca's trades as a batch of the family's columns.
pub fn trade_batch(ticks: &[AlpacaTradeTick]) -> RecordBatch {
    let mut ids = UInt64Builder::new();
    ticks.iter().for_each(|tick| ids.append_option(tick.id));
    let columns = vec![
        texts(ticks.iter().map(|tick| Some(tick.ticker.as_str()))),
        instants(ticks.iter().map(|tick| nanoseconds(tick.timestamp))),
        counts(ticks.iter().map(|tick| tick.price)),
        counts(ticks.iter().map(|tick| tick.size)),
        letter_lists(ticks.iter().map(|tick| tick.conditions.as_ref())),
        texts(ticks.iter().map(|tick| tick.exchange.as_deref())),
        texts(ticks.iter().map(|tick| tick.tape.as_deref())),
        Arc::new(ids.finish()),
        texts(ticks.iter().map(|tick| tick.update.as_deref())),
    ];
    RecordBatch::try_new(
        Arc::new(schema(TickKind::Trades, TickProvider::Alpaca)),
        columns,
    )
    .expect("the columns are built to the schema")
}

/// Refuses a batch unless its columns are exactly `expected`'s.
fn conforming(batch: &RecordBatch, expected: &Schema) -> Result<(), TicksError> {
    match batch.schema().fields() == expected.fields() {
        true => Ok(()),
        false => Err(TicksError::Schema {
            found: batch
                .schema()
                .fields()
                .iter()
                .map(|field| format!("{} {}", field.name(), field.data_type()))
                .collect::<Vec<_>>()
                .join(", "),
        }),
    }
}

/// The ticker and stamp columns of a conforming batch.
fn keys(batch: &RecordBatch, provider: TickProvider) -> (&StringArray, &TimestampNanosecondArray) {
    let tickers = batch
        .column_by_name("ticker")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .expect("a conforming batch holds its tickers as text");
    let stamps = batch
        .column_by_name(stamp_column(provider))
        .and_then(|column| column.as_any().downcast_ref::<TimestampNanosecondArray>())
        .expect("a conforming batch holds its stamps as nanoseconds");
    (tickers, stamps)
}

fn stamp_at(stamps: &TimestampNanosecondArray, row: usize) -> Option<i64> {
    stamps.is_valid(row).then(|| stamps.value(row))
}

/// The batch's rows sorted by name then stamp, absent names and stamps first, ties kept in the batch's order.
pub fn sorted_by_name_then_stamp(
    batch: &RecordBatch,
    provider: TickProvider,
) -> Result<RecordBatch, TicksError> {
    let (tickers, stamps) = keys(batch, provider);
    let mut indices: Vec<u32> =
        (0..u32::try_from(batch.num_rows()).map_err(parquet_error)?).collect();
    indices.sort_by(|left, right| {
        let key = |row: u32| {
            let row = row as usize;
            (
                tickers.is_valid(row).then(|| tickers.value(row)),
                stamp_at(stamps, row),
            )
        };
        key(*left).cmp(&key(*right))
    });
    arrow_select::take::take_record_batch(batch, &UInt32Array::from(indices)).map_err(parquet_error)
}

/// The batch's rows split by the minute each row's stamp falls in, each part in the batch's order.
fn by_placement(
    batch: &RecordBatch,
    provider: TickProvider,
) -> Result<BTreeMap<Placement, RecordBatch>, TicksError> {
    let (_, stamps) = keys(batch, provider);
    let mut rows: BTreeMap<Placement, Vec<u32>> = BTreeMap::new();
    for row in 0..batch.num_rows() {
        rows.entry(Placement::of(stamp_at(stamps, row)))
            .or_default()
            .push(u32::try_from(row).map_err(parquet_error)?);
    }
    rows.into_iter()
        .map(|(placement, indices)| {
            arrow_select::take::take_record_batch(batch, &UInt32Array::from(indices))
                .map(|part| (placement, part))
                .map_err(parquet_error)
        })
        .collect()
}

fn chunk_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build()
}

/// `batches` as one compressed Parquet chunk held in memory.
fn seal(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Bytes, TicksError> {
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema.clone(), Some(chunk_properties()))
        .map_err(parquet_error)?;
    for batch in batches {
        writer.write(batch).map_err(parquet_error)?;
    }
    writer.close().map_err(parquet_error)?;
    Ok(Bytes::from(bytes))
}

fn unseal(chunk: Bytes) -> Result<Vec<RecordBatch>, TicksError> {
    ParquetRecordBatchReaderBuilder::try_new(chunk)
        .and_then(|builder| builder.build())
        .map_err(parquet_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(parquet_error)
}

/// A session's ticks of one kind gathered by minute as they arrive, in whatever order, compressed in memory until
/// every minute can be written whole; refused once the compressed bytes staged pass the cap.
pub struct MinuteStage {
    provider: TickProvider,
    schema: SchemaRef,
    pending: BTreeMap<Placement, Vec<RecordBatch>>,
    pending_rows: usize,
    chunks: BTreeMap<Placement, Vec<Bytes>>,
    staged_bytes: usize,
    seal_rows: usize,
    cap: usize,
    tally: TicksTally,
}

impl MinuteStage {
    pub fn new(kind: TickKind, provider: TickProvider) -> Self {
        Self::with_limits(kind, provider, SEAL_ROWS, STAGED_BYTES_CAP)
    }

    fn with_limits(kind: TickKind, provider: TickProvider, seal_rows: usize, cap: usize) -> Self {
        Self {
            provider,
            schema: Arc::new(schema(kind, provider)),
            pending: BTreeMap::new(),
            pending_rows: 0,
            chunks: BTreeMap::new(),
            staged_bytes: 0,
            seal_rows,
            cap,
            tally: TicksTally::default(),
        }
    }

    /// Stages a batch of the family's columns.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<(), TicksError> {
        conforming(batch, &self.schema)?;
        for (placement, part) in by_placement(batch, self.provider)? {
            self.pending_rows += part.num_rows();
            self.pending.entry(placement).or_default().push(part);
        }
        self.tally.add(batch);
        match self.pending_rows >= self.seal_rows {
            true => self.seal_pending(),
            false => Ok(()),
        }
    }

    pub fn rows(&self) -> u64 {
        self.tally.rows()
    }

    /// What every batch staged so far holds.
    pub fn tally(&self) -> &TicksTally {
        &self.tally
    }

    fn seal_pending(&mut self) -> Result<(), TicksError> {
        for (placement, batches) in std::mem::take(&mut self.pending) {
            let chunk = seal(&self.schema, &batches)?;
            self.staged_bytes += chunk.len();
            self.chunks.entry(placement).or_default().push(chunk);
        }
        self.pending_rows = 0;
        match self.staged_bytes > self.cap {
            true => Err(TicksError::OverCap {
                staged: self.staged_bytes,
                cap: self.cap,
            }),
            false => Ok(()),
        }
    }

    /// Each minute's rows whole and sorted by name then stamp, minutes in time order and the unstamped last.
    pub fn minutes(mut self) -> impl Iterator<Item = Result<(Placement, RecordBatch), TicksError>> {
        let pending = std::mem::take(&mut self.pending);
        let mut placements: BTreeMap<Placement, (Vec<Bytes>, Vec<RecordBatch>)> = BTreeMap::new();
        for (placement, chunks) in std::mem::take(&mut self.chunks) {
            placements.entry(placement).or_default().0 = chunks;
        }
        for (placement, batches) in pending {
            placements.entry(placement).or_default().1 = batches;
        }
        let (schema, provider) = (self.schema, self.provider);
        placements
            .into_iter()
            .map(move |(placement, (chunks, batches))| {
                let mut whole = Vec::new();
                for chunk in chunks {
                    whole.extend(unseal(chunk)?);
                }
                whole.extend(batches);
                let minute =
                    arrow_select::concat::concat_batches(&schema, &whole).map_err(parquet_error)?;
                Ok((placement, sorted_by_name_then_stamp(&minute, provider)?))
            })
    }
}

/// A session file being written to the family one minute at a time and uploaded in parts as it grows.
pub struct TicksWriter {
    upload: Upload,
    writer: ArrowWriter<Vec<u8>>,
    schema: SchemaRef,
    tally: TicksTally,
}

impl Bucket {
    /// Opens a session file under `key` stamped with `provenance`; finish or abort it, or its parts keep billing.
    pub async fn begin_ticks(
        &self,
        key: TicksKey,
        provenance: &Provenance,
    ) -> Result<TicksWriter, TicksError> {
        let schema = Arc::new(schema(key.kind(), key.provider()));
        let mut metadata = vec![KeyValue::new(
            LAYOUT_VERSION_KEY.to_string(),
            LAYOUT_VERSION.to_string(),
        )];
        metadata.extend(provenance.metadata());
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_max_row_group_row_count(None)
            .set_max_row_group_bytes(None)
            .set_key_value_metadata(Some(metadata))
            .build();
        let writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties))
            .map_err(parquet_error)?;
        let upload = Upload::open(self, key.into(), provenance)
            .await
            .map_err(TicksError::Upload)?;
        Ok(TicksWriter {
            upload,
            writer,
            schema,
            tally: TicksTally::default(),
        })
    }
}

impl TicksWriter {
    /// Writes one minute's rows as one row group, uploading a part once enough bytes have accumulated.
    pub async fn write_minute(&mut self, minute: &RecordBatch) -> Result<(), TicksError> {
        conforming(minute, &self.schema)?;
        self.writer.write(minute).map_err(parquet_error)?;
        self.writer.flush().map_err(parquet_error)?;
        self.tally.add(minute);
        // Taking the bytes leaves the writer's own count of what it wrote, which places the footer, unchanged.
        if self.writer.inner().len() >= PART_LENGTH {
            let part = std::mem::take(self.writer.inner_mut());
            self.upload.part(part).await.map_err(TicksError::Upload)?;
        }
        Ok(())
    }

    /// What every minute written so far holds.
    pub fn tally(&self) -> &TicksTally {
        &self.tally
    }

    /// Writes the footer and completes the object, refusing it unless stored at the length written.
    pub async fn finish(self) -> Result<Stored, TicksError> {
        let last = match self.writer.into_inner() {
            Ok(last) => last,
            Err(error) => {
                self.upload.abort().await;
                return Err(parquet_error(error));
            }
        };
        self.upload.finish(last).await.map_err(TicksError::Upload)
    }

    /// Discards the upload and its parts.
    pub async fn abort(self) {
        self.upload.abort().await;
    }
}

/// Writes every minute of `stage` under `key`, aborting the upload on any failure and before completing it when the
/// minutes written do not tally with what was staged.
pub async fn store_minutes(
    archive: &Bucket,
    key: TicksKey,
    provenance: &Provenance,
    stage: MinuteStage,
) -> Result<(Stored, TicksTally), TicksError> {
    let staged = stage.tally().clone();
    let mut writer = archive.begin_ticks(key, provenance).await?;
    for minute in stage.minutes() {
        let written = match minute {
            Ok((_, minute)) => writer.write_minute(&minute).await,
            Err(error) => Err(error),
        };
        if let Err(error) = written {
            writer.abort().await;
            return Err(error);
        }
    }
    let written = writer.tally().clone();
    if let Err(mismatch) = staged.vouch(&written) {
        writer.abort().await;
        return Err(TicksError::Tally(mismatch));
    }
    Ok((writer.finish().await?, written))
}

/// The whole session file under `key`, every byte of it billed; `None` when nothing is there.
pub async fn fetch(archive: &Bucket, key: &TicksKey) -> Result<Option<Bytes>, BucketError> {
    match archive.extent(key).await? {
        Some((length, tag)) => archive
            .get_range_billed(key, &tag, 0..length)
            .await
            .map(Some),
        None => Ok(None),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int64Type, TimestampNanosecondType};
    use chrono::{DateTime, Utc};

    use super::*;

    fn at(raw: &str) -> Option<DateTime<Utc>> {
        Some(raw.parse().unwrap())
    }

    pub(crate) fn trade(
        ticker: &str,
        timestamp: Option<DateTime<Utc>>,
        price: i64,
    ) -> AlpacaTradeTick {
        AlpacaTradeTick {
            ticker: ticker.to_string(),
            timestamp,
            price: Some(Millionths::from_scaled("price", i128::from(price)).unwrap()),
            size: Some(Millionths::from_scaled("size", 100_000_000).unwrap()),
            conditions: Some(vec!["@".to_string()]),
            exchange: Some("V".to_string()),
            tape: Some("C".to_string()),
            id: Some(1),
            update: None,
        }
    }

    fn tickers_and_prices(batch: &RecordBatch) -> Vec<(String, i64)> {
        let tickers = batch.column_by_name("ticker").unwrap().as_string::<i32>();
        let prices = batch
            .column_by_name("price")
            .unwrap()
            .as_primitive::<Int64Type>();
        (0..batch.num_rows())
            .map(|row| (tickers.value(row).to_string(), prices.value(row)))
            .collect()
    }

    /// Each minute comes out whole, minutes in time order, rows by name then stamp, and the unstamped last, whether the
    /// rows were sealed into chunks or still pending.
    #[test]
    fn test_the_stage_yields_each_minute_whole_and_sorted_by_name_then_stamp() {
        let rows = [
            trade("BBB", at("2026-12-04T14:31:05Z"), 1),
            trade("AAA", at("2026-12-04T14:30:59Z"), 2),
            trade("BBB", at("2026-12-04T14:30:01Z"), 3),
            trade("AAA", None, 4),
            trade("AAA", at("2026-12-04T14:30:00Z"), 5),
            trade("BBB", at("2026-12-04T14:30:01Z"), 6),
            trade("AAA", at("2026-12-04T14:31:00Z"), 7),
        ];
        for seal_rows in [1, 3, 100] {
            let mut stage = MinuteStage::with_limits(
                TickKind::Trades,
                TickProvider::Alpaca,
                seal_rows,
                usize::MAX,
            );
            for chunk in rows.chunks(2) {
                stage.push(&trade_batch(chunk)).unwrap();
            }
            assert_eq!(stage.rows(), 7);
            let minutes: Vec<(Placement, Vec<(String, i64)>)> = stage
                .minutes()
                .map(|minute| {
                    minute.map(|(placement, batch)| (placement, tickers_and_prices(&batch)))
                })
                .collect::<Result<_, _>>()
                .unwrap();
            let pair = |ticker: &str, price| (ticker.to_string(), price);
            assert_eq!(
                minutes
                    .iter()
                    .map(|(_, rows)| rows.clone())
                    .collect::<Vec<_>>(),
                [
                    vec![
                        pair("AAA", 5),
                        pair("AAA", 2),
                        pair("BBB", 3),
                        pair("BBB", 6)
                    ],
                    vec![pair("AAA", 7), pair("BBB", 1)],
                    vec![pair("AAA", 4)],
                ],
                "sealing every {seal_rows} rows"
            );
            assert_eq!(minutes[2].0, Placement::Unstamped);
        }
    }

    /// A tally counts rows and sums only the price and size columns, and every minute taken back tallies as staged.
    #[test]
    fn test_the_minutes_tally_as_staged() {
        let mut stage = MinuteStage::new(TickKind::Trades, TickProvider::Alpaca);
        stage
            .push(&trade_batch(&[
                trade("AAA", at("2026-12-04T14:30:00Z"), 1_500_000),
                trade("BBB", at("2026-12-04T14:31:00Z"), 2_000_000),
                trade("AAA", None, 7),
            ]))
            .unwrap();
        let staged = stage.tally().clone();
        assert_eq!(
            staged,
            TicksTally {
                rows: 3,
                sums: BTreeMap::from([
                    ("price".to_string(), 3_500_007),
                    ("size".to_string(), 300_000_000),
                ]),
            }
        );
        let mut written = TicksTally::default();
        for minute in stage.minutes() {
            written.add(&minute.unwrap().1);
        }
        assert_eq!(staged.vouch(&written), Ok(()));
    }

    /// A count held as the same integer type as the millionths, and a null price, add nothing to any sum.
    #[test]
    fn test_a_tally_skips_counts_and_nulls() {
        let schema = Arc::new(schema(TickKind::Trades, TickProvider::Massive));
        let integers = |values: [Option<i64>; 2]| -> ArrayRef {
            Arc::new(arrow_array::Int64Array::from(values.to_vec()))
        };
        let columns = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "price" => integers([Some(10), None]),
                "size" => integers([Some(3), Some(4)]),
                "sequence_number" => integers([Some(1_000), Some(2_000)]),
                _ => arrow_array::new_null_array(field.data_type(), 2),
            })
            .collect();
        let mut tally = TicksTally::default();
        tally.add(&RecordBatch::try_new(schema, columns).unwrap());
        assert_eq!(
            tally,
            TicksTally {
                rows: 2,
                sums: BTreeMap::from([("price".to_string(), 10), ("size".to_string(), 7)]),
            }
        );
    }

    /// A tally that differs is refused by the rows first, then by the first column whose sums differ, both named.
    #[test]
    fn test_a_tally_that_differs_is_refused_with_both_numbers() {
        let tally = |rows, price| TicksTally {
            rows,
            sums: BTreeMap::from([("price".to_string(), price), ("size".to_string(), 5)]),
        };
        assert_eq!(
            tally(3, 10).vouch(&tally(2, 10)),
            Err(TallyMismatch::Rows {
                staged: 3,
                written: 2
            })
        );
        assert_eq!(
            tally(3, 10).vouch(&tally(3, 11)),
            Err(TallyMismatch::Sum {
                column: "price".to_string(),
                staged: 10,
                written: 11
            })
        );
        let mut missing = tally(3, 10);
        missing.sums.remove("size");
        assert_eq!(
            tally(3, 10).vouch(&missing),
            Err(TallyMismatch::Sum {
                column: "size".to_string(),
                staged: 5,
                written: 0
            })
        );
    }

    /// The stage refuses once its compressed chunks pass the cap, naming both numbers.
    #[test]
    fn test_the_stage_refuses_past_its_cap_with_the_bytes_staged() {
        let mut stage = MinuteStage::with_limits(TickKind::Trades, TickProvider::Alpaca, 1, 10);
        let refused = stage.push(&trade_batch(&[trade("AAA", at("2026-12-04T14:30:00Z"), 1)]));
        assert!(
            matches!(refused, Err(TicksError::OverCap { staged, cap: 10 }) if staged > 10),
            "{refused:?}"
        );
    }

    #[test]
    fn test_a_batch_of_another_provider_is_refused() {
        let mut stage = MinuteStage::new(TickKind::Quotes, TickProvider::Alpaca);
        assert!(matches!(
            stage.push(&trade_batch(&[trade("AAA", at("2026-12-04T14:30:00Z"), 1)])),
            Err(TicksError::Schema { .. })
        ));
    }

    /// Every stamp is stored as a UTC instant at the nanosecond, the column a reader takes the minute from.
    #[test]
    fn test_a_stamp_is_stored_as_a_utc_nanosecond() {
        let batch = trade_batch(&[trade("AAA", at("2026-12-04T14:30:00.123456789Z"), 1)]);
        let stamps = batch
            .column_by_name("timestamp")
            .unwrap()
            .as_primitive::<TimestampNanosecondType>();
        assert_eq!(stamps.value(0), 1_796_394_600_123_456_789);
        assert_eq!(stamps.timezone(), Some("UTC"));
    }
}
