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
use crate::common::market::ticks::{
    AlpacaQuoteTick, AlpacaTradeTick, Millionths, Placement, RefusedCasts,
};
use crate::common::storage::{Key, ScratchTicksKey, TickKind, TickProvider, TicksKey};

pub mod scratch;

/// The layout every session file of the family is written under.
pub(crate) const LAYOUT_VERSION: &str = "1";

/// The length the written bytes reach before they are uploaded as a part.
const PART_LENGTH: usize = 64 * 1024 * 1024;

/// Rows staged uncompressed before every minute's are sealed into a compressed chunk.
const SEAL_ROWS: usize = 1 << 23;

/// The most compressed bytes a session may stage before it is refused: 24 GiB.
pub const STAGED_BYTES_CAP: usize = 24 << 30;

/// The column each row's SIP stamp is stored in, which places it in its minute.
pub fn stamp_column(provider: TickProvider) -> &'static str {
    match provider {
        TickProvider::Massive => "sip_timestamp",
        TickProvider::Alpaca => "timestamp",
    }
}

/// What a column of the family holds, which sets its stored type and whether a tally sums it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Text,
    /// A price or size counted in millionths, which a tally sums.
    Millionths,
    /// A UTC instant at the nanosecond.
    Instant,
    /// A count the vendor keeps, such as a sequence number, never summed.
    Count,
    /// A list of condition letters.
    Letters,
    /// An unsigned trade id.
    Id,
}

impl ColumnKind {
    fn data_type(self) -> DataType {
        match self {
            Self::Text => DataType::Utf8,
            Self::Millionths | Self::Count => DataType::Int64,
            Self::Instant => DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            Self::Letters => DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            Self::Id => DataType::UInt64,
        }
    }
}

/// One column of a ticks file: its name and what it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column {
    pub name: &'static str,
    pub kind: ColumnKind,
}

const fn column(name: &'static str, kind: ColumnKind) -> Column {
    Column { name, kind }
}

use ColumnKind::{Count, Id, Instant, Letters, Millionths as Scaled, Text};

const ALPACA_QUOTES: [Column; 10] = [
    column("ticker", Text),
    column("timestamp", Instant),
    column("bid_price", Scaled),
    column("bid_size", Scaled),
    column("ask_price", Scaled),
    column("ask_size", Scaled),
    column("bid_exchange", Text),
    column("ask_exchange", Text),
    column("conditions", Letters),
    column("tape", Text),
];

const ALPACA_TRADES: [Column; 9] = [
    column("ticker", Text),
    column("timestamp", Instant),
    column("price", Scaled),
    column("size", Scaled),
    column("conditions", Letters),
    column("exchange", Text),
    column("tape", Text),
    column("id", Id),
    column("update", Text),
];

const MASSIVE_QUOTES: [Column; 14] = [
    column("ticker", Text),
    column("ask_exchange", Text),
    column("ask_price", Scaled),
    column("ask_size", Scaled),
    column("bid_exchange", Text),
    column("bid_price", Scaled),
    column("bid_size", Scaled),
    column("conditions", Text),
    column("indicators", Text),
    column("participant_timestamp", Instant),
    column("sequence_number", Count),
    column("sip_timestamp", Instant),
    column("tape", Text),
    column("trf_timestamp", Instant),
];

const MASSIVE_TRADES: [Column; 13] = [
    column("ticker", Text),
    column("conditions", Text),
    column("correction", Text),
    column("exchange", Text),
    column("id", Text),
    column("participant_timestamp", Instant),
    column("price", Scaled),
    column("sequence_number", Count),
    column("sip_timestamp", Instant),
    column("size", Scaled),
    column("tape", Text),
    column("trf_id", Text),
    column("trf_timestamp", Instant),
];

/// The columns of a provider's ticks of `kind`, in the order its vendor serves them.
pub fn columns(kind: TickKind, provider: TickProvider) -> &'static [Column] {
    match (kind, provider) {
        (TickKind::Quotes, TickProvider::Alpaca) => &ALPACA_QUOTES,
        (TickKind::Trades, TickProvider::Alpaca) => &ALPACA_TRADES,
        (TickKind::Quotes, TickProvider::Massive) => &MASSIVE_QUOTES,
        (TickKind::Trades, TickProvider::Massive) => &MASSIVE_TRADES,
    }
}

/// The exact schema of `columns(kind, provider)`; every column may be null, since a row is kept whatever it omits.
pub fn schema(kind: TickKind, provider: TickProvider) -> Schema {
    Schema::new(
        columns(kind, provider)
            .iter()
            .map(|column| Field::new(column.name, column.kind.data_type(), true))
            .collect::<Vec<_>>(),
    )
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
    /// The stored file could not be read back, so it is left in place unverified.
    #[error("the stored file was not read back: {0}")]
    ReadBack(BucketError),
    /// The stored file's footer is not the rows written; `deleted` is false when the object remains.
    #[error("the stored footer {footer} where {written} rows were written; deleted: {deleted}")]
    Stored {
        footer: StoredFooter,
        written: u64,
        deleted: bool,
    },
}

/// What a stored session file's footer was read back as.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoredFooter {
    #[error("counts {0} rows")]
    Rows(i64),
    #[error("is unreadable: {reason}")]
    Unreadable { reason: String },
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

impl TicksTally {
    /// Counts `batch`'s rows and adds the values of each of `columns` that holds millionths, an absent value adding
    /// nothing; `batch` must hold `columns`, as a conforming batch does. A batch of no rows adds nothing, so a tally
    /// does not depend on how its rows were split into batches.
    pub fn add(&mut self, batch: &RecordBatch, columns: &[Column]) {
        if batch.num_rows() == 0 {
            return;
        }
        self.rows += batch.num_rows() as u64;
        for column in columns {
            match column.kind {
                ColumnKind::Millionths => {
                    let sum: i128 = batch
                        .column_by_name(column.name)
                        .expect("a conforming batch holds every column")
                        .as_primitive::<Int64Type>()
                        .iter()
                        .flatten()
                        .map(i128::from)
                        .sum();
                    *self.sums.entry(column.name.to_string()).or_default() += sum;
                }
                ColumnKind::Text
                | ColumnKind::Instant
                | ColumnKind::Count
                | ColumnKind::Letters
                | ColumnKind::Id => {}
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
    columns: &'static [Column],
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
            columns: columns(kind, provider),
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
        self.tally.add(batch, self.columns);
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

/// Where a session file's minutes go, one row group each, then completed or abandoned.
pub(crate) trait MinuteSink {
    type Finished;

    async fn write_minute(&mut self, minute: &RecordBatch) -> Result<(), TicksError>;

    /// What every minute written so far holds.
    fn tally(&self) -> &TicksTally;

    async fn finish(self) -> Result<Self::Finished, TicksError>;

    async fn abort(self);
}

/// Writes every minute of `stage` to `sink`, abandoning it on any failure and before completing it when the minutes
/// written do not tally with what was staged.
pub(crate) async fn write_minutes<Sink: MinuteSink>(
    mut sink: Sink,
    stage: MinuteStage,
) -> Result<(Sink::Finished, TicksTally), TicksError> {
    let staged = stage.tally().clone();
    for minute in stage.minutes() {
        let written = match minute {
            Ok((_, minute)) => sink.write_minute(&minute).await,
            Err(error) => Err(error),
        };
        if let Err(error) = written {
            sink.abort().await;
            return Err(error);
        }
    }
    let written = sink.tally().clone();
    if let Err(mismatch) = staged.vouch(&written) {
        sink.abort().await;
        return Err(TicksError::Tally(mismatch));
    }
    Ok((sink.finish().await?, written))
}

/// A session file being written to the family one minute at a time and uploaded in parts as it grows.
pub struct TicksWriter {
    archive: Bucket,
    key: TicksKey,
    upload: Upload,
    writer: ArrowWriter<Vec<u8>>,
    schema: SchemaRef,
    tally: TicksTally,
}

/// The metadata key a session file names how many values of each column did not cast under.
pub(crate) const REFUSED_CASTS_KEY: &str = "fund.refused_casts";

impl Bucket {
    /// Opens a session file under `key` stamped with `provenance` and the values `refused` counts as stored absent;
    /// finish or abort it, or its parts keep billing.
    pub async fn begin_ticks(
        &self,
        key: TicksKey,
        provenance: &Provenance,
        refused: &RefusedCasts,
    ) -> Result<TicksWriter, TicksError> {
        let schema = Arc::new(schema(key.kind(), key.provider()));
        let mut metadata = vec![
            KeyValue::new(LAYOUT_VERSION_KEY.to_string(), LAYOUT_VERSION.to_string()),
            KeyValue::new(
                REFUSED_CASTS_KEY.to_string(),
                serde_json::to_string(refused).expect("counts by column serialize"),
            ),
        ];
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
            archive: self.clone(),
            key,
            upload,
            writer,
            schema,
            tally: TicksTally::default(),
        })
    }
}

/// The footer of the session file stored under `key`, read from its tail alone at a few billed kilobytes; refused only
/// when a read fails.
pub async fn stored_footer(archive: &Bucket, key: &TicksKey) -> Result<StoredFooter, BucketError> {
    match archive.extent(key).await? {
        Some((length, tag)) => {
            footer_of(length, async |range| {
                archive.get_range_billed(key, &tag, range).await
            })
            .await
        }
        None => Ok(StoredFooter::Unreadable {
            reason: "the file is gone".to_string(),
        }),
    }
}

/// The footer of the scratch file under `key`, read from its tail alone; refused only when a read fails.
pub async fn scratch_footer(
    source: &Bucket,
    key: &ScratchTicksKey,
) -> Result<StoredFooter, BucketError> {
    match source.extent(key).await? {
        Some((length, tag)) => {
            footer_of(length, async |range| {
                source.get_range(key, &tag, range).await
            })
            .await
        }
        None => Ok(StoredFooter::Unreadable {
            reason: "the file is gone".to_string(),
        }),
    }
}

/// The footer of a file of `length` bytes, its tail and then its metadata fetched with `read`.
async fn footer_of(
    length: u64,
    read: impl AsyncFn(std::ops::Range<u64>) -> Result<Bytes, BucketError>,
) -> Result<StoredFooter, BucketError> {
    let Some(tail_start) = length.checked_sub(FOOTER_TAIL) else {
        return Ok(StoredFooter::Unreadable {
            reason: format!("{length} bytes hold no footer"),
        });
    };
    let tail = read(tail_start..length).await?;
    let span = match metadata_span(length, &tail) {
        Ok(span) => span,
        Err(reason) => return Ok(StoredFooter::Unreadable { reason }),
    };
    let metadata = read(span).await?;
    Ok(match rows_in(&metadata) {
        Ok(rows) => StoredFooter::Rows(rows),
        Err(reason) => StoredFooter::Unreadable { reason },
    })
}

/// The bytes a Parquet file ends with: its metadata's length and the magic.
const FOOTER_TAIL: u64 = 8;

/// Where a file of `length` bytes holds its metadata, read from the `tail` it ends with.
fn metadata_span(length: u64, tail: &[u8]) -> Result<std::ops::Range<u64>, String> {
    let (size, magic) = match tail {
        [size @ .., m0, m1, m2, m3] if size.len() == 4 => (size, [*m0, *m1, *m2, *m3]),
        _ => return Err(format!("a tail of {} bytes", tail.len())),
    };
    if &magic != b"PAR1" {
        return Err("the file does not end as Parquet".to_string());
    }
    let size = u64::from(u32::from_le_bytes(size.try_into().expect("four bytes")));
    let end = length
        .checked_sub(FOOTER_TAIL)
        .ok_or_else(|| format!("{length} bytes hold no footer"))?;
    end.checked_sub(size)
        .map(|start| start..end)
        .ok_or_else(|| format!("a footer of {size} bytes in {length}"))
}

/// The row count a file's metadata records.
fn rows_in(metadata: &[u8]) -> Result<i64, String> {
    parquet::file::metadata::ParquetMetaDataReader::decode_metadata(metadata)
        .map(|metadata| metadata.file_metadata().num_rows())
        .map_err(|error| error.to_string())
}

impl MinuteSink for TicksWriter {
    type Finished = Stored;

    /// Writes one minute's rows as one row group, uploading a part once enough bytes have accumulated.
    async fn write_minute(&mut self, minute: &RecordBatch) -> Result<(), TicksError> {
        conforming(minute, &self.schema)?;
        self.writer.write(minute).map_err(parquet_error)?;
        self.writer.flush().map_err(parquet_error)?;
        self.tally
            .add(minute, columns(self.key.kind(), self.key.provider()));
        // Taking the bytes leaves the writer's own count of what it wrote, which places the footer, unchanged.
        if self.writer.inner().len() >= PART_LENGTH {
            let part = std::mem::take(self.writer.inner_mut());
            self.upload.part(part).await.map_err(TicksError::Upload)?;
        }
        Ok(())
    }

    fn tally(&self) -> &TicksTally {
        &self.tally
    }

    /// Writes the footer and completes the object, then reads the stored footer's row count back and deletes the
    /// object when it is not the count written; a read that fails leaves the object in place and refuses.
    async fn finish(self) -> Result<Stored, TicksError> {
        let Self {
            archive,
            key,
            upload,
            writer,
            tally,
            ..
        } = self;
        let last = match writer.into_inner() {
            Ok(last) => last,
            Err(error) => {
                upload.abort().await;
                return Err(parquet_error(error));
            }
        };
        let stored = upload.finish(last).await.map_err(TicksError::Upload)?;
        let footer = stored_footer(&archive, &key)
            .await
            .map_err(TicksError::ReadBack)?;
        let whole = match &footer {
            StoredFooter::Rows(rows) => u64::try_from(*rows) == Ok(tally.rows()),
            StoredFooter::Unreadable { .. } => false,
        };
        if whole {
            return Ok(stored);
        }
        let deleted = match archive.delete(&key).await {
            Ok(()) => true,
            Err(error) => {
                tracing::error!(path = %Key::from(key).path(), %error, "A file whose footer disagrees was not deleted");
                false
            }
        };
        Err(TicksError::Stored {
            footer,
            written: tally.rows(),
            deleted,
        })
    }

    /// Discards the upload and its parts.
    async fn abort(self) {
        self.upload.abort().await;
    }
}

/// Writes every minute of `stage` under `key` as `write_minutes` does, its footer naming the values `refused` counts.
pub async fn store_minutes(
    archive: &Bucket,
    key: TicksKey,
    provenance: &Provenance,
    refused: &RefusedCasts,
    stage: MinuteStage,
) -> Result<(Stored, TicksTally), TicksError> {
    let writer = archive.begin_ticks(key, provenance, refused).await?;
    write_minutes(writer, stage).await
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
    use proptest::prelude::*;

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
            written.add(&minute.unwrap().1, &ALPACA_TRADES);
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
        tally.add(
            &RecordBatch::try_new(schema, columns).unwrap(),
            &MASSIVE_TRADES,
        );
        assert_eq!(
            tally,
            TicksTally {
                rows: 2,
                sums: BTreeMap::from([("price".to_string(), 10), ("size".to_string(), 7)]),
            }
        );
    }

    /// A file's row count is read from its tail and metadata alone, and a tail that is not Parquet's is refused.
    #[test]
    fn test_a_footer_reads_back_its_row_count() {
        let batch = trade_batch(&[
            trade("AAA", at("2026-12-04T14:30:00Z"), 1),
            trade("BBB", at("2026-12-04T14:31:00Z"), 2),
            trade("CCC", None, 3),
        ]);
        let file = seal(&batch.schema(), &[batch]).unwrap();
        let length = file.len() as u64;
        let tail = &file[file.len() - 8..];
        let span = metadata_span(length, tail).unwrap();
        assert_eq!(span.end, length - 8);
        assert_eq!(
            rows_in(&file[span.start as usize..span.end as usize]),
            Ok(3)
        );
        assert!(rows_in(&file[span.start as usize + 1..span.end as usize]).is_err());
        assert!(metadata_span(length, b"\x10\0\0\0PAR2").is_err());
        assert!(metadata_span(4, b"\xff\0\0\0PAR1").is_err());
    }

    /// What a test sink was asked to do, in order.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Call {
        Write,
        Finish,
        Abort,
    }

    /// A sink that records each call and refuses its `fail_at`th write, or under-counts every minute's rows.
    struct Recording {
        calls: std::rc::Rc<std::cell::RefCell<Vec<Call>>>,
        fail_at: Option<usize>,
        drops_a_row: bool,
        tally: TicksTally,
    }

    impl MinuteSink for Recording {
        type Finished = ();

        async fn write_minute(&mut self, minute: &RecordBatch) -> Result<(), TicksError> {
            let writes = self
                .calls
                .borrow()
                .iter()
                .filter(|call| **call == Call::Write)
                .count();
            self.calls.borrow_mut().push(Call::Write);
            if self.fail_at == Some(writes) {
                return Err(TicksError::Parquet {
                    reason: "an injected write failure".to_string(),
                });
            }
            let kept = match self.drops_a_row {
                true => minute.slice(0, minute.num_rows().saturating_sub(1)),
                false => minute.clone(),
            };
            self.tally.add(&kept, &ALPACA_TRADES);
            Ok(())
        }

        fn tally(&self) -> &TicksTally {
            &self.tally
        }

        async fn finish(self) -> Result<(), TicksError> {
            self.calls.borrow_mut().push(Call::Finish);
            Ok(())
        }

        async fn abort(self) {
            self.calls.borrow_mut().push(Call::Abort);
        }
    }

    /// A failed write, or minutes that do not tally with the stage, abandon the sink and never finish it.
    #[test]
    fn test_a_failed_or_short_write_aborts_and_never_finishes() {
        let staged = || {
            let mut stage = MinuteStage::new(TickKind::Trades, TickProvider::Alpaca);
            stage
                .push(&trade_batch(&[
                    trade("AAA", at("2026-12-04T14:30:00Z"), 1),
                    trade("AAA", at("2026-12-04T14:31:00Z"), 2),
                    trade("AAA", at("2026-12-04T14:32:00Z"), 3),
                ]))
                .unwrap();
            stage
        };
        let run = |fail_at, drops_a_row| {
            let calls = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
            let sink = Recording {
                calls: calls.clone(),
                fail_at,
                drops_a_row,
                tally: TicksTally::default(),
            };
            let outcome = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(write_minutes(sink, staged()))
                .map(|_| ());
            let calls = calls.borrow().clone();
            (outcome, calls)
        };
        let (outcome, calls) = run(Some(1), false);
        assert!(
            matches!(outcome, Err(TicksError::Parquet { .. })),
            "{outcome:?}"
        );
        assert_eq!(calls, [Call::Write, Call::Write, Call::Abort]);
        let (outcome, calls) = run(None, true);
        assert_eq!(
            outcome,
            Err(TicksError::Tally(TallyMismatch::Rows {
                staged: 3,
                written: 0
            }))
        );
        assert_eq!(calls, [Call::Write, Call::Write, Call::Write, Call::Abort]);
        let (outcome, calls) = run(None, false);
        assert_eq!(outcome, Ok(()));
        assert_eq!(calls, [Call::Write, Call::Write, Call::Write, Call::Finish]);
    }

    fn any_trade() -> impl Strategy<Value = AlpacaTradeTick> {
        (
            prop::sample::select(vec!["AAA", "BBB", "CCC"]),
            prop::option::of(0_i64..600),
            prop::option::of(-1_000_000_i64..1_000_000_000),
            prop::option::of(0_i64..10_000_000_000),
        )
            .prop_map(|(ticker, seconds, price, size)| AlpacaTradeTick {
                ticker: ticker.to_string(),
                timestamp: seconds.map(|seconds| {
                    at("2026-12-04T14:30:00Z").unwrap() + chrono::TimeDelta::seconds(seconds)
                }),
                price: price
                    .map(|price| Millionths::from_scaled("price", i128::from(price)).unwrap()),
                size: size.map(|size| Millionths::from_scaled("size", i128::from(size)).unwrap()),
                conditions: None,
                exchange: None,
                tape: None,
                id: None,
                update: None,
            })
    }

    proptest! {
        /// The minutes a stage gives back hold exactly what was staged, however the batches arrive and however
        /// often the stage seals: the law the writer's tally check leans on.
        #[test]
        fn property_the_minutes_tally_as_staged(
            batches in prop::collection::vec(prop::collection::vec(any_trade(), 0..20), 0..6),
            seal_rows in 1_usize..40,
        ) {
            let mut stage = MinuteStage::with_limits(TickKind::Trades, TickProvider::Alpaca, seal_rows, usize::MAX);
            for batch in &batches {
                stage.push(&trade_batch(batch)).unwrap();
            }
            let staged = stage.tally().clone();
            let minutes: Vec<RecordBatch> = stage
                .minutes()
                .map(|minute| minute.map(|(_, batch)| batch))
                .collect::<Result<_, _>>()
                .unwrap();
            let family = Arc::new(schema(TickKind::Trades, TickProvider::Alpaca));
            let mut whole = TicksTally::default();
            whole.add(&arrow_select::concat::concat_batches(&family, &minutes).unwrap(), &ALPACA_TRADES);
            prop_assert_eq!(staged, whole);
        }
    }

    /// The part length, the seal threshold and the staging cap, written out in bytes and rows.
    #[test]
    fn test_the_size_constants_are_the_declared_amounts() {
        assert_eq!(PART_LENGTH, 67_108_864);
        assert_eq!(SEAL_ROWS, 8_388_608);
        assert_eq!(STAGED_BYTES_CAP, 25_769_803_776);
    }

    /// Chunks are compressed with zstd at level 1, where a default writer would compress nothing.
    #[test]
    fn test_chunks_are_compressed_with_zstd() {
        let column = parquet::schema::types::ColumnPath::from("price");
        assert_eq!(
            chunk_properties().compression(&column),
            Compression::ZSTD(ZstdLevel::try_new(1).unwrap())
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
