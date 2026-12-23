//! Stratified sample reads and their forward labels streamed as separate Parquet files keyed on `(ticker, session,
//! quote_number, at)`, so no sampled row waits in memory for its close label and no forward value enters the features.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Write;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use strum::IntoEnumIterator;

use crate::common::book::Side;
use crate::common::cost::FillBound;
use crate::common::cost::SignedBasisPoints;
use crate::common::fold::event::EventNumber;
use crate::common::fold::read::{Feature, Read};
use crate::common::laboratory::entry::{ExitUnread, Resting, RestingLabels, UnknownCause};
use crate::common::laboratory::forward::{
    AtHorizon, CloseMismatch, CloseQuote, ExitCauseKind, Forward, IndexAtRead, Labeled, close_label,
};
use crate::common::laboratory::sample::Inclusion;
use crate::common::market::quote_bars::StandingQuote;
use crate::common::market::{Price, Shares, Symbol};
use crate::common::time::SessionDate;

/// The default rows a batch holds before it is encoded, bounding what is kept unencoded.
pub const BATCH_ROWS: NonZeroUsize = NonZeroUsize::new(65_536).expect("non-zero");

/// Why a sample or label Parquet file was not written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WriteRefusal {
    #[error("the feature list repeats `{column}`")]
    DuplicateFeature { column: String },
    #[error("the instant {instant} is past the range of nanosecond timestamps")]
    TimestampOutOfRange { instant: DateTime<Utc> },
    #[error("the Parquet writer failed: {reason}")]
    Parquet { reason: String },
    #[error("a second close quote of {symbol} arrived")]
    RepeatedClose { symbol: Symbol },
    #[error("a read of {symbol} awaits a close quote that never arrived")]
    Unclosed { symbol: Symbol },
    #[error(transparent)]
    Close(#[from] CloseMismatch),
    #[error("the spilled reads did not read back: {reason}")]
    Spill { reason: String },
}

fn spill(error: impl std::fmt::Display) -> WriteRefusal {
    WriteRefusal::Spill {
        reason: error.to_string(),
    }
}

fn parquet(error: impl std::fmt::Display) -> WriteRefusal {
    WriteRefusal::Parquet {
        reason: error.to_string(),
    }
}

/// A UTC instant as zone-less nanoseconds, which DuckDB reads as `TIMESTAMP_NS` to the nanosecond, where a column
/// adjusted to UTC reads as a microsecond `TIMESTAMPTZ`.
fn instant_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, None)
}

fn nanoseconds(instant: DateTime<Utc>) -> Result<i64, WriteRefusal> {
    instant
        .timestamp_nanos_opt()
        .ok_or(WriteRefusal::TimestampOutOfRange { instant })
}

fn new_writer<W: Write + Send>(
    schema: &Arc<Schema>,
    sink: W,
) -> Result<ArrowWriter<W>, WriteRefusal> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    ArrowWriter::try_new(sink, schema.clone(), Some(properties)).map_err(parquet)
}

fn key_fields() -> [Field; 4] {
    [
        Field::new("ticker", DataType::Utf8, false),
        Field::new("session", DataType::Utf8, false),
        Field::new("quote_number", DataType::UInt64, false),
        Field::new("at", instant_type(), false),
    ]
}

fn sides_and_bounds() -> [(Side, FillBound); 4] {
    let mut pairs = Vec::with_capacity(4);
    for side in Side::iter() {
        for bound in FillBound::iter() {
            pairs.push((side, bound));
        }
    }
    pairs
        .try_into()
        .expect("two sides times two bounds is four pairs")
}

/// Buffers rows up to `batch_rows`, encodes each batch with `columns` into its sink, and finishes into the sink and a
/// row count.
struct Batched<Row, W: Write + Send> {
    schema: Arc<Schema>,
    writer: ArrowWriter<W>,
    pending: Vec<Row>,
    batch_rows: NonZeroUsize,
    rows: u64,
    columns: fn(&[Row]) -> Vec<ArrayRef>,
}

impl<Row, W: Write + Send> Batched<Row, W> {
    fn new(
        schema: Arc<Schema>,
        sink: W,
        batch_rows: NonZeroUsize,
        columns: fn(&[Row]) -> Vec<ArrayRef>,
    ) -> Result<Self, WriteRefusal> {
        let writer = new_writer(&schema, sink)?;
        Ok(Self {
            schema,
            writer,
            pending: Vec::new(),
            batch_rows,
            rows: 0,
            columns,
        })
    }

    fn push(&mut self, row: Row) -> Result<(), WriteRefusal> {
        self.pending.push(row);
        if self.pending.len() >= self.batch_rows.get() {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), WriteRefusal> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending);
        let columns = (self.columns)(&rows);
        let batch = RecordBatch::try_new(self.schema.clone(), columns).map_err(parquet)?;
        self.writer.write(&batch).map_err(parquet)?;
        self.rows += u64::try_from(rows.len()).expect("a batch's rows fit u64");
        Ok(())
    }

    fn finish(mut self) -> Result<(W, u64), WriteRefusal> {
        self.flush()?;
        let sink = self.writer.into_inner().map_err(parquet)?;
        Ok((sink, self.rows))
    }
}

/// A read's key, screen touch and feature values, the columns a sampled row and a panel row share.
struct ReadRow {
    symbol: String,
    session: String,
    quote_number: u64,
    at_nanoseconds: i64,
    bid_ticks: Option<i64>,
    ask_ticks: Option<i64>,
    bid_share_units: Option<u64>,
    ask_share_units: Option<u64>,
    quoted_at_nanoseconds: Option<i64>,
    values: Vec<Option<f64>>,
}

impl ReadRow {
    fn of(session: SessionDate, read: &Read, features: &[Feature]) -> Result<Self, WriteRefusal> {
        let (bid_ticks, ask_ticks, bid_share_units, ask_share_units, quoted_at_nanoseconds) =
            match read.touch().standing() {
                Some(standing) => (
                    Some(standing.bid().ticks()),
                    Some(standing.ask().ticks()),
                    Some(standing.bid_size().units()),
                    Some(standing.ask_size().units()),
                    Some(nanoseconds(standing.since())?),
                ),
                None => (None, None, None, None, None),
            };
        Ok(Self {
            symbol: read.symbol().as_str().to_string(),
            session: session.to_string(),
            quote_number: read.quote().get(),
            at_nanoseconds: nanoseconds(read.at())?,
            bid_ticks,
            ask_ticks,
            bid_share_units,
            ask_share_units,
            quoted_at_nanoseconds,
            values: features
                .iter()
                .map(|feature| read.features().get(*feature).ok())
                .collect(),
        })
    }
}

fn read_key_columns<'r>(rows: impl Iterator<Item = &'r ReadRow> + Clone) -> Vec<ArrayRef> {
    vec![
        Arc::new(StringArray::from_iter_values(
            rows.clone().map(|row| row.symbol.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.clone().map(|row| row.session.as_str()),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.clone().map(|row| row.quote_number),
        )),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.map(|row| row.at_nanoseconds),
        )),
    ]
}

fn read_value_columns<'r>(rows: impl Iterator<Item = &'r ReadRow> + Clone) -> Vec<ArrayRef> {
    let feature_count = rows.clone().next().map_or(0, |row| row.values.len());
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter(rows.clone().map(|row| row.bid_ticks))),
        Arc::new(Int64Array::from_iter(rows.clone().map(|row| row.ask_ticks))),
        Arc::new(UInt64Array::from_iter(
            rows.clone().map(|row| row.bid_share_units),
        )),
        Arc::new(UInt64Array::from_iter(
            rows.clone().map(|row| row.ask_share_units),
        )),
        Arc::new(TimestampNanosecondArray::from_iter(
            rows.clone().map(|row| row.quoted_at_nanoseconds),
        )),
    ];
    columns.extend((0..feature_count).map(|index| {
        Arc::new(Float64Array::from_iter(
            rows.clone().map(|row| row.values[index]),
        )) as ArrayRef
    }));
    columns
}

/// The screen touch's and `features`' fields, refusing a feature listed twice.
fn read_value_fields(features: &[Feature]) -> Result<Vec<Field>, WriteRefusal> {
    let mut seen = BTreeSet::new();
    for feature in features {
        let column = feature.column();
        if !seen.insert(column.clone()) {
            return Err(WriteRefusal::DuplicateFeature { column });
        }
    }
    let mut fields = vec![
        Field::new("screen_bid_ticks", DataType::Int64, true),
        Field::new("screen_ask_ticks", DataType::Int64, true),
        Field::new("screen_bid_share_units", DataType::UInt64, true),
        Field::new("screen_ask_share_units", DataType::UInt64, true),
        Field::new("screen_quoted_at", instant_type(), true),
    ];
    fields.extend(
        features
            .iter()
            .map(|feature| Field::new(feature.column(), DataType::Float64, true)),
    );
    Ok(fields)
}

struct SampleRow {
    read: ReadRow,
    stratum: &'static str,
    inclusion_rate: u32,
}

fn sample_columns(rows: &[SampleRow]) -> Vec<ArrayRef> {
    let reads = rows.iter().map(|row| &row.read);
    let mut columns = read_key_columns(reads.clone());
    columns.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|row| row.stratum),
    )));
    columns.push(Arc::new(UInt32Array::from_iter_values(
        rows.iter().map(|row| row.inclusion_rate),
    )));
    columns.extend(read_value_columns(reads));
    columns
}

fn panel_columns(rows: &[ReadRow]) -> Vec<ArrayRef> {
    let mut columns = read_key_columns(rows.iter());
    columns.extend(read_value_columns(rows.iter()));
    columns
}

/// Encodes sampled reads as they arrive, a batch at a time, into one Parquet file streamed to its sink.
pub struct SampleWriter<W: Write + Send> {
    features: Vec<Feature>,
    batched: Batched<SampleRow, W>,
}

impl<W: Write + Send> SampleWriter<W> {
    pub fn new(features: &[Feature], sink: W) -> Result<Self, WriteRefusal> {
        Self::with_batch_rows(features, sink, BATCH_ROWS)
    }

    pub fn with_batch_rows(
        features: &[Feature],
        sink: W,
        batch_rows: NonZeroUsize,
    ) -> Result<Self, WriteRefusal> {
        let mut fields = Vec::with_capacity(11 + features.len());
        fields.extend(key_fields());
        fields.extend([
            Field::new("stratum", DataType::Utf8, false),
            Field::new("inclusion_rate", DataType::UInt32, false),
        ]);
        fields.extend(read_value_fields(features)?);
        let schema = Arc::new(Schema::new(fields));
        let batched = Batched::new(schema, sink, batch_rows, sample_columns)?;
        Ok(Self {
            features: features.to_vec(),
            batched,
        })
    }

    pub fn push(
        &mut self,
        session: SessionDate,
        read: &Read,
        inclusion: Inclusion,
    ) -> Result<(), WriteRefusal> {
        self.batched.push(SampleRow {
            read: ReadRow::of(session, read, &self.features)?,
            stratum: inclusion.stratum().into(),
            inclusion_rate: inclusion.rate().value().get(),
        })
    }

    /// The features written, in column order.
    pub fn features(&self) -> &[Feature] {
        &self.features
    }

    /// The sink holding the whole file and how many sampled rows it holds.
    pub fn finish(self) -> Result<(W, u64), WriteRefusal> {
        self.batched.finish()
    }
}

/// Encodes panel reads as they arrive, a batch at a time, into one Parquet file streamed to its sink: a sampled row's
/// columns without the inclusion columns, since a panel read enters no stratum.
pub struct PanelWriter<W: Write + Send> {
    features: Vec<Feature>,
    batched: Batched<ReadRow, W>,
}

impl<W: Write + Send> PanelWriter<W> {
    pub fn new(features: &[Feature], sink: W) -> Result<Self, WriteRefusal> {
        Self::with_batch_rows(features, sink, BATCH_ROWS)
    }

    pub fn with_batch_rows(
        features: &[Feature],
        sink: W,
        batch_rows: NonZeroUsize,
    ) -> Result<Self, WriteRefusal> {
        let mut fields = Vec::with_capacity(9 + features.len());
        fields.extend(key_fields());
        fields.extend(read_value_fields(features)?);
        let schema = Arc::new(Schema::new(fields));
        let batched = Batched::new(schema, sink, batch_rows, panel_columns)?;
        Ok(Self {
            features: features.to_vec(),
            batched,
        })
    }

    pub fn push(&mut self, session: SessionDate, read: &Read) -> Result<(), WriteRefusal> {
        self.batched
            .push(ReadRow::of(session, read, &self.features)?)
    }

    /// The sink holding the whole file and how many panel rows it holds.
    pub fn finish(self) -> Result<(W, u64), WriteRefusal> {
        self.batched.finish()
    }
}

struct HorizonRow {
    symbol: String,
    session: String,
    quote_number: u64,
    at_nanoseconds: i64,
    horizon: String,
    exit_bid_ticks: Option<i64>,
    exit_ask_ticks: Option<i64>,
    raw: Option<f64>,
    forward_index: Option<f64>,
    net: Option<f64>,
    forward_spread: Option<f64>,
    cause: Option<&'static str>,
}

fn horizon_columns(rows: &[HorizonRow]) -> Vec<ArrayRef> {
    vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.symbol.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.session.as_str()),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| row.quote_number),
        )),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.iter().map(|row| row.at_nanoseconds),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.horizon.as_str()),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.exit_bid_ticks),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.exit_ask_ticks),
        )),
        Arc::new(Float64Array::from_iter(rows.iter().map(|row| row.raw))),
        Arc::new(Float64Array::from_iter(
            rows.iter().map(|row| row.forward_index),
        )),
        Arc::new(Float64Array::from_iter(rows.iter().map(|row| row.net))),
        Arc::new(Float64Array::from_iter(
            rows.iter().map(|row| row.forward_spread),
        )),
        Arc::new(StringArray::from_iter(rows.iter().map(|row| row.cause))),
    ]
}

struct RestingRow {
    symbol: String,
    session: String,
    quote_number: u64,
    at_nanoseconds: i64,
    window_bid_ticks: Option<i64>,
    window_ask_ticks: Option<i64>,
    filled: [Option<bool>; 4],
    fill_nanoseconds: [Option<i64>; 4],
    entry_price_ticks: [Option<i64>; 4],
}

fn resting_columns(rows: &[RestingRow]) -> Vec<ArrayRef> {
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.symbol.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.session.as_str()),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| row.quote_number),
        )),
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.iter().map(|row| row.at_nanoseconds),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.window_bid_ticks),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.window_ask_ticks),
        )),
    ];
    for index in 0..4 {
        columns.push(Arc::new(BooleanArray::from_iter(
            rows.iter().map(|row| row.filled[index]),
        )));
        columns.push(Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.fill_nanoseconds[index]),
        )));
        columns.push(Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.entry_price_ticks[index]),
        )));
    }
    columns
}

impl<W: Write + Send> Batched<HorizonRow, W> {
    fn push_horizon(
        &mut self,
        session: &str,
        forward: &Forward<AtHorizon>,
    ) -> Result<(), WriteRefusal> {
        let at_horizon = forward.label();
        let (exit_bid_ticks, exit_ask_ticks, raw, forward_index, net, forward_spread, cause) =
            match at_horizon.label() {
                Ok(label) => (
                    Some(label.exit().bid().ticks()),
                    Some(label.exit().ask().ticks()),
                    Some(label.raw().value()),
                    label.index().ok().map(SignedBasisPoints::value),
                    label.net().ok().map(SignedBasisPoints::value),
                    Some(label.spread().value()),
                    Some(ExitCauseKind::from(at_horizon.cause()).into()),
                ),
                Err(ExitUnread::PastLastRead) => (None, None, None, None, None, None, None),
            };
        self.push(HorizonRow {
            symbol: forward.symbol().as_str().to_string(),
            session: session.to_owned(),
            quote_number: forward.quote().get(),
            at_nanoseconds: nanoseconds(forward.at())?,
            horizon: at_horizon.horizon().suffix(),
            exit_bid_ticks,
            exit_ask_ticks,
            raw,
            forward_index,
            net,
            forward_spread,
            cause,
        })
    }
}

/// A read awaiting its close label, as spilled.
struct AwaitingRow {
    symbol: String,
    session: String,
    quote_number: u64,
    at_nanoseconds: i64,
    quoted_at_nanoseconds: i64,
    bid_ticks: i64,
    ask_ticks: i64,
    bid_share_units: u64,
    ask_share_units: u64,
    index_doubled_mid: Option<i64>,
}

fn awaiting_schema() -> Arc<Schema> {
    let mut fields = Vec::with_capacity(10);
    fields.extend(key_fields());
    fields.extend([
        Field::new("quoted_at", instant_type(), false),
        Field::new("bid_ticks", DataType::Int64, false),
        Field::new("ask_ticks", DataType::Int64, false),
        Field::new("bid_share_units", DataType::UInt64, false),
        Field::new("ask_share_units", DataType::UInt64, false),
        Field::new("index_doubled_mid", DataType::Int64, true),
    ]);
    Arc::new(Schema::new(fields))
}

fn awaiting_columns(rows: &[AwaitingRow]) -> Vec<ArrayRef> {
    let instants = |instant: fn(&AwaitingRow) -> i64| {
        Arc::new(TimestampNanosecondArray::from_iter_values(
            rows.iter().map(instant),
        )) as ArrayRef
    };
    vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.symbol.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.session.as_str()),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| row.quote_number),
        )),
        instants(|row| row.at_nanoseconds),
        instants(|row| row.quoted_at_nanoseconds),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|row| row.bid_ticks),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|row| row.ask_ticks),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| row.bid_share_units),
        )),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| row.ask_share_units),
        )),
        Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.index_doubled_mid),
        )),
    ]
}

/// Column `index` of a spilled batch as `A`.
fn spilled_column<A: Array + 'static>(
    batch: &RecordBatch,
    index: usize,
) -> Result<&A, WriteRefusal> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<A>()
        .ok_or_else(|| spill(format!("column {index} has another type")))
}

/// Row `row` of a spilled batch as its session and the read awaiting the close.
fn awaiting_at(
    batch: &RecordBatch,
    row: usize,
) -> Result<(String, Forward<IndexAtRead>), WriteRefusal> {
    let strings = |index| spilled_column::<StringArray>(batch, index);
    let instants = |index| spilled_column::<TimestampNanosecondArray>(batch, index);
    let signed = |index| spilled_column::<Int64Array>(batch, index);
    let unsigned = |index| spilled_column::<UInt64Array>(batch, index);
    let ticks = |index| Price::from_ticks(signed(index)?.value(row)).map_err(spill);
    let quote_number =
        NonZeroU64::new(unsigned(2)?.value(row)).ok_or_else(|| spill("a quote number is zero"))?;
    let touch = StandingQuote::new(
        DateTime::from_timestamp_nanos(instants(4)?.value(row)),
        ticks(5)?,
        ticks(6)?,
        Shares::from_units(unsigned(7)?.value(row)),
        Shares::from_units(unsigned(8)?.value(row)),
    )
    .map_err(spill)?;
    let index = signed(9)?;
    let awaiting = Forward::awaiting(
        Symbol::new(strings(0)?.value(row)).map_err(spill)?,
        EventNumber::new(quote_number),
        DateTime::from_timestamp_nanos(instants(3)?.value(row)),
        touch,
        IndexAtRead::new(index.is_valid(row).then(|| index.value(row))),
    );
    Ok((strings(1)?.value(row).to_string(), awaiting))
}

/// The two Parquet files a `LabelWriter` produces: one row per resolved `(read, horizon)`, and one per resting window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenLabels<W, R = W> {
    pub horizons: (W, u64),
    pub resting: (R, u64),
}

/// Encodes forward labels as each probe resolves, into one Parquet file for horizon labels and one for resting labels;
/// reads awaiting the close spill to a local file, joined to their names' close quotes as it finishes.
pub struct LabelWriter<W: Write + Send, R: Write + Send = W> {
    horizons: Batched<HorizonRow, W>,
    resting: Batched<RestingRow, R>,
    awaiting: Batched<AwaitingRow, File>,
    /// Each name's close quote, keyed by its session as the spill writes it so one writer may span sessions.
    closes: BTreeMap<(String, Symbol), CloseQuote>,
    batch_rows: NonZeroUsize,
}

impl<W: Write + Send, R: Write + Send> LabelWriter<W, R> {
    /// A writer streaming to `horizons` and `resting`, spilling to `spill`, which must be empty and open to read
    /// and write.
    pub fn new(horizons: W, resting: R, spill: File) -> Result<Self, WriteRefusal> {
        Self::with_batch_rows(horizons, resting, spill, BATCH_ROWS)
    }

    pub fn with_batch_rows(
        horizons: W,
        resting: R,
        spill: File,
        batch_rows: NonZeroUsize,
    ) -> Result<Self, WriteRefusal> {
        let mut horizon_fields = Vec::with_capacity(12);
        horizon_fields.extend(key_fields());
        horizon_fields.extend([
            Field::new("horizon", DataType::Utf8, false),
            Field::new("exit_bid_ticks", DataType::Int64, true),
            Field::new("exit_ask_ticks", DataType::Int64, true),
            Field::new("raw", DataType::Float64, true),
            Field::new("forward_index", DataType::Float64, true),
            Field::new("net", DataType::Float64, true),
            Field::new("forward_spread", DataType::Float64, true),
            Field::new("cause", DataType::Utf8, true),
        ]);
        let horizons = Batched::new(
            Arc::new(Schema::new(horizon_fields)),
            horizons,
            batch_rows,
            horizon_columns,
        )?;

        let mut resting_fields = Vec::with_capacity(18);
        resting_fields.extend(key_fields());
        resting_fields.extend([
            Field::new("window_bid_ticks", DataType::Int64, true),
            Field::new("window_ask_ticks", DataType::Int64, true),
        ]);
        for (side, bound) in sides_and_bounds() {
            resting_fields.push(Field::new(
                format!("forward_{side}_filled_{bound}"),
                DataType::Boolean,
                true,
            ));
            resting_fields.push(Field::new(
                format!("forward_{side}_fill_nanoseconds_{bound}"),
                DataType::Int64,
                true,
            ));
            resting_fields.push(Field::new(
                format!("forward_{side}_entry_price_ticks_{bound}"),
                DataType::Int64,
                true,
            ));
        }
        let resting = Batched::new(
            Arc::new(Schema::new(resting_fields)),
            resting,
            batch_rows,
            resting_columns,
        )?;
        let awaiting = Batched::new(awaiting_schema(), spill, batch_rows, awaiting_columns)?;

        Ok(Self {
            horizons,
            resting,
            awaiting,
            closes: BTreeMap::new(),
            batch_rows,
        })
    }

    pub fn push(&mut self, session: SessionDate, labeled: &Labeled) -> Result<(), WriteRefusal> {
        match labeled {
            Labeled::Horizon(forward) => self.horizons.push_horizon(&session.to_string(), forward),
            Labeled::Resting(forward) => self.push_resting(session, forward),
            Labeled::AwaitingClose(forward) => self.push_awaiting(session, forward),
            Labeled::Close(close) => {
                let key = (session.to_string(), close.symbol().clone());
                match self.closes.insert(key, close.clone()) {
                    Some(_) => Err(WriteRefusal::RepeatedClose {
                        symbol: close.symbol().clone(),
                    }),
                    None => Ok(()),
                }
            }
        }
    }

    fn push_awaiting(
        &mut self,
        session: SessionDate,
        forward: &Forward<IndexAtRead>,
    ) -> Result<(), WriteRefusal> {
        let touch = forward.touch();
        self.awaiting.push(AwaitingRow {
            symbol: forward.symbol().as_str().to_string(),
            session: session.to_string(),
            quote_number: forward.quote().get(),
            at_nanoseconds: nanoseconds(forward.at())?,
            quoted_at_nanoseconds: nanoseconds(touch.since())?,
            bid_ticks: touch.bid().ticks(),
            ask_ticks: touch.ask().ticks(),
            bid_share_units: touch.bid_size().units(),
            ask_share_units: touch.ask_size().units(),
            index_doubled_mid: forward.label().doubled_mid(),
        })
    }

    fn push_resting(
        &mut self,
        session: SessionDate,
        forward: &Forward<Result<RestingLabels, UnknownCause>>,
    ) -> Result<(), WriteRefusal> {
        let mut filled = [None; 4];
        let mut fill_nanoseconds = [None; 4];
        let mut entry_price_ticks = [None; 4];
        let (window_bid_ticks, window_ask_ticks) = match forward.label() {
            Ok(labels) => {
                for (index, (side, bound)) in sides_and_bounds().into_iter().enumerate() {
                    match labels.resting(forward.touch(), side, bound) {
                        Resting::Filled { after, price } => {
                            filled[index] = Some(true);
                            fill_nanoseconds[index] = Some(
                                after
                                    .num_nanoseconds()
                                    .expect("a fill delta inside a session fits i64 nanoseconds"),
                            );
                            entry_price_ticks[index] = Some(price.ticks());
                        }
                        Resting::Unfilled { cross_at_window } => {
                            filled[index] = Some(false);
                            entry_price_ticks[index] = Some(cross_at_window.ticks());
                        }
                        Resting::Unknown(UnknownCause::WindowPastLastRead) => {}
                    }
                }
                (
                    Some(labels.window_bid().ticks()),
                    Some(labels.window_ask().ticks()),
                )
            }
            Err(UnknownCause::WindowPastLastRead) => (None, None),
        };
        self.resting.push(RestingRow {
            symbol: forward.symbol().as_str().to_string(),
            session: session.to_string(),
            quote_number: forward.quote().get(),
            at_nanoseconds: nanoseconds(forward.at())?,
            window_bid_ticks,
            window_ask_ticks,
            filled,
            fill_nanoseconds,
            entry_price_ticks,
        })
    }

    /// Reads the spill back a batch at a time, adds each read's close label to the horizons, and finishes both files.
    pub fn finish(self) -> Result<WrittenLabels<W, R>, WriteRefusal> {
        let Self {
            mut horizons,
            resting,
            awaiting,
            closes,
            batch_rows,
        } = self;
        let (spilled, _) = awaiting.finish()?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(spilled)
            .map_err(spill)?
            .with_batch_size(batch_rows.get())
            .build()
            .map_err(spill)?;
        for batch in reader {
            let batch = batch.map_err(spill)?;
            for row in 0..batch.num_rows() {
                let (session, awaiting) = awaiting_at(&batch, row)?;
                let close = closes
                    .get(&(session.clone(), awaiting.symbol().clone()))
                    .ok_or_else(|| WriteRefusal::Unclosed {
                        symbol: awaiting.symbol().clone(),
                    })?;
                horizons.push_horizon(&session, &close_label(&awaiting, close)?)?;
            }
        }
        Ok(WrittenLabels {
            horizons: horizons.finish()?,
            resting: resting.finish()?,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;
    use std::num::{NonZeroU32, NonZeroU64};

    use arrow_array::Array;
    use bytes::Bytes;
    use chrono::{NaiveDate, NaiveTime, TimeDelta, TimeZone};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use proptest::prelude::{prop_assert, prop_assert_eq};

    use super::*;
    use crate::common::fold::FoldEvent;
    use crate::common::fold::event::{
        EventNumber, PrintUpdate, PrintVenue, QuoteSides, QuoteUpdate,
    };
    use crate::common::fold::read::{Features, Unmeasured};
    use crate::common::laboratory::forward::{ForwardHorizons, Labeler, RestingWindow};
    use crate::common::laboratory::sample::{
        InclusionRate, SampleDesign, SampleSeed, SpikeFloor, Stratum, included,
    };
    use crate::common::learning::boosting::Penalty;
    use crate::common::learning::loss::Loss;
    use crate::common::learning::matrix::{Matrix, Sample, Weight};
    use crate::common::learning::ridge::Ridge;
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::market::trade_bars::{Eligibility, UpdateRules};
    use crate::common::market::{Price, Shares, Symbol};
    use crate::common::order::DecisionQuote;
    use crate::common::time::calendar::TradingSession;

    /// An empty file open to read and write, already unlinked so nothing outlives the test.
    pub(crate) fn spill_file() -> File {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "walk-spill-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        file
    }

    fn read_batches(bytes: Vec<u8>) -> Vec<RecordBatch> {
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(16, 0)).unwrap()
    }

    fn instant(seconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::seconds(seconds)
    }

    fn price(cents: i64) -> Price {
        Price::from_ticks(cents * 10_000).unwrap()
    }

    fn sample_read(number: u64, seconds: i64) -> Read {
        stepped_read(number, seconds, 12.0)
    }

    /// A read whose 5 s mid step is `step` against a trailing spread of 4.
    fn stepped_read(number: u64, seconds: i64, step: f64) -> Read {
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(
            &StandingQuote::new(
                instant(seconds - 1),
                price(1000),
                price(1002),
                Shares::whole(200).unwrap(),
                Shares::whole(300).unwrap(),
            )
            .unwrap(),
        ));
        let features = Features::measure(|feature| {
            if feature == Feature::LargestMidStepSecondsFive {
                Ok(step)
            } else if feature == Feature::ScreenTrailingSpread {
                Ok(4.0)
            } else {
                Err(Unmeasured::NoDailyHistory)
            }
        });
        Read::new(
            Symbol::new("AAA").unwrap(),
            EventNumber::new(NonZeroU64::new(number).unwrap()),
            instant(seconds),
            touch,
            features,
            crate::common::fold::halt::HaltState::Trading,
        )
    }

    #[test]
    fn test_sample_writer_round_trips_key_stratum_touch_and_nullable_features() {
        assert_eq!(
            SampleWriter::new(&[Feature::LogMid, Feature::LogMid], Vec::new()).err(),
            Some(WriteRefusal::DuplicateFeature {
                column: "log_mid".to_string()
            })
        );
        let features_list = [
            Feature::LargestMidStepSecondsFive,
            Feature::ScreenTrailingSpread,
            Feature::Beta,
        ];
        // A one-row batch exercises flushing across multiple batches.
        let mut writer =
            SampleWriter::with_batch_rows(&features_list, Vec::new(), NonZeroUsize::MIN).unwrap();
        let date = session().date();
        let design = SampleDesign::new(
            SampleSeed::new(1),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::per_million(NonZeroU32::new(10_000).unwrap()).unwrap(),
        );
        let first = sample_read(7, 60);
        let second = sample_read(8, 61);
        writer
            .push(date, &first, included(&design, date, &first).unwrap())
            .unwrap();
        assert_eq!(writer.batched.rows, 1);
        assert!(writer.batched.pending.is_empty());
        writer
            .push(date, &second, included(&design, date, &second).unwrap())
            .unwrap();
        assert_eq!(writer.batched.rows, 2);
        assert!(writer.batched.pending.is_empty());
        let (bytes, count) = writer.finish().unwrap();
        assert_eq!(count, 2);
        let batches = read_batches(bytes);
        let quote_numbers: Vec<u64> = batches
            .iter()
            .flat_map(|batch| {
                let array = batch
                    .column_by_name("quote_number")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                (0..array.len())
                    .map(|index| array.value(index))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(quote_numbers, [7, 8]);
        let batch = &batches[0];
        let schema = batch.schema();
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(
            names,
            [
                "ticker",
                "session",
                "quote_number",
                "at",
                "stratum",
                "inclusion_rate",
                "screen_bid_ticks",
                "screen_ask_ticks",
                "screen_bid_share_units",
                "screen_ask_share_units",
                "screen_quoted_at",
                "largest_mid_step_seconds_5",
                "screen_trailing_spread",
                "beta",
            ]
        );
        assert_eq!(
            batch
                .column_by_name("ticker")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "AAA"
        );
        assert_eq!(
            batch
                .column_by_name("quote_number")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            7
        );
        assert_eq!(
            batch
                .column_by_name("stratum")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "spike"
        );
        assert_eq!(
            batch
                .column_by_name("inclusion_rate")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .value(0),
            1_000_000
        );
        assert_eq!(
            batch
                .column_by_name("screen_bid_ticks")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            10_000_000
        );
        assert_eq!(
            batch
                .column_by_name("largest_mid_step_seconds_5")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            12.0
        );
        assert!(batch.column_by_name("beta").unwrap().is_null(0));
        // The reads at 14:31:00 and 14:31:01 UTC, each touch quoted a second earlier, in nanoseconds since the epoch.
        let instants = |name: &str| {
            batches
                .iter()
                .flat_map(|batch| {
                    let array = batch
                        .column_by_name(name)
                        .unwrap()
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap();
                    (0..array.len())
                        .map(|index| array.value(index))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            instants("at"),
            [1_772_461_860_000_000_000, 1_772_461_861_000_000_000]
        );
        assert_eq!(
            instants("screen_quoted_at"),
            [1_772_461_859_000_000_000, 1_772_461_860_000_000_000]
        );
    }

    /// The weight a fit reads back from a written sample is its stratum's inverse-probability weight, so a quiet read
    /// kept at half the rate fits as that read appearing twice beside the spikes kept whole.
    #[test]
    fn test_a_written_sample_fits_at_its_inclusion_weights() {
        let date = session().date();
        let design = SampleDesign::new(
            SampleSeed::new(3),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::per_million(NonZeroU32::new(500_000).unwrap()).unwrap(),
        );
        let mut writer =
            SampleWriter::new(&[Feature::LargestMidStepSecondsFive], Vec::new()).unwrap();
        let (mut spikes, mut quiet) = (0, 0);
        for number in 1..200_u64 {
            let read = stepped_read(number, 60 + number as i64, (number % 13) as f64);
            let kept = match included(&design, date, &read) {
                Some(inclusion) => match (inclusion.stratum(), spikes < 4, quiet < 4) {
                    (Stratum::Spike, true, _) => {
                        spikes += 1;
                        Some(inclusion)
                    }
                    (Stratum::Quiet, _, true) => {
                        quiet += 1;
                        Some(inclusion)
                    }
                    (Stratum::Spike, false, _) | (Stratum::Quiet, _, false) => None,
                },
                None => None,
            };
            if let Some(inclusion) = kept {
                writer.push(date, &read, inclusion).unwrap();
            }
        }
        assert_eq!((spikes, quiet), (4, 4));
        let (bytes, _) = writer.finish().unwrap();
        let batches = read_batches(bytes);
        let column = |name: &str| -> Vec<ArrayRef> {
            batches
                .iter()
                .map(|batch| batch.column_by_name(name).unwrap().clone())
                .collect()
        };
        let steps: Vec<f64> = column("largest_mid_step_seconds_5")
            .iter()
            .flat_map(|array| {
                let array = array.as_any().downcast_ref::<Float64Array>().unwrap();
                array.values().to_vec()
            })
            .collect();
        let weights: Vec<Weight> = column("inclusion_rate")
            .iter()
            .flat_map(|array| {
                let array = array.as_any().downcast_ref::<UInt32Array>().unwrap();
                array.values().to_vec()
            })
            .map(|rate| {
                InclusionRate::per_million(NonZeroU32::new(rate).unwrap())
                    .unwrap()
                    .weight()
            })
            .collect();
        // A spike's step reaches twice the trailing spread of 4.
        let strata: Vec<(bool, f64)> = steps
            .iter()
            .zip(&weights)
            .map(|(step, weight)| (*step >= 8.0, weight.get()))
            .collect();
        assert_eq!(
            (
                strata.len(),
                strata.iter().filter(|(spike, _)| *spike).count()
            ),
            (8, 4)
        );
        for (spike, weight) in strata {
            assert_eq!(weight, if spike { 1.0 } else { 2.0 });
        }
        let labels: Vec<f64> = steps
            .iter()
            .enumerate()
            .map(|(row, step)| 0.5 * step + [0.3, -0.2, 0.1, -0.4][row % 4] * (row as f64))
            .collect();
        let width = NonZeroUsize::MIN;
        let penalty = Penalty::new(1.0).unwrap();
        let weighted = Ridge::fit(
            &Sample::weighted(
                Matrix::new(&steps, width).unwrap(),
                &labels,
                &weights,
                Loss::SquaredError,
            )
            .unwrap(),
            penalty,
        )
        .unwrap();
        let copies = |values: &[f64]| -> Vec<f64> {
            values
                .iter()
                .zip(&weights)
                .flat_map(|(value, weight)| std::iter::repeat_n(*value, weight.get() as usize))
                .collect()
        };
        let (copied_steps, copied_labels) = (copies(&steps), copies(&labels));
        assert_eq!(copied_steps.len(), 12);
        let fit = |values: &[f64], labels: &[f64]| {
            let matrix = Matrix::new(values, width).unwrap();
            Ridge::fit(
                &Sample::new(matrix, labels, Loss::SquaredError).unwrap(),
                penalty,
            )
            .unwrap()
        };
        let repeated = fit(&copied_steps, &copied_labels);
        let unweighted = fit(&steps, &labels);
        let gap = |left: &Ridge, right: &Ridge| {
            (left.intercept() - right.intercept()).abs()
                + (left.coefficients()[0] - right.coefficients()[0]).abs()
        };
        assert!(
            gap(&weighted, &repeated) < 1e-9,
            "{weighted:?} against {repeated:?}"
        );
        assert!(
            gap(&weighted, &unweighted) > 1e-3,
            "{weighted:?} against {unweighted:?}"
        );
    }

    #[test]
    fn test_label_writer_writes_horizon_and_resting_files_with_exact_ticks_and_null_rows() {
        let trading = session();
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let resting = RestingWindow::from_seconds(NonZeroU32::new(60).unwrap());
        let mut labeler = Labeler::new(
            &horizons,
            resting,
            &trading,
            crate::common::laboratory::forward::HaltRule::Conditions {
                unresumed_pause: crate::common::fold::halt::HaltSpan::new(
                    chrono::TimeDelta::seconds(60),
                )
                .unwrap(),
            },
        );
        let mut writer =
            LabelWriter::with_batch_rows(Vec::new(), Vec::new(), spill_file(), NonZeroUsize::MIN)
                .unwrap();
        let quote = |raw: &str, seconds: i64, bid: i64, ask: i64| {
            let at = instant(seconds);
            FoldEvent::Quote(
                QuoteUpdate::new(
                    Symbol::new(raw).unwrap(),
                    at,
                    at,
                    QuoteSides::of(
                        Some(price(bid)),
                        Some(price(ask)),
                        Shares::whole(100).unwrap(),
                        Shares::whole(100).unwrap(),
                    ),
                )
                .unwrap(),
            )
        };
        let mut emit = |labeled: Labeled| writer.push(trading.date(), &labeled).unwrap();
        labeler.observe(&quote("SPY", 0, 50_000, 50_002), &mut emit);
        labeler.observe(&quote("AAA", 0, 1_000, 1_002), &mut emit);
        let early_read = Read::new(
            Symbol::new("AAA").unwrap(),
            EventNumber::FIRST,
            instant(1),
            DecisionQuote::Quoted(LastQuote::of_standing(
                &StandingQuote::new(
                    instant(0),
                    price(1_000),
                    price(1_002),
                    Shares::whole(100).unwrap(),
                    Shares::whole(100).unwrap(),
                )
                .unwrap(),
            )),
            Features::measure(|_| Err(Unmeasured::BeforeFirstLookback)),
            crate::common::fold::halt::HaltState::Trading,
        );
        emit(Labeled::AwaitingClose(labeler.track(&early_read).unwrap()));
        // A print at the bid 9 s and 500 us after the read preserves submillisecond fill precision.
        let fill_instant = instant(10) + TimeDelta::microseconds(500);
        let print = FoldEvent::Print(
            PrintUpdate::new(
                Symbol::new("AAA").unwrap(),
                fill_instant,
                fill_instant,
                price(1_000),
                Shares::whole(100).unwrap(),
                false,
                PrintVenue::Exchange,
                Eligibility::Resolved(UpdateRules::EVERYTHING),
            )
            .unwrap(),
        );
        labeler.observe(&print, &mut emit);
        labeler.observe(&quote("AAA", 31, 1_004, 1_006), &mut emit);
        labeler.observe(&quote("AAA", 61, 1_006, 1_008), &mut emit);
        // A late read 20 s before the close has both its 30 s horizon and 60 s window past last_read.
        let late_read = Read::new(
            Symbol::new("AAA").unwrap(),
            EventNumber::new(NonZeroU64::new(2).unwrap()),
            instant(23_380),
            DecisionQuote::Quoted(LastQuote::of_standing(
                &StandingQuote::new(
                    instant(61),
                    price(1_006),
                    price(1_008),
                    Shares::whole(100).unwrap(),
                    Shares::whole(100).unwrap(),
                )
                .unwrap(),
            )),
            Features::measure(|_| Err(Unmeasured::BeforeFirstLookback)),
            crate::common::fold::halt::HaltState::Trading,
        );
        emit(Labeled::AwaitingClose(labeler.track(&late_read).unwrap()));
        labeler.close(&mut emit);

        let written = writer.finish().unwrap();
        assert_eq!(written.horizons.1, 4);
        assert_eq!(written.resting.1, 2);

        let horizon_batches = read_batches(written.horizons.0);
        let mut names = Vec::new();
        let mut bids = Vec::new();
        let mut causes = Vec::new();
        for batch in &horizon_batches {
            let horizons_column = batch
                .column_by_name("horizon")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let exit_bids = batch
                .column_by_name("exit_bid_ticks")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let cause_column = batch
                .column_by_name("cause")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                names.push(horizons_column.value(row).to_string());
                bids.push(exit_bids.is_valid(row).then(|| exit_bids.value(row)));
                causes.push(
                    cause_column
                        .is_valid(row)
                        .then(|| cause_column.value(row).to_string()),
                );
            }
        }
        assert_eq!(names, ["seconds_30", "seconds_30", "close", "close"]);
        assert_eq!(
            bids,
            [Some(10_040_000), None, Some(10_060_000), Some(10_060_000)]
        );
        // The unexited row names no cause, since nothing priced its exit.
        let horizon = Some("horizon".to_string());
        assert_eq!(causes, [horizon.clone(), None, horizon.clone(), horizon]);

        let resting_batches = read_batches(written.resting.0);
        let first_resting = &resting_batches[0];
        assert!(
            first_resting
                .column_by_name("forward_buy_filled_optimistic")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        assert_eq!(
            first_resting
                .column_by_name("forward_buy_fill_nanoseconds_optimistic")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            9_000_500_000
        );
        assert!(
            !first_resting
                .column_by_name("forward_buy_filled_conservative")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        assert_eq!(
            first_resting
                .column_by_name("forward_buy_entry_price_ticks_conservative")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            10_080_000
        );
        // The second resting row (WindowPastLastRead) writes nulls across all resting columns.
        let late_row_index = if first_resting.num_rows() > 1 {
            (first_resting, 1)
        } else {
            (&resting_batches[1], 0)
        };
        assert!(
            late_row_index
                .0
                .column_by_name("window_bid_ticks")
                .unwrap()
                .is_null(late_row_index.1)
        );
        assert!(
            late_row_index
                .0
                .column_by_name("forward_buy_filled_optimistic")
                .unwrap()
                .is_null(late_row_index.1)
        );
    }

    fn quote_at(raw: &str, milliseconds: i64, bid: i64, ask: i64) -> FoldEvent {
        let at = instant(0) + TimeDelta::milliseconds(milliseconds);
        FoldEvent::Quote(
            QuoteUpdate::new(
                Symbol::new(raw).unwrap(),
                at,
                at,
                QuoteSides::of(
                    Some(price(bid)),
                    Some(price(ask)),
                    Shares::whole(100).unwrap(),
                    Shares::whole(100).unwrap(),
                ),
            )
            .unwrap(),
        )
    }

    fn read_at(raw: &str, number: u64, milliseconds: i64) -> Read {
        let at = instant(0) + TimeDelta::milliseconds(milliseconds);
        Read::new(
            Symbol::new(raw).unwrap(),
            EventNumber::new(NonZeroU64::new(number).unwrap()),
            at,
            DecisionQuote::Quoted(LastQuote::of_standing(
                &StandingQuote::new(
                    at,
                    price(1_000),
                    price(1_002),
                    Shares::whole(100).unwrap(),
                    Shares::whole(100).unwrap(),
                )
                .unwrap(),
            )),
            Features::measure(|_| Err(Unmeasured::BeforeFirstLookback)),
            crate::common::fold::halt::HaltState::Trading,
        )
    }

    fn labeler() -> Labeler {
        Labeler::new(
            &ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(5).unwrap()])),
            RestingWindow::default(),
            &session(),
            crate::common::laboratory::forward::HaltRule::Conditions {
                unresumed_pause: crate::common::fold::halt::HaltSpan::new(
                    chrono::TimeDelta::seconds(60),
                )
                .unwrap(),
            },
        )
    }

    /// A name paused from just after its read through the last read writes `halted_through_close` at both its horizon
    /// and its close, so a fit reading the file can drop it.
    #[test]
    fn test_label_writer_names_a_name_halted_through_the_close() {
        let trading = session();
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let mut labeler = Labeler::new(
            &horizons,
            RestingWindow::from_seconds(NonZeroU32::new(60).unwrap()),
            &trading,
            crate::common::laboratory::forward::HaltRule::Conditions {
                unresumed_pause: crate::common::fold::halt::HaltSpan::new(
                    chrono::TimeDelta::seconds(60),
                )
                .unwrap(),
            },
        );
        let mut writer =
            LabelWriter::with_batch_rows(Vec::new(), Vec::new(), spill_file(), NonZeroUsize::MIN)
                .unwrap();
        let standing = || {
            StandingQuote::new(
                instant(0),
                price(1_000),
                price(1_002),
                Shares::whole(100).unwrap(),
                Shares::whole(100).unwrap(),
            )
            .unwrap()
        };
        let quote = |raw: &str| {
            FoldEvent::Quote(
                QuoteUpdate::new(
                    Symbol::new(raw).unwrap(),
                    instant(0),
                    instant(0),
                    QuoteSides::of(
                        Some(price(1_000)),
                        Some(price(1_002)),
                        Shares::whole(100).unwrap(),
                        Shares::whole(100).unwrap(),
                    ),
                )
                .unwrap(),
            )
        };
        let mut emit = |labeled: Labeled| writer.push(trading.date(), &labeled).unwrap();
        labeler.observe(&quote("SPY"), &mut emit);
        labeler.observe(&quote("AAA"), &mut emit);
        let read = Read::new(
            Symbol::new("AAA").unwrap(),
            EventNumber::FIRST,
            instant(1),
            DecisionQuote::Quoted(LastQuote::of_standing(&standing())),
            Features::measure(|_| Err(Unmeasured::BeforeFirstLookback)),
            crate::common::fold::halt::HaltState::Trading,
        );
        emit(Labeled::AwaitingClose(labeler.track(&read).unwrap()));
        labeler.observe(
            &FoldEvent::Halt(crate::common::fold::event::HaltUpdate::new(
                Symbol::new("AAA").unwrap(),
                instant(2),
                crate::common::market::quote_conditions::Halt::Paused,
            )),
            &mut emit,
        );
        labeler.close(&mut emit);
        let written = writer.finish().unwrap();
        let mut rows = Vec::new();
        for batch in read_batches(written.horizons.0) {
            let text = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let (horizon, cause) = (text("horizon"), text("cause"));
            for row in 0..batch.num_rows() {
                rows.push((horizon.value(row).to_string(), cause.value(row).to_string()));
            }
        }
        assert_eq!(
            rows,
            [
                ("seconds_30".to_string(), "halted_through_close".to_string()),
                ("close".to_string(), "halted_through_close".to_string()),
            ]
        );
    }

    #[test]
    fn test_label_writer_refuses_a_repeated_close_quote_and_a_read_whose_close_never_came() {
        let date = session().date();
        let mut labeler = labeler();
        let mut labels = Vec::new();
        labeler.observe(&quote_at("AAA", 0, 1_000, 1_002), |_| {});
        labels.push(Labeled::AwaitingClose(
            labeler.track(&read_at("AAA", 2, 10)).unwrap(),
        ));
        labeler.close(|labeled| labels.push(labeled));
        let close = labels
            .iter()
            .find(|labeled| matches!(labeled, Labeled::Close(_)))
            .unwrap()
            .clone();
        let mut repeated = LabelWriter::new(Vec::new(), Vec::new(), spill_file()).unwrap();
        repeated.push(date, &close).unwrap();
        assert_eq!(
            repeated.push(date, &close),
            Err(WriteRefusal::RepeatedClose {
                symbol: Symbol::new("AAA").unwrap()
            })
        );
        // The same name's close quote on another session is its own, and joins only that session's reads.
        let next = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 3).unwrap());
        let mut spanning = LabelWriter::new(Vec::new(), Vec::new(), spill_file()).unwrap();
        for session in [date, next] {
            spanning.push(session, &labels[0]).unwrap();
            spanning.push(session, &close).unwrap();
        }
        assert_eq!(spanning.finish().unwrap().horizons.1, 2);
        let mut unclosed = LabelWriter::new(Vec::new(), Vec::new(), spill_file()).unwrap();
        unclosed.push(date, &labels[0]).unwrap();
        assert_eq!(
            unclosed.finish().err(),
            Some(WriteRefusal::Unclosed {
                symbol: Symbol::new("AAA").unwrap()
            })
        );
    }

    /// The bid and ask in ticks of the last quote of `name` at or before `at`.
    fn scanned(quotes: &[(i64, usize, i64, i64)], name: usize, at: i64) -> Option<(i64, i64)> {
        quotes
            .iter()
            .rev()
            .find(|(milliseconds, quoted, _, _)| *quoted == name && *milliseconds <= at)
            .map(|(_, _, bid, spread)| (price(*bid).ticks(), price(bid + spread).ticks()))
    }

    proptest::proptest! {
        /// Every close row read back from the spill, in any batching, is the read's touch and the index's mid at it
        /// against its name's last quote and the index's, as a scan of every quote finds them.
        #[test]
        fn property_close_rows_read_back_from_the_spill_match_a_scan_of_the_last_quotes(
            quotes in proptest::collection::vec((0..100_000i64, 0..3usize, 990..1010i64, 0..3i64), 1..40),
            reads in proptest::collection::vec((0..100_000i64, 0..2usize), 0..40),
            batch_rows in 1..5usize,
        ) {
            let names = ["AAA", "BBB", "SPY"];
            let mut quotes = quotes;
            quotes.sort_by_key(|(milliseconds, _, _, _)| *milliseconds);
            let mut reads = reads;
            reads.sort_by_key(|(milliseconds, _)| *milliseconds);
            let mut labeler = labeler();
            let mut labels = Vec::new();
            // Each tracked read as (name, number, milliseconds).
            let mut tracked: Vec<(usize, u64, i64)> = Vec::new();
            let mut pending = reads.iter().copied().peekable();
            let track = |labeler: &mut Labeler, labels: &mut Vec<Labeled>, tracked: &mut Vec<(usize, u64, i64)>, (at, name): (i64, usize)| {
                if scanned(&quotes, name, at).is_some() {
                    let number = tracked.len() as u64 + 2;
                    labels.push(Labeled::AwaitingClose(labeler.track(&read_at(names[name], number, at)).unwrap()));
                    tracked.push((name, number, at));
                }
            };
            for (milliseconds, name, bid, spread) in &quotes {
                while let Some(read) = pending.next_if(|(at, _)| at < milliseconds) {
                    track(&mut labeler, &mut labels, &mut tracked, read);
                }
                labeler.observe(&quote_at(names[*name], *milliseconds, *bid, bid + spread), |labeled| labels.push(labeled));
            }
            for read in pending {
                track(&mut labeler, &mut labels, &mut tracked, read);
            }
            labeler.close(|labeled| labels.push(labeled));
            let mut writer = LabelWriter::with_batch_rows(Vec::new(), Vec::new(), spill_file(), NonZeroUsize::new(batch_rows).unwrap()).unwrap();
            for labeled in &labels {
                writer.push(session().date(), labeled).unwrap();
            }
            let mut found = Vec::new();
            for batch in read_batches(writer.finish().unwrap().horizons.0) {
                let column = |name| batch.column_by_name(name).unwrap().clone();
                let (horizon, ticker, number, bid, ask, raw, index) = (column("horizon"), column("ticker"), column("quote_number"), column("exit_bid_ticks"), column("exit_ask_ticks"), column("raw"), column("forward_index"));
                let strings = |array: &ArrayRef| array.as_any().downcast_ref::<StringArray>().unwrap().clone();
                let signed = |array: &ArrayRef| array.as_any().downcast_ref::<Int64Array>().unwrap().clone();
                let floats = |array: &ArrayRef| array.as_any().downcast_ref::<Float64Array>().unwrap().clone();
                let numbers = number.as_any().downcast_ref::<UInt64Array>().unwrap().clone();
                for row in (0..batch.num_rows()).filter(|row| strings(&horizon).value(*row) == "close") {
                    found.push((
                        strings(&ticker).value(row).to_string(),
                        numbers.value(row),
                        (signed(&bid).value(row), signed(&ask).value(row)),
                        floats(&raw).value(row),
                        floats(&index).is_valid(row).then(|| floats(&index).value(row)),
                    ));
                }
            }
            prop_assert_eq!(
                found.iter().map(|(ticker, number, _, _, _)| (ticker.clone(), *number)).collect::<Vec<_>>(),
                tracked.iter().map(|(name, number, _)| (names[*name].to_string(), *number)).collect::<Vec<_>>()
            );
            let mid_return = |from: (i64, i64), to: (i64, i64)| 10_000.0 * ((to.0 + to.1) as f64 / (from.0 + from.1) as f64 - 1.0);
            for ((_, _, exit, raw, index), (name, _, at)) in found.iter().zip(&tracked) {
                let last = scanned(&quotes, *name, i64::MAX).unwrap();
                prop_assert_eq!(*exit, last);
                prop_assert!((raw - mid_return(scanned(&quotes, *name, *at).unwrap(), last)).abs() < 1e-9);
                let expected = scanned(&quotes, 2, *at).zip(scanned(&quotes, 2, i64::MAX)).map(|(from, to)| mid_return(from, to));
                prop_assert_eq!(index.is_some(), expected.is_some());
                prop_assert!(index.zip(expected).is_none_or(|(index, expected)| (index - expected).abs() < 1e-9));
            }
        }
    }
}
