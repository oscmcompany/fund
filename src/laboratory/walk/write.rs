//! Stratified sample reads and their forward labels written as separate Parquet files keyed on `(ticker, session,
//! quote_number, at)`, so no sampled row waits in memory for its close label and no forward value enters the features.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use strum::IntoEnumIterator;

use crate::common::book::Side;
use crate::common::cost::FillBound;
use crate::common::fold::read::{Feature, Read};
use crate::common::laboratory::entry::{ExitUnread, Resting, RestingLabels, UnknownCause};
use crate::common::laboratory::forward::{AtHorizon, Forward, Labeled};
use crate::common::laboratory::sample::Inclusion;
use crate::common::order::DecisionQuote;
use crate::common::time::SessionDate;

/// The rows a batch holds before it is encoded, bounding what is kept unencoded.
const BATCH_ROWS: usize = 65_536;

/// Why a sample or label Parquet file was not written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WriteRefusal {
    #[error("the feature list repeats `{column}`")]
    DuplicateFeature { column: String },
    #[error("the instant {instant} is past the range of nanosecond timestamps")]
    TimestampOutOfRange { instant: DateTime<Utc> },
    #[error("the Parquet writer failed: {reason}")]
    Parquet { reason: String },
}

fn parquet(error: impl std::fmt::Display) -> WriteRefusal {
    WriteRefusal::Parquet {
        reason: error.to_string(),
    }
}

fn instant_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

fn nanoseconds(instant: DateTime<Utc>) -> Result<i64, WriteRefusal> {
    instant
        .timestamp_nanos_opt()
        .ok_or(WriteRefusal::TimestampOutOfRange { instant })
}

fn new_writer(schema: &Arc<Schema>) -> Result<ArrowWriter<Vec<u8>>, WriteRefusal> {
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties)).map_err(parquet)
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

struct SampleRow {
    symbol: String,
    session: String,
    quote_number: u64,
    at_nanoseconds: i64,
    stratum: &'static str,
    inclusion_rate: u32,
    weight: f64,
    bid_ticks: Option<i64>,
    ask_ticks: Option<i64>,
    bid_share_units: Option<u64>,
    ask_share_units: Option<u64>,
    quoted_at_nanoseconds: Option<i64>,
    values: Vec<Option<f64>>,
}

/// Encodes sampled reads as they arrive, a batch at a time, into one Parquet file held in memory.
pub struct SampleWriter {
    features: Vec<Feature>,
    schema: Arc<Schema>,
    writer: ArrowWriter<Vec<u8>>,
    pending: Vec<SampleRow>,
    rows: u64,
}

impl SampleWriter {
    pub fn new(features: &[Feature]) -> Result<Self, WriteRefusal> {
        let mut seen = BTreeSet::new();
        for feature in features {
            let column = feature.column();
            if !seen.insert(column.clone()) {
                return Err(WriteRefusal::DuplicateFeature { column });
            }
        }
        let mut fields = Vec::with_capacity(12 + features.len());
        fields.extend(key_fields());
        fields.extend([
            Field::new("stratum", DataType::Utf8, false),
            Field::new("inclusion_rate", DataType::UInt32, false),
            Field::new("weight", DataType::Float64, false),
            Field::new("screen_bid_ticks", DataType::Int64, true),
            Field::new("screen_ask_ticks", DataType::Int64, true),
            Field::new("screen_bid_share_units", DataType::UInt64, true),
            Field::new("screen_ask_share_units", DataType::UInt64, true),
            Field::new("screen_quoted_at", instant_type(), true),
        ]);
        fields.extend(
            features
                .iter()
                .map(|feature| Field::new(feature.column(), DataType::Float64, true)),
        );
        let schema = Arc::new(Schema::new(fields));
        let writer = new_writer(&schema)?;
        Ok(Self {
            features: features.to_vec(),
            schema,
            writer,
            pending: Vec::new(),
            rows: 0,
        })
    }

    pub fn push(
        &mut self,
        session: SessionDate,
        read: &Read,
        inclusion: Inclusion,
    ) -> Result<(), WriteRefusal> {
        let (bid_ticks, ask_ticks, bid_share_units, ask_share_units, quoted_at_nanoseconds) =
            match read.touch() {
                DecisionQuote::Quoted(last) => (
                    Some(last.bid().ticks()),
                    Some(last.ask().ticks()),
                    Some(last.bid_size().units()),
                    Some(last.ask_size().units()),
                    Some(nanoseconds(last.quoted_at())?),
                ),
                DecisionQuote::OneSided { .. }
                | DecisionQuote::Crossed { .. }
                | DecisionQuote::Unquoted { .. } => (None, None, None, None, None),
            };
        let values = self
            .features
            .iter()
            .map(|feature| read.features().get(*feature).ok())
            .collect();
        self.pending.push(SampleRow {
            symbol: read.symbol().as_str().to_string(),
            session: session.to_string(),
            quote_number: read.quote().get(),
            at_nanoseconds: nanoseconds(read.at())?,
            stratum: inclusion.stratum().into(),
            inclusion_rate: inclusion.rate().value().get(),
            weight: inclusion.weight(),
            bid_ticks,
            ask_ticks,
            bid_share_units,
            ask_share_units,
            quoted_at_nanoseconds,
            values,
        });
        if self.pending.len() >= BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    /// The file's bytes and how many sampled rows it holds.
    pub fn finish(mut self) -> Result<(Vec<u8>, u64), WriteRefusal> {
        self.flush()?;
        let bytes = self.writer.into_inner().map_err(parquet)?;
        Ok((bytes, self.rows))
    }

    fn flush(&mut self) -> Result<(), WriteRefusal> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending);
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
            Arc::new(
                TimestampNanosecondArray::from_iter_values(
                    rows.iter().map(|row| row.at_nanoseconds),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.stratum),
            )),
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|row| row.inclusion_rate),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|row| row.weight),
            )),
            Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.bid_ticks))),
            Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.ask_ticks))),
            Arc::new(UInt64Array::from_iter(
                rows.iter().map(|row| row.bid_share_units),
            )),
            Arc::new(UInt64Array::from_iter(
                rows.iter().map(|row| row.ask_share_units),
            )),
            Arc::new(
                TimestampNanosecondArray::from_iter(
                    rows.iter().map(|row| row.quoted_at_nanoseconds),
                )
                .with_timezone("UTC"),
            ),
        ];
        columns.extend((0..self.features.len()).map(|index| {
            Arc::new(Float64Array::from_iter(
                rows.iter().map(|row| row.values[index]),
            )) as ArrayRef
        }));
        let batch = RecordBatch::try_new(self.schema.clone(), columns).map_err(parquet)?;
        self.writer.write(&batch).map_err(parquet)?;
        self.rows += u64::try_from(rows.len()).expect("a batch's rows fit u64");
        Ok(())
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
}

struct RestingRow {
    symbol: String,
    session: String,
    quote_number: u64,
    at_nanoseconds: i64,
    window_bid_ticks: Option<i64>,
    window_ask_ticks: Option<i64>,
    filled: [Option<bool>; 4],
    fill_seconds: [Option<f64>; 4],
    entry_price_ticks: [Option<i64>; 4],
}

/// The two Parquet files a `LabelWriter` produces: one row per resolved `(read, horizon)`, and one per resting window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenLabels {
    pub horizons: (Vec<u8>, u64),
    pub resting: (Vec<u8>, u64),
}

/// Encodes forward labels as each probe resolves, into one Parquet file for horizon labels and one for resting labels.
pub struct LabelWriter {
    horizon_schema: Arc<Schema>,
    horizon_writer: ArrowWriter<Vec<u8>>,
    pending_horizons: Vec<HorizonRow>,
    horizon_rows: u64,
    resting_schema: Arc<Schema>,
    resting_writer: ArrowWriter<Vec<u8>>,
    pending_resting: Vec<RestingRow>,
    resting_rows: u64,
}

impl LabelWriter {
    pub fn new() -> Result<Self, WriteRefusal> {
        let mut horizon_fields = Vec::with_capacity(11);
        horizon_fields.extend(key_fields());
        horizon_fields.extend([
            Field::new("horizon", DataType::Utf8, false),
            Field::new("exit_bid_ticks", DataType::Int64, true),
            Field::new("exit_ask_ticks", DataType::Int64, true),
            Field::new("raw", DataType::Float64, true),
            Field::new("forward_index", DataType::Float64, true),
            Field::new("net", DataType::Float64, true),
            Field::new("forward_spread", DataType::Float64, true),
        ]);
        let horizon_schema = Arc::new(Schema::new(horizon_fields));
        let horizon_writer = new_writer(&horizon_schema)?;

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
                format!("forward_{side}_fill_seconds_{bound}"),
                DataType::Float64,
                true,
            ));
            resting_fields.push(Field::new(
                format!("forward_{side}_entry_price_ticks_{bound}"),
                DataType::Int64,
                true,
            ));
        }
        let resting_schema = Arc::new(Schema::new(resting_fields));
        let resting_writer = new_writer(&resting_schema)?;

        Ok(Self {
            horizon_schema,
            horizon_writer,
            pending_horizons: Vec::new(),
            horizon_rows: 0,
            resting_schema,
            resting_writer,
            pending_resting: Vec::new(),
            resting_rows: 0,
        })
    }

    pub fn push(&mut self, session: SessionDate, labeled: &Labeled) -> Result<(), WriteRefusal> {
        match labeled {
            Labeled::Horizon(forward) => self.push_horizon(session, forward),
            Labeled::Resting(forward) => self.push_resting(session, forward),
        }
    }

    fn push_horizon(
        &mut self,
        session: SessionDate,
        forward: &Forward<AtHorizon>,
    ) -> Result<(), WriteRefusal> {
        let at_horizon = forward.label();
        let (exit_bid_ticks, exit_ask_ticks, raw, forward_index, net, forward_spread) =
            match at_horizon.label() {
                Ok(label) => (
                    Some(label.exit().bid().ticks()),
                    Some(label.exit().ask().ticks()),
                    Some(label.raw()),
                    label.index().ok(),
                    label.net().ok(),
                    Some(label.spread()),
                ),
                Err(ExitUnread::PastLastRead) => (None, None, None, None, None, None),
            };
        self.pending_horizons.push(HorizonRow {
            symbol: forward.symbol().as_str().to_string(),
            session: session.to_string(),
            quote_number: forward.quote().get(),
            at_nanoseconds: nanoseconds(forward.at())?,
            horizon: at_horizon.horizon().suffix(),
            exit_bid_ticks,
            exit_ask_ticks,
            raw,
            forward_index,
            net,
            forward_spread,
        });
        if self.pending_horizons.len() >= BATCH_ROWS {
            self.flush_horizons()?;
        }
        Ok(())
    }

    fn push_resting(
        &mut self,
        session: SessionDate,
        forward: &Forward<Result<RestingLabels, UnknownCause>>,
    ) -> Result<(), WriteRefusal> {
        let mut filled = [None; 4];
        let mut fill_seconds = [None; 4];
        let mut entry_price_ticks = [None; 4];
        let (window_bid_ticks, window_ask_ticks) = match forward.label() {
            Ok(labels) => {
                for (index, (side, bound)) in sides_and_bounds().into_iter().enumerate() {
                    match labels.resting(forward.touch(), side, bound) {
                        Resting::Filled { after, price } => {
                            filled[index] = Some(true);
                            fill_seconds[index] =
                                Some(after.num_nanoseconds().unwrap_or(0) as f64 / 1e9);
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
        self.pending_resting.push(RestingRow {
            symbol: forward.symbol().as_str().to_string(),
            session: session.to_string(),
            quote_number: forward.quote().get(),
            at_nanoseconds: nanoseconds(forward.at())?,
            window_bid_ticks,
            window_ask_ticks,
            filled,
            fill_seconds,
            entry_price_ticks,
        });
        if self.pending_resting.len() >= BATCH_ROWS {
            self.flush_resting()?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<WrittenLabels, WriteRefusal> {
        self.flush_horizons()?;
        self.flush_resting()?;
        let horizons = self.horizon_writer.into_inner().map_err(parquet)?;
        let resting = self.resting_writer.into_inner().map_err(parquet)?;
        Ok(WrittenLabels {
            horizons: (horizons, self.horizon_rows),
            resting: (resting, self.resting_rows),
        })
    }

    fn flush_horizons(&mut self) -> Result<(), WriteRefusal> {
        if self.pending_horizons.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending_horizons);
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.symbol.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.session.as_str()),
            )),
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|row| row.quote_number),
            )),
            Arc::new(
                TimestampNanosecondArray::from_iter_values(
                    rows.iter().map(|row| row.at_nanoseconds),
                )
                .with_timezone("UTC"),
            ),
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
        ];
        let batch = RecordBatch::try_new(self.horizon_schema.clone(), columns).map_err(parquet)?;
        self.horizon_writer.write(&batch).map_err(parquet)?;
        self.horizon_rows += u64::try_from(rows.len()).expect("a batch's rows fit u64");
        Ok(())
    }

    fn flush_resting(&mut self) -> Result<(), WriteRefusal> {
        if self.pending_resting.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending_resting);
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
            Arc::new(
                TimestampNanosecondArray::from_iter_values(
                    rows.iter().map(|row| row.at_nanoseconds),
                )
                .with_timezone("UTC"),
            ),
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
            columns.push(Arc::new(Float64Array::from_iter(
                rows.iter().map(|row| row.fill_seconds[index]),
            )));
            columns.push(Arc::new(Int64Array::from_iter(
                rows.iter().map(|row| row.entry_price_ticks[index]),
            )));
        }
        let batch = RecordBatch::try_new(self.resting_schema.clone(), columns).map_err(parquet)?;
        self.resting_writer.write(&batch).map_err(parquet)?;
        self.resting_rows += u64::try_from(rows.len()).expect("a batch's rows fit u64");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::{NonZeroU32, NonZeroU64};

    use arrow_array::Array;
    use bytes::Bytes;
    use chrono::{NaiveDate, NaiveTime, TimeDelta, TimeZone};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::common::fold::FoldEvent;
    use crate::common::fold::event::{
        EventNumber, PrintUpdate, PrintVenue, QuoteSides, QuoteUpdate,
    };
    use crate::common::fold::read::{Features, Unmeasured};
    use crate::common::laboratory::forward::{ForwardHorizons, Labeler, RestingWindow};
    use crate::common::laboratory::sample::{
        InclusionRate, SampleDesign, SampleSeed, SpikeFloor, included,
    };
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::market::trade_bars::{Eligibility, UpdateRules};
    use crate::common::market::{Price, Shares, Symbol};
    use crate::common::time::calendar::TradingSession;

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

    #[test]
    fn test_sample_writer_round_trips_key_stratum_touch_and_nullable_features() {
        assert_eq!(
            SampleWriter::new(&[Feature::LogMid, Feature::LogMid]).err(),
            Some(WriteRefusal::DuplicateFeature {
                column: "log_mid".to_string()
            })
        );
        let features_list = [
            Feature::LargestMidStepSecondsFive,
            Feature::ScreenTrailingSpread,
            Feature::Beta,
        ];
        let mut writer = SampleWriter::new(&features_list).unwrap();
        let date = session().date();
        let at = instant(60);
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(
            &StandingQuote::new(
                instant(59),
                price(1000),
                price(1002),
                Shares::whole(200).unwrap(),
                Shares::whole(300).unwrap(),
            )
            .unwrap(),
        ));
        let features = Features::measure(|feature| {
            if feature == Feature::LargestMidStepSecondsFive {
                Ok(12.0)
            } else if feature == Feature::ScreenTrailingSpread {
                Ok(4.0)
            } else {
                Err(Unmeasured::NoDailyHistory)
            }
        });
        let read = Read::new(
            Symbol::new("AAA").unwrap(),
            EventNumber::new(NonZeroU64::new(7).unwrap()),
            at,
            touch,
            features,
        );
        let design = SampleDesign::new(
            SampleSeed::new(1),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::per_million(NonZeroU32::new(10_000).unwrap()).unwrap(),
        );
        let inclusion = included(&design, date, &read).unwrap();
        writer.push(date, &read, inclusion).unwrap();
        let (bytes, count) = writer.finish().unwrap();
        assert_eq!(count, 1);
        let batches = read_batches(bytes);
        assert_eq!(batches.len(), 1);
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
                "weight",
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
                .column_by_name("weight")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            1.0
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
    }

    #[test]
    fn test_label_writer_writes_horizon_and_resting_files_with_exact_ticks() {
        let trading = session();
        let horizons =
            ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(30).unwrap()]));
        let resting = RestingWindow::from_seconds(NonZeroU32::new(60).unwrap());
        let mut labeler = Labeler::new(&horizons, resting, &trading);
        let mut writer = LabelWriter::new().unwrap();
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
        let read = Read::new(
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
        );
        labeler.track(&read).unwrap();
        // A print at the bid fills the optimistic resting buy after 9 s.
        let print = FoldEvent::Print(
            PrintUpdate::new(
                Symbol::new("AAA").unwrap(),
                instant(10),
                instant(10),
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
        labeler.close(&mut emit);

        let written = writer.finish().unwrap();
        assert_eq!(written.horizons.1, 2);
        assert_eq!(written.resting.1, 1);

        let horizon_batches = read_batches(written.horizons.0);
        let horizons_column = horizon_batches[0]
            .column_by_name("horizon")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let names: Vec<&str> = (0..horizons_column.len())
            .map(|row| horizons_column.value(row))
            .collect();
        assert_eq!(names, ["seconds_30", "close"]);
        let exit_bids = horizon_batches[0]
            .column_by_name("exit_bid_ticks")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(exit_bids.value(0), 10_040_000);
        assert_eq!(exit_bids.value(1), 10_060_000);

        let resting_batches = read_batches(written.resting.0);
        assert!(
            resting_batches[0]
                .column_by_name("forward_buy_filled_optimistic")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        assert_eq!(
            resting_batches[0]
                .column_by_name("forward_buy_fill_seconds_optimistic")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            9.0
        );
        assert!(
            !resting_batches[0]
                .column_by_name("forward_buy_filled_conservative")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(0)
        );
        assert_eq!(
            resting_batches[0]
                .column_by_name("forward_buy_entry_price_ticks_conservative")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            10_080_000
        );
    }
}
