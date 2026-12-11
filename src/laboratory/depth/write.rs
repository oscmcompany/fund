//! Sampled book states written as the scratch depth table: prices in ticks and shares in millionths, so every sum
//! taken over them is exact until it divides.

use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder, UInt64Builder};
use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use super::DepthRefusal;
use crate::common::book::Side;
use crate::common::market::Symbol;
use crate::common::market::order_book::{DepthState, Level, OrderFlow};

/// The rows a batch holds before it is encoded, bounding what is kept unencoded.
const BATCH_ROWS: usize = 65_536;

/// How many flow columns a row carries.
const FLOW_COLUMNS: usize = 10;

/// The flow columns, each a side of one of `OrderFlow`'s counts, named beside the value it holds.
fn flow_columns(flow: &OrderFlow) -> [(&'static str, u64); FLOW_COLUMNS] {
    let (added, cancelled, executed) = (flow.added(), flow.cancelled(), flow.executed());
    let (added_orders, cancelled_orders) = (flow.added_orders(), flow.cancelled_orders());
    [
        ("added_bid_share_units", added.side(Side::Buy).units()),
        ("added_ask_share_units", added.side(Side::Sell).units()),
        (
            "cancelled_bid_share_units",
            cancelled.side(Side::Buy).units(),
        ),
        (
            "cancelled_ask_share_units",
            cancelled.side(Side::Sell).units(),
        ),
        ("executed_bid_share_units", executed.side(Side::Buy).units()),
        (
            "executed_ask_share_units",
            executed.side(Side::Sell).units(),
        ),
        ("added_bid_orders", added_orders.side(Side::Buy).count()),
        ("added_ask_orders", added_orders.side(Side::Sell).count()),
        (
            "cancelled_bid_orders",
            cancelled_orders.side(Side::Buy).count(),
        ),
        (
            "cancelled_ask_orders",
            cancelled_orders.side(Side::Sell).count(),
        ),
    ]
}

/// The flow columns' names in the order `flow_columns` writes them, which a reader of the table takes them in.
pub(crate) fn flow_column_names() -> [&'static str; FLOW_COLUMNS] {
    flow_columns(&OrderFlow::default()).map(|(name, _)| name)
}

/// Encodes states as they arrive, a batch at a time, into one Parquet file held in memory.
pub struct DepthWriter {
    schema: Arc<Schema>,
    writer: ArrowWriter<Vec<u8>>,
    pending: Vec<(Symbol, DepthState)>,
    rows: u64,
}

impl DepthWriter {
    pub fn new() -> Result<Self, DepthRefusal> {
        // Zone-less nanoseconds holding the UTC value, which DuckDB reads to the nanosecond as `TIMESTAMP_NS`.
        let instant = || DataType::Timestamp(TimeUnit::Nanosecond, None);
        let list = |item: DataType| DataType::List(Arc::new(Field::new("item", item, true)));
        let mut fields = vec![
            Field::new("ticker", DataType::Utf8, false),
            Field::new("known_at", instant(), false),
            Field::new("venue_time", instant(), false),
            Field::new("bid_price_ticks", list(DataType::Int64), false),
            Field::new("bid_share_units", list(DataType::UInt64), false),
            Field::new("ask_price_ticks", list(DataType::Int64), false),
            Field::new("ask_share_units", list(DataType::UInt64), false),
        ];
        fields.extend(
            flow_columns(&OrderFlow::default())
                .map(|(name, _)| Field::new(name, DataType::UInt64, false)),
        );
        let schema = Arc::new(Schema::new(fields));
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(properties))
            .map_err(DepthRefusal::writing)?;
        Ok(Self {
            schema,
            writer,
            pending: Vec::new(),
            rows: 0,
        })
    }

    pub fn push(&mut self, symbol: Symbol, state: DepthState) -> Result<(), DepthRefusal> {
        self.pending.push((symbol, state));
        if self.pending.len() >= BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }

    /// The file's bytes and how many rows it holds.
    pub fn finish(mut self) -> Result<(Vec<u8>, u64), DepthRefusal> {
        self.flush()?;
        let bytes = self.writer.into_inner().map_err(DepthRefusal::writing)?;
        Ok((bytes, self.rows))
    }

    fn flush(&mut self) -> Result<(), DepthRefusal> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let states = std::mem::take(&mut self.pending);
        let nanoseconds = |instant: chrono::DateTime<chrono::Utc>| {
            instant
                .timestamp_nanos_opt()
                .expect("a decoded instant came from nanoseconds that fit")
        };
        let levels = |pick: fn(&DepthState) -> &[Level]| {
            let mut prices = ListBuilder::new(Int64Builder::new());
            let mut shares = ListBuilder::new(UInt64Builder::new());
            for (_, state) in &states {
                for level in pick(state) {
                    prices.values().append_value(level.price().ticks());
                    shares.values().append_value(level.shares().units());
                }
                prices.append(true);
                shares.append(true);
            }
            [
                Arc::new(prices.finish()) as ArrayRef,
                Arc::new(shares.finish()) as ArrayRef,
            ]
        };
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(
                states.iter().map(|(symbol, _)| symbol.as_str()),
            )),
            Arc::new(TimestampNanosecondArray::from_iter_values(
                states
                    .iter()
                    .map(|(_, state)| nanoseconds(state.known_at())),
            )),
            Arc::new(TimestampNanosecondArray::from_iter_values(
                states
                    .iter()
                    .map(|(_, state)| nanoseconds(state.venue_time())),
            )),
        ];
        columns.extend(levels(DepthState::bids));
        columns.extend(levels(DepthState::asks));
        let flows: Vec<[(&str, u64); FLOW_COLUMNS]> = states
            .iter()
            .map(|(_, state)| flow_columns(&state.flow()))
            .collect();
        columns.extend((0..FLOW_COLUMNS).map(|index| {
            Arc::new(UInt64Array::from_iter_values(
                flows.iter().map(|columns| columns[index].1),
            )) as ArrayRef
        }));
        let batch =
            RecordBatch::try_new(self.schema.clone(), columns).map_err(DepthRefusal::writing)?;
        self.writer.write(&batch).map_err(DepthRefusal::writing)?;
        self.rows += u64::try_from(states.len()).expect("a batch's rows fit u64");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each instant is written as zone-less nanoseconds, as the walk's tables are, so DuckDB joins the two at the
    /// nanosecond rather than truncating this one to a microsecond `TIMESTAMPTZ`.
    #[test]
    fn test_depth_instants_are_zone_less_nanoseconds() {
        let writer = DepthWriter::new().unwrap();
        for column in ["known_at", "venue_time"] {
            assert_eq!(
                writer.schema.field_with_name(column).unwrap().data_type(),
                &DataType::Timestamp(TimeUnit::Nanosecond, None),
                "{column}"
            );
        }
    }
}
