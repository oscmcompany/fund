//! A batch of ticks as the DuckDB clean wrote them to scratch, recast to the family's columns: decimals of six places
//! to millionths, zone-less nanosecond stamps to UTC, and the path parts DuckDB added as columns dropped.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int64Type, TimestampNanosecondType};
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, TimeUnit};

use super::{TicksError, schema};
use crate::common::market::ticks::Millionths;
use crate::common::storage::{TickKind, TickProvider};

/// The columns DuckDB read off a scratch file's hive path, which restate the key and are dropped.
const PATH_COLUMNS: [&str; 5] = ["day", "month", "provider", "stage", "year"];

/// The scale every decimal in scratch is written at.
const SCRATCH_SCALE: i8 = 6;

fn refused(name: &str, found: &DataType) -> TicksError {
    TicksError::Schema {
        found: format!("{name} {found}"),
    }
}

/// `column` recast to `target`, refusing any pairing the DuckDB clean never wrote.
fn recast(name: &str, column: &ArrayRef, target: &DataType) -> Result<ArrayRef, TicksError> {
    match (column.data_type(), target) {
        (DataType::Decimal128(_, SCRATCH_SCALE), DataType::Int64) => {
            let decimals = column.as_primitive::<Decimal128Type>();
            let counts = decimals
                .iter()
                .map(|value| {
                    value
                        .map(|value| {
                            Millionths::from_scaled("decimal", value).map(Millionths::value)
                        })
                        .transpose()
                })
                .collect::<Result<Int64Array, _>>()
                .map_err(|refusal| TicksError::Parquet {
                    reason: format!("{name}: {refusal}"),
                })?;
            Ok(Arc::new(counts))
        }
        (
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, Some(_)),
        ) => {
            let stamps: TimestampNanosecondArray =
                column.as_primitive::<TimestampNanosecondType>().clone();
            Ok(Arc::new(stamps.with_timezone("UTC")))
        }
        (DataType::Int64, DataType::UInt64) => {
            let ids = column
                .as_primitive::<Int64Type>()
                .iter()
                .map(|value| value.map(u64::try_from).transpose())
                .collect::<Result<UInt64Array, _>>()
                .map_err(|_| refused(name, column.data_type()))?;
            Ok(Arc::new(ids))
        }
        (DataType::List(_), DataType::List(field)) => {
            let lists = column.as_list::<i32>();
            let letters = lists.values().data_type();
            if letters != &DataType::Utf8 {
                return Err(refused(name, letters));
            }
            Ok(Arc::new(ListArray::new(
                Arc::clone(field),
                lists.offsets().clone(),
                Arc::clone(lists.values()),
                lists.nulls().cloned(),
            )))
        }
        (found, target) if found == target => Ok(Arc::clone(column)),
        (found, _) => Err(refused(name, found)),
    }
}

/// A scratch batch of `provider`'s `kind` as the family's columns; refused when a column is missing, of a type the
/// clean never wrote, or extra beyond the path parts.
pub fn from_scratch(
    batch: &RecordBatch,
    kind: TickKind,
    provider: TickProvider,
) -> Result<RecordBatch, TicksError> {
    let family = schema(kind, provider);
    let extra: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| {
            family.field_with_name(name).is_err() && !PATH_COLUMNS.contains(&name.as_str())
        })
        .collect();
    if !extra.is_empty() {
        return Err(TicksError::Schema {
            found: extra.join(", "),
        });
    }
    let columns = family
        .fields()
        .iter()
        .map(|field: &Arc<Field>| {
            let name = field.name();
            let column = batch
                .column_by_name(name)
                .ok_or_else(|| TicksError::Schema {
                    found: format!("no {name}"),
                })?;
            recast(name, column, field.data_type())
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::new(family), columns).map_err(|error| TicksError::Schema {
        found: error.to_string(),
    })
}
