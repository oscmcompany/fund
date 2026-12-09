//! A batch of ticks as the DuckDB clean wrote them to scratch, recast to the family's columns: decimals of six places
//! to millionths, zone-less nanosecond stamps to UTC, and the path parts DuckDB added as columns dropped.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int64Type, TimestampNanosecondType};
use arrow_array::{
    Array, ArrayRef, Int64Array, ListArray, RecordBatch, TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, TimeUnit};

use super::{StoredFooter, TicksError, schema};
use crate::common::journal::Unverified;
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

/// What a rerun of the copy makes of a session already in the family, from its footer and the scratch file's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    /// The family's file counts the scratch file's rows, so it stands and is journaled with them.
    Verified { rows: u64 },
    /// The family's file is unreadable or counts other rows, so it is deleted and copied again.
    Unverified(Unverified),
    /// The scratch file's footer gives no count to check against, so the family's file is left as it is.
    Unverifiable { reason: String },
}

/// Whether the family's file of a session, its footer read as `archived`, holds what the scratch file's footer counts.
pub fn verify_found(archived: &StoredFooter, scratch: &StoredFooter) -> Found {
    let counted = match scratch {
        StoredFooter::Rows(counted) => *counted,
        StoredFooter::Unreadable { reason } => {
            return Found::Unverifiable {
                reason: format!("the scratch file {reason}"),
            };
        }
    };
    let Ok(rows) = u64::try_from(counted) else {
        return Found::Unverifiable {
            reason: format!("the scratch footer counts {counted} rows"),
        };
    };
    match archived {
        StoredFooter::Rows(archived) if *archived == counted => Found::Verified { rows },
        StoredFooter::Rows(archived) => Found::Unverified(Unverified::FooterMismatch {
            archived: *archived,
            scratch: rows,
        }),
        StoredFooter::Unreadable { reason } => Found::Unverified(Unverified::UnreadableFooter {
            reason: reason.clone(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Decimal128Array, StringArray};
    use arrow_schema::Schema;

    use super::*;

    /// A Massive trade batch as DuckDB wrote scratch: decimals of six places, zone-less stamps, and the path parts.
    fn scratch_trades(extra: Option<&str>) -> RecordBatch {
        let text = |value: Option<&str>| -> ArrayRef { Arc::new(StringArray::from(vec![value])) };
        let decimal = |precision: u8, value: i128| -> ArrayRef {
            Arc::new(
                Decimal128Array::from(vec![Some(value)])
                    .with_precision_and_scale(precision, 6)
                    .unwrap(),
            )
        };
        let stamp = |value: Option<i64>| -> ArrayRef {
            Arc::new(TimestampNanosecondArray::from(vec![value]))
        };
        let mut columns: Vec<(&str, ArrayRef)> = vec![
            ("ticker", text(Some("AAA"))),
            ("conditions", text(Some("12,37"))),
            ("correction", text(None)),
            ("exchange", text(Some("4"))),
            ("id", text(Some("71675"))),
            ("participant_timestamp", stamp(None)),
            ("price", decimal(18, 10_005_000)),
            ("sequence_number", Arc::new(Int64Array::from(vec![Some(9)]))),
            ("sip_timestamp", stamp(Some(1_796_394_600_000_000_001))),
            ("size", decimal(20, 100_000_000)),
            ("tape", text(Some("3"))),
            ("trf_id", text(None)),
            ("trf_timestamp", stamp(None)),
            ("day", text(Some("05"))),
            ("month", text(Some("01"))),
            ("provider", text(Some("massive"))),
            ("stage", text(Some("raw"))),
            ("year", Arc::new(Int64Array::from(vec![Some(2026)]))),
        ];
        if let Some(name) = extra {
            columns.push((name, text(Some("x"))));
        }
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns.into_iter().map(|(_, column)| column).collect(),
        )
        .unwrap()
    }

    /// Decimals become millionths, stamps become UTC at the same nanosecond, the path parts go and nothing else does.
    #[test]
    fn test_a_scratch_batch_recasts_to_the_familys_columns() {
        let recast = from_scratch(
            &scratch_trades(None),
            TickKind::Trades,
            TickProvider::Massive,
        )
        .unwrap();
        assert_eq!(
            recast.schema().fields(),
            schema(TickKind::Trades, TickProvider::Massive).fields()
        );
        let column = |name| recast.column_by_name(name).unwrap();
        assert_eq!(
            column("price").as_primitive::<Int64Type>().value(0),
            10_005_000
        );
        assert_eq!(
            column("size").as_primitive::<Int64Type>().value(0),
            100_000_000
        );
        let stamps = column("sip_timestamp").as_primitive::<TimestampNanosecondType>();
        assert_eq!(stamps.value(0), 1_796_394_600_000_000_001);
        assert_eq!(stamps.timezone(), Some("UTC"));
        assert!(column("participant_timestamp").is_null(0));
        assert_eq!(column("conditions").as_string::<i32>().value(0), "12,37");
    }

    /// A found file stands only when its footer counts exactly the scratch file's rows, is copied again when it does not,
    /// and is left alone when the scratch footer gives no count.
    #[test]
    fn test_a_found_file_stands_only_when_it_counts_the_scratch_rows() {
        let unreadable = || StoredFooter::Unreadable {
            reason: "does not end as Parquet".to_string(),
        };
        assert_eq!(
            verify_found(&StoredFooter::Rows(12), &StoredFooter::Rows(12)),
            Found::Verified { rows: 12 }
        );
        assert_eq!(
            verify_found(&StoredFooter::Rows(11), &StoredFooter::Rows(12)),
            Found::Unverified(Unverified::FooterMismatch {
                archived: 11,
                scratch: 12
            })
        );
        assert_eq!(
            verify_found(&StoredFooter::Rows(-12), &StoredFooter::Rows(12)),
            Found::Unverified(Unverified::FooterMismatch {
                archived: -12,
                scratch: 12
            })
        );
        assert_eq!(
            verify_found(&unreadable(), &StoredFooter::Rows(12)),
            Found::Unverified(Unverified::UnreadableFooter {
                reason: "does not end as Parquet".to_string()
            })
        );
        for scratch in [unreadable(), StoredFooter::Rows(-1)] {
            assert!(
                matches!(
                    verify_found(&StoredFooter::Rows(12), &scratch),
                    Found::Unverifiable { .. }
                ),
                "{scratch:?}"
            );
        }
        assert!(matches!(
            verify_found(&StoredFooter::Rows(-1), &StoredFooter::Rows(-1)),
            Found::Unverifiable { .. }
        ));
    }

    /// A column outside the family and the path parts is refused rather than dropped.
    #[test]
    fn test_an_unknown_scratch_column_is_refused() {
        assert_eq!(
            from_scratch(
                &scratch_trades(Some("vendor_note")),
                TickKind::Trades,
                TickProvider::Massive
            )
            .map(|_| ()),
            Err(TicksError::Schema {
                found: "vendor_note".to_string()
            })
        );
        assert!(matches!(
            from_scratch(
                &scratch_trades(None),
                TickKind::Quotes,
                TickProvider::Massive
            ),
            Err(TicksError::Schema { .. })
        ));
    }
}
