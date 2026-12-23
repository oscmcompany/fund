//! Reads a named column of an Arrow batch as the array type it is written as.

use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;

/// Why a column was not read: the batch has none by that name, or holds it as another type.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ColumnRefusal {
    #[error("the column `{name}` is absent")]
    Missing { name: String },
    #[error("the column `{name}` holds {found}, not {expected}")]
    Mistyped {
        name: String,
        expected: &'static str,
        found: DataType,
    },
}

/// `batch`'s column `name` downcast to `T`, which `expected` describes.
pub fn typed<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    expected: &'static str,
) -> Result<&'a T, ColumnRefusal> {
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| ColumnRefusal::Missing { name: name.into() })?;
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| ColumnRefusal::Mistyped {
            name: name.into(),
            expected,
            found: array.data_type().clone(),
        })
}
