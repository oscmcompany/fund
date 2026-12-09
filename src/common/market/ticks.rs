//! A vendor's ticks cast to our types and nothing else: prices and sizes to millionths, stamps to UTC instants,
//! every row and column kept, so a value the domain would refuse is still stored and refused when read; a value no
//! stored type can hold is stored absent and counted against its column.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Millionths of a dollar or of a share per unit, the scale every price and size column is stored at.
const MILLIONTHS_PER_UNIT: f64 = 1_000_000.0;

/// Nanoseconds in a minute, the span of one row group of a session file.
const NANOSECONDS_PER_MINUTE: i64 = 60_000_000_000;

/// A price or size as the vendor stated it, counted in millionths; unvalidated, since the family keeps every row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Millionths(i64);

/// Why a value was not cast, naming the column and the value that refused.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum CastRefusal {
    #[error("{column} holds {value}, which is not finite")]
    NotFinite { column: &'static str, value: f64 },
    #[error("{column} holds {value} millionths, past what a signed 64-bit count holds")]
    OutOfRange { column: &'static str, value: i128 },
}

impl Millionths {
    /// A vendor's float, scaled and rounded half away from zero, as DuckDB casts a `DOUBLE` to `DECIMAL(_, 6)`.
    pub fn from_float(column: &'static str, value: f64) -> Result<Self, CastRefusal> {
        let scaled = value * MILLIONTHS_PER_UNIT;
        if !scaled.is_finite() {
            return Err(CastRefusal::NotFinite { column, value });
        }
        let rounded = scaled.round();
        // A float past the range of `i64` saturates in the cast below, so it is refused first.
        if rounded < i64::MIN as f64 || rounded >= i64::MAX as f64 {
            return Err(CastRefusal::OutOfRange {
                column,
                value: rounded as i128,
            });
        }
        Ok(Self(rounded as i64))
    }

    /// A decimal already counted in millionths, narrowed to 64 bits.
    pub fn from_scaled(column: &'static str, value: i128) -> Result<Self, CastRefusal> {
        i64::try_from(value)
            .map(Self)
            .map_err(|_| CastRefusal::OutOfRange { column, value })
    }

    pub fn value(self) -> i64 {
        self.0
    }
}

/// How many values of each column did not cast and were stored absent instead.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RefusedCasts(BTreeMap<String, u64>);

impl RefusedCasts {
    /// Counts one value of `column` stored absent.
    pub fn note(&mut self, column: &str) {
        *self.0.entry(column.to_string()).or_default() += 1;
    }

    /// Adds every count of `other` to this one.
    pub fn absorb(&mut self, other: &Self) {
        for (column, count) in &other.0 {
            *self.0.entry(column.clone()).or_default() += count;
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn counts(&self) -> &BTreeMap<String, u64> {
        &self.0
    }

    /// `cast`'s value, or absent with its column counted when it did not cast.
    pub fn kept(
        &mut self,
        column: &'static str,
        cast: Result<Millionths, CastRefusal>,
    ) -> Option<Millionths> {
        match cast {
            Ok(value) => Some(value),
            Err(_) => {
                self.note(column);
                None
            }
        }
    }
}

/// A minute of the UTC timeline, counted from the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Minute(i64);

impl Minute {
    /// The minute holding `nanoseconds` since the epoch, earlier instants included.
    pub fn of_nanoseconds(nanoseconds: i64) -> Self {
        Self(nanoseconds.div_euclid(NANOSECONDS_PER_MINUTE))
    }
}

/// Which row group of a session file a row lands in: its stamp's minute, or the last group for a row with no stamp,
/// which a reader taking groups by their stamps reads after every stamped one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Placement {
    Minute(Minute),
    Unstamped,
}

impl Placement {
    pub fn of(stamp_nanoseconds: Option<i64>) -> Self {
        match stamp_nanoseconds {
            Some(nanoseconds) => Self::Minute(Minute::of_nanoseconds(nanoseconds)),
            None => Self::Unstamped,
        }
    }
}

/// One Alpaca quote as served, cast: the ticker it was filed under and every field of the row, absent where the row
/// omits it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlpacaQuoteTick {
    pub ticker: String,
    pub timestamp: Option<DateTime<Utc>>,
    pub bid_price: Option<Millionths>,
    pub bid_size: Option<Millionths>,
    pub ask_price: Option<Millionths>,
    pub ask_size: Option<Millionths>,
    pub bid_exchange: Option<String>,
    pub ask_exchange: Option<String>,
    /// `None` where the row carries no condition list, kept apart from an empty one.
    pub conditions: Option<Vec<String>>,
    pub tape: Option<String>,
}

/// One Alpaca trade as served, cast: the ticker it was filed under and every field of the row, absent where the row
/// omits it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlpacaTradeTick {
    pub ticker: String,
    pub timestamp: Option<DateTime<Utc>>,
    pub price: Option<Millionths>,
    pub size: Option<Millionths>,
    /// `None` where the row carries no condition list, kept apart from an empty one.
    pub conditions: Option<Vec<String>>,
    pub exchange: Option<String>,
    pub tape: Option<String>,
    pub id: Option<u64>,
    pub update: Option<String>,
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    /// Halves round away from zero on both sides, as DuckDB's cast rounds them.
    #[test]
    fn test_a_half_millionth_rounds_away_from_zero() {
        let cast = |value| Millionths::from_float("price", value).map(Millionths::value);
        assert_eq!(cast(0.0000005), Ok(1));
        assert_eq!(cast(0.0000025), Ok(3));
        assert_eq!(cast(-0.0000005), Ok(-1));
        assert_eq!(cast(2.0000025), Ok(2_000_003));
        assert_eq!(cast(0.1234565), Ok(123_457));
        assert_eq!(cast(187.42), Ok(187_420_000));
        assert_eq!(cast(0.0), Ok(0));
    }

    #[test]
    fn test_a_value_past_the_count_is_refused_with_its_column() {
        assert!(matches!(
            Millionths::from_float("size", 1e13),
            Err(CastRefusal::OutOfRange { column: "size", .. })
        ));
        assert!(matches!(
            Millionths::from_float("size", f64::INFINITY),
            Err(CastRefusal::NotFinite { column: "size", .. })
        ));
        assert_eq!(
            Millionths::from_scaled("price", i128::from(i64::MAX) + 1),
            Err(CastRefusal::OutOfRange {
                column: "price",
                value: 9_223_372_036_854_775_808
            })
        );
        assert_eq!(
            Millionths::from_scaled("price", -5).map(Millionths::value),
            Ok(-5)
        );
    }

    /// A minute holds its first nanosecond and not the next minute's, before the epoch too, and the unstamped last.
    #[test]
    fn test_a_row_is_placed_in_its_stamps_minute_and_the_unstamped_last() {
        let open = 1_764_858_600_000_000_000_i64; // 2025-12-04T14:30:00Z
        assert_eq!(
            Placement::of(Some(open)),
            Placement::of(Some(open + 59_999_999_999))
        );
        assert_ne!(
            Placement::of(Some(open)),
            Placement::of(Some(open + 60_000_000_000))
        );
        assert_ne!(Placement::of(Some(open)), Placement::of(Some(open - 1)));
        assert_eq!(Minute::of_nanoseconds(-1), Minute(-1));
        assert_eq!(Minute::of_nanoseconds(0), Minute(0));
        assert!(Placement::of(Some(i64::MAX)) < Placement::Unstamped);
    }

    /// A value that did not cast is kept absent and counted under its column, and counts add across pages.
    #[test]
    fn test_a_refused_cast_is_kept_absent_and_counted() {
        let mut refused = RefusedCasts::default();
        assert_eq!(
            refused.kept("price", Millionths::from_float("price", f64::INFINITY)),
            None
        );
        assert_eq!(
            refused
                .kept("price", Millionths::from_float("price", 1.5))
                .map(Millionths::value),
            Some(1_500_000)
        );
        let mut page = RefusedCasts::default();
        page.note("price");
        page.note("timestamp");
        refused.absorb(&page);
        assert_eq!(
            refused.counts(),
            &BTreeMap::from([("price".to_string(), 2), ("timestamp".to_string(), 1)])
        );
        assert_eq!(
            serde_json::to_string(&refused).unwrap(),
            r#"{"price":2,"timestamp":1}"#
        );
    }

    proptest! {
        /// Placement preserves the order of stamps, so groups taken in placement order are taken in time order.
        #[test]
        fn property_placement_is_monotone(first in any::<i64>(), second in any::<i64>()) {
            let (earlier, later) = (first.min(second), first.max(second));
            prop_assert!(Placement::of(Some(earlier)) <= Placement::of(Some(later)));
        }

        /// A value already on the millionth grid casts to exactly that count.
        #[test]
        fn property_a_value_on_the_grid_casts_exactly(count in -1_000_000_000_000_i64..1_000_000_000_000) {
            let value = count as f64 / MILLIONTHS_PER_UNIT;
            prop_assert_eq!(Millionths::from_float("price", value).map(Millionths::value), Ok(count));
        }
    }
}
