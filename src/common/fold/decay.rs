//! Sums that fade with elapsed time, applied lazily: a value is decayed only when it is read or added to.

use chrono::{DateTime, Utc};
use strum::IntoEnumIterator;

use super::lookback::SecondsBack;
use crate::common::monoid::Monoid;

/// How long a decayed sum takes to halve: one of the lookback spans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HalfLife(pub SecondsBack);

impl HalfLife {
    pub const COUNT: usize = <SecondsBack as strum::EnumCount>::COUNT;

    /// Every half-life, shortest first, in the order the decayed arrays hold them.
    pub fn all() -> impl Iterator<Item = Self> {
        SecondsBack::iter().map(Self)
    }

    /// The share of a value left after `from` to `to`; `to` must not precede `from`.
    fn remaining(self, from: DateTime<Utc>, to: DateTime<Utc>) -> f64 {
        let elapsed = (to - from)
            .num_nanoseconds()
            .expect("a session spans under 292 years");
        debug_assert!(
            elapsed >= 0,
            "a decayed value is never read before its as_of"
        );
        (-(elapsed as f64) / (f64::from(self.0.seconds().get()) * 1e9)).exp2()
    }
}

/// A sum decayed by elapsed time: worth `value` at `as_of`, halving every half-life after it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Decayed {
    as_of: DateTime<Utc>,
    value: f64,
}

impl Decayed {
    /// Nothing yet, as of `as_of`.
    pub fn zero(as_of: DateTime<Utc>) -> Self {
        Self { as_of, value: 0.0 }
    }

    /// The sum's worth at `instant`, which must not precede `as_of`.
    pub fn at(self, instant: DateTime<Utc>, half_life: HalfLife) -> f64 {
        self.value * half_life.remaining(self.as_of, instant)
    }

    /// The sum decayed to `at` with `amount` added there.
    pub fn add(self, at: DateTime<Utc>, amount: f64, half_life: HalfLife) -> Self {
        Self {
            as_of: at,
            value: self.at(at, half_life) + amount,
        }
    }
}

/// A decayed weighted mean: the decayed sum of weighted values over the decayed sum of weights, both worth their
/// value at `as_of`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DecayedMean {
    as_of: DateTime<Utc>,
    weighted: f64,
    weight: f64,
}

impl DecayedMean {
    pub fn zero(as_of: DateTime<Utc>) -> Self {
        Self {
            as_of,
            weighted: 0.0,
            weight: 0.0,
        }
    }

    /// Adds `value` with `weight` at `at`, which must not precede `as_of`.
    pub fn add(self, at: DateTime<Utc>, value: f64, weight: f64, half_life: HalfLife) -> Self {
        let remaining = half_life.remaining(self.as_of, at);
        Self {
            as_of: at,
            weighted: self.weighted * remaining + value * weight,
            weight: self.weight * remaining + weight,
        }
    }

    /// The mean, or `None` where no weight remains; both sums decay alike, so the mean holds until the next add and
    /// is read undecayed, where an idle gap cannot underflow the weight to nothing.
    pub fn mean(self) -> Option<f64> {
        match self.weight == 0.0 {
            true => None,
            false => Some(self.weighted / self.weight),
        }
    }
}

/// What one stretch of events adds to a decayed sum under every half-life, worth `values` at `end`, so stretches folded
/// apart combine into the whole.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DecayedSegment {
    Empty,
    Spanning {
        end: DateTime<Utc>,
        values: [f64; HalfLife::COUNT],
    },
}

impl DecayedSegment {
    /// One amount added at `at`.
    pub fn point(at: DateTime<Utc>, amount: f64) -> Self {
        Self::Spanning {
            end: at,
            values: [amount; HalfLife::COUNT],
        }
    }
}

/// The left stretch decayed to the right's end, plus the right; the right must not end before the left.
impl Monoid for DecayedSegment {
    fn empty() -> Self {
        Self::Empty
    }

    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Empty, other) => other,
            (left @ Self::Spanning { .. }, Self::Empty) => left,
            (
                Self::Spanning {
                    end: left_end,
                    values: left,
                },
                Self::Spanning { end, values: right },
            ) => {
                let mut values = right;
                for ((value, left), half_life) in values.iter_mut().zip(left).zip(HalfLife::all()) {
                    *value += left * half_life.remaining(left_end, end);
                }
                Self::Spanning { end, values }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeDelta, TimeZone};
    use proptest::prelude::*;

    use super::*;

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn close(left: f64, right: f64) -> bool {
        (left - right).abs() <= 1e-12 * left.abs().max(right.abs()).max(f64::MIN_POSITIVE)
    }

    #[test]
    fn test_a_decayed_sum_halves_every_half_life() {
        let half_life = HalfLife(SecondsBack::Five);
        let decayed = Decayed::zero(instant(0)).add(instant(0), 8.0, half_life);
        assert_eq!(decayed.at(instant(5_000), half_life), 4.0);
        assert_eq!(decayed.at(instant(15_000), half_life), 1.0);
        assert_eq!(
            decayed
                .add(instant(5_000), 1.0, half_life)
                .at(instant(10_000), half_life),
            2.5
        );
        let mean = DecayedMean::zero(instant(0))
            .add(instant(0), 10.0, 1.0, half_life)
            .add(instant(5_000), 4.0, 1.0, half_life);
        assert_eq!(mean.mean(), Some(6.0));
        assert_eq!(DecayedMean::zero(instant(0)).mean(), None);
    }

    #[test]
    fn test_half_lives_follow_the_lookback_spans() {
        let seconds: Vec<u32> = HalfLife::all()
            .map(|half_life| half_life.0.seconds().get())
            .collect();
        assert_eq!(seconds, vec![5, 30, 60, 120, 300, 900, 1800]);
        assert_eq!(HalfLife::all().count(), HalfLife::COUNT);
    }

    fn any_half_life() -> impl Strategy<Value = HalfLife> {
        prop::sample::select(HalfLife::all().collect::<Vec<_>>())
    }

    /// A segment built directly, `Empty` or ending `gap` milliseconds after `start` with signed values under every
    /// half-life, so the generator never passes through the combine under test.
    fn any_segment() -> impl Strategy<Value = (i64, Option<[f64; HalfLife::COUNT]>)> {
        (
            0..3_600_000i64,
            prop::option::weighted(0.85, prop::array::uniform7(-1e6..1e6f64)),
        )
    }

    fn segment(end: i64, values: Option<[f64; HalfLife::COUNT]>) -> DecayedSegment {
        match values {
            Some(values) => DecayedSegment::Spanning {
                end: instant(end),
                values,
            },
            None => DecayedSegment::Empty,
        }
    }

    /// Whether two segments agree within rounding at `scale`, the largest magnitude that went into either.
    fn segments_close(left: DecayedSegment, right: DecayedSegment, scale: f64) -> bool {
        match (left, right) {
            (DecayedSegment::Empty, DecayedSegment::Empty) => true,
            (
                DecayedSegment::Spanning {
                    end: left_end,
                    values: left,
                },
                DecayedSegment::Spanning {
                    end: right_end,
                    values: right,
                },
            ) => {
                left_end == right_end
                    && left
                        .iter()
                        .zip(right)
                        .all(|(left, right)| (left - right).abs() <= 1e-12 * scale)
            }
            (DecayedSegment::Empty, DecayedSegment::Spanning { .. })
            | (DecayedSegment::Spanning { .. }, DecayedSegment::Empty) => false,
        }
    }

    proptest! {
        /// Law 3: decaying to `t1` and then to `t2` is decaying to `t2`.
        #[test]
        fn property_decay_composes_across_a_split_interval(
            half_life in any_half_life(),
            amount in -1e9..1e9f64,
            first in 0..3_600_000i64,
            second in 0..3_600_000i64,
        ) {
            let (first, second) = (first.min(second), first.max(second));
            let decayed = Decayed::zero(instant(0)).add(instant(0), amount, half_life);
            let split = decayed.add(instant(first), 0.0, half_life).at(instant(second), half_life);
            prop_assert!(close(split, decayed.at(instant(second), half_life)));
        }

        /// Law 4: a zero-length step returns the value exactly.
        #[test]
        fn property_a_zero_length_decay_is_the_identity(
            half_life in any_half_life(),
            amount in -1e9..1e9f64,
            at in 0..3_600_000i64,
        ) {
            let decayed = Decayed::zero(instant(0)).add(instant(at), amount, half_life);
            prop_assert_eq!(decayed.at(instant(at), half_life), amount);
        }

        /// Law 3: segments combine associatively under every half-life, with `Empty` as identity.
        #[test]
        fn property_decayed_segments_are_a_monoid(
            (first, first_values) in any_segment(),
            (second, second_values) in any_segment(),
            (third, third_values) in any_segment(),
        ) {
            let left = segment(first, first_values);
            let middle = segment(first + second, second_values);
            let right = segment(first + second + third, third_values);
            let scale = [first_values, second_values, third_values]
                .into_iter()
                .flatten()
                .flatten()
                .fold(1.0, |scale: f64, value| scale.max(value.abs()));
            prop_assert!(segments_close(
                left.combine(middle).combine(right),
                left.combine(middle.combine(right)),
                scale,
            ));
            prop_assert_eq!(DecayedSegment::empty().combine(left), left);
            prop_assert_eq!(left.combine(DecayedSegment::empty()), left);
        }

        /// A segment folded from signed amounts agrees with `Decayed` under every half-life.
        #[test]
        fn property_a_segment_of_points_agrees_with_a_decayed_sum(
            start in 0..3_600_000i64,
            amounts in prop::collection::vec((0..5_000i64, -1e6..1e6f64), 1..6),
        ) {
            let mut at = start;
            let points: Vec<(i64, f64)> = amounts
                .into_iter()
                .map(|(gap, amount)| {
                    at += gap;
                    (at, amount)
                })
                .collect();
            let folded = points.iter().fold(DecayedSegment::empty(), |segment, (at, amount)| {
                segment.combine(DecayedSegment::point(instant(*at), *amount))
            });
            let scale = points.iter().fold(1.0, |scale: f64, (_, amount)| scale.max(amount.abs()));
            let DecayedSegment::Spanning { end, values } = folded else {
                return Err(TestCaseError::fail("a segment of points spans them"));
            };
            prop_assert_eq!(end, instant(at));
            for (value, half_life) in values.into_iter().zip(HalfLife::all()) {
                let whole = points.iter().fold(Decayed::zero(instant(start)), |decayed, (at, amount)| {
                    decayed.add(instant(*at), *amount, half_life)
                });
                prop_assert!((value - whole.at(end, half_life)).abs() <= 1e-9 * scale, "{:?}", half_life);
            }
        }

        /// A decayed mean is the decayed weighted sum over the decayed weight, each kept apart.
        #[test]
        fn property_a_decayed_mean_divides_two_decayed_sums(
            half_life in any_half_life(),
            additions in prop::collection::vec((0..5_000i64, -1e3..1e3f64, 0.0..1e3f64), 1..6),
        ) {
            let mut at = 0;
            let (mut mean, mut weighted, mut weight) =
                (DecayedMean::zero(instant(0)), Decayed::zero(instant(0)), Decayed::zero(instant(0)));
            for (gap, value, added) in additions {
                at += gap;
                mean = mean.add(instant(at), value, added, half_life);
                weighted = weighted.add(instant(at), value * added, half_life);
                weight = weight.add(instant(at), added, half_life);
            }
            let (weighted, weight) = (weighted.at(instant(at), half_life), weight.at(instant(at), half_life));
            match mean.mean() {
                Some(mean) => prop_assert!(close(mean, weighted / weight)),
                None => prop_assert_eq!(weight, 0.0),
            }
        }
    }
}
