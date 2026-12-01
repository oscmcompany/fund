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

/// A decayed weighted mean: the decayed sum of weighted values over the decayed sum of weights.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DecayedMean {
    weighted: Decayed,
    weight: Decayed,
}

impl DecayedMean {
    pub fn zero(as_of: DateTime<Utc>) -> Self {
        Self {
            weighted: Decayed::zero(as_of),
            weight: Decayed::zero(as_of),
        }
    }

    /// Adds `value` with `weight` at `at`.
    pub fn add(self, at: DateTime<Utc>, value: f64, weight: f64, half_life: HalfLife) -> Self {
        Self {
            weighted: self.weighted.add(at, value * weight, half_life),
            weight: self.weight.add(at, weight, half_life),
        }
    }

    /// The mean, or `None` where no weight remains; both sums share an `as_of` and decay alike, so the mean holds until
    /// the next add and is read undecayed, where an idle gap cannot underflow the weight to nothing.
    pub fn mean(self) -> Option<f64> {
        match self.weight.value == 0.0 {
            true => None,
            false => Some(self.weighted.value / self.weight.value),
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

    fn any_segment() -> impl Strategy<Value = (i64, Vec<f64>)> {
        (0..3_600_000i64, prop::collection::vec(0.0..1e6f64, 0..4))
    }

    /// Segments of amounts at strictly later instants, so every combine reads left to right in time.
    fn segment(start: i64, amounts: &[f64]) -> DecayedSegment {
        amounts
            .iter()
            .enumerate()
            .fold(DecayedSegment::empty(), |segment, (index, amount)| {
                segment.combine(DecayedSegment::point(
                    instant(start + index as i64 * 700),
                    *amount,
                ))
            })
    }

    fn segments_close(left: DecayedSegment, right: DecayedSegment) -> bool {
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
                        .all(|(left, right)| close(*left, right))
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

        /// Law 3: segments combine associatively, with `Empty` as identity, and their whole agrees with `Decayed`.
        #[test]
        fn property_decayed_segments_are_a_monoid(
            (first, first_amounts) in any_segment(),
            (second, second_amounts) in any_segment(),
            (third, third_amounts) in any_segment(),
        ) {
            let left = segment(first, &first_amounts);
            let middle = segment(first + 10_000_000 + second, &second_amounts);
            let right = segment(first + 20_000_000 + third, &third_amounts);
            prop_assert!(segments_close(left.combine(middle).combine(right), left.combine(middle.combine(right))));
            prop_assert_eq!(DecayedSegment::empty().combine(left), left);
            prop_assert_eq!(left.combine(DecayedSegment::empty()), left);
            let whole = first_amounts.iter().enumerate().fold(
                Decayed::zero(instant(first)),
                |decayed, (index, amount)| {
                    decayed.add(instant(first + index as i64 * 700), *amount, HalfLife(SecondsBack::Thirty))
                },
            );
            match left {
                DecayedSegment::Spanning { end, values } => {
                    prop_assert!(close(values[1], whole.at(end, HalfLife(SecondsBack::Thirty))));
                }
                DecayedSegment::Empty => prop_assert!(first_amounts.is_empty()),
            }
        }
    }
}
