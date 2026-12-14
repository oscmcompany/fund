//! Observed arrival lag of streamed events (`arrived - known_at`) and the reorder window and stale-read bound derived
//! from its high quantiles over prior sessions' journaled lag, the bounds journaled at session open.

use std::collections::BTreeMap;

use chrono::TimeDelta;
use serde::{Deserialize, Serialize};

use super::timing::ModelReadDelay;
use crate::common::monoid::Monoid;

/// Upper bounds in microseconds for arrival-lag histogram buckets; lags past the last land in `OVERFLOW_BUCKET`.
const BUCKET_UPPER_BOUNDS_MICROSECONDS: [u64; 23] = [
    0, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 150_000, 200_000, 250_000, 300_000,
    400_000, 500_000, 750_000, 1_000_000, 1_500_000, 2_000_000, 3_000_000, 5_000_000, 10_000_000,
    30_000_000, 60_000_000,
];

/// Bucket key for lags exceeding `BUCKET_UPPER_BOUNDS_MICROSECONDS`'s last entry (one minute).
const OVERFLOW_BUCKET: u64 = u64::MAX;

/// Why a streamed event did not fold where it belonged, by kind, journaled beside the arrival lag distribution.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum LateKind {
    /// Arrived after the reorder window had passed an event stamped after it, so it was refused.
    OutOfOrder,
    /// Folded, but stamped at or before a read already taken, which it would have changed had it come in time.
    AfterRead,
    /// Stamped outside the session's hours, or a pause or resumption before the pause window opened.
    OutsideSession,
    /// Of a name the fold does not hold.
    NotAMember,
    /// Folded, but after an event of its own instant that the tape places after it.
    Misplaced,
}

/// Bucketed microsecond arrival lag (`arrived - known_at`) of events folded or refused out of order, and late counts; a
/// commutative monoid so per-bar records fold across runs and sessions without losing quantile accuracy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrivalLag {
    count: u64,
    min_microseconds: Option<i64>,
    max_microseconds: Option<i64>,
    /// Counts keyed by bucket upper bound in microseconds (`u64::MAX` for lags past one minute).
    #[serde(with = "microsecond_buckets")]
    buckets: BTreeMap<u64, u64>,
    #[serde(default)]
    late: BTreeMap<LateKind, u64>,
}

/// Serializes and deserializes `BTreeMap<u64, u64>` through string keys so tagged `Observation` buffering round-trips.
mod microsecond_buckets {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer>(
        buckets: &BTreeMap<u64, u64>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let keyed: BTreeMap<String, u64> = buckets
            .iter()
            .map(|(bound, count)| (bound.to_string(), *count))
            .collect();
        keyed.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<u64, u64>, D::Error> {
        let keyed = BTreeMap::<String, u64>::deserialize(deserializer)?;
        keyed
            .into_iter()
            .map(|(key, count)| {
                key.parse::<u64>()
                    .map(|bound| (bound, count))
                    .map_err(serde::de::Error::custom)
            })
            .collect()
    }
}

impl ArrivalLag {
    /// Records one folded event's `lag = arrived - known_at`; negative clock skew lands in the zero bucket while
    /// keeping `min_microseconds` signed so skew remains visible.
    pub fn record(&mut self, lag: TimeDelta) {
        let microseconds =
            lag.num_microseconds()
                .unwrap_or_else(|| match lag < TimeDelta::zero() {
                    true => i64::MIN,
                    false => i64::MAX,
                });
        self.count = self.count.saturating_add(1);
        self.min_microseconds = Some(
            self.min_microseconds
                .map_or(microseconds, |existing| existing.min(microseconds)),
        );
        self.max_microseconds = Some(
            self.max_microseconds
                .map_or(microseconds, |existing| existing.max(microseconds)),
        );
        let bucket = bucket_for(microseconds);
        let entry = self.buckets.entry(bucket).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    /// Tallies one late event by kind.
    pub fn record_late(&mut self, kind: LateKind) {
        let entry = self.late.entry(kind).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0 && self.late.is_empty()
    }

    pub fn min_microseconds(&self) -> Option<i64> {
        self.min_microseconds
    }

    pub fn max_microseconds(&self) -> Option<i64> {
        self.max_microseconds
    }

    pub fn buckets(&self) -> &BTreeMap<u64, u64> {
        &self.buckets
    }

    pub fn late(&self) -> &BTreeMap<LateKind, u64> {
        &self.late
    }

    /// Upper bound of the bucket holding the `numerator / denominator` quantile (e.g., `99, 100` for p99), using exact
    /// ceiling rank so the quantile never understates observed lag; `None` when empty or the ratio is invalid.
    pub fn quantile(&self, numerator: u64, denominator: u64) -> Option<TimeDelta> {
        if self.count == 0 || denominator == 0 || numerator == 0 || numerator > denominator {
            return None;
        }
        let target =
            (u128::from(self.count) * u128::from(numerator)).div_ceil(u128::from(denominator));
        let mut seen = 0_u128;
        let mut last_bound = 0_u64;
        for (&bound, &bucket_count) in &self.buckets {
            seen += u128::from(bucket_count);
            last_bound = bound;
            if seen >= target {
                return Some(bound_to_delta(bound, self.max_microseconds));
            }
        }
        Some(bound_to_delta(last_bound, self.max_microseconds))
    }
}

fn bucket_for(microseconds: i64) -> u64 {
    if microseconds <= 0 {
        return 0;
    }
    let unsigned = microseconds.unsigned_abs();
    BUCKET_UPPER_BOUNDS_MICROSECONDS
        .iter()
        .copied()
        .find(|&upper| unsigned <= upper)
        .unwrap_or(OVERFLOW_BUCKET)
}

fn bound_to_delta(bound: u64, max_microseconds: Option<i64>) -> TimeDelta {
    let microseconds = match bound {
        OVERFLOW_BUCKET => max_microseconds
            .filter(|&max| max > 0)
            .unwrap_or(60_000_000),
        other => i64::try_from(other).unwrap_or(i64::MAX),
    };
    TimeDelta::microseconds(microseconds)
}

impl Monoid for ArrivalLag {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(mut self, other: Self) -> Self {
        self.count = self.count.saturating_add(other.count);
        self.min_microseconds = match (self.min_microseconds, other.min_microseconds) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
        self.max_microseconds = match (self.max_microseconds, other.max_microseconds) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        };
        for (bound, count) in other.buckets {
            let entry = self.buckets.entry(bound).or_insert(0);
            *entry = entry.saturating_add(count);
        }
        for (kind, count) in other.late {
            let entry = self.late.entry(kind).or_insert(0);
            *entry = entry.saturating_add(count);
        }
        self
    }
}

/// How the session's reorder window and stale bound were set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum BoundsSource {
    /// Derived from prior sessions' journaled arrival lag quantiles (p99 window, read_delay + p99.9 stale bound).
    Derived { observations: u64, sessions: u32 },
    /// No prior arrival-lag observations were held; fell back to half the read delay and read delay plus window.
    ColdStart,
    /// Playbook runs no forecast, so events fold on arrival with zero window and zero stale bound.
    Unforecast,
}

/// The reorder window and stale-read bound a session's live fold runs under, journaled at session open; both gate the
/// stream's wall-clock arrival, which a replay's ordered tape has none of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrivalBounds {
    window_microseconds: u64,
    stale_after_microseconds: u64,
    #[serde(flatten)]
    source: BoundsSource,
}

impl ArrivalBounds {
    /// Derives the reorder window (p99 of prior arrival lag) and stale-read bound (`read_delay + p99.9`) from `prior`,
    /// each quantile held to at most `read_delay`, past which a held event would reach the model later than it trained on;
    /// falling back to `read_delay / 2` and `read_delay + window` on cold start, and zero when unforecast.
    pub fn derive(read_delay: ModelReadDelay, prior: &ArrivalLag, sessions: u32) -> Self {
        let ModelReadDelay::Under(delay) = read_delay else {
            return Self {
                window_microseconds: 0,
                stale_after_microseconds: 0,
                source: BoundsSource::Unforecast,
            };
        };
        let delay_duration = delay.duration();
        match (prior.quantile(99, 100), prior.quantile(999, 1_000)) {
            (Some(p99), Some(p999)) => {
                let window = p99.clamp(TimeDelta::zero(), delay_duration);
                let stale_after = delay_duration + p999.clamp(window, delay_duration);
                Self {
                    window_microseconds: to_microseconds(window),
                    stale_after_microseconds: to_microseconds(stale_after),
                    source: BoundsSource::Derived {
                        observations: prior.count(),
                        sessions,
                    },
                }
            }
            _ => Self::cold_start(read_delay),
        }
    }

    /// Cold-start bounds for `read_delay`: `read_delay / 2` and `read_delay + window` when forecasting, zero otherwise.
    pub fn cold_start(read_delay: ModelReadDelay) -> Self {
        match read_delay {
            ModelReadDelay::Unforecast => Self {
                window_microseconds: 0,
                stale_after_microseconds: 0,
                source: BoundsSource::Unforecast,
            },
            ModelReadDelay::Under(delay) => {
                let window = delay.duration() / 2;
                let stale_after = delay.duration() + window;
                Self {
                    window_microseconds: to_microseconds(window),
                    stale_after_microseconds: to_microseconds(stale_after),
                    source: BoundsSource::ColdStart,
                }
            }
        }
    }

    pub fn window(self) -> TimeDelta {
        TimeDelta::microseconds(i64::try_from(self.window_microseconds).unwrap_or(i64::MAX))
    }

    pub fn stale_after(self) -> TimeDelta {
        TimeDelta::microseconds(i64::try_from(self.stale_after_microseconds).unwrap_or(i64::MAX))
    }

    pub fn window_microseconds(self) -> u64 {
        self.window_microseconds
    }

    pub fn stale_after_microseconds(self) -> u64 {
        self.stale_after_microseconds
    }

    pub fn source(self) -> BoundsSource {
        self.source
    }
}

fn to_microseconds(delta: TimeDelta) -> u64 {
    delta
        .num_microseconds()
        .and_then(|value| u64::try_from(value).ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::fold::timing::ReadDelay;
    use crate::common::monoid::laws;

    #[test]
    fn test_arrival_lag_quantiles_and_derived_bounds() {
        let mut lag = ArrivalLag::empty();
        assert_eq!(lag.quantile(99, 100), None);
        // 98 events at 50ms, 1 at 200ms, 1 at 750ms -> p99 = 200ms, p99.9 = 750ms.
        for _ in 0..98 {
            lag.record(TimeDelta::milliseconds(45));
        }
        lag.record(TimeDelta::milliseconds(180));
        lag.record(TimeDelta::milliseconds(600));
        assert_eq!(lag.count(), 100);
        assert_eq!(lag.quantile(99, 100), Some(TimeDelta::milliseconds(200)));
        assert_eq!(lag.quantile(999, 1_000), Some(TimeDelta::milliseconds(750)));

        let delay = ModelReadDelay::Under(ReadDelay::from_milliseconds(1_000));
        let derived = ArrivalBounds::derive(delay, &lag, 3);
        assert_eq!(derived.window(), TimeDelta::milliseconds(200));
        assert_eq!(derived.stale_after(), TimeDelta::milliseconds(1_750));
        assert_eq!(
            derived.source(),
            BoundsSource::Derived {
                observations: 100,
                sessions: 3,
            }
        );

        // One session lagging a minute cannot hold events past the model's read delay.
        let mut stalled = ArrivalLag::empty();
        stalled.record(TimeDelta::seconds(60));
        let capped = ArrivalBounds::derive(delay, &stalled, 1);
        assert_eq!(capped.window(), TimeDelta::milliseconds(1_000));
        assert_eq!(capped.stale_after(), TimeDelta::milliseconds(2_000));

        let cold = ArrivalBounds::derive(delay, &ArrivalLag::empty(), 0);
        assert_eq!(cold.window(), TimeDelta::milliseconds(500));
        assert_eq!(cold.stale_after(), TimeDelta::milliseconds(1_500));
        assert_eq!(cold.source(), BoundsSource::ColdStart);

        let unforecast = ArrivalBounds::derive(ModelReadDelay::Unforecast, &lag, 3);
        assert_eq!(unforecast.window(), TimeDelta::zero());
        assert_eq!(unforecast.stale_after(), TimeDelta::zero());
        assert_eq!(unforecast.source(), BoundsSource::Unforecast);
    }

    #[test]
    fn test_negative_clock_skew_keeps_signed_min_and_buckets_at_zero() {
        let mut lag = ArrivalLag::empty();
        lag.record(TimeDelta::microseconds(-5_000));
        assert_eq!(lag.min_microseconds(), Some(-5_000));
        assert_eq!(lag.max_microseconds(), Some(-5_000));
        assert_eq!(lag.quantile(99, 100), Some(TimeDelta::zero()));
    }

    #[test]
    fn test_late_kind_names_agree_between_strum_and_serde() {
        let names: Vec<&'static str> = LateKind::iter().map(Into::into).collect();
        assert_eq!(
            names,
            [
                "out_of_order",
                "after_read",
                "outside_session",
                "not_a_member",
                "misplaced",
            ]
        );
        for kind in LateKind::iter() {
            let value = serde_json::to_value(kind).unwrap();
            assert_eq!(value, serde_json::json!(kind.to_string()));
            assert_eq!(serde_json::from_value::<LateKind>(value).unwrap(), kind);
        }
    }

    fn any_lag() -> impl Strategy<Value = ArrivalLag> {
        (
            prop::collection::vec(-50_000i64..120_000_000, 0..20),
            prop::collection::vec(0usize..5, 0..10),
        )
            .prop_map(|(samples, lates)| {
                let mut lag = ArrivalLag::empty();
                for microseconds in samples {
                    lag.record(TimeDelta::microseconds(microseconds));
                }
                let kinds: Vec<LateKind> = LateKind::iter().collect();
                for index in lates {
                    lag.record_late(kinds[index]);
                }
                lag
            })
    }

    proptest! {
        #[test]
        fn property_arrival_lag_is_a_commutative_monoid(
            first in any_lag(),
            second in any_lag(),
            third in any_lag(),
        ) {
            laws::check(first, second, third)?;
        }
    }
}
