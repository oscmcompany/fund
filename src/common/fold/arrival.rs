//! Observed arrival lag of streamed events (`arrived - known_at`) and the reorder window and stale-read bound derived
//! from its high quantiles over prior sessions' journaled lag, the bounds journaled at session open.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use chrono::TimeDelta;
use serde::{Deserialize, Serialize};

use super::timing::ModelReadDelay;
use crate::common::journal::{Observation, ReadLine, observations};
use crate::common::monoid::Monoid;
use crate::common::time::SessionDate;

/// The last bucket's upper bound in microseconds (one minute), and the overflow bucket's lag when no positive maximum is
/// held.
const LAST_BUCKET_UPPER_BOUND_MICROSECONDS: u64 = 60_000_000;

/// Upper bounds in microseconds for arrival-lag histogram buckets; lags past the last land in `OVERFLOW_BUCKET`.
const BUCKET_UPPER_BOUNDS_MICROSECONDS: [u64; 23] = [
    0,
    1_000,
    2_000,
    5_000,
    10_000,
    20_000,
    50_000,
    100_000,
    150_000,
    200_000,
    250_000,
    300_000,
    400_000,
    500_000,
    750_000,
    1_000_000,
    1_500_000,
    2_000_000,
    3_000_000,
    5_000_000,
    10_000_000,
    30_000_000,
    LAST_BUCKET_UPPER_BOUND_MICROSECONDS,
];

/// Bucket key for lags exceeding `LAST_BUCKET_UPPER_BOUND_MICROSECONDS`.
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

/// The quantile the reorder window is set at.
pub const WINDOW_QUANTILE: Quantile = Quantile::constant(99, 100);

/// The quantile the stale-read bound adds to the read delay.
pub const STALE_QUANTILE: Quantile = Quantile::constant(999, 1_000);

/// A quantile level `numerator / denominator`, held above zero and at most one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quantile {
    numerator: u64,
    denominator: u64,
}

/// Why a ratio is not a quantile level, with the ratio refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum QuantileRefusal {
    #[error("quantile {numerator}/{denominator} is not above zero")]
    NotAboveZero { numerator: u64, denominator: u64 },
    #[error("quantile {numerator}/{denominator} is above one")]
    AboveOne { numerator: u64, denominator: u64 },
}

impl Quantile {
    pub const fn new(numerator: u64, denominator: u64) -> Result<Self, QuantileRefusal> {
        match (numerator == 0, numerator > denominator) {
            (true, true | false) => Err(QuantileRefusal::NotAboveZero {
                numerator,
                denominator,
            }),
            (false, true) => Err(QuantileRefusal::AboveOne {
                numerator,
                denominator,
            }),
            (false, false) => Ok(Self {
                numerator,
                denominator,
            }),
        }
    }

    /// A level fixed in source, refused at compile time when the ratio is invalid.
    const fn constant(numerator: u64, denominator: u64) -> Self {
        match Self::new(numerator, denominator) {
            Ok(quantile) => quantile,
            Err(_) => panic!("a quantile constant is above zero and at most one"),
        }
    }
}

/// Bucketed microsecond arrival lag (`arrived - known_at`) of events folded or refused out of order, and late counts; a
/// commutative monoid so per-bar records fold across runs and sessions without losing quantile accuracy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrivalLag {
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

    /// Lags recorded, the sum of the buckets.
    pub fn count(&self) -> u64 {
        self.buckets
            .values()
            .fold(0_u64, |total, count| total.saturating_add(*count))
    }

    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty() && self.late.is_empty()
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

    /// Upper bound of the bucket holding `level`, using exact ceiling rank so the quantile never understates observed
    /// lag; `None` when no lag was recorded.
    pub fn quantile(&self, level: Quantile) -> Option<TimeDelta> {
        self.quantiles([level]).map(|[quantile]| quantile)
    }

    /// Each of `levels` as `quantile` reads it, all or none.
    pub fn quantiles<const N: usize>(&self, levels: [Quantile; N]) -> Option<[TimeDelta; N]> {
        NonZeroU64::new(self.count()).map(|count| levels.map(|level| self.ranked(count, level)))
    }

    fn ranked(&self, count: NonZeroU64, level: Quantile) -> TimeDelta {
        let target = (u128::from(count.get()) * u128::from(level.numerator))
            .div_ceil(u128::from(level.denominator));
        let mut seen = 0_u128;
        let mut last_bound = 0_u64;
        for (&bound, &bucket_count) in &self.buckets {
            seen += u128::from(bucket_count);
            last_bound = bound;
            if seen >= target {
                return bound_to_delta(bound, self.max_microseconds);
            }
        }
        bound_to_delta(last_bound, self.max_microseconds)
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
            .unwrap_or(LAST_BUCKET_UPPER_BOUND_MICROSECONDS as i64),
        other => i64::try_from(other).unwrap_or(i64::MAX),
    };
    TimeDelta::microseconds(microseconds)
}

impl Monoid for ArrivalLag {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(mut self, other: Self) -> Self {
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

/// Up to `lookback` of `listed`'s sessions before `today`, newest first, each once.
pub fn prior_sessions(
    today: SessionDate,
    listed: impl IntoIterator<Item = SessionDate>,
    lookback: usize,
) -> Vec<SessionDate> {
    let prior: BTreeSet<SessionDate> = listed
        .into_iter()
        .filter(|session| *session < today)
        .collect();
    prior.into_iter().rev().take(lookback).collect()
}

/// One session's journaled arrival lag, every `ArrivalLagRead` record in `lines` combined.
pub fn session_arrival_lag(lines: &[ReadLine]) -> ArrivalLag {
    let mut session = ArrivalLag::empty();
    observations(lines, |_, observation| match observation {
        Observation::ArrivalLagRead(lag) => {
            session = std::mem::take(&mut session).combine(lag);
        }
        Observation::ConfigurationResolved(_)
        | Observation::PartitionWritten(_)
        | Observation::PartitionFailed(_)
        | Observation::ConditionsWritten(_)
        | Observation::TicksCopied(_)
        | Observation::TicksFound(_)
        | Observation::TicksDeleted(_)
        | Observation::HealFinished(_)
        | Observation::ArchiveSurveyed(_)
        | Observation::ViewsChecked(_)
        | Observation::DatasetRead(_)
        | Observation::ExperimentRan(_)
        | Observation::QuestionDeclared(_)
        | Observation::VerdictReached(_)
        | Observation::OrderSubmitted(_)
        | Observation::OrderAcknowledged(_)
        | Observation::OrderClosed(_)
        | Observation::OrderFilled(_)
        | Observation::FillUncosted(_)
        | Observation::OrderFillsUnmatched(_)
        | Observation::OrderRefused(_)
        | Observation::OrderUnresolved(_)
        | Observation::OrderGuarded(_)
        | Observation::TradabilityRead(_)
        | Observation::TradabilityUnread(_)
        | Observation::BookReconciled(_)
        | Observation::TargetDecided(_)
        | Observation::DecisionSkipped(_)
        | Observation::SessionOpened(_)
        | Observation::NamesWatched(_)
        | Observation::StreamSubscribed(_)
        | Observation::StreamResubscribed(_)
        | Observation::ArrivalBoundsDerived(_)
        | Observation::BarBuilt(_)
        | Observation::MinuteAbandoned(_)
        | Observation::PlaybookRead(_)
        | Observation::PlaybookUploaded(_)
        | Observation::ModelUploaded(_)
        | Observation::CostModelUploaded(_)
        | Observation::CostModelRefitted(_)
        | Observation::CostModelRefitRefused(_)
        | Observation::CostModelFollowed(_)
        | Observation::SessionHalted(_)
        | Observation::BookFlattened(_)
        | Observation::ViabilityRead(_)
        | Observation::ReadsTallied(_)
        | Observation::HorizonsHeld(_)
        | Observation::ViabilityTallied(_)
        | Observation::MarkoutRead(_)
        | Observation::DriftRead(_)
        | Observation::DriftFollowed(_)
        | Observation::SessionClosed(_)
        | Observation::EquityObserved(_)
        | Observation::CapitalFlowsRead(_)
        | Observation::LedgerFolded(_)
        | Observation::LedgerRefused(_)
        | Observation::IndexSharpeRead(_)
        | Observation::CouplingsFitted(_)
        | Observation::TradedSessionsCompared(_)
        | Observation::TradedSessionsUnlisted(_)
        | Observation::LossAttributed(_)
        | Observation::LiveRecordRead(_) => {}
    });
    session
}

/// Sessions' arrival lag combined, with the number combined; a session that recorded no lag, only late counts, is
/// left out of both.
pub fn fold_prior_arrival_lag(sessions: impl IntoIterator<Item = ArrivalLag>) -> (ArrivalLag, u32) {
    sessions
        .into_iter()
        .filter(|session| session.count() > 0)
        .fold((ArrivalLag::empty(), 0), |(combined, counted), session| {
            (combined.combine(session), counted.saturating_add(1))
        })
}

/// How the session's reorder window and stale bound were set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum BoundsSource {
    /// Derived from prior sessions' journaled arrival lag at `WINDOW_QUANTILE` and `STALE_QUANTILE`.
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
    /// Derives the reorder window (`WINDOW_QUANTILE` of prior arrival lag) and stale-read bound (`read_delay +
    /// STALE_QUANTILE`) from `prior`,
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
        match prior.quantiles([WINDOW_QUANTILE, STALE_QUANTILE]) {
            Some([window_quantile, stale_quantile]) => {
                let window = window_quantile.clamp(TimeDelta::zero(), delay_duration);
                let stale_after = delay_duration + stale_quantile.clamp(window, delay_duration);
                Self {
                    window_microseconds: to_microseconds(window),
                    stale_after_microseconds: to_microseconds(stale_after),
                    source: BoundsSource::Derived {
                        observations: prior.count(),
                        sessions,
                    },
                }
            }
            None => Self::cold_start(read_delay),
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

    use uuid::Uuid;

    use super::*;
    use crate::common::fold::timing::ReadDelay;
    use crate::common::journal::{NamesWatched, Record, RunId, read};
    use crate::common::monoid::laws;

    #[test]
    fn test_arrival_lag_quantiles_and_derived_bounds() {
        let mut lag = ArrivalLag::empty();
        assert_eq!(lag.quantile(WINDOW_QUANTILE), None);
        // 98 lags of 45 ms, one of 180 ms and one of 600 ms land in the 50, 200 and 750 ms buckets.
        for _ in 0..98 {
            lag.record(TimeDelta::milliseconds(45));
        }
        lag.record(TimeDelta::milliseconds(180));
        lag.record(TimeDelta::milliseconds(600));
        assert_eq!(lag.count(), 100);
        assert_eq!(
            lag.quantile(WINDOW_QUANTILE),
            Some(TimeDelta::milliseconds(200))
        );
        assert_eq!(
            lag.quantile(STALE_QUANTILE),
            Some(TimeDelta::milliseconds(750))
        );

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
        assert_eq!(lag.quantile(WINDOW_QUANTILE), Some(TimeDelta::zero()));
    }

    fn whole() -> Quantile {
        Quantile::new(1, 1).unwrap()
    }

    /// A lag on a bucket's upper bound lands in that bucket, and reads back as it.
    #[test]
    fn test_a_lag_on_a_bucket_bound_lands_in_that_bucket() {
        let mut lag = ArrivalLag::empty();
        lag.record(TimeDelta::milliseconds(50));
        assert_eq!(lag.buckets(), &BTreeMap::from([(50_000, 1)]));
        assert_eq!(lag.count(), 1);
        assert_eq!(lag.quantile(whole()), Some(TimeDelta::milliseconds(50)));
    }

    /// A lag past the last bucket reads back as the largest lag held, which the derived bounds hold to the read delay.
    #[test]
    fn test_a_lag_past_the_last_bucket_reads_as_the_largest_held() {
        let mut lag = ArrivalLag::empty();
        lag.record(TimeDelta::seconds(90));
        assert_eq!(lag.buckets(), &BTreeMap::from([(u64::MAX, 1)]));
        assert_eq!(lag.quantile(whole()), Some(TimeDelta::seconds(90)));
        let delay = ModelReadDelay::Under(ReadDelay::from_milliseconds(1_000));
        let derived = ArrivalBounds::derive(delay, &lag, 1);
        assert_eq!(derived.window(), TimeDelta::milliseconds(1_000));
        assert_eq!(derived.stale_after(), TimeDelta::milliseconds(2_000));
    }

    /// A level is refused at zero, including zero over zero, and above one, and held from just above zero through one.
    #[test]
    fn test_a_quantile_is_above_zero_and_at_most_one() {
        assert_eq!(
            Quantile::new(0, 0),
            Err(QuantileRefusal::NotAboveZero {
                numerator: 0,
                denominator: 0,
            })
        );
        assert_eq!(
            Quantile::new(0, 100),
            Err(QuantileRefusal::NotAboveZero {
                numerator: 0,
                denominator: 100,
            })
        );
        assert_eq!(
            Quantile::new(101, 100),
            Err(QuantileRefusal::AboveOne {
                numerator: 101,
                denominator: 100,
            })
        );
        assert_eq!(
            Quantile::new(1, 0),
            Err(QuantileRefusal::AboveOne {
                numerator: 1,
                denominator: 0,
            })
        );
        assert!(Quantile::new(1, u64::MAX).is_ok());
        assert!(Quantile::new(100, 100).is_ok());
        assert_eq!(WINDOW_QUANTILE, Quantile::new(99, 100).unwrap());
        assert_eq!(STALE_QUANTILE, Quantile::new(999, 1_000).unwrap());
    }

    /// The count is the buckets' sum, across a record and a combine, and late counts add none.
    #[test]
    fn test_the_count_is_the_sum_of_the_buckets() {
        let mut first = ArrivalLag::empty();
        first.record(TimeDelta::milliseconds(3));
        first.record(TimeDelta::milliseconds(400));
        first.record_late(LateKind::OutOfOrder);
        let mut second = ArrivalLag::empty();
        second.record(TimeDelta::seconds(90));
        let combined = first.combine(second);
        assert_eq!(combined.count(), 3);
        assert_eq!(
            combined.buckets(),
            &BTreeMap::from([(5_000, 1), (400_000, 1), (u64::MAX, 1)])
        );
        let encoded = serde_json::to_value(&combined).unwrap();
        assert_eq!(encoded.get("count"), None);
    }

    /// Each source encodes under its own name in the `source` tag and decodes back to itself.
    #[test]
    fn test_bounds_source_names_round_trip() {
        let sources = [
            (
                BoundsSource::Derived {
                    observations: 100,
                    sessions: 3,
                },
                serde_json::json!({"source": "derived", "observations": 100, "sessions": 3}),
            ),
            (
                BoundsSource::ColdStart,
                serde_json::json!({"source": "cold_start"}),
            ),
            (
                BoundsSource::Unforecast,
                serde_json::json!({"source": "unforecast"}),
            ),
        ];
        for (source, encoded) in sources {
            assert_eq!(serde_json::to_value(source).unwrap(), encoded);
            assert_eq!(
                serde_json::from_value::<BoundsSource>(encoded).unwrap(),
                source
            );
        }
    }

    fn lines(observations: Vec<Observation>) -> Vec<ReadLine> {
        let text = observations
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                Record::new(
                    RunId::new(Uuid::from_u128(1)),
                    NonZeroU64::new(index as u64 + 1).unwrap(),
                    "2026-10-07T14:00:00Z".parse().unwrap(),
                    None,
                    observation,
                )
                .encode()
            })
            .collect::<Vec<_>>()
            .join("\n");
        read(&text)
    }

    fn session(raw: &str) -> SessionDate {
        SessionDate::from_date(raw.parse().unwrap())
    }

    /// Of three sessions, today's is never read, one that recorded only late counts is not counted, and the rest
    /// combine every record they hold.
    #[test]
    fn test_prior_arrival_lag_folds_only_earlier_sessions_that_recorded_lag() {
        let today = session("2026-10-08");
        let mut measured = ArrivalLag::empty();
        measured.record(TimeDelta::milliseconds(40));
        let mut also_measured = ArrivalLag::empty();
        also_measured.record(TimeDelta::milliseconds(180));
        also_measured.record_late(LateKind::Misplaced);
        let mut late_only = ArrivalLag::empty();
        late_only.record_late(LateKind::NotAMember);
        let mut todays = ArrivalLag::empty();
        todays.record(TimeDelta::seconds(5));
        let journals = BTreeMap::from([
            (
                session("2026-10-06"),
                lines(vec![
                    Observation::ArrivalLagRead(measured.clone()),
                    Observation::NamesWatched(NamesWatched::new(Default::default())),
                    Observation::ArrivalLagRead(also_measured.clone()),
                ]),
            ),
            (
                session("2026-10-07"),
                lines(vec![Observation::ArrivalLagRead(late_only)]),
            ),
            (today, lines(vec![Observation::ArrivalLagRead(todays)])),
        ]);

        let recent = prior_sessions(today, journals.keys().copied(), 20);
        assert_eq!(recent, [session("2026-10-07"), session("2026-10-06")]);
        assert_eq!(
            prior_sessions(today, journals.keys().copied(), 1),
            [session("2026-10-07")]
        );
        let (combined, sessions) = fold_prior_arrival_lag(
            recent
                .iter()
                .map(|session| session_arrival_lag(&journals[session])),
        );
        assert_eq!(sessions, 1);
        assert_eq!(combined.count(), 2);
        assert_eq!(
            combined.buckets(),
            &BTreeMap::from([(50_000, 1), (200_000, 1)])
        );
        assert_eq!(combined.late(), &BTreeMap::from([(LateKind::Misplaced, 1)]));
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
