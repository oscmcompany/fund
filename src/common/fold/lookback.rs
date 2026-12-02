//! How far back a feature reads, and the histories that answer it: by time, by count of updates, and the largest step.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::num::{NonZeroU16, NonZeroU32};

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::market::{PRICE_SCALE, Price};

/// Twice a quote's mid in price ticks, so a mid between two ticks stays exact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mid(i64);

impl Mid {
    pub fn of(bid: Price, ask: Price) -> Self {
        Self(bid.ticks() + ask.ticks())
    }

    pub fn dollars(self) -> f64 {
        self.0 as f64 / (2 * PRICE_SCALE) as f64
    }

    /// Where `price` lies against this mid: above, at or below it, exactly.
    pub fn side_of(self, price: Price) -> Ordering {
        (2 * price.ticks()).cmp(&self.0)
    }

    /// The move from this mid to `to`, in basis points.
    pub fn step_to(self, to: Self) -> f64 {
        10_000.0 * (to.0 as f64 / self.0 as f64 - 1.0)
    }
}

/// A span of seconds a feature looks back over.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum::EnumCount,
    strum::EnumIter,
    strum::IntoStaticStr,
)]
pub enum SecondsBack {
    Five,
    Thirty,
    Sixty,
    OneHundredTwenty,
    ThreeHundred,
    NineHundred,
    EighteenHundred,
}

impl SecondsBack {
    pub fn seconds(self) -> NonZeroU32 {
        let seconds = match self {
            Self::Five => 5,
            Self::Thirty => 30,
            Self::Sixty => 60,
            Self::OneHundredTwenty => 120,
            Self::ThreeHundred => 300,
            Self::NineHundred => 900,
            Self::EighteenHundred => 1800,
        };
        NonZeroU32::new(seconds).expect("every span is positive")
    }

    pub fn duration(self) -> TimeDelta {
        TimeDelta::seconds(i64::from(self.seconds().get()))
    }
}

/// A count of updates a feature looks back over.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, strum::EnumIter, strum::IntoStaticStr,
)]
pub enum UpdatesBack {
    Ten,
    Fifty,
    TwoHundredFifty,
}

impl UpdatesBack {
    pub fn updates(self) -> NonZeroU16 {
        let updates = match self {
            Self::Ten => 10,
            Self::Fifty => 50,
            Self::TwoHundredFifty => 250,
        };
        NonZeroU16::new(updates).expect("every count is positive")
    }
}

/// How far back a quote feature reads: a span of seconds or a count of the name's quote updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum QuoteWindow {
    Seconds(SecondsBack),
    Updates(UpdatesBack),
}

/// How far back a print feature reads: a span of seconds or a count of the name's prints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrintWindow {
    Seconds(SecondsBack),
    Prints(UpdatesBack),
}

/// A history kept back to `SecondsBack::EighteenHundred` before its latest instant, one snapshot per instant (the
/// last pushed); `at_or_before` is what an ASOF join returned.
#[derive(Debug, Clone, PartialEq)]
pub struct TimeTrail<S>(VecDeque<(DateTime<Utc>, S)>);

impl<S> Default for TimeTrail<S> {
    fn default() -> Self {
        Self(VecDeque::new())
    }
}

impl<S: Copy> TimeTrail<S> {
    /// Records `snapshot` at `at`, which must not precede the latest instant pushed.
    pub fn push(&mut self, at: DateTime<Utc>, snapshot: S) {
        debug_assert!(
            self.0.back().is_none_or(|(latest, _)| *latest <= at),
            "a time trail is pushed in instant order"
        );
        match self.0.back_mut() {
            Some((latest, held)) if *latest == at => *held = snapshot,
            Some(_) | None => self.0.push_back((at, snapshot)),
        }
        let oldest_read = at - SecondsBack::EighteenHundred.duration();
        // The newest snapshot at or before the oldest instant a read can reach stays, since it answers that read.
        while self
            .0
            .get(1)
            .is_some_and(|(second, _)| *second <= oldest_read)
        {
            self.0.pop_front();
        }
    }

    /// The last snapshot at or before `instant`, which must not precede the latest instant pushed by more than
    /// `SecondsBack::EighteenHundred`.
    pub fn at_or_before(&self, instant: DateTime<Utc>) -> Option<S> {
        let after = self.0.partition_point(|(at, _)| *at <= instant);
        after.checked_sub(1).map(|index| self.0[index].1)
    }
}

/// The latest `UpdatesBack::TwoHundredFifty` updates' snapshots and the one before them.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateTrail<S>(VecDeque<S>);

const UPDATES_HELD: usize = 251;

impl<S> Default for UpdateTrail<S> {
    fn default() -> Self {
        Self(VecDeque::with_capacity(UPDATES_HELD))
    }
}

impl<S: Copy> UpdateTrail<S> {
    pub fn push(&mut self, snapshot: S) {
        if self.0.len() == UPDATES_HELD {
            self.0.pop_front();
        }
        self.0.push_back(snapshot);
    }

    /// The snapshot `updates` before the latest, or `None` where fewer updates came before it.
    pub fn back(&self, updates: UpdatesBack) -> Option<S> {
        let index = self
            .0
            .len()
            .checked_sub(usize::from(updates.updates().get()) + 1)?;
        self.0.get(index).copied()
    }
}

/// The instant still taking updates: its latest mid, and the previous instant's last mid it steps from.
#[derive(Debug, Clone, Copy, PartialEq)]
struct OpenInstant {
    at: DateTime<Utc>,
    from: Option<Mid>,
    mid: Mid,
}

/// The largest single-instant mid step, in basis points, within `SecondsBack::Five` of a read, ties taken at the
/// larger signed step; a step is one instant's last mid against the previous instant's.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct LargestStep {
    /// Closed instants' steps, oldest first, each larger than every step after it.
    closed: VecDeque<(DateTime<Utc>, Step)>,
    open: Option<OpenInstant>,
}

/// One instant's last mid against the previous instant's, held as mids so equal moves compare equal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Step {
    from: Mid,
    to: Mid,
}

impl Step {
    /// The larger move as a fraction of its starting mid, then the larger signed move; compared by
    /// cross-multiplying integer changes, since every mid is positive.
    fn larger(self, other: Self) -> Ordering {
        let scaled =
            |step: Self, by: Self| i128::from(step.to.0 - step.from.0) * i128::from(by.from.0);
        let (this, that) = (scaled(self, other), scaled(other, self));
        this.abs().cmp(&that.abs()).then(this.cmp(&that))
    }

    fn basis_points(self) -> f64 {
        self.from.step_to(self.to)
    }
}

impl LargestStep {
    /// Records the mid in force after an update at `at`, which must not precede the latest instant pushed.
    pub fn push(&mut self, at: DateTime<Utc>, mid: Mid) {
        debug_assert!(
            self.open.is_none_or(|open| open.at <= at),
            "the largest step is pushed in instant order"
        );
        let open = match self.open {
            Some(open) if open.at == at => OpenInstant { mid, ..open },
            Some(OpenInstant {
                at: closing,
                from: Some(from),
                mid: to,
            }) => {
                self.close(closing, at, Step { from, to });
                OpenInstant {
                    at,
                    from: Some(to),
                    mid,
                }
            }
            // The session's first instant closes with no step, having no instant before it.
            Some(OpenInstant {
                from: None,
                mid: to,
                ..
            }) => OpenInstant {
                at,
                from: Some(to),
                mid,
            },
            None => OpenInstant {
                at,
                from: None,
                mid,
            },
        };
        self.open = Some(open);
    }

    fn close(&mut self, stepped_at: DateTime<Utc>, now: DateTime<Utc>, step: Step) {
        while self
            .closed
            .back()
            .is_some_and(|(_, held)| held.larger(step) != Ordering::Greater)
        {
            self.closed.pop_back();
        }
        self.closed.push_back((stepped_at, step));
        let oldest_read = now - SecondsBack::Five.duration();
        while self.closed.front().is_some_and(|(at, _)| *at < oldest_read) {
            self.closed.pop_front();
        }
    }

    /// The largest step in `[instant - 5 s, instant]`, or `None` where none falls in it; `instant` must not precede
    /// the latest instant pushed.
    pub fn at(&self, instant: DateTime<Utc>) -> Option<f64> {
        debug_assert!(
            self.open.is_none_or(|open| open.at <= instant),
            "the largest step is never read before the latest instant pushed"
        );
        let oldest = instant - SecondsBack::Five.duration();
        let closed = self
            .closed
            .iter()
            .find(|(at, _)| *at >= oldest)
            .map(|(_, step)| *step);
        let open = self
            .open
            .filter(|open| open.at >= oldest)
            .and_then(|open| open.from.map(|from| Step { from, to: open.mid }));
        [closed, open]
            .into_iter()
            .flatten()
            .max_by(|left, right| left.larger(*right))
            .map(Step::basis_points)
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn mid(ticks: i64) -> Mid {
        let price = Price::from_ticks(ticks).unwrap();
        Mid::of(price, price)
    }

    #[test]
    fn test_spans_and_counts_are_the_lookbacks_read() {
        let seconds: Vec<u32> = SecondsBack::iter()
            .map(|back| back.seconds().get())
            .collect();
        assert_eq!(seconds, vec![5, 30, 60, 120, 300, 900, 1800]);
        let updates: Vec<u16> = UpdatesBack::iter()
            .map(|back| back.updates().get())
            .collect();
        assert_eq!(updates, vec![10, 50, 250]);
    }

    #[test]
    fn test_the_largest_step_reads_each_instants_last_mid() {
        let mut steps = LargestStep::default();
        steps.push(instant(0), mid(10_000_000));
        assert_eq!(steps.at(instant(0)), None);
        // Two updates in one instant: only the instant's last mid steps.
        steps.push(instant(1_000), mid(10_100_000));
        steps.push(instant(1_000), mid(9_990_000));
        assert!((steps.at(instant(1_000)).unwrap() + 10.0).abs() < 1e-9);
        steps.push(instant(2_000), mid(10_000_000));
        assert!((steps.at(instant(2_000)).unwrap() - 10.010_010_010_010_01).abs() < 1e-9);
        // A fall smaller than the rises around it is not the largest.
        steps.push(instant(3_000), mid(9_990_000));
        steps.push(instant(4_000), mid(10_000_000));
        assert!((steps.at(instant(4_000)).unwrap() - 10.010_010_010_010_01).abs() < 1e-9);
        assert_eq!(steps.at(instant(9_000)), steps.at(instant(4_000)));
        assert_eq!(steps.at(instant(9_001)), None);
    }

    #[test]
    fn test_equal_moves_tie_and_the_rise_is_taken() {
        let mut steps = LargestStep::default();
        // Up a cent from 10.00, then down 0.01001 from 10.01: both exactly a tenth of a percent.
        steps.push(instant(0), mid(10_000_000));
        steps.push(instant(1_000), mid(10_010_000));
        steps.push(instant(2_000), mid(9_999_990));
        steps.push(instant(3_000), mid(9_999_990));
        assert!((steps.at(instant(3_000)).unwrap() - 10.0).abs() < 1e-9);
    }

    #[test]
    fn test_trails_answer_at_their_retention_edges() {
        let mut time = TimeTrail::default();
        for (at, snapshot) in [(0, 0), (1_000, 1), (1_801_000, 2)] {
            time.push(instant(at), snapshot);
        }
        // A read reaching exactly 1800 s back lands on the snapshot stamped at that edge.
        assert_eq!(time.at_or_before(instant(1_000)), Some(1));
        assert_eq!(time.at_or_before(instant(1_800_999)), Some(1));
        let mut updates = UpdateTrail::default();
        for index in 0..300 {
            updates.push(index);
        }
        assert_eq!(updates.back(UpdatesBack::TwoHundredFifty), Some(49));
        assert_eq!(updates.back(UpdatesBack::Ten), Some(289));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "a time trail is pushed in instant order")]
    fn test_a_time_trail_pushed_out_of_order_panics_in_debug() {
        let mut time = TimeTrail::default();
        time.push(instant(1_000), 0);
        time.push(instant(999), 1);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "the largest step is pushed in instant order")]
    fn test_a_largest_step_pushed_out_of_order_panics_in_debug() {
        let mut steps = LargestStep::default();
        steps.push(instant(1_000), mid(10_000_000));
        steps.push(instant(999), mid(10_000_000));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "the largest step is never read before the latest instant pushed")]
    fn test_a_largest_step_read_before_its_latest_push_panics_in_debug() {
        let mut steps = LargestStep::default();
        steps.push(instant(1_000), mid(10_000_000));
        steps.at(instant(999));
    }

    /// Updates as millisecond offsets with each update's mid ticks, several updates per instant allowed: fewer than
    /// `most` of them, each under `longest_gap` after the last.
    fn any_history(longest_gap: i64, most: usize) -> impl Strategy<Value = Vec<(i64, i64)>> {
        prop::collection::vec((0..longest_gap, 9_900_000..10_100_000i64), 1..most).prop_map(
            |mut updates| {
                let mut at = 0;
                for (offset, _) in &mut updates {
                    at += *offset;
                    *offset = at;
                }
                updates
            },
        )
    }

    /// The largest of the closed and open steps by magnitude then sign, compared exactly as fractions of the mid.
    fn scanned_step(instants: &[(i64, i64)], oldest: i64) -> Option<f64> {
        instants
            .windows(2)
            .filter(|pair| pair[1].0 >= oldest)
            .map(|pair| (2 * pair[0].1, 2 * pair[1].1))
            .max_by(|(left_from, left_to), (right_from, right_to)| {
                let left = i128::from(left_to - left_from) * i128::from(*right_from);
                let right = i128::from(right_to - right_from) * i128::from(*left_from);
                left.abs().cmp(&right.abs()).then(left.cmp(&right))
            })
            .map(|(from, to)| 10_000.0 * (to as f64 / from as f64 - 1.0))
    }

    /// Law 7: every trail read equals a scan of the whole history, including reads at the oldest instant held.
    fn check_against_a_scan(history: &[(i64, i64)], probes: &[i64]) -> Result<(), TestCaseError> {
        let mut time = TimeTrail::default();
        let mut updates = UpdateTrail::default();
        let mut steps = LargestStep::default();
        for (index, (at, ticks)) in history.iter().enumerate() {
            time.push(instant(*at), (*at, *ticks));
            updates.push(index);
            steps.push(instant(*at), mid(*ticks));
            for back in UpdatesBack::iter() {
                let expected = index.checked_sub(usize::from(back.updates().get()));
                prop_assert_eq!(updates.back(back), expected);
            }
            let mut instants: Vec<(i64, i64)> = Vec::new();
            for (at, ticks) in &history[..=index] {
                match instants.last_mut() {
                    Some(last) if last.0 == *at => last.1 = *ticks,
                    Some(_) | None => instants.push((*at, *ticks)),
                }
            }
            for probe in std::iter::once(&0).chain(probes) {
                let read = at + probe;
                for back in SecondsBack::iter() {
                    let target = read - i64::from(back.seconds().get()) * 1_000;
                    let scanned = history[..=index]
                        .iter()
                        .rev()
                        .find(|(at, _)| *at <= target)
                        .copied();
                    prop_assert_eq!(time.at_or_before(instant(target)), scanned);
                }
                prop_assert_eq!(
                    steps.at(instant(read)),
                    scanned_step(&instants, read - 5_000)
                );
            }
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn property_lookbacks_agree_with_a_scan_of_the_history(
            history in any_history(4_000, 120),
            probes in prop::collection::vec(0..10_000i64, 0..4),
        ) {
            check_against_a_scan(&history, &probes)?;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Histories of whole seconds past both retentions, so reads land exactly on the oldest instant kept.
        #[test]
        fn property_lookbacks_agree_with_a_scan_past_retention(
            history in any_history(30, 400).prop_map(|history| {
                history.into_iter().map(|(at, ticks)| (at * 1_000, ticks)).collect::<Vec<_>>()
            }),
            probes in prop::collection::vec((0..10i64).prop_map(|seconds| seconds * 1_000), 0..3),
        ) {
            check_against_a_scan(&history, &probes)?;
        }
    }
}
