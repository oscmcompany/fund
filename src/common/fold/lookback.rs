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
    closed: VecDeque<(DateTime<Utc>, f64)>,
    open: Option<OpenInstant>,
}

fn larger(left: f64, right: f64) -> Ordering {
    left.abs()
        .total_cmp(&right.abs())
        .then(left.total_cmp(&right))
}

impl LargestStep {
    /// Records the mid in force after an update at `at`, which must not precede the latest instant pushed.
    pub fn push(&mut self, at: DateTime<Utc>, mid: Mid) {
        let open = match self.open {
            Some(open) if open.at == at => OpenInstant { mid, ..open },
            Some(open) => {
                if let Some(from) = open.from {
                    self.close(open.at, at, from.step_to(open.mid));
                }
                OpenInstant {
                    at,
                    from: Some(open.mid),
                    mid,
                }
            }
            None => OpenInstant {
                at,
                from: None,
                mid,
            },
        };
        self.open = Some(open);
    }

    fn close(&mut self, stepped_at: DateTime<Utc>, now: DateTime<Utc>, step: f64) {
        while self
            .closed
            .back()
            .is_some_and(|(_, held)| larger(*held, step) != Ordering::Greater)
        {
            self.closed.pop_back();
        }
        self.closed.push_back((stepped_at, step));
        let oldest_read = now - SecondsBack::Five.duration();
        while self.closed.front().is_some_and(|(at, _)| *at < oldest_read) {
            self.closed.pop_front();
        }
    }

    /// The largest step in `[instant - 5 s, instant]`, or zero where none falls in it; `instant` must not precede the
    /// latest instant pushed.
    pub fn at(&self, instant: DateTime<Utc>) -> f64 {
        let oldest = instant - SecondsBack::Five.duration();
        let closed = self
            .closed
            .iter()
            .find(|(at, _)| *at >= oldest)
            .map(|(_, step)| *step);
        let open = self
            .open
            .filter(|open| open.at >= oldest)
            .and_then(|open| open.from.map(|from| from.step_to(open.mid)));
        [closed, open]
            .into_iter()
            .flatten()
            .max_by(|left, right| larger(*left, *right))
            .unwrap_or(0.0)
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
        assert_eq!(steps.at(instant(0)), 0.0);
        // Two updates in one instant: only the instant's last mid steps.
        steps.push(instant(1_000), mid(10_100_000));
        steps.push(instant(1_000), mid(9_990_000));
        assert!((steps.at(instant(1_000)) + 10.0).abs() < 1e-9);
        steps.push(instant(2_000), mid(10_000_000));
        assert!((steps.at(instant(2_000)) - 10.010_010_010_010_01).abs() < 1e-9);
        // A fall smaller than the rises around it is not the largest.
        steps.push(instant(3_000), mid(9_990_000));
        steps.push(instant(4_000), mid(10_000_000));
        assert!((steps.at(instant(4_000)) - 10.010_010_010_010_01).abs() < 1e-9);
        assert_eq!(steps.at(instant(9_000)), steps.at(instant(4_000)));
        assert_eq!(steps.at(instant(9_001)), 0.0);
    }

    /// Instants as millisecond offsets with each instant's mid ticks, several updates per instant allowed.
    fn any_history() -> impl Strategy<Value = Vec<(i64, i64)>> {
        prop::collection::vec((0..4_000i64, 9_900_000..10_100_000i64), 1..120).prop_map(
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

    proptest! {
        /// Law 7: every trail read equals a scan of the whole history.
        #[test]
        fn property_lookbacks_agree_with_a_scan_of_the_history(
            history in any_history(),
            probes in prop::collection::vec(0..10_000i64, 1..4),
        ) {
            let mut time = TimeTrail::default();
            let mut updates = UpdateTrail::default();
            let mut steps = LargestStep::default();
            for (index, (at, ticks)) in history.iter().enumerate() {
                time.push(instant(*at), (*at, *ticks));
                updates.push(index);
                steps.push(instant(*at), mid(*ticks));
                let latest = *at;
                for back in UpdatesBack::iter() {
                    let expected = index.checked_sub(usize::from(back.updates().get()));
                    prop_assert_eq!(updates.back(back), expected);
                }
                for probe in &probes {
                    let read = latest + probe;
                    for back in SecondsBack::iter() {
                        let target = read - i64::from(back.seconds().get()) * 1_000;
                        let scanned = history[..=index].iter().rev().find(|(at, _)| *at <= target).copied();
                        prop_assert_eq!(time.at_or_before(instant(target)), scanned);
                    }
                    let mut instants: Vec<(i64, i64)> = Vec::new();
                    for (at, ticks) in &history[..=index] {
                        match instants.last_mut() {
                            Some(last) if last.0 == *at => last.1 = *ticks,
                            Some(_) | None => instants.push((*at, *ticks)),
                        }
                    }
                    let scanned = instants
                        .windows(2)
                        .filter(|pair| pair[1].0 >= read - 5_000)
                        .map(|pair| mid(pair[0].1).step_to(mid(pair[1].1)))
                        .max_by(|left, right| larger(*left, *right))
                        .unwrap_or(0.0);
                    prop_assert_eq!(steps.at(instant(read)), scanned);
                }
            }
        }
    }
}
