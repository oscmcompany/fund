//! The sequential read: sessions read in declared order, a futility stop that kills an arm whose upper bound falls
//! below its bar, and an early success stop as a betting confidence sequence whose bets the daily loss limit bounds.
//! Neither admits anything yet; both are journaled beside the fixed-sample reading.

use std::collections::BTreeMap;

use crate::common::book::Cash;
use crate::common::laboratory::blocks::QUOTED_BLOCKS;
use crate::common::laboratory::haircut::{DegreesOfFreedom, Haircut};
use crate::common::time::SessionDate;

/// The most one session may lose as a fraction of the opening equity, the daily loss limit over it; positive.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct LossFloor(f64);

/// A loss floor refused for being zero, negative or not finite, with the fraction read.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("{fraction} is not a positive finite loss floor")]
pub struct LossFloorRefusal {
    pub fraction: f64,
}

impl LossFloor {
    pub fn new(fraction: f64) -> Result<Self, LossFloorRefusal> {
        match fraction.is_finite() && fraction > 0.0 {
            true => Ok(Self(fraction)),
            false => Err(LossFloorRefusal { fraction }),
        }
    }

    /// The floor the account's daily loss limit sets on its opening equity.
    pub fn of(daily_loss_limit: Cash, opening: Cash) -> Result<Self, LossFloorRefusal> {
        Self::new(daily_loss_limit.units() as f64 / opening.units() as f64)
    }

    pub fn fraction(self) -> f64 {
        self.0
    }
}

/// Where the futility read stands after the sessions read so far.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Futility {
    /// Fewer sessions than `QUOTED_BLOCKS` have been read, so no stop is taken whatever the bound.
    TooFew { sessions: u64 },
    /// The upper bound at the haircut level still reaches the bar.
    Open { upper: f64 },
    /// The upper bound at the haircut level sits below the bar; the arm is killed and admits nothing.
    Futile { upper: f64, sessions: u64 },
}

/// The futility read of the measured `differences` against `bar`: the mean plus the haircut's standard errors at
/// `sessions - 1` degrees of freedom, futile once it sits below the bar with `QUOTED_BLOCKS` sessions read.
pub fn futility(differences: &[f64], bar: f64, haircut: Haircut) -> Futility {
    let sessions = differences.len() as u64;
    if sessions < QUOTED_BLOCKS {
        return Futility::TooFew { sessions };
    }
    let count = differences.len() as f64;
    let mean = differences.iter().sum::<f64>() / count;
    let squared = differences
        .iter()
        .map(|difference| (difference - mean).powi(2))
        .sum::<f64>();
    let standard_error = (squared / (count - 1.0) / count).sqrt();
    let freedom = DegreesOfFreedom::new(count - 1.0)
        .expect("QUOTED_BLOCKS sessions leave at least one degree of freedom");
    let upper = mean + haircut.required_standard_errors(freedom) * standard_error;
    match upper < bar {
        true => Futility::Futile { upper, sessions },
        false => Futility::Open { upper },
    }
}

/// Why a betting sequence refused a session.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum BettingRefusal {
    /// The session lost more than the floor, so the bets' bound does not hold and no bound is read.
    #[error("{session} returned {reading}, below the loss floor of -{floor}")]
    BelowFloor {
        session: SessionDate,
        reading: f64,
        floor: f64,
    },
    #[error("{session} reads {reading}, which is not finite")]
    NotFinite { session: SessionDate, reading: f64 },
}

/// One arm's session returns read as a betting confidence sequence for their mean (Waudby-Smith and Ramdas), valid
/// at every session at once: bets are predictable and deterministic, capped so that a session at the loss floor
/// leaves half the wealth, over null means within the floor either side.
#[derive(Debug, Clone, PartialEq)]
pub struct BettingSequence {
    floor: LossFloor,
    /// The one-sided error the sequence is read at, the haircut's share of the family-wise rate.
    alpha: f64,
    readings: Vec<f64>,
    /// The highest lower bound read after any session so far, since the intersection of a confidence sequence's
    /// bounds is itself one.
    lower: f64,
}

impl BettingSequence {
    pub fn new(floor: LossFloor, haircut: Haircut) -> Self {
        Self {
            floor,
            alpha: haircut.error_rate(),
            readings: Vec::new(),
            lower: -floor.fraction(),
        }
    }

    /// The bet on the `index`th session (from zero): the plug-in rate for a spread of the floor, capped at a quarter
    /// over the floor, so `1 + bet x (reading - mean)` stays at least a half for readings above `-floor` and means
    /// within the floor.
    fn bet(&self, index: usize) -> f64 {
        let floor = self.floor.fraction();
        let sessions = (index + 1) as f64;
        let plug_in = (2.0 * (1.0 / self.alpha).ln()
            / (floor * floor * sessions * (sessions + 1.0).ln()))
        .sqrt();
        plug_in.min(1.0 / (4.0 * floor))
    }

    /// The log of the wealth a bettor holds against `mean`, the null that the arm's session mean is `mean`.
    pub fn log_wealth(&self, mean: f64) -> f64 {
        self.readings
            .iter()
            .enumerate()
            .map(|(index, reading)| (1.0 + self.bet(index) * (reading - mean)).ln())
            .sum()
    }

    /// The log wealth at which the null is rejected, by Ville's inequality.
    fn threshold(&self) -> f64 {
        (1.0 / self.alpha).ln()
    }

    /// The lower bound read on the sessions so far alone: the mean within the floor at which wealth falls to the
    /// threshold, found by bisection since wealth falls as the null mean rises.
    fn bound_now(&self) -> f64 {
        let floor = self.floor.fraction();
        let (mut low, mut high) = (-floor, floor);
        if self.log_wealth(low) < self.threshold() {
            return -floor;
        }
        if self.log_wealth(high) >= self.threshold() {
            return floor;
        }
        for _ in 0..60 {
            let middle = (low + high) / 2.0;
            match self.log_wealth(middle) >= self.threshold() {
                true => low = middle,
                false => high = middle,
            }
        }
        low
    }

    /// Reads one more session's return and returns the lower bound on the mean through it.
    pub fn read(&mut self, session: SessionDate, reading: f64) -> Result<f64, BettingRefusal> {
        if !reading.is_finite() {
            return Err(BettingRefusal::NotFinite { session, reading });
        }
        let floor = self.floor.fraction();
        if reading < -floor {
            return Err(BettingRefusal::BelowFloor {
                session,
                reading,
                floor,
            });
        }
        self.readings.push(reading);
        self.lower = self.lower.max(self.bound_now());
        Ok(self.lower)
    }

    pub fn lower_bound(&self) -> f64 {
        self.lower
    }

    pub fn sessions(&self) -> u64 {
        self.readings.len() as u64
    }

    /// Whether the arm's mean is shown above `bar` at this sequence's error, at any session it is checked.
    pub fn succeeded(&self, bar: f64) -> bool {
        self.lower > bar
    }
}

/// The stop a sequential read took, at the session it was taken on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Stop {
    Futile {
        session: SessionDate,
        upper: f64,
        sessions: u64,
    },
    /// Declared and journaled, and not yet used to admit until a read is long enough.
    Succeeded {
        session: SessionDate,
        lower: f64,
        sessions: u64,
    },
}

/// One session of a sequential read: the futility read of the paired differences and the candidate's lower bound.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Step {
    pub session: SessionDate,
    pub futility: Futility,
    pub lower: f64,
}

/// A sequential read over sessions in declared order, with the first stop it took.
#[derive(Debug, Clone, PartialEq)]
pub struct SequentialRead {
    pub steps: Vec<Step>,
    pub stop: Option<Stop>,
}

/// Reads `sessions` in their declared order: the paired `differences` (candidate less baseline) recomputed after
/// each against `bar` at `haircut`, and the candidate's own `returns` as a betting sequence above `floor` against the
/// same bar at the same haircut, stopping at the first futility or success; a session without a difference or a
/// return is skipped by that read.
pub fn read_in_order(
    sessions: &[SessionDate],
    differences: &BTreeMap<SessionDate, Option<f64>>,
    returns: &BTreeMap<SessionDate, Option<f64>>,
    bar: f64,
    haircut: Haircut,
    floor: LossFloor,
) -> Result<SequentialRead, BettingRefusal> {
    let mut betting = BettingSequence::new(floor, haircut);
    let mut measured = Vec::new();
    let mut steps = Vec::new();
    for &session in sessions {
        if let Some(difference) = differences.get(&session).copied().flatten() {
            measured.push(difference);
        }
        if let Some(reading) = returns.get(&session).copied().flatten() {
            betting.read(session, reading)?;
        }
        let read = futility(&measured, bar, haircut);
        steps.push(Step {
            session,
            futility: read,
            lower: betting.lower_bound(),
        });
        let stop = match read {
            Futility::Futile { upper, sessions } => Some(Stop::Futile {
                session,
                upper,
                sessions,
            }),
            Futility::TooFew { .. } | Futility::Open { .. } => {
                betting.succeeded(bar).then(|| Stop::Succeeded {
                    session,
                    lower: betting.lower_bound(),
                    sessions: betting.sessions(),
                })
            }
        };
        if stop.is_some() {
            return Ok(SequentialRead { steps, stop });
        }
    }
    Ok(SequentialRead { steps, stop: None })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use chrono::NaiveDate;
    use proptest::prelude::*;

    use super::*;

    fn session(offset: u64) -> SessionDate {
        SessionDate::from_date(
            NaiveDate::from_ymd_opt(2026, 1, 1).unwrap() + chrono::Days::new(offset),
        )
    }

    fn haircut() -> Haircut {
        Haircut::new(NonZeroU32::new(1).unwrap())
    }

    /// A seeded generator for the null sequences, so a law reads the same draws on every run.
    struct SplitMix(u64);

    impl SplitMix {
        fn uniform(&mut self) -> f64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            mixed ^= mixed >> 31;
            (mixed >> 11) as f64 / (1u64 << 53) as f64
        }
    }

    #[test]
    fn test_a_loss_floor_is_the_daily_limit_over_the_opening_and_refuses_nonpositive() {
        let dollar = 1_000_000_000_000_i128;
        let floor = LossFloor::of(
            Cash::from_units(400 * dollar),
            Cash::from_units(20_000 * dollar),
        );
        assert_eq!(floor.map(LossFloor::fraction), Ok(0.02));
        assert_eq!(LossFloor::new(0.0), Err(LossFloorRefusal { fraction: 0.0 }));
        assert!(LossFloor::new(f64::NAN).is_err());
    }

    #[test]
    fn test_futility_waits_for_the_quoted_blocks_then_kills_below_the_bar() {
        // 19 sessions alternating -0.002 and -0.004 read too few, whatever the bound.
        let readings: Vec<f64> = (0..20)
            .map(|index| if index % 2 == 0 { -0.002 } else { -0.004 })
            .collect();
        assert_eq!(
            futility(&readings[..19], 0.0, haircut()),
            Futility::TooFew { sessions: 19 }
        );
        // At 20: mean -0.003, standard error 0.001 / sqrt(20) x sqrt(20 / 19), t at 19 freedom about 2.093.
        match futility(&readings, 0.0, haircut()) {
            Futility::Futile { upper, sessions } => {
                assert_eq!(sessions, 20);
                assert!((upper - (-0.003 + 2.093 * 0.001 * (1.0_f64 / 19.0).sqrt())).abs() < 1e-5);
            }
            other @ (Futility::TooFew { .. } | Futility::Open { .. }) => panic!("{other:?}"),
        }
        // The same readings against a bar below the bound stay open.
        assert!(matches!(
            futility(&readings, -0.01, haircut()),
            Futility::Open { .. }
        ));
    }

    #[test]
    fn test_a_session_below_the_floor_is_refused_with_its_reading() {
        let mut betting = BettingSequence::new(LossFloor::new(0.02).unwrap(), haircut());
        assert_eq!(
            betting.read(session(0), -0.03),
            Err(BettingRefusal::BelowFloor {
                session: session(0),
                reading: -0.03,
                floor: 0.02
            })
        );
        assert_eq!(betting.sessions(), 0);
    }

    #[test]
    fn test_a_steady_gain_succeeds_and_noise_around_zero_does_not() {
        let floor = LossFloor::new(0.02).unwrap();
        let mut steady = BettingSequence::new(floor, haircut());
        for index in 0..200 {
            steady.read(session(index), 0.005).unwrap();
        }
        assert!(steady.succeeded(0.0));
        let mut noise = BettingSequence::new(floor, haircut());
        for index in 0..200 {
            let reading = if index % 2 == 0 { 0.01 } else { -0.01 };
            noise.read(session(index), reading).unwrap();
        }
        assert!(!noise.succeeded(0.0));
        assert!(noise.lower_bound() < 0.0);
    }

    #[test]
    fn test_read_in_order_stops_at_the_first_futile_session() {
        let sessions: Vec<SessionDate> = (0..30).map(session).collect();
        let differences: BTreeMap<_, _> = sessions
            .iter()
            .enumerate()
            .map(|(index, session)| (*session, Some(if index % 2 == 0 { -0.002 } else { -0.004 })))
            .collect();
        let returns: BTreeMap<_, _> = sessions
            .iter()
            .map(|session| (*session, Some(0.0)))
            .collect();
        let read = read_in_order(
            &sessions,
            &differences,
            &returns,
            0.0,
            haircut(),
            LossFloor::new(0.02).unwrap(),
        )
        .unwrap();
        assert_eq!(read.steps.len(), 20);
        match read.stop {
            Some(Stop::Futile {
                session: stopped,
                sessions,
                ..
            }) => {
                assert_eq!(stopped, session(19));
                assert_eq!(sessions, 20);
            }
            other @ (Some(Stop::Succeeded { .. }) | None) => panic!("{other:?}"),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(12))]

        /// Under a null whose mean is `mean`, the share of sequences whose wealth against it ever reaches the
        /// threshold stays within the error, at every session at once.
        #[test]
        fn test_the_sequence_is_anytime_valid_under_the_null(
            seed in any::<u64>(),
            mean_share in -0.5..0.5_f64,
            width_share in 0.05..0.5_f64,
        ) {
            let floor = LossFloor::new(0.02).unwrap();
            let mean = mean_share * floor.fraction();
            let width = width_share * (mean + floor.fraction());
            let mut random = SplitMix(seed);
            let (sequences, crossed) = (400, (0..400).filter(|_| {
                let mut betting = BettingSequence::new(floor, haircut());
                (0..120).any(|_| {
                    // Pushed without the bound, which this law does not read, so the law stays cheap.
                    betting.readings.push(mean + width * (2.0 * random.uniform() - 1.0));
                    betting.log_wealth(mean) >= betting.threshold()
                })
            }).count());
            let share = crossed as f64 / f64::from(sequences);
            prop_assert!(share <= 0.05 + 3.0 * (0.05_f64 * 0.95 / f64::from(sequences)).sqrt(), "{share}");
        }

        /// Raising any one session's return never lowers the wealth against any mean or the lower bound, and wealth
        /// falls as the null mean rises.
        #[test]
        fn test_wealth_is_monotone_in_the_sample_and_in_the_mean(
            readings in prop::collection::vec(-0.02..0.05_f64, 1..40),
            raised in any::<prop::sample::Index>(),
            by in 0.0..0.02_f64,
            means in (-0.02..0.02_f64, -0.02..0.02_f64),
        ) {
            let floor = LossFloor::new(0.02).unwrap();
            let read = |readings: &[f64]| {
                let mut betting = BettingSequence::new(floor, haircut());
                for (index, reading) in readings.iter().enumerate() {
                    betting.read(session(index as u64), *reading).unwrap();
                }
                betting
            };
            let mut higher = readings.clone();
            higher[raised.index(readings.len())] += by;
            let (base, raised) = (read(&readings), read(&higher));
            let (low, high) = (means.0.min(means.1), means.0.max(means.1));
            prop_assert!(raised.log_wealth(low) >= base.log_wealth(low) - 1e-12);
            prop_assert!(raised.lower_bound() >= base.lower_bound() - 1e-9);
            prop_assert!(base.log_wealth(high) <= base.log_wealth(low) + 1e-12);
        }

        /// The lower bound never falls as sessions arrive, whatever their sign, and stays within the floor.
        #[test]
        fn test_the_lower_bound_never_widens_with_more_sessions(
            readings in prop::collection::vec(-0.02..0.05_f64, 1..60),
        ) {
            let floor = LossFloor::new(0.02).unwrap();
            let mut betting = BettingSequence::new(floor, haircut());
            let mut previous = -floor.fraction();
            for (index, reading) in readings.iter().enumerate() {
                let lower = betting.read(session(index as u64), *reading).unwrap();
                prop_assert!(lower >= previous);
                prop_assert!((-0.02..=0.02).contains(&lower));
                previous = lower;
            }
        }
    }
}
