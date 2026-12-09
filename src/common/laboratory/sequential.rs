//! The sequential read: a confirm block's paired differences read in declared order, a futility stop that kills an
//! arm whose upper bound falls below its bar, and a success stop as a betting confidence sequence whose bets a
//! declared floor on the difference bounds. Neither admits anything yet.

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

    /// The floor the account's daily loss limit sets on the equity a session opened with.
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

/// Session readings read as a betting confidence sequence for their mean (Waudby-Smith and Ramdas), valid at every
/// session at once: each bet is predictable and deterministic, set before its session from that session's loss floor
/// and capped so a reading at the floor leaves half the wealth against any null mean within `domain` either side.
#[derive(Debug, Clone, PartialEq)]
pub struct BettingSequence {
    /// The null means the bound is searched over, within this either side of zero.
    domain: LossFloor,
    /// The one-sided error the sequence is read at, the haircut's share of the family-wise rate.
    alpha: f64,
    /// Each session's reading with the floor its bet was set from.
    readings: Vec<(f64, LossFloor)>,
    /// The highest lower bound read after any session so far, since the intersection of a confidence sequence's
    /// bounds is itself one.
    lower: f64,
}

impl BettingSequence {
    pub fn new(domain: LossFloor, haircut: Haircut) -> Self {
        Self {
            domain,
            alpha: haircut.error_rate(),
            readings: Vec::new(),
            lower: -domain.fraction(),
        }
    }

    /// The bet on the `index`th session (from zero) under its `floor`: the plug-in rate for a spread of the floor,
    /// capped at a half over the floor plus the domain, so `1 + bet x (reading - mean)` stays at least a half for
    /// readings above `-floor` and means within the domain.
    fn bet(&self, index: usize, floor: LossFloor) -> f64 {
        let floor = floor.fraction();
        let sessions = (index + 1) as f64;
        let plug_in = (2.0 * (1.0 / self.alpha).ln()
            / (floor * floor * sessions * (sessions + 1.0).ln()))
        .sqrt();
        plug_in.min(1.0 / (2.0 * (floor + self.domain.fraction())))
    }

    /// The log of the wealth a bettor holds against `mean`, the null that the readings' mean is `mean`.
    pub fn log_wealth(&self, mean: f64) -> f64 {
        self.readings
            .iter()
            .enumerate()
            .map(|(index, (reading, floor))| {
                (1.0 + self.bet(index, *floor) * (reading - mean)).ln()
            })
            .sum()
    }

    /// The log wealth at which the null is rejected, by Ville's inequality.
    fn threshold(&self) -> f64 {
        (1.0 / self.alpha).ln()
    }

    /// The lower bound read on the sessions so far alone: the mean within the domain at which wealth falls to the
    /// threshold, found by bisection since wealth falls as the null mean rises.
    fn bound_now(&self) -> f64 {
        let floor = self.domain.fraction();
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

    /// Reads one more session's reading under the loss floor it opened with and returns the lower bound on the mean
    /// through it; a reading below its floor breaks the bets' bound and is refused with both numbers.
    pub fn read(
        &mut self,
        session: SessionDate,
        reading: f64,
        floor: LossFloor,
    ) -> Result<f64, BettingRefusal> {
        if !reading.is_finite() {
            return Err(BettingRefusal::NotFinite { session, reading });
        }
        if reading < -floor.fraction() {
            return Err(BettingRefusal::BelowFloor {
                session,
                reading,
                floor: floor.fraction(),
            });
        }
        self.readings.push((reading, floor));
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

/// The futility stop, which kills the arm and ends the read at the session it was taken on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Killed {
    pub session: SessionDate,
    pub upper: f64,
    pub sessions: u64,
}

/// The first session the success stop held; declared and journaled, never yet used to admit, so the read goes on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Succeeded {
    pub session: SessionDate,
    pub lower: f64,
    pub sessions: u64,
}

/// One session of a sequential read: the futility read of the paired differences, their betting lower bound where a
/// guaranteed floor lets one be read, and whether the success stop held there.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Step {
    pub session: SessionDate,
    pub futility: Futility,
    pub lower: Option<f64>,
    pub succeeded: bool,
}

/// A difference below the success stop's declared floor, which breaks the bound its bets rely on: the session, the
/// difference read and the floor.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Breach {
    pub session: SessionDate,
    pub difference: f64,
    pub floor: f64,
}

/// What bounds a paired difference from below, which the success stop's bets rely on: a floor guaranteed by how the
/// arms are built, as against a baseline that never trades and a candidate under a daily loss limit, or nothing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Support {
    Guaranteed(LossFloor),
    Unbounded,
}

/// Why the success stop was switched off: a difference broke the floor it was declared under, or the difference
/// has no guaranteed floor, under which no betting bound holds, so the stop never read.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SwitchedOff {
    Breach(Breach),
    Unbounded,
}

/// Whether the success stop still reads: armed, or switched off for the rest of the read, which a read reports, since
/// losing the early-success option is never optimistic.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SuccessStop {
    Armed,
    Off(SwitchedOff),
}

/// A sequential read over sessions in declared order: each session read, the futility stop if it killed the arm, the
/// first session the success stop held, whether and why the success stop was switched off, and every session whose
/// difference was not finite, which neither stop read.
#[derive(Debug, Clone, PartialEq)]
pub struct SequentialRead {
    pub steps: Vec<Step>,
    pub killed: Option<Killed>,
    pub succeeded: Option<Succeeded>,
    pub success: SuccessStop,
    pub unmeasured: Vec<(SessionDate, f64)>,
}

/// Reads `sessions` in their declared order: the paired `differences` (candidate less baseline) recomputed after
/// each against `bar` at `haircut` for the futility stop, and the same differences as a betting sequence against the
/// same bar for the success stop, each bet bounded by the declared `support`. Futility ends the read; the success
/// stop only annotates its step, so the read goes on to the end or to futility. A difference has no bound of its own,
/// since the baseline may gain, so the success stop reads only under a guaranteed floor, and a difference below it
/// still switches the stop off for the rest of the read, as does a difference of minus infinity, which lies below any
/// floor. No stop bets on or averages a difference that is not finite: a NaN, plus infinity, or a minus infinity that
/// switched nothing off is listed as unmeasured. A session without a difference is skipped.
pub fn read_in_order(
    sessions: &[SessionDate],
    differences: &BTreeMap<SessionDate, Option<f64>>,
    bar: f64,
    haircut: Haircut,
    support: Support,
) -> SequentialRead {
    let (mut betting, mut success) = match support {
        Support::Guaranteed(floor) => (
            Some((BettingSequence::new(floor, haircut), floor)),
            SuccessStop::Armed,
        ),
        Support::Unbounded => (None, SuccessStop::Off(SwitchedOff::Unbounded)),
    };
    let mut succeeded = None;
    let mut unmeasured = Vec::new();
    let mut measured = Vec::new();
    let mut steps = Vec::new();
    for &session in sessions {
        match differences.get(&session).copied().flatten() {
            Some(difference) if difference == f64::NEG_INFINITY => {
                match (success, betting.as_ref()) {
                    (SuccessStop::Armed, Some((_, floor))) => {
                        success = SuccessStop::Off(SwitchedOff::Breach(Breach {
                            session,
                            difference,
                            floor: floor.fraction(),
                        }));
                    }
                    (SuccessStop::Armed, None) | (SuccessStop::Off(_), _) => {
                        unmeasured.push((session, difference));
                    }
                }
            }
            Some(difference) if !difference.is_finite() => unmeasured.push((session, difference)),
            Some(difference) => {
                measured.push(difference);
                // Once off, the sequence reads nothing more, so its bound stays where the breach found it.
                if let (SuccessStop::Armed, Some((sequence, floor))) = (success, betting.as_mut()) {
                    match sequence.read(session, difference, *floor) {
                        Ok(_) => {}
                        Err(
                            BettingRefusal::BelowFloor { .. } | BettingRefusal::NotFinite { .. },
                        ) => {
                            success = SuccessStop::Off(SwitchedOff::Breach(Breach {
                                session,
                                difference,
                                floor: floor.fraction(),
                            }));
                        }
                    }
                }
            }
            None => {}
        }
        let read = futility(&measured, bar, haircut);
        let sequence = betting.as_ref().map(|(sequence, _)| sequence);
        let holds = match success {
            SuccessStop::Armed => sequence.is_some_and(|sequence| sequence.succeeded(bar)),
            SuccessStop::Off(_) => false,
        };
        if let Some(sequence) = sequence.filter(|_| holds && succeeded.is_none()) {
            succeeded = Some(Succeeded {
                session,
                lower: sequence.lower_bound(),
                sessions: sequence.sessions(),
            });
        }
        steps.push(Step {
            session,
            futility: read,
            lower: sequence.map(BettingSequence::lower_bound),
            succeeded: holds,
        });
        match read {
            Futility::Futile { upper, sessions } => {
                return SequentialRead {
                    steps,
                    killed: Some(Killed {
                        session,
                        upper,
                        sessions,
                    }),
                    succeeded,
                    success,
                    unmeasured,
                };
            }
            Futility::TooFew { .. } | Futility::Open { .. } => {}
        }
    }
    SequentialRead {
        steps,
        killed: None,
        succeeded,
        success,
        unmeasured,
    }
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
        let floor = LossFloor::new(0.02).unwrap();
        let mut betting = BettingSequence::new(floor, haircut());
        assert_eq!(
            betting.read(session(0), -0.03, floor),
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
            steady.read(session(index), 0.005, floor).unwrap();
        }
        assert!(steady.succeeded(0.0));
        let mut noise = BettingSequence::new(floor, haircut());
        for index in 0..200 {
            let reading = if index % 2 == 0 { 0.01 } else { -0.01 };
            noise.read(session(index), reading, floor).unwrap();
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
        let read = read_in_order(
            &sessions,
            &differences,
            0.0,
            haircut(),
            Support::Guaranteed(LossFloor::new(0.02).unwrap()),
        );
        assert_eq!(read.steps.len(), 20);
        match read.killed {
            Some(Killed {
                session: stopped,
                sessions,
                ..
            }) => {
                assert_eq!(stopped, session(19));
                assert_eq!(sessions, 20);
            }
            None => panic!("{read:?}"),
        }
    }

    /// Seeded synthetic arms read in order: every arm planted below the bar is killed, never before `QUOTED_BLOCKS`
    /// sessions, and no arm planted above it is killed.
    #[test]
    fn test_the_futility_stop_kills_an_arm_planted_below_the_bar_and_never_one_above() {
        let sessions: Vec<SessionDate> = (0..200).map(session).collect();
        let read = |planted: f64, seed: u64| {
            let mut random = SplitMix(seed);
            let differences: BTreeMap<_, _> = sessions
                .iter()
                .map(|session| {
                    (
                        *session,
                        Some(planted + 0.004 * (2.0 * random.uniform() - 1.0)),
                    )
                })
                .collect();
            read_in_order(
                &sessions,
                &differences,
                0.0,
                haircut(),
                Support::Guaranteed(LossFloor::new(0.02).unwrap()),
            )
            .killed
        };
        for seed in 0..50 {
            match read(-0.002, seed) {
                Some(Killed { sessions, .. }) => {
                    assert!(sessions >= QUOTED_BLOCKS, "{seed}: {sessions}")
                }
                None => panic!("{seed}: not killed"),
            }
            let above = read(0.002, seed);
            assert_eq!(above, None, "{seed}: killed above the bar");
        }
    }

    /// A difference below the declared floor switches the success stop off and is reported with its session, value
    /// and floor; a later run that would have crossed the bar admits nothing, and the futility stop still reads.
    #[test]
    fn test_a_breach_switches_the_success_stop_off_and_the_read_goes_on() {
        let sessions: Vec<SessionDate> = (0..200).map(session).collect();
        let steady = |breach: Option<f64>| -> BTreeMap<SessionDate, Option<f64>> {
            sessions
                .iter()
                .enumerate()
                .map(|(index, session)| {
                    let difference = match (index, breach) {
                        (0, Some(breach)) => breach,
                        _ => 0.005,
                    };
                    (*session, Some(difference))
                })
                .collect()
        };
        let floor = LossFloor::new(0.02).unwrap();
        // Unbroken, the steady gain crosses: the run would have succeeded.
        let crossed = read_in_order(
            &sessions,
            &steady(None),
            0.0,
            haircut(),
            Support::Guaranteed(floor),
        );
        assert!(crossed.succeeded.is_some(), "{:?}", crossed.succeeded);
        assert_eq!(crossed.success, SuccessStop::Armed);
        // One session the baseline outgained the candidate by 3%, below the 2% floor: no success afterwards.
        let breached = read_in_order(
            &sessions,
            &steady(Some(-0.03)),
            0.0,
            haircut(),
            Support::Guaranteed(floor),
        );
        assert_eq!((breached.succeeded, breached.killed), (None, None));
        assert_eq!(breached.steps.len(), 200);
        // The bound read after the breach stays at the domain's floor rather than climbing on the sessions after it.
        assert_eq!(breached.steps[199].lower, Some(-0.02));
        assert_eq!(
            breached.success,
            SuccessStop::Off(SwitchedOff::Breach(Breach {
                session: session(0),
                difference: -0.03,
                floor: 0.02,
            }))
        );
        // The futility stop still kills a dead arm after a breach.
        let mut dead = steady(Some(-0.03));
        for (index, session) in sessions.iter().enumerate().skip(1) {
            dead.insert(*session, Some(if index % 2 == 0 { -0.002 } else { -0.004 }));
        }
        let killed = read_in_order(&sessions, &dead, 0.0, haircut(), Support::Guaranteed(floor));
        assert!(killed.killed.is_some(), "{:?}", killed.killed);
    }

    /// A difference with no guaranteed floor gives the bets no bound, so the success stop never reads: a run that
    /// would cross under a floor reports the stop off and unbounded, with no lower bound read, and futility still reads.
    #[test]
    fn test_an_unbounded_difference_never_arms_the_success_stop() {
        let sessions: Vec<SessionDate> = (0..200).map(session).collect();
        let differences: BTreeMap<_, _> = sessions
            .iter()
            .map(|session| (*session, Some(0.005)))
            .collect();
        let read = read_in_order(&sessions, &differences, 0.0, haircut(), Support::Unbounded);
        assert_eq!(read.success, SuccessStop::Off(SwitchedOff::Unbounded));
        assert_eq!(read.succeeded, None);
        assert_eq!(read.steps.len(), 200);
        assert!(
            read.steps
                .iter()
                .all(|step| step.lower.is_none() && !step.succeeded)
        );
        let dead: BTreeMap<_, _> = sessions
            .iter()
            .enumerate()
            .map(|(index, session)| (*session, Some(if index % 2 == 0 { -0.002 } else { -0.004 })))
            .collect();
        assert!(
            read_in_order(&sessions, &dead, 0.0, haircut(), Support::Unbounded)
                .killed
                .is_some()
        );
    }

    /// Minus infinity lies below any floor, so it breaches and switches the success stop off; plus infinity and NaN
    /// could not be measured and are listed, leaving the stop armed.
    #[test]
    fn test_minus_infinity_breaches_and_plus_infinity_is_listed() {
        let sessions: Vec<SessionDate> = (0..200).map(session).collect();
        let floor = LossFloor::new(0.02).unwrap();
        let mut differences: BTreeMap<_, _> = sessions
            .iter()
            .map(|session| (*session, Some(0.005)))
            .collect();
        differences.insert(session(3), Some(f64::NEG_INFINITY));
        let read = read_in_order(
            &sessions,
            &differences,
            0.0,
            haircut(),
            Support::Guaranteed(floor),
        );
        assert_eq!(
            read.success,
            SuccessStop::Off(SwitchedOff::Breach(Breach {
                session: session(3),
                difference: f64::NEG_INFINITY,
                floor: 0.02,
            }))
        );
        assert_eq!(
            (read.succeeded, read.unmeasured.len(), read.steps.len()),
            (None, 0, 200)
        );
        differences.insert(session(3), Some(f64::INFINITY));
        let read = read_in_order(
            &sessions,
            &differences,
            0.0,
            haircut(),
            Support::Guaranteed(floor),
        );
        assert_eq!(read.success, SuccessStop::Armed);
        assert_eq!(read.unmeasured, [(session(3), f64::INFINITY)]);
        differences.insert(session(3), Some(f64::NEG_INFINITY));
        let read = read_in_order(
            &sessions,
            &differences,
            0.0,
            haircut(),
            Support::Unbounded,
        );
        assert_eq!(read.unmeasured, [(session(3), f64::NEG_INFINITY)]);
    }

    /// The success stop annotates the session it first holds on and the read goes on past it, every later session
    /// read and annotated, so a stop that admits nothing truncates nothing.
    #[test]
    fn test_a_success_stop_annotates_its_step_and_the_read_goes_on() {
        let sessions: Vec<SessionDate> = (0..200).map(session).collect();
        let differences: BTreeMap<_, _> = sessions
            .iter()
            .map(|session| (*session, Some(0.005)))
            .collect();
        let read = read_in_order(
            &sessions,
            &differences,
            0.0,
            haircut(),
            Support::Guaranteed(LossFloor::new(0.02).unwrap()),
        );
        assert_eq!(read.steps.len(), 200);
        let first = read.succeeded.expect("a steady gain crosses");
        let annotated: Vec<SessionDate> = read
            .steps
            .iter()
            .filter(|step| step.succeeded)
            .map(|step| step.session)
            .collect();
        assert_eq!(annotated.first(), Some(&first.session));
        assert_eq!(annotated.last(), Some(&session(199)));
        assert_eq!(read.killed, None);
    }

    /// A difference that is not finite could not be measured: it is listed with its session and read by neither stop,
    /// and does not switch the success stop off.
    #[test]
    fn test_a_non_finite_difference_is_listed_and_read_by_neither_stop() {
        let sessions: Vec<SessionDate> = (0..200).map(session).collect();
        let mut differences: BTreeMap<_, _> = sessions
            .iter()
            .map(|session| (*session, Some(0.005)))
            .collect();
        differences.insert(session(3), Some(f64::NAN));
        differences.insert(session(7), Some(f64::INFINITY));
        let read = read_in_order(
            &sessions,
            &differences,
            0.0,
            haircut(),
            Support::Guaranteed(LossFloor::new(0.02).unwrap()),
        );
        assert_eq!(read.success, SuccessStop::Armed);
        assert_eq!(
            read.unmeasured
                .iter()
                .map(|(session, _)| *session)
                .collect::<Vec<_>>(),
            [session(3), session(7)]
        );
        assert!(read.unmeasured[0].1.is_nan());
        assert_eq!(read.unmeasured[1].1, f64::INFINITY);
        assert!(read.succeeded.is_some());
        assert_eq!(read.steps.len(), 200);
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
                    betting.readings.push((mean + width * (2.0 * random.uniform() - 1.0), floor));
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
                    betting.read(session(index as u64), *reading, floor).unwrap();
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
                let lower = betting.read(session(index as u64), *reading, floor).unwrap();
                prop_assert!(lower >= previous);
                prop_assert!((-0.02..=0.02).contains(&lower));
                previous = lower;
            }
        }
    }
}
