//! The deflated Sharpe (Bailey and Lopez de Prado, 2014): the Sharpe the best of a family's trials reaches by luck
//! alone, and the probability a Sharpe's true value clears it once its returns' skewness and kurtosis widen its error.

use serde::{Deserialize, Serialize};

use crate::common::journal::SinceSchema;
use crate::common::laboratory::experiment::ExperimentRan;
use crate::common::laboratory::haircut::FamilySize;
use crate::common::laboratory::sharpe::{IndexReading, Moments, SESSIONS_PER_YEAR, Sharpe};
use crate::common::laboratory::verdict::{Family, Question};

/// The expected maximum of `trials` null daily Sharpes over `sessions`. The null's variance of a daily Sharpe over T
/// sessions is taken as 1/T, since the paper's variance across the trials is unavailable when each is journaled alone.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LuckBar {
    trials: FamilySize,
    sessions: usize,
}

impl LuckBar {
    pub fn new(trials: FamilySize, sessions: usize) -> Result<Self, DeflatedRefusal> {
        match (trials.get().get() >= 2, sessions >= 2) {
            (true, true) => Ok(Self { trials, sessions }),
            (false, _) => Err(DeflatedRefusal::TooFewTrials {
                trials: trials.get().get(),
            }),
            (true, false) => Err(DeflatedRefusal::TooFewSessions { sessions }),
        }
    }

    /// The bar in null standard errors, `(1 - g) z(1 - 1/N) + g z(1 - 1/(N e))`.
    pub fn standard_errors(self) -> f64 {
        let trials = f64::from(self.trials.get().get());
        (1.0 - std::f64::consts::EULER_GAMMA) * normal_quantile(1.0 - 1.0 / trials)
            + std::f64::consts::EULER_GAMMA
                * normal_quantile(1.0 - 1.0 / (trials * std::f64::consts::E))
    }

    pub fn daily(self) -> f64 {
        self.standard_errors() / (self.sessions as f64).sqrt()
    }

    pub fn annualized(self) -> f64 {
        self.daily() * SESSIONS_PER_YEAR.sqrt()
    }

    pub fn trials(self) -> FamilySize {
        self.trials
    }
}

/// A probability, between zero and one inclusive.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct Probability(f64);

/// A probability refused for lying outside zero to one, with the value read.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("{value} is not a probability")]
pub struct ProbabilityRefusal {
    pub value: f64,
}

impl Probability {
    pub fn new(value: f64) -> Result<Self, ProbabilityRefusal> {
        match (0.0..=1.0).contains(&value) {
            true => Ok(Self(value)),
            false => Err(ProbabilityRefusal { value }),
        }
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

impl TryFrom<f64> for Probability {
    type Error = ProbabilityRefusal;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Probability> for f64 {
    fn from(probability: Probability) -> Self {
        probability.0
    }
}

/// Why a Sharpe was not deflated, with the number that refused it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum DeflatedRefusal {
    #[error("a family of {trials} has no expected maximum, which takes at least two trials")]
    TooFewTrials { trials: u32 },
    #[error("{sessions} sessions leave no error on a Sharpe")]
    TooFewSessions { sessions: usize },
    #[error("the Sharpe was journaled before its moments were")]
    MomentsPredated,
    #[error("the Sharpe's variance under its moments reads {radicand}, which is not positive")]
    NoVariance { radicand: f64 },
}

/// A Sharpe set against the bar its family's luck reaches: the bar annualized, the trials it is the best of, and the
/// probability the Sharpe's true value clears it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "DeflatedFields")]
pub struct Deflated {
    bar: f64,
    trials: FamilySize,
    confidence: Probability,
}

#[derive(Deserialize)]
struct DeflatedFields {
    bar: f64,
    trials: FamilySize,
    confidence: Probability,
}

impl TryFrom<DeflatedFields> for Deflated {
    type Error = DeflatedRefusal;

    fn try_from(fields: DeflatedFields) -> Result<Self, Self::Error> {
        match fields.trials.get().get() >= 2 {
            true => Ok(Self {
                bar: fields.bar,
                trials: fields.trials,
                confidence: fields.confidence,
            }),
            false => Err(DeflatedRefusal::TooFewTrials {
                trials: fields.trials.get().get(),
            }),
        }
    }
}

impl Deflated {
    /// `sharpe` against the luck of `trials` over its own sessions: the standard normal CDF of
    /// `(SR - bar) sqrt(T - 1) / sqrt(1 - s SR + (k - 1) / 4 SR^2)` on daily Sharpes.
    pub fn read(sharpe: Sharpe, trials: FamilySize) -> Result<Self, DeflatedRefusal> {
        let bar = LuckBar::new(trials, sharpe.sessions())?;
        let moments = match sharpe.moments() {
            SinceSchema::Recorded(moments) => moments,
            SinceSchema::Predated => return Err(DeflatedRefusal::MomentsPredated),
        };
        Ok(Self {
            bar: bar.annualized(),
            trials,
            confidence: confidence(sharpe, moments, bar)?,
        })
    }

    /// The bar annualized, comparable with `Sharpe::annualized`.
    pub fn bar(self) -> f64 {
        self.bar
    }

    pub fn trials(self) -> FamilySize {
        self.trials
    }

    pub fn confidence(self) -> Probability {
        self.confidence
    }
}

fn confidence(
    sharpe: Sharpe,
    moments: Moments,
    bar: LuckBar,
) -> Result<Probability, DeflatedRefusal> {
    let daily = sharpe.annualized() / SESSIONS_PER_YEAR.sqrt();
    let radicand =
        1.0 - moments.skewness() * daily + (moments.kurtosis() - 1.0) / 4.0 * daily.powi(2);
    match radicand > 0.0 {
        true => {
            let statistic =
                (daily - bar.daily()) * ((sharpe.sessions() - 1) as f64).sqrt() / radicand.sqrt();
            Ok(Probability(normal_cdf(statistic)))
        }
        false => Err(DeflatedRefusal::NoVariance { radicand }),
    }
}

/// What a verdict deflates: its question's best Sharpe against the family it was read in, or why there is none.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeflatedReading {
    Read(Deflated),
    /// No experiment the run journaled was read for the question in a declared family with a Sharpe beside the index.
    Unread,
    Refused {
        cause: DeflatedRefusal,
    },
}

/// A Sharpe read beside the index for a declared question, at the size of the family it was read in.
#[derive(Debug, Clone, PartialEq)]
pub struct Trial {
    question: Question,
    trials: FamilySize,
    sharpe: Sharpe,
}

impl Trial {
    /// The trial `ran` journaled, or `None` when it was read in no declared family or set beside no index.
    pub fn of(ran: &ExperimentRan) -> Option<Self> {
        let family = match ran.checks().map(|checks| checks.family()) {
            Some(SinceSchema::Recorded(family)) => family,
            Some(SinceSchema::Predated) | None => return None,
        };
        let (question, trials) = match family {
            Family::Declared { question, size } => (question, *size),
            Family::Undeclared => return None,
        };
        match ran.index() {
            Some(IndexReading::Read(beside)) => Some(Self {
                question: question.clone(),
                trials,
                sharpe: beside.result(),
            }),
            Some(IndexReading::Refused { .. }) | None => None,
        }
    }
}

/// The best Sharpe among `trials` read for `question`, deflated by its own family's size.
pub fn reading(question: &Question, trials: &[Trial]) -> DeflatedReading {
    let best = trials
        .iter()
        .filter(|trial| &trial.question == question)
        .max_by(|left, right| {
            left.sharpe
                .annualized()
                .total_cmp(&right.sharpe.annualized())
        });
    match best.map(|trial| Deflated::read(trial.sharpe, trial.trials)) {
        Some(Ok(deflated)) => DeflatedReading::Read(deflated),
        Some(Err(cause)) => DeflatedReading::Refused { cause },
        None => DeflatedReading::Unread,
    }
}

/// The standard normal CDF by Abramowitz and Stegun 26.2.17, absolute error under 7.5e-8.
fn normal_cdf(statistic: f64) -> f64 {
    const COEFFICIENTS: [f64; 5] = [
        0.319_381_530,
        -0.356_563_782,
        1.781_477_937,
        -1.821_255_978,
        1.330_274_429,
    ];
    let magnitude = statistic.abs();
    let step = 1.0 / (1.0 + 0.231_641_9 * magnitude);
    let polynomial = COEFFICIENTS
        .iter()
        .rev()
        .fold(0.0, |sum, coefficient| (sum + coefficient) * step);
    let density = (-0.5 * magnitude * magnitude).exp() / std::f64::consts::TAU.sqrt();
    let upper = density * polynomial;
    match statistic < 0.0 {
        true => upper,
        false => 1.0 - upper,
    }
}

/// The standard normal quantile by Acklam's rational approximation, relative error under 1.2e-9 on (0, 1).
fn normal_quantile(probability: f64) -> f64 {
    const NUMERATOR: [f64; 6] = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239,
    ];
    const DENOMINATOR: [f64; 5] = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    const TAIL_NUMERATOR: [f64; 6] = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838,
        -2.549_732_539_343_734,
        4.374_664_141_464_968,
        2.938_163_982_698_783,
    ];
    const TAIL_DENOMINATOR: [f64; 4] = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996,
        3.754_408_661_907_416,
    ];
    const LOWER_REGION: f64 = 0.024_25;
    let horner = |coefficients: &[f64], value: f64| {
        coefficients
            .iter()
            .fold(0.0, |sum, coefficient| sum * value + coefficient)
    };
    let tail = |tail_probability: f64| {
        let root = (-2.0 * tail_probability.ln()).sqrt();
        horner(&TAIL_NUMERATOR, root) / (horner(&TAIL_DENOMINATOR, root) * root + 1.0)
    };
    match (probability < LOWER_REGION, probability > 1.0 - LOWER_REGION) {
        (true, _) => tail(probability),
        (false, true) => -tail(1.0 - probability),
        (false, false) => {
            let centered = probability - 0.5;
            let squared = centered * centered;
            horner(&NUMERATOR, squared) * centered / (horner(&DENOMINATOR, squared) * squared + 1.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use chrono::NaiveDate;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;
    use crate::common::laboratory::series::Series;
    use crate::common::laboratory::sharpe::sharpe;
    use crate::common::laboratory::synthetic::draw::standard_normal;
    use crate::common::time::SessionDate;

    fn trials(count: u32) -> FamilySize {
        FamilySize::new(NonZeroU32::new(count).unwrap())
    }

    fn session(day: i64) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()).plus_calendar_days(day)
    }

    #[test]
    fn test_the_normal_cdf_and_quantile_match_their_tables() {
        for (statistic, expected) in [
            (0.0, 0.5),
            (1.96, 0.975_002_1),
            (-1.0, 0.158_655_3),
            (2.5, 0.993_790_3),
            (-3.0, 0.001_349_9),
        ] {
            let read = normal_cdf(statistic);
            assert!((read - expected).abs() < 1e-7, "{statistic}: {read}");
        }
        for (probability, expected) in [
            (0.5, 0.0),
            (0.975, 1.959_964),
            (0.99, 2.326_348),
            (0.025, -1.959_964),
            (0.001, -3.090_232),
        ] {
            let read = normal_quantile(probability);
            assert!((read - expected).abs() < 1e-6, "{probability}: {read}");
        }
    }

    /// The bar in null standard errors at the formula's values, divided by the root of the sessions for a day and
    /// scaled by the root of a year's sessions when annualized; one trial has no maximum to expect.
    #[test]
    fn test_the_luck_bar_is_the_expected_maximum_of_null_sharpes() {
        for (count, expected) in [
            (2, 0.5198),
            (10, 1.5746),
            (100, 2.5306),
            (1000, 3.2551),
            (2000, 3.4473),
        ] {
            let bar = LuckBar::new(trials(count), 100).unwrap();
            assert!(
                (bar.standard_errors() - expected).abs() < 5e-5,
                "{count}: {bar:?}"
            );
            assert!(
                (bar.daily() - expected / 10.0).abs() < 5e-6,
                "{count}: {bar:?}"
            );
            assert!(
                (bar.annualized() - expected / 10.0 * 252f64.sqrt()).abs() < 1e-4,
                "{count}: {bar:?}"
            );
        }
        assert_eq!(
            LuckBar::new(trials(1), 100),
            Err(DeflatedRefusal::TooFewTrials { trials: 1 })
        );
        assert_eq!(
            LuckBar::new(trials(2), 1),
            Err(DeflatedRefusal::TooFewSessions { sessions: 1 })
        );
    }

    /// The Sharpe of one arm's 252 sessions of normal returns with a daily Sharpe of `edge`, at a zero risk-free rate.
    fn arm(generator: &mut StdRng, edge: f64) -> Sharpe {
        let returns = Series::new((0..252).map(|day| {
            (
                session(day),
                Some(0.01 * (standard_normal(generator) + edge)),
            )
        }))
        .unwrap();
        let rate = Series::new((0..252).map(|day| (session(day), Some(0.0)))).unwrap();
        sharpe(&returns, &rate).unwrap()
    }

    /// The confidence `read` takes from a family of 100 arms drawn with `edge` on the first, on each of 101 seeds in
    /// ascending order.
    fn confidences(edge: f64, read: impl Fn(&[Sharpe]) -> Sharpe) -> Vec<f64> {
        let mut confidences: Vec<f64> = (0..101)
            .map(|seed| {
                let mut generator = StdRng::seed_from_u64(seed);
                let arms: Vec<Sharpe> = (0..100)
                    .map(|index| arm(&mut generator, if index == 0 { edge } else { 0.0 }))
                    .collect();
                Deflated::read(read(&arms), trials(100))
                    .unwrap()
                    .confidence()
                    .get()
            })
            .collect();
        confidences.sort_by(f64::total_cmp);
        confidences
    }

    /// Noise read by many arms rarely passes: its best arm reaches 95% confidence on few seeds, since the bar is the
    /// best arm's expected luck; and the same arms with an edge planted on one pass it on the median seed, so the
    /// judge neither passes noise nor refuses an edge.
    #[test]
    fn test_the_deflated_sharpe_fails_noise_and_passes_a_planted_edge() {
        let best = |arms: &[Sharpe]| {
            *arms
                .iter()
                .max_by(|left, right| left.annualized().total_cmp(&right.annualized()))
                .unwrap()
        };
        let null = confidences(0.0, best);
        let passed = null.iter().filter(|confidence| **confidence > 0.95).count();
        assert!(passed <= 2, "{passed} of 101: {null:?}");
        let planted = confidences(0.3, |arms: &[Sharpe]| arms[0]);
        assert!(planted[50] > 0.95, "{planted:?}");
    }

    /// A Sharpe journaled before its moments, or one whose moments leave no variance, is refused with the cause.
    #[test]
    fn test_a_sharpe_without_usable_moments_is_refused() {
        let predated: Sharpe = serde_json::from_str(
            r#"{"annualized":1.5,"mean_return":0.001,"sessions":60,"undefined":0}"#,
        )
        .unwrap();
        assert_eq!(
            Deflated::read(predated, trials(10)),
            Err(DeflatedRefusal::MomentsPredated)
        );
        let skewed: Sharpe = serde_json::from_str(
            r#"{"annualized":15.874507866387544,"mean_return":0.001,"sessions":60,"undefined":0,
            "moments":{"skewness":50.0,"kurtosis":3.0}}"#,
        )
        .unwrap();
        match Deflated::read(skewed, trials(10)) {
            Err(DeflatedRefusal::NoVariance { radicand }) => {
                assert!((radicand + 48.5).abs() < 1e-9, "{radicand}")
            }
            other => panic!("{other:?}"),
        }
    }

    /// A verdict deflates the best Sharpe read for its own question at that trial's family, ignores another question's,
    /// and reads nothing when none was read for it; the reading round-trips through the journal.
    #[test]
    fn test_a_verdict_deflates_its_questions_best_sharpe() {
        let question = Question::new("does the arm beat its baseline").unwrap();
        let other = Question::new("does another arm").unwrap();
        let mut generator = StdRng::seed_from_u64(7);
        let (weak, strong, elsewhere) = (
            arm(&mut generator, 0.0),
            arm(&mut generator, 0.3),
            arm(&mut generator, 0.6),
        );
        let trial = |question: &Question, count: u32, sharpe: Sharpe| Trial {
            question: question.clone(),
            trials: trials(count),
            sharpe,
        };
        let read = [
            trial(&question, 20, weak),
            trial(&question, 10, strong),
            trial(&other, 20, elsewhere),
        ];
        assert_eq!(
            reading(&question, &read),
            DeflatedReading::Read(Deflated::read(strong, trials(10)).unwrap())
        );
        assert_eq!(
            reading(&Question::new("unread").unwrap(), &read),
            DeflatedReading::Unread
        );
        let deflated = reading(&question, &read);
        let encoded = serde_json::to_string(&deflated).unwrap();
        assert!(encoded.starts_with(r#"{"read":{"bar":"#), "{encoded}");
        assert_eq!(
            serde_json::from_str::<DeflatedReading>(&encoded).unwrap(),
            deflated
        );
        let predated: Sharpe = serde_json::from_str(
            r#"{"annualized":9.0,"mean_return":0.001,"sessions":60,"undefined":0}"#,
        )
        .unwrap();
        assert_eq!(
            reading(
                &question,
                &[trial(&question, 10, strong), trial(&question, 10, predated)]
            ),
            DeflatedReading::Refused {
                cause: DeflatedRefusal::MomentsPredated
            }
        );
        assert!(
            serde_json::from_str::<Deflated>(r#"{"bar":1.0,"trials":1,"confidence":0.5}"#).is_err()
        );
        assert!(
            serde_json::from_str::<Deflated>(r#"{"bar":1.0,"trials":2,"confidence":1.5}"#).is_err()
        );
    }

    /// A journaled experiment is a trial only when read for a declared question with a Sharpe beside the index, and
    /// then carries that question, its family's size and the result's Sharpe rather than the index's.
    #[test]
    fn test_a_trial_is_an_experiment_read_beside_the_index_in_a_declared_family() {
        use crate::common::laboratory::experiment::{
            Elapsed, Label, Machine, Metric, Outputs, Parameters, SourceDigest,
        };
        use crate::common::laboratory::sharpe::beside_index;
        use crate::common::laboratory::verdict::{Checks, NullReading};

        let question = Question::new("does the arm beat its baseline").unwrap();
        let mut generator = StdRng::seed_from_u64(11);
        let mut series = |scale: f64| {
            Series::new((0..252).map(|day| {
                (
                    session(day),
                    Some(scale * (standard_normal(&mut generator) + 0.1)),
                )
            }))
            .unwrap()
        };
        let (returns, index) = (series(0.01), series(0.02));
        let rate = Series::new((0..252).map(|day| (session(day), Some(0.0)))).unwrap();
        let beside = beside_index(&returns, &index, &rate).unwrap();
        let checks = Checks::new(252, 0, NullReading::Measured(Metric::new(0.1).unwrap())).unwrap();
        let ran = |family: Option<Family>, read: bool| {
            let outputs = match family {
                Some(family) => Outputs::default()
                    .checks(checks.clone().in_family(family))
                    .unwrap(),
                None => Outputs::default(),
            };
            let outputs = match read {
                true => outputs.index(IndexReading::Read(beside)).unwrap(),
                false => outputs,
            };
            ExperimentRan::new(
                Label::new("arm").unwrap(),
                Machine::new("laptop", "aarch64", "macos", NonZeroU32::new(8).unwrap()).unwrap(),
                Parameters::default(),
                Vec::new(),
                outputs,
                Elapsed::from_milliseconds(5),
                SourceDigest::new(&"0f".repeat(32)).unwrap(),
            )
        };
        let declared = Family::Declared {
            question: question.clone(),
            size: trials(7),
        };
        assert_ne!(beside.result(), beside.index());
        assert_eq!(
            Trial::of(&ran(Some(declared.clone()), true)),
            Some(Trial {
                question,
                trials: trials(7),
                sharpe: beside.result(),
            })
        );
        assert_eq!(Trial::of(&ran(Some(declared), false)), None);
        assert_eq!(Trial::of(&ran(Some(Family::Undeclared), true)), None);
        assert_eq!(Trial::of(&ran(None, true)), None);
    }
}
