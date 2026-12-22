//! The oracle for a field fitted through the solver: a synthetic panel whose names move with an index and, on a
//! declared subset, with a planted residual edge, read on net per session through the same fit, solve and book.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};

use chrono::{NaiveDate, TimeDelta};

use super::{ActiveSet, BookNet, PricedRisk};
use crate::common::book::{Book, Cash};
use crate::common::cost::{BasisPoints, PerShare};
use crate::common::covariance::Covariance;
use crate::common::energy::fixtures::band;
use crate::common::energy::{
    Couplings, Energy, Field, HorizonScale, RiskPrice, SharpeHundredths, Term,
};
use crate::common::laboratory::estimate::{Control, Treatment};
use crate::common::laboratory::recovery::{Attempt, Direction, Recovery};
use crate::common::laboratory::series::Series;
use crate::common::learning::boosting::Penalty;
use crate::common::learning::loss::Loss;
use crate::common::learning::matrix::{Cholesky, Matrix, Sample};
use crate::common::learning::ridge::{CoupledInstant, Ridge};
use crate::common::market::{Price, Shares, Symbol};
use crate::common::problem::{Objective, Venue, formulate};
use crate::common::risk::{Limits, NameLosses};
use crate::common::solver::Solver;
use crate::common::strategy::{Holding, Target};
use crate::common::time::SessionDate;
use crate::common::time::calendar::SessionPhase;

const DOLLAR: i128 = 1_000_000_000_000;
const NAMES: usize = 8;
/// The names carrying the planted edge.
const PLANTED: usize = 4;
const INSTANTS: usize = 60;
const FIT_SESSIONS: usize = 16;
const READ_SESSIONS: usize = 16;
const STATED_SESSIONS: usize = 512;
const EQUITY_DOLLARS: i128 = 2_000_000;
const PRICE_TICKS: i64 = 10_000_000;
/// The index's and each name's own deviation over the horizon, and the planted edge per unit of the feature.
const INDEX_DEVIATION: f64 = 0.01;
const RESIDUAL_DEVIATION: f64 = 0.02;
const EDGE: f64 = 0.002;

/// A deterministic stream of standard normal draws, splitmix64 under Box-Muller, so the oracle reads the same panel on
/// every run without a random number crate.
struct Draws(u64);

impl Draws {
    fn uniform(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^= mixed >> 31;
        ((mixed >> 11) as f64 + 0.5) / (1_u64 << 53) as f64
    }

    fn normal(&mut self) -> f64 {
        let (first, second) = (self.uniform(), self.uniform());
        (-2.0 * first.ln()).sqrt() * (std::f64::consts::TAU * second).cos()
    }
}

/// One instant of the synthetic panel: the index's move, each name's feature and its realized return over the horizon.
struct Instant {
    index: f64,
    features: [f64; NAMES],
    realized: [f64; NAMES],
}

/// What a panel's feature reads: a planted residual edge on the first `PLANTED` names, or the index's own move on
/// every name.
#[derive(Clone, Copy)]
enum Planting {
    Residual { edge: f64 },
    Index,
}

/// The move a fit learns: the raw return, or the return net of the index's, as the walk labels `net`.
#[derive(Clone, Copy)]
enum Label {
    Raw,
    Net,
}

fn symbol(index: usize) -> Symbol {
    Symbol::new(&format!("N{}", char::from(b'A' + index as u8))).unwrap()
}

/// Every name moves one for one with the index, so the net move, the raw less the index's, is each name's residual
/// and an index-tracking feature carries nothing about it under any weighting of the names.
fn betas() -> [f64; NAMES] {
    [1.0; NAMES]
}

/// The one-day covariance the names are drawn under, `index variance x beta beta' + residual variance`.
fn covariance() -> Covariance {
    let betas = betas();
    let entries = (0..NAMES)
        .flat_map(|row| {
            (0..NAMES).map(move |column| {
                let shared = INDEX_DEVIATION.powi(2) * betas[row] * betas[column];
                let own = if row == column {
                    RESIDUAL_DEVIATION.powi(2)
                } else {
                    0.0
                };
                ((shared + own) * 1e12).round() as i64
            })
        })
        .collect();
    Covariance::new((0..NAMES).map(symbol).collect(), entries).unwrap()
}

/// `sessions` of `INSTANTS` each: every name moves with the index at its beta plus its own residual; under a residual
/// planting the first `PLANTED` names, the only ones with a feature, also move by `edge` times it, and under an index
/// planting every name's feature is the index's move in its own deviations. Every draw depends only on `seed`, so
/// markets differing only in their planting are paired draw for draw.
fn panel(seed: u64, sessions: usize, planting: Planting) -> Vec<Vec<Instant>> {
    let mut draws = Draws(seed);
    let betas = betas();
    (0..sessions)
        .map(|_| {
            (0..INSTANTS)
                .map(|_| {
                    let index = INDEX_DEVIATION * draws.normal();
                    // Only the planted names carry the feature, so the subset is what it identifies.
                    let drawn: [f64; NAMES] = std::array::from_fn(|name| match name < PLANTED {
                        true => draws.normal(),
                        false => 0.0,
                    });
                    let (features, edge) = match planting {
                        Planting::Residual { edge } => (drawn, edge),
                        Planting::Index => ([index / INDEX_DEVIATION; NAMES], 0.0),
                    };
                    let realized = std::array::from_fn(|name| {
                        let planted = if name < PLANTED {
                            edge * drawn[name]
                        } else {
                            0.0
                        };
                        betas[name] * index + RESIDUAL_DEVIATION * draws.normal() + planted
                    });
                    Instant {
                        index,
                        features,
                        realized,
                    }
                })
                .collect()
        })
        .collect()
}

fn risk_price() -> RiskPrice {
    RiskPrice::derived(
        SharpeHundredths::new(50),
        Cash::from_units(EQUITY_DOLLARS * DOLLAR),
    )
    .unwrap()
}

fn price(_: &Symbol) -> Option<Price> {
    Some(Price::from_ticks(PRICE_TICKS).unwrap())
}

/// The quadratic solve of one instant under `forecasts`, each a return over the horizon priced along its side with room
/// for a million shares and no transition cost, from a flat book.
fn solved(
    covariance: &Covariance,
    forecasts: &[f64; NAMES],
) -> (
    crate::common::problem::Problem,
    crate::common::solver::Solution,
) {
    let mut terms = vec![Term::Couplings(Couplings::Priced {
        covariance: covariance.clone(),
        risk_price: risk_price(),
        horizon: HorizonScale::day(),
        net: band(1_000_000_000),
    })];
    for (index, forecast) in forecasts.iter().enumerate() {
        let shares = Shares::whole(1_000_000).unwrap();
        let wanted = match *forecast < 0.0 {
            true => Holding::short(shares).unwrap(),
            false => Holding::from(shares),
        };
        let value = (forecast.abs() * PRICE_TICKS as f64).round() as i64;
        terms.push(Term::Field {
            symbol: symbol(index),
            field: Field::Priced {
                wanted,
                value: PerShare::from_millionths(value).unwrap(),
                reduction: PerShare::ZERO,
            },
        });
        terms.push(Term::Transition {
            symbol: symbol(index),
            cost: PerShare::ZERO,
        });
    }
    let limits = Limits::new(
        Cash::from_units(1_000_000_000 * DOLLAR),
        Cash::from_units(500_000_000 * DOLLAR),
        Cash::from_units(1_000_000_000 * DOLLAR),
        Cash::from_units(1_000_000_000 * DOLLAR),
        TimeDelta::minutes(15),
    )
    .unwrap();
    let book = Book::funded(Cash::from_units(EQUITY_DOLLARS * DOLLAR));
    let problem = formulate(
        &limits,
        SessionPhase::Open {
            until_close: TimeDelta::hours(2),
        },
        book.value(price).unwrap(),
        &book,
        Ok(&NameLosses::default()),
        price,
        Objective::Joint(Energy::assemble(terms).unwrap()),
        &Venue::Unrestricted,
    )
    .unwrap();
    let solution = Solver::Quadratic.solve(&problem);
    (problem, solution)
}

fn forecasts(ridge: &Ridge, instant: &Instant) -> [f64; NAMES] {
    let matrix = Matrix::new(&instant.features, NonZeroUsize::MIN).unwrap();
    let predicted = ridge.predict(&matrix).unwrap();
    std::array::from_fn(|name| predicted[name].get())
}

fn realized(instant: &Instant) -> BTreeMap<Symbol, f64> {
    (0..NAMES).map(symbol).zip(instant.realized).collect()
}

fn labeled(instant: &Instant, label: Label) -> [f64; NAMES] {
    match label {
        Label::Raw => instant.realized,
        Label::Net => instant.realized.map(|realized| realized - instant.index),
    }
}

/// The field fitted to `label` through the solver: the stacked fit first, then the coupled fit over the instants it
/// leaves free.
fn fitted(covariance: &Covariance, sessions: &[Vec<Instant>], label: Label) -> Ridge {
    let instants: Vec<&Instant> = sessions.iter().flatten().collect();
    let features: Vec<f64> = instants
        .iter()
        .flat_map(|instant| instant.features)
        .collect();
    let labels: Vec<f64> = instants
        .iter()
        .flat_map(|instant| labeled(instant, label))
        .collect();
    let penalty = Penalty::new(1.0).unwrap();
    let stacked = Ridge::fit(
        &Sample::new(
            Matrix::new(&features, NonZeroUsize::MIN).unwrap(),
            &labels,
            Loss::SquaredError,
        )
        .unwrap(),
        penalty,
    )
    .unwrap();
    let risk = PricedRisk::of(covariance, risk_price(), HorizonScale::day());
    let coupled: Vec<CoupledInstant> = instants
        .iter()
        .filter_map(|instant| {
            let (problem, solution) = solved(covariance, &forecasts(&stacked, instant));
            let active = ActiveSet::of(&problem, &solution);
            let free: Vec<f64> = active
                .free()
                .iter()
                .map(|name| instant.features[usize::from(name.as_str().as_bytes()[1] - b'A')])
                .collect();
            (!free.is_empty()).then(|| {
                let labels = (0..NAMES)
                    .map(symbol)
                    .zip(labeled(instant, label))
                    .collect();
                risk.instant(&active, free, NonZeroUsize::MIN, &labels)
                    .unwrap()
            })
        })
        .collect();
    Ridge::fit_coupled(&coupled, NonZeroUsize::MIN, penalty).unwrap()
}

/// Each read session's net in basis points of equity, from the book `field`'s forecasts solve to at every instant.
fn net_per_session(
    covariance: &Covariance,
    field: impl Fn(&Instant) -> [f64; NAMES],
    sessions: &[Vec<Instant>],
) -> Series {
    let risk = PricedRisk::of(covariance, risk_price(), HorizonScale::day());
    let closes: BTreeMap<Symbol, Price> = (0..NAMES)
        .map(|name| (symbol(name), price(&symbol(name)).unwrap()))
        .collect();
    let transitions: BTreeMap<Symbol, PerShare> = (0..NAMES)
        .map(|name| (symbol(name), PerShare::ZERO))
        .collect();
    let flat = Target::new(BTreeMap::<Symbol, Holding>::new());
    let first = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    Series::new(sessions.iter().enumerate().map(|(index, instants)| {
        let net: f64 = instants
            .iter()
            .map(|instant| {
                let (_, solution) = solved(covariance, &field(instant));
                BookNet::of(
                    solution.target(),
                    &flat,
                    &closes,
                    &realized(instant),
                    &transitions,
                    risk,
                )
                .unwrap()
                .net()
            })
            .sum();
        let session = SessionDate::from_date(first + chrono::Days::new(index as u64));
        (session, Some(10_000.0 * net / EQUITY_DOLLARS as f64))
    }))
    .unwrap()
}

/// The net per session in basis points a book under the planted field itself earns through the same solve, its mean
/// and standard error over `STATED_SESSIONS`; each name's room lies on its forecast's side, so it is no analytic trace.
fn stated(covariance: &Covariance) -> (f64, f64) {
    let planted = panel(101, STATED_SESSIONS, Planting::Residual { edge: EDGE });
    let known = net_per_session(
        covariance,
        |instant| instant.features.map(|feature| EDGE * feature),
        &planted,
    );
    let readings: Vec<f64> = known.readings().values().flatten().copied().collect();
    let count = readings.len() as f64;
    let mean = readings.iter().sum::<f64>() / count;
    let variance = readings
        .iter()
        .map(|reading| (reading - mean).powi(2))
        .sum::<f64>()
        / (count - 1.0);
    (mean, (variance / count).sqrt())
}

/// An unconstrained planted book's expected net per session holding the planted names alone and every name: the ground
/// state is `couplings^-1 field / (2 x risk price)`, expecting `edge^2 x trace` of the set's inverse couplings over
/// twice the risk price per dollar; the sign-constrained book earns at most the second, the first only a reference.
fn traces(covariance: &Covariance) -> (f64, f64) {
    let risk = PricedRisk::of(covariance, risk_price(), HorizonScale::day());
    let expected = |names: usize| {
        let symbols: Vec<Symbol> = (0..names).map(symbol).collect();
        let factored = Cholesky::of(
            risk.couplings(&symbols.iter().collect::<Vec<_>>()).unwrap(),
            names,
        )
        .unwrap();
        let trace: f64 = (0..PLANTED)
            .map(|name| {
                let mut unit = vec![0.0; names];
                unit[name] = 1.0;
                factored.solve(unit)[name]
            })
            .sum();
        let per_instant = EDGE.powi(2) * trace / (2.0 * risk.per_dollar);
        10_000.0 * INSTANTS as f64 * per_instant / EQUITY_DOLLARS as f64
    };
    (expected(PLANTED), expected(NAMES))
}

/// A field fitted to the net move through the solver on a panel planting a residual edge recovers that edge's net per
/// session at its stated strength against the same draws with nothing planted.
#[test]
fn test_a_field_fitted_through_the_solver_recovers_a_planted_residual_edge() {
    let covariance = covariance();
    let read = |seed: u64, planting: Planting| {
        let fit = panel(seed, FIT_SESSIONS, planting);
        let read = panel(seed + 1, READ_SESSIONS, planting);
        let ridge = fitted(&covariance, &fit, Label::Net);
        net_per_session(&covariance, |instant| forecasts(&ridge, instant), &read)
    };
    let planted = read(7, Planting::Residual { edge: EDGE });
    let null = read(7, Planting::Residual { edge: 0.0 });
    let ((stated, error), (planted_only, every_name)) = (stated(&covariance), traces(&covariance));
    assert!(
        planted_only - 3.0 * error <= stated && stated <= every_name + 3.0 * error,
        "{stated} ± {error} against {planted_only} to {every_name}"
    );
    let recovery = Recovery::new(
        BasisPoints::new(stated).unwrap(),
        Direction::Rises,
        Attempt::new(NonZeroU32::MIN),
        (PLANTED * INSTANTS * READ_SESSIONS) as u64,
        Treatment(&planted),
        Control(&null),
    )
    .unwrap();
    assert_eq!(recovery.admits(), Ok(()), "{recovery:?}");
}

/// A feature that foretells the index's move is learned by a fit to the raw move, at one index deviation per unit, and
/// not by a fit to the net move, whose coefficient is the noise of a fit with nothing to read; a book's earnings cannot
/// show this, since even a noise coefficient on a perfect foresight of the index bets on it profitably.
#[test]
fn test_a_field_fitted_to_the_net_move_does_not_read_the_index() {
    let covariance = covariance();
    let fit = panel(13, FIT_SESSIONS, Planting::Index);
    let coefficient = |label| fitted(&covariance, &fit, label).coefficients()[0];
    let (raw, net) = (coefficient(Label::Raw), coefficient(Label::Net));
    assert!(
        (raw - INDEX_DEVIATION).abs() < 0.1 * INDEX_DEVIATION,
        "{raw}"
    );
    // The net fit reads 0.05 deviations of noise on this panel, so 0.15 leaves room and stays far below the raw read.
    assert!(net.abs() < 0.15 * INDEX_DEVIATION, "{net}");
}
