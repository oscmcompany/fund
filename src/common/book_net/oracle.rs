//! The oracle for a field fitted through the solver: a synthetic panel whose names move with an index and, on a
//! declared subset, with a planted residual edge, read per session on the solved books' earnings gross of the risk
//! charge through the same fit, solve and book; it proves the fit's scale and side, not its couplings.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};

use chrono::{Days, NaiveDate, TimeDelta};
use rand::SeedableRng;
use rand::rngs::StdRng;

use super::{ActiveSet, BookNet, PricedRisk};
use crate::common::book::{Book, Cash};
use crate::common::cost::{BasisPoints, PerShare};
use crate::common::covariance::{Covariance, SQUARED_RETURN_SCALE};
use crate::common::energy::fixtures::band;
use crate::common::energy::{
    Couplings, Energy, Field, HorizonScale, RiskPrice, SharpeHundredths, Term,
};
use crate::common::laboratory::estimate::{Control, Estimate, Treatment, summarize};
use crate::common::laboratory::recovery::{Attempt, Direction, Recovery};
use crate::common::laboratory::residual::SimpleReturn;
use crate::common::laboratory::series::Series;
use crate::common::laboratory::synthetic::draw::standard_normal;
use crate::common::learning::boosting::Penalty;
use crate::common::learning::loss::Loss;
use crate::common::learning::matrix::{Cholesky, Matrix, Sample};
use crate::common::learning::ridge::{CoupledInstant, Ridge};
use crate::common::market::{Price, Shares, Symbol};
use crate::common::problem::{Objective, Problem, Venue, formulate};
use crate::common::risk::{Limits, NameLosses};
use crate::common::solver::{Solution, Solver};
use crate::common::strategy::{Holding, Target};
use crate::common::time::SessionDate;
use crate::common::time::calendar::SessionPhase;

const NAMES: usize = 8;
/// The names carrying the planted edge.
const PLANTED: usize = 4;
const INSTANTS: usize = 60;
const FIT_SESSIONS: usize = 16;
const READ_SESSIONS: usize = 16;
const STATED_SESSIONS: usize = 128;
const EQUITY_DOLLARS: i128 = 2_000_000;
const PRICE_TICKS: i64 = 10_000_000;
/// The index's and each name's own deviation over the horizon, and the planted edge per unit of the feature, in basis
/// points as the panel labels a move.
const INDEX_DEVIATION: f64 = 100.0;
const RESIDUAL_DEVIATION: f64 = 200.0;
const EDGE: f64 = 20.0;

/// One cross-section of the synthetic panel: the index's move, each name's feature and its realized move over the
/// horizon, the moves in basis points.
struct Section {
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

/// The move a fit learns: the raw move, or the move net of the index's, as the walk labels `net`.
#[derive(Clone, Copy)]
enum Label {
    Raw,
    Net,
}

fn symbol(index: usize) -> Symbol {
    Symbol::new(&format!("N{}", char::from(b'A' + index as u8))).unwrap()
}

/// Each name's place in a section, the inverse of `symbol`.
fn places() -> BTreeMap<Symbol, usize> {
    (0..NAMES).map(|place| (symbol(place), place)).collect()
}

/// A move in basis points as the fraction a fit and a book read.
fn fraction(basis_points: f64) -> f64 {
    SimpleReturn::from_basis_points(basis_points).unwrap().get()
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
                let shared = fraction(INDEX_DEVIATION).powi(2) * betas[row] * betas[column];
                let own = match row == column {
                    true => fraction(RESIDUAL_DEVIATION).powi(2),
                    false => 0.0,
                };
                ((shared + own) * SQUARED_RETURN_SCALE as f64).round() as i64
            })
        })
        .collect();
    Covariance::new((0..NAMES).map(symbol).collect(), entries).unwrap()
}

/// `sessions` of `INSTANTS` each: every name moves with the index at its beta plus its own residual; under a residual
/// planting the first `PLANTED` names, the only ones with a feature, also move by `edge` times it, and under an index
/// planting every name's feature is the index's move in its own deviations. Every draw depends only on `seed`, so
/// markets differing only in their planting are paired draw for draw.
fn panel(seed: u64, sessions: usize, planting: Planting) -> Vec<Vec<Section>> {
    let mut generator = StdRng::seed_from_u64(seed);
    let betas = betas();
    (0..sessions)
        .map(|_| {
            (0..INSTANTS)
                .map(|_| {
                    let index = INDEX_DEVIATION * standard_normal(&mut generator);
                    // Only the planted names carry the feature, so the subset is what it identifies.
                    let drawn: [f64; NAMES] = std::array::from_fn(|name| match name < PLANTED {
                        true => standard_normal(&mut generator),
                        false => 0.0,
                    });
                    let (features, edge) = match planting {
                        Planting::Residual { edge } => (drawn, edge),
                        Planting::Index => ([index / INDEX_DEVIATION; NAMES], 0.0),
                    };
                    let realized = std::array::from_fn(|name| {
                        let planted = match name < PLANTED {
                            true => edge * drawn[name],
                            false => 0.0,
                        };
                        betas[name] * index
                            + RESIDUAL_DEVIATION * standard_normal(&mut generator)
                            + planted
                    });
                    Section {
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
        Cash::from_units(EQUITY_DOLLARS * Cash::PER_DOLLAR),
    )
    .unwrap()
}

fn couplings(covariance: &Covariance) -> Couplings {
    Couplings::Priced {
        covariance: covariance.clone(),
        risk_price: risk_price(),
        horizon: HorizonScale::day(),
        net: band(1_000_000_000),
    }
}

fn price(_: &Symbol) -> Option<Price> {
    Some(Price::from_ticks(PRICE_TICKS).unwrap())
}

/// The energy of one section under `forecasts`, each a return over the horizon priced along its side with room for a
/// million shares and no transition cost.
fn energy(covariance: &Covariance, forecasts: &[f64; NAMES]) -> Energy {
    let mut terms = vec![Term::Couplings(couplings(covariance))];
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
    Energy::assemble(terms).unwrap()
}

/// The quadratic solve of `energy` from a flat book.
fn solved(energy: &Energy) -> (Problem, Solution) {
    let dollars = |count: i128| Cash::from_units(count * Cash::PER_DOLLAR);
    let limits = Limits::new(
        dollars(1_000_000_000),
        dollars(500_000_000),
        dollars(1_000_000_000),
        dollars(1_000_000_000),
        TimeDelta::minutes(15),
    )
    .unwrap();
    let book = Book::funded(dollars(EQUITY_DOLLARS));
    let problem = formulate(
        &limits,
        SessionPhase::Open {
            until_close: TimeDelta::hours(2),
        },
        book.value(price).unwrap(),
        &book,
        Ok(&NameLosses::default()),
        price,
        Objective::Joint(energy.clone()),
        &Venue::Unrestricted,
    )
    .unwrap();
    let solution = Solver::Quadratic.solve(&problem);
    (problem, solution)
}

fn forecasts(ridge: &Ridge, section: &Section) -> [f64; NAMES] {
    let matrix = Matrix::new(&section.features, NonZeroUsize::MIN).unwrap();
    let predicted = ridge.predict(&matrix).unwrap();
    std::array::from_fn(|name| predicted[name].get())
}

/// Each name's `moves` in basis points as the returns a fit and a book read, keyed by symbol.
fn returns(moves: [f64; NAMES]) -> BTreeMap<Symbol, SimpleReturn> {
    (0..NAMES)
        .map(symbol)
        .zip(moves.map(|basis_points| SimpleReturn::from_basis_points(basis_points).unwrap()))
        .collect()
}

fn labeled(section: &Section, label: Label) -> [f64; NAMES] {
    match label {
        Label::Raw => section.realized,
        Label::Net => section.realized.map(|realized| realized - section.index),
    }
}

/// The field fitted to `label` through the solver: the stacked fit first, then the coupled fit over the instants it
/// leaves free.
fn fitted(covariance: &Covariance, sessions: &[Vec<Section>], label: Label) -> Ridge {
    let sections: Vec<&Section> = sessions.iter().flatten().collect();
    let features: Vec<f64> = sections
        .iter()
        .flat_map(|section| section.features)
        .collect();
    let labels: Vec<f64> = sections
        .iter()
        .flat_map(|section| returns(labeled(section, label)).into_values())
        .map(SimpleReturn::get)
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
    let couplings = couplings(covariance);
    let risk = PricedRisk::of(&couplings).unwrap();
    let places = places();
    let coupled: Vec<CoupledInstant> = sections
        .iter()
        .filter_map(|section| {
            let (problem, solution) = solved(&energy(covariance, &forecasts(&stacked, section)));
            let active = ActiveSet::of(&problem, &solution);
            let free: Vec<f64> = active
                .free()
                .iter()
                .map(|name| section.features[places[name]])
                .collect();
            (!free.is_empty()).then(|| {
                risk.instant(
                    &active,
                    free,
                    NonZeroUsize::MIN,
                    &returns(labeled(section, label)),
                )
                .unwrap()
            })
        })
        .collect();
    Ridge::fit_coupled(&coupled, penalty).unwrap()
}

/// Each read session's net in basis points of equity, gross of the risk charge, from the book `field`'s forecasts
/// solve to at every instant.
fn net_per_session(
    covariance: &Covariance,
    field: impl Fn(&Section) -> [f64; NAMES],
    sessions: &[Vec<Section>],
) -> Series {
    let closes: BTreeMap<Symbol, Price> = (0..NAMES)
        .map(|name| (symbol(name), price(&symbol(name)).unwrap()))
        .collect();
    let flat = Target::new(BTreeMap::<Symbol, Holding>::new());
    let first = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
    Series::new(sessions.iter().enumerate().map(|(index, sections)| {
        let net: f64 = sections
            .iter()
            .map(|section| {
                let energy = energy(covariance, &field(section));
                let (_, solution) = solved(&energy);
                BookNet::of(
                    solution.target(),
                    &flat,
                    &closes,
                    &returns(section.realized),
                    &energy,
                    PricedRisk::of(energy.couplings()).unwrap(),
                )
                .unwrap()
                .net()
            })
            .sum();
        let session = SessionDate::from_date(first + Days::new(index as u64));
        (session, Some(10_000.0 * net / EQUITY_DOLLARS as f64))
    }))
    .unwrap()
}

/// The net per session in basis points a book under the planted field itself expects through the same solve, over
/// `STATED_SESSIONS`; each section's realized move is its planted mean, since the book reads only the features and
/// the noise is independent of them with mean zero, and each name's room lies on its side, so it is no analytic trace.
fn stated(covariance: &Covariance) -> Estimate {
    let expected: Vec<Vec<Section>> =
        panel(101, STATED_SESSIONS, Planting::Residual { edge: EDGE })
            .into_iter()
            .map(|sections| {
                sections
                    .into_iter()
                    .map(|section| Section {
                        index: 0.0,
                        features: section.features,
                        realized: section.features.map(|feature| EDGE * feature),
                    })
                    .collect()
            })
            .collect();
    let known = net_per_session(
        covariance,
        |section| section.features.map(|feature| fraction(EDGE) * feature),
        &expected,
    );
    Estimate::from_summary(summarize(&known)).unwrap()
}

/// An unconstrained planted book's expected net per session holding the planted names alone and every name: the ground
/// state is `couplings^-1 field / (2 x risk price)`, expecting `edge^2 x trace` of the set's inverse couplings over
/// twice the risk price per dollar; the sign-constrained book earns at most the second, the first only a reference.
fn traces(covariance: &Covariance) -> (f64, f64) {
    let couplings = couplings(covariance);
    let risk = PricedRisk::of(&couplings).unwrap();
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
        let per_instant = fraction(EDGE).powi(2) * trace / (2.0 * risk.per_dollar);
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
        net_per_session(&covariance, |section| forecasts(&ridge, section), &read)
    };
    let planted = read(7, Planting::Residual { edge: EDGE });
    let null = read(7, Planting::Residual { edge: 0.0 });
    let (stated, (planted_only, every_name)) = (stated(&covariance), traces(&covariance));
    let (mean, error) = (stated.mean(), stated.standard_error());
    assert!(
        planted_only - 3.0 * error <= mean && mean <= every_name + 3.0 * error,
        "{mean} ± {error} against {planted_only} to {every_name}"
    );
    let recovery = Recovery::new(
        BasisPoints::new(mean).unwrap(),
        Direction::Rises,
        Attempt::new(NonZeroU32::MIN),
        (PLANTED * INSTANTS * READ_SESSIONS) as u64,
        Treatment(&planted),
        Control(&null),
    )
    .unwrap();
    assert_eq!(recovery.admits(), Ok(()), "{recovery:?}");
    // Recovery takes the stated strength as exact, so its own error must be small beside the recovered one's.
    assert!(
        error < 0.1 * recovery.recovered().standard_error(),
        "{error} against {recovery:?}"
    );
}

/// A feature that foretells the index's move is learned by a fit to the raw move, at one index deviation per unit, and
/// not by a fit to the net move, whose coefficient is the noise of a fit with nothing to read; a book's earnings cannot
/// show this, since even a noise coefficient on a perfect foresight of the index bets on it profitably.
#[test]
fn test_a_field_fitted_to_the_net_move_does_not_read_the_index() {
    let covariance = covariance();
    let fit = panel(13, FIT_SESSIONS, Planting::Index);
    let coefficient = |label| fitted(&covariance, &fit, label).coefficients()[0];
    let (raw, net, deviation) = (
        coefficient(Label::Raw),
        coefficient(Label::Net),
        fraction(INDEX_DEVIATION),
    );
    assert!((raw - deviation).abs() < 0.1 * deviation, "{raw}");
    // The net fit's standard error is about 0.023 index deviations, so the band is about three of them.
    assert!(net.abs() < 0.07 * deviation, "{net}");
}
