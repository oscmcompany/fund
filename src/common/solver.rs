//! The ways a problem becomes a target: a closed set, each journaled by name beside the decision it made, all reading
//! the problem's constraints through the same cuts, so a hard cut is written once whichever solver runs.

use std::collections::{BTreeMap, BTreeSet};

use crate::common::book::{Cash, Position};
use crate::common::constraint::Constraints;
use crate::common::covariance::Covariance;
use crate::common::energy::{Couplings, Energy, Temperature};
use crate::common::guard::Shortability;
use crate::common::market::{Price, SHARE_SCALE, Symbol};
use crate::common::problem::{Problem, Trading};
use crate::common::risk::{Cut, Risk, SCALE_GRID};
use crate::common::strategy::{Holding, Target, capped_to};

/// The proximal-gradient steps a priced solve takes, fixed so a replay takes the same ones.
const ITERATIONS: u32 = 256;

/// One way to solve a problem.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Solver {
    /// Each name cut to the room its hard cuts leave, then the whole target scaled down to the net and gross limits.
    Clip,
    /// The book of least energy within each name's room, its couplings relaxed by fixed proximal-gradient steps in
    /// integer worth, then cut as `Clip` cuts.
    Quadratic,
}

/// A solver's target, with every cut that lowered it from the objective in the order they applied, and the risk it was
/// held to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Solution {
    target: Target,
    cuts: Vec<Cut>,
    risk: Risk,
}

impl Solution {
    fn new(target: Target, cuts: Vec<Cut>, risk: Risk) -> Self {
        Self { target, cuts, risk }
    }

    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn cuts(&self) -> &[Cut] {
        &self.cuts
    }
}

impl Solver {
    pub fn solve(self, problem: &Problem) -> Solution {
        match self {
            Self::Clip => clip(problem),
            Self::Quadratic => quadratic(problem),
        }
    }
}

/// Where one name may be after its per-name cuts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Room {
    /// Where the book holds it, as it cannot trade.
    Held(Position),
    /// Anywhere from flat to this holding, on its side.
    UpTo(Holding),
}

/// The holding `position` is, a fractional short truncated toward flat, which no broker lends anyway.
fn holding(position: Position) -> Holding {
    Holding::try_from(position).unwrap_or_else(|_| Holding::truncated(position))
}

fn flat_holding() -> Holding {
    Holding::Long(Default::default())
}

/// Each wanted or held name's room after the per-name cuts in the order they apply, each that lowers a wanted holding
/// journaled; a held name no one wants has room only for flat, and an excluded name none.
fn rooms(
    problem: &Problem,
    constraints: &Constraints,
    wanted: &Target,
    cuts: &mut Vec<Cut>,
) -> BTreeMap<Symbol, Room> {
    let symbols: BTreeSet<&Symbol> = wanted.holdings().keys().chain(problem.holdings()).collect();
    let mut rooms = BTreeMap::new();
    for symbol in symbols {
        let want = wanted
            .holdings()
            .get(symbol)
            .copied()
            .unwrap_or_else(flat_holding);
        let borrow = match problem.trading(symbol) {
            Trading::Untraded(cause) => {
                let held = problem.held(symbol);
                if held != want.position() {
                    cuts.push(Cut::Untraded {
                        symbol: symbol.clone(),
                        wanted: want,
                        held,
                        cause,
                    });
                }
                rooms.insert(symbol.clone(), Room::Held(held));
                continue;
            }
            Trading::Traded { borrow, .. } => borrow,
        };
        if constraints.excludes(symbol) {
            if want.shares().is_zero() {
                continue;
            }
            cuts.push(match problem.barred(symbol) {
                Some(loss) => Cut::PerNameLoss {
                    symbol: symbol.clone(),
                    wanted: want,
                    loss,
                },
                None => Cut::Unpriced {
                    symbol: symbol.clone(),
                    wanted: want,
                },
            });
            continue;
        }
        let Some(price) = problem.price(symbol) else {
            cuts.push(Cut::Unpriced {
                symbol: symbol.clone(),
                wanted: want,
            });
            continue;
        };
        let mut kept = want;
        match (want, borrow) {
            (
                Holding::Short(_),
                None | Some(Shortability::HardToBorrow | Shortability::Unshortable),
            ) => {
                let shorted = problem.held(symbol).units().min(0).unsigned_abs();
                kept = want.capped(shorted);
                if kept != want {
                    cuts.push(Cut::Unborrowable {
                        symbol: symbol.clone(),
                        wanted: want,
                        kept,
                        borrow,
                    });
                }
            }
            (Holding::Short(_), Some(Shortability::EasyToBorrow)) | (Holding::Long(_), _) => {}
        }
        let capped = kept.capped(constraints.most(price).unwrap_or(u128::MAX));
        if capped != kept {
            cuts.push(Cut::PerName {
                symbol: symbol.clone(),
                wanted: kept,
                kept: capped,
            });
        }
        rooms.insert(symbol.clone(), Room::UpTo(capped));
    }
    rooms
}

/// A holding chosen for one name, and whether a later cut may move it.
#[derive(Debug, Clone, Copy)]
struct Chosen {
    holding: Holding,
    movable: bool,
}

/// The solution when risk allows nothing: every name flat but those that cannot trade, held, and a whole-shares name's
/// trade cut to whole shares.
fn flat(problem: &Problem, risk: Risk, cause: Cut) -> Solution {
    let wanted = problem.objective().wanted();
    let mut cuts = vec![cause];
    let mut chosen = problem
        .holdings()
        .map(|symbol| {
            let chosen = match problem.trading(symbol) {
                Trading::Untraded(cause) => {
                    let held = problem.held(symbol);
                    let want = wanted
                        .holdings()
                        .get(symbol)
                        .copied()
                        .unwrap_or_else(flat_holding);
                    cuts.push(Cut::Untraded {
                        symbol: symbol.clone(),
                        wanted: want,
                        held,
                        cause,
                    });
                    chosen_at(Room::Held(held))
                }
                Trading::Traded { .. } => chosen_at(Room::UpTo(flat_holding())),
            };
            (symbol.clone(), chosen)
        })
        .collect::<BTreeMap<_, _>>();
    whole_shares(problem, &mut chosen, &mut cuts);
    Solution::new(target_of(chosen), cuts, risk)
}

fn clip(problem: &Problem) -> Solution {
    let risk = problem.risk();
    if let Risk::Flat(cause) = risk {
        return flat(problem, risk, Cut::from(cause));
    }
    let constraints = problem.constraints();
    let mut cuts = Vec::new();
    let chosen = rooms(
        problem,
        &constraints,
        &problem.objective().wanted(),
        &mut cuts,
    )
    .into_iter()
    .map(|(symbol, room)| (symbol, chosen_at(room)))
    .collect();
    finish(problem, &constraints, chosen, cuts, risk)
}

fn chosen_at(room: Room) -> Chosen {
    match room {
        Room::Held(position) => Chosen {
            holding: holding(position),
            movable: false,
        },
        Room::UpTo(most) => Chosen {
            holding: most,
            movable: true,
        },
    }
}

fn quadratic(problem: &Problem) -> Solution {
    let risk = problem.risk();
    if let Risk::Flat(cause) = risk {
        return flat(problem, risk, Cut::from(cause));
    }
    let constraints = problem.constraints();
    let energy = problem.objective().energy();
    let mut cuts = Vec::new();
    let rooms = rooms(problem, &constraints, &energy.wanted(), &mut cuts);
    // With no couplings each name's energy is its own: at its room's end when the field clears what adding to the book
    // costs, else where the book holds it within the room.
    let mut chosen: BTreeMap<Symbol, Chosen> = rooms
        .iter()
        .map(|(symbol, room)| {
            let chosen = match room {
                Room::Held(_) => chosen_at(*room),
                Room::UpTo(most) => {
                    let clears = energy
                        .fields()
                        .get(symbol)
                        .is_none_or(|field| field.value() >= energy.transition(symbol));
                    let holding = match clears {
                        true => *most,
                        false => capped_to(problem.held(symbol), *most),
                    };
                    Chosen {
                        holding,
                        movable: true,
                    }
                }
            };
            (symbol.clone(), chosen)
        })
        .collect();
    match energy.couplings() {
        Couplings::Declared => {}
        Couplings::Priced {
            covariance,
            temperature,
            ..
        } => {
            let coupled = Coupled {
                problem,
                energy: &energy,
                covariance,
                temperature: *temperature,
            };
            coupled.relax(&rooms, &mut chosen, &mut cuts);
        }
    }
    finish(problem, &constraints, chosen, cuts, risk)
}

/// The worth of `holding` at `price` in millionths of a dollar, signed by its side.
fn worth(holding: Holding, price: Price) -> i128 {
    i128::from(price.ticks()) * holding.position().units() / i128::from(SHARE_SCALE)
}

/// One coupled name's terms, each in millionths of a dollar of worth along its side.
struct Variable {
    symbol: Symbol,
    row: usize,
    price: Price,
    side: i128,
    most: Holding,
    start: Holding,
    /// Worth at the room's end, and at the book's holding on the same side within it.
    extreme: i128,
    booked: i128,
    /// The field's pull and the transition's threshold per step.
    field: i128,
    threshold: i128,
}

/// What a priced solve relaxes over.
struct Coupled<'a> {
    problem: &'a Problem,
    energy: &'a Energy,
    covariance: &'a Covariance,
    temperature: Temperature,
}

impl Coupled<'_> {
    /// Lowers each movable name by its priced risk: proximal-gradient steps on worth along each name's side, the step
    /// the inverse of a Gershgorin bound on the couplings, the transition's kink taken exactly by its proximal map and
    /// the room by clamping; each name moved is journaled as coupled.
    fn relax(
        &self,
        rooms: &BTreeMap<Symbol, Room>,
        chosen: &mut BTreeMap<Symbol, Chosen>,
        cuts: &mut Vec<Cut>,
    ) {
        let fixed: Vec<(usize, i128)> = chosen
            .iter()
            .filter(|(_, chosen)| !chosen.movable)
            .filter_map(|(symbol, chosen)| {
                Some((
                    self.covariance.index(symbol)?,
                    worth(chosen.holding, self.problem.price(symbol)?),
                ))
            })
            .collect();
        let mut variables: Vec<Variable> = rooms
            .iter()
            .filter_map(|(symbol, room)| match room {
                Room::UpTo(most) => self.variable(symbol, *most, chosen[symbol].holding),
                Room::Held(_) => None,
            })
            .collect();
        let bound = variables
            .iter()
            .map(|variable| {
                variables
                    .iter()
                    .map(|other| other.row)
                    .chain(fixed.iter().map(|(row, _)| *row))
                    .map(|column| i128::from(self.covariance.entry(variable.row, column)).abs())
                    .sum::<i128>()
            })
            .max()
            .unwrap_or(0);
        if bound == 0 {
            return;
        }
        let numerator = i128::try_from(self.temperature.numerator())
            .expect("a derived temperature's numerator fits i128");
        let denominator = i128::try_from(self.temperature.denominator())
            .expect("a derived temperature's denominator fits i128");
        // A step of 1 / L, L = 2 x temperature x bound / 1e12 per millionth of a dollar, moves a field of `a` per share
        // at `p` by `a x 1e12 x denominator / (2 x numerator x bound x p)`, floored once so a field below its threshold
        // stays at or below it; saturating pins an absurd one at its end.
        let step = |per_share: i128, price: Price| -> i128 {
            per_share
                .saturating_mul(1_000_000_000_000)
                .saturating_mul(denominator)
                / numerator
                    .saturating_mul(2)
                    .saturating_mul(bound)
                    .saturating_mul(i128::from(price.ticks()))
        };
        for variable in &mut variables {
            variable.field = step(variable.field, variable.price);
            variable.threshold = step(variable.threshold, variable.price);
        }
        let mut along: Vec<i128> = variables
            .iter()
            .map(|variable| worth(variable.start, variable.price).abs())
            .collect();
        for _ in 0..ITERATIONS {
            let signed: Vec<(usize, i128)> = variables
                .iter()
                .zip(&along)
                .map(|(variable, along)| (variable.row, variable.side * along))
                .chain(fixed.iter().copied())
                .collect();
            along = variables
                .iter()
                .zip(&along)
                .map(|(variable, along)| {
                    let coupled = signed
                        .iter()
                        .map(|(column, worth)| {
                            i128::from(self.covariance.entry(variable.row, *column))
                                .saturating_mul(*worth)
                        })
                        .fold(0_i128, i128::saturating_add);
                    let stepped = along
                        .saturating_add(variable.field)
                        .saturating_sub(variable.side.saturating_mul(coupled) / bound);
                    let proximal = match (
                        stepped > variable.booked.saturating_add(variable.threshold),
                        stepped > variable.booked,
                    ) {
                        (true, true | false) => stepped - variable.threshold,
                        (false, true) => variable.booked,
                        (false, false) => stepped,
                    };
                    proximal.clamp(0, variable.extreme)
                })
                .collect();
        }
        for (variable, along) in variables.iter().zip(along) {
            let kept = match (along == variable.extreme, along == variable.booked) {
                (true, true | false) => variable.most,
                (false, true) => capped_to(self.problem.held(&variable.symbol), variable.most),
                (false, false) => {
                    let units = along.saturating_mul(i128::from(SHARE_SCALE))
                        / i128::from(variable.price.ticks());
                    variable.most.capped(u128::try_from(units).unwrap_or(0))
                }
            };
            if kept != variable.start {
                cuts.push(Cut::Coupled {
                    symbol: variable.symbol.clone(),
                    wanted: variable.start,
                    kept,
                });
            }
            chosen.insert(
                variable.symbol.clone(),
                Chosen {
                    holding: kept,
                    movable: true,
                },
            );
        }
    }

    /// `symbol`'s terms, its room ending at `most` and starting at `start`; none without a price, a field or a row.
    fn variable(&self, symbol: &Symbol, most: Holding, start: Holding) -> Option<Variable> {
        let price = self.problem.price(symbol)?;
        let field = self.energy.fields().get(symbol)?;
        let side = match most.position().units() < 0 {
            true => -1,
            false => 1,
        };
        Some(Variable {
            symbol: symbol.clone(),
            row: self.covariance.index(symbol)?,
            price,
            side,
            most,
            start,
            extreme: worth(most, price).abs(),
            booked: worth(capped_to(self.problem.held(symbol), most), price).abs(),
            field: field.value().millionths().into(),
            threshold: self.energy.transition(symbol).millionths().into(),
        })
    }
}

/// Scales the movable holdings on `side` of `chosen` by `budget` over their worth, on the grid that keeps a scaled
/// target inside its limit.
fn scale_movable(
    chosen: &mut BTreeMap<Symbol, Chosen>,
    problem: &Problem,
    budget: u128,
    on_side: impl Fn(Holding) -> bool,
) {
    let movable: u128 = chosen
        .iter()
        .filter(|(_, chosen)| chosen.movable && on_side(chosen.holding))
        .map(|(symbol, chosen)| dollar_worth(problem, symbol, chosen.holding))
        .sum();
    if movable == 0 {
        return;
    }
    let scale = budget
        .min(movable)
        .checked_mul(SCALE_GRID)
        .expect("a limit within MAXIMUM_LIMIT fits u128 on the grid")
        / movable;
    for chosen in chosen.values_mut() {
        if chosen.movable && on_side(chosen.holding) {
            let scaled = u128::from(chosen.holding.shares().units()) * scale / SCALE_GRID;
            chosen.holding = chosen.holding.capped(scaled);
        }
    }
}

/// `holding`'s worth in `DollarVolume` units at `symbol`'s price, as the gross limit counts it.
fn dollar_worth(problem: &Problem, symbol: &Symbol, holding: Holding) -> u128 {
    let ticks = problem
        .price(symbol)
        .map_or(0, |price| u128::from(price.ticks_unsigned()));
    ticks * u128::from(holding.shares().units())
}

/// The book-wide cuts every solver applies last, in order: the net band, the gross limit, then each whole-shares name's
/// trade cut toward flat, which can widen the net past its band by under a share of each whole-shares name that lags.
fn finish(
    problem: &Problem,
    constraints: &Constraints,
    mut chosen: BTreeMap<Symbol, Chosen>,
    mut cuts: Vec<Cut>,
    risk: Risk,
) -> Solution {
    let is_short = |holding: Holding| holding.position().units() < 0;
    if let Some(band) = constraints.net() {
        let (long, short) =
            chosen
                .iter()
                .fold((0_u128, 0_u128), |(long, short), (symbol, chosen)| {
                    let worth = dollar_worth(problem, symbol, chosen.holding);
                    match is_short(chosen.holding) {
                        true => (long, short + worth),
                        false => (long + worth, short),
                    }
                });
        if long.abs_diff(short) > band {
            let shorts_lead = short > long;
            let (other, fixed): (u128, u128) =
                chosen
                    .iter()
                    .fold((0, 0), |(other, fixed), (symbol, chosen)| {
                        let worth = dollar_worth(problem, symbol, chosen.holding);
                        match (is_short(chosen.holding) == shorts_lead, chosen.movable) {
                            (false, true | false) => (other + worth, fixed),
                            (true, false) => (other, fixed + worth),
                            (true, true) => (other, fixed),
                        }
                    });
            let net = i128::try_from(long).expect("a worth fits i128")
                - i128::try_from(short).expect("a worth fits i128");
            cuts.push(Cut::Net {
                wanted: Cash::from_units(net),
            });
            let budget = (band + other).saturating_sub(fixed);
            scale_movable(&mut chosen, problem, budget, |holding| {
                is_short(holding) == shorts_lead
            });
        }
    }
    if let Some(gross) = constraints.gross() {
        let worth: u128 = chosen
            .iter()
            .map(|(symbol, chosen)| dollar_worth(problem, symbol, chosen.holding))
            .sum();
        if worth > gross {
            let fixed: u128 = chosen
                .iter()
                .filter(|(_, chosen)| !chosen.movable)
                .map(|(symbol, chosen)| dollar_worth(problem, symbol, chosen.holding))
                .sum();
            cuts.push(Cut::Gross {
                wanted: Cash::from_units(
                    i128::try_from(worth).expect("a target's worth fits i128"),
                ),
            });
            scale_movable(&mut chosen, problem, gross.saturating_sub(fixed), |_| true);
        }
    }
    whole_shares(problem, &mut chosen, &mut cuts);
    Solution::new(target_of(chosen), cuts, risk)
}

/// Each movable whole-shares name's trade cut toward flat to whole shares, each cut journaled.
fn whole_shares(problem: &Problem, chosen: &mut BTreeMap<Symbol, Chosen>, cuts: &mut Vec<Cut>) {
    for (symbol, chosen) in chosen {
        match (problem.trading(symbol), chosen.movable) {
            (Trading::Traded { whole: true, .. }, true) => {
                let kept = whole_trade(problem.held(symbol), chosen.holding);
                if kept != chosen.holding {
                    cuts.push(Cut::WholeShares {
                        symbol: symbol.clone(),
                        wanted: chosen.holding,
                        kept,
                    });
                    chosen.holding = kept;
                }
            }
            (Trading::Traded { whole: true, .. }, false)
            | (Trading::Traded { whole: false, .. } | Trading::Untraded(_), true | false) => {}
        }
    }
}

fn target_of(chosen: BTreeMap<Symbol, Chosen>) -> Target {
    Target::new(
        chosen
            .into_iter()
            .map(|(symbol, chosen)| (symbol, chosen.holding))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// The holding nearest `wanted` toward flat whose trade from `held` is whole shares, so exposure never rises past what
/// was wanted; when none lies between flat and `wanted`, the one nearest flat on `held`'s side.
fn whole_trade(held: Position, wanted: Holding) -> Holding {
    let scale = i128::from(SHARE_SCALE);
    let (held, target) = (held.units(), wanted.position().units());
    let offset = held.rem_euclid(scale);
    let nearest = match target >= 0 {
        true => target - (target - offset).rem_euclid(scale),
        false => target + (offset - target).rem_euclid(scale),
    };
    let toward_flat = match target >= 0 {
        true => nearest >= 0,
        false => nearest <= 0,
    };
    match toward_flat
        .then(|| Holding::try_from(Position::from_units(nearest)).ok())
        .flatten()
    {
        Some(holding) => holding,
        None => self::holding(Position::from_units(held % scale)),
    }
}

#[cfg(test)]
mod tests {
    use strum::IntoEnumIterator;

    use super::*;

    use std::collections::BTreeMap;

    use chrono::TimeDelta;
    use proptest::prelude::*;

    use crate::common::book::Book;
    use crate::common::cost::PerShare;
    use crate::common::energy::fixtures::field;
    use crate::common::energy::{Couplings, Energy, Temperature, Term};
    use crate::common::fold::halt::HaltSignal;
    use crate::common::guard::{Tradability, TradabilityRead};
    use crate::common::market::Shares;
    use crate::common::problem::{Objective, Untraded, Venue, formulate};
    use crate::common::risk::{DollarLimit, Limits, NameLosses};
    use crate::common::time::calendar::SessionPhase;

    const DOLLAR: i128 = 1_000_000_000_000;
    const NAMES: [&str; 4] = ["AAA", "BBB", "CCC", "DDD"];

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn whole(count: u64) -> Holding {
        Holding::from(Shares::whole(count).unwrap())
    }

    fn limits(gross: i128, per_name: i128) -> Limits {
        Limits::new(
            Cash::from_units(gross * DOLLAR),
            Cash::from_units(per_name * DOLLAR),
            Cash::from_units(1_000_000 * DOLLAR),
            Cash::from_units(1_000_000 * DOLLAR),
            TimeDelta::minutes(15),
        )
        .unwrap()
    }

    fn open() -> SessionPhase {
        SessionPhase::Open {
            until_close: TimeDelta::hours(2),
        }
    }

    /// Every name at $10.
    fn ten_dollars(_: &Symbol) -> Option<Price> {
        Some(Price::from_ticks(10_000_000).unwrap())
    }

    fn problem(
        limits: &Limits,
        phase: SessionPhase,
        book: &Book,
        objective: impl Into<Objective>,
        venue: &Venue<'_>,
    ) -> Problem {
        let opening = book.value(ten_dollars).unwrap();
        formulate(
            limits,
            phase,
            opening,
            book,
            Ok(&NameLosses::default()),
            ten_dollars,
            objective,
            venue,
        )
        .unwrap()
    }

    fn energy(fields: &[(&str, Holding, i64, i64)], couplings: Couplings) -> Energy {
        let mut terms = vec![Term::Couplings(couplings)];
        for (raw, wanted, value, cost) in fields {
            terms.push(Term::Field {
                symbol: symbol(raw),
                field: field(*wanted, *value),
            });
            terms.push(Term::Transition {
                symbol: symbol(raw),
                cost: PerShare::from_millionths(*cost).unwrap(),
            });
        }
        Energy::assemble(terms).unwrap()
    }

    /// Each name's return deviating 5% over the horizon, `correlation` hundredths alike with every other.
    fn covariance(correlation: i64) -> Covariance {
        let variance = 2_500_000_000_i64;
        let entries = (0..NAMES.len())
            .flat_map(|row| {
                (0..NAMES.len()).map(move |column| match row == column {
                    true => variance,
                    false => variance / 100 * correlation,
                })
            })
            .collect();
        Covariance::new(NAMES.iter().map(|raw| symbol(raw)).collect(), entries).unwrap()
    }

    /// Priced at an index Sharpe of 0.5 on $20,000, under a net band of `net` dollars.
    fn priced(correlation: i64, net: i128) -> Couplings {
        Couplings::Priced {
            covariance: covariance(correlation),
            temperature: Temperature::derived(50, Cash::from_units(20_000 * DOLLAR)).unwrap(),
            net: DollarLimit::new(Cash::from_units(net * DOLLAR)).unwrap(),
        }
    }

    fn funded() -> Book {
        Book::funded(Cash::from_units(20_000 * DOLLAR))
    }

    /// A field clears its transition and its name is held at its room's end; one that does not stays where the book is,
    /// so a leg that cannot clear is never taken.
    #[test]
    fn test_a_field_moves_a_name_only_when_it_clears_the_transition() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("BBB"), Position::from_units(20_000_000))],
        );
        let energy = energy(
            &[
                ("AAA", whole(100), 10_000, 4_000),
                ("BBB", whole(100), 3_999, 4_000),
                ("CCC", whole(100), 3_999, 4_000),
            ],
            Couplings::Declared,
        );
        let solution = Solver::Quadratic.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(
            solution.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), whole(100)),
                (symbol("BBB"), whole(20)),
            ]))
        );
        assert!(solution.cuts().is_empty());
    }

    /// Two longs whose returns move together carry more risk than one long hedged by a short, so the priced solve
    /// lowers the pair of longs further, and journals each lowered name as coupled.
    #[test]
    fn test_priced_couplings_lower_a_correlated_pair_more_than_a_hedged_one() {
        let held = |couplings, second: Holding| {
            let energy = energy(
                &[("AAA", whole(100), 10_000, 0), ("BBB", second, 10_000, 0)],
                couplings,
            );
            Solver::Quadratic.solve(&problem(
                &limits(100_000, 50_000),
                open(),
                &funded(),
                Objective::Joint(energy),
                &Venue::Unrestricted,
            ))
        };
        let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
        let alike = held(priced(90, 100_000), whole(100));
        let hedged = held(priced(90, 100_000), short);
        let units = |solution: &Solution, raw: &str| {
            solution.target().holdings()[&symbol(raw)].shares().units()
        };
        assert!(units(&alike, "AAA") < 100_000_000, "{alike:?}");
        assert!(
            units(&hedged, "AAA") > units(&alike, "AAA"),
            "{alike:?} {hedged:?}"
        );
        assert!(
            alike
                .cuts()
                .iter()
                .all(|cut| matches!(cut, Cut::Coupled { .. }))
        );
        assert_eq!(alike.cuts().len(), 2);
        let declared = held(Couplings::Declared, whole(100));
        assert_eq!(units(&declared, "AAA"), 100_000_000);
    }

    /// A name the session cannot trade is held where the book holds it, a short is held to the book's when its borrow
    /// is not easy, and a whole-shares name's trade is cut to whole shares, each journaled.
    #[test]
    fn test_tradability_borrow_and_halts_are_hard_cuts() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [
                (symbol("AAA"), Position::from_units(5_000_000)),
                (symbol("BBB"), Position::from_units(-2_000_000)),
            ],
        );
        let short = |count| Holding::short(Shares::whole(count).unwrap()).unwrap();
        let energy = energy(
            &[
                ("AAA", whole(100), 10_000, 0),
                ("BBB", short(10), 10_000, 0),
                (
                    "CCC",
                    Holding::from(Shares::from_units(7_500_000)),
                    10_000,
                    0,
                ),
                ("DDD", whole(1), 10_000, 0),
            ],
            Couplings::Declared,
        );
        let read = TradabilityRead::new(
            BTreeMap::from([
                (symbol("AAA"), Tradability::Fractionable),
                (symbol("BBB"), Tradability::Fractionable),
                (symbol("CCC"), Tradability::WholeSharesOnly),
            ]),
            BTreeMap::from([(symbol("BBB"), Shortability::HardToBorrow)]),
        );
        let halted = BTreeMap::from([(symbol("AAA"), HaltSignal::Condition)]);
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        let solution = Solver::Quadratic.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &venue,
        ));
        assert_eq!(
            solution.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), whole(5)),
                (symbol("BBB"), short(2)),
                (symbol("CCC"), whole(7)),
            ]))
        );
        assert_eq!(
            solution.cuts(),
            [
                Cut::Untraded {
                    symbol: symbol("AAA"),
                    wanted: whole(100),
                    held: Position::from_units(5_000_000),
                    cause: Untraded::Halted {
                        signal: HaltSignal::Condition
                    },
                },
                Cut::Unborrowable {
                    symbol: symbol("BBB"),
                    wanted: short(10),
                    kept: short(2),
                    borrow: Some(Shortability::HardToBorrow),
                },
                Cut::Untraded {
                    symbol: symbol("DDD"),
                    wanted: whole(1),
                    held: Position::from_units(0),
                    cause: Untraded::Unread,
                },
                Cut::WholeShares {
                    symbol: symbol("CCC"),
                    wanted: Holding::from(Shares::from_units(7_500_000)),
                    kept: whole(7),
                },
            ]
        );
    }

    /// Flat risk empties every name the session can trade and holds the rest.
    #[test]
    fn test_flat_risk_holds_only_what_cannot_trade() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [
                (symbol("AAA"), Position::from_units(5_000_000)),
                (symbol("BBB"), Position::from_units(3_000_000)),
            ],
        );
        let read = TradabilityRead::new(
            BTreeMap::from([(symbol("BBB"), Tradability::Fractionable)]),
            BTreeMap::new(),
        );
        let halted = BTreeMap::new();
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&problem(
                &limits(100_000, 50_000),
                SessionPhase::AfterClose,
                &book,
                Target::default(),
                &venue,
            ));
            assert_eq!(
                solution.target(),
                &Target::new(BTreeMap::from([(symbol("AAA"), whole(5))]))
            );
            assert_eq!(solution.cuts().len(), 2);
        }
    }

    /// A whole-shares long cut toward flat on the side that lags widens the net past its band by under a share: $75 of
    /// longs against $100 of shorts sits inside a $27 band, and the long trading whole leaves a net of $30.
    #[test]
    fn test_whole_shares_widen_the_net_by_under_a_share() {
        let short = Holding::short(Shares::whole(10).unwrap()).unwrap();
        let energy = energy(
            &[
                ("BBB", short, 10_000, 0),
                (
                    "CCC",
                    Holding::from(Shares::from_units(7_500_000)),
                    10_000,
                    0,
                ),
            ],
            priced(0, 27),
        );
        let read = TradabilityRead::new(
            BTreeMap::from([
                (symbol("BBB"), Tradability::Fractionable),
                (symbol("CCC"), Tradability::WholeSharesOnly),
            ]),
            BTreeMap::from([(symbol("BBB"), Shortability::EasyToBorrow)]),
        );
        let halted = BTreeMap::new();
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        let problem = problem(
            &limits(100_000, 50_000),
            open(),
            &funded(),
            Objective::Joint(energy),
            &venue,
        );
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&problem);
            assert_eq!(
                solution.target(),
                &Target::new(BTreeMap::from([
                    (symbol("BBB"), short),
                    (symbol("CCC"), whole(7)),
                ]))
            );
            assert_eq!(
                solution.cuts(),
                [Cut::WholeShares {
                    symbol: symbol("CCC"),
                    wanted: Holding::from(Shares::from_units(7_500_000)),
                    kept: whole(7),
                }]
            );
        }
    }

    /// Flat risk takes a whole-shares name toward flat in whole shares, keeping the fraction it cannot sell.
    #[test]
    fn test_flat_risk_trades_a_whole_shares_name_whole() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("AAA"), Position::from_units(2_500_000))],
        );
        let read = TradabilityRead::new(
            BTreeMap::from([(symbol("AAA"), Tradability::WholeSharesOnly)]),
            BTreeMap::new(),
        );
        let halted = BTreeMap::new();
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&problem(
                &limits(100_000, 50_000),
                SessionPhase::AfterClose,
                &book,
                Target::default(),
                &venue,
            ));
            assert_eq!(
                solution.target(),
                &Target::new(BTreeMap::from([(symbol("AAA"), long(500_000))]))
            );
            assert!(
                matches!(solution.cuts().last(), Some(Cut::WholeShares { .. })),
                "{solution:?}"
            );
        }
    }

    /// The net band scales down the side that leads, leaving the other.
    #[test]
    fn test_the_net_band_scales_the_leading_side() {
        let short = Holding::short(Shares::whole(10).unwrap()).unwrap();
        let energy = energy(
            &[("AAA", whole(100), 10_000, 0), ("BBB", short, 10_000, 0)],
            priced(0, 500),
        );
        let solution = Solver::Clip.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &funded(),
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(
            solution.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), whole(60)),
                (symbol("BBB"), short),
            ]))
        );
        assert_eq!(
            solution.cuts(),
            [Cut::Net {
                wanted: Cash::from_units(900 * DOLLAR)
            }]
        );
    }

    fn arbitrary_holding() -> impl Strategy<Value = Holding> {
        prop_oneof![
            (0_u64..=500_000_000).prop_map(|units| Holding::from(Shares::from_units(units))),
            (1_u64..=500).prop_map(|count| Holding::short(Shares::whole(count).unwrap()).unwrap()),
        ]
    }

    fn arbitrary_wants() -> impl Strategy<Value = BTreeMap<Symbol, (Holding, i64)>> {
        prop::collection::btree_map(
            prop::sample::select(NAMES.to_vec()).prop_map(symbol),
            (arbitrary_holding(), 0_i64..=100_000),
            0..=4,
        )
    }

    fn arbitrary_book() -> impl Strategy<Value = Book> {
        prop::collection::btree_map(
            prop::sample::select(NAMES.to_vec()).prop_map(symbol),
            prop_oneof![
                (0_i128..=300_000_000).prop_map(Position::from_units),
                (1_i128..=300).prop_map(|count| Position::from_units(-count * 1_000_000)),
            ],
            0..=4,
        )
        .prop_map(|positions| Book::reported(Cash::from_units(20_000 * DOLLAR), positions))
    }

    /// A book of whole shares, as a broker that trades some names only whole leaves it.
    fn arbitrary_whole_book() -> impl Strategy<Value = Book> {
        prop::collection::btree_map(
            prop::sample::select(NAMES.to_vec()).prop_map(symbol),
            (-300_i128..=300).prop_map(|count| Position::from_units(count * 1_000_000)),
            0..=4,
        )
        .prop_map(|positions| Book::reported(Cash::from_units(20_000 * DOLLAR), positions))
    }

    /// Wants as a field-only strategy's terms: each field worth `value`, its transition at most that, couplings none.
    fn field_only(wants: &BTreeMap<Symbol, (Holding, i64)>, below: i64) -> Energy {
        let mut terms = vec![Term::Couplings(Couplings::Declared)];
        for (symbol, (wanted, value)) in wants {
            terms.push(Term::Field {
                symbol: symbol.clone(),
                field: field(*wanted, *value),
            });
            terms.push(Term::Transition {
                symbol: symbol.clone(),
                cost: PerShare::from_millionths(value * below / 100).unwrap(),
            });
        }
        Energy::assemble(terms).unwrap()
    }

    proptest! {
        /// A field-only energy with couplings declared none solves to the same solution, target and cuts, as the
        /// nearest objective to its wants under the clip arm, over books, fields, limits and phases.
        #[test]
        fn property_a_field_only_energy_solves_as_nearest(
            wants in arbitrary_wants(),
            book in arbitrary_book(),
            below in 0_i64..=100,
            gross in 1_i128..=20_000,
            per_name in 1_i128..=10_000,
            trading in prop::bool::ANY,
        ) {
            let phase = match trading {
                true => open(),
                false => SessionPhase::AfterClose,
            };
            let limits = limits(gross, per_name);
            let energy = field_only(&wants, below);
            let nearest = Solver::Clip.solve(&problem(&limits, phase, &book, energy.wanted(), &Venue::Unrestricted));
            let joint = Objective::Joint(energy.clone());
            let joint = Solver::Quadratic.solve(&problem(&limits, phase, &book, joint, &Venue::Unrestricted));
            prop_assert_eq!(&joint, &nearest);
            let wanted = energy.wanted();
            let quadratic = Solver::Quadratic.solve(&problem(&limits, phase, &book, wanted, &Venue::Unrestricted));
            prop_assert_eq!(&quadratic, &nearest);
        }

        /// A transition that costs nothing, and priced couplings with no covariance under a band no book reaches, each
        /// leave the solution as it was: a term of zero weight is the identity.
        #[test]
        fn property_a_term_of_zero_weight_is_the_identity(
            wants in arbitrary_wants(),
            book in arbitrary_book(),
            gross in 1_i128..=20_000,
            per_name in 1_i128..=10_000,
            correlation in 0_i64..=100,
        ) {
            let limits = limits(gross, per_name);
            let solve = |energy: Energy| {
                let joint = Objective::Joint(energy);
                Solver::Quadratic.solve(&problem(&limits, open(), &book, joint, &Venue::Unrestricted))
            };
            let couplings = priced(correlation, 1_000_000);
            let fields: Vec<Term> = wants
                .iter()
                .map(|(symbol, (wanted, value))| Term::Field { symbol: symbol.clone(), field: field(*wanted, *value) })
                .collect();
            let assemble = |terms: Vec<Term>| Energy::assemble(terms).unwrap();
            let with_couplings = |couplings: Couplings| {
                fields.iter().cloned().chain([Term::Couplings(couplings)]).collect::<Vec<_>>()
            };
            let without = solve(assemble(with_couplings(couplings.clone())));
            let free = wants.keys().map(|symbol| Term::Transition { symbol: symbol.clone(), cost: PerShare::ZERO });
            let with = solve(assemble(with_couplings(couplings).into_iter().chain(free).collect()));
            prop_assert_eq!(&with, &without);
            let zero = Couplings::Priced {
                covariance: Covariance::new(NAMES.iter().map(|raw| symbol(raw)).collect(), vec![0; 16]).unwrap(),
                temperature: Temperature::derived(50, Cash::from_units(20_000 * DOLLAR)).unwrap(),
                net: DollarLimit::new(Cash::from_units(1_000_000 * DOLLAR)).unwrap(),
            };
            let declared = solve(assemble(with_couplings(Couplings::Declared)));
            let unweighted = solve(assemble(with_couplings(zero)));
            prop_assert_eq!(&unweighted, &declared);
        }

        /// Whatever the fields, couplings and session, the priced solve breaks no hard cut: a name that cannot trade is
        /// held where the book holds it, a short grows only on an easy borrow, a whole-shares name trades whole shares,
        /// no name passes its want, and whenever the book's frozen part lies inside the constraints so does the rest, the
        /// net band widened by a share of each whole-shares name.
        #[test]
        fn property_the_quadratic_solver_never_breaks_a_hard_cut(
            wants in arbitrary_wants(),
            book in arbitrary_whole_book(),
            gross in 1_i128..=20_000,
            per_name in 1_i128..=10_000,
            net in 1_i128..=20_000,
            correlation in 0_i64..=100,
            tradabilities in prop::collection::vec(0_u8..=4, 4),
            borrows in prop::collection::vec(0_u8..=3, 4),
        ) {
            let mut readings = BTreeMap::new();
            let mut shortability = BTreeMap::new();
            let mut halted = BTreeMap::new();
            for ((raw, tradability), borrow) in NAMES.iter().zip(&tradabilities).zip(&borrows) {
                match tradability {
                    0 => { readings.insert(symbol(raw), Tradability::Fractionable); }
                    1 => { readings.insert(symbol(raw), Tradability::WholeSharesOnly); }
                    2 => { readings.insert(symbol(raw), Tradability::Untradable); }
                    3 => {
                        halted.insert(symbol(raw), HaltSignal::QuoteGap);
                        readings.insert(symbol(raw), Tradability::Fractionable);
                    }
                    _ => {}
                }
                match borrow {
                    0 => { shortability.insert(symbol(raw), Shortability::EasyToBorrow); }
                    1 => { shortability.insert(symbol(raw), Shortability::HardToBorrow); }
                    2 => { shortability.insert(symbol(raw), Shortability::Unshortable); }
                    _ => {}
                }
            }
            let read = TradabilityRead::new(readings, shortability);
            let venue = Venue::Read { tradability: &read, halted: &halted };
            let mut terms = vec![Term::Couplings(priced(correlation, net))];
            for (symbol, (wanted, value)) in &wants {
                terms.push(Term::Field { symbol: symbol.clone(), field: field(*wanted, *value) });
            }
            let energy = Energy::assemble(terms).unwrap();
            let problem = problem(&limits(gross, per_name), open(), &book, Objective::Joint(energy), &venue);
            let solution = Solver::Quadratic.solve(&problem);
            let target = solution.target();
            let mut frozen = BTreeMap::new();
            for raw in NAMES {
                let name = symbol(raw);
                let held = book.position(&name).units();
                let got = target.holdings().get(&name).map_or(0, |holding| holding.position().units());
                match problem.trading(&name) {
                    Trading::Untraded(_) => {
                        prop_assert_eq!(got, held);
                        if let Some(holding) = target.holdings().get(&name) {
                            frozen.insert(name.clone(), *holding);
                        }
                    }
                    Trading::Traded { whole, borrow } => {
                        let wanted = wants.get(&name).map_or(0, |(holding, _)| holding.position().units());
                        prop_assert!(got.signum() * wanted.signum() >= 0 && got.abs() <= wanted.abs());
                        if got < 0 && borrow != Some(Shortability::EasyToBorrow) {
                            prop_assert!(got >= held.min(0));
                        }
                        if whole {
                            prop_assert_eq!((got - held).rem_euclid(1_000_000), 0);
                        }
                    }
                }
            }
            let frozen = Target::new(frozen);
            let constraints = problem.constraints();
            if constraints.admits(&frozen, ten_dollars) == Ok(true) {
                let ten = Price::from_ticks(10_000_000).unwrap();
                let worth = |holding: &Holding| u128::from(holding.shares().units()) * 10_000_000;
                for holding in target.holdings().values() {
                    prop_assert!(constraints.most(ten).is_none_or(|most| u128::from(holding.shares().units()) <= most));
                }
                let gross: u128 = target.holdings().values().map(worth).sum();
                prop_assert!(constraints.gross().is_none_or(|limit| gross <= limit));
                let net: i128 = target.holdings().values().map(|holding| holding.position().units() * 10_000_000).sum();
                let whole_names = NAMES
                    .iter()
                    .filter(|raw| matches!(problem.trading(&symbol(raw)), Trading::Traded { whole: true, .. }))
                    .count();
                let share = 10_000_000 * 1_000_000_u128;
                let band = constraints.net().expect("priced couplings set a net band");
                prop_assert!(net.unsigned_abs() <= band + share * u128::try_from(whole_names).unwrap(), "{net} {band}");
            }
        }
    }

    /// Every solver's journaled name, pinned so a rename shows up as a changed literal, and serde agreeing with strum.
    #[test]
    fn test_solver_names_round_trip() {
        assert_eq!(
            Solver::iter().map(<&str>::from).collect::<Vec<_>>(),
            ["clip", "quadratic"]
        );
        for solver in Solver::iter() {
            assert_eq!(solver.to_string().parse(), Ok(solver));
            assert_eq!(
                serde_json::to_string(&solver).unwrap(),
                format!("\"{solver}\"")
            );
            assert_eq!(
                serde_json::from_str::<Solver>(&format!("\"{solver}\"")).unwrap(),
                solver
            );
        }
    }

    fn long(units: u64) -> Holding {
        Holding::Long(crate::common::market::Shares::from_units(units))
    }

    fn short(count: u64) -> Holding {
        Holding::short(crate::common::market::Shares::whole(count).unwrap()).unwrap()
    }

    /// A whole-shares name's trade is cut toward flat: from 2 held, 3.5 wanted keeps 3 and 0.5 wanted keeps 0; from
    /// 2.5 held, 0.3 wanted or a short have no whole trade between flat and the want and keep the half share nearest
    /// flat; a short from flat keeps whole shares.
    #[test]
    fn test_a_whole_shares_trade_is_cut_toward_flat() {
        let held = |units| Position::from_units(units);
        assert_eq!(
            whole_trade(held(2_000_000), long(3_500_000)),
            long(3_000_000)
        );
        assert_eq!(whole_trade(held(2_000_000), long(500_000)), long(0));
        assert_eq!(whole_trade(held(2_500_000), long(300_000)), long(500_000));
        assert_eq!(
            whole_trade(held(2_500_000), long(1_700_000)),
            long(1_500_000)
        );
        assert_eq!(whole_trade(held(0), short(3)), short(3));
        assert_eq!(whole_trade(held(2_500_000), short(3)), long(500_000));
    }
}
