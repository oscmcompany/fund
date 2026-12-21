//! The ways a problem becomes a target: a closed set, each journaled by name beside the decision it made, all reading
//! the problem's constraints through the same cuts, so a hard cut is written once whichever solver runs.

use std::collections::{BTreeMap, BTreeSet};

use crate::common::book::{Cash, Position};
use crate::common::constraint::Constraints;
use crate::common::cost::PerShare;
use crate::common::covariance::Covariance;
use crate::common::energy::{Couplings, Energy, Field, HorizonScale, Placement, Temperature};
use crate::common::guard::Shortability;
use crate::common::journal::SinceSchema;
use crate::common::market::{DollarVolume, Price, SHARE_SCALE, Symbol};
use crate::common::problem::{Problem, Trading};
use crate::common::risk::{Cut, Risk, SCALE_GRID, Uncoupled};
use crate::common::strategy::{Holding, Target, capped_to};

/// The most proximal coordinate sweeps a priced solve takes before stopping even without an integer fixed point.
const MAXIMUM_ITERATIONS: u32 = 256;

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
    /// Each name at its own energy's least within the room its hard cuts leave, then the whole target cut to the net
    /// and gross limits.
    Clip,
    /// The book of least energy within each name's room, its couplings relaxed by proximal coordinate sweeps in integer
    /// worth until an integer fixed point or `MAXIMUM_ITERATIONS`, then cut as `Clip` cuts.
    Quadratic,
}

/// How a solve's relaxation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Relaxation {
    /// No relaxation ran: the solver relaxes nothing, the couplings are declared or unpriced, or they bind no name.
    Skipped,
    /// The sweep that changed no name's worth, an integer fixed point.
    Converged { sweeps: u32 },
    /// Every sweep up to the cap still moved a name, so the worth kept is the last sweep's, in symbol order, and not a
    /// fixed point.
    Capped { sweeps: u32 },
}

/// A solver's target, with every cut that lowered it from the objective in the order they applied, the risk it was
/// held to, and how its relaxation ended.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Solution {
    target: Target,
    cuts: Vec<Cut>,
    risk: Risk,
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    relaxation: SinceSchema<Relaxation>,
}

impl Solution {
    fn new(target: Target, cuts: Vec<Cut>, risk: Risk, relaxation: Relaxation) -> Self {
        Self {
            target,
            cuts,
            risk,
            relaxation: SinceSchema::Recorded(relaxation),
        }
    }

    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn cuts(&self) -> &[Cut] {
        &self.cuts
    }

    /// How the solve's relaxation ended; `Predated` on a solution journaled before it was.
    pub fn relaxation(&self) -> SinceSchema<Relaxation> {
        self.relaxation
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

fn flat_holding() -> Holding {
    Holding::Long(Default::default())
}

/// Each wanted or held name's room after the per-name cuts in the order they apply, each that lowers a wanted holding
/// journaled; a held name no one wants, an excluded name and an unpriced one have room only for flat, so each is still
/// traded whole where it must be, and a held name scored live has room from flat to what the book holds.
fn rooms(
    problem: &Problem,
    constraints: &Constraints,
    energy: &Energy,
    cuts: &mut Vec<Cut>,
) -> BTreeMap<Symbol, Room> {
    let wanted = energy.wanted_for(|symbol| problem.held(symbol));
    let symbols: BTreeSet<&Symbol> = wanted.holdings().keys().chain(problem.holdings()).collect();
    let mut rooms = BTreeMap::new();
    for symbol in symbols {
        let want = wanted
            .holdings()
            .get(symbol)
            .copied()
            .unwrap_or_else(flat_holding);
        let (whole, borrow) = match problem.trading(symbol) {
            Trading::Untraded(cause) => {
                let held = problem.held(symbol);
                let desired = match energy.placement(symbol) {
                    Placement::RoomEnd | Placement::Book => want,
                    Placement::Flat => flat_holding(),
                };
                if held != desired.position() {
                    cuts.push(Cut::Untraded {
                        symbol: symbol.clone(),
                        wanted: desired,
                        held,
                        cause,
                    });
                }
                rooms.insert(symbol.clone(), Room::Held(held));
                continue;
            }
            Trading::Traded { whole, borrow } => (whole, borrow),
        };
        if constraints.excludes(symbol) {
            if !want.shares().is_zero() {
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
            }
            rooms.insert(symbol.clone(), Room::UpTo(flat_holding()));
            continue;
        }
        let Some(price) = problem.price(symbol) else {
            cuts.push(Cut::Unpriced {
                symbol: symbol.clone(),
                wanted: want,
            });
            rooms.insert(symbol.clone(), Room::UpTo(flat_holding()));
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
        // A whole-shares name held at a fraction reaches no short by whole trades, so its room ends at flat.
        let fraction = problem.held(symbol).units() % i128::from(SHARE_SCALE) != 0;
        let room = match (capped, whole && fraction) {
            (Holding::Short(_), true) => {
                cuts.push(Cut::WholeShares {
                    symbol: symbol.clone(),
                    wanted: capped,
                    kept: flat_holding(),
                });
                flat_holding()
            }
            (Holding::Short(_), false) | (Holding::Long(_), true | false) => capped,
        };
        rooms.insert(symbol.clone(), Room::UpTo(room));
    }
    rooms
}

/// A holding placed for one name, and whether a later cut may move it.
#[derive(Debug, Clone, Copy)]
struct Placed {
    holding: Holding,
    movable: bool,
}

/// The solution when risk allows nothing: every name flat but those that cannot trade, held, and a whole-shares name's
/// trade cut to whole shares.
fn flat(problem: &Problem, risk: Risk, cause: Cut) -> Solution {
    let wanted = problem
        .objective()
        .wanted_for(|symbol| problem.held(symbol));
    let mut cuts = vec![cause];
    let mut placed = problem
        .holdings()
        .map(|symbol| {
            let placed = match problem.trading(symbol) {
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
                    placed_at(Room::Held(held))
                }
                Trading::Traded { .. } => placed_at(Room::UpTo(flat_holding())),
            };
            (symbol.clone(), placed)
        })
        .collect::<BTreeMap<_, _>>();
    whole_shares(problem, &mut placed, &mut cuts);
    Solution::new(target_of(placed), cuts, risk, Relaxation::Skipped)
}

fn placed_at(room: Room) -> Placed {
    match room {
        Room::Held(position) => Placed {
            holding: Holding::of_position(position),
            movable: false,
        },
        Room::UpTo(most) => Placed {
            holding: most,
            movable: true,
        },
    }
}

/// Each name at its own energy's least within its room: at the room's end when its field clears what adding to the
/// book costs, else where the book holds it within the room, and a kept name whose loss clears its exit at flat.
fn uncoupled(
    problem: &Problem,
    energy: &Energy,
    rooms: &BTreeMap<Symbol, Room>,
) -> BTreeMap<Symbol, Placed> {
    rooms
        .iter()
        .map(|(symbol, room)| {
            let placed = match room {
                Room::Held(_) => placed_at(*room),
                Room::UpTo(most) => {
                    let holding = match energy.placement(symbol) {
                        Placement::RoomEnd => *most,
                        Placement::Book => capped_to(problem.held(symbol), *most),
                        Placement::Flat => flat_holding(),
                    };
                    Placed {
                        holding,
                        movable: true,
                    }
                }
            };
            (symbol.clone(), placed)
        })
        .collect()
}

fn clip(problem: &Problem) -> Solution {
    let risk = problem.risk();
    match risk {
        Risk::Flat(cause) => flat(problem, risk, Cut::from(cause)),
        Risk::Capped { .. } => {
            let constraints = problem.constraints();
            let energy = problem.objective().energy();
            let mut cuts = Vec::new();
            let rooms = rooms(problem, &constraints, &energy, &mut cuts);
            let placed = uncoupled(problem, &energy, &rooms);
            finish(
                problem,
                &constraints,
                placed,
                cuts,
                risk,
                Relaxation::Skipped,
            )
        }
    }
}

fn quadratic(problem: &Problem) -> Solution {
    let risk = problem.risk();
    match risk {
        Risk::Flat(cause) => flat(problem, risk, Cut::from(cause)),
        Risk::Capped { .. } => {
            let constraints = problem.constraints();
            let energy = problem.objective().energy();
            let mut cuts = Vec::new();
            let rooms = rooms(problem, &constraints, &energy, &mut cuts);
            let mut placed = uncoupled(problem, &energy, &rooms);
            let mut relaxation = Relaxation::Skipped;
            match energy.couplings() {
                Couplings::Declared => {}
                Couplings::Priced {
                    covariance,
                    temperature,
                    horizon,
                    ..
                } => {
                    let coupled = Coupled {
                        problem,
                        energy: &energy,
                        covariance,
                        temperature: *temperature,
                        horizon: *horizon,
                    };
                    match coupled.relax(&rooms, &placed) {
                        Ok(relaxed) => {
                            relaxation = relaxed.relaxation;
                            for (symbol, wanted, kept) in relaxed.moves {
                                cuts.push(Cut::Coupled {
                                    symbol: symbol.clone(),
                                    wanted,
                                    kept,
                                });
                                placed.insert(
                                    symbol,
                                    Placed {
                                        holding: kept,
                                        movable: true,
                                    },
                                );
                            }
                        }
                        // A book whose risk is unpriced takes on none: every name is held to what the book holds.
                        Err(cause) => {
                            cuts.push(Cut::Uncoupled { cause });
                            for (symbol, placed) in &mut placed {
                                placed.holding = capped_to(problem.held(symbol), placed.holding);
                            }
                        }
                    }
                }
            }
            finish(problem, &constraints, placed, cuts, risk, relaxation)
        }
    }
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
    /// The field's pull, the threshold adding past the book clears and the one a reduction below it clears, per step;
    /// zero for a name without variance, which takes no step.
    field: i128,
    threshold: i128,
    reduction: i128,
    /// The name's own variance, its coordinate's curvature.
    variance: i128,
}

/// What a priced solve relaxes over.
struct Coupled<'a> {
    problem: &'a Problem,
    energy: &'a Energy,
    covariance: &'a Covariance,
    temperature: Temperature,
    horizon: HorizonScale,
}

/// Each name a relax moved: its symbol, where it stood alone and where it was kept, and how the sweeps ended.
struct Relaxed {
    moves: Vec<(Symbol, Holding, Holding)>,
    relaxation: Relaxation,
}

impl Coupled<'_> {
    /// Relaxes each name a priced or kept field pulls under its priced risk: proximal coordinate steps on worth along
    /// each name's side, swept name by name against the others' latest worth, taking both the transition kink above the
    /// book and the reduction kink below it by their proximal map and clamping to the room (which can also raise a kept
    /// name from flat when hedged), with every other placed name fixed exposure; refused when a fixed name has no row
    /// in the covariance or a step passes the integer range.
    fn relax(
        &self,
        rooms: &BTreeMap<Symbol, Room>,
        placed: &BTreeMap<Symbol, Placed>,
    ) -> Result<Relaxed, Uncoupled> {
        let mut variables = Vec::new();
        let mut fixed: Vec<(usize, i128)> = Vec::new();
        for (symbol, room) in rooms {
            let placed = placed[symbol];
            let variable = match (room, self.energy.fields().get(symbol)) {
                (
                    Room::UpTo(most),
                    Some(
                        Field::Priced {
                            value, reduction, ..
                        }
                        | Field::Kept { value, reduction },
                    ),
                ) => self.variable(symbol, *most, placed.holding, (*value, *reduction))?,
                (Room::UpTo(_), Some(Field::Held { .. }) | None) | (Room::Held(_), _) => None,
            };
            match (variable, self.problem.price(symbol)) {
                (Some(variable), _) => variables.push(variable),
                (None, Some(price)) if !placed.holding.shares().is_zero() => {
                    let row =
                        self.covariance
                            .index(symbol)
                            .ok_or_else(|| Uncoupled::Uncovered {
                                symbol: symbol.clone(),
                            })?;
                    fixed.push((row, worth(placed.holding, price)));
                }
                (None, Some(_) | None) => {}
            }
        }
        // Only a name with variance couples; one without it was placed on its field alone.
        if !variables.iter().any(|variable| variable.variance > 0) {
            return Ok(Relaxed {
                moves: Vec::new(),
                relaxation: Relaxation::Skipped,
            });
        }
        let mut along: Vec<i128> = variables
            .iter()
            .map(|variable| worth(variable.start, variable.price).abs())
            .collect();
        let mut relaxation = Relaxation::Capped {
            sweeps: MAXIMUM_ITERATIONS,
        };
        for sweep in 1..=MAXIMUM_ITERATIONS {
            let mut moved = false;
            for index in 0..variables.len() {
                let variable = &variables[index];
                let proximal = match variable.variance > 0 {
                    false => along[index],
                    true => {
                        let mut coupled = 0_i128;
                        let others = variables
                            .iter()
                            .zip(&along)
                            .enumerate()
                            .filter(|(other, _)| *other != index)
                            .map(|(_, (other, along))| (other.row, other.side * along))
                            .chain(fixed.iter().copied());
                        for (column, worth) in others {
                            coupled = i128::from(self.covariance.entry(variable.row, column))
                                .checked_mul(worth)
                                .and_then(|term| coupled.checked_add(term))
                                .ok_or(Uncoupled::BeyondRange)?;
                        }
                        // The coordinate's exact minimizer given the others' latest worth, their pull floored.
                        let stepped = variable
                            .side
                            .checked_mul(coupled)
                            .map(|pull| pull.div_euclid(variable.variance))
                            .and_then(|pull| variable.field.checked_sub(pull))
                            .ok_or(Uncoupled::BeyondRange)?;
                        // Adding past the book pays the transition and selling below it the reduction.
                        let above = variable
                            .booked
                            .checked_add(variable.threshold)
                            .ok_or(Uncoupled::BeyondRange)?;
                        let below = variable
                            .booked
                            .checked_sub(variable.reduction)
                            .ok_or(Uncoupled::BeyondRange)?;
                        match (stepped > above, stepped < below) {
                            (true, _) => stepped - variable.threshold,
                            (false, true) => stepped + variable.reduction,
                            (false, false) => variable.booked,
                        }
                    }
                };
                let proximal = proximal.clamp(0, variable.extreme);
                moved |= proximal != along[index];
                along[index] = proximal;
            }
            if !moved {
                relaxation = Relaxation::Converged { sweeps: sweep };
                break;
            }
        }
        let mut moves = Vec::new();
        for (variable, along) in variables.iter().zip(along) {
            let kept = match (
                along == variable.extreme,
                along == variable.booked,
                along == 0,
            ) {
                (true, _, _) => variable.most,
                // A kept name's book is its room's end, so only an entry's worth stops at the book short of it.
                (false, true, _) => capped_to(self.problem.held(&variable.symbol), variable.most),
                (false, false, true) => flat_holding(),
                (false, false, false) => {
                    let units =
                        along * i128::from(SHARE_SCALE) / i128::from(variable.price.ticks());
                    variable.most.capped(u128::try_from(units).unwrap_or(0))
                }
            };
            if kept != variable.start {
                moves.push((variable.symbol.clone(), variable.start, kept));
            }
        }
        Ok(Relaxed { moves, relaxation })
    }

    /// A step of the inverse of a coordinate's own curvature, `2 x temperature x variance / 1e12` per millionth of a
    /// dollar at the temperature over the horizon, on `per_share` at `price`, floored once so a field below its
    /// threshold stays at or below it.
    fn step(&self, per_share: i128, variance: i128, price: Price) -> Result<i128, Uncoupled> {
        let temperature = self
            .temperature
            .over(self.horizon)
            .map_err(|_| Uncoupled::BeyondRange)?;
        let numerator =
            i128::try_from(temperature.numerator()).map_err(|_| Uncoupled::BeyondRange)?;
        let denominator =
            i128::try_from(temperature.denominator()).map_err(|_| Uncoupled::BeyondRange)?;
        let scaled = per_share
            .checked_mul(1_000_000_000_000)
            .and_then(|scaled| scaled.checked_mul(denominator));
        let divisor = numerator
            .checked_mul(2)
            .and_then(|divisor| divisor.checked_mul(variance))
            .and_then(|divisor| divisor.checked_mul(i128::from(price.ticks())));
        scaled
            .zip(divisor)
            .and_then(|(scaled, divisor)| scaled.checked_div_euclid(divisor))
            .ok_or(Uncoupled::BeyondRange)
    }

    /// `symbol`'s terms, its room from flat to `most` on `most`'s side and starting at `start` with a field worth
    /// `value` per share, each share sold below the book costing `reduction`; none without a price or a row, and
    /// refused when a step passes the integer range.
    fn variable(
        &self,
        symbol: &Symbol,
        most: Holding,
        start: Holding,
        (value, reduction): (PerShare, PerShare),
    ) -> Result<Option<Variable>, Uncoupled> {
        let (Some(price), Some(row)) = (self.problem.price(symbol), self.covariance.index(symbol))
        else {
            return Ok(None);
        };
        let side = match most.position().units() < 0 {
            true => -1,
            false => 1,
        };
        let variance = i128::from(self.covariance.entry(row, row));
        let (field, threshold, reduction) = match variance > 0 {
            true => (
                self.step(value.millionths().into(), variance, price)?,
                self.step(
                    self.energy.transition(symbol).millionths().into(),
                    variance,
                    price,
                )?,
                // Rounded up, as the threshold is rounded down, so a field short of its exit never sells on rounding.
                -self.step(-i128::from(reduction.millionths()), variance, price)?,
            ),
            false => (0, 0, 0),
        };
        Ok(Some(Variable {
            symbol: symbol.clone(),
            row,
            price,
            side,
            most,
            start,
            extreme: worth(most, price).abs(),
            booked: worth(capped_to(self.problem.held(symbol), most), price).abs(),
            field,
            threshold,
            reduction,
            variance,
        }))
    }
}

/// Scales the movable holdings on the sides `on_side` takes of `placed` by `budget` over their worth, on the grid that
/// keeps a scaled target inside its limit; a short is truncated to whole shares, so it may land under its budget by a
/// share of each short name.
fn scale_movable(
    placed: &mut BTreeMap<Symbol, Placed>,
    problem: &Problem,
    budget: u128,
    on_side: impl Fn(BookSide) -> bool,
) {
    let movable: u128 = placed
        .iter()
        .filter(|(_, placed)| placed.movable && on_side(BookSide::of(placed.holding)))
        .map(|(symbol, placed)| dollar_worth(problem, symbol, placed.holding))
        .sum();
    if movable <= budget {
        return;
    }
    let scale = budget
        .checked_mul(SCALE_GRID)
        .expect("a limit within MAXIMUM_LIMIT fits u128 on the grid")
        / movable;
    for placed in placed.values_mut() {
        if placed.movable && on_side(BookSide::of(placed.holding)) {
            let scaled = u128::from(placed.holding.shares().units()) * scale / SCALE_GRID;
            placed.holding = placed.holding.capped(scaled);
        }
    }
}

/// `holding`'s worth in `DollarVolume` units at `symbol`'s price, as the gross limit counts it; nothing unpriced.
fn dollar_worth(problem: &Problem, symbol: &Symbol, holding: Holding) -> u128 {
    problem
        .price(symbol)
        .map_or(0, |price| DollarVolume::of(price, holding.shares()).units())
}

/// The side of the book a holding is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BookSide {
    Long,
    Short,
}

impl BookSide {
    fn of(holding: Holding) -> Self {
        match holding {
            Holding::Long(_) => Self::Long,
            Holding::Short(_) => Self::Short,
        }
    }
}

/// A target's worth in `DollarVolume` units on each side, split into what a cut may move and what it may not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Worths {
    long_fixed: u128,
    long_movable: u128,
    short_fixed: u128,
    short_movable: u128,
}

impl Worths {
    fn of(problem: &Problem, placed: &BTreeMap<Symbol, Placed>) -> Self {
        let mut worths = Self::default();
        for (symbol, placed) in placed {
            let worth = dollar_worth(problem, symbol, placed.holding);
            let summed = match (BookSide::of(placed.holding), placed.movable) {
                (BookSide::Long, false) => &mut worths.long_fixed,
                (BookSide::Long, true) => &mut worths.long_movable,
                (BookSide::Short, false) => &mut worths.short_fixed,
                (BookSide::Short, true) => &mut worths.short_movable,
            };
            *summed += worth;
        }
        worths
    }

    fn long(self) -> u128 {
        self.long_fixed + self.long_movable
    }

    fn short(self) -> u128 {
        self.short_fixed + self.short_movable
    }

    fn fixed(self) -> u128 {
        self.long_fixed + self.short_fixed
    }

    fn total(self) -> u128 {
        self.long() + self.short()
    }
}

/// The movable worth each side keeps, long then short, under the net `band` and the `gross` limit together: the side
/// that leads cut to the band, then, past the gross limit, both sides scaled down together and moved along the limit
/// into the band; the gross limit holds whenever the fixed worth does, and the band too whenever the fixed worth lies
/// inside both.
fn budgets(worths: Worths, band: u128, gross: Option<u128>) -> (u128, u128) {
    let Worths {
        long_fixed,
        short_fixed,
        ..
    } = worths;
    let (mut long, mut short) = (worths.long_movable, worths.short_movable);
    match (
        long_fixed + long > short_fixed + short + band,
        short_fixed + short > long_fixed + long + band,
    ) {
        (true, true | false) => long = (short_fixed + short + band).saturating_sub(long_fixed),
        (false, true) => short = (long_fixed + long + band).saturating_sub(short_fixed),
        (false, false) => {}
    }
    let room = gross.map_or(u128::MAX, |gross| gross.saturating_sub(worths.fixed()));
    if long + short <= room {
        return (long, short);
    }
    let scale = room
        .checked_mul(SCALE_GRID)
        .expect("a limit within MAXIMUM_LIMIT fits u128 on the grid")
        / (long + short);
    let proportional = long * scale / SCALE_GRID;
    // Along `long + short = room`, the long worth the movable holdings allow and the long worth the band allows.
    let (box_low, box_high) = (room.saturating_sub(short), long.min(room));
    let doubled = room + short_fixed;
    let band_low = doubled.saturating_sub(band + long_fixed).div_ceil(2);
    let band_high = (doubled + band).saturating_sub(long_fixed) / 2;
    let (low, high) = (box_low.max(band_low), box_high.min(band_high));
    match (low <= high, band_low > box_high) {
        (true, true | false) => {
            let kept = proportional.clamp(low, high);
            (kept, room - kept)
        }
        // The shorts lead past the band even with every long kept, so they go lower still.
        (false, true) => (
            box_high,
            (room - box_high).min((long_fixed + box_high + band).saturating_sub(short_fixed)),
        ),
        // The longs lead past the band even with every short kept, so they go lower still.
        (false, false) => {
            let kept = short.min(room);
            (
                (room - kept).min((short_fixed + kept + band).saturating_sub(long_fixed)),
                kept,
            )
        }
    }
}

/// The book-wide cuts every solver applies last, in order: the net band and the gross limit, chosen together, then each
/// whole-shares name's trade cut toward flat. Whenever the fixed holdings lie inside the bounds, every dollar bound
/// holds within a share of each whole-shares name, and the net band within a share of each short name besides.
fn finish(
    problem: &Problem,
    constraints: &Constraints,
    mut placed: BTreeMap<Symbol, Placed>,
    mut cuts: Vec<Cut>,
    risk: Risk,
    relaxation: Relaxation,
) -> Solution {
    let worths = Worths::of(problem, &placed);
    match constraints.net() {
        None => {
            if let Some(gross) = constraints.gross().filter(|gross| worths.total() > *gross) {
                cuts.push(Cut::Gross {
                    wanted: Cash::from_units(
                        i128::try_from(worths.total()).expect("a target's worth fits i128"),
                    ),
                });
                scale_movable(
                    &mut placed,
                    problem,
                    gross.saturating_sub(worths.fixed()),
                    |_| true,
                );
            }
        }
        Some(band) => {
            let (long, short) = (worths.long(), worths.short());
            if long.abs_diff(short) > band {
                let net = i128::try_from(long).expect("a worth fits i128")
                    - i128::try_from(short).expect("a worth fits i128");
                cuts.push(Cut::Net {
                    wanted: Cash::from_units(net),
                });
            }
            let (long, short) = budgets(worths, band, None);
            let banded = worths.fixed() + long + short;
            if constraints.gross().is_some_and(|gross| banded > gross) {
                cuts.push(Cut::Gross {
                    wanted: Cash::from_units(
                        i128::try_from(banded).expect("a target's worth fits i128"),
                    ),
                });
            }
            // Scaled alike, as without a band, when that keeps the band; else each side to its own budget.
            let mut alike = placed.clone();
            if let Some(gross) = constraints.gross() {
                scale_movable(
                    &mut alike,
                    problem,
                    gross.saturating_sub(worths.fixed()),
                    |_| true,
                );
            }
            let reached = Worths::of(problem, &alike);
            if reached.long().abs_diff(reached.short()) <= band {
                whole_shares(problem, &mut alike, &mut cuts);
                return Solution::new(target_of(alike), cuts, risk, relaxation);
            }
            let (long, short) = budgets(worths, band, constraints.gross());
            // Shorts first, as they truncate to whole shares, then the longs against the shorts they reached.
            let is_short = |side| side == BookSide::Short;
            scale_movable(&mut placed, problem, short, is_short);
            let reached = Worths::of(problem, &placed);
            let long = long.min((reached.short() + band).saturating_sub(reached.long_fixed));
            scale_movable(&mut placed, problem, long, |side| side == BookSide::Long);
            let reached = Worths::of(problem, &placed);
            if reached.short() > reached.long() + band {
                let short = (reached.long() + band).saturating_sub(reached.short_fixed);
                scale_movable(&mut placed, problem, short, is_short);
            }
        }
    }
    whole_shares(problem, &mut placed, &mut cuts);
    Solution::new(target_of(placed), cuts, risk, relaxation)
}

/// Each movable whole-shares name's trade cut toward flat to whole shares, each cut journaled.
fn whole_shares(problem: &Problem, placed: &mut BTreeMap<Symbol, Placed>, cuts: &mut Vec<Cut>) {
    for (symbol, placed) in placed {
        match (problem.trading(symbol), placed.movable) {
            (Trading::Traded { whole: true, .. }, true) => {
                let kept = whole_trade(problem.held(symbol), placed.holding);
                if kept != placed.holding {
                    cuts.push(Cut::WholeShares {
                        symbol: symbol.clone(),
                        wanted: placed.holding,
                        kept,
                    });
                    placed.holding = kept;
                }
            }
            (Trading::Traded { whole: true, .. }, false)
            | (Trading::Traded { whole: false, .. } | Trading::Untraded(_), true | false) => {}
        }
    }
}

fn target_of(placed: BTreeMap<Symbol, Placed>) -> Target {
    Target::new(
        placed
            .into_iter()
            .map(|(symbol, placed)| (symbol, placed.holding))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// The holding nearest `wanted` toward flat whose trade from `held` is whole shares, so exposure never rises past what
/// was wanted; when none lies between flat and `wanted`, the one nearest flat on `held`'s side, which passes `wanted`
/// by under a share.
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
        None => Holding::of_position(Position::from_units(held % scale)),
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
    use crate::common::energy::fixtures::{band, field, held, kept};
    use crate::common::energy::{
        Couplings, Energy, Field, HorizonScale, SharpeHundredths, Temperature, Term,
    };
    use crate::common::fold::halt::HaltSignal;
    use crate::common::guard::{Tradability, TradabilityRead};
    use crate::common::market::Shares;
    use crate::common::problem::{Objective, Untraded, Venue, formulate};
    use crate::common::risk::{Limits, NameLosses, Uncoupled};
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
        priced_over(covariance(correlation), net)
    }

    /// `covariance` priced as `priced` prices.
    fn priced_over(covariance: Covariance, net: i128) -> Couplings {
        Couplings::Priced {
            covariance,
            temperature: Temperature::derived(
                SharpeHundredths::new(50),
                Cash::from_units(20_000 * DOLLAR),
            )
            .unwrap(),
            horizon: HorizonScale::day(),
            net: band(net),
        }
    }

    fn funded() -> Book {
        Book::funded(Cash::from_units(20_000 * DOLLAR))
    }

    /// A field clears its transition and its name is held at its room's end; one that does not stays where the book is,
    /// so a leg that cannot clear is never taken, under either solver, as neither needs a coupling to choose it.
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
        let problem = problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        );
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&problem);
            assert_eq!(
                solution.target(),
                &Target::new(BTreeMap::from([
                    (symbol("AAA"), whole(100)),
                    (symbol("BBB"), whole(20)),
                ])),
                "{solver}"
            );
            assert!(solution.cuts().is_empty());
        }
    }

    /// A field exactly at its transition is not taken, as admission refuses a net exactly at its floor.
    #[test]
    fn test_a_field_at_its_transition_is_not_taken() {
        let energy = energy(&[("AAA", whole(100), 4_000, 4_000)], Couplings::Declared);
        let solution = Solver::Quadratic.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &funded(),
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(solution.target(), &Target::default());
        assert!(solution.cuts().is_empty());
    }

    /// A held name a keep wants enters priced couplings as fixed exposure, so the coupled solve keeps it rather than
    /// reading a field worth nothing and selling it flat.
    #[test]
    fn test_a_keep_survives_priced_couplings() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("AAA"), Position::from_units(100_000_000))],
        );
        let energy = Energy::assemble([
            Term::Couplings(priced(90, 100_000)),
            Term::Field {
                symbol: symbol("AAA"),
                field: held(whole(100)),
            },
        ])
        .unwrap();
        let solution = Solver::Quadratic.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(
            solution.target(),
            &Target::new(BTreeMap::from([(symbol("AAA"), whole(100))]))
        );
        assert!(solution.cuts().is_empty(), "{solution:?}");
    }

    /// The solve on a book holding `first` of AAA beside `second` of BBB, both at `ticks`, BBB held and AAA kept by
    /// `field`, under a per-name limit of `per_name` dollars.
    fn kept_at(
        couplings: Couplings,
        (first, second): (Holding, Holding),
        field: Field,
        ticks: i64,
        per_name: i128,
    ) -> Solution {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [
                (symbol("AAA"), first.position()),
                (symbol("BBB"), second.position()),
            ],
        );
        let energy = Energy::assemble([
            Term::Couplings(couplings),
            Term::Field {
                symbol: symbol("AAA"),
                field,
            },
            Term::Field {
                symbol: symbol("BBB"),
                field: held(second),
            },
        ])
        .unwrap();
        let price = |_: &Symbol| Some(Price::from_ticks(ticks).unwrap());
        let problem = formulate(
            &limits(100_000, per_name),
            open(),
            book.value(price).unwrap(),
            &book,
            Ok(&NameLosses::default()),
            price,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        )
        .unwrap();
        Solver::Quadratic.solve(&problem)
    }

    /// The solve on a book holding 100 AAA long beside `second` of BBB at $10, AAA kept by `field`.
    fn kept_beside(couplings: Couplings, second: Holding, field: Field) -> Solution {
        kept_at(couplings, (whole(100), second), field, 10_000_000, 50_000)
    }

    /// A held name scored live hedging the rest of the book keeps part of what the book holds when its strategy lets it
    /// go, as selling it would raise the book's energy; beside a name it moves with it goes, unscored it goes, and
    /// declared, a field that does not clear its exit keeps it all.
    #[test]
    fn test_a_kept_hedge_declines_part_of_its_reduction() {
        let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
        let flat = Holding::Long(Shares::default());
        let aaa = |solution: &Solution| solution.target().holdings().get(&symbol("AAA")).copied();
        let hedge = kept_beside(priced(90, 100_000), short, kept(0, 0));
        assert_eq!(
            aaa(&hedge),
            Some(Holding::Long(Shares::from_units(90_000_000))),
            "{hedge:?}"
        );
        assert_eq!(
            hedge.cuts(),
            [Cut::Coupled {
                symbol: symbol("AAA"),
                wanted: whole(100),
                kept: Holding::Long(Shares::from_units(90_000_000)),
            }]
        );
        for (couplings, second, field) in [
            (priced(90, 100_000), whole(100), kept(0, 0)),
            (priced(90, 100_000), short, held(flat)),
        ] {
            let solution = kept_beside(couplings, second, field);
            assert_eq!(aaa(&solution), None, "{solution:?}");
        }
        let declared = kept_beside(Couplings::Declared, short, kept(0, 0));
        assert_eq!(aaa(&declared), Some(whole(100)), "{declared:?}");
    }

    /// Under declared couplings a held name goes only once its loss strictly clears its exit's cost and error, as an
    /// entry is admitted only strictly above its floor.
    #[test]
    fn test_a_kept_name_goes_once_its_loss_clears_its_exit() {
        let flat = Holding::Long(Shares::default());
        let aaa = |value| {
            kept_beside(Couplings::Declared, flat, kept(value, 10_000))
                .target()
                .holdings()
                .get(&symbol("AAA"))
                .copied()
        };
        assert_eq!(aaa(-10_000), Some(whole(100)));
        assert_eq!(aaa(-10_001), None);
    }

    /// A kept name's forecast holds more of it than its hedge alone, and the solve never keeps it past the book.
    #[test]
    fn test_a_kept_field_adds_to_its_hedge_up_to_the_book() {
        let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
        let units = |value| {
            kept_beside(priced(90, 100_000), short, kept(value, 0))
                .target()
                .holdings()[&symbol("AAA")]
                .shares()
                .units()
        };
        assert_eq!(units(0), 90_000_000);
        assert_eq!(units(1_000), 92_580_480);
        assert_eq!(units(10_000), 100_000_000);
        assert_eq!(units(1_000_000_000), 100_000_000);
    }

    /// A kept name's field is its forecast alone, so one of half a cent keeps part of it beside an uncorrelated partner
    /// rather than selling it all to save the exit it pays either way; a one-cent exit charged on each share sold keeps
    /// more of it.
    #[test]
    fn test_a_kept_field_under_its_exit_cost_still_keeps() {
        let units = |exit| {
            kept_beside(priced(0, 100_000), whole(100), kept(5_000, exit))
                .target()
                .holdings()[&symbol("AAA")]
                .shares()
                .units()
        };
        assert_eq!(units(0), 12_902_400);
        assert_eq!(units(10_000), 38_707_200);
        // Non-multiples of 5 exercise ceiling rounding on reduction (`-step(-reduction)`) and Euclidean floor on
        // negative fields (`checked_div_euclid`), and negative fields clearing or short of exit behave as priced.
        assert_eq!(units(2), 12_907_561);
        let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
        let flat = Holding::Long(Shares::default());
        let tied = kept_beside(priced(100, 100_000), short, kept(-1, 1));
        assert_eq!(
            tied.target().holdings()[&symbol("AAA")].shares().units(),
            100_000_000
        );
        assert!(tied.cuts().is_empty(), "{tied:?}");
        let negative_kept = kept_beside(priced(0, 100_000), whole(100), kept(-5_000, 10_000));
        assert_eq!(
            negative_kept.target().holdings()[&symbol("AAA")]
                .shares()
                .units(),
            12_902_400
        );
        let negative_clearing = kept_beside(priced(0, 100_000), whole(100), kept(-15_000, 10_000));
        assert_eq!(
            negative_clearing.target().holdings().get(&symbol("AAA")),
            None
        );
        // A kept name whose loss clears its exit (so uncoupled places it flat) is still raised back above flat when
        // hedging a correlated short, journaling `Cut::Coupled` from flat.
        let hedged_back = kept_beside(priced(90, 100_000), short, kept(-20_000, 10_000));
        assert_eq!(
            hedged_back.target().holdings().get(&symbol("AAA")),
            Some(&Holding::Long(Shares::from_units(64_195_200))),
            "{hedged_back:?}"
        );
        assert_eq!(
            hedged_back.cuts(),
            [Cut::Coupled {
                symbol: symbol("AAA"),
                wanted: flat,
                kept: Holding::Long(Shares::from_units(64_195_200)),
            }]
        );
        // Under declared couplings, `Solver::Clip` and `Solver::Quadratic` agree on `Field::Kept` whether clearing or
        // not.
        for value in [-10_000, -10_001] {
            let book = Book::reported(
                Cash::from_units(20_000 * DOLLAR),
                [(symbol("AAA"), Position::from_units(100_000_000))],
            );
            let energy = Energy::assemble([
                Term::Couplings(Couplings::Declared),
                Term::Field {
                    symbol: symbol("AAA"),
                    field: kept(value, 10_000),
                },
            ])
            .unwrap();
            let problem = problem(
                &limits(100_000, 50_000),
                open(),
                &book,
                Objective::Joint(energy),
                &Venue::Unrestricted,
            );
            assert_eq!(
                Solver::Clip.solve(&problem),
                Solver::Quadratic.solve(&problem),
                "value={value}"
            );
        }
    }

    /// A kept name with no variance carries no risk, so a field whose loss does not clear its exit keeps all the book
    /// holds, as an entry's clearing field takes its room's end; one whose loss clears it lets it go.
    #[test]
    fn test_a_kept_name_without_variance_keeps_the_book_on_its_field() {
        let covariance = Covariance::new(
            NAMES.iter().map(|raw| symbol(raw)).collect(),
            (0..NAMES.len() * NAMES.len())
                .map(|index| match index {
                    0..4 | 4 | 8 | 12 => 0,
                    _ if index % (NAMES.len() + 1) == 0 => 2_500_000_000,
                    _ => 0,
                })
                .collect(),
        )
        .unwrap();
        let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
        let aaa = |value| {
            kept_beside(
                priced_over(covariance.clone(), 100_000),
                short,
                kept(value, 1_000),
            )
            .target()
            .holdings()
            .get(&symbol("AAA"))
            .copied()
        };
        assert_eq!(aaa(10_000), Some(whole(100)));
        assert_eq!(aaa(-1_000), Some(whole(100)));
        assert_eq!(aaa(-1_001), None);
    }

    /// A kept short hedging a long keeps part of the book's short, its side carried through the relaxation.
    #[test]
    fn test_a_kept_short_declines_part_of_its_reduction() {
        let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
        let solution = kept_at(
            priced(90, 100_000),
            (short, whole(100)),
            kept(0, 0),
            10_000_000,
            50_000,
        );
        assert_eq!(
            solution.target().holdings().get(&symbol("AAA")),
            Some(&Holding::short(Shares::whole(90).unwrap()).unwrap()),
            "{solution:?}"
        );
    }

    /// A kept name the book holds past its per-name limit is kept no further than the limit, journaling `Cut::PerName`.
    #[test]
    fn test_a_kept_name_stops_at_its_per_name_limit() {
        let solution = kept_at(
            priced(90, 100_000),
            (whole(1_000), Holding::Long(Shares::default())),
            kept(1_000_000_000, 0),
            10_000_000,
            5_000,
        );
        assert_eq!(
            solution.target().holdings().get(&symbol("AAA")),
            Some(&whole(500)),
            "{solution:?}"
        );
        assert_eq!(
            solution.cuts(),
            [Cut::PerName {
                symbol: symbol("AAA"),
                wanted: whole(1_000),
                kept: whole(500),
            }]
        );
    }

    /// A kept name relaxed below the book whose positive worth rounds under a share's unit is placed flat, never on the
    /// side opposite its book.
    #[test]
    fn test_a_kept_name_relaxed_to_nothing_lands_flat() {
        // At $100,000 a share, a 1-millionth field steps to 2 millionths of worth (> 0), which rounds down to 0 share
        // units through the sub-unit share-rounding arm; at 100,000 millionths it keeps 2 share units.
        let sub_unit = kept_at(
            priced(0, 500_000),
            (whole(1), Holding::Long(Shares::default())),
            kept(1, 0),
            100_000_000_000,
            200_000,
        );
        assert_eq!(
            sub_unit.target().holdings().get(&symbol("AAA")),
            None,
            "{sub_unit:?}"
        );
        let kept_two = kept_at(
            priced(0, 500_000),
            (whole(1), Holding::Long(Shares::default())),
            kept(100_000, 0),
            100_000_000_000,
            200_000,
        );
        assert_eq!(
            kept_two.target().holdings().get(&symbol("AAA")),
            Some(&Holding::Long(Shares::from_units(2))),
            "{kept_two:?}"
        );
    }

    /// An untraded kept name whose loss clears its exit stays held at the book and journals `Cut::Untraded` wanting flat.
    #[test]
    fn test_an_untraded_kept_name_clearing_its_exit_journals_untraded_cut() {
        use crate::common::fold::halt::HaltSignal;
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("AAA"), Position::from_units(100_000_000))],
        );
        let energy = Energy::assemble([
            Term::Couplings(Couplings::Declared),
            Term::Field {
                symbol: symbol("AAA"),
                field: kept(-50_000, 10_000),
            },
        ])
        .unwrap();
        let read = TradabilityRead::new(
            BTreeMap::from([(symbol("AAA"), Tradability::Fractionable)]),
            BTreeMap::new(),
        );
        let halted = BTreeMap::from([(symbol("AAA"), HaltSignal::Condition)]);
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        let clearing_problem = problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &venue,
        );
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&clearing_problem);
            assert_eq!(
                solution.target().holdings().get(&symbol("AAA")),
                Some(&whole(100)),
                "{solver:?}: {solution:?}"
            );
            assert_eq!(
                solution.cuts(),
                [Cut::Untraded {
                    symbol: symbol("AAA"),
                    wanted: whole(0),
                    held: Position::from_units(100_000_000),
                    cause: Untraded::Halted {
                        signal: HaltSignal::Condition,
                    },
                }],
                "{solver:?}: {solution:?}"
            );
        }
        // An untraded kept name that does not clear its exit (`Placement::RoomEnd`) wants what it holds: no cut.
        let non_clearing = Energy::assemble([
            Term::Couplings(Couplings::Declared),
            Term::Field {
                symbol: symbol("AAA"),
                field: kept(-5_000, 10_000),
            },
        ])
        .unwrap();
        let kept_problem = problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(non_clearing),
            &venue,
        );
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&kept_problem);
            assert_eq!(
                solution.target().holdings().get(&symbol("AAA")),
                Some(&whole(100))
            );
            assert!(solution.cuts().is_empty(), "{solver:?}: {solution:?}");
        }
        // An untraded priced entry inside its transition (`Placement::Book`) on a flat book still records
        // `Cut::Untraded` naming its room-end want (`whole(100)`).
        let flat_book = Book::funded(Cash::from_units(20_000 * DOLLAR));
        let inside_entry = Energy::assemble([
            Term::Couplings(Couplings::Declared),
            Term::Field {
                symbol: symbol("AAA"),
                field: field(whole(100), 5_000),
            },
            Term::Transition {
                symbol: symbol("AAA"),
                cost: PerShare::from_millionths(10_000).unwrap(),
            },
        ])
        .unwrap();
        let entry_problem = problem(
            &limits(100_000, 50_000),
            open(),
            &flat_book,
            Objective::Joint(inside_entry),
            &venue,
        );
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&entry_problem);
            assert_eq!(solution.target().holdings().get(&symbol("AAA")), None);
            assert_eq!(
                solution.cuts(),
                [Cut::Untraded {
                    symbol: symbol("AAA"),
                    wanted: whole(100),
                    held: Position::from_units(0),
                    cause: Untraded::Halted {
                        signal: HaltSignal::Condition,
                    },
                }],
                "{solver:?}: {solution:?}"
            );
        }
    }

    /// A holding the solve cannot move and the covariance has no row for leaves the book's risk unpriced, so the priced
    /// solve adds no exposure and names the holding, rather than price the rest without it.
    #[test]
    fn test_a_frozen_holding_the_covariance_misses_adds_no_exposure() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("EEE"), Position::from_units(5_000_000))],
        );
        let energy = energy(&[("AAA", whole(10), 10_000, 0)], priced(0, 100_000));
        let read = TradabilityRead::new(
            BTreeMap::from([
                (symbol("AAA"), Tradability::Fractionable),
                (symbol("EEE"), Tradability::Untradable),
            ]),
            BTreeMap::new(),
        );
        let halted = BTreeMap::new();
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
            &Target::new(BTreeMap::from([(symbol("EEE"), whole(5))]))
        );
        assert_eq!(
            solution.cuts(),
            [
                Cut::Untraded {
                    symbol: symbol("EEE"),
                    wanted: whole(0),
                    held: Position::from_units(5_000_000),
                    cause: Untraded::Untradable,
                },
                Cut::Uncoupled {
                    cause: Uncoupled::Uncovered {
                        symbol: symbol("EEE")
                    }
                },
            ]
        );
    }

    /// A temperature derived from an absurd equity takes a coupled step past the integer range, so the priced solve
    /// refuses to relax, says so, and adds no exposure, rather than pin a saturated value silently.
    #[test]
    fn test_a_relax_past_the_integer_range_adds_no_exposure() {
        let couplings = Couplings::Priced {
            covariance: covariance(50),
            temperature: Temperature::derived(
                SharpeHundredths::new(50),
                Cash::from_units(i128::MAX),
            )
            .unwrap(),
            horizon: HorizonScale::day(),
            net: band(100_000),
        };
        let energy = energy(&[("AAA", whole(10), 10_000, 0)], couplings);
        let solution = Solver::Quadratic.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &funded(),
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(solution.target(), &Target::default());
        assert_eq!(
            solution.cuts(),
            [Cut::Uncoupled {
                cause: Uncoupled::BeyondRange
            }]
        );
    }

    /// A gross cut beside a frozen long keeps the net band: $60 frozen long, $40 more long and $100 short wanted at a
    /// $10 band and a $120 gross limit keep $50 short and no added long, where scaling both sides alike left $37 net.
    #[test]
    fn test_the_gross_limit_keeps_the_net_band_beside_a_frozen_holding() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("AAA"), Position::from_units(6_000_000))],
        );
        let short = |count| Holding::short(Shares::whole(count).unwrap()).unwrap();
        let energy = energy(
            &[("BBB", whole(4), 10_000, 0), ("CCC", short(10), 10_000, 0)],
            priced(0, 10),
        );
        let read = TradabilityRead::new(
            BTreeMap::from([
                (symbol("AAA"), Tradability::Untradable),
                (symbol("BBB"), Tradability::Fractionable),
                (symbol("CCC"), Tradability::Fractionable),
            ]),
            BTreeMap::from([(symbol("CCC"), Shortability::EasyToBorrow)]),
        );
        let halted = BTreeMap::new();
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        let solution = Solver::Clip.solve(&problem(
            &limits(120, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &venue,
        ));
        assert_eq!(
            solution.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), whole(6)),
                (symbol("CCC"), short(5)),
            ]))
        );
        assert_eq!(
            solution.cuts()[1..],
            [Cut::Gross {
                wanted: Cash::from_units(200 * DOLLAR)
            }]
        );
    }

    /// A short truncated to whole shares is met by the longs scaled after it: ten long and ten short at $10 under a
    /// $150 gross limit and a $1 band keep 7.1 long against 7 short, where 7.5 long left $5 net.
    #[test]
    fn test_the_longs_are_scaled_against_the_shorts_truncation() {
        let short = Holding::short(Shares::whole(10).unwrap()).unwrap();
        let energy = energy(
            &[("AAA", whole(10), 10_000, 0), ("BBB", short, 10_000, 0)],
            priced(0, 1),
        );
        let solution = Solver::Clip.solve(&problem(
            &limits(150, 50_000),
            open(),
            &funded(),
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(
            solution.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), long(7_100_000)),
                (
                    symbol("BBB"),
                    Holding::short(Shares::whole(7).unwrap()).unwrap()
                ),
            ]))
        );
        assert_eq!(
            solution.cuts(),
            [Cut::Gross {
                wanted: Cash::from_units(200 * DOLLAR)
            }]
        );
    }

    /// A whole-shares name barred for its loss and held at 2.5 shares sells its two whole shares and keeps the half,
    /// rather than going flat by a fractional sell the guard would hold.
    #[test]
    fn test_an_excluded_whole_shares_name_is_sold_whole() {
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("AAA"), Position::from_units(2_500_000))],
        );
        let limits = Limits::new(
            Cash::from_units(100_000 * DOLLAR),
            Cash::from_units(50_000 * DOLLAR),
            Cash::from_units(1_000_000 * DOLLAR),
            Cash::from_units(DOLLAR),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let mut losses = NameLosses::open(&book, |_| Price::from_ticks(20_000_000).ok()).unwrap();
        losses.bar(&limits, ten_dollars);
        let read = TradabilityRead::new(
            BTreeMap::from([(symbol("AAA"), Tradability::WholeSharesOnly)]),
            BTreeMap::new(),
        );
        let halted = BTreeMap::new();
        let venue = Venue::Read {
            tradability: &read,
            halted: &halted,
        };
        let wanted = Target::new(BTreeMap::from([(symbol("AAA"), long(2_500_000))]));
        let problem = formulate(
            &limits,
            open(),
            book.value(ten_dollars).unwrap(),
            &book,
            Ok(&losses),
            ten_dollars,
            wanted,
            &venue,
        )
        .unwrap();
        for solver in [Solver::Clip, Solver::Quadratic] {
            let solution = solver.solve(&problem);
            assert_eq!(
                solution.target(),
                &Target::new(BTreeMap::from([(symbol("AAA"), long(500_000))])),
                "{solver}"
            );
            assert_eq!(
                solution.cuts(),
                [
                    Cut::PerNameLoss {
                        symbol: symbol("AAA"),
                        wanted: long(2_500_000),
                        loss: Cash::from_units(25 * DOLLAR),
                    },
                    Cut::WholeShares {
                        symbol: symbol("AAA"),
                        wanted: long(0),
                        kept: long(500_000),
                    },
                ]
            );
        }
    }

    /// Two longs whose returns move together carry more risk than one long hedged by a short, so the priced solve
    /// lowers the pair of longs further, and journals each lowered name as coupled. A field of 1 cent a share at $10
    /// steps `0.01 x 1e12 x 8.064e15 / (2 x 6.25e6 x 2.5e9 x 1e7)` millionths, $258.048 of worth; the alike pair's
    /// fixed point is that over `1 + 0.9`, $135.81 or 13.58 shares each, and the hedged pair's lies past both rooms.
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
        assert_eq!(
            alike
                .target()
                .holdings()
                .values()
                .copied()
                .collect::<Vec<_>>(),
            [
                Holding::Long(Shares::from_units(13_581_473)),
                Holding::Long(Shares::from_units(13_581_474))
            ]
        );
        let declared = held(Couplings::Declared, whole(100));
        assert_eq!(units(&declared, "AAA"), 100_000_000);
        assert_eq!(
            declared.relaxation(),
            SinceSchema::Recorded(Relaxation::Skipped)
        );
        assert_eq!(
            alike.relaxation(),
            SinceSchema::Recorded(Relaxation::Converged { sweeps: 85 })
        );
        assert_eq!(
            hedged.relaxation(),
            SinceSchema::Recorded(Relaxation::Converged { sweeps: 1 })
        );
        let mut legacy = serde_json::to_value(&alike).unwrap();
        legacy.as_object_mut().unwrap().remove("relaxation");
        let read: Solution = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(read.relaxation(), SinceSchema::Predated);
        assert_eq!(serde_json::to_value(&read).unwrap(), legacy);
    }

    /// A hedged pair priced at a temperature high enough to hold both names inside their rooms converges at a
    /// correlation of 90 hundredths, which the whole-book Jacobi step left capped, but at 99 it contracts by under a
    /// fiftieth a sweep, so the relaxation stops at the cap and journals it as capped.
    #[test]
    fn test_a_relaxation_stopped_by_the_cap_is_journaled_capped() {
        let relaxed = |correlation| {
            let couplings = Couplings::Priced {
                covariance: covariance(correlation),
                temperature: Temperature::derived(
                    SharpeHundredths::new(2_000),
                    Cash::from_units(20_000 * DOLLAR),
                )
                .unwrap(),
                horizon: HorizonScale::day(),
                net: band(100_000),
            };
            let short = Holding::short(Shares::whole(100).unwrap()).unwrap();
            let energy = energy(
                &[("AAA", whole(100), 10_000, 0), ("BBB", short, 10_000, 0)],
                couplings,
            );
            Solver::Quadratic
                .solve(&problem(
                    &limits(100_000, 50_000),
                    open(),
                    &funded(),
                    Objective::Joint(energy),
                    &Venue::Unrestricted,
                ))
                .relaxation()
        };
        assert_eq!(
            relaxed(90),
            SinceSchema::Recorded(Relaxation::Converged { sweeps: 92 })
        );
        assert_eq!(
            relaxed(99),
            SinceSchema::Recorded(Relaxation::Capped { sweeps: 256 })
        );
    }

    /// A name of no variance beside a coupled one keeps where its own field placed it, the whole room rather than the
    /// book's 20 shares, never moved by a relaxation it carries no risk into; the coupled name, alone in the
    /// covariance, rests at its bare field of $258.048, 25.8048 shares.
    #[test]
    fn test_a_name_without_variance_keeps_its_own_placement() {
        let mut entries = vec![0; NAMES.len() * NAMES.len()];
        entries[NAMES.len() + 1] = 2_500_000_000;
        let couplings = Couplings::Priced {
            covariance: Covariance::new(NAMES.iter().map(|raw| symbol(raw)).collect(), entries)
                .unwrap(),
            temperature: Temperature::derived(
                SharpeHundredths::new(50),
                Cash::from_units(20_000 * DOLLAR),
            )
            .unwrap(),
            horizon: HorizonScale::day(),
            net: band(100_000),
        };
        let book = Book::reported(
            Cash::from_units(20_000 * DOLLAR),
            [(symbol("AAA"), Position::from_units(20_000_000))],
        );
        let energy = energy(
            &[
                ("AAA", whole(100), 10_000, 0),
                ("BBB", whole(100), 10_000, 0),
            ],
            couplings,
        );
        let solution = Solver::Quadratic.solve(&problem(
            &limits(100_000, 50_000),
            open(),
            &book,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        ));
        assert_eq!(
            solution
                .target()
                .holdings()
                .values()
                .copied()
                .collect::<Vec<_>>(),
            [whole(100), Holding::Long(Shares::from_units(25_804_800))]
        );
        assert!(matches!(
            solution.relaxation(),
            SinceSchema::Recorded(Relaxation::Converged { .. })
        ));
    }

    /// Each way a relaxation ends, pinned so a rename shows up as a changed wire format, and read back as written.
    #[test]
    fn test_relaxation_encodes_to_its_wire_format() {
        let encodings = [
            (Relaxation::Skipped, r#""skipped""#),
            (
                Relaxation::Converged { sweeps: 2 },
                r#"{"converged":{"sweeps":2}}"#,
            ),
            (
                Relaxation::Capped { sweeps: 256 },
                r#"{"capped":{"sweeps":256}}"#,
            ),
        ];
        for (relaxation, encoded) in encodings {
            assert_eq!(serde_json::to_string(&relaxation).unwrap(), encoded);
            assert_eq!(
                serde_json::from_str::<SinceSchema<Relaxation>>(encoded).unwrap(),
                SinceSchema::Recorded(relaxation)
            );
        }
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
        let joint_energy = Energy::assemble([
            Term::Couplings(Couplings::Declared),
            Term::Field {
                symbol: symbol("AAA"),
                field: kept(0, 10_000),
            },
        ])
        .unwrap();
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
            let joint_solution = solver.solve(&problem(
                &limits(100_000, 50_000),
                SessionPhase::AfterClose,
                &book,
                Objective::Joint(joint_energy.clone()),
                &venue,
            ));
            assert_eq!(
                joint_solution.target(),
                &Target::new(BTreeMap::from([(symbol("AAA"), whole(5))]))
            );
            assert_eq!(
                joint_solution.cuts(),
                [
                    Cut::OutsideTradingWindow {
                        phase: SessionPhase::AfterClose,
                    },
                    Cut::Untraded {
                        symbol: symbol("AAA"),
                        wanted: whole(5),
                        held: Position::from_units(5_000_000),
                        cause: Untraded::Unread,
                    },
                ],
                "{solver:?}: {joint_solution:?}"
            );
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

    /// A book of fractional longs and shorts, whole or not, as fills and corporate actions may leave it.
    fn arbitrary_book() -> impl Strategy<Value = Book> {
        prop::collection::btree_map(
            prop::sample::select(NAMES.to_vec()).prop_map(symbol),
            prop_oneof![
                (0_i128..=300_000_000).prop_map(Position::from_units),
                (1_i128..=300).prop_map(|count| Position::from_units(-count * 1_000_000)),
                (1_i128..=300_000_000).prop_map(|units| Position::from_units(-units)),
            ],
            0..=4,
        )
        .prop_map(|positions| Book::reported(Cash::from_units(20_000 * DOLLAR), positions))
    }

    /// Each name's tradability, borrow and halt drawn from `tradabilities` and `borrows`, one entry a name.
    fn read_of(
        tradabilities: &[u8],
        borrows: &[u8],
    ) -> (TradabilityRead, BTreeMap<Symbol, HaltSignal>) {
        let mut readings = BTreeMap::new();
        let mut shortability = BTreeMap::new();
        let mut halted = BTreeMap::new();
        for ((raw, tradability), borrow) in NAMES.iter().zip(tradabilities).zip(borrows) {
            match tradability {
                0 => {
                    readings.insert(symbol(raw), Tradability::Fractionable);
                }
                1 => {
                    readings.insert(symbol(raw), Tradability::WholeSharesOnly);
                }
                2 => {
                    readings.insert(symbol(raw), Tradability::Untradable);
                }
                3 => {
                    halted.insert(symbol(raw), HaltSignal::QuoteGap);
                    readings.insert(symbol(raw), Tradability::Fractionable);
                }
                4.. => {}
            }
            match borrow {
                0 => {
                    shortability.insert(symbol(raw), Shortability::EasyToBorrow);
                }
                1 => {
                    shortability.insert(symbol(raw), Shortability::HardToBorrow);
                }
                2 => {
                    shortability.insert(symbol(raw), Shortability::Unshortable);
                }
                3.. => {}
            }
        }
        (TradabilityRead::new(readings, shortability), halted)
    }

    /// Wants as a field-only strategy's terms: each field worth `value`, its transition `below` hundredths of that,
    /// couplings none.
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
        /// A kept name hedging a short partner it moves with keeps strictly more than it does beside an uncorrelated
        /// one, where the relaxation converges.
        #[test]
        fn property_a_kept_hedge_keeps_more_than_it_would_alone(
            value in 1_i64..=1_000,
            partner in 50_u64..=100,
            correlation in 50_i64..=99,
        ) {
            let short = Holding::short(Shares::whole(partner).unwrap()).unwrap();
            let units = |solution: &Solution| {
                solution.target().holdings().get(&symbol("AAA")).map_or(0, |holding| holding.position().units())
            };
            let hedged = kept_beside(priced(correlation, 100_000), short, kept(value, 0));
            let alone = kept_beside(priced(0, 100_000), short, kept(value, 0));
            prop_assert!(units(&hedged) > units(&alone), "{hedged:?} {alone:?}");
            prop_assert!(
                matches!(alone.relaxation(), SinceSchema::Recorded(Relaxation::Converged { .. })),
                "{alone:?}"
            );
        }

        /// A kept name (long or short) lands between flat and what the book holds, on the book's side, whatever its
        /// field, its reduction, its partner and their correlation, under limits no book here reaches; and a dearer
        /// reduction keeps no less of it.
        #[test]
        fn property_a_kept_name_stays_between_flat_and_the_book(
            long_book in prop::bool::ANY,
            value in -1_000_000_i64..=1_000_000,
            reduction in 0_i64..=1_000_000,
            dearer in 0_i64..=1_000_000,
            partner in -100_i128..=100,
            correlation in -99_i64..=99,
        ) {
            let first = match long_book {
                true => whole(100),
                false => Holding::short(Shares::whole(100).unwrap()).unwrap(),
            };
            let count = u64::try_from(partner.unsigned_abs()).unwrap();
            let second = match partner < 0 {
                true => Holding::short(Shares::whole(count).unwrap()).unwrap(),
                false => whole(count),
            };
            let magnitude = |reduction| {
                let solution = kept_at(
                    priced(correlation, 100_000),
                    (first, second),
                    kept(value, reduction),
                    10_000_000,
                    50_000,
                );
                solution
                    .target()
                    .holdings()
                    .get(&symbol("AAA"))
                    .map_or(0, |holding| {
                        let units = holding.position().units();
                        match long_book {
                            true => units,
                            false => -units,
                        }
                    })
            };
            let kept_units = magnitude(reduction);
            prop_assert!((0..=100_000_000).contains(&kept_units), "{kept_units}");
            prop_assert!(
                magnitude(reduction + dearer) >= kept_units,
                "{} < {kept_units}",
                magnitude(reduction + dearer)
            );
        }

        /// With couplings declared none the two solvers agree, target and cuts, over books, fields, transitions, limits,
        /// phases and venues; and where every field clears its transition, both solve as the nearest objective to the
        /// wants does.
        #[test]
        fn property_a_field_only_energy_solves_as_nearest(
            wants in arbitrary_wants(),
            book in arbitrary_book(),
            below in 0_i64..=200,
            gross in 1_i128..=20_000,
            per_name in 1_i128..=10_000,
            trading in prop::bool::ANY,
            tradabilities in prop::collection::vec(0_u8..=4, 4),
            borrows in prop::collection::vec(0_u8..=3, 4),
        ) {
            let phase = match trading {
                true => open(),
                false => SessionPhase::AfterClose,
            };
            let limits = limits(gross, per_name);
            let (read, halted) = read_of(&tradabilities, &borrows);
            let venue = Venue::Read { tradability: &read, halted: &halted };
            let energy = field_only(&wants, below);
            let joint = problem(&limits, phase, &book, Objective::Joint(energy.clone()), &venue);
            let quadratic = Solver::Quadratic.solve(&joint);
            prop_assert_eq!(&Solver::Clip.solve(&joint), &quadratic);
            if below < 100 && wants.values().all(|(_, value)| *value > 0) {
                let nearest = Solver::Clip.solve(&problem(&limits, phase, &book, energy.wanted(&book), &venue));
                prop_assert_eq!(&quadratic, &nearest);
            }
        }

        /// A transition that costs nothing under a field worth something, and priced couplings with no covariance under
        /// a band no book reaches, each leave the solution as it was: a term of zero weight is the identity.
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
                .map(|(symbol, (wanted, value))| Term::Field {
                    symbol: symbol.clone(),
                    field: field(*wanted, (*value).max(1)),
                })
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
                temperature: Temperature::derived(SharpeHundredths::new(50), Cash::from_units(20_000 * DOLLAR)).unwrap(),
                horizon: HorizonScale::day(),
                net: band(1_000_000),
            };
            let declared = solve(assemble(with_couplings(Couplings::Declared)));
            let unweighted = solve(assemble(with_couplings(zero)));
            prop_assert_eq!(&unweighted, &declared);
        }

        /// Whatever the fields, couplings, book and session, the priced solve breaks no hard cut: a name that cannot
        /// trade, or a whole-shares name held at a fractional short, is held where the book holds it to whole shares
        /// toward flat, a short grows only on an easy borrow, a whole-shares name trades whole shares, no name passes
        /// its want but by a whole-shares name's fraction, and whenever the book's frozen part lies inside the
        /// constraints so does the rest within a share of each whole-shares name on every dollar bound, the net band
        /// within a share of each short name besides.
        #[test]
        fn property_the_quadratic_solver_never_breaks_a_hard_cut(
            wants in arbitrary_wants(),
            kept_flags in prop::collection::vec(prop::bool::ANY, 4),
            kept_exits in prop::collection::vec(0_i64..=20_000, 4),
            book in arbitrary_book(),
            gross in 1_i128..=20_000,
            per_name in 1_i128..=10_000,
            net in 1_i128..=20_000,
            correlation in 0_i64..=100,
            tradabilities in prop::collection::vec(0_u8..=4, 4),
            borrows in prop::collection::vec(0_u8..=3, 4),
        ) {
            let (read, halted) = read_of(&tradabilities, &borrows);
            let venue = Venue::Read { tradability: &read, halted: &halted };
            let mut terms = vec![Term::Couplings(priced(correlation, net))];
            let mut kept_symbols = BTreeSet::new();
            for ((raw, keep_it), exit) in NAMES.iter().zip(&kept_flags).zip(&kept_exits) {
                let name = symbol(raw);
                if let Some((wanted, value)) = wants.get(&name) {
                    if *keep_it && book.position(&name).units() != 0 {
                        kept_symbols.insert(name.clone());
                        terms.push(Term::Field {
                            symbol: name,
                            field: kept(*value - 10_000, *exit),
                        });
                    } else {
                        terms.push(Term::Field { symbol: name, field: field(*wanted, *value) });
                    }
                }
            }
            let energy = Energy::assemble(terms).unwrap();
            let problem = problem(&limits(gross, per_name), open(), &book, Objective::Joint(energy), &venue);
            let solution = Solver::Quadratic.solve(&problem);
            let target = solution.target();
            let share = 1_000_000_i128;
            let truncated = |held: i128| match held < 0 {
                true => held + (-held).rem_euclid(share),
                false => held,
            };
            let mut frozen = BTreeMap::new();
            let (mut whole_names, mut short_names) = (0_u128, 0_u128);
            for raw in NAMES {
                let name = symbol(raw);
                let held = book.position(&name).units();
                let got = target.holdings().get(&name).map_or(0, |holding| holding.position().units());
                short_names += u128::from(got < 0);
                match problem.trading(&name) {
                    Trading::Untraded(_) => {
                        prop_assert_eq!(got, truncated(held));
                        if let Some(holding) = target.holdings().get(&name) {
                            frozen.insert(name.clone(), *holding);
                        }
                    }
                    Trading::Traded { whole, borrow } => {
                        let wanted = match kept_symbols.contains(&name) {
                            true => truncated(held),
                            false => wants.get(&name).map_or(0, |(holding, _)| holding.position().units()),
                        };
                        if got < 0 && borrow != Some(Shortability::EasyToBorrow) {
                            prop_assert!(got >= truncated(held).min(0));
                        }
                        match whole {
                            true => {
                                whole_names += 1;
                                prop_assert_eq!((got - held).rem_euclid(share), 0);
                                let within = got.signum() * wanted.signum() >= 0 && got.abs() <= wanted.abs();
                                let fraction = got.abs() < share && got.signum() * held.signum() >= 0;
                                prop_assert!(within || fraction, "{got} {wanted} {held}");
                            }
                            false => {
                                prop_assert!(got.signum() * wanted.signum() >= 0 && got.abs() <= wanted.abs());
                            }
                        }
                    }
                }
            }
            let frozen = Target::new(frozen);
            let constraints = problem.constraints();
            if constraints.admits(&frozen, ten_dollars) == Ok(true) {
                let ten = Price::from_ticks(10_000_000).unwrap();
                let dollar_share = 10_000_000 * 1_000_000_u128;
                let worth = |holding: &Holding| u128::from(holding.shares().units()) * 10_000_000;
                for holding in target.holdings().values() {
                    prop_assert!(constraints.most(ten).is_none_or(|most| u128::from(holding.shares().units()) <= most + 1_000_000));
                }
                let gross: u128 = target.holdings().values().map(worth).sum();
                prop_assert!(constraints.gross().is_none_or(|limit| gross <= limit + dollar_share * whole_names));
                let net: i128 = target.holdings().values().map(|holding| holding.position().units() * 10_000_000).sum();
                let band = constraints.net().expect("priced couplings set a net band");
                let slack = dollar_share * (whole_names + short_names);
                prop_assert!(net.unsigned_abs() <= band + slack, "{net} {band}");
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
