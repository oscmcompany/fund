//! The field fitted to the book's outcome through the solver: which names a solve left free to move, the realized
//! energy of its ground state as the loss, and that loss's gradient in each free name's field.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use crate::common::cost::PerShare;
use crate::common::cost::impact::{ImpactTerm, leg_cost};
use crate::common::covariance::{Covariance, SQUARED_RETURN_SCALE};
use crate::common::energy::{Couplings, Energy, Field, RiskPriceRefusal};
use crate::common::journal::SinceSchema;
use crate::common::laboratory::residual::SimpleReturn;
use crate::common::learning::matrix::{Cholesky, Unfactored, Weight, WeightRefusal};
use crate::common::learning::ridge::{CoupledInstant, CoupledShape};
use crate::common::market::{PRICE_SCALE, Price, SHARE_SCALE, Shares, Symbol};
use crate::common::problem::{Objective, Problem};
use crate::common::risk::Cut;
use crate::common::solver::{Relaxation, Solution};
use crate::common::strategy::{Holding, Target};

#[cfg(test)]
mod oracle;

/// What a solve left each name free to do: the names the couplings last moved strictly inside their rooms and off any
/// book's holding a cost kinks, the names a cut or a coupled move to an edge held, the cuts that scaled or stopped the
/// whole book, and how the relaxation ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveSet {
    free: BTreeSet<Symbol>,
    pinned: BTreeMap<Symbol, Cut>,
    scaled: Vec<Cut>,
    stopped: Option<Cut>,
    relaxation: SinceSchema<Relaxation>,
}

impl ActiveSet {
    /// Read in the order the solver pushed `solution`'s cuts, a later cut on a name overriding an earlier: a coupled
    /// move frees its name unless it stopped at flat, at the end of the room `problem`'s fields and the per-name cuts
    /// left, or at the book's holding where a transition or reduction cost kinks the energy; a per-name cut pins it,
    /// rounding to whole shares leaves it as it was, the gross and net limits scale the book, and the trading window,
    /// the loss limit and unpriced couplings stop it, freeing no name.
    pub fn of(problem: &Problem, solution: &Solution) -> Self {
        let energy = match problem.objective() {
            Objective::Joint(energy) => energy,
            // A nearest target is solved under declared couplings, which move no name.
            Objective::Nearest(_) => {
                return Self::of_cuts(
                    solution.cuts(),
                    BTreeMap::new(),
                    |_, _| false,
                    solution.relaxation(),
                );
            }
        };
        let rooms = energy
            .wanted_for(|symbol| problem.held(symbol))
            .holdings()
            .clone();
        let kinked = |symbol: &Symbol, kept: Holding| {
            kept.position() == problem.held(symbol)
                && (energy.transition(symbol) > PerShare::ZERO
                    || reduction(energy, symbol) > PerShare::ZERO)
        };
        Self::of_cuts(solution.cuts(), rooms, kinked, solution.relaxation())
    }

    /// The solver pushes every room cut before the couplings move a name, so a cut that pins one never meets it free.
    fn of_cuts(
        cuts: &[Cut],
        mut rooms: BTreeMap<Symbol, Holding>,
        kinked: impl Fn(&Symbol, Holding) -> bool,
        relaxation: SinceSchema<Relaxation>,
    ) -> Self {
        let mut free = BTreeSet::new();
        let mut pinned = BTreeMap::new();
        let mut scaled = Vec::new();
        let mut stopped = None;
        for cut in cuts {
            let held = match cut {
                Cut::Coupled { symbol, kept, .. } => {
                    let edge = kept.shares().is_zero()
                        || rooms.get(symbol) == Some(kept)
                        || kinked(symbol, *kept);
                    match edge {
                        true => Some(symbol),
                        false => {
                            pinned.remove(symbol);
                            free.insert(symbol.clone());
                            None
                        }
                    }
                }
                Cut::PerName { symbol, kept, .. } | Cut::Unborrowable { symbol, kept, .. } => {
                    rooms.insert(symbol.clone(), *kept);
                    Some(symbol)
                }
                Cut::Unpriced { symbol, .. }
                | Cut::PerNameLoss { symbol, .. }
                | Cut::Untraded { symbol, .. } => Some(symbol),
                // A short's trade rounded to whole shares moves it by under a share, leaving a free name free.
                Cut::WholeShares { .. } => None,
                Cut::Gross { .. } | Cut::Net { .. } => {
                    scaled.push(cut.clone());
                    None
                }
                Cut::OutsideTradingWindow { .. }
                | Cut::LossLimit { .. }
                | Cut::Uncoupled { .. } => {
                    stopped = Some(cut.clone());
                    None
                }
            };
            if let Some(symbol) = held {
                pinned.insert(symbol.clone(), cut.clone());
            }
        }
        if stopped.is_some() {
            free.clear();
        }
        Self {
            free,
            pinned,
            scaled,
            stopped,
            relaxation,
        }
    }

    /// Whether the solve is the ground state the gradient and the coupled fit assume: refused when a limit scaled the
    /// book, when the relaxation stopped at its cap, or when the solution predates recording how it ended; a converged
    /// or skipped relaxation passes, a skipped one having freed no name.
    fn ground_state(&self) -> Result<(), BookNetRefusal> {
        if let Some(cut) = self.scaled.first() {
            return Err(BookNetRefusal::Scaled { cut: cut.clone() });
        }
        match self.relaxation {
            SinceSchema::Recorded(Relaxation::Converged { .. } | Relaxation::Skipped) => Ok(()),
            SinceSchema::Recorded(Relaxation::Capped { sweeps }) => {
                Err(BookNetRefusal::Unconverged { sweeps })
            }
            SinceSchema::Predated => Err(BookNetRefusal::RelaxationUnrecorded),
        }
    }

    pub fn free(&self) -> &BTreeSet<Symbol> {
        &self.free
    }

    pub fn pinned(&self) -> &BTreeMap<Symbol, Cut> {
        &self.pinned
    }

    pub fn scaled(&self) -> &[Cut] {
        &self.scaled
    }

    pub fn stopped(&self) -> Option<&Cut> {
        self.stopped.as_ref()
    }
}

/// The shares sold and added moving one name's holding `from` to `to`: a reversal sells the whole of one side and adds
/// the whole of the other, and a move on one side sells or adds the difference.
fn sold_and_added(from: Option<Holding>, to: Option<Holding>) -> (Shares, Shares) {
    let none = Shares::from_units(0);
    match (from, to) {
        (None, None) => (none, none),
        (Some(from), None) => (from.shares(), none),
        (None, Some(to)) => (none, to.shares()),
        (Some(from @ Holding::Long(_)), Some(to @ Holding::Short(_)))
        | (Some(from @ Holding::Short(_)), Some(to @ Holding::Long(_))) => {
            (from.shares(), to.shares())
        }
        (Some(from @ Holding::Long(_)), Some(to @ Holding::Long(_)))
        | (Some(from @ Holding::Short(_)), Some(to @ Holding::Short(_))) => {
            let (from, to) = (from.shares().units(), to.shares().units());
            match to >= from {
                true => (none, Shares::from_units(to - from)),
                false => (Shares::from_units(from - to), none),
            }
        }
    }
}

/// The cost each share sold below the book pays under `energy`'s field for `symbol`, zero for a held field or none.
fn reduction(energy: &Energy, symbol: &Symbol) -> PerShare {
    match energy.fields().get(symbol) {
        Some(Field::Priced { reduction, .. } | Field::Kept { reduction, .. }) => *reduction,
        Some(Field::Held { .. }) | None => PerShare::ZERO,
    }
}

/// The priced risk an energy charged over its horizon: the one-day covariance and the risk price over the horizon per
/// dollar, as `Couplings::Priced` charges `risk price x worth' x covariance x worth`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PricedRisk<'a> {
    covariance: &'a Covariance,
    per_dollar: f64,
}

/// Why a loss or its gradient was not read, naming the name or value that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BookNetRefusal {
    #[error("the couplings are declared, so no risk is priced")]
    Declared,
    #[error("the risk price over the horizon was not derived: {cause}")]
    RiskPrice { cause: RiskPriceRefusal },
    #[error("{symbol} is held and has no realized return")]
    Unlabeled { symbol: Symbol },
    #[error("{symbol} is held and has no close to value it at")]
    Unclosed { symbol: Symbol },
    #[error("{symbol} has no forecast")]
    Unforecast { symbol: Symbol },
    #[error("{symbol} has no row in the covariance")]
    Uncovered { symbol: Symbol },
    #[error("the book was scaled, so its gradient is not the ground state's: {cut:?}")]
    Scaled { cut: Cut },
    #[error("the relaxation stopped at its cap of {sweeps} sweeps short of the ground state")]
    Unconverged { sweeps: u32 },
    #[error("the solution predates recording how its relaxation ended")]
    RelaxationUnrecorded,
    #[error("the free names' couplings have no inverse: {cause}")]
    Singular { cause: Unfactored },
    #[error("the instant's weight is out of range: {cause}")]
    Weight { cause: WeightRefusal },
    #[error("the instant's rows are misshapen: {cause}")]
    Shape { cause: CoupledShape },
}

/// Each name's realized return in `realized` for `symbols`, in their order.
fn returns_of(
    symbols: &[&Symbol],
    realized: &BTreeMap<Symbol, SimpleReturn>,
) -> Result<Vec<f64>, BookNetRefusal> {
    symbols
        .iter()
        .map(|symbol| {
            realized
                .get(*symbol)
                .map(|earned| earned.get())
                .ok_or_else(|| BookNetRefusal::Unlabeled {
                    symbol: (*symbol).clone(),
                })
        })
        .collect()
}

impl<'a> PricedRisk<'a> {
    /// The risk `couplings` priced, its risk price taken over its own horizon; refused for declared couplings, which
    /// price none, and where the horizon's risk price passes the integer range.
    pub fn of(couplings: &'a Couplings) -> Result<Self, BookNetRefusal> {
        let (covariance, risk_price, horizon) = match couplings {
            Couplings::Priced {
                covariance,
                risk_price,
                horizon,
                ..
            } => (covariance, risk_price, horizon),
            Couplings::Declared => return Err(BookNetRefusal::Declared),
        };
        let over = risk_price
            .over(*horizon)
            .map_err(|cause| BookNetRefusal::RiskPrice { cause })?;
        // A risk price is a ratio per millionth of a dollar, so a dollar's is a price scale times it.
        Ok(Self {
            covariance,
            per_dollar: over.numerator() as f64 / over.denominator() as f64 * PRICE_SCALE as f64,
        })
    }

    /// The one-day covariance of returns among `symbols`, row-major in their order.
    fn couplings(&self, symbols: &[&Symbol]) -> Result<Vec<f64>, BookNetRefusal> {
        let rows = symbols
            .iter()
            .map(|symbol| {
                self.covariance
                    .index(symbol)
                    .ok_or_else(|| BookNetRefusal::Uncovered {
                        symbol: (*symbol).clone(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows
            .iter()
            .flat_map(|row| {
                rows.iter().map(|column| {
                    self.covariance.entry(*row, *column) as f64 / SQUARED_RETURN_SCALE as f64
                })
            })
            .collect())
    }

    /// The charge on a book worth `worths` dollars in each name.
    fn charge(&self, worths: &BTreeMap<&Symbol, f64>) -> Result<f64, BookNetRefusal> {
        let symbols: Vec<&Symbol> = worths.keys().copied().collect();
        let couplings = self.couplings(&symbols)?;
        let worth: Vec<f64> = worths.values().copied().collect();
        let quadratic: f64 = (0..worth.len())
            .flat_map(|row| (0..worth.len()).map(move |column| (row, column)))
            .map(|(row, column)| worth[row] * couplings[row * worth.len() + column] * worth[column])
            .sum();
        Ok(self.per_dollar * quadratic)
    }

    /// The free names' one-day couplings, factored, in symbol order.
    fn free_couplings(&self, active: &ActiveSet) -> Result<Cholesky, BookNetRefusal> {
        let symbols: Vec<&Symbol> = active.free.iter().collect();
        Cholesky::of(self.couplings(&symbols)?, symbols.len())
            .map_err(|cause| BookNetRefusal::Singular { cause })
    }

    /// One instant's free names as `Ridge::fit_coupled` reads them: `features` holds each free name's inputs in symbol
    /// order, weighted by one over four times the risk price, so the fit's loss is the realized energy less a
    /// constant; refused for a book a limit scaled, a relaxation capped or a solution predating its record.
    pub fn instant(
        &self,
        active: &ActiveSet,
        features: Vec<f64>,
        width: NonZeroUsize,
        realized: &BTreeMap<Symbol, SimpleReturn>,
    ) -> Result<CoupledInstant, BookNetRefusal> {
        active.ground_state()?;
        let symbols: Vec<&Symbol> = active.free.iter().collect();
        let returns = returns_of(&symbols, realized)?;
        let weight = Weight::new(1.0 / (4.0 * self.per_dollar))
            .map_err(|cause| BookNetRefusal::Weight { cause })?;
        CoupledInstant::new(features, width, returns, self.couplings(&symbols)?, weight)
            .map_err(|cause| BookNetRefusal::Shape { cause })
    }
}

/// A ground state's outcome over the hold, a fit statistic in dollars read as a float because it is never settled:
/// what its worth earned at the realized returns, the priced variance it carried, and the cost of trading to it from
/// the previous ground state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookNet {
    net: f64,
    risk: f64,
    transition: f64,
}

impl BookNet {
    /// `ground`'s worth at `closes` times each held name's `realized` return, its priced risk, and what `energy`
    /// charges each name's move from `previous`: its transition on the shares added past the previous holding and its
    /// reduction on the shares sold below it, a move across flat closing the whole previous holding first.
    pub fn of(
        ground: &Target,
        previous: &Target,
        closes: &BTreeMap<Symbol, Price>,
        realized: &BTreeMap<Symbol, SimpleReturn>,
        energy: &Energy,
        risk: PricedRisk<'_>,
    ) -> Result<Self, BookNetRefusal> {
        let scale = SHARE_SCALE as f64 * PRICE_SCALE as f64;
        let mut worths = BTreeMap::new();
        for (symbol, holding) in ground.holdings() {
            let close = closes.get(symbol).ok_or_else(|| BookNetRefusal::Unclosed {
                symbol: symbol.clone(),
            })?;
            worths.insert(
                symbol,
                holding.position().units() as f64 * close.ticks() as f64 / scale,
            );
        }
        let mut transition = 0.0;
        let traded: BTreeSet<&Symbol> = ground
            .holdings()
            .keys()
            .chain(previous.holdings().keys())
            .collect();
        for symbol in traded {
            let holding = |target: &Target| target.holdings().get(symbol).copied();
            let (sold, added) = sold_and_added(holding(previous), holding(ground));
            let impact = energy.impact();
            let cost = leg_cost(energy.transition(symbol), added, impact, ImpactTerm::Point)
                .units()
                + leg_cost(reduction(energy, symbol), sold, impact, ImpactTerm::Point).units();
            transition += cost as f64 / scale;
        }
        Self::of_worth(&worths, realized, transition, risk)
    }

    fn of_worth(
        worths: &BTreeMap<&Symbol, f64>,
        realized: &BTreeMap<Symbol, SimpleReturn>,
        transition: f64,
        risk: PricedRisk<'_>,
    ) -> Result<Self, BookNetRefusal> {
        let symbols: Vec<&Symbol> = worths.keys().copied().collect();
        let earned = returns_of(&symbols, realized)?;
        Ok(Self {
            net: worths
                .values()
                .zip(earned)
                .map(|(worth, earned)| worth * earned)
                .sum(),
            risk: risk.charge(worths)?,
            transition,
        })
    }

    pub fn net(self) -> f64 {
        self.net
    }

    pub fn risk(self) -> f64 {
        self.risk
    }

    pub fn transition(self) -> f64 {
        self.transition
    }

    /// The ground state's energy at the realized returns, the loss a fit minimizes: its risk and its transition and
    /// reduction costs less its net.
    pub fn energy(self) -> f64 {
        self.risk + self.transition - self.net
    }
}

/// The loss's derivative in each free name's field, in dollars per unit of return, the field being a forecast return
/// over the horizon: inside the rooms the ground state moves with the field through `couplings^-1 / (2 x risk price)`,
/// so the derivative is that applied to `forecast - realized`, the transition cancelling at the ground state.
/// The map holds the free names and a zero for each pinned one, a name a stop froze being absent; a scaled, capped or
/// predated solve is refused.
pub fn field_gradient(
    active: &ActiveSet,
    risk: PricedRisk<'_>,
    forecasts: &BTreeMap<Symbol, f64>,
    realized: &BTreeMap<Symbol, SimpleReturn>,
) -> Result<BTreeMap<Symbol, f64>, BookNetRefusal> {
    active.ground_state()?;
    let symbols: Vec<&Symbol> = active.free.iter().collect();
    let earned = returns_of(&symbols, realized)?;
    let errors = symbols
        .iter()
        .zip(earned)
        .map(|(symbol, earned)| {
            forecasts
                .get(*symbol)
                .map(|forecast| forecast - earned)
                .ok_or_else(|| BookNetRefusal::Unforecast {
                    symbol: (*symbol).clone(),
                })
        })
        .collect::<Result<Vec<_>, BookNetRefusal>>()?;
    let weighted = risk.free_couplings(active)?.solve(errors);
    let free = active
        .free
        .iter()
        .zip(weighted)
        .map(|(symbol, value)| (symbol.clone(), value / (2.0 * risk.per_dollar)));
    let pinned = active.pinned.keys().map(|symbol| (symbol.clone(), 0.0));
    Ok(free.chain(pinned).collect())
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;
    use proptest::prelude::*;

    use super::*;
    use crate::common::book::{Book, Cash, Position};
    use crate::common::energy::fixtures::band;
    use crate::common::energy::{
        Couplings, Energy, HorizonScale, RiskPrice, SharpeHundredths, Term,
    };
    use crate::common::fold::halt::HaltSignal;
    use crate::common::guard::Shortability;
    use crate::common::learning::boosting::Penalty;
    use crate::common::learning::ridge::Ridge;
    use crate::common::market::Shares;
    use crate::common::problem::{Objective, Untraded, Venue, formulate};
    use crate::common::risk::{Limits, NameLosses, Uncoupled};
    use crate::common::solver::{Solution, Solver};
    use crate::common::time::calendar::SessionPhase;

    const DOLLAR: i128 = 1_000_000_000_000;
    const NAMES: [&str; 3] = ["AAA", "BBB", "CCC"];

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn whole(count: u64) -> Holding {
        Holding::from(Shares::whole(count).unwrap())
    }

    fn short(count: u64) -> Holding {
        Holding::short(Shares::whole(count).unwrap()).unwrap()
    }

    fn simple(value: f64) -> SimpleReturn {
        SimpleReturn::new(value).unwrap()
    }

    fn converged() -> SinceSchema<Relaxation> {
        SinceSchema::Recorded(Relaxation::Converged { sweeps: 1 })
    }

    /// No name is held where a cost kinks the energy.
    fn flat(_: &Symbol, _: Holding) -> bool {
        false
    }

    fn ten_dollars(_: &Symbol) -> Option<Price> {
        Some(Price::from_ticks(10_000_000).unwrap())
    }

    /// Every name's return deviating 5% a day, `correlation` hundredths alike with every other.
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

    fn risk_price() -> RiskPrice {
        RiskPrice::derived(SharpeHundredths::new(50), Cash::from_units(20_000 * DOLLAR)).unwrap()
    }

    /// Priced on $2,000,000, so the ground state holds hundreds of thousands of dollars and a whole share is a
    /// rounding.
    fn deep() -> RiskPrice {
        RiskPrice::derived(
            SharpeHundredths::new(50),
            Cash::from_units(2_000_000 * DOLLAR),
        )
        .unwrap()
    }

    fn quarter() -> HorizonScale {
        HorizonScale::try_from(5_850).unwrap()
    }

    fn priced(covariance: &Covariance, risk_price: RiskPrice, horizon: HorizonScale) -> Couplings {
        Couplings::Priced {
            covariance: covariance.clone(),
            risk_price,
            horizon,
            net: band(1_000_000),
        }
    }

    fn returns(values: [f64; 3]) -> BTreeMap<Symbol, f64> {
        NAMES.iter().map(|raw| symbol(raw)).zip(values).collect()
    }

    fn earned(values: [f64; 3]) -> BTreeMap<Symbol, SimpleReturn> {
        NAMES
            .iter()
            .map(|raw| symbol(raw))
            .zip(values.map(simple))
            .collect()
    }

    /// An energy under declared couplings in which each `(name, transition, reduction)` costs those millionths a share.
    fn costing(names: &[(&str, i64, i64)]) -> Energy {
        let terms = names.iter().flat_map(|(raw, transition, reduction)| {
            [
                Term::Field {
                    symbol: symbol(raw),
                    field: Field::Priced {
                        wanted: whole(1),
                        value: PerShare::ZERO,
                        reduction: PerShare::from_millionths(*reduction).unwrap(),
                    },
                },
                Term::Transition {
                    symbol: symbol(raw),
                    cost: PerShare::from_millionths(*transition).unwrap(),
                },
            ]
        });
        Energy::assemble(terms.chain([Term::Couplings(Couplings::Declared)])).unwrap()
    }

    /// The sides of AAA, BBB and CCC in `solved`.
    const SIDES: [f64; 3] = [1.0, -1.0, 1.0];

    /// The quadratic solve of three $10 names priced deep over a quarter of the day, each adding at a transition of 200
    /// and selling below the book at a reduction of 300 millionths a share: AAA long and BBB short under fields of
    /// `values` millionths a share along their sides with room for 100,000 shares, and CCC's room one share.
    fn solved(covariance: &Covariance, values: [i64; 3]) -> (Problem, Solution) {
        let mut terms = vec![Term::Couplings(priced(covariance, deep(), quarter()))];
        for ((raw, value), wanted) in
            NAMES
                .iter()
                .zip(values)
                .zip([whole(100_000), short(100_000), whole(1)])
        {
            terms.push(Term::Field {
                symbol: symbol(raw),
                field: Field::Priced {
                    wanted,
                    value: PerShare::from_millionths(value).unwrap(),
                    reduction: PerShare::from_millionths(300).unwrap(),
                },
            });
            terms.push(Term::Transition {
                symbol: symbol(raw),
                cost: PerShare::from_millionths(200).unwrap(),
            });
        }
        let limits = Limits::new(
            Cash::from_units(100_000_000 * DOLLAR),
            Cash::from_units(50_000_000 * DOLLAR),
            Cash::from_units(1_000_000 * DOLLAR),
            Cash::from_units(1_000_000 * DOLLAR),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let book = Book::funded(Cash::from_units(20_000 * DOLLAR));
        let problem = formulate(
            &limits,
            SessionPhase::Open {
                until_close: TimeDelta::hours(2),
            },
            book.value(ten_dollars).unwrap(),
            &book,
            Ok(&NameLosses::default()),
            ten_dollars,
            Objective::Joint(Energy::assemble(terms).unwrap()),
            &Venue::Unrestricted,
        )
        .unwrap();
        let solution = Solver::Quadratic.solve(&problem);
        (problem, solution)
    }

    /// The realized energy of the quadratic solve at `values` under the problem's own energy, moved from a flat book.
    fn realized_energy(covariance: &Covariance, values: [i64; 3], realized: [f64; 3]) -> f64 {
        let (problem, solution) = solved(covariance, values);
        let energy = match problem.objective() {
            Objective::Joint(energy) => energy,
            Objective::Nearest(_) => panic!("the solve is posed as a joint energy"),
        };
        let closes = NAMES
            .iter()
            .map(|raw| (symbol(raw), ten_dollars(&symbol(raw)).unwrap()))
            .collect();
        BookNet::of(
            solution.target(),
            &Target::new(BTreeMap::<Symbol, Holding>::new()),
            &closes,
            &earned(realized),
            energy,
            PricedRisk::of(energy.couplings()).unwrap(),
        )
        .unwrap()
        .energy()
    }

    /// The gradient through the free set's inverse couplings is the solver's own: a central difference of the realized
    /// energy in each free name's field, re-solving each side and paying each move's transition, agrees with it, a
    /// short's signed forecast falling as its field along its side rises, and the name held at its room's end has none.
    #[test]
    fn test_the_field_gradient_is_the_solver_s_finite_difference() {
        let covariance = covariance(50);
        let values = [15_000, 10_000, 20_000];
        let realized = [0.002, -0.001, 0.003];
        let (problem, solution) = solved(&covariance, values);
        let active = ActiveSet::of(&problem, &solution);
        assert_eq!(
            active.free().iter().collect::<Vec<_>>(),
            [&symbol("AAA"), &symbol("BBB")]
        );
        assert_eq!(
            solution.target().holdings().get(&symbol("CCC")),
            Some(&whole(1))
        );
        let mut forecasts = [0.0; 3];
        for index in 0..3 {
            forecasts[index] = SIDES[index] * values[index] as f64 / 10_000_000.0;
        }
        let couplings = priced(&covariance, deep(), quarter());
        let gradient = field_gradient(
            &active,
            PricedRisk::of(&couplings).unwrap(),
            &returns(forecasts),
            &earned(realized),
        )
        .unwrap();
        assert_eq!(
            gradient.keys().collect::<Vec<_>>(),
            [&symbol("AAA"), &symbol("BBB")]
        );
        let step = 500;
        for (index, raw) in NAMES.iter().enumerate() {
            let moved = |sign: i64| {
                let mut values = values;
                values[index] += sign * step;
                realized_energy(&covariance, values, realized)
            };
            let difference =
                (moved(1) - moved(-1)) / (2.0 * SIDES[index] * step as f64 / 10_000_000.0);
            let expected = gradient.get(&symbol(raw)).copied().unwrap_or(0.0);
            assert!(
                (difference - expected).abs() <= 1e-3 * expected.abs().max(1.0),
                "{raw}: {difference} against {expected}"
            );
        }
    }

    /// A free name alone is weighted by its own variance, a pinned name carries a zero, and a free name without a
    /// forecast refuses by name.
    #[test]
    fn test_a_pinned_name_s_gradient_is_zero() {
        let covariance = covariance(50);
        let active = ActiveSet::of_cuts(
            &[
                Cut::Coupled {
                    symbol: symbol("AAA"),
                    wanted: whole(10),
                    kept: whole(3),
                },
                Cut::PerName {
                    symbol: symbol("BBB"),
                    wanted: whole(10),
                    kept: whole(5),
                },
            ],
            BTreeMap::new(),
            flat,
            converged(),
        );
        let couplings = priced(&covariance, risk_price(), quarter());
        let risk = PricedRisk::of(&couplings).unwrap();
        let realized = earned([0.002, -0.001, 0.003]);
        let gradient =
            field_gradient(&active, risk, &returns([0.0015, 0.004, 0.001]), &realized).unwrap();
        assert_eq!(
            gradient.keys().collect::<Vec<_>>(),
            [&symbol("AAA"), &symbol("BBB")]
        );
        // -0.0005 over a 0.0025 variance at twice the quarter's risk price per dollar.
        assert!(
            (gradient[&symbol("AAA")] - -516.096).abs() < 1e-9,
            "{gradient:?}"
        );
        assert_eq!(gradient[&symbol("BBB")], 0.0);
        assert_eq!(
            field_gradient(&active, risk, &BTreeMap::new(), &realized),
            Err(BookNetRefusal::Unforecast {
                symbol: symbol("AAA")
            })
        );
        let gross = Cut::Gross {
            wanted: Cash::from_units(DOLLAR),
        };
        let scaled = ActiveSet::of_cuts(
            std::slice::from_ref(&gross),
            BTreeMap::new(),
            flat,
            converged(),
        );
        let forecasts = returns([0.002, -0.001, 0.003]);
        assert_eq!(
            field_gradient(&scaled, risk, &forecasts, &realized),
            Err(BookNetRefusal::Scaled { cut: gross })
        );
        // Covarying past their variances, so no inverse exists.
        let alike = Covariance::new(
            NAMES.iter().map(|raw| symbol(raw)).collect(),
            (0..NAMES.len() * NAMES.len())
                .map(|entry| match entry % (NAMES.len() + 1) {
                    0 => 2_500_000_000,
                    _ => 5_000_000_000,
                })
                .collect(),
        )
        .unwrap();
        let both = ActiveSet::of_cuts(
            &[
                Cut::Coupled {
                    symbol: symbol("AAA"),
                    wanted: whole(10),
                    kept: whole(3),
                },
                Cut::Coupled {
                    symbol: symbol("BBB"),
                    wanted: whole(10),
                    kept: whole(3),
                },
            ],
            BTreeMap::new(),
            flat,
            converged(),
        );
        let alike = priced(&alike, risk_price(), quarter());
        assert!(matches!(
            field_gradient(
                &both,
                PricedRisk::of(&alike).unwrap(),
                &forecasts,
                &realized
            ),
            Err(BookNetRefusal::Singular { .. })
        ));
    }

    /// A free name with no realized return refuses as unlabeled and one outside the covariance as uncovered, each by
    /// name, and a skipped relaxation, which froze no name, is a ground state with an empty gradient.
    #[test]
    fn test_the_gradient_refuses_an_unlabeled_or_uncovered_name_and_accepts_a_skipped_relaxation() {
        let couplings = priced(&covariance(50), risk_price(), quarter());
        let risk = PricedRisk::of(&couplings).unwrap();
        let free = |raw: &str| {
            ActiveSet::of_cuts(
                &[Cut::Coupled {
                    symbol: symbol(raw),
                    wanted: whole(10),
                    kept: whole(3),
                }],
                BTreeMap::new(),
                flat,
                converged(),
            )
        };
        let forecasts: BTreeMap<Symbol, f64> =
            [(symbol("AAA"), 0.001), (symbol("ZZZ"), 0.001)].into();
        assert_eq!(
            field_gradient(&free("AAA"), risk, &forecasts, &BTreeMap::new()),
            Err(BookNetRefusal::Unlabeled {
                symbol: symbol("AAA")
            })
        );
        let realized: BTreeMap<Symbol, SimpleReturn> = [(symbol("ZZZ"), simple(0.002))].into();
        assert_eq!(
            field_gradient(&free("ZZZ"), risk, &forecasts, &realized),
            Err(BookNetRefusal::Uncovered {
                symbol: symbol("ZZZ")
            })
        );
        let skipped = ActiveSet::of_cuts(
            &[],
            BTreeMap::new(),
            flat,
            SinceSchema::Recorded(Relaxation::Skipped),
        );
        assert_eq!(
            field_gradient(&skipped, risk, &forecasts, &realized),
            Ok(BTreeMap::new())
        );
    }

    /// Declared couplings price no risk, and a risk price whose horizon's share of the day passes the integer range
    /// refuses with the horizon's seconds, though the same price over the whole day is read.
    #[test]
    fn test_priced_risk_refuses_declared_couplings_and_an_unscalable_risk_price() {
        assert_eq!(
            PricedRisk::of(&Couplings::Declared),
            Err(BookNetRefusal::Declared)
        );
        // A target Sharpe of 1e18 hundredths squares just inside the range, and 23,399 seconds is coprime to the day.
        let steep = RiskPrice::derived(
            SharpeHundredths::new(999_999_999_999_999_801),
            Cash::from_units(20_000 * DOLLAR),
        )
        .unwrap();
        let covariance = covariance(0);
        let horizon = HorizonScale::try_from(23_399).unwrap();
        assert_eq!(
            PricedRisk::of(&priced(&covariance, steep, horizon)),
            Err(BookNetRefusal::RiskPrice {
                cause: RiskPriceRefusal::ScaledBeyondRange { seconds: 23_399 }
            })
        );
        assert!(PricedRisk::of(&priced(&covariance, steep, HorizonScale::day())).is_ok());
    }

    /// Neither the gradient nor a coupled instant is read off a book a limit scaled or a relaxation stopped at its cap,
    /// whose energy is not the ground state's, nor off a solution predating the relaxation's record.
    #[test]
    fn test_a_scaled_or_unconverged_book_gives_no_gradient_and_no_instant() {
        let couplings = priced(&covariance(50), risk_price(), quarter());
        let risk = PricedRisk::of(&couplings).unwrap();
        let forecasts = returns([0.002, -0.001, 0.003]);
        let realized = earned([0.002, -0.001, 0.003]);
        let coupled = Cut::Coupled {
            symbol: symbol("AAA"),
            wanted: whole(10),
            kept: whole(3),
        };
        let gross = Cut::Gross {
            wanted: Cash::from_units(DOLLAR),
        };
        let cases = [
            (
                vec![coupled.clone(), gross.clone()],
                converged(),
                BookNetRefusal::Scaled { cut: gross },
            ),
            (
                vec![coupled.clone()],
                SinceSchema::Recorded(Relaxation::Capped { sweeps: 256 }),
                BookNetRefusal::Unconverged { sweeps: 256 },
            ),
            (
                vec![coupled],
                SinceSchema::Predated,
                BookNetRefusal::RelaxationUnrecorded,
            ),
        ];
        for (cuts, relaxation, refused) in cases {
            let active = ActiveSet::of_cuts(&cuts, BTreeMap::new(), flat, relaxation);
            assert_eq!(active.free().len(), 1);
            assert_eq!(
                field_gradient(&active, risk, &forecasts, &realized),
                Err(refused.clone())
            );
            assert_eq!(
                risk.instant(&active, vec![0.0], NonZeroUsize::MIN, &realized),
                Err(refused)
            );
        }
    }

    /// An instant built from a solve's free names reads each one's inputs and realized return in symbol order beside
    /// the free set's couplings, so a fit over instants whose single input is the realized return recovers it exactly,
    /// and a free name without a realized return refuses the instant.
    #[test]
    fn test_an_instant_reads_the_free_names_in_order() {
        let covariance = covariance(50);
        let (problem, solution) = solved(&covariance, [15_000, 10_000, 20_000]);
        let active = ActiveSet::of(&problem, &solution);
        let couplings = priced(&covariance, deep(), quarter());
        let risk = PricedRisk::of(&couplings).unwrap();
        let width = NonZeroUsize::MIN;
        let instants: Vec<CoupledInstant> = [[0.002, -0.001], [-0.003, 0.004], [0.001, 0.001]]
            .into_iter()
            .map(|[first, second]| {
                risk.instant(
                    &active,
                    vec![first, second],
                    width,
                    &earned([first, second, 0.5]),
                )
                .unwrap()
            })
            .collect();
        let fitted = Ridge::fit_coupled(&instants, Penalty::new(1e-12).unwrap()).unwrap();
        assert!((fitted.coefficients()[0] - 1.0).abs() < 1e-6, "{fitted:?}");
        assert!(fitted.intercept().abs() < 1e-9, "{fitted:?}");
        assert_eq!(
            risk.instant(
                &active,
                vec![0.0, 0.0],
                width,
                &[(symbol("AAA"), simple(0.0))].into()
            ),
            Err(BookNetRefusal::Unlabeled {
                symbol: symbol("BBB")
            })
        );
    }

    /// An instant weights its free names' errors by their couplings' inverse at one over four times its risk price: a
    /// fit over two instants with distinct free sets solves that weighting's normal equations, and doubling both risk
    /// prices halves both weights, which is the same fit at twice the penalty.
    #[test]
    fn test_an_instant_weights_its_errors_by_its_couplings_and_its_risk_price() {
        let covariance = covariance(50);
        let free = |first: &str, second: &str| {
            let coupled = |raw: &str| Cut::Coupled {
                symbol: symbol(raw),
                wanted: whole(10),
                kept: whole(3),
            };
            ActiveSet::of_cuts(
                &[coupled(first), coupled(second)],
                BTreeMap::new(),
                flat,
                converged(),
            )
        };
        let (first, second) = (free("AAA", "BBB"), free("BBB", "CCC"));
        let realized = earned([0.004, -0.006, 0.001]);
        let on = |equity: i128| {
            RiskPrice::derived(SharpeHundredths::new(50), Cash::from_units(equity * DOLLAR))
                .unwrap()
        };
        let fit = |prices: [RiskPrice; 2], penalty: f64| {
            let instants = [
                (&first, prices[0], vec![0.01, -0.02]),
                (&second, prices[1], vec![0.03, 0.01]),
            ]
            .map(|(active, price, features)| {
                let couplings = priced(&covariance, price, quarter());
                PricedRisk::of(&couplings)
                    .unwrap()
                    .instant(active, features, NonZeroUsize::MIN, &realized)
                    .unwrap()
            });
            Ridge::fit_coupled(&instants, Penalty::new(penalty).unwrap()).unwrap()
        };
        // Weights 1/(4T) and 1/(8T) at T = 1.9376e-4 on a precision of 1/0.001875 alike and -1/0.00375 across,
        // solved by hand from the two-by-two normal equations in the coefficient and the intercept.
        let fitted = fit([on(20_000), on(10_000)], 200.0);
        assert!(
            (fitted.coefficients()[0] - 0.12084802675021428).abs() < 1e-9,
            "{fitted:?}"
        );
        assert!(
            (fitted.intercept() - -0.0019028267558340473).abs() < 1e-12,
            "{fitted:?}"
        );
        let doubled = fit([on(10_000), on(5_000)], 200.0);
        let penalized = fit([on(20_000), on(10_000)], 400.0);
        assert!(
            (doubled.coefficients()[0] - penalized.coefficients()[0]).abs() < 1e-9,
            "{doubled:?} against {penalized:?}"
        );
        assert!(
            (doubled.coefficients()[0] - 0.09909449091034774).abs() < 1e-9,
            "{doubled:?}"
        );
    }

    /// A name the couplings pull from its room's end back to the book's holding stops there when selling below the
    /// book costs a reduction, and is pinned, its field moving nothing; with no reduction cost it passes the book to
    /// its own least and is free; read under a transition cost alone, the stop at the book is an edge again.
    #[test]
    fn test_a_coupled_move_to_the_book_is_pinned_only_where_a_cost_kinks() {
        let covariance = covariance(50);
        let solve = |reduction: i64, transition: i64| {
            let mut terms = vec![Term::Couplings(priced(
                &covariance,
                risk_price(),
                HorizonScale::day(),
            ))];
            for (raw, value, reduction) in [("AAA", 10_000, reduction), ("BBB", 10_000, 0)] {
                terms.push(Term::Field {
                    symbol: symbol(raw),
                    field: Field::Priced {
                        wanted: whole(1_000),
                        value: PerShare::from_millionths(value).unwrap(),
                        reduction: PerShare::from_millionths(reduction).unwrap(),
                    },
                });
                terms.push(Term::Transition {
                    symbol: symbol(raw),
                    cost: PerShare::from_millionths(transition).unwrap(),
                });
            }
            let book = Book::reported(
                Cash::from_units(20_000 * DOLLAR),
                [(symbol("AAA"), Position::from_units(100_000_000))],
            );
            let limits = Limits::new(
                Cash::from_units(100_000_000 * DOLLAR),
                Cash::from_units(50_000_000 * DOLLAR),
                Cash::from_units(1_000_000 * DOLLAR),
                Cash::from_units(1_000_000 * DOLLAR),
                TimeDelta::minutes(15),
            )
            .unwrap();
            let problem = formulate(
                &limits,
                SessionPhase::Open {
                    until_close: TimeDelta::hours(2),
                },
                book.value(ten_dollars).unwrap(),
                &book,
                Ok(&NameLosses::default()),
                ten_dollars,
                Objective::Joint(Energy::assemble(terms).unwrap()),
                &Venue::Unrestricted,
            )
            .unwrap();
            let solution = Solver::Quadratic.solve(&problem);
            (ActiveSet::of(&problem, &solution), solution, problem)
        };
        let (kinked, stopped, _) = solve(1_000_000, 0);
        assert_eq!(
            stopped.target().holdings().get(&symbol("AAA")),
            Some(&whole(100))
        );
        assert!(kinked.pinned().contains_key(&symbol("AAA")), "{kinked:?}");
        let (smooth, passed, costless) = solve(0, 0);
        // Both names at `couplings^-1 field / 2T`: 0.001 x 0.5 / (0.0025 x 0.75) / (2 x 7.75e-4) is $172.032 a name.
        assert_eq!(
            passed.target().holdings().get(&symbol("AAA")),
            Some(&Holding::from(Shares::from_units(17_203_200)))
        );
        assert!(smooth.free().contains(&symbol("AAA")), "{smooth:?}");
        // The reducing solve's stop at the book, read under the costless energy, is an interior point, not an edge.
        assert!(
            ActiveSet::of(&costless, &stopped)
                .free()
                .contains(&symbol("AAA"))
        );
        let (_, _, transitioning) = solve(0, 1_000);
        assert!(
            ActiveSet::of(&transitioning, &stopped)
                .pinned()
                .contains_key(&symbol("AAA"))
        );
    }

    /// Every cut read into the active set: a coupled move inside its room frees its name, one to flat, to the room's
    /// end or to a book's holding a cost kinks pins it, as each per-name cut does, a later cut on a name overriding an
    /// earlier and a per-name cut narrowing the room; rounding to whole shares changes nothing, the limits scale the
    /// book and a stop frees nothing.
    #[test]
    fn test_the_active_set_reads_every_cut() {
        let wanted = whole(10);
        let coupled = |raw: &str, kept| Cut::Coupled {
            symbol: symbol(raw),
            wanted,
            kept,
        };
        let pins = [
            Cut::Unpriced {
                symbol: symbol("UNP"),
                wanted,
            },
            Cut::PerNameLoss {
                symbol: symbol("PNL"),
                wanted,
                loss: Cash::from_units(DOLLAR),
            },
            Cut::PerName {
                symbol: symbol("PER"),
                wanted,
                kept: whole(5),
            },
            Cut::Untraded {
                symbol: symbol("UNT"),
                wanted,
                held: Position::from_units(0),
                cause: Untraded::Halted {
                    signal: HaltSignal::QuoteGap,
                },
            },
            Cut::Unborrowable {
                symbol: symbol("UNB"),
                wanted,
                kept: whole(0),
                borrow: Some(Shortability::HardToBorrow),
            },
        ];
        let scales = [
            Cut::Gross {
                wanted: Cash::from_units(DOLLAR),
            },
            Cut::Net {
                wanted: Cash::from_units(DOLLAR),
            },
        ];
        let mut cuts = vec![
            Cut::PerName {
                symbol: symbol("AAA"),
                wanted,
                kept: whole(5),
            },
            coupled("AAA", whole(3)),
            coupled("BBB", whole(0)),
            Cut::PerName {
                symbol: symbol("NAR"),
                wanted,
                kept: whole(5),
            },
            coupled("NAR", whole(5)),
            coupled("END", whole(8)),
            coupled("KNK", whole(4)),
            coupled("WHO", whole(9)),
            Cut::WholeShares {
                symbol: symbol("WHO"),
                wanted: whole(9),
                kept: whole(9),
            },
        ];
        cuts.extend(pins.iter().cloned());
        cuts.extend(scales.iter().cloned());
        let rooms = BTreeMap::from([(symbol("END"), whole(8)), (symbol("NAR"), whole(10))]);
        let kinked = |name: &Symbol, kept: Holding| name.as_str() == "KNK" && kept == whole(4);
        let active = ActiveSet::of_cuts(&cuts, rooms, kinked, converged());
        assert_eq!(
            active.free().iter().collect::<Vec<_>>(),
            [&symbol("AAA"), &symbol("WHO")]
        );
        let mut expected: BTreeMap<Symbol, Cut> = ["UNP", "PNL", "PER", "UNT", "UNB"]
            .into_iter()
            .map(symbol)
            .zip(pins.iter().cloned())
            .collect();
        for (raw, kept) in [("BBB", 0), ("NAR", 5), ("END", 8), ("KNK", 4)] {
            expected.insert(symbol(raw), coupled(raw, whole(kept)));
        }
        assert_eq!(active.pinned(), &expected);
        assert_eq!(active.scaled(), scales);
        assert_eq!(active.stopped(), None);
        for stop in [
            Cut::OutsideTradingWindow {
                phase: SessionPhase::NoPublishedSession,
            },
            Cut::LossLimit {
                loss: Cash::from_units(DOLLAR),
            },
            Cut::Uncoupled {
                cause: Uncoupled::BeyondRange,
            },
        ] {
            let active = ActiveSet::of_cuts(
                &[coupled("AAA", whole(3)), stop.clone()],
                BTreeMap::new(),
                flat,
                converged(),
            );
            assert!(active.free().is_empty());
            assert_eq!(active.stopped(), Some(&stop));
        }
    }

    /// A borrow refusal narrows a short's room to what it kept, so a coupled move to that narrowed end is pinned at
    /// it, while one short of it stays free.
    #[test]
    fn test_an_unborrowable_cut_narrows_the_room_a_coupled_move_is_pinned_at() {
        let unborrowable = Cut::Unborrowable {
            symbol: symbol("UNB"),
            wanted: short(10),
            kept: short(3),
            borrow: Some(Shortability::HardToBorrow),
        };
        let coupled = |count| Cut::Coupled {
            symbol: symbol("UNB"),
            wanted: short(10),
            kept: short(count),
        };
        let rooms = || BTreeMap::from([(symbol("UNB"), short(10))]);
        let narrowed = ActiveSet::of_cuts(
            &[unborrowable.clone(), coupled(3)],
            rooms(),
            flat,
            converged(),
        );
        assert!(narrowed.free().is_empty(), "{narrowed:?}");
        assert_eq!(
            narrowed.pinned(),
            &BTreeMap::from([(symbol("UNB"), coupled(3))])
        );
        let inside = ActiveSet::of_cuts(&[unborrowable, coupled(2)], rooms(), flat, converged());
        assert_eq!(inside.free().iter().collect::<Vec<_>>(), [&symbol("UNB")]);
        assert!(inside.pinned().is_empty(), "{inside:?}");
    }

    /// A long earns its worth times its return and a short loses it, the shares moved from the previous instant's book
    /// pay their transition, a name the energy prices no transition for pays none, and an absent input refuses by name.
    #[test]
    fn test_a_book_s_net_is_its_worth_times_its_returns_less_its_moves() {
        let covariance = covariance(0);
        let closes: BTreeMap<Symbol, Price> = [
            (symbol("AAA"), Price::from_ticks(10_000_000).unwrap()),
            (symbol("BBB"), Price::from_ticks(20_000_000).unwrap()),
        ]
        .into();
        let ground = Target::new(BTreeMap::from([
            (symbol("AAA"), whole(10)),
            (symbol("BBB"), short(5)),
        ]));
        let previous = Target::new(BTreeMap::from([(symbol("BBB"), short(2))]));
        let energy = costing(&[("AAA", 10_000, 0), ("BBB", 20_000, 0)]);
        let realized: BTreeMap<Symbol, SimpleReturn> =
            [(symbol("AAA"), simple(0.01)), (symbol("BBB"), simple(0.02))].into();
        let couplings = priced(&covariance, risk_price(), HorizonScale::day());
        let risk = PricedRisk::of(&couplings).unwrap();
        let net = BookNet::of(&ground, &previous, &closes, &realized, &energy, risk).unwrap();
        // $100 long earning 1% and $100 short losing 2%; ten shares at a cent and three at two cents.
        assert!((net.net() - -1.0).abs() < 1e-12, "{net:?}");
        assert!((net.transition() - 0.16).abs() < 1e-12, "{net:?}");
        // A fitted tenth of a cent per root share adds ten shares' root (3,163 thousandths) and three's (1,733).
        let fitted = energy
            .clone()
            .with_impact(crate::common::cost::impact::Impact::Fitted {
                form: crate::common::cost::impact::ImpactForm::SquareRoot,
                point: crate::common::cost::impact::ImpactCoefficient::from_millionths(1_000)
                    .unwrap(),
                error: crate::common::cost::impact::ImpactError::from_millionths(1).unwrap(),
            });
        let impacted = BookNet::of(&ground, &previous, &closes, &realized, &fitted, risk).unwrap();
        assert!(
            (impacted.transition() - 0.164_896).abs() < 1e-12,
            "{impacted:?}"
        );
        // Each $100 at a 5% daily deviation, uncorrelated: 2 x 100^2 x 0.0025 at the risk price per dollar.
        let per_dollar = 6_250_000.0 / 8_064_000_000_000_000.0 * 1e6;
        assert!((net.risk() - per_dollar * 50.0).abs() < 1e-12, "{net:?}");
        assert!((net.energy() - (net.risk() + 0.16 + 1.0)).abs() < 1e-12);
        // A name that did not trade needs no transition cost.
        let unmoved = BookNet::of(&ground, &ground, &closes, &realized, &energy, risk);
        assert_eq!(unmoved.map(BookNet::transition), Ok(0.0));
        // AAA's ten shares under an energy with no term for it cost nothing; BBB's three still cost six cents.
        let partial = BookNet::of(
            &ground,
            &previous,
            &closes,
            &realized,
            &costing(&[("BBB", 20_000, 0)]),
            risk,
        )
        .unwrap();
        assert!((partial.transition() - 0.06).abs() < 1e-12, "{partial:?}");
        let without = |symbol: &str| -> BTreeMap<Symbol, SimpleReturn> {
            realized
                .iter()
                .filter(|(name, _)| name.as_str() != symbol)
                .map(|(name, value)| (name.clone(), *value))
                .collect()
        };
        assert_eq!(
            BookNet::of(&ground, &previous, &closes, &without("BBB"), &energy, risk),
            Err(BookNetRefusal::Unlabeled {
                symbol: symbol("BBB")
            })
        );
        let unclosed: BTreeMap<Symbol, Price> =
            [(symbol("BBB"), Price::from_ticks(20_000_000).unwrap())].into();
        assert_eq!(
            BookNet::of(&ground, &previous, &unclosed, &realized, &energy, risk),
            Err(BookNetRefusal::Unclosed {
                symbol: symbol("AAA")
            })
        );
        let narrow = Covariance::new(vec![symbol("AAA")], vec![2_500_000_000]).unwrap();
        let narrow = priced(&narrow, risk_price(), HorizonScale::day());
        assert_eq!(
            BookNet::of(
                &ground,
                &previous,
                &closes,
                &realized,
                &energy,
                PricedRisk::of(&narrow).unwrap()
            ),
            Err(BookNetRefusal::Uncovered {
                symbol: symbol("BBB")
            })
        );
    }

    /// Shares sold below the previous holding pay the field's reduction rather than the transition, shares added past
    /// it pay the transition, and a move across flat closes the whole previous holding before adding the other side.
    #[test]
    fn test_a_reduction_pays_the_reduction_cost_and_a_move_across_flat_pays_both() {
        let energy = costing(&[("AAA", 1_000, 3_000)]);
        let couplings = priced(&covariance(0), risk_price(), HorizonScale::day());
        let risk = PricedRisk::of(&couplings).unwrap();
        let closes: BTreeMap<Symbol, Price> =
            [(symbol("AAA"), Price::from_ticks(10_000_000).unwrap())].into();
        let realized: BTreeMap<Symbol, SimpleReturn> = [(symbol("AAA"), simple(0.0))].into();
        let book = |holding| Target::new(BTreeMap::from([(symbol("AAA"), holding)]));
        let net = |from, to| {
            BookNet::of(&book(to), &book(from), &closes, &realized, &energy, risk).unwrap()
        };
        // Sixty shares sold at $0.003, not at the $0.001 transition.
        let reduced = net(whole(100), whole(40));
        assert!((reduced.transition() - 0.18).abs() < 1e-12, "{reduced:?}");
        assert!(
            (reduced.energy() - (reduced.risk() + 0.18)).abs() < 1e-12,
            "{reduced:?}"
        );
        // Sixty shares added at $0.001.
        assert!((net(whole(40), whole(100)).transition() - 0.06).abs() < 1e-12);
        // A hundred sold at $0.003, then fifty shorted at $0.001.
        assert!((net(whole(100), short(50)).transition() - 0.35).abs() < 1e-12);
        // Fifty bought back at $0.003, then a hundred bought at $0.001.
        assert!((net(short(50), whole(100)).transition() - 0.25).abs() < 1e-12);
    }

    proptest! {
        /// With no cut binding the ground state from a flat book is `couplings^-1 (forecast - side x cost) / (2T)` on
        /// each name's side, and its realized energy, the transition paid on its worth included, is the return error
        /// weighted by the inverse couplings over `4T`, less the cost-shifted realized returns' own weighted square.
        #[test]
        fn property_the_ground_state_s_energy_is_its_weighted_return_error(
            loadings in prop::array::uniform3(-200_000_000_i64..200_000_000),
            residuals in prop::array::uniform3(100_000_000_i64..3_000_000_000),
            forecasts in prop::array::uniform3(-0.01_f64..0.01),
            costs in prop::array::uniform3(0.0_f64..0.005),
            realized in prop::array::uniform3(-0.05_f64..0.05),
            hundredths in 0_i64..400,
            seconds in 1_u32..23_400,
        ) {
            let entries = (0..3)
                .flat_map(|row| {
                    (0..3).map(move |column| {
                        loadings[row] / 10_000 * (loadings[column] / 10_000)
                            + if row == column { residuals[row] } else { 0 }
                    })
                })
                .collect();
            let covariance =
                Covariance::new(NAMES.iter().map(|raw| symbol(raw)).collect(), entries).unwrap();
            let couplings = priced(
                &covariance,
                RiskPrice::derived(SharpeHundredths::new(hundredths), Cash::from_units(20_000 * DOLLAR))
                    .unwrap(),
                HorizonScale::try_from(seconds).unwrap(),
            );
            let risk = PricedRisk::of(&couplings).unwrap();
            let symbols: Vec<Symbol> = NAMES.iter().map(|raw| symbol(raw)).collect();
            let factored = Cholesky::of(risk.couplings(&symbols.iter().collect::<Vec<_>>()).unwrap(), 3)
                .unwrap();
            let sides = forecasts.map(f64::signum);
            let shifted = |values: [f64; 3]| -> Vec<f64> {
                (0..3).map(|index| values[index] - sides[index] * costs[index]).collect()
            };
            let worths: Vec<f64> = factored
                .solve(shifted(forecasts))
                .into_iter()
                .map(|value| value / (2.0 * risk.per_dollar))
                .collect();
            prop_assume!(worths.iter().zip(sides).all(|(worth, side)| worth.signum() == side));
            let cost: f64 = worths.iter().zip(costs).map(|(worth, cost)| cost * worth.abs()).sum();
            let worths: BTreeMap<&Symbol, f64> = symbols.iter().zip(worths).collect();
            let energy = BookNet::of_worth(&worths, &earned(realized), cost, risk).unwrap().energy();
            let weighted = |values: Vec<f64>| -> f64 {
                factored
                    .solve(values.clone())
                    .iter()
                    .zip(&values)
                    .map(|(left, right)| left * right)
                    .sum::<f64>()
                    / (4.0 * risk.per_dollar)
            };
            let error: Vec<f64> =
                forecasts.iter().zip(realized).map(|(forecast, earned)| forecast - earned).collect();
            let expected = weighted(error) - weighted(shifted(realized));
            prop_assert!(
                (energy - expected).abs() <= 1e-9 * expected.abs().max(1.0),
                "{energy} against {expected}"
            );
        }
    }
}
