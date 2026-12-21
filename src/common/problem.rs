//! What a decision asks of a solver: the strategy's objective, the risk it is held to, the names barred for their loss,
//! the wanted names it cannot price, how each name trades this session, and the prices risk reads.

use std::collections::{BTreeMap, BTreeSet};

use crate::common::book::{Book, Cash, Position, ValuationRefusal};
use crate::common::constraint::{Constraint, Constraints};
use crate::common::energy::{Couplings, Energy, NetWidth};
use crate::common::fold::halt::HaltSignal;
use crate::common::guard::{Shortability, Tradability, TradabilityRead};
use crate::common::market::{Price, SHARE_SCALE, Symbol};
use crate::common::monoid::{Monoid, concatenate};
use crate::common::risk::{Limits, NameLosses, Risk};
use crate::common::strategy::Target;
use crate::common::time::calendar::SessionPhase;

/// What the strategy wants a solver to reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Objective {
    /// The allowed target nearest this one.
    Nearest(Target),
    /// The allowed book of least energy.
    Joint(Energy),
}

impl From<Target> for Objective {
    fn from(target: Target) -> Self {
        Self::Nearest(target)
    }
}

impl Objective {
    /// The holdings the objective wants against `book`, which no solve exceeds.
    pub fn wanted(&self, book: &Book) -> Target {
        match self {
            Self::Nearest(target) => target.clone(),
            Self::Joint(energy) => energy.wanted(book),
        }
    }

    /// The holdings the objective wants when each name is held at `held`, which no solve exceeds.
    pub(crate) fn wanted_for(&self, held: impl Fn(&Symbol) -> Position) -> Target {
        match self {
            Self::Nearest(target) => target.clone(),
            Self::Joint(energy) => energy.wanted_for(held),
        }
    }

    /// The objective as an energy: a nearest target is the energy whose ground state it is.
    pub fn energy(&self) -> Energy {
        match self {
            Self::Nearest(target) => Energy::reaching(target),
            Self::Joint(energy) => energy.clone(),
        }
    }
}

/// How a session's names trade, read once: by a broker and the fold's halts, or unrestricted where no broker stands.
#[derive(Debug, Clone, Copy)]
pub enum Venue<'a> {
    /// A replay or a laboratory run, where every name trades in any amount and borrows.
    Unrestricted,
    /// The broker's tradability and borrow, read once a session, and the names the fold holds halted now.
    Read {
        tradability: &'a TradabilityRead,
        halted: &'a BTreeMap<Symbol, HaltSignal>,
    },
}

/// Why a name cannot trade this session, so a solve holds it where the book holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Untraded {
    Untradable,
    Unlisted,
    /// No reading of the name was taken, so nothing vouches for it.
    Unread,
    Halted {
        signal: HaltSignal,
    },
    /// Its leg added exposure in a delta the decision's licence refused, so the solve that follows holds it.
    Unlicensed,
    /// It trades whole shares only and the book holds a fractional short, from which no whole trade reaches a holding.
    FractionalShort,
}

/// How one name trades this session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trading {
    Untraded(Untraded),
    /// Trades; `whole` when only whole shares, and `borrow` its short sale, none when it was not read.
    Traded {
        whole: bool,
        borrow: Option<Shortability>,
    },
}

impl Trading {
    fn of(venue: &Venue<'_>, symbol: &Symbol, held: Position) -> Self {
        let (tradability, halted) = match venue {
            Venue::Unrestricted => {
                return Self::Traded {
                    whole: false,
                    borrow: Some(Shortability::EasyToBorrow),
                };
            }
            Venue::Read {
                tradability,
                halted,
            } => (tradability, halted),
        };
        if let Some(signal) = halted.get(symbol) {
            return Self::Untraded(Untraded::Halted { signal: *signal });
        }
        let borrow = tradability.shortability(symbol);
        match tradability.tradability(symbol) {
            Some(Tradability::Fractionable) => Self::Traded {
                whole: false,
                borrow,
            },
            Some(Tradability::WholeSharesOnly) => {
                match held.units() < 0 && held.units() % i128::from(SHARE_SCALE) != 0 {
                    true => Self::Untraded(Untraded::FractionalShort),
                    false => Self::Traded {
                        whole: true,
                        borrow,
                    },
                }
            }
            Some(Tradability::Untradable) => Self::Untraded(Untraded::Untradable),
            Some(Tradability::Unlisted) => Self::Untraded(Untraded::Unlisted),
            None => Self::Untraded(Untraded::Unread),
        }
    }
}

/// One decision's objective and risk; risk is required, so no strategy can formulate without it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    objective: Objective,
    risk: Risk,
    /// The wanted and held symbols that have a price, read only when risk is capped.
    prices: BTreeMap<Symbol, Price>,
    /// Each name barred for its loss with the loss that barred it, read only when risk is capped.
    barred: BTreeMap<Symbol, Cash>,
    /// The book's positions, which a name that cannot trade is held at.
    held: BTreeMap<Symbol, Position>,
    /// How each wanted or held name trades this session.
    trading: BTreeMap<Symbol, Trading>,
}

impl Problem {
    pub fn objective(&self) -> &Objective {
        &self.objective
    }

    pub fn risk(&self) -> Risk {
        self.risk
    }

    /// The wanted symbols capped risk could not price, which are held at zero; the book holds none of them, or risk
    /// would have refused to value it.
    fn unpriced(&self) -> BTreeSet<Symbol> {
        match self.risk {
            Risk::Flat(_) => BTreeSet::new(),
            Risk::Capped { .. } => self
                .objective
                .wanted_for(|symbol| self.held(symbol))
                .holdings()
                .keys()
                .filter(|symbol| !self.prices.contains_key(*symbol))
                .cloned()
                .collect(),
        }
    }

    /// The targets the problem admits: its risk and the net band of priced couplings, with every unpriced and every
    /// barred symbol excluded.
    pub fn constraints(&self) -> Constraints {
        let net = match &self.objective {
            Objective::Joint(energy) => match energy.couplings() {
                Couplings::Priced { net, .. } => match net.width() {
                    NetWidth::Bound(net) => Constraints::from(Constraint::Net(net)),
                    NetWidth::Vanished => Constraints::empty(),
                },
                Couplings::Declared => Constraints::empty(),
            },
            Objective::Nearest(_) => Constraints::empty(),
        };
        concatenate(
            self.unpriced()
                .into_iter()
                .chain(self.barred.keys().cloned())
                .map(|symbol| Constraints::from(Constraint::Excluded(symbol)))
                .chain([self.risk.constraints(), net]),
        )
    }

    /// The loss that barred `symbol` for the session, absent when it is not barred or risk is flat.
    pub fn barred(&self, symbol: &Symbol) -> Option<Cash> {
        self.barred.get(symbol).copied()
    }

    /// The price of a wanted or held symbol, absent when risk is flat or the symbol is unpriced.
    pub fn price(&self, symbol: &Symbol) -> Option<Price> {
        self.prices.get(symbol).copied()
    }

    /// The book's position in `symbol`.
    pub fn held(&self, symbol: &Symbol) -> Position {
        self.held
            .get(symbol)
            .copied()
            .unwrap_or_else(|| Position::from_units(0))
    }

    /// The symbols the book holds.
    pub fn holdings(&self) -> impl Iterator<Item = &Symbol> {
        self.held.keys()
    }

    /// This problem with each of `symbols` held where the book holds it, as a refused licence's legs are.
    pub fn unlicensed(&self, symbols: &BTreeSet<Symbol>) -> Self {
        let mut held = self.clone();
        for symbol in symbols {
            held.trading
                .insert(symbol.clone(), Trading::Untraded(Untraded::Unlicensed));
        }
        held
    }

    /// How `symbol` trades this session; a name neither wanted nor held is read as unread.
    pub fn trading(&self, symbol: &Symbol) -> Trading {
        self.trading
            .get(symbol)
            .copied()
            .unwrap_or(Trading::Untraded(Untraded::Unread))
    }
}

/// The problem of reaching `objective` within `limits`, given where the session stands, the equity it opened with, the
/// book now, the names barred for their loss, a price for every symbol held or wanted and how each trades at `venue`;
/// refused when risk must value a holding with no price, or caps the target while `losses` could not be measured,
/// while a wanted symbol with no price is held at zero.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one independent input the problem is formulated from"
)]
pub fn formulate(
    limits: &Limits,
    phase: SessionPhase,
    opening: Cash,
    book: &Book,
    losses: Result<&NameLosses, &ValuationRefusal>,
    price: impl Fn(&Symbol) -> Option<Price>,
    objective: impl Into<Objective>,
    venue: &Venue<'_>,
) -> Result<Problem, ValuationRefusal> {
    let objective = objective.into();
    let risk = limits.risk(phase, opening, book, &price)?;
    let wanted = objective.wanted(book);
    let named: BTreeSet<&Symbol> = wanted
        .holdings()
        .keys()
        .chain(book.positions().keys())
        .collect();
    let (prices, barred) = match risk {
        Risk::Flat(_) => (BTreeMap::new(), BTreeMap::new()),
        Risk::Capped { .. } => (
            named
                .iter()
                .filter_map(|symbol| Some(((*symbol).clone(), price(symbol)?)))
                .collect(),
            losses.map_err(Clone::clone)?.barred().clone(),
        ),
    };
    let trading = named
        .iter()
        .map(|symbol| {
            let trading = Trading::of(venue, symbol, book.position(symbol));
            ((*symbol).clone(), trading)
        })
        .collect();
    Ok(Problem {
        objective,
        risk,
        prices,
        barred,
        held: book.positions().clone(),
        trading,
    })
}

#[cfg(test)]
mod tests {
    use chrono::TimeDelta;

    use super::*;
    use crate::common::energy::{Term, fixtures};
    use crate::common::market::Shares;
    use crate::common::strategy::Holding;

    /// A joint problem excludes an unpriced wanted symbol while admitting a priced kept holding.
    #[test]
    fn test_joint_problem_constraints_exclude_unpriced_want_and_admit_kept_holding() {
        let dollar = 1_000_000_000_000_i128;
        let aaa = Symbol::new("AAA").unwrap();
        let bbb = Symbol::new("BBB").unwrap();
        let book = Book::reported(
            Cash::from_units(20_000 * dollar),
            [(aaa.clone(), Position::from_units(10_000_000))],
        );
        let energy = Energy::assemble([
            Term::Field {
                symbol: aaa.clone(),
                field: fixtures::kept(0, 10_000),
            },
            Term::Field {
                symbol: bbb.clone(),
                field: fixtures::field(Holding::Long(Shares::whole(5).unwrap()), 10_000),
            },
            Term::Couplings(Couplings::Declared),
        ])
        .unwrap();
        let limits = Limits::new(
            Cash::from_units(100_000 * dollar),
            Cash::from_units(50_000 * dollar),
            Cash::from_units(1_000 * dollar),
            Cash::from_units(1_000 * dollar),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let price = |symbol: &Symbol| match symbol.as_str() {
            "AAA" => Some(Price::from_ticks(10_000_000).unwrap()),
            _ => None,
        };
        let problem = formulate(
            &limits,
            SessionPhase::Open {
                until_close: TimeDelta::hours(2),
            },
            book.value(price).unwrap(),
            &book,
            Ok(&NameLosses::default()),
            price,
            Objective::Joint(energy),
            &Venue::Unrestricted,
        )
        .unwrap();
        let constraints = problem.constraints();
        let kept_only = Target::new(BTreeMap::from([(
            aaa.clone(),
            Holding::Long(Shares::whole(10).unwrap()),
        )]));
        let with_unpriced = Target::new(BTreeMap::from([
            (aaa, Holding::Long(Shares::whole(10).unwrap())),
            (bbb, Holding::Long(Shares::whole(5).unwrap())),
        ]));
        assert_eq!(constraints.admits(&kept_only, price), Ok(true));
        assert_eq!(constraints.admits(&with_unpriced, price), Ok(false));
    }
}
