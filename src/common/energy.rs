//! The joint objective: an energy over the book assembled at each decision from a closed set of term kinds, the
//! field each name's forecast sets, what moving from the book costs, and how holdings couple through their covariance.

use std::collections::BTreeMap;

use crate::common::book::Cash;
use crate::common::cost::PerShare;
use crate::common::covariance::Covariance;
use crate::common::laboratory::sharpe::{
    DAILY_RETURN_TARGET_HUNDREDTHS, SESSIONS_PER_YEAR, SHARPE_MARGIN_OVER_INDEX,
};
use crate::common::market::Symbol;
use crate::common::risk::DollarLimit;
use crate::common::strategy::{Decided, Holding, Target, Want};

/// One name's field: each share toward `wanted`, on its side and no further, pulls as `pull` says; a share past
/// `wanted` or on the other side is worth nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Field {
    wanted: Holding,
    pull: Pull,
}

/// What each share toward a field's holding is worth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pull {
    /// The forecast net of the exit's priced cost, per share.
    Priced(PerShare),
    /// Wanted at its holding with no price on it, as a keep, a paper exercise or a nearest target's holding is, so a
    /// priced solve holds it as fixed exposure rather than read it as worth nothing.
    Held,
}

impl Field {
    pub fn wanted(&self) -> Holding {
        self.wanted
    }

    pub fn pull(&self) -> Pull {
        self.pull
    }
}

/// The price of a book's variance in dollars per dollar squared, derived from the target Sharpe ratio, the daily
/// return target and the equity, so a book at the target's mean and variance is the one the energy prefers; held as
/// an exact ratio of `numerator` to `denominator` per millionth of a dollar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Temperature {
    numerator: u128,
    denominator: u128,
}

/// Why no temperature was derived, with the value that refused it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TemperatureRefusal {
    #[error("a target Sharpe of {hundredths} hundredths is not positive")]
    TargetNotPositive { hundredths: i64 },
    #[error("a target Sharpe of {hundredths} hundredths squares past the integer range")]
    TargetBeyondRange { hundredths: i64 },
    #[error("an equity of {} units is under a millionth of a dollar", .equity.units())]
    EquityNotPositive { equity: Cash },
}

impl Temperature {
    /// The temperature at the target Sharpe, `index_sharpe_hundredths` plus the margin over it, and `equity`: a mean
    /// `m` and variance `v` per dollar of equity at the target satisfy `m / v = S^2 / (252 m_daily)`, and a book `k`
    /// times the target's has energy `-k m + T k^2 v`, least at `k = 1` when `T = m / (2 v)`; the same over any horizon.
    pub fn derived(index_sharpe_hundredths: i64, equity: Cash) -> Result<Self, TemperatureRefusal> {
        // The thesis constants are whole hundredths and whole sessions, so the conversion is exact.
        let margin = (SHARPE_MARGIN_OVER_INDEX * 100.0).round() as i64;
        let target = index_sharpe_hundredths.checked_add(margin).ok_or(
            TemperatureRefusal::TargetBeyondRange {
                hundredths: index_sharpe_hundredths,
            },
        )?;
        let hundredths = u128::try_from(target)
            .ok()
            .filter(|target| *target > 0)
            .ok_or(TemperatureRefusal::TargetNotPositive { hundredths: target })?;
        let millionths = u128::try_from(equity.units() / 1_000_000)
            .ok()
            .filter(|millionths| *millionths > 0)
            .ok_or(TemperatureRefusal::EquityNotPositive { equity })?;
        let sessions = SESSIONS_PER_YEAR as u128;
        let daily = u128::try_from(DAILY_RETURN_TARGET_HUNDREDTHS)
            .expect("the daily return target is positive");
        // S^2 is hundredths^2 / 1e4 and m_daily is hundredths of a basis point, 1e-6; together a factor of 100.
        // Both terms fit `i128`, so a solve reads them without saturating.
        let numerator = hundredths
            .checked_mul(hundredths)
            .and_then(|squared| squared.checked_mul(100))
            .filter(|numerator| i128::try_from(*numerator).is_ok())
            .ok_or(TemperatureRefusal::TargetBeyondRange { hundredths: target })?;
        Ok(Self {
            numerator,
            denominator: 2 * sessions * daily * millionths,
        })
    }

    pub fn numerator(self) -> u128 {
        self.numerator
    }

    pub fn denominator(self) -> u128 {
        self.denominator
    }
}

/// How holdings couple: declared none by a strategy whose names it holds independent, or priced by a covariance at a
/// temperature with a loose band on the net worth as the backstop to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Couplings {
    /// A declaration that the strategy prices no risk between names, never a covariance left unmeasured.
    Declared,
    Priced {
        covariance: Covariance,
        temperature: Temperature,
        net: DollarLimit,
    },
}

/// One term of an energy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Term {
    Field {
        symbol: Symbol,
        field: Field,
    },
    /// What each share of exposure added beyond the book in `symbol` costs: the entry's priced cost and the cost's
    /// error, so a leg whose field does not clear it is left where the book is.
    Transition {
        symbol: Symbol,
        cost: PerShare,
    },
    Couplings(Couplings),
}

/// Why terms did not assemble into an energy, with the name or value that refused them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AssemblyRefusal {
    #[error("{symbol} has two fields")]
    TwoFields { symbol: Symbol },
    #[error("{symbol} has two transition costs")]
    TwoTransitions { symbol: Symbol },
    #[error("the couplings were declared twice")]
    TwoCouplings,
    #[error("no couplings were declared, not even none")]
    NoCouplings,
    #[error("{symbol} has a negative {value}")]
    Negative { symbol: Symbol, value: PerShare },
    #[error("{symbol} has a transition cost and no field")]
    TransitionWithoutField { symbol: Symbol },
    #[error("{symbol} has a field the priced couplings do not cover")]
    Uncovered { symbol: Symbol },
}

/// An assembled energy: each name's field and transition cost, and the couplings declared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Energy {
    fields: BTreeMap<Symbol, Field>,
    transitions: BTreeMap<Symbol, PerShare>,
    couplings: Couplings,
}

impl Energy {
    /// The energy `terms` assemble: one field and at most one transition per name, every transition on a field, values
    /// and costs nonnegative, and couplings declared exactly once and covering every field when priced.
    pub fn assemble(terms: impl IntoIterator<Item = Term>) -> Result<Self, AssemblyRefusal> {
        let mut fields = BTreeMap::new();
        let mut transitions = BTreeMap::new();
        let mut couplings = None;
        for term in terms {
            match term {
                Term::Field { symbol, field } => {
                    match field.pull {
                        Pull::Priced(value) if value < PerShare::ZERO => {
                            return Err(AssemblyRefusal::Negative { symbol, value });
                        }
                        Pull::Priced(_) | Pull::Held => {}
                    }
                    if fields.insert(symbol.clone(), field).is_some() {
                        return Err(AssemblyRefusal::TwoFields { symbol });
                    }
                }
                Term::Transition { symbol, cost } => {
                    if cost < PerShare::ZERO {
                        return Err(AssemblyRefusal::Negative {
                            symbol,
                            value: cost,
                        });
                    }
                    if transitions.insert(symbol.clone(), cost).is_some() {
                        return Err(AssemblyRefusal::TwoTransitions { symbol });
                    }
                }
                Term::Couplings(declared) => {
                    if couplings.replace(declared).is_some() {
                        return Err(AssemblyRefusal::TwoCouplings);
                    }
                }
            }
        }
        let couplings = couplings.ok_or(AssemblyRefusal::NoCouplings)?;
        if let Some(symbol) = transitions
            .keys()
            .find(|symbol| !fields.contains_key(*symbol))
        {
            return Err(AssemblyRefusal::TransitionWithoutField {
                symbol: symbol.clone(),
            });
        }
        match &couplings {
            Couplings::Declared => {}
            Couplings::Priced { covariance, .. } => {
                if let Some(symbol) = fields
                    .keys()
                    .find(|symbol| covariance.index(symbol).is_none())
                {
                    return Err(AssemblyRefusal::Uncovered {
                        symbol: symbol.clone(),
                    });
                }
            }
        }
        Ok(Self {
            fields,
            transitions,
            couplings,
        })
    }

    /// The energy a live decision's wants set, couplings declared none: an admitted entry's field is its forecast net
    /// of the exit's priced cost and its transition the entry's priced cost plus the cost's error, so the field clears
    /// the transition exactly when the net clears the floor; a keep or a paper exercise is held at its holding with no
    /// transition. A rebate that would make either negative is held at zero, which keeps that order.
    pub fn of(decided: &Decided) -> Self {
        let mut fields = BTreeMap::new();
        let mut transitions = BTreeMap::new();
        for (symbol, want) in decided.wants() {
            let pull = match want {
                Want::Keep(_) | Want::Exercise { .. } => Pull::Held,
                Want::Enter { admitted, .. } => {
                    let entry = admitted.expected().entry();
                    let value = admitted
                        .net()
                        .plus(entry)
                        .expect("a net and its entry cost lie within a price");
                    let cost = entry
                        .plus(admitted.floor())
                        .expect("an entry cost and a floor lie within a price");
                    transitions.insert(symbol.clone(), cost.max(PerShare::ZERO));
                    Pull::Priced(value.max(PerShare::ZERO))
                }
            };
            let field = Field {
                wanted: want.holding(),
                pull,
            };
            fields.insert(symbol.clone(), field);
        }
        Self {
            fields,
            transitions,
            couplings: Couplings::Declared,
        }
    }

    /// The energy whose ground state, under no cut, is `target`: each holding held, no couplings.
    pub fn reaching(target: &Target) -> Self {
        Self {
            fields: target
                .holdings()
                .iter()
                .map(|(symbol, holding)| {
                    let field = Field {
                        wanted: *holding,
                        pull: Pull::Held,
                    };
                    (symbol.clone(), field)
                })
                .collect(),
            transitions: BTreeMap::new(),
            couplings: Couplings::Declared,
        }
    }

    pub fn fields(&self) -> &BTreeMap<Symbol, Field> {
        &self.fields
    }

    /// The cost per share of exposure added in `symbol`, zero when it has no transition term.
    pub fn transition(&self, symbol: &Symbol) -> PerShare {
        self.transitions
            .get(symbol)
            .copied()
            .unwrap_or(PerShare::ZERO)
    }

    /// Whether `symbol` is taken to its room's end: no field, a held one, or a priced one strictly above its
    /// transition, as `PricedCost::admit` admits a net strictly above its floor.
    pub fn clears(&self, symbol: &Symbol) -> bool {
        match self.fields.get(symbol).map(Field::pull) {
            None | Some(Pull::Held) => true,
            Some(Pull::Priced(value)) => self
                .transitions
                .get(symbol)
                .is_none_or(|cost| value > *cost),
        }
    }

    pub fn couplings(&self) -> &Couplings {
        &self.couplings
    }

    /// The holdings the fields want, which no solve exceeds.
    pub fn wanted(&self) -> Target {
        Target::new(
            self.fields
                .iter()
                .map(|(symbol, field)| (symbol.clone(), field.wanted))
                .collect::<BTreeMap<_, _>>(),
        )
    }
}

#[cfg(test)]
pub(crate) mod fixtures {
    use super::{Field, Holding, PerShare, Pull};

    pub fn field(wanted: Holding, value: i64) -> Field {
        Field {
            wanted,
            pull: Pull::Priced(PerShare::from_millionths(value).unwrap()),
        }
    }

    pub fn held(wanted: Holding) -> Field {
        Field {
            wanted,
            pull: Pull::Held,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::field;
    use super::*;
    use crate::common::market::Shares;

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn long(count: u64) -> Holding {
        Holding::from(Shares::whole(count).unwrap())
    }

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    /// An S of 2.5 (an index at 0.5 plus the margin of 2), 8 basis points a day and $20,000: 6.25 / (2 x 252 x 0.0008
    /// x 20,000) is about 0.000775 per dollar, 7.75e-10 per millionth.
    #[test]
    fn test_the_temperature_is_derived_from_the_targets_and_the_equity() {
        let equity = Cash::from_units(20_000 * 1_000_000_000_000);
        let temperature = Temperature::derived(50, equity).unwrap();
        assert_eq!(
            (temperature.numerator(), temperature.denominator()),
            (6_250_000, 8_064_000_000_000_000)
        );
        assert_eq!(
            Temperature::derived(-200, equity),
            Err(TemperatureRefusal::TargetNotPositive { hundredths: 0 })
        );
        assert_eq!(
            Temperature::derived(i64::MAX - 200, equity),
            Err(TemperatureRefusal::TargetBeyondRange {
                hundredths: i64::MAX
            })
        );
        assert_eq!(
            Temperature::derived(50, Cash::from_units(999_999)),
            Err(TemperatureRefusal::EquityNotPositive {
                equity: Cash::from_units(999_999)
            })
        );
    }

    #[test]
    fn test_terms_assemble_once_each_with_couplings_declared() {
        let terms = [
            Term::Field {
                symbol: symbol("AAA"),
                field: field(long(1), 10),
            },
            Term::Transition {
                symbol: symbol("AAA"),
                cost: per_share(4),
            },
            Term::Couplings(Couplings::Declared),
        ];
        let energy = Energy::assemble(terms.clone()).unwrap();
        assert_eq!(energy.transition(&symbol("AAA")), per_share(4));
        assert_eq!(energy.transition(&symbol("BBB")), PerShare::ZERO);
        let twice = terms.iter().cloned().chain([terms[0].clone()]);
        assert_eq!(
            Energy::assemble(twice),
            Err(AssemblyRefusal::TwoFields {
                symbol: symbol("AAA")
            })
        );
        assert_eq!(
            Energy::assemble(terms[..2].iter().cloned()),
            Err(AssemblyRefusal::NoCouplings)
        );
        assert_eq!(
            Energy::assemble([terms[1].clone(), terms[2].clone()]),
            Err(AssemblyRefusal::TransitionWithoutField {
                symbol: symbol("AAA")
            })
        );
        assert_eq!(
            Energy::assemble([
                Term::Transition {
                    symbol: symbol("AAA"),
                    cost: per_share(-1)
                },
                terms[2].clone()
            ]),
            Err(AssemblyRefusal::Negative {
                symbol: symbol("AAA"),
                value: per_share(-1)
            })
        );
    }

    #[test]
    fn test_priced_couplings_must_cover_every_field() {
        let covariance = Covariance::new(vec![symbol("BBB")], vec![1]).unwrap();
        let temperature = Temperature::derived(50, Cash::from_units(1_000_000_000_000)).unwrap();
        let net = DollarLimit::new(Cash::from_units(1_000_000_000_000)).unwrap();
        assert_eq!(
            Energy::assemble([
                Term::Field {
                    symbol: symbol("AAA"),
                    field: field(long(1), 0)
                },
                Term::Couplings(Couplings::Priced {
                    covariance,
                    temperature,
                    net
                }),
            ]),
            Err(AssemblyRefusal::Uncovered {
                symbol: symbol("AAA")
            })
        );
    }
}
