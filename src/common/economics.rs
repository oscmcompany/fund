//! The viability equation's economics half: the fee stream fee terms and capital earn against the costs of running
//! the fund, and the assets it breaks even at, from a private parameters file whose values live in the launch Doc.

use std::collections::BTreeMap;

use serde::Deserialize;

use crate::common::book::Cash;
use crate::common::laboratory::sharpe::SESSIONS_PER_YEAR;

/// Hundredths of a basis point in a whole, the scale an `AnnualRate` counts in.
pub const RATE_SCALE: i128 = 1_000_000;

/// The most dollars one amount of the file may state, which keeps every product of an amount and two rates in an i128.
pub const MAXIMUM_DOLLARS: i64 = 1_000_000_000_000;

/// The largest annual rate held, 10,000% either way, past which a return is a broken reading rather than a year.
const MAXIMUM_RATE: i128 = 100 * RATE_SCALE;

/// A rate a year in hundredths of a basis point, `RATE_SCALE` being 100%.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AnnualRate(i128);

/// A rate beyond `MAXIMUM_RATE` either way, or a daily mean that is not finite, with the value read.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("{value} is not an annual rate this module holds")]
pub struct RateRefusal {
    pub value: f64,
}

impl AnnualRate {
    pub fn from_basis_points(basis_points: i64) -> Result<Self, RateRefusal> {
        let hundredths = i128::from(basis_points) * 100;
        match hundredths.abs() <= MAXIMUM_RATE {
            true => Ok(Self(hundredths)),
            false => Err(RateRefusal {
                value: basis_points as f64,
            }),
        }
    }

    /// A mean daily return over `SESSIONS_PER_YEAR` sessions, uncompounded, rounded to a hundredth of a basis point.
    pub fn annualized(daily_mean: f64) -> Result<Self, RateRefusal> {
        let hundredths = (daily_mean * SESSIONS_PER_YEAR * RATE_SCALE as f64).round();
        match hundredths.is_finite() && hundredths.abs() <= MAXIMUM_RATE as f64 {
            true => Ok(Self(hundredths as i128)),
            false => Err(RateRefusal { value: daily_mean }),
        }
    }

    pub fn hundredths_of_basis_points(self) -> i128 {
        self.0
    }
}

/// The fund's fee terms, its annual costs by line and the capital the fees are charged on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Economics {
    management_fee: AnnualRate,
    /// The share of the return above the hurdle taken as the performance fee.
    performance_fee: AnnualRate,
    hurdle: AnnualRate,
    costs: BTreeMap<String, Cash>,
    capital: Cash,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EconomicsFile {
    capital_dollars: i64,
    management_fee_basis_points: i64,
    performance_fee_basis_points: i64,
    hurdle_basis_points: i64,
    #[serde(default)]
    cost: Vec<CostLine>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CostLine {
    name: String,
    annual_dollars: i64,
}

/// Why an economics file was refused, with the value that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EconomicsRefusal {
    #[error("the economics file is not readable: {reason}")]
    Unreadable { reason: String },
    #[error("{field} of {dollars} dollars is outside 0 to {MAXIMUM_DOLLARS}")]
    Dollars { field: String, dollars: i64 },
    #[error("{field} of {basis_points} basis points is outside 0 to 10,000")]
    FeeShare { field: String, basis_points: i64 },
    #[error("{0}")]
    Rate(RateRefusal),
    #[error("a cost line has no name")]
    Unnamed,
    #[error("the cost line {name} is stated twice")]
    StatedTwice { name: String },
}

impl Economics {
    /// Reads the economics file's TOML: whole-dollar `capital_dollars`, the three rates in basis points and one
    /// `[[cost]]` per annual cost line; any other key is refused.
    pub fn parse(text: &str) -> Result<Self, EconomicsRefusal> {
        let file: EconomicsFile =
            toml::from_str(text).map_err(|error| EconomicsRefusal::Unreadable {
                reason: error.to_string(),
            })?;
        let fee = |field: &str, basis_points: i64| match (0..=10_000).contains(&basis_points) {
            true => AnnualRate::from_basis_points(basis_points).map_err(EconomicsRefusal::Rate),
            false => Err(EconomicsRefusal::FeeShare {
                field: field.to_string(),
                basis_points,
            }),
        };
        let mut costs = BTreeMap::new();
        let mut total = 0;
        for line in file.cost {
            if line.name.trim().is_empty() {
                return Err(EconomicsRefusal::Unnamed);
            }
            let amount = dollars(&line.name, line.annual_dollars)?;
            total += line.annual_dollars;
            dollars("the costs' total", total)?;
            if costs.insert(line.name.clone(), amount).is_some() {
                return Err(EconomicsRefusal::StatedTwice { name: line.name });
            }
        }
        Ok(Self {
            management_fee: fee(
                "management_fee_basis_points",
                file.management_fee_basis_points,
            )?,
            performance_fee: fee(
                "performance_fee_basis_points",
                file.performance_fee_basis_points,
            )?,
            hurdle: AnnualRate::from_basis_points(file.hurdle_basis_points)
                .map_err(EconomicsRefusal::Rate)?,
            costs,
            capital: dollars("capital_dollars", file.capital_dollars)?,
        })
    }

    pub fn costs(&self) -> &BTreeMap<String, Cash> {
        &self.costs
    }

    pub fn capital(&self) -> Cash {
        self.capital
    }

    /// Every cost line's annual amount together.
    pub fn annual_costs(&self) -> Cash {
        Cash::from_units(self.costs.values().map(|cost| cost.units()).sum())
    }

    /// The fees a year of `return_before_fees` on the stated capital earns, beside the year's costs.
    pub fn fee_stream(&self, return_before_fees: AnnualRate) -> FeeStream {
        let capital = self.capital.units();
        FeeStream {
            management: Cash::from_units(capital * self.management_fee.0 / RATE_SCALE),
            performance: Cash::from_units(
                capital * self.performance_fee.0 / RATE_SCALE * self.excess(return_before_fees)
                    / RATE_SCALE,
            ),
            costs: self.annual_costs(),
        }
    }

    /// The least capital whose fees at `return_before_fees` cover the year's costs, rounded up to a `Cash` unit.
    pub fn break_even(&self, return_before_fees: AnnualRate) -> Result<Cash, BreakEvenRefusal> {
        let rate = self.management_fee.0 * RATE_SCALE
            + self.performance_fee.0 * self.excess(return_before_fees);
        match rate > 0 {
            true => {
                let owed = self.annual_costs().units() * RATE_SCALE * RATE_SCALE;
                Ok(Cash::from_units((owed + rate - 1) / rate))
            }
            false => Err(BreakEvenRefusal::NoFeeIncome {
                return_before_fees: return_before_fees.0,
            }),
        }
    }

    /// The return above the hurdle, which the performance fee is a share of; none at or below it.
    fn excess(&self, return_before_fees: AnnualRate) -> i128 {
        (return_before_fees.0 - self.hurdle.0).max(0)
    }
}

/// `amount` whole dollars of `field` as `Cash`, refused below zero or past `MAXIMUM_DOLLARS`.
fn dollars(field: &str, amount: i64) -> Result<Cash, EconomicsRefusal> {
    match (0..=MAXIMUM_DOLLARS).contains(&amount) {
        true => Ok(Cash::from_units(i128::from(amount) * Cash::PER_DOLLAR)),
        false => Err(EconomicsRefusal::Dollars {
            field: field.to_string(),
            dollars: amount,
        }),
    }
}

/// A year's fees by kind and the year's costs, whose difference is what running the fund nets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeeStream {
    management: Cash,
    performance: Cash,
    costs: Cash,
}

impl FeeStream {
    pub fn management(self) -> Cash {
        self.management
    }

    pub fn performance(self) -> Cash {
        self.performance
    }

    pub fn costs(self) -> Cash {
        self.costs
    }

    /// The fees less the costs, negative when the fees fall short.
    pub fn net(self) -> Cash {
        Cash::from_units(self.management.units() + self.performance.units() - self.costs.units())
    }
}

/// Why no capital breaks even: the fees earn nothing at this return, with the return read, in hundredths of a basis
/// point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BreakEvenRefusal {
    #[error("no fee is earned at a return of {return_before_fees} hundredths of a basis point")]
    NoFeeIncome { return_before_fees: i128 },
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A synthetic file: $1,000,000 of capital, 1% and 10% over a 5% hurdle, and $40,000 and $20,000 of costs.
    const SYNTHETIC: &str = r#"
capital_dollars = 1000000
management_fee_basis_points = 100
performance_fee_basis_points = 1000
hurdle_basis_points = 500

[[cost]]
name = "salaries"
annual_dollars = 40000

[[cost]]
name = "market data"
annual_dollars = 20000
"#;

    fn dollars_of(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    fn percent(whole: i64) -> AnnualRate {
        AnnualRate::from_basis_points(whole * 100).unwrap()
    }

    #[test]
    fn test_the_file_reads_its_lines_and_total() {
        let economics = Economics::parse(SYNTHETIC).unwrap();
        let names: Vec<&str> = economics.costs().keys().map(String::as_str).collect();
        assert_eq!(names, ["market data", "salaries"]);
        assert_eq!(economics.annual_costs(), dollars_of(60_000));
        assert_eq!(economics.capital(), dollars_of(1_000_000));
    }

    /// At 15% a year: 1% of $1,000,000 is $10,000, and 10% of the 10% above the hurdle is another $10,000, so the
    /// fund nets -$40,000 against $60,000 of costs.
    #[test]
    fn test_the_fee_stream_is_management_plus_a_share_above_the_hurdle() {
        let stream = Economics::parse(SYNTHETIC).unwrap().fee_stream(percent(15));
        assert_eq!(
            (stream.management(), stream.performance(), stream.costs()),
            (dollars_of(10_000), dollars_of(10_000), dollars_of(60_000))
        );
        assert_eq!(stream.net(), dollars_of(-40_000));
        let below = Economics::parse(SYNTHETIC).unwrap().fee_stream(percent(3));
        assert_eq!(below.performance(), Cash::default());
    }

    /// $60,000 of costs at 1% breaks even at $6,000,000; at 15% the fees earn 2% and it breaks even at $3,000,000.
    #[test]
    fn test_break_even_is_the_costs_over_the_fee_rate() {
        let economics = Economics::parse(SYNTHETIC).unwrap();
        assert_eq!(economics.break_even(percent(0)), Ok(dollars_of(6_000_000)));
        assert_eq!(economics.break_even(percent(15)), Ok(dollars_of(3_000_000)));
        let performance_only = Economics::parse(&SYNTHETIC.replace(
            "management_fee_basis_points = 100",
            "management_fee_basis_points = 0",
        ))
        .unwrap();
        assert_eq!(
            performance_only.break_even(percent(4)),
            Err(BreakEvenRefusal::NoFeeIncome {
                return_before_fees: 40_000
            })
        );
    }

    /// $100 of costs at 3% leaves a remainder, which rounds the capital up rather than short of covering them.
    #[test]
    fn test_break_even_rounds_up() {
        let economics = Economics::parse(
            "capital_dollars = 0\nmanagement_fee_basis_points = 300\nperformance_fee_basis_points = 0\n\
             hurdle_basis_points = 0\n[[cost]]\nname = \"hosting\"\nannual_dollars = 100\n",
        )
        .unwrap();
        assert_eq!(
            economics.break_even(percent(0)),
            Ok(Cash::from_units(3_333_333_333_333_334))
        );
    }

    #[test]
    fn test_a_file_outside_its_bounds_is_refused() {
        let refused = |from: &str, to: &str| Economics::parse(&SYNTHETIC.replace(from, to));
        assert_eq!(
            refused(
                "performance_fee_basis_points = 1000",
                "performance_fee_basis_points = 10001"
            ),
            Err(EconomicsRefusal::FeeShare {
                field: "performance_fee_basis_points".to_string(),
                basis_points: 10_001
            })
        );
        assert_eq!(
            refused("annual_dollars = 20000", "annual_dollars = -1"),
            Err(EconomicsRefusal::Dollars {
                field: "market data".to_string(),
                dollars: -1
            })
        );
        assert_eq!(
            refused("\"market data\"", "\"salaries\""),
            Err(EconomicsRefusal::StatedTwice {
                name: "salaries".to_string()
            })
        );
        assert!(matches!(
            refused("hurdle_basis_points", "hurdle"),
            Err(EconomicsRefusal::Unreadable { .. })
        ));
    }

    /// Eight basis points a session over 252 sessions is 20.16% a year.
    #[test]
    fn test_a_daily_mean_annualizes_to_hundredths_of_a_basis_point() {
        assert_eq!(
            AnnualRate::annualized(0.0008).map(AnnualRate::hundredths_of_basis_points),
            Ok(201_600)
        );
        assert!(AnnualRate::annualized(f64::NAN).is_err());
    }
}
