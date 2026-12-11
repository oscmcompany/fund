//! A point-in-time covariance of returns from the market, the twelve industries and each name's residual, every loading
//! shrunk toward the cross-section by its own error; read against a null that rotates each name's series out of step.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};

use crate::common::market::Symbol;
use crate::common::market::industry::Industry;

/// The market factor and the twelve industry factors, the market first.
const FACTORS: usize = 13;

/// The fewest periods a name is measured over: a slope and a mean leave one degree of freedom for its residual.
const LEAST_OBSERVATIONS: usize = 3;

/// The millionths a return is counted in; a covariance entry is in their square.
const RETURN_SCALE: f64 = 1_000_000.0;

/// One period's returns, known at `known_at`: the market's and each name's that traded through it.
#[derive(Debug, Clone, PartialEq)]
pub struct Period {
    known_at: DateTime<Utc>,
    market: f64,
    returns: BTreeMap<Symbol, f64>,
}

impl Period {
    pub fn new(known_at: DateTime<Utc>, market: f64, returns: BTreeMap<Symbol, f64>) -> Self {
        Self {
            known_at,
            market,
            returns,
        }
    }
}

/// Why no covariance was fitted, with the count or instant that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CovarianceRefusal {
    #[error("{periods} periods were known by then, fewer than {LEAST_OBSERVATIONS}")]
    TooFewPeriods { periods: usize },
    #[error("the market return did not vary over the periods")]
    FlatMarket,
    #[error("a return of {value} is not finite")]
    NotFinite { value: f64 },
}

/// Why a name has no loading, with the observations it had.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Unmeasured {
    #[error("{observations} observations, fewer than {LEAST_OBSERVATIONS}")]
    TooFewObservations { observations: usize },
    #[error("no industry was supplied for the name")]
    NoIndustry,
}

/// One name's exposure: its market beta, its loading on its industry's factor, none when the industry has no other
/// measured name, and its residual variance, each shrunk, with the standard errors they were shrunk by.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Loading {
    industry: Industry,
    market: f64,
    industry_loading: Option<f64>,
    residual: f64,
    error: LoadingError,
    /// The share of the name's variance over the periods that the two factors carry.
    explained: f64,
}

/// The standard errors of a loading's three estimates before shrinkage, the industry's none when its loading is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoadingError {
    pub market: f64,
    pub industry: Option<f64>,
    pub residual: f64,
}

impl Loading {
    pub fn market(&self) -> f64 {
        self.market
    }

    pub fn industry_loading(&self) -> Option<f64> {
        self.industry_loading
    }

    pub fn residual(&self) -> f64 {
        self.residual
    }

    pub fn error(&self) -> LoadingError {
        self.error
    }
}

/// A fitted covariance: known once its latest period was, each measured name's loading, the factors' covariance, and
/// why each unmeasured name has none.
#[derive(Debug, Clone, PartialEq)]
pub struct CovarianceModel {
    known_at: DateTime<Utc>,
    loadings: BTreeMap<Symbol, Loading>,
    factors: [[f64; FACTORS]; FACTORS],
    unmeasured: BTreeMap<Symbol, Unmeasured>,
}

/// A name's industry factor's index among `FACTORS`, after the market's.
fn factor_index(industry: Industry) -> usize {
    1 + industry as usize
}

fn mean(values: impl Iterator<Item = f64>) -> f64 {
    let (sum, count) = values.fold((0.0, 0_usize), |(sum, count), value| {
        (sum + value, count + 1)
    });
    match count {
        0 => 0.0,
        _ => sum / count as f64,
    }
}

/// Each estimate pulled toward the cross-sectional mean by the share of the spread its own sampling variance does not
/// explain, the spread net of noise read by the method of moments, so no prior strength is set.
fn shrink(estimates: &[(f64, f64)]) -> Vec<f64> {
    let center = mean(estimates.iter().map(|(value, _)| *value));
    let spread = mean(
        estimates
            .iter()
            .map(|(value, _)| (value - center) * (value - center)),
    );
    let noise = mean(estimates.iter().map(|(_, sampling)| *sampling));
    let signal = (spread - noise).max(0.0);
    estimates
        .iter()
        .map(|(value, sampling)| match signal + sampling {
            0.0 => center,
            total => center + signal / total * (value - center),
        })
        .collect()
}

/// One name's observations against the market, demeaned over the periods it traded.
struct Series {
    industry: Industry,
    /// `(period, return, market)`, each demeaned.
    points: Vec<(usize, f64, f64)>,
}

impl CovarianceModel {
    /// The covariance as known at `as_of`: only periods known by then are read, `industries` placing each name.
    pub fn fit(
        periods: &[Period],
        industries: &BTreeMap<Symbol, Industry>,
        as_of: DateTime<Utc>,
    ) -> Result<Self, CovarianceRefusal> {
        let known: Vec<&Period> = periods
            .iter()
            .filter(|period| period.known_at <= as_of)
            .collect();
        if known.len() < LEAST_OBSERVATIONS {
            return Err(CovarianceRefusal::TooFewPeriods {
                periods: known.len(),
            });
        }
        for value in known
            .iter()
            .flat_map(|period| std::iter::once(&period.market).chain(period.returns.values()))
        {
            if !value.is_finite() {
                return Err(CovarianceRefusal::NotFinite { value: *value });
            }
        }
        let known_at = known
            .iter()
            .map(|period| period.known_at)
            .max()
            .expect("at least three periods are known");
        let mut unmeasured = BTreeMap::new();
        let mut series: BTreeMap<Symbol, Series> = BTreeMap::new();
        let mut raw: BTreeMap<&Symbol, Vec<(usize, f64, f64)>> = BTreeMap::new();
        for (index, period) in known.iter().enumerate() {
            for (symbol, value) in &period.returns {
                raw.entry(symbol)
                    .or_default()
                    .push((index, *value, period.market));
            }
        }
        for (symbol, points) in raw {
            let Some(industry) = industries.get(symbol) else {
                unmeasured.insert(symbol.clone(), Unmeasured::NoIndustry);
                continue;
            };
            if points.len() < LEAST_OBSERVATIONS {
                unmeasured.insert(
                    symbol.clone(),
                    Unmeasured::TooFewObservations {
                        observations: points.len(),
                    },
                );
                continue;
            }
            let center = mean(points.iter().map(|(_, value, _)| *value));
            let market_center = mean(points.iter().map(|(_, _, market)| *market));
            series.insert(
                symbol.clone(),
                Series {
                    industry: *industry,
                    points: points
                        .into_iter()
                        .map(|(index, value, market)| {
                            (index, value - center, market - market_center)
                        })
                        .collect(),
                },
            );
        }
        let market_spread: f64 = series
            .values()
            .flat_map(|name| name.points.iter().map(|(_, _, market)| market * market))
            .sum();
        if market_spread == 0.0 {
            return Err(CovarianceRefusal::FlatMarket);
        }
        // Market betas, each with its sampling variance, then shrunk together.
        let betas: Vec<(f64, f64)> = series
            .values()
            .map(|name| {
                let spread: f64 = name
                    .points
                    .iter()
                    .map(|(_, _, market)| market * market)
                    .sum();
                let covariance: f64 = name
                    .points
                    .iter()
                    .map(|(_, value, market)| value * market)
                    .sum();
                let beta = match spread {
                    0.0 => 0.0,
                    _ => covariance / spread,
                };
                let squared_error: f64 = name
                    .points
                    .iter()
                    .map(|(_, value, market)| (value - beta * market).powi(2))
                    .sum::<f64>()
                    / (name.points.len() - 2) as f64;
                let sampling = match spread {
                    0.0 => 0.0,
                    _ => squared_error / spread,
                };
                (beta, sampling)
            })
            .collect();
        let shrunk_betas = shrink(&betas);
        // Each name's residual after the market, and each industry's factor as its names' mean residual.
        let residuals: Vec<Vec<(usize, f64)>> = series
            .values()
            .zip(&shrunk_betas)
            .map(|(name, beta)| {
                name.points
                    .iter()
                    .map(|(index, value, market)| (*index, value - beta * market))
                    .collect()
            })
            .collect();
        let mut sums: BTreeMap<(Industry, usize), (f64, usize)> = BTreeMap::new();
        let mut members: BTreeMap<Industry, usize> = BTreeMap::new();
        for (name, residual) in series.values().zip(&residuals) {
            *members.entry(name.industry).or_default() += 1;
            for (index, value) in residual {
                let entry = sums.entry((name.industry, *index)).or_default();
                entry.0 += value;
                entry.1 += 1;
            }
        }
        let factor = |industry: Industry, index: usize| -> f64 {
            sums.get(&(industry, index))
                .map_or(0.0, |(sum, count)| sum / *count as f64)
        };
        // A name's loading is read against its industry's other names, so its own residual never explains itself.
        let others = |industry: Industry, index: usize, own: f64| -> f64 {
            sums.get(&(industry, index))
                .map_or(0.0, |(sum, count)| match *count {
                    0 | 1 => 0.0,
                    _ => (sum - own) / (count - 1) as f64,
                })
        };
        // A lone name has no other in its industry, so it carries no industry loading.
        let shared = |industry: Industry| members.get(&industry).is_some_and(|count| *count > 1);
        let industry_loadings: Vec<(f64, f64)> = series
            .values()
            .zip(&residuals)
            .map(|(name, residual)| {
                if !shared(name.industry) {
                    return (0.0, 0.0);
                }
                let spread: f64 = residual
                    .iter()
                    .map(|(index, value)| others(name.industry, *index, *value).powi(2))
                    .sum();
                let covariance: f64 = residual
                    .iter()
                    .map(|(index, value)| value * others(name.industry, *index, *value))
                    .sum();
                let loading = match spread {
                    0.0 => 0.0,
                    _ => covariance / spread,
                };
                let squared_error: f64 = residual
                    .iter()
                    .map(|(index, value)| {
                        (value - loading * others(name.industry, *index, *value)).powi(2)
                    })
                    .sum::<f64>()
                    / (residual.len() - 2) as f64;
                let sampling = match spread {
                    0.0 => 0.0,
                    _ => squared_error / spread,
                };
                (loading, sampling)
            })
            .collect();
        let shared_loadings: Vec<(f64, f64)> = series
            .values()
            .zip(&industry_loadings)
            .filter(|(name, _)| shared(name.industry))
            .map(|(_, loading)| *loading)
            .collect();
        let mut shrunk_shared = shrink(&shared_loadings).into_iter();
        let shrunk_industry: Vec<Option<f64>> = series
            .values()
            .map(|name| match shared(name.industry) {
                true => Some(
                    shrunk_shared
                        .next()
                        .expect("one shrunk loading per shared name"),
                ),
                false => None,
            })
            .collect();
        let variances: Vec<(f64, f64)> = series
            .values()
            .zip(&residuals)
            .zip(&shrunk_industry)
            .map(|((name, residual), loading)| {
                let freedom = (residual.len() - 2) as f64;
                let variance = residual
                    .iter()
                    .map(|(index, value)| match loading {
                        Some(loading) => {
                            (value - loading * others(name.industry, *index, *value)).powi(2)
                        }
                        None => value.powi(2),
                    })
                    .sum::<f64>()
                    / freedom;
                (variance, 2.0 * variance * variance / freedom)
            })
            .collect();
        let shrunk_variances = shrink(&variances);
        let mut factor_rows = vec![[0.0; FACTORS]; known.len()];
        for (index, row) in factor_rows.iter_mut().enumerate() {
            row[0] = known[index].market;
            for industry in members.keys().copied().filter(|industry| shared(*industry)) {
                row[factor_index(industry)] = factor(industry, index);
            }
        }
        let factors = sample_covariance(&factor_rows);
        let loadings = series
            .iter()
            .enumerate()
            .map(|(position, (symbol, name))| {
                let total = name
                    .points
                    .iter()
                    .map(|(_, value, _)| value * value)
                    .sum::<f64>()
                    / (name.points.len() - 1) as f64;
                let residual = shrunk_variances[position].max(0.0);
                let explained = match total {
                    0.0 => 0.0,
                    _ => (1.0 - variances[position].0 / total).clamp(0.0, 1.0),
                };
                let loading = Loading {
                    industry: name.industry,
                    market: shrunk_betas[position],
                    industry_loading: shrunk_industry[position],
                    residual,
                    error: LoadingError {
                        market: betas[position].1.sqrt(),
                        industry: shrunk_industry[position]
                            .map(|_| industry_loadings[position].1.sqrt()),
                        residual: variances[position].1.sqrt(),
                    },
                    explained,
                };
                (symbol.clone(), loading)
            })
            .collect();
        Ok(Self {
            known_at,
            loadings,
            factors,
            unmeasured,
        })
    }

    /// The instant the latest period read was known, before which the model could not have been fitted.
    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn loading(&self, symbol: &Symbol) -> Result<&Loading, CovarianceAbsence> {
        match (self.loadings.get(symbol), self.unmeasured.get(symbol)) {
            (Some(loading), _) => Ok(loading),
            (None, Some(unmeasured)) => Err(CovarianceAbsence::Unmeasured {
                symbol: symbol.clone(),
                cause: *unmeasured,
            }),
            (None, None) => Err(CovarianceAbsence::Unseen {
                symbol: symbol.clone(),
            }),
        }
    }

    /// The mean share of each measured name's variance the market and industry factors carry.
    pub fn explained(&self) -> f64 {
        mean(self.loadings.values().map(|loading| loading.explained))
    }

    /// The covariance of two measured names' returns.
    fn between(&self, first: &Loading, second: &Loading, same: bool) -> f64 {
        let exposure = |loading: &Loading| {
            let mut row = [0.0; FACTORS];
            row[0] = loading.market;
            // A lone name's industry factor is all zero, so it carries no exposure to it.
            if let Some(industry_loading) = loading.industry_loading {
                row[factor_index(loading.industry)] = industry_loading;
            }
            row
        };
        let (left, right) = (exposure(first), exposure(second));
        let mut covariance = 0.0;
        for (row, left) in left.iter().enumerate() {
            for (column, right) in right.iter().enumerate() {
                covariance += left * self.factors[row][column] * right;
            }
        }
        match same {
            true => covariance + first.residual,
            false => covariance,
        }
    }

    /// The covariance among `symbols` in squared millionths of a return, refused for a name the model did not measure.
    pub fn priced(&self, symbols: &[Symbol]) -> Result<Covariance, CovarianceAbsence> {
        let mut sorted = symbols.to_vec();
        sorted.sort();
        sorted.dedup();
        let loadings = sorted
            .iter()
            .map(|symbol| self.loading(symbol))
            .collect::<Result<Vec<_>, _>>()?;
        let mut entries = Vec::with_capacity(loadings.len() * loadings.len());
        for (row, first) in loadings.iter().enumerate() {
            for (column, second) in loadings.iter().enumerate() {
                let value =
                    self.between(first, second, row == column) * RETURN_SCALE * RETURN_SCALE;
                // A covariance past the integer range is no return any book holds.
                entries.push(value.round().clamp(i64::MIN as f64, i64::MAX as f64) as i64);
            }
        }
        Ok(Covariance {
            symbols: sorted,
            entries,
        })
    }
}

/// Why a name has no covariance, with the name and, when it was seen, why it went unmeasured.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CovarianceAbsence {
    #[error("{symbol} was seen but unmeasured: {cause}")]
    Unmeasured { symbol: Symbol, cause: Unmeasured },
    #[error("{symbol} had no return in any period read")]
    Unseen { symbol: Symbol },
}

/// The sample covariance of the columns of `rows`.
fn sample_covariance(rows: &[[f64; FACTORS]]) -> [[f64; FACTORS]; FACTORS] {
    let mut centers = [0.0; FACTORS];
    for (column, center) in centers.iter_mut().enumerate() {
        *center = mean(rows.iter().map(|row| row[column]));
    }
    let freedom = (rows.len() - 1) as f64;
    let mut covariance = [[0.0; FACTORS]; FACTORS];
    for (row_index, covariance_row) in covariance.iter_mut().enumerate() {
        for (column, entry) in covariance_row.iter_mut().enumerate() {
            *entry = rows
                .iter()
                .map(|row| (row[row_index] - centers[row_index]) * (row[column] - centers[column]))
                .sum::<f64>()
                / freedom;
        }
    }
    covariance
}

/// The covariance among a set of names in squared millionths of a return, the integers the solver reads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Covariance {
    symbols: Vec<Symbol>,
    /// Row-major, `symbols.len()` squared.
    entries: Vec<i64>,
}

/// A variance of a book's worth in squared millionths of a dollar.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct DollarVariance(i128);

impl DollarVariance {
    pub fn units(self) -> i128 {
        self.0
    }
}

impl Covariance {
    /// A covariance written entry by entry, refused unless square over the sorted, distinct names and symmetric.
    pub fn new(symbols: Vec<Symbol>, entries: Vec<i64>) -> Result<Self, CovarianceShape> {
        let count = symbols.len();
        let sorted = symbols.windows(2).all(|pair| pair[0] < pair[1]);
        let square = entries.len() == count * count;
        let symmetric = square
            && (0..count).all(|row| {
                (0..count)
                    .all(|column| entries[row * count + column] == entries[column * count + row])
            });
        match (sorted, symmetric) {
            (true, true) => Ok(Self { symbols, entries }),
            (false, true | false) | (true, false) => Err(CovarianceShape { names: count }),
        }
    }

    pub fn symbols(&self) -> &[Symbol] {
        &self.symbols
    }

    /// The entry between the names at `row` and `column` of `symbols`.
    pub fn entry(&self, row: usize, column: usize) -> i64 {
        self.entries[row * self.symbols.len() + column]
    }

    /// The position of `symbol` among the names, if it is one.
    pub fn index(&self, symbol: &Symbol) -> Option<usize> {
        self.symbols.binary_search(symbol).ok()
    }

    /// The variance a holding worth `worth` millionths of a dollar in `symbol` adds to a book worth `book` in each
    /// name, signed by side; zero for a name outside the covariance, which priced couplings never let a solve hold.
    pub fn added_variance(
        &self,
        book: &BTreeMap<Symbol, i128>,
        symbol: &Symbol,
        worth: i128,
    ) -> DollarVariance {
        let Some(row) = self.index(symbol) else {
            return DollarVariance::default();
        };
        let crossed = book
            .iter()
            .filter_map(|(other, held)| {
                Some(i128::from(self.entry(row, self.index(other)?)).saturating_mul(*held))
            })
            .fold(0_i128, i128::saturating_add);
        // Saturating, as a variance past `i128` is no book's.
        let squared = 2_i128
            .saturating_mul(worth)
            .saturating_mul(crossed)
            .saturating_add(
                worth
                    .saturating_mul(worth)
                    .saturating_mul(i128::from(self.entry(row, row))),
            );
        DollarVariance(squared / 1_000_000_000_000)
    }
}

/// A covariance whose entries are not square over sorted distinct names or not symmetric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the entries are not a symmetric square over {names} sorted distinct names")]
pub struct CovarianceShape {
    names: usize,
}

/// The share of variance the factors carry on the panel and on the same panel with each name's series rotated out of
/// step with the market and, up to `periods - 1` names, with every other, which keeps each name's returns and breaks
/// their co-movement.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NullReading {
    explained: f64,
    rotated: f64,
}

impl NullReading {
    /// Reads `periods` as `CovarianceModel::fit` does, and again rotated.
    pub fn read(
        periods: &[Period],
        industries: &BTreeMap<Symbol, Industry>,
        as_of: DateTime<Utc>,
    ) -> Result<Self, CovarianceRefusal> {
        let known: Vec<Period> = periods
            .iter()
            .filter(|period| period.known_at <= as_of)
            .cloned()
            .collect();
        let explained = CovarianceModel::fit(&known, industries, as_of)?.explained();
        let rotated = CovarianceModel::fit(&rotate(&known), industries, as_of)?.explained();
        Ok(Self { explained, rotated })
    }

    pub fn explained(self) -> f64 {
        self.explained
    }

    pub fn rotated(self) -> f64 {
        self.rotated
    }

    /// Whether the factors carry more of the panel than of its rotation, so the couplings measure co-movement.
    pub fn clears(self) -> bool {
        self.explained > self.rotated
    }
}

/// Each name's returns moved forward by one to `periods - 1` periods in turn, wrapping, so no name stays aligned with
/// the market, and two names share an offset only past `periods - 1` names; deterministic, so a null reading replays.
fn rotate(periods: &[Period]) -> Vec<Period> {
    let count = periods.len();
    let mut names: Vec<&Symbol> = periods
        .iter()
        .flat_map(|period| period.returns.keys())
        .collect();
    names.sort();
    names.dedup();
    let mut rotated: Vec<Period> = periods
        .iter()
        .map(|period| Period::new(period.known_at, period.market, BTreeMap::new()))
        .collect();
    for (position, symbol) in names.into_iter().enumerate() {
        // Offsets run 1, 2, ... wrapping past `count - 1`, so no name keeps its own alignment with the market.
        let offset = 1 + position % (count - 1);
        for (index, period) in periods.iter().enumerate() {
            if let Some(value) = period.returns.get(symbol) {
                rotated[(index + offset) % count]
                    .returns
                    .insert(symbol.clone(), *value);
            }
        }
    }
    rotated
}

#[cfg(test)]
mod tests {
    use chrono::{TimeDelta, TimeZone};
    use proptest::prelude::*;

    use super::*;

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn at(index: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 21, 0, 0).unwrap() + TimeDelta::days(index)
    }

    /// A deterministic sequence in [-1, 1], so fixtures carry noise without a generator.
    fn wobble(seed: u64, index: u64) -> f64 {
        let mixed = (seed.wrapping_mul(6_364_136_223_846_793_005)
            ^ index.wrapping_mul(1_442_695_040_888_963_407))
        .wrapping_mul(2_862_933_555_777_941_757);
        (mixed >> 11) as f64 / (1_u64 << 53) as f64 * 2.0 - 1.0
    }

    /// Two energy names that move together on an energy factor and two finance names that do not share it, each with
    /// a beta of one to the market and its own noise.
    fn panel(periods: i64) -> (Vec<Period>, BTreeMap<Symbol, Industry>) {
        let rows = (0..periods)
            .map(|index| {
                let step = u64::try_from(index).unwrap();
                let market = 0.01 * wobble(1, step);
                let energy = 0.02 * wobble(2, step);
                let returns = BTreeMap::from([
                    (symbol("AAA"), market + energy + 0.002 * wobble(3, step)),
                    (symbol("BBB"), market + energy + 0.002 * wobble(4, step)),
                    (symbol("CCC"), market + 0.01 * wobble(5, step)),
                    (symbol("DDD"), market + 0.01 * wobble(6, step)),
                ]);
                Period::new(at(index), market, returns)
            })
            .collect();
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Energy),
            (symbol("CCC"), Industry::Finance),
            (symbol("DDD"), Industry::Finance),
        ]);
        (rows, industries)
    }

    #[test]
    fn test_names_sharing_an_industry_factor_covary_more_than_names_that_do_not() {
        let (periods, industries) = panel(250);
        let model = CovarianceModel::fit(&periods, &industries, at(1_000)).unwrap();
        let covariance = model
            .priced(&[symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD")])
            .unwrap();
        let (energy_pair, finance_pair) = (covariance.entry(0, 1), covariance.entry(2, 3));
        assert!(
            energy_pair > 3 * finance_pair,
            "{energy_pair} {finance_pair}"
        );
        assert!((0.9..1.1).contains(&model.loading(&symbol("CCC")).unwrap().market()));
    }

    /// The market sits at index zero and each industry after it, in the enum's order.
    #[test]
    fn test_an_industry_factor_follows_the_market() {
        assert_eq!(
            [
                factor_index(Industry::ConsumerNondurables),
                factor_index(Industry::Energy),
                factor_index(Industry::Other),
            ],
            [1, 4, 12]
        );
    }

    /// A name that moves twice the market reads a market loading near two and a small positive residual.
    #[test]
    fn test_a_loading_reads_its_beta_and_its_residual() {
        let periods: Vec<Period> = (0..250)
            .map(|index| {
                let step = u64::try_from(index).unwrap();
                let market = 0.01 * wobble(1, step);
                let returns = BTreeMap::from([
                    (symbol("AAA"), 2.0 * market + 0.002 * wobble(3, step)),
                    (symbol("BBB"), market + 0.002 * wobble(4, step)),
                    (symbol("CCC"), market + 0.002 * wobble(5, step)),
                ]);
                Period::new(at(index), market, returns)
            })
            .collect();
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Energy),
            (symbol("CCC"), Industry::Energy),
        ]);
        let model = CovarianceModel::fit(&periods, &industries, at(1_000)).unwrap();
        let loading = model.loading(&symbol("AAA")).unwrap();
        assert!(
            (1.8..2.2).contains(&loading.market()),
            "{}",
            loading.market()
        );
        assert!(
            (1e-7..1e-3).contains(&loading.residual()),
            "{}",
            loading.residual()
        );
    }

    /// A name alone in its industry has no industry loading nor an error on one, rather than a loading of zero.
    #[test]
    fn test_a_lone_name_has_no_industry_loading() {
        let (periods, mut industries) = panel(60);
        industries.insert(symbol("DDD"), Industry::Other);
        let model = CovarianceModel::fit(&periods, &industries, at(1_000)).unwrap();
        let lone = model.loading(&symbol("DDD")).unwrap();
        assert_eq!(
            (lone.industry_loading(), lone.error().industry),
            (None, None)
        );
        let shared = model.loading(&symbol("AAA")).unwrap();
        assert!(
            shared
                .industry_loading()
                .is_some_and(|loading| loading > 0.5)
        );
        assert!(shared.error().industry.is_some());
    }

    /// A period known after the as-of instant is never read, so a refit as of an earlier instant ignores it.
    #[test]
    fn test_a_period_known_later_is_not_read() {
        let (mut periods, industries) = panel(40);
        let before = CovarianceModel::fit(&periods, &industries, at(39)).unwrap();
        periods.push(Period::new(
            at(40),
            0.5,
            BTreeMap::from([(symbol("AAA"), 0.9), (symbol("EEE"), 0.1)]),
        ));
        let after = CovarianceModel::fit(&periods, &industries, at(39)).unwrap();
        assert_eq!(before, after);
        assert_eq!(after.known_at(), at(39));
    }

    #[test]
    fn test_a_name_without_enough_observations_or_an_industry_is_unmeasured_with_its_cause() {
        let (mut periods, mut industries) = panel(10);
        periods[0].returns.insert(symbol("EEE"), 0.01);
        periods[1].returns.insert(symbol("FFF"), 0.01);
        periods[2].returns.insert(symbol("FFF"), 0.02);
        periods[3].returns.insert(symbol("FFF"), 0.03);
        industries.insert(symbol("EEE"), Industry::Other);
        let model = CovarianceModel::fit(&periods, &industries, at(100)).unwrap();
        assert_eq!(
            model.loading(&symbol("EEE")),
            Err(CovarianceAbsence::Unmeasured {
                symbol: symbol("EEE"),
                cause: Unmeasured::TooFewObservations { observations: 1 }
            })
        );
        assert_eq!(
            model.priced(&[symbol("FFF")]),
            Err(CovarianceAbsence::Unmeasured {
                symbol: symbol("FFF"),
                cause: Unmeasured::NoIndustry
            })
        );
        assert_eq!(
            model.loading(&symbol("ZZZ")),
            Err(CovarianceAbsence::Unseen {
                symbol: symbol("ZZZ")
            })
        );
    }

    #[test]
    fn test_too_few_periods_or_a_flat_market_refuse_the_fit() {
        let (periods, industries) = panel(10);
        assert_eq!(
            CovarianceModel::fit(&periods, &industries, at(1)),
            Err(CovarianceRefusal::TooFewPeriods { periods: 2 })
        );
        let flat: Vec<Period> = periods
            .into_iter()
            .map(|period| Period::new(period.known_at, 0.0, period.returns))
            .collect();
        assert_eq!(
            CovarianceModel::fit(&flat, &industries, at(100)),
            Err(CovarianceRefusal::FlatMarket)
        );
    }

    /// The factors carry the panel's co-movement and not its rotation's, so the null is cleared; a panel of pure noise
    /// does not clear it.
    #[test]
    fn test_the_null_is_cleared_by_co_movement_and_not_by_noise() {
        let (periods, industries) = panel(250);
        let reading = NullReading::read(&periods, &industries, at(1_000)).unwrap();
        assert!(reading.clears(), "{reading:?}");
        assert!(reading.explained() > 0.5, "{reading:?}");
        let noise: Vec<Period> = (0..250_u64)
            .map(|index| {
                let returns = ["AAA", "BBB", "CCC", "DDD"]
                    .iter()
                    .enumerate()
                    .map(|(position, raw)| {
                        (symbol(raw), 0.01 * wobble(10 + position as u64, index))
                    })
                    .collect();
                Period::new(at(index as i64), 0.01 * wobble(9, index), returns)
            })
            .collect();
        let reading = NullReading::read(&noise, &industries, at(1_000)).unwrap();
        assert!(reading.explained() < 0.1, "{reading:?}");
    }

    #[test]
    fn test_a_covariance_must_be_a_symmetric_square_over_sorted_names() {
        let names = vec![symbol("AAA"), symbol("BBB")];
        assert!(Covariance::new(names.clone(), vec![4, 1, 1, 9]).is_ok());
        assert_eq!(
            Covariance::new(names.clone(), vec![4, 1, 2, 9]),
            Err(CovarianceShape { names: 2 })
        );
        assert_eq!(
            Covariance::new(vec![symbol("BBB"), symbol("AAA")], vec![4, 1, 1, 9]),
            Err(CovarianceShape { names: 2 })
        );
        assert_eq!(
            Covariance::new(names, vec![4, 1, 1]),
            Err(CovarianceShape { names: 2 })
        );
    }

    /// $100 of a name with a 1% standard deviation, 1e8 squared millionths, adds a variance of $1 squared to a flat
    /// book, and twice its covariance with a held name on top; held against the name, the two cancel.
    #[test]
    fn test_the_variance_a_holding_adds_counts_its_own_and_its_covariance_with_the_book() {
        let covariance = Covariance::new(
            vec![symbol("AAA"), symbol("BBB")],
            vec![100_000_000, 50_000_000, 50_000_000, 100_000_000],
        )
        .unwrap();
        let hundred = 100_000_000;
        assert_eq!(
            covariance
                .added_variance(&BTreeMap::new(), &symbol("AAA"), hundred)
                .units(),
            1_000_000_000_000
        );
        let book = BTreeMap::from([(symbol("BBB"), hundred)]);
        assert_eq!(
            covariance
                .added_variance(&book, &symbol("AAA"), hundred)
                .units(),
            2_000_000_000_000
        );
        assert_eq!(
            covariance
                .added_variance(&book, &symbol("AAA"), -hundred)
                .units(),
            0
        );
    }

    proptest! {
        /// Shrinkage moves no estimate away from the cross-sectional mean and never past it.
        #[test]
        fn property_shrinkage_pulls_toward_the_mean_without_crossing_it(
            estimates in prop::collection::vec((-5.0..5.0_f64, 0.0..2.0_f64), 1..12),
        ) {
            let center = mean(estimates.iter().map(|(value, _)| *value));
            for ((value, _), shrunk) in estimates.iter().zip(shrink(&estimates)) {
                prop_assert!((shrunk - center).abs() <= (value - center).abs() + 1e-12);
                prop_assert!((shrunk - center) * (value - center) >= 0.0);
            }
        }

        /// A priced covariance is symmetric with a nonnegative diagonal.
        #[test]
        fn property_a_priced_covariance_is_symmetric_with_a_nonnegative_diagonal(periods in 5_i64..60) {
            let (rows, industries) = panel(periods);
            let model = CovarianceModel::fit(&rows, &industries, at(1_000)).unwrap();
            let covariance = model
                .priced(&[symbol("DDD"), symbol("AAA"), symbol("CCC"), symbol("BBB")])
                .unwrap();
            prop_assert_eq!(covariance.symbols().len(), 4);
            for row in 0..4 {
                prop_assert!(covariance.entry(row, row) >= 0);
                for column in 0..4 {
                    prop_assert_eq!(covariance.entry(row, column), covariance.entry(column, row));
                }
            }
        }
    }
}
