//! A point-in-time covariance of returns from the market, the twelve industries and each name's residual, every loading
//! shrunk toward the cross-section by its own error; read against a null that rotates each name's series out of step.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use strum::EnumCount;

use crate::common::laboratory::residual::SimpleReturn;
use crate::common::market::Symbol;
use crate::common::market::industry::Industry;

/// The market factor and one factor per industry, the market first.
const FACTORS: usize = 1 + Industry::COUNT;

/// The fewest periods a name is measured over: a mean and a beta leave one degree of freedom for its residual.
pub const LEAST_OBSERVATIONS: usize = 3;

/// The fewest periods a name shares with an industry peer for an industry loading: a mean, a beta and the loading leave
/// one degree of freedom for its residual.
const SHARED_OBSERVATIONS: usize = 4;

/// The least share of its own variance the factors may explain of a measured name; far below zero the name's series is
/// broken (an unadjusted split, a stale close) rather than poorly fitted, and its residual would bend its industry's.
const LEAST_EXPLAINED: f64 = -1.0;

/// The millionths a return is counted in; a covariance entry is in their square.
const RETURN_SCALE: f64 = 1_000_000.0;

/// A covariance entry's units in one squared return, which a dollar variance divides out.
pub const SQUARED_RETURN_SCALE: i128 = 1_000_000_000_000;

/// One period's returns, known at `known_at`: the market's and each name's that traded through it.
#[derive(Debug, Clone, PartialEq)]
pub struct Period {
    known_at: DateTime<Utc>,
    market: SimpleReturn,
    returns: BTreeMap<Symbol, SimpleReturn>,
}

impl Period {
    pub fn new(
        known_at: DateTime<Utc>,
        market: SimpleReturn,
        returns: BTreeMap<Symbol, SimpleReturn>,
    ) -> Self {
        Self {
            known_at,
            market,
            returns,
        }
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn market(&self) -> SimpleReturn {
        self.market
    }

    pub fn returns(&self) -> &BTreeMap<Symbol, SimpleReturn> {
        &self.returns
    }
}

/// Why no covariance was fitted, with the count that refused it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum CovarianceRefusal {
    #[error("{periods} periods were known by then, fewer than {LEAST_OBSERVATIONS}")]
    TooFewPeriods { periods: usize },
    #[error("the market return did not vary over the periods")]
    FlatMarket,
    #[error("none of the {unmeasured} names seen was measured")]
    NoMeasuredNames { unmeasured: usize },
}

/// Why a name has no loading, with the observations it had.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum Unmeasured {
    #[error("{observations} observations, fewer than {LEAST_OBSERVATIONS}")]
    TooFewObservations { observations: usize },
    #[error("the market did not vary over the name's {observations} observations")]
    FlatMarket { observations: usize },
    /// Journaled before a name without an industry was fitted against the market alone; no fit refuses one so now.
    #[error("no industry was supplied for the name")]
    NoIndustry,
    #[error("the factors explained {explained} of the name's variance, below {LEAST_EXPLAINED}")]
    Unexplained { explained: ExplainedShare },
}

/// A share of a name's variance the factors explain, in millionths, negative when they fit worse than its mean.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct ExplainedShare(i64);

impl ExplainedShare {
    /// The share `fraction` rounded to the millionth, saturating past the range.
    fn of(fraction: f64) -> Self {
        Self((fraction * 1_000_000.0).round() as i64)
    }

    pub fn millionths(self) -> i64 {
        self.0
    }
}

impl std::fmt::Display for ExplainedShare {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:.6}", self.0 as f64 / 1_000_000.0)
    }
}

/// Why a measured name has no loading on its industry's factor, with the observations it shared with a peer.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error,
)]
#[serde(rename_all = "snake_case")]
pub enum NoIndustryLoading {
    #[error("the name files no industry, so it is fitted against the market alone")]
    Unfiled,
    #[error("no other measured name shares the industry")]
    Alone,
    #[error(
        "{observations} observations shared a period with a peer, fewer than {SHARED_OBSERVATIONS}"
    )]
    TooFewShared { observations: usize },
    #[error(
        "the peers' residuals carried at most a rounding unit of their returns' variance over the {observations} shared observations"
    )]
    FlatPeers { observations: usize },
}

/// One name's exposure: its market beta, its loading on its industry's factor, and its residual variance, each shrunk,
/// with the standard errors they were shrunk by.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Loading {
    #[serde(default)]
    industry: Option<Industry>,
    market: f64,
    market_error: f64,
    industry_loading: Result<IndustryLoading, NoIndustryLoading>,
    residual: f64,
    residual_error: f64,
    /// The share of the name's variance over the periods that the factors carry, negative when they fit worse than its
    /// mean.
    explained: f64,
}

/// A shrunk industry loading and the standard error it was shrunk by.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
struct IndustryLoading {
    loading: f64,
    error: f64,
}

/// The standard errors of a loading's three estimates before shrinkage, the industry's none when it has no loading.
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

    pub fn industry_loading(&self) -> Result<f64, NoIndustryLoading> {
        self.industry_loading.map(|industry| industry.loading)
    }

    pub fn residual(&self) -> f64 {
        self.residual
    }

    pub fn error(&self) -> LoadingError {
        LoadingError {
            market: self.market_error,
            industry: self.industry_loading.ok().map(|industry| industry.error),
            residual: self.residual_error,
        }
    }
}

/// A fitted covariance: known once its latest period was, read over `periods` periods, each measured name's loading,
/// the factors' covariance, why each unmeasured name has none, and the market's own symbol once it is priced.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(into = "CovarianceModelFields", try_from = "CovarianceModelFields")]
pub struct CovarianceModel {
    known_at: DateTime<Utc>,
    periods: usize,
    loadings: BTreeMap<Symbol, Loading>,
    factors: [[f64; FACTORS]; FACTORS],
    unmeasured: BTreeMap<Symbol, Unmeasured>,
    market: Option<Symbol>,
}

/// A journaled model's fields, its market variance error written for a reader and read back only when it is the one
/// the factors derive.
#[derive(serde::Serialize, serde::Deserialize)]
struct CovarianceModelFields {
    known_at: DateTime<Utc>,
    periods: usize,
    market_variance_error: VarianceError,
    factors: [[f64; FACTORS]; FACTORS],
    loadings: BTreeMap<Symbol, Loading>,
    unmeasured: BTreeMap<Symbol, Unmeasured>,
    market: Option<Symbol>,
}

impl From<CovarianceModel> for CovarianceModelFields {
    fn from(model: CovarianceModel) -> Self {
        Self {
            market_variance_error: model.market_variance_error(),
            known_at: model.known_at,
            periods: model.periods,
            factors: model.factors,
            loadings: model.loadings,
            unmeasured: model.unmeasured,
            market: model.market,
        }
    }
}

/// A journaled model read over fewer periods than a fit reads, whose market variance error is not its factors', or with a
/// loading that files no industry yet is not refused one for that cause, or the reverse.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CovarianceModelShape {
    #[error("{periods} periods, fewer than {LEAST_OBSERVATIONS}")]
    TooFewPeriods { periods: usize },
    #[error("{symbol}'s industry and its industry loading disagree on whether it files one")]
    UnfiledDisagrees { symbol: Symbol },
    #[error(
        "a market variance error of {journaled} squared millionths where the factors derive {derived}"
    )]
    MarketVarianceError { journaled: u64, derived: u64 },
}

impl TryFrom<CovarianceModelFields> for CovarianceModel {
    type Error = CovarianceModelShape;

    fn try_from(fields: CovarianceModelFields) -> Result<Self, Self::Error> {
        if fields.periods < LEAST_OBSERVATIONS {
            return Err(CovarianceModelShape::TooFewPeriods {
                periods: fields.periods,
            });
        }
        for (symbol, loading) in &fields.loadings {
            match (loading.industry, loading.industry_loading) {
                (None, Err(NoIndustryLoading::Unfiled))
                | (
                    Some(_),
                    Ok(_)
                    | Err(
                        NoIndustryLoading::Alone
                        | NoIndustryLoading::TooFewShared { .. }
                        | NoIndustryLoading::FlatPeers { .. },
                    ),
                ) => {}
                (
                    None,
                    Ok(_)
                    | Err(
                        NoIndustryLoading::Alone
                        | NoIndustryLoading::TooFewShared { .. }
                        | NoIndustryLoading::FlatPeers { .. },
                    ),
                )
                | (Some(_), Err(NoIndustryLoading::Unfiled)) => {
                    return Err(CovarianceModelShape::UnfiledDisagrees {
                        symbol: symbol.clone(),
                    });
                }
            }
        }
        let model = Self {
            known_at: fields.known_at,
            periods: fields.periods,
            loadings: fields.loadings,
            factors: fields.factors,
            unmeasured: fields.unmeasured,
            market: fields.market,
        };
        let derived = model.market_variance_error();
        match derived == fields.market_variance_error {
            true => Ok(model),
            false => Err(CovarianceModelShape::MarketVarianceError {
                journaled: fields.market_variance_error.squared_millionths(),
                derived: derived.squared_millionths(),
            }),
        }
    }
}

/// The market's loading on its own factor.
const MARKET_SELF_LOADING: f64 = 1.0;

/// What a priced name is exposed to the factors through: the market itself, or a measured name's loading.
#[derive(Debug, Clone, Copy)]
enum Exposure<'a> {
    Market,
    Name(&'a Loading),
}

/// The standard error of a covariance's market variance, in squared millionths of a return as its entries are.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct VarianceError(u64);

impl VarianceError {
    pub fn from_squared_millionths(squared_millionths: u64) -> Self {
        Self(squared_millionths)
    }

    pub fn squared_millionths(self) -> u64 {
        self.0
    }

    /// The normal-theory error of a sample variance `variance` over `periods`, `variance x sqrt(2 / (periods - 1))`,
    /// rounded up to the squared millionth and at least one, so a quiet market never reads zero; a net band derived
    /// from it is the widest the loss limit allows under this error, and a larger error narrows it.
    fn of_sample_variance(variance: f64, periods: usize) -> Self {
        let error = variance * (2.0 / (periods - 1) as f64).sqrt() * RETURN_SCALE * RETURN_SCALE;
        Self(error.ceil().clamp(1.0, u64::MAX as f64) as u64)
    }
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

/// Whether any value differs from the first, read exactly so a constant series never passes on rounding.
fn varies(mut values: impl Iterator<Item = f64>) -> bool {
    match values.next() {
        Some(first) => values.any(|value| value != first),
        None => false,
    }
}

/// Each estimate pulled toward the cross-sectional mean by the share of the spread its own sampling variance does not
/// explain, the spread net of noise read by the method of moments, so no prior strength is set.
fn shrink(estimates: &[(f64, f64)]) -> Vec<f64> {
    shrink_toward(estimates, estimates)
}

/// Each estimate shrunk as `shrink` does, with the mean, spread and noise read from `cross_section` alone.
fn shrink_toward(estimates: &[(f64, f64)], cross_section: &[(f64, f64)]) -> Vec<f64> {
    match cross_section {
        // One estimate has no cross-section to be pulled toward.
        [] | [_] => estimates.iter().map(|(value, _)| *value).collect(),
        [_, _, ..] => {
            let center = mean(cross_section.iter().map(|(value, _)| *value));
            let spread = cross_section
                .iter()
                .map(|(value, _)| (value - center) * (value - center))
                .sum::<f64>()
                / (cross_section.len() - 1) as f64;
            let noise = mean(cross_section.iter().map(|(_, sampling)| *sampling));
            let signal = (spread - noise).max(0.0);
            estimates
                .iter()
                .map(|(value, sampling)| match signal + sampling {
                    0.0 => center,
                    total => center + signal / total * (value - center),
                })
                .collect()
        }
    }
}

/// One name's observations against the market, demeaned over the periods it traded.
struct Series {
    industry: Option<Industry>,
    /// `(period, return, market)`, each demeaned.
    points: Vec<(usize, f64, f64)>,
}

impl CovarianceModel {
    /// The covariance as known at `as_of`: only periods known by then are read, and each name is placed in the
    /// industry `industries` gives it as of `as_of`, or fitted against the market alone, shrunk toward the filed names
    /// and never moving them, when it gives none. A name the factors explain less than `LEAST_EXPLAINED` of is
    /// refused and the rest refitted, the worst first, since a broken name can drag its industry's peers down with it.
    pub fn fit(
        periods: &[Period],
        industries: impl Fn(&Symbol, DateTime<Utc>) -> Option<Industry>,
        as_of: DateTime<Utc>,
    ) -> Result<Self, CovarianceRefusal> {
        let mut refused = BTreeMap::new();
        loop {
            let model = Self::fit_refusing(periods, &industries, as_of, &refused)?;
            let worst = model
                .loadings
                .iter()
                .filter(|(_, loading)| loading.explained < LEAST_EXPLAINED)
                .min_by(|(_, left), (_, right)| left.explained.total_cmp(&right.explained));
            let Some((symbol, loading)) = worst else {
                return Ok(model);
            };
            let explained = ExplainedShare::of(loading.explained);
            refused.insert(symbol.clone(), Unmeasured::Unexplained { explained });
        }
    }

    /// The covariance `fit` reads with each of `refused` left unmeasured for its cause.
    fn fit_refusing(
        periods: &[Period],
        industries: &impl Fn(&Symbol, DateTime<Utc>) -> Option<Industry>,
        as_of: DateTime<Utc>,
        refused: &BTreeMap<Symbol, Unmeasured>,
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
        if !varies(known.iter().map(|period| period.market.get())) {
            return Err(CovarianceRefusal::FlatMarket);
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
                    .push((index, value.get(), period.market.get()));
            }
        }
        for (symbol, points) in raw {
            if let Some(cause) = refused.get(symbol) {
                unmeasured.insert(symbol.clone(), *cause);
                continue;
            }
            let industry = industries(symbol, as_of);
            let observations = points.len();
            if observations < LEAST_OBSERVATIONS {
                unmeasured.insert(
                    symbol.clone(),
                    Unmeasured::TooFewObservations { observations },
                );
                continue;
            }
            if !varies(points.iter().map(|(_, _, market)| *market)) {
                unmeasured.insert(symbol.clone(), Unmeasured::FlatMarket { observations });
                continue;
            }
            let center = mean(points.iter().map(|(_, value, _)| *value));
            let market_center = mean(points.iter().map(|(_, _, market)| *market));
            let points: Vec<(usize, f64, f64)> = points
                .into_iter()
                .map(|(index, value, market)| (index, value - center, market - market_center))
                .collect();
            // A market varying by less than its square can hold would divide the beta by zero and poison the shrinkage.
            if points
                .iter()
                .map(|(_, _, market)| market * market)
                .sum::<f64>()
                == 0.0
            {
                unmeasured.insert(symbol.clone(), Unmeasured::FlatMarket { observations });
                continue;
            }
            series.insert(symbol.clone(), Series { industry, points });
        }
        if series.is_empty() {
            return Err(CovarianceRefusal::NoMeasuredNames {
                unmeasured: unmeasured.len(),
            });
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
                let beta = covariance / spread;
                let squared_error: f64 = name
                    .points
                    .iter()
                    .map(|(_, value, market)| (value - beta * market).powi(2))
                    .sum::<f64>()
                    / (name.points.len() - 2) as f64;
                (beta, squared_error / spread)
            })
            .collect();
        let filed = |estimates: &[(f64, f64)]| -> Vec<(f64, f64)> {
            series
                .values()
                .zip(estimates)
                .filter(|(name, _)| name.industry.is_some())
                .map(|(_, estimate)| *estimate)
                .collect()
        };
        let shrunk_betas = shrink_toward(&betas, &filed(&betas));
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
        // Each industry's residual and return sums in each period, and the names that traded in it.
        let mut sums: BTreeMap<(Industry, usize), (f64, f64, usize)> = BTreeMap::new();
        let mut members: BTreeMap<Industry, usize> = BTreeMap::new();
        for (name, residual) in series.values().zip(&residuals) {
            let Some(industry) = name.industry else {
                continue;
            };
            *members.entry(industry).or_default() += 1;
            for ((index, value), (_, raw, _)) in residual.iter().zip(&name.points) {
                let entry = sums.entry((industry, *index)).or_default();
                entry.0 += value;
                entry.1 += raw;
                entry.2 += 1;
            }
        }
        // An industry's factor is measured only in a period one of its names traded.
        let factor = |industry: Industry, index: usize| -> Option<f64> {
            sums.get(&(industry, index))
                .map(|(sum, _, count)| sum / *count as f64)
        };
        // The mean residual and mean return of a name's industry peers, so its own residual never explains its loading.
        let others =
            |industry: Industry, index: usize, own: f64, own_raw: f64| -> Option<(f64, f64)> {
                sums.get(&(industry, index))
                    .and_then(|(sum, raw_sum, count)| match *count {
                        0 | 1 => None,
                        peers => {
                            let peers = (peers - 1) as f64;
                            Some(((sum - own) / peers, (raw_sum - own_raw) / peers))
                        }
                    })
            };
        let industry_estimates: Vec<Result<(f64, f64), NoIndustryLoading>> = series
            .values()
            .zip(&residuals)
            .map(|(name, residual)| {
                let Some(industry) = name.industry else {
                    return Err(NoIndustryLoading::Unfiled);
                };
                if members.get(&industry).is_none_or(|count| *count < 2) {
                    return Err(NoIndustryLoading::Alone);
                }
                let shared: Vec<(f64, f64, f64)> = residual
                    .iter()
                    .zip(&name.points)
                    .filter_map(|((index, value), (_, raw, _))| {
                        others(industry, *index, *value, *raw)
                            .map(|(peer, peer_raw)| (*value, peer, peer_raw))
                    })
                    .collect();
                let observations = shared.len();
                if observations < SHARED_OBSERVATIONS {
                    return Err(NoIndustryLoading::TooFewShared { observations });
                }
                let spread: f64 = shared.iter().map(|(_, peer, _)| peer * peer).sum();
                let peer_variance: f64 = shared
                    .iter()
                    .map(|(_, _, peer_raw)| peer_raw * peer_raw)
                    .sum();
                // Flat when the market leaves the peers no more than a rounding unit of their returns' variance.
                if spread <= f64::EPSILON * peer_variance {
                    return Err(NoIndustryLoading::FlatPeers { observations });
                }
                let loading = shared
                    .iter()
                    .map(|(value, peer, _)| value * peer)
                    .sum::<f64>()
                    / spread;
                let squared_error = shared
                    .iter()
                    .map(|(value, peer, _)| (value - loading * peer).powi(2))
                    .sum::<f64>()
                    / (observations - 3) as f64;
                Ok((loading, squared_error / spread))
            })
            .collect();
        let measured: Vec<(f64, f64)> = industry_estimates
            .iter()
            .copied()
            .filter_map(Result::ok)
            .collect();
        let mut shrunk_measured = shrink(&measured).into_iter();
        let industry_loadings: Vec<Result<IndustryLoading, NoIndustryLoading>> = industry_estimates
            .iter()
            .map(|estimate| {
                estimate.map(|(_, sampling)| IndustryLoading {
                    loading: shrunk_measured
                        .next()
                        .expect("one shrunk loading per measured estimate"),
                    error: sampling.sqrt(),
                })
            })
            .collect();
        // The residual is read against the full industry factor the covariance prices, the loading against the others.
        let residual_sums: Vec<(f64, usize)> = series
            .values()
            .zip(&residuals)
            .zip(&industry_loadings)
            .map(
                |((name, residual), loading)| match (name.industry, loading) {
                    (Some(filed), Ok(industry)) => (
                        residual
                            .iter()
                            .map(|(index, value)| {
                                let full = factor(filed, *index).expect(
                                    "a name's industry is measured in every period it traded",
                                );
                                (value - industry.loading * full).powi(2)
                            })
                            .sum::<f64>(),
                        residual.len() - 3,
                    ),
                    (None, Ok(_)) | (Some(_) | None, Err(_)) => (
                        residual.iter().map(|(_, value)| value.powi(2)).sum::<f64>(),
                        residual.len() - 2,
                    ),
                },
            )
            .collect();
        let variances: Vec<(f64, f64)> = residual_sums
            .iter()
            .map(|(sum, freedom)| {
                let freedom = *freedom as f64;
                let variance = sum / freedom;
                (variance, 2.0 * variance * variance / freedom)
            })
            .collect();
        let shrunk_variances = shrink_toward(&variances, &filed(&variances));
        let factor_rows: Vec<[Option<f64>; FACTORS]> = known
            .iter()
            .enumerate()
            .map(|(index, period)| {
                let mut row = [None; FACTORS];
                row[0] = Some(period.market.get());
                for industry in members.keys() {
                    row[factor_index(*industry)] = factor(*industry, index);
                }
                row
            })
            .collect();
        let factors = factor_covariance(&factor_rows);
        let loadings = series
            .iter()
            .enumerate()
            .map(|(position, (symbol, name))| {
                let total: f64 = name.points.iter().map(|(_, value, _)| value * value).sum();
                let explained = match total {
                    0.0 => 0.0,
                    _ => 1.0 - residual_sums[position].0 / total,
                };
                let loading = Loading {
                    industry: name.industry,
                    market: shrunk_betas[position],
                    market_error: betas[position].1.sqrt(),
                    industry_loading: industry_loadings[position],
                    residual: shrunk_variances[position],
                    residual_error: variances[position].1.sqrt(),
                    explained,
                };
                (symbol.clone(), loading)
            })
            .collect();
        Ok(Self {
            known_at,
            periods: known.len(),
            loadings,
            factors,
            unmeasured,
            market: None,
        })
    }

    /// This model with `market` priced as the market factor itself: a beta of one, no industry and no residual, so its
    /// variance is the market's and it covaries with a name through that name's exposures; it is priced so in place
    /// of any loading fitted for it.
    pub fn with_market(mut self, market: Symbol) -> Self {
        self.market = Some(market);
        self
    }

    /// How many periods the model read, which its market variance error is derived over.
    pub fn periods(&self) -> usize {
        self.periods
    }

    /// The instant the latest period read was known, before which the model could not have been fitted.
    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    /// The standard error of the market variance the covariance prices, its factors' first entry, over its periods.
    pub fn market_variance_error(&self) -> VarianceError {
        VarianceError::of_sample_variance(self.factors[0][0], self.periods)
    }

    /// Each name seen but given no loading, with why.
    pub fn unmeasured(&self) -> &BTreeMap<Symbol, Unmeasured> {
        &self.unmeasured
    }

    /// The names given a loading, the market's own symbol not among them.
    pub fn measured(&self) -> impl Iterator<Item = &Symbol> {
        self.loadings.keys()
    }

    /// Whether `priced` prices `symbol`, the market's own symbol or a measured name, or why not.
    pub fn priceable(&self, symbol: &Symbol) -> Result<(), CovarianceAbsence> {
        self.exposure(symbol).map(|_| ())
    }

    fn exposure(&self, symbol: &Symbol) -> Result<Exposure<'_>, CovarianceAbsence> {
        match self.market.as_ref() == Some(symbol) {
            true => Ok(Exposure::Market),
            false => self.loading(symbol).map(Exposure::Name),
        }
    }

    /// This model with `symbol`'s market loading set to `market`.
    #[cfg(test)]
    pub(crate) fn with_market_loading(mut self, symbol: &Symbol, market: f64) -> Self {
        self.loadings
            .get_mut(symbol)
            .expect("the name is measured")
            .market = market;
        self
    }

    /// The market loading of `symbol`: one for the market's own symbol, else the measured name's, or why it has none.
    pub fn market_loading(&self, symbol: &Symbol) -> Result<f64, CovarianceAbsence> {
        match self.exposure(symbol)? {
            Exposure::Market => Ok(MARKET_SELF_LOADING),
            Exposure::Name(loading) => Ok(loading.market),
        }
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

    /// The mean share of each measured name's variance the market and industry factors carry, over the names that file
    /// an industry, so a name read against the market alone never moves the null the couplings clear; over every
    /// measured name when none files one, since a fit measures at least one.
    pub fn explained(&self) -> f64 {
        let filed: Vec<f64> = self
            .loadings
            .values()
            .filter(|loading| loading.industry.is_some())
            .map(|loading| loading.explained)
            .collect();
        match filed.is_empty() {
            true => mean(self.loadings.values().map(|loading| loading.explained)),
            false => mean(filed.into_iter()),
        }
    }

    /// The covariance of two priced names' returns.
    fn between(&self, first: Exposure<'_>, second: Exposure<'_>, same: bool) -> f64 {
        let row = |exposure: Exposure<'_>| {
            let mut row = [0.0; FACTORS];
            match exposure {
                Exposure::Market => row[0] = MARKET_SELF_LOADING,
                Exposure::Name(loading) => {
                    row[0] = loading.market;
                    if let (Some(industry), Ok(industry_loading)) =
                        (loading.industry, loading.industry_loading)
                    {
                        row[factor_index(industry)] = industry_loading.loading;
                    }
                }
            }
            row
        };
        let (left, right) = (row(first), row(second));
        let mut covariance = 0.0;
        for (row, left) in left.iter().enumerate() {
            for (column, right) in right.iter().enumerate() {
                covariance += left * self.factors[row][column] * right;
            }
        }
        match (same, first) {
            (true, Exposure::Name(loading)) => covariance + loading.residual,
            (true, Exposure::Market) | (false, Exposure::Market | Exposure::Name(_)) => covariance,
        }
    }

    /// The covariance among `symbols` in squared millionths of a return, refused for a name the model did not measure.
    /// Each pair is priced once and mirrored, and every variance carries half the distinct names' count plus one more
    /// than its rounded value, past the most the entries' rounding can lower an eigenvalue by, so the integers stay
    /// positive semidefinite.
    pub fn priced(&self, symbols: &[Symbol]) -> Result<Covariance, CovarianceAbsence> {
        let mut sorted = symbols.to_vec();
        sorted.sort();
        sorted.dedup();
        let loadings = sorted
            .iter()
            .map(|symbol| self.exposure(symbol))
            .collect::<Result<Vec<_>, _>>()?;
        let count = loadings.len();
        let rounding = i64::try_from(count / 2 + 1).unwrap_or(i64::MAX);
        let mut entries = vec![0; count * count];
        for (row, first) in loadings.iter().enumerate() {
            for (column, second) in loadings.iter().enumerate().skip(row) {
                let value =
                    self.between(*first, *second, row == column) * RETURN_SCALE * RETURN_SCALE;
                // A covariance past the integer range is no return any book holds.
                let rounded = value.round().clamp(i64::MIN as f64, i64::MAX as f64) as i64;
                let entry = match row == column {
                    true => rounded.saturating_add(rounding),
                    false => rounded,
                };
                entries[row * count + column] = entry;
                entries[column * count + row] = entry;
            }
        }
        Ok(Covariance::new(sorted, entries).expect("a mirrored square over sorted distinct names"))
    }
}

/// Why a name has no covariance, with the name and, when it was seen, why it went unmeasured.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum CovarianceAbsence {
    #[error("{symbol} was seen but unmeasured: {cause}")]
    Unmeasured { symbol: Symbol, cause: Unmeasured },
    #[error("{symbol} had no return in any period read")]
    Unseen { symbol: Symbol },
    #[error("{symbol} is not among the covariance's names")]
    Unpriced { symbol: Symbol },
}

/// The factors' covariance as the Gram matrix of each factor centered and scaled over the periods it was measured in,
/// zero where it was not, so it is positive semidefinite and each variance reads only measured periods.
fn factor_covariance(rows: &[[Option<f64>; FACTORS]]) -> [[f64; FACTORS]; FACTORS] {
    let mut scaled = vec![[0.0; FACTORS]; rows.len()];
    for column in 0..FACTORS {
        let measured: Vec<f64> = rows.iter().filter_map(|row| row[column]).collect();
        if measured.len() < 2 {
            continue;
        }
        let center = mean(measured.iter().copied());
        let scale = ((measured.len() - 1) as f64).sqrt().recip();
        for (row, target) in rows.iter().zip(scaled.iter_mut()) {
            if let Some(value) = row[column] {
                target[column] = (value - center) * scale;
            }
        }
    }
    let mut covariance = [[0.0; FACTORS]; FACTORS];
    for (row_index, covariance_row) in covariance.iter_mut().enumerate() {
        for (column, entry) in covariance_row.iter_mut().enumerate() {
            *entry = scaled
                .iter()
                .map(|values| values[row_index] * values[column])
                .sum();
        }
    }
    covariance
}

/// The covariance among a set of names in squared millionths of a return, the integers the solver reads.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "CovarianceFields")]
pub struct Covariance {
    symbols: Vec<Symbol>,
    /// Row-major, `symbols.len()` squared.
    entries: Vec<i64>,
}

/// A stored covariance's fields, read back only through `Covariance::new`.
#[derive(serde::Deserialize)]
struct CovarianceFields {
    symbols: Vec<Symbol>,
    entries: Vec<i64>,
}

impl TryFrom<CovarianceFields> for Covariance {
    type Error = CovarianceShape;

    fn try_from(fields: CovarianceFields) -> Result<Self, Self::Error> {
        Self::new(fields.symbols, fields.entries)
    }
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
    /// name, signed by side and floored to a unit, exact wherever it fits in `i128` and saturating past it; refused for
    /// a name, added or held, outside the covariance.
    pub fn added_variance(
        &self,
        book: &BTreeMap<Symbol, i128>,
        symbol: &Symbol,
        worth: i128,
    ) -> Result<DollarVariance, CovarianceAbsence> {
        let unpriced = |symbol: &Symbol| CovarianceAbsence::Unpriced {
            symbol: symbol.clone(),
        };
        let row = self.index(symbol).ok_or_else(|| unpriced(symbol))?;
        let mut crossed = 0_i128;
        for (other, held) in book {
            let column = self.index(other).ok_or_else(|| unpriced(other))?;
            crossed =
                crossed.saturating_add(i128::from(self.entry(row, column)).saturating_mul(*held));
        }
        // `worth * paired` is the variance in entry units; splitting `paired` by the scale keeps every product in range.
        let paired = crossed
            .saturating_mul(2)
            .saturating_add(worth.saturating_mul(i128::from(self.entry(row, row))));
        let (whole, part) = (
            paired.div_euclid(SQUARED_RETURN_SCALE),
            paired.rem_euclid(SQUARED_RETURN_SCALE),
        );
        Ok(DollarVariance(worth.saturating_mul(whole).saturating_add(
            worth.saturating_mul(part).div_euclid(SQUARED_RETURN_SCALE),
        )))
    }
}

/// A covariance whose entries are not square over sorted distinct names or not symmetric.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the entries are not a symmetric square over {names} sorted distinct names")]
pub struct CovarianceShape {
    names: usize,
}

/// The share of variance the factors carry on the panel and on each of its rotations, which move every name's series
/// out of step with the market and its peers, keeping each name's returns and breaking their co-movement.
#[derive(Debug, Clone, PartialEq)]
pub struct NullReading {
    explained: f64,
    rotated: Vec<f64>,
}

/// The panel's share against its rotations': its margin over their mean, their standard deviation as its error, and,
/// when uncleared, how many rotations reached it.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Clearance {
    Cleared {
        margin: f64,
        error: f64,
    },
    Uncleared {
        margin: f64,
        error: f64,
        reached: usize,
    },
}

impl NullReading {
    /// Reads `periods` as `CovarianceModel::fit` does, and once for each of the `periods - 1` rotations.
    pub fn read(
        periods: &[Period],
        industries: impl Fn(&Symbol, DateTime<Utc>) -> Option<Industry>,
        as_of: DateTime<Utc>,
    ) -> Result<Self, CovarianceRefusal> {
        let known: Vec<Period> = periods
            .iter()
            .filter(|period| period.known_at <= as_of)
            .cloned()
            .collect();
        let explained = CovarianceModel::fit(&known, &industries, as_of)?.explained();
        let rotated = (0..known.len() - 1)
            .map(|shift| {
                CovarianceModel::fit(&rotate(&known, shift), &industries, as_of)
                    .map(|model| model.explained())
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { explained, rotated })
    }

    /// The panel's own share, rounded as a record journals it.
    pub fn explained(&self) -> ExplainedShare {
        ExplainedShare::of(self.explained)
    }

    pub fn rotated(&self) -> &[f64] {
        &self.rotated
    }

    /// Cleared only when the panel's share exceeds every rotation's, so the couplings measure co-movement.
    pub fn clears(&self) -> Clearance {
        let center = mean(self.rotated.iter().copied());
        let margin = self.explained - center;
        let error = (self
            .rotated
            .iter()
            .map(|share| (share - center).powi(2))
            .sum::<f64>()
            / (self.rotated.len() - 1) as f64)
            .sqrt();
        match self
            .rotated
            .iter()
            .filter(|share| **share >= self.explained)
            .count()
        {
            0 => Clearance::Cleared { margin, error },
            reached => Clearance::Uncleared {
                margin,
                error,
                reached,
            },
        }
    }
}

/// Each name's returns moved forward by a nonzero offset, wrapping: the name at position `p` among the sorted names by
/// `1 + (p + shift) % (periods - 1)`, so over the `periods - 1` shifts each name takes every offset once and none stays
/// aligned with the market. Names whose positions differ by a multiple of `periods - 1` share an offset under every
/// shift, so their co-movement survives the rotations; deterministic, so a null reading replays.
fn rotate(periods: &[Period], shift: usize) -> Vec<Period> {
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
        let offset = 1 + (position + shift) % (count - 1);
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

    fn simple(value: f64) -> SimpleReturn {
        SimpleReturn::new(value).unwrap()
    }

    fn at(index: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 21, 0, 0).unwrap() + TimeDelta::days(index)
    }

    fn period(index: i64, market: f64, returns: &[(&str, f64)]) -> Period {
        Period::new(
            at(index),
            simple(market),
            returns
                .iter()
                .map(|(raw, value)| (symbol(raw), simple(*value)))
                .collect(),
        )
    }

    /// Each name's industry read from a fixed map, whatever the instant.
    fn placed(
        industries: &BTreeMap<Symbol, Industry>,
    ) -> impl Fn(&Symbol, DateTime<Utc>) -> Option<Industry> + '_ {
        |symbol, _| industries.get(symbol).copied()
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
                period(
                    index,
                    market,
                    &[
                        ("AAA", market + energy + 0.002 * wobble(3, step)),
                        ("BBB", market + energy + 0.002 * wobble(4, step)),
                        ("CCC", market + 0.01 * wobble(5, step)),
                        ("DDD", market + 0.01 * wobble(6, step)),
                    ],
                )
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

    /// A sequence in [-1, 1] mixed by splitmix64, so two seeds do not move together at one index as `wobble`'s do.
    fn independent(seed: u64, index: u64) -> f64 {
        let mut mixed = (seed << 32 | index).wrapping_add(0x9E37_79B9_7F4A_7C15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        (mixed >> 11) as f64 / (1_u64 << 53) as f64 * 2.0 - 1.0
    }

    /// Pure noise: no name moves with the market or with another.
    fn noise(periods: u64) -> Vec<Period> {
        (0..periods)
            .map(|index| {
                let returns: Vec<(&str, f64)> = ["AAA", "BBB", "CCC", "DDD"]
                    .iter()
                    .enumerate()
                    .map(|(position, raw)| (*raw, 0.01 * independent(10 + position as u64, index)))
                    .collect();
                period(index as i64, 0.01 * independent(9, index), &returns)
            })
            .collect()
    }

    fn insert(period: &mut Period, raw: &str, value: f64) {
        period.returns.insert(symbol(raw), simple(value));
    }

    /// A utility whose series jumps by its own price on one session, paired with one healthy utility, is explained
    /// -1.07 of its variance and refused with that share; its peer, explained 0.837 beside it, is refitted alone at
    /// 0.835 on its market fit.
    #[test]
    fn test_a_name_its_factors_explain_far_below_nothing_is_refused() {
        let (mut periods, mut industries) = panel(120);
        industries.insert(symbol("EEE"), Industry::Utilities);
        industries.insert(symbol("FFF"), Industry::Utilities);
        for (index, period) in periods.iter_mut().enumerate() {
            let step = u64::try_from(index).unwrap();
            let market = period.market.get();
            let jump = if index == 60 { 1.0 } else { 0.0 };
            insert(period, "EEE", market + 0.004 * wobble(20, step) + jump);
            insert(period, "FFF", market + 0.004 * wobble(21, step));
        }
        let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        let refused = model.loading(&symbol("EEE")).unwrap_err();
        assert_eq!(
            refused,
            CovarianceAbsence::Unmeasured {
                symbol: symbol("EEE"),
                cause: Unmeasured::Unexplained {
                    explained: ExplainedShare(-1_071_915)
                }
            }
        );
        assert_eq!(
            refused.to_string(),
            "EEE was seen but unmeasured: the factors explained -1.071915 of the name's variance, below -1"
        );
        let peer = model.loading(&symbol("FFF")).unwrap();
        assert_eq!(peer.industry_loading(), Err(NoIndustryLoading::Alone));
        let beside = CovarianceModel::fit_refusing(
            &periods,
            &placed(&industries),
            at(1_000),
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(
            [&beside, &model]
                .map(|fitted| ExplainedShare::of(fitted.loadings[&symbol("FFF")].explained)),
            [ExplainedShare(837_481), ExplainedShare(834_581)]
        );
        assert_eq!(
            model
                .loadings
                .keys()
                .map(Symbol::as_str)
                .collect::<Vec<_>>(),
            ["AAA", "BBB", "CCC", "DDD", "FFF"]
        );
    }

    /// A utility jumping a dollar on the session a peer falls 60 cents is refused at -1.09, and the refit lifts that
    /// peer from the 0.485 it was explained beside the broken name to 0.706, the drag the refit removes; the third,
    /// healthy utility keeps its fit.
    #[test]
    fn test_refusing_a_broken_name_lifts_the_peer_it_dragged() {
        let (mut periods, mut industries) = panel(120);
        for raw in ["EEE", "FFF", "GGG"] {
            industries.insert(symbol(raw), Industry::Utilities);
        }
        for (index, period) in periods.iter_mut().enumerate() {
            let step = u64::try_from(index).unwrap();
            let market = period.market.get();
            let (rise, fall) = match index == 60 {
                true => (1.0, -0.6),
                false => (0.0, 0.0),
            };
            insert(period, "EEE", market + 0.004 * wobble(20, step) + rise);
            insert(period, "FFF", market + 0.004 * wobble(21, step));
            insert(period, "GGG", market + 0.004 * wobble(22, step) + fall);
        }
        let explained = |model: &CovarianceModel, raw: &str| {
            model
                .loadings
                .get(&symbol(raw))
                .map(|loading| ExplainedShare::of(loading.explained).millionths())
        };
        let beside = CovarianceModel::fit_refusing(
            &periods,
            &placed(&industries),
            at(1_000),
            &BTreeMap::new(),
        )
        .unwrap();
        let refitted = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        assert_eq!(
            ["EEE", "FFF", "GGG"].map(|raw| explained(&beside, raw)),
            [Some(-1_090_538), Some(836_490), Some(484_595)]
        );
        assert_eq!(
            ["EEE", "FFF", "GGG"].map(|raw| explained(&refitted, raw)),
            [None, Some(838_942), Some(705_925)]
        );
    }

    #[test]
    fn test_names_sharing_an_industry_factor_covary_more_than_names_that_do_not() {
        let (periods, industries) = panel(250);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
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
                FACTORS,
            ],
            [1, 4, 12, 13]
        );
    }

    /// A name that moves twice the market reads a market loading near two and a residual within a factor of two of the
    /// planted noise's variance, 0.002 squared over three.
    #[test]
    fn test_a_loading_reads_its_beta_and_its_residual() {
        let periods: Vec<Period> = (0..250)
            .map(|index| {
                let step = u64::try_from(index).unwrap();
                let market = 0.01 * wobble(1, step);
                period(
                    index,
                    market,
                    &[
                        ("AAA", 2.0 * market + 0.002 * wobble(3, step)),
                        ("BBB", market + 0.002 * wobble(4, step)),
                        ("CCC", market + 0.002 * wobble(5, step)),
                    ],
                )
            })
            .collect();
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Energy),
            (symbol("CCC"), Industry::Energy),
        ]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        let loading = model.loading(&symbol("AAA")).unwrap();
        assert!(
            (1.8..2.2).contains(&loading.market()),
            "{}",
            loading.market()
        );
        assert!(
            (0.000_000_67..0.000_002_7).contains(&loading.residual()),
            "{}",
            loading.residual()
        );
    }

    /// A name alone in its industry has no industry loading nor an error on one, rather than a loading of zero.
    #[test]
    fn test_a_lone_name_has_no_industry_loading() {
        let (periods, mut industries) = panel(60);
        industries.insert(symbol("DDD"), Industry::Other);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        let lone = model.loading(&symbol("DDD")).unwrap();
        assert_eq!(
            (lone.industry_loading(), lone.error().industry),
            (Err(NoIndustryLoading::Alone), None)
        );
        let shared = model.loading(&symbol("AAA")).unwrap();
        assert!(shared.industry_loading().is_ok_and(|loading| loading > 0.5));
        assert!(shared.error().industry.is_some());
    }

    /// Four filed names spread in beta from 0.6 to 1.5, two sharing an energy factor, and, when `index`, an index fund
    /// that files no industry at a beta of 1.3 with its own noise.
    fn dispersed(periods: i64, index: bool) -> (Vec<Period>, BTreeMap<Symbol, Industry>) {
        let rows = (0..periods)
            .map(|position| {
                let step = u64::try_from(position).unwrap();
                let market = 0.01 * wobble(1, step);
                let energy = 0.02 * wobble(2, step);
                let mut returns = vec![
                    ("AAA", 0.6 * market + energy + 0.002 * wobble(3, step)),
                    ("BBB", 0.9 * market + energy + 0.002 * wobble(4, step)),
                    ("CCC", 1.2 * market + 0.01 * wobble(5, step)),
                    ("DDD", 1.5 * market + 0.01 * wobble(6, step)),
                ];
                if index {
                    returns.push(("IWM", 1.3 * market + 0.002 * wobble(7, step)));
                }
                period(position, market, &returns)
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

    /// A name that files no industry is measured on the market alone: its beta near the one generating it, no industry
    /// loading for the cause it files none, and priced beside filed names with only the market column and its residual.
    #[test]
    fn test_a_name_without_an_industry_is_priced_on_the_market_alone() {
        let (periods, industries) = dispersed(120, true);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000))
            .unwrap()
            .with_market(symbol("SPY"));
        let index = *model.loading(&symbol("IWM")).unwrap();
        assert!((1.25..1.35).contains(&index.market()), "{}", index.market());
        assert_eq!(
            (
                index.industry,
                index.industry_loading(),
                index.error().industry
            ),
            (None, Err(NoIndustryLoading::Unfiled), None)
        );
        let journaled = serde_json::to_value(&model).unwrap();
        assert_eq!(
            (
                &journaled["loadings"]["IWM"]["industry"],
                &journaled["loadings"]["IWM"]["industry_loading"]
            ),
            (
                &serde_json::Value::Null,
                &serde_json::json!({"Err": "unfiled"})
            )
        );
        assert_eq!(
            serde_json::from_value::<CovarianceModel>(journaled.clone()).unwrap(),
            model
        );
        let mut disagreeing = journaled;
        disagreeing["loadings"]["IWM"]["industry"] = serde_json::json!("energy");
        let refusal = serde_json::from_value::<CovarianceModel>(disagreeing).unwrap_err();
        assert!(refusal.to_string().contains("IWM's industry"), "{refusal}");
        let names = [symbol("AAA"), symbol("CCC"), symbol("IWM"), symbol("SPY")];
        let covariance = model.priced(&names).unwrap();
        assert_eq!(covariance.symbols(), names);
        let scale = RETURN_SCALE * RETURN_SCALE;
        let market = model.factors[0][0];
        let energy = factor_index(Industry::Energy);
        let filed = *model.loading(&symbol("AAA")).unwrap();
        let filed_industry = filed.industry_loading().unwrap();
        let expected = [
            (
                0,
                index.market()
                    * (filed.market() * market + filed_industry * model.factors[0][energy]),
            ),
            (
                2,
                index.market() * index.market() * market + index.residual(),
            ),
            (3, index.market() * market),
        ];
        // The diagonal carries the rounding margin of half the four names plus one.
        for (column, value) in expected {
            let margin = i64::from(column == 2) * 3;
            assert_eq!(
                covariance.entry(2, column),
                (value * scale).round() as i64 + margin,
                "{column}"
            );
        }
    }

    /// A name that files no industry moves neither its filed peers' loadings nor the factors they are priced through.
    #[test]
    fn test_a_name_without_an_industry_leaves_its_peers_unmoved() {
        let (periods, industries) = dispersed(120, true);
        let (without, _) = dispersed(120, false);
        let with = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        let alone = CovarianceModel::fit(&without, placed(&industries), at(1_000)).unwrap();
        assert_eq!(
            with.measured().map(Symbol::as_str).collect::<Vec<_>>(),
            ["AAA", "BBB", "CCC", "DDD", "IWM"]
        );
        for raw in ["AAA", "BBB", "CCC", "DDD"] {
            assert_eq!(
                with.loading(&symbol(raw)),
                alone.loading(&symbol(raw)),
                "{raw}"
            );
        }
        assert_eq!(with.factors, alone.factors);
        assert_eq!(with.explained(), alone.explained());
    }

    /// A fit of names that file no industry reads its explained share over all of them, the market's alone, rather
    /// than a mean over no name.
    #[test]
    fn test_a_fit_with_no_filed_name_reads_its_market_share() {
        let (periods, _) = dispersed(120, true);
        let model = CovarianceModel::fit(&periods, |_, _| None, at(1_000)).unwrap();
        let shares: Vec<f64> = model
            .loadings
            .values()
            .map(|loading| loading.explained)
            .collect();
        assert_eq!(shares.len(), 5);
        assert!(model.explained() > 0.1, "{shares:?}");
        assert_eq!(model.explained(), mean(shares.into_iter()));
    }

    /// A model journaled before names without an industry were fitted, in the shape the trader wrote then, reads back
    /// and writes the same record, its unfiled names still refused for that cause.
    #[test]
    fn test_a_model_journaled_with_unfiled_names_refused_reads_back_unchanged() {
        let mut factors = [[0.0; FACTORS]; FACTORS];
        factors[0][0] = 0.0001;
        let journaled = serde_json::json!({
            "known_at": "2026-12-18T21:00:01Z",
            "periods": 120,
            "market_variance_error": 12_964_075,
            "factors": factors,
            "loadings": {
                "AAA": {
                    "explained": 0.3102618601232169,
                    "industry": "business_equipment",
                    "industry_loading": {"Ok": {"error": 0.07933008344792684, "loading": -0.48942976737128174}},
                    "market": 0.44111462096372966,
                    "market_error": 0.12722442490205668,
                    "residual": 0.00018280749272263407,
                    "residual_error": 0.000023885477592535885
                },
                "BBB": {
                    "explained": 0.25,
                    "industry": "energy",
                    "industry_loading": {"Err": "alone"},
                    "market": 1.1,
                    "market_error": 0.1,
                    "residual": 0.0002,
                    "residual_error": 0.00002
                }
            },
            "unmeasured": {"DIA": "no_industry", "IWM": "no_industry"},
            "market": "SPY"
        });
        let model = serde_json::from_value::<CovarianceModel>(journaled.clone()).unwrap();
        assert_eq!(serde_json::to_value(&model).unwrap(), journaled);
        assert_eq!(
            model.loading(&symbol("AAA")).unwrap().industry,
            Some(Industry::BusinessEquipment)
        );
        assert_eq!(
            model.priced(&[symbol("DIA")]),
            Err(CovarianceAbsence::Unmeasured {
                symbol: symbol("DIA"),
                cause: Unmeasured::NoIndustry
            })
        );
    }

    /// A name sharing its industry over three periods has too few to read a loading as well as a mean and a beta.
    #[test]
    fn test_a_shared_name_needs_four_observations_for_an_industry_loading() {
        let (mut periods, mut industries) = panel(10);
        for (index, period) in periods.iter_mut().enumerate().take(3) {
            insert(period, "EEE", 0.01 * wobble(20, index as u64));
        }
        industries.insert(symbol("EEE"), Industry::Energy);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        assert_eq!(
            model.loading(&symbol("EEE")).unwrap().industry_loading(),
            Err(NoIndustryLoading::TooFewShared { observations: 3 })
        );
    }

    /// Two members of one industry that never trade in the same period have no peer to load on.
    #[test]
    fn test_members_observed_in_disjoint_periods_have_no_industry_loading() {
        let (mut periods, mut industries) = panel(10);
        for (index, period) in periods.iter_mut().enumerate() {
            match index < 5 {
                true => insert(period, "EEE", 0.01 * wobble(20, index as u64)),
                false => insert(period, "FFF", 0.01 * wobble(21, index as u64)),
            }
        }
        industries.insert(symbol("EEE"), Industry::Other);
        industries.insert(symbol("FFF"), Industry::Other);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        assert_eq!(
            model.loading(&symbol("EEE")).unwrap().industry_loading(),
            Err(NoIndustryLoading::TooFewShared { observations: 0 })
        );
    }

    /// A period known after the as-of instant is never read, so a refit as of an earlier instant ignores it.
    #[test]
    fn test_a_period_known_later_is_not_read() {
        let (mut periods, industries) = panel(40);
        let before = CovarianceModel::fit(&periods, placed(&industries), at(39)).unwrap();
        periods.push(period(40, 0.5, &[("AAA", 0.9), ("EEE", 0.1)]));
        let after = CovarianceModel::fit(&periods, placed(&industries), at(39)).unwrap();
        assert_eq!(before, after);
        assert_eq!(after.known_at(), at(39));
    }

    /// A name is placed in the industry it held as of the fit, not the one it holds later.
    #[test]
    fn test_a_name_is_placed_in_its_industry_as_of_the_fit() {
        let (periods, _) = panel(10);
        let moved = |_: &Symbol, instant: DateTime<Utc>| match instant < at(5) {
            true => Some(Industry::Energy),
            false => Some(Industry::Finance),
        };
        let earlier = CovarianceModel::fit(&periods, moved, at(3)).unwrap();
        let later = CovarianceModel::fit(&periods, moved, at(9)).unwrap();
        assert_eq!(
            (
                earlier.loading(&symbol("AAA")).unwrap().industry,
                later.loading(&symbol("AAA")).unwrap().industry,
            ),
            (Some(Industry::Energy), Some(Industry::Finance))
        );
    }

    #[test]
    fn test_a_name_without_enough_observations_or_a_moving_market_is_unmeasured_with_its_cause() {
        let (mut periods, mut industries) = panel(10);
        insert(&mut periods[0], "EEE", 0.01);
        for (index, period) in periods.iter_mut().enumerate().skip(4).take(3) {
            *period = Period::new(period.known_at, simple(0.005), period.returns.clone());
            insert(period, "GGG", 0.01 * wobble(20, index as u64));
        }
        industries.insert(symbol("EEE"), Industry::Other);
        industries.insert(symbol("GGG"), Industry::Other);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        assert_eq!(
            model.loading(&symbol("EEE")),
            Err(CovarianceAbsence::Unmeasured {
                symbol: symbol("EEE"),
                cause: Unmeasured::TooFewObservations { observations: 1 }
            })
        );
        assert_eq!(
            model.loading(&symbol("GGG")),
            Err(CovarianceAbsence::Unmeasured {
                symbol: symbol("GGG"),
                cause: Unmeasured::FlatMarket { observations: 3 }
            })
        );
        assert_eq!(
            model.loading(&symbol("ZZZ")),
            Err(CovarianceAbsence::Unseen {
                symbol: symbol("ZZZ")
            })
        );
    }

    /// A name traded only while the market moved by subnormal amounts, whose squares underflow to zero, is unmeasured
    /// rather than a beta of NaN that the shrinkage spreads to every name.
    #[test]
    fn test_a_market_spread_that_underflows_is_flat() {
        let (mut periods, mut industries) = panel(10);
        for (index, period) in periods.iter_mut().enumerate().skip(4).take(3) {
            *period = Period::new(
                period.known_at,
                simple(1e-200 * (index as f64)),
                period.returns.clone(),
            );
            insert(period, "GGG", 0.01 * wobble(20, index as u64));
        }
        industries.insert(symbol("GGG"), Industry::Other);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        assert_eq!(
            model.loading(&symbol("GGG")),
            Err(CovarianceAbsence::Unmeasured {
                symbol: symbol("GGG"),
                cause: Unmeasured::FlatMarket { observations: 3 }
            })
        );
        assert!(model.loading(&symbol("AAA")).unwrap().market().is_finite());
    }

    /// Two names loaded on one industry over four shared periods, mirror images so both shrink to one residual: their
    /// residual's sampling variance reads one degree of freedom, four less a mean, a beta and the loading.
    #[test]
    fn test_a_loaded_residual_reads_three_fewer_degrees_of_freedom() {
        let markets = [0.01, -0.01, 0.02, -0.02];
        let offsets = [0.003, 0.001, -0.002, 0.004];
        let periods: Vec<Period> = (0..4)
            .map(|index| {
                let (market, offset) = (markets[index], offsets[index]);
                period(
                    index as i64,
                    market,
                    &[("AAA", market + offset), ("BBB", market - offset)],
                )
            })
            .collect();
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Energy),
        ]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        let loading = model.loading(&symbol("AAA")).unwrap();
        assert!(loading.industry_loading().is_ok());
        let freedom = 2.0 * loading.residual().powi(2) / loading.error().residual.powi(2);
        assert!((freedom - 1.0).abs() < 0.01, "{freedom}");
    }

    /// A peer whose residual after the market is a rounding unit of its returns' variance is flat, so the name loaded
    /// on it is fitted against the market alone rather than on a loading of millions that the shrinkage spreads.
    #[test]
    fn test_a_peer_nearly_collinear_with_the_market_is_flat() {
        let names = [
            ("AAA", 0.5, 4.547_734_964_883_612e-12),
            ("BBB", 0.677_769_611_680_136_8, 9.709_893_731_416_66e-7),
        ];
        let periods: Vec<Period> = (0..4_u64)
            .map(|index| {
                let market = 0.01 * wobble(1, index);
                let returns: Vec<(&str, f64)> = names
                    .iter()
                    .zip(2_u64..)
                    .map(|((raw, beta, noise), seed)| {
                        (*raw, beta * market + noise * wobble(seed, index))
                    })
                    .collect();
                period(index as i64, market, &returns)
            })
            .collect();
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Energy),
        ]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        assert_eq!(
            model.loading(&symbol("BBB")).unwrap().industry_loading(),
            Err(NoIndustryLoading::FlatPeers { observations: 4 })
        );
        assert!(
            model
                .loading(&symbol("AAA"))
                .unwrap()
                .industry_loading()
                .is_ok()
        );
        assert!(model.explained() > 0.99, "{}", model.explained());
        assert_eq!(
            model
                .priced(&[symbol("AAA"), symbol("BBB")])
                .unwrap()
                .symbols()
                .len(),
            2
        );
    }

    /// Two names whose cross term sums to 112,485,328.49999999 squared millionths in one order and 112,485,328.5 in the
    /// transposed one: pricing the pair once keeps both entries on one side of the rounding.
    #[test]
    fn test_a_pair_priced_in_transposed_orders_rounds_to_one_entry() {
        let (energy, finance) = (
            factor_index(Industry::Energy),
            factor_index(Industry::Finance),
        );
        let mut factors = [[0.0; FACTORS]; FACTORS];
        factors[0][0] = 0.000_115_096;
        factors[energy][energy] = 0.000_327_664_7;
        factors[finance][finance] = 0.000_318_561_5;
        for (row, column, value) in [
            (0, energy, -0.000_039_240_8),
            (0, finance, -0.000_034_181),
            (energy, finance, 0.000_036_447_2),
        ] {
            factors[row][column] = value;
            factors[column][row] = value;
        }
        let loading = |industry: Industry, market: f64, industry_loading: f64| Loading {
            industry: Some(industry),
            market,
            market_error: 0.0,
            industry_loading: Ok(IndustryLoading {
                loading: industry_loading,
                error: 0.0,
            }),
            residual: 0.0,
            residual_error: 0.0,
            explained: 0.0,
        };
        let (first, second) = (
            loading(Industry::Energy, 1.059, 0.875),
            loading(Industry::Finance, 1.321, 0.736),
        );
        let model = CovarianceModel {
            known_at: at(0),
            periods: 120,
            loadings: BTreeMap::from([(symbol("AAA"), first), (symbol("BBB"), second)]),
            factors,
            unmeasured: BTreeMap::new(),
            market: None,
        };
        let scaled = |value: f64| value * RETURN_SCALE * RETURN_SCALE;
        let (first, second) = (Exposure::Name(&first), Exposure::Name(&second));
        assert_eq!(
            (
                scaled(model.between(first, second, false)).round(),
                scaled(model.between(second, first, false)).round(),
            ),
            (112_485_328.0, 112_485_329.0)
        );
        let covariance = model.priced(&[symbol("AAA"), symbol("BBB")]).unwrap();
        assert_eq!(
            (covariance.entry(0, 1), covariance.entry(1, 0)),
            (112_485_328, 112_485_328)
        );
    }

    /// A market alternating 0.01 and -0.01 over four periods and flat on a fifth varies by 1e-4 around a zero mean, so
    /// its variance's error is 1e-4 x sqrt(2 / 4), 70,710,678.1 squared millionths, rounded up to the next.
    #[test]
    fn test_the_market_variance_error_is_the_sample_variance_s_rounded_up() {
        let markets = [0.01, -0.01, 0.01, -0.01, 0.0];
        let periods: Vec<Period> = markets
            .iter()
            .enumerate()
            .map(|(index, market)| {
                let wobble = 0.001 * (index as f64 - 2.0);
                period(index as i64, *market, &[("AAA", 2.0 * market + wobble)])
            })
            .collect();
        let industries = BTreeMap::from([(symbol("AAA"), Industry::Energy)]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(4)).unwrap();
        assert_eq!(
            model.factors[0][0] * RETURN_SCALE * RETURN_SCALE,
            100_000_000.0
        );
        assert_eq!(
            model.market_variance_error().squared_millionths(),
            70_710_679
        );
    }

    /// A market that barely moves, or not at all, still has an error of at least one squared millionth, so a band
    /// never vanishes on rounding.
    #[test]
    fn test_a_quiet_market_s_variance_error_rounds_up_to_one() {
        assert_eq!(
            VarianceError::of_sample_variance(1e-20, 120).squared_millionths(),
            1
        );
        assert_eq!(
            VarianceError::of_sample_variance(0.0, 120).squared_millionths(),
            1
        );
    }

    /// AAA alone is priced as the four names' matrix's first entry with its own one-name margin in place of theirs.
    #[test]
    fn test_one_name_s_variance_carries_its_own_rounding_margin() {
        let (periods, industries) = panel(40);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(40)).unwrap();
        let all = [symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD")];
        assert_eq!(
            (
                model.priced(&all).unwrap().entry(0, 0),
                model.priced(&all[..1]).unwrap().entry(0, 0)
            ),
            (173_204_338, 173_204_336)
        );
    }

    /// The market's own symbol is priced at the market's variance and covaries with a name the industries leave alone
    /// by that name's beta times it, and the symbol is priced only once the model is told it.
    #[test]
    fn test_the_market_is_priced_as_its_own_factor() {
        let (mut periods, mut industries) = panel(40);
        for (index, period) in periods.iter_mut().enumerate() {
            let step = u64::try_from(index).unwrap();
            let market = period.market.get();
            insert(period, "EEE", 2.0 * market + 0.002 * wobble(30, step));
        }
        industries.insert(symbol("EEE"), Industry::Utilities);
        let fitted = CovarianceModel::fit(&periods, placed(&industries), at(40)).unwrap();
        let spy = symbol("SPY");
        assert_eq!(
            fitted.priceable(&spy),
            Err(CovarianceAbsence::Unseen {
                symbol: spy.clone()
            })
        );
        let model = fitted.with_market(spy.clone());
        assert_eq!(model.priceable(&spy), Ok(()));
        assert_eq!(model.measured().count(), 5);
        let covariance = model.priced(&[symbol("EEE"), spy.clone()]).unwrap();
        assert_eq!(covariance.symbols(), &[symbol("EEE"), spy]);
        let market = model.factors[0][0] * RETURN_SCALE * RETURN_SCALE;
        let beta = model.loading(&symbol("EEE")).unwrap().market();
        assert_eq!(
            model.loading(&symbol("EEE")).unwrap().industry_loading(),
            Err(NoIndustryLoading::Alone)
        );
        assert_eq!(
            (covariance.entry(1, 1), covariance.entry(0, 1)),
            (35_437_630, 70_947_067)
        );
        assert_eq!(covariance.entry(1, 1), market.round() as i64 + 2);
        assert_eq!(covariance.entry(0, 1), (beta * market).round() as i64);
    }

    /// A model journaled as its factors, loadings and market reads back to itself and prices any subset alike, and a
    /// record whose market variance error is not its factors' is refused.
    #[test]
    fn test_a_journaled_model_reads_back_and_refuses_a_disagreeing_error() {
        let (periods, industries) = panel(40);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(40))
            .unwrap()
            .with_market(symbol("SPY"));
        let journaled = serde_json::to_value(&model).unwrap();
        assert_eq!(
            journaled
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [
                "factors",
                "known_at",
                "loadings",
                "market",
                "market_variance_error",
                "periods",
                "unmeasured"
            ]
        );
        assert_eq!(journaled["periods"], 40);
        assert_eq!(
            serde_json::from_value::<CovarianceModel>(journaled.clone()).unwrap(),
            model
        );
        let mut disagreeing = journaled.clone();
        disagreeing["market_variance_error"] = serde_json::json!(1);
        let refused = serde_json::from_value::<CovarianceModel>(disagreeing).unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("a market variance error of 1 squared millionths"),
            "{refused}"
        );
        let mut short = journaled;
        short["periods"] = serde_json::json!(2);
        let refused = serde_json::from_value::<CovarianceModel>(short).unwrap_err();
        assert!(
            refused.to_string().contains("2 periods, fewer than 3"),
            "{refused}"
        );
    }

    proptest! {
        /// A model read back from its journaled form prices any subset of its names, the market's among them, exactly
        /// as the fitted one does.
        #[test]
        fn property_a_journaled_model_prices_as_the_fitted_one(mask in 1_u8..32, periods in 5_i64..60) {
            let (periods, industries) = panel(periods);
            let model = CovarianceModel::fit(&periods, placed(&industries), at(60))
                .unwrap()
                .with_market(symbol("SPY"));
            let read: CovarianceModel =
                serde_json::from_str(&serde_json::to_string(&model).unwrap()).unwrap();
            let all = [symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD"), symbol("SPY")];
            let subset: Vec<Symbol> = all
                .iter()
                .enumerate()
                .filter(|(index, _)| mask & (1 << index) != 0)
                .map(|(_, name)| name.clone())
                .collect();
            prop_assert_eq!(read.priced(&subset).unwrap(), model.priced(&subset).unwrap());
            prop_assert_eq!(read.market_variance_error(), model.market_variance_error());
        }

        /// A covariance priced over any subset of names is the full one's submatrix, each variance carrying its own
        /// count's rounding margin in place of the full set's, so a replay rebuilds any decision's matrix from one.
        #[test]
        fn test_a_subset_is_priced_as_the_full_matrix_s_submatrix(mask in 1_u8..16) {
            let (periods, industries) = panel(40);
            let model = CovarianceModel::fit(&periods, placed(&industries), at(40)).unwrap();
            let all = [symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD")];
            let subset: Vec<Symbol> = all
                .iter()
                .enumerate()
                .filter(|(index, _)| mask & (1 << index) != 0)
                .map(|(_, name)| name.clone())
                .collect();
            let full = model.priced(&all).unwrap();
            let part = model.priced(&subset).unwrap();
            prop_assert_eq!(part.symbols(), &subset[..]);
            let margin = |count: usize| i64::try_from(count / 2 + 1).unwrap();
            for (row, first) in subset.iter().enumerate() {
                for (column, second) in subset.iter().enumerate() {
                    let (full_row, full_column) = (
                        all.iter().position(|name| name == first).unwrap(),
                        all.iter().position(|name| name == second).unwrap(),
                    );
                    let expected = match row == column {
                        true => full.entry(full_row, full_column) - margin(all.len()) + margin(subset.len()),
                        false => full.entry(full_row, full_column),
                    };
                    prop_assert_eq!(part.entry(row, column), expected);
                }
            }
        }
    }

    /// A journaled model fitted over the fewest periods a fit reads decodes, and the same record claiming one fewer is
    /// refused with its count.
    #[test]
    fn test_a_journaled_model_over_the_fewest_periods_decodes_and_one_fewer_is_refused() {
        let periods: Vec<Period> = [0.01, -0.01, 0.02]
            .iter()
            .enumerate()
            .map(|(index, market)| period(index as i64, *market, &[("AAA", 2.0 * market)]))
            .collect();
        let industries = BTreeMap::from([(symbol("AAA"), Industry::Energy)]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(2)).unwrap();
        let mut journaled = serde_json::to_value(&model).unwrap();
        assert_eq!(journaled["periods"], serde_json::json!(3));
        assert_eq!(
            serde_json::from_value::<CovarianceModel>(journaled.clone()).unwrap(),
            model
        );
        journaled["periods"] = serde_json::json!(2);
        let refused = serde_json::from_value::<CovarianceModel>(journaled).unwrap_err();
        assert!(
            refused.to_string().contains("2 periods, fewer than 3"),
            "{refused}"
        );
    }

    #[test]
    fn test_too_few_periods_a_flat_market_or_no_measured_name_refuse_the_fit() {
        let (periods, industries) = panel(10);
        assert_eq!(
            CovarianceModel::fit(&periods, placed(&industries), at(1)),
            Err(CovarianceRefusal::TooFewPeriods { periods: 2 })
        );
        let flat: Vec<Period> = periods
            .iter()
            .map(|period| Period::new(period.known_at, simple(0.0), period.returns.clone()))
            .collect();
        assert_eq!(
            CovarianceModel::fit(&flat, placed(&industries), at(100)),
            Err(CovarianceRefusal::FlatMarket)
        );
        let thin: Vec<Period> = periods
            .into_iter()
            .enumerate()
            .map(|(index, period)| match index < 2 {
                true => period,
                false => Period::new(period.known_at, period.market, BTreeMap::new()),
            })
            .collect();
        assert_eq!(
            CovarianceModel::fit(&thin, placed(&industries), at(100)),
            Err(CovarianceRefusal::NoMeasuredNames { unmeasured: 4 })
        );
    }

    /// One name, alone in its industry, explains the plain share of its sum of squares its beta carries.
    #[test]
    fn test_the_explained_share_reads_both_sums_alike() {
        let periods = vec![
            period(0, 0.01, &[("AAA", 0.012)]),
            period(1, -0.01, &[("AAA", -0.007)]),
            period(2, 0.02, &[("AAA", 0.018)]),
            period(3, -0.02, &[("AAA", -0.025)]),
        ];
        let industries = BTreeMap::from([(symbol("AAA"), Industry::Energy)]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        assert!(
            (model.explained() - 0.966_257_668_711_656_4).abs() < 1e-12,
            "{}",
            model.explained()
        );
    }

    /// An industry factor's variance reads the periods it was measured in, not zeros where no member traded.
    #[test]
    fn test_a_factor_variance_reads_only_the_periods_it_was_measured_in() {
        let (periods, industries) = panel(250);
        let full = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        let sparse: Vec<Period> = periods
            .into_iter()
            .enumerate()
            .map(|(index, mut period)| {
                if index % 2 == 0 {
                    period.returns.remove(&symbol("AAA"));
                    period.returns.remove(&symbol("BBB"));
                }
                period
            })
            .collect();
        let sparse = CovarianceModel::fit(&sparse, placed(&industries), at(1_000)).unwrap();
        let energy = factor_index(Industry::Energy);
        let ratio = sparse.factors[energy][energy] / full.factors[energy][energy];
        assert!((0.8..1.25).contains(&ratio), "{ratio}");
    }

    /// Two names at the market plus and minus one offset: the industry factor nets to zero, so the residuals must keep
    /// the offset, about twice 0.01 squared over three for the long-short pair.
    #[test]
    fn test_an_offsetting_pair_keeps_its_long_short_variance() {
        let periods: Vec<Period> = (0..250_u64)
            .map(|index| {
                let market = 0.01 * wobble(1, index);
                let offset = 0.01 * wobble(2, index);
                period(
                    index as i64,
                    market,
                    &[("AAA", market + offset), ("BBB", market - offset)],
                )
            })
            .collect();
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Energy),
        ]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
        let covariance = model.priced(&[symbol("AAA"), symbol("BBB")]).unwrap();
        let long_short =
            covariance.entry(0, 0) + covariance.entry(1, 1) - 2 * covariance.entry(0, 1);
        assert!(
            (50_000_000..90_000_000).contains(&long_short),
            "{long_short}"
        );
    }

    /// Two names at 1.00001 and 1 times a market of -1%, 0 and 1%, whose independently rounded entries had a negative
    /// determinant.
    #[test]
    fn test_rounding_keeps_a_priced_covariance_positive_semidefinite() {
        let periods = vec![
            period(0, -0.01, &[("AAA", -0.010_000_1), ("BBB", -0.01)]),
            period(1, 0.0, &[("AAA", 0.0), ("BBB", 0.0)]),
            period(2, 0.01, &[("AAA", 0.010_000_1), ("BBB", 0.01)]),
        ];
        let industries = BTreeMap::from([
            (symbol("AAA"), Industry::Energy),
            (symbol("BBB"), Industry::Finance),
        ]);
        let model = CovarianceModel::fit(&periods, placed(&industries), at(100)).unwrap();
        let covariance = model.priced(&[symbol("AAA"), symbol("BBB")]).unwrap();
        let determinant = i128::from(covariance.entry(0, 0)) * i128::from(covariance.entry(1, 1))
            - i128::from(covariance.entry(0, 1)) * i128::from(covariance.entry(1, 0));
        assert!(determinant >= 0, "{determinant} {covariance:?}");
    }

    /// The factors carry the panel's co-movement beyond every rotation's, so the null is cleared; a panel of pure
    /// noise does not clear it.
    #[test]
    fn test_the_null_is_cleared_by_co_movement_and_not_by_noise() {
        let (periods, industries) = panel(250);
        let reading = NullReading::read(&periods, placed(&industries), at(1_000)).unwrap();
        assert_eq!(reading.rotated().len(), 249);
        assert!(
            matches!(reading.clears(), Clearance::Cleared { margin, error } if margin > 3.0 * error),
            "{:?}",
            reading.clears()
        );
        assert!(reading.explained().millionths() > 500_000, "{reading:?}");
        let reading = NullReading::read(&noise(250), placed(&industries), at(1_000)).unwrap();
        assert!(reading.explained().millionths() < 100_000, "{reading:?}");
        assert!(
            matches!(reading.clears(), Clearance::Uncleared { .. }),
            "{:?}",
            reading.clears()
        );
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

    /// A stored covariance is read back through `Covariance::new`, so a short, unsorted or asymmetric one is refused.
    #[test]
    fn test_a_stored_covariance_proves_its_shape_when_read() {
        let stored = serde_json::to_string(
            &Covariance::new(vec![symbol("AAA"), symbol("BBB")], vec![4, 1, 1, 9]).unwrap(),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Covariance>(&stored)
                .unwrap()
                .entry(1, 1),
            9
        );
        for refused in [
            r#"{"symbols":["AAA"],"entries":[]}"#,
            r#"{"symbols":["BBB","AAA"],"entries":[4,1,1,9]}"#,
            r#"{"symbols":["AAA","BBB"],"entries":[4,1,2,9]}"#,
        ] {
            assert!(
                serde_json::from_str::<Covariance>(refused).is_err(),
                "{refused}"
            );
        }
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
                .map(DollarVariance::units),
            Ok(1_000_000_000_000)
        );
        let book = BTreeMap::from([(symbol("BBB"), hundred)]);
        assert_eq!(
            covariance
                .added_variance(&book, &symbol("AAA"), hundred)
                .map(DollarVariance::units),
            Ok(2_000_000_000_000)
        );
        assert_eq!(
            covariance
                .added_variance(&book, &symbol("AAA"), -hundred)
                .map(DollarVariance::units),
            Ok(0)
        );
    }

    /// A name outside the covariance, added or held, is refused rather than read as uncorrelated.
    #[test]
    fn test_a_name_outside_the_covariance_has_no_added_variance() {
        let covariance = Covariance::new(vec![symbol("AAA")], vec![100_000_000]).unwrap();
        assert_eq!(
            covariance.added_variance(&BTreeMap::new(), &symbol("ZZZ"), 100_000_000),
            Err(CovarianceAbsence::Unpriced {
                symbol: symbol("ZZZ")
            })
        );
        let book = BTreeMap::from([(symbol("ZZZ"), 100_000_000)]);
        assert_eq!(
            covariance.added_variance(&book, &symbol("AAA"), 100_000_000),
            Err(CovarianceAbsence::Unpriced {
                symbol: symbol("ZZZ")
            })
        );
    }

    /// $2 billion of a name with a 1% standard deviation adds 4e26 units, which fits though its unscaled product does
    /// not.
    #[test]
    fn test_an_added_variance_that_fits_is_exact() {
        let covariance = Covariance::new(vec![symbol("AAA")], vec![100_000_000]).unwrap();
        assert_eq!(
            covariance
                .added_variance(&BTreeMap::new(), &symbol("AAA"), 2_000_000_000_000_000)
                .map(DollarVariance::units),
            Ok(400_000_000_000_000_000_000_000_000)
        );
    }

    /// Two estimates of plus and minus one, each with sampling variance one, spread two about their mean, so half
    /// of it is signal.
    #[test]
    fn test_shrinkage_reads_the_spread_over_the_sample_count() {
        assert_eq!(shrink(&[(1.0, 1.0), (-1.0, 1.0)]), vec![0.5, -0.5]);
        assert_eq!(shrink(&[(3.0, 1.0)]), vec![3.0]);
    }

    /// The determinant of a square integer matrix by fraction-free elimination, exact while its minors fit in `i128`.
    fn determinant(mut matrix: Vec<Vec<i128>>) -> i128 {
        let size = matrix.len();
        let (mut sign, mut previous) = (1, 1);
        for pivot in 0..size {
            let Some(swap) = (pivot..size).find(|row| matrix[*row][pivot] != 0) else {
                return 0;
            };
            if swap != pivot {
                matrix.swap(swap, pivot);
                sign = -sign;
            }
            for row in pivot + 1..size {
                for column in pivot + 1..size {
                    matrix[row][column] = (matrix[row][column] * matrix[pivot][pivot]
                        - matrix[row][pivot] * matrix[pivot][column])
                        / previous;
                }
            }
            previous = matrix[pivot][pivot];
        }
        sign * matrix[size - 1][size - 1]
    }

    #[test]
    fn test_a_determinant_is_exact() {
        assert_eq!(
            [
                determinant(vec![vec![4, 2], vec![2, 1]]),
                determinant(vec![vec![0, 1], vec![1, 0]]),
                determinant(vec![vec![2, 0, 1], vec![1, 3, 2], vec![1, 1, 2]]),
            ],
            [0, -1, 6]
        );
    }

    proptest! {
        /// Whatever jumps break a utility pair's series, the healthy names stay measured, every name the fit measures
        /// is explained at least -1 of its variance, and every name it refuses for its share was explained less.
        #[test]
        fn property_every_measured_name_is_explained_at_least_the_least(
            jumps in proptest::collection::vec((0_usize..120, -0.9_f64..3.0, 0_usize..2), 0..4),
        ) {
            let (mut periods, mut industries) = panel(120);
            industries.insert(symbol("EEE"), Industry::Utilities);
            industries.insert(symbol("FFF"), Industry::Utilities);
            for (index, period) in periods.iter_mut().enumerate() {
                let step = u64::try_from(index).unwrap();
                let market = period.market.get();
                for (position, raw) in ["EEE", "FFF"].iter().enumerate() {
                    let jump: f64 = jumps
                        .iter()
                        .filter(|(at, _, name)| *at == index && *name == position)
                        .map(|(_, size, _)| size)
                        .sum();
                    insert(period, raw, market + 0.004 * wobble(20 + position as u64, step) + jump);
                }
            }
            let model = CovarianceModel::fit(&periods, placed(&industries), at(1_000)).unwrap();
            // The healthy names are always measured, and every name is either measured or refused.
            let measured: Vec<&str> = model.loadings.keys().map(Symbol::as_str).collect();
            prop_assert!(["AAA", "BBB", "CCC", "DDD"].iter().all(|raw| measured.contains(raw)), "{measured:?}");
            let mut seen: Vec<&str> = measured.clone();
            seen.extend(model.unmeasured.keys().map(Symbol::as_str));
            seen.sort_unstable();
            prop_assert_eq!(seen, ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF"]);
            for loading in model.loadings.values() {
                prop_assert!(loading.explained >= -1.0, "{}", loading.explained);
            }
            for cause in model.unmeasured.values() {
                match cause {
                    Unmeasured::Unexplained { explained } => {
                        prop_assert!(explained.millionths() <= -1_000_000, "{explained}");
                    }
                    Unmeasured::TooFewObservations { .. }
                    | Unmeasured::FlatMarket { .. }
                    | Unmeasured::NoIndustry => {}
                }
            }
        }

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
            let model = CovarianceModel::fit(&rows, placed(&industries), at(1_000)).unwrap();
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

        /// Every principal minor of a priced covariance is nonnegative, so it is positive semidefinite, on names nearly
        /// collinear with the market.
        #[test]
        fn property_a_priced_covariance_is_positive_semidefinite(
            periods in 3_u64..40,
            names in prop::collection::vec((0.5..1.5_f64, 0.0..0.000_001_f64, 0_usize..3), 2..5),
        ) {
            let raws = ["AAA", "BBB", "CCC", "DDD"];
            let rows: Vec<Period> = (0..periods)
                .map(|index| {
                    let market = 0.01 * wobble(1, index);
                    let returns: Vec<(&str, f64)> = names
                        .iter()
                        .enumerate()
                        .map(|(position, (beta, noise, _))| {
                            (raws[position], beta * market + noise * wobble(position as u64 + 2, index))
                        })
                        .collect();
                    period(index as i64, market, &returns)
                })
                .collect();
            let industries: BTreeMap<Symbol, Industry> = names
                .iter()
                .enumerate()
                .map(|(position, (_, _, industry))| {
                    (symbol(raws[position]), [Industry::Energy, Industry::Finance, Industry::Other][*industry])
                })
                .collect();
            let model = CovarianceModel::fit(&rows, placed(&industries), at(1_000)).unwrap();
            let symbols: Vec<Symbol> = industries.keys().cloned().collect();
            let covariance = model.priced(&symbols).unwrap();
            for subset in 1_usize..1 << symbols.len() {
                let chosen: Vec<usize> = (0..symbols.len()).filter(|index| subset >> index & 1 == 1).collect();
                let minor = chosen
                    .iter()
                    .map(|row| chosen.iter().map(|column| i128::from(covariance.entry(*row, *column))).collect())
                    .collect();
                prop_assert!(determinant(minor) >= 0, "{subset} {covariance:?}");
            }
        }

        /// Doubling every return quadruples every entry, up to each entry's rounding and the variances' fixed margin.
        #[test]
        fn property_a_priced_covariance_scales_with_the_square_of_the_returns(periods in 5_i64..60) {
            let (rows, industries) = panel(periods);
            let doubled: Vec<Period> = rows
                .iter()
                .map(|period| {
                    Period::new(
                        period.known_at,
                        simple(2.0 * period.market.get()),
                        period
                            .returns
                            .iter()
                            .map(|(symbol, value)| (symbol.clone(), simple(2.0 * value.get())))
                            .collect(),
                    )
                })
                .collect();
            let symbols = [symbol("AAA"), symbol("BBB"), symbol("CCC"), symbol("DDD")];
            let price = |rows: &[Period]| {
                CovarianceModel::fit(rows, placed(&industries), at(1_000))
                    .unwrap()
                    .priced(&symbols)
                    .unwrap()
            };
            let (single, double) = (price(&rows), price(&doubled));
            for row in 0..4 {
                for column in 0..4 {
                    let margin = match row == column {
                        true => 3,
                        false => 0,
                    };
                    let difference = (double.entry(row, column) - margin)
                        - 4 * (single.entry(row, column) - margin);
                    prop_assert!(difference.abs() <= 2, "{row} {column} {difference}");
                }
            }
        }

        /// A rotation keeps the market and each name's returns, and moves every name by a nonzero cyclic offset, every
        /// offset once over the shifts.
        #[test]
        fn property_a_rotation_keeps_each_series_and_moves_it_out_of_step(periods in 3_i64..30) {
            let (rows, _) = panel(periods);
            let count = rows.len();
            let series = |rows: &[Period], raw: &str| -> Vec<Option<f64>> {
                rows.iter()
                    .map(|period| period.returns.get(&symbol(raw)).map(|value| value.get()))
                    .collect()
            };
            for raw in ["AAA", "BBB", "CCC", "DDD"] {
                let original = series(&rows, raw);
                let mut offsets = Vec::new();
                for shift in 0..count - 1 {
                    let rotated = rotate(&rows, shift);
                    let markets: Vec<f64> = rotated.iter().map(|period| period.market.get()).collect();
                    let expected: Vec<f64> = rows.iter().map(|period| period.market.get()).collect();
                    prop_assert_eq!(markets, expected);
                    let moved = series(&rotated, raw);
                    let found: Vec<usize> = (0..count)
                        .filter(|offset| (0..count).all(|index| moved[(index + offset) % count] == original[index]))
                        .collect();
                    prop_assert_eq!(found.len(), 1);
                    prop_assert!(found[0] != 0);
                    offsets.push(found[0]);
                }
                offsets.sort_unstable();
                prop_assert_eq!(offsets, (1..count).collect::<Vec<_>>());
            }
        }
    }
}
