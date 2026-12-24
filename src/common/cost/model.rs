//! What a fill is expected to cost per share and how well, per name or spread bin, under a fee regime; the error is
//! the floor a net edge must clear. Code before the lineage cannot read a version it writes, so a rollback is a revert,
//! the playbook re-pinned exactly at a version written before it, and every version above that one moved or deleted.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use super::fees::{ChargeRefusal, FeeRegime, Liquidity};
use super::impact::Impact;
use super::refit::CostedFill;
use super::{PerShare, PerShareRefusal};
use crate::common::book::Side;
use crate::common::journal::RunId;
use crate::common::laboratory::haircut::{DegreesOfFreedom, Haircut};
use crate::common::learning::registry::{Digest, ModelName};
use crate::common::market::quote_bars::Spread;
use crate::common::market::{Price, Symbol};
use crate::common::monoid::Monoid;
use crate::common::time::SessionDate;

/// The fewest fills that measure an error; a point takes one.
const MINIMUM_ERROR_FILLS: u64 = 2;

/// The fewest fills either side of a spread-bin split holds, since each side's error becomes its floor and the split
/// chosen is the one whose sides read the smallest errors.
const MINIMUM_SPLIT_FILLS: u64 = 4;

/// The most bins a spread-keyed model holds, the most a `SpreadBin` can number.
const MAXIMUM_SPREAD_BINS: u16 = u16::MAX;

/// One-sided 1-sigma Student-t quantiles `t_{degrees_of_freedom, Phi(1)}` in millionths for `1..=30`, rounded up so
/// small-sample floors never flatter; converges to `1_000_000` (one standard error) as degrees of freedom grow.
const STUDENT_T_MILLIONTHS: [u128; 30] = [
    1_837_338, 1_321_278, 1_196_882, 1_141_627, 1_110_507, 1_090_570, 1_076_714, 1_066_529,
    1_058_728, 1_052_563, 1_047_568, 1_043_439, 1_039_970, 1_037_013, 1_034_463, 1_032_242,
    1_030_290, 1_028_561, 1_027_018, 1_025_633, 1_024_384, 1_023_250, 1_022_217, 1_021_272,
    1_020_404, 1_019_605, 1_018_865, 1_018_179, 1_017_542, 1_016_947,
];

/// Ceiling-rounded 1-sigma Student-t factor in millionths for `degrees_of_freedom >= 1`, monotone non-increasing.
fn student_t_millionths(degrees_of_freedom: u64) -> u128 {
    match usize::try_from(degrees_of_freedom).ok().and_then(|count| {
        count
            .checked_sub(1)
            .and_then(|index| STUDENT_T_MILLIONTHS.get(index).copied())
    }) {
        Some(factor) => factor,
        None => {
            let count = u128::from(degrees_of_freedom);
            let squared = count.saturating_mul(count);
            let cubed = squared.saturating_mul(count);
            1_000_000
                + 500_000_u128.div_ceil(count)
                + 250_000_u128.div_ceil(squared)
                + 125_000_u128.div_ceil(cubed)
        }
    }
}

/// A measured execution cost per share folded from fills: their count and, in millionths, their sum and sum of
/// squares, so estimates from any grouping of fills combine exactly. Each fill counts once whatever its size, so the
/// point is a mean per print, since weighting by shares would count one print's shares as independent draws.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CostEstimate {
    /// Saturates rather than wraps, and a count that would wrap marks the sums overflowed.
    fills: u64,
    sums: Sums,
}

/// The sums a cost estimate holds, or their loss to overflow, which no further fill undoes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sums {
    Exact { sum: i128, sum_of_squares: u128 },
    Overflowed,
}

/// Why an estimate has no point or error yet, with the fills it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "refusal", rename_all = "snake_case")]
pub enum EstimateRefusal {
    #[error(
        "{fills} fill(s) cannot measure a cost: a point takes one and an error {MINIMUM_ERROR_FILLS}"
    )]
    TooFewFills { fills: u64 },
    /// Identical fills read an error of zero, which would admit any edge above the point as a floor of nothing.
    #[error("the {fills} fills are identical, which measures no error")]
    IdenticalFills { fills: u64 },
    #[error("the cost of {fills} fills is not representable per share")]
    Unrepresentable { fills: u64 },
    #[error("the sums of {fills} fills overflowed")]
    Overflowed { fills: u64 },
}

impl EstimateRefusal {
    /// The fills the refused estimate holds.
    pub fn fills(self) -> u64 {
        match self {
            Self::TooFewFills { fills }
            | Self::IdenticalFills { fills }
            | Self::Unrepresentable { fills }
            | Self::Overflowed { fills } => fills,
        }
    }
}

impl CostEstimate {
    /// One fill's execution cost per share.
    pub fn of(cost: PerShare) -> Self {
        let millionths = cost.millionths();
        Self {
            fills: 1,
            sums: Sums::Exact {
                sum: i128::from(millionths),
                sum_of_squares: u128::from(millionths.unsigned_abs()).pow(2),
            },
        }
    }

    pub fn fills(self) -> u64 {
        self.fills
    }

    fn exact(self) -> Result<(i128, u128), EstimateRefusal> {
        match self.sums {
            Sums::Exact {
                sum,
                sum_of_squares,
            } => Ok((sum, sum_of_squares)),
            Sums::Overflowed => Err(EstimateRefusal::Overflowed { fills: self.fills }),
        }
    }

    /// The mean cost, rounded up so rounding never flatters.
    pub fn point(self) -> Result<PerShare, EstimateRefusal> {
        let (sum, _) = self.exact()?;
        let fills = i128::from(self.fills);
        match fills {
            0 => Err(EstimateRefusal::TooFewFills { fills: self.fills }),
            _ => i64::try_from(-(-sum).div_euclid(fills))
                .ok()
                .and_then(|mean| PerShare::from_millionths(mean).ok())
                .ok_or(EstimateRefusal::Unrepresentable { fills: self.fills }),
        }
    }

    /// The Student-t scaled standard error of the mean, `t_{n-1, Phi(1)} * sqrt((n * squares - sum^2) / (n^2 * (n - 1)))`,
    /// computed in integers and rounded up, refused below `MINIMUM_ERROR_FILLS` and refused at exactly zero, since
    /// identical fills measure no error and a floor of nothing would admit any edge above the point.
    pub fn error(self) -> Result<PerShare, EstimateRefusal> {
        let unrepresentable = EstimateRefusal::Unrepresentable { fills: self.fills };
        let error = self
            .standard_error()?
            .checked_mul(student_t_millionths(self.fills - 1))
            .ok_or(unrepresentable)?
            .div_ceil(1_000_000);
        i64::try_from(error)
            .ok()
            .and_then(|error| PerShare::from_millionths(error).ok())
            .ok_or(unrepresentable)
    }

    /// The unscaled standard error of the mean in millionths, rounded up, refused as `error` refuses.
    fn standard_error(self) -> Result<u128, EstimateRefusal> {
        let (sum, sum_of_squares) = self.exact()?;
        if self.fills < MINIMUM_ERROR_FILLS {
            return Err(EstimateRefusal::TooFewFills { fills: self.fills });
        }
        let fills = u128::from(self.fills);
        let unrepresentable = EstimateRefusal::Unrepresentable { fills: self.fills };
        let spread = fills
            .checked_mul(sum_of_squares)
            .and_then(|scaled| scaled.checked_sub(sum.unsigned_abs().checked_pow(2)?))
            .ok_or(unrepresentable)?;
        // The error rounds up, so only identical fills read zero.
        if spread == 0 {
            return Err(EstimateRefusal::IdenticalFills { fills: self.fills });
        }
        // Successive ceilings equal the ceiling of the whole quotient, and the root of a ceiling rounds up the same.
        let variance = spread.div_ceil(fills).div_ceil(fills).div_ceil(fills - 1);
        let root = variance.isqrt();
        Ok(root + u128::from(root * root < variance))
    }
}

/// Overflow absorbs, so the laws hold through it: the count and squares only grow, and a sum of fills built by `of`
/// cannot overflow an `i128` before the count overflows a `u64`, so whether a combination overflows is independent
/// of its grouping.
impl Monoid for CostEstimate {
    fn empty() -> Self {
        Self {
            fills: 0,
            sums: Sums::Exact {
                sum: 0,
                sum_of_squares: 0,
            },
        }
    }

    fn combine(self, other: Self) -> Self {
        let sums = match (self.sums, other.sums) {
            (
                Sums::Exact {
                    sum,
                    sum_of_squares,
                },
                Sums::Exact {
                    sum: other_sum,
                    sum_of_squares: other_sum_of_squares,
                },
            ) => self
                .fills
                .checked_add(other.fills)
                .and(sum.checked_add(other_sum))
                .zip(sum_of_squares.checked_add(other_sum_of_squares))
                .map_or(Sums::Overflowed, |(sum, sum_of_squares)| Sums::Exact {
                    sum,
                    sum_of_squares,
                }),
            (Sums::Overflowed, Sums::Exact { .. } | Sums::Overflowed)
            | (Sums::Exact { .. }, Sums::Overflowed) => Sums::Overflowed,
        };
        Self {
            fills: self.fills.saturating_add(other.fills),
            sums,
        }
    }
}

/// One of a spread-keyed model's bins, numbered from 1 (narrowest) to its bin count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SpreadBin(u16);

impl SpreadBin {
    pub fn number(self) -> u16 {
        self.0
    }

    /// The bin at `index` from the narrowest; the bin count bounds it within `MAXIMUM_SPREAD_BINS`.
    fn at(index: usize) -> Self {
        Self(u16::try_from(index + 1).expect("a model holds at most MAXIMUM_SPREAD_BINS bins"))
    }

    fn index(self) -> usize {
        usize::from(self.0 - 1)
    }
}

/// Cost estimates keyed by the quoted spread in ticks, the unit a per-share cost is compared in: one or more bins,
/// each after the first opened by a spread strictly wider than the one before; a spread at a bound falls in the wider
/// bin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpreadBins {
    lower_bounds: Vec<Spread>,
    /// One more than the bounds.
    estimates: Vec<CostEstimate>,
}

/// Bins refused, with what made them so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SpreadBinsRefusal {
    /// A bound at or below the one before it, which would leave the bin between them unreachable.
    #[error("bin {} opens at {} ticks, not above the {} ticks before it", .bin.number(), .lower.ticks(), .previous.ticks())]
    NotAscending {
        bin: SpreadBin,
        previous: Spread,
        lower: Spread,
    },
    #[error("{bounds} bound(s) need {} estimates, not {estimates}", .bounds + 1)]
    Count { bounds: usize, estimates: usize },
    #[error("{bins} bins is more than {MAXIMUM_SPREAD_BINS}")]
    TooMany { bins: usize },
}

impl SpreadBins {
    pub fn new(
        lower_bounds: Vec<Spread>,
        estimates: Vec<CostEstimate>,
    ) -> Result<Self, SpreadBinsRefusal> {
        if estimates.len() != lower_bounds.len() + 1 {
            return Err(SpreadBinsRefusal::Count {
                bounds: lower_bounds.len(),
                estimates: estimates.len(),
            });
        }
        if estimates.len() > usize::from(MAXIMUM_SPREAD_BINS) {
            return Err(SpreadBinsRefusal::TooMany {
                bins: estimates.len(),
            });
        }
        for (index, pair) in lower_bounds.windows(2).enumerate() {
            if pair[1] <= pair[0] {
                return Err(SpreadBinsRefusal::NotAscending {
                    // The second bound of the pair at `index` opens bin `index + 3`.
                    bin: SpreadBin::at(index + 2),
                    previous: pair[0],
                    lower: pair[1],
                });
            }
        }
        Ok(Self {
            lower_bounds,
            estimates,
        })
    }

    /// How many bins the model holds, one to `MAXIMUM_SPREAD_BINS`.
    pub fn bins(&self) -> usize {
        self.estimates.len()
    }

    pub fn bin(&self, spread: Spread) -> SpreadBin {
        SpreadBin::at(self.lower_bounds.partition_point(|bound| *bound <= spread))
    }

    pub fn estimate(&self, spread: Spread) -> CostEstimate {
        self.estimates[self.bin(spread).index()]
    }

    /// Each bin, its lower bound (none for the narrowest) and its estimate, narrowest first.
    pub fn estimates(&self) -> impl Iterator<Item = (SpreadBin, Option<Spread>, CostEstimate)> {
        self.estimates.iter().enumerate().map(|(index, estimate)| {
            let lower = index.checked_sub(1).map(|bound| self.lower_bounds[bound]);
            (SpreadBin::at(index), lower, *estimate)
        })
    }

    /// Folds `cost` into the bin `spread` lands in.
    pub(crate) fn absorb(&mut self, spread: Spread, cost: CostEstimate) {
        let index = self.bin(spread).index();
        self.estimates[index] = self.estimates[index].combine(cost);
    }
}

/// Why bins were not fit: a bin that cannot be priced, with the refusal of its estimate, which counts its fills.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("spread bin {} is unmeasured: {refusal}", .bin.number())]
pub struct BinFitRefusal {
    pub bin: SpreadBin,
    pub refusal: EstimateRefusal,
}

impl SpreadBins {
    /// Bins cut recursively between distinct realized spreads wherever both halves hold `MINIMUM_SPLIT_FILLS`, measure
    /// an error and separate their points past the haircut `split_by_error` sets, stopping when no split clears it;
    /// refused unless the whole sample measures an error.
    pub fn fit(realized: &[(Spread, PerShare)]) -> Result<Self, BinFitRefusal> {
        let mut grouped: BTreeMap<Spread, CostEstimate> = BTreeMap::new();
        for (spread, cost) in realized {
            let entry = grouped.entry(*spread).or_insert_with(CostEstimate::empty);
            *entry = entry.combine(CostEstimate::of(*cost));
        }
        let groups: Vec<(Spread, CostEstimate)> = grouped.into_iter().collect();
        let total = groups
            .iter()
            .fold(CostEstimate::empty(), |accumulator, (_, estimate)| {
                accumulator.combine(*estimate)
            });
        total.error().map_err(|refusal| BinFitRefusal {
            bin: SpreadBin::at(0),
            refusal,
        })?;
        let mut lower_bounds = Vec::new();
        let mut estimates = Vec::new();
        split_by_error(
            &groups,
            total,
            &mut lower_bounds,
            &mut estimates,
            0,
            usize::from(MAXIMUM_SPREAD_BINS),
        );
        Ok(Self::new(lower_bounds, estimates)
            .expect("recursive splits over distinct ascending spreads produce ascending bins"))
    }
}

/// Whether `left_difference / left_error > right_difference / right_error` for positive denominators, without overflow.
fn greater_separation(
    left_difference: u128,
    left_error: u128,
    right_difference: u128,
    right_error: u128,
) -> bool {
    match (
        left_difference.checked_mul(right_error),
        right_difference.checked_mul(left_error),
    ) {
        (Some(left), Some(right)) => left > right,
        (None, Some(_)) | (Some(_), None) | (None, None) => {
            let left_whole = left_difference / left_error;
            let right_whole = right_difference / right_error;
            left_whole > right_whole
        }
    }
}

/// The normal's 5% two-sided point in millionths of a standard error, below every Bonferroni bar on Student's t.
const LEAST_BAR: u128 = 1_959_963;

/// Whether `difference` passes `haircut`'s bar rounded up to whole millionths of `combined_error`, a nonzero error.
fn clears_rounded_up(
    haircut: Haircut,
    difference: u128,
    combined_error: u128,
    degrees: DegreesOfFreedom,
) -> bool {
    // The most whole millionths of the error the difference strictly exceeds, which the rounded-up bar must not pass.
    let exceeded = difference.saturating_mul(1_000_000).saturating_sub(1) / combined_error;
    haircut.clears(exceeded as f64 / 1_000_000.0, degrees)
}

/// Splits `groups` at the distinct spread whose halves, each holding `MINIMUM_SPLIT_FILLS`, separate furthest past the
/// standard error of their difference, recursing on each side until no split clears the bar or `limit` bins would be
/// passed, counting one for each of the `pending` sides to its right. A split clears at the Bonferroni bar over every
/// distinct spread it could cut at its level, against Student's t at the smaller side's fills less one.
fn split_by_error(
    groups: &[(Spread, CostEstimate)],
    whole: CostEstimate,
    lower_bounds: &mut Vec<Spread>,
    estimates: &mut Vec<CostEstimate>,
    pending: usize,
    limit: usize,
) {
    // Every side still pending on the right holds at least one bin, so the limit counts them.
    if groups.len() < 2 || estimates.len() + pending + 1 >= limit {
        estimates.push(whole);
        return;
    }
    let mut prefixes = Vec::with_capacity(groups.len());
    let mut running = CostEstimate::empty();
    for (_, estimate) in groups {
        running = running.combine(*estimate);
        prefixes.push(running);
    }
    let mut suffixes = vec![CostEstimate::empty(); groups.len()];
    let mut running = CostEstimate::empty();
    for index in (0..groups.len()).rev() {
        running = groups[index].1.combine(running);
        suffixes[index] = running;
    }
    let candidates = u32::try_from(groups.len() - 1).unwrap_or(u32::MAX);
    let haircut =
        Haircut::new(NonZeroU32::new(candidates).expect("two groups leave one candidate split"));
    let mut best: Option<(usize, u128, u128, CostEstimate, CostEstimate)> = None;
    for split in 1..groups.len() {
        let left = prefixes[split - 1];
        let right = suffixes[split];
        if left.fills() < MINIMUM_SPLIT_FILLS || right.fills() < MINIMUM_SPLIT_FILLS {
            continue;
        }
        let (Ok(left_point), Ok(left_error), Ok(right_point), Ok(right_error)) = (
            left.point(),
            left.standard_error(),
            right.point(),
            right.standard_error(),
        ) else {
            continue;
        };
        let difference =
            i128::from(left_point.millionths()).abs_diff(i128::from(right_point.millionths()));
        // The standard error of a difference of independent means, rounded up; each error is below 2^64.
        let variance = left_error * left_error + right_error * right_error;
        let root = variance.isqrt();
        let combined_error = root + u128::from(root * root < variance);
        let freedom = left.fills().min(right.fills()) - 1;
        // No bar lies below the normal's 5% two-sided point, so a split short of it needs no tail.
        if difference.saturating_mul(1_000_000) <= combined_error.saturating_mul(LEAST_BAR) {
            continue;
        }
        let degrees = DegreesOfFreedom::new(freedom as f64)
            .expect("a side of at least four fills leaves three degrees of freedom");
        if !clears_rounded_up(haircut, difference, combined_error, degrees) {
            continue;
        }
        let better = match best {
            None => true,
            Some((_, best_difference, best_error, _, _)) => {
                greater_separation(difference, combined_error, best_difference, best_error)
            }
        };
        if better {
            best = Some((split, difference, combined_error, left, right));
        }
    }
    match best {
        Some((split, _, _, left, right)) => {
            split_by_error(
                &groups[..split],
                left,
                lower_bounds,
                estimates,
                pending + 1,
                limit,
            );
            lower_bounds.push(groups[split].0);
            split_by_error(
                &groups[split..],
                right,
                lower_bounds,
                estimates,
                pending,
                limit,
            );
        }
        None => estimates.push(whole),
    }
}

/// One spread-bin cost model under `fees` per fold, each fit on every other fold's rows and none of its own.
pub fn held_out<F: Ord + Clone>(
    rows: &[(F, Spread, PerShare)],
    fees: FeeRegime,
) -> Result<BTreeMap<F, CostModel>, BinFitRefusal> {
    let folds: BTreeSet<&F> = rows.iter().map(|(fold, _, _)| fold).collect();
    folds
        .into_iter()
        .map(|held| {
            let others: Vec<(Spread, PerShare)> = rows
                .iter()
                .filter(|(fold, _, _)| fold != held)
                .map(|(_, spread, cost)| (*spread, *cost))
                .collect();
            let bins = SpreadBins::fit(&others)?;
            let basis = CostBasis::BySpreadBin(Box::new(bins));
            Ok((held.clone(), CostModel::new(basis, fees)))
        })
        .collect()
}

/// What a cost estimate is keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CostBasis {
    /// Measured per name; a name outside the map is unpriced rather than given another name's cost.
    ByName(BTreeMap<Symbol, CostEstimate>),
    BySpreadBin(Box<SpreadBins>),
}

/// Why a candidate could not be priced.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PricingRefusal {
    #[error("{symbol} has no measured cost")]
    Unpriced { symbol: Symbol },
    #[error("the cost is unmeasured: {0}")]
    Unmeasured(#[from] EstimateRefusal),
    #[error("the fees could not be charged: {0}")]
    Uncharged(#[from] ChargeRefusal),
    #[error("the cost with its fees is out of range: {0}")]
    OutOfRange(#[from] PerShareRefusal),
}

/// The expected cost of a fill per share, its execution estimate plus its fees, and the floor its error sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PricedCost {
    point: PerShare,
    floor: PerShare,
}

/// Why a candidate was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AdmissionRefusal {
    /// Its edge net of cost does not clear the cost's error, with both.
    #[error("a net edge of {net} is inside the floor of {floor}")]
    InsideFloor { net: PerShare, floor: PerShare },
    #[error("the net edge is out of range: {0}")]
    OutOfRange(#[from] PerShareRefusal),
}

impl PricedCost {
    #[cfg(test)]
    pub(crate) fn of(point: PerShare, floor: PerShare) -> Self {
        Self { point, floor }
    }

    pub fn point(self) -> PerShare {
        self.point
    }

    /// The cost's error: a net edge at or below it cannot be told from a mispriced cost. Fees add none, since their
    /// schedule is known.
    pub fn floor(self) -> PerShare {
        self.floor
    }

    /// The edge per share net of the cost, admitted only when it lies strictly above the floor.
    pub fn admit(self, gross_edge: PerShare) -> Result<PerShare, AdmissionRefusal> {
        let net = gross_edge.minus(self.point)?;
        match net > self.floor {
            true => Ok(net),
            false => Err(AdmissionRefusal::InsideFloor {
                net,
                floor: self.floor,
            }),
        }
    }
}

/// The cost of a fill under `fees`, its execution estimate read from `basis`, and the impact a leg is charged at its
/// size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostModel {
    basis: CostBasis,
    fees: FeeRegime,
    impact: Impact,
}

impl CostModel {
    /// A model with impact unfitted, as every model is until live fills read a coefficient.
    pub fn new(basis: CostBasis, fees: FeeRegime) -> Self {
        Self {
            basis,
            fees,
            impact: Impact::default(),
        }
    }

    pub fn fees(&self) -> FeeRegime {
        self.fees
    }

    pub fn impact(&self) -> Impact {
        self.impact
    }

    /// This model charging `impact`, as a refit journaled it; the stored bytes carry no impact.
    pub fn with_impact(self, impact: Impact) -> Self {
        Self { impact, ..self }
    }

    /// This model with each of `fills` folded into the estimate its name or spread bin keys, the bins' bounds kept,
    /// so a refit is the prior's sums plus the fills' and refitting in batches equals refitting at once.
    pub fn refit(&self, fills: &[CostedFill]) -> Self {
        let mut basis = self.basis.clone();
        for fill in fills {
            let cost = CostEstimate::of(fill.cost());
            match &mut basis {
                CostBasis::ByName(estimates) => {
                    let estimate = estimates
                        .entry(fill.symbol().clone())
                        .or_insert_with(CostEstimate::empty);
                    *estimate = estimate.combine(cost);
                }
                CostBasis::BySpreadBin(bins) => bins.absorb(fill.spread(), cost),
            }
        }
        Self {
            basis,
            fees: self.fees,
            impact: self.impact,
        }
    }

    /// Each estimate the model holds, keyed as it is priced, with its fills and its point and error or why it has none.
    pub fn estimates(&self) -> Vec<KeyedEstimate> {
        match &self.basis {
            CostBasis::ByName(estimates) => estimates
                .iter()
                .map(|(symbol, estimate)| {
                    KeyedEstimate::read(
                        EstimateKey::Name {
                            symbol: symbol.clone(),
                        },
                        *estimate,
                    )
                })
                .collect(),
            CostBasis::BySpreadBin(bins) => bins
                .estimates()
                .map(|(bin, lower, estimate)| {
                    let lower_ticks = lower.map(Spread::ticks);
                    KeyedEstimate::read(EstimateKey::Bin { bin, lower_ticks }, estimate)
                })
                .collect(),
        }
    }

    /// A share of `symbol` filled on `side` at `price`, taking or resting per `liquidity`, while the book quotes
    /// `spread`.
    pub fn price(
        &self,
        symbol: &Symbol,
        spread: Spread,
        price: Price,
        side: Side,
        liquidity: Liquidity,
    ) -> Result<PricedCost, PricingRefusal> {
        let estimate = match &self.basis {
            CostBasis::ByName(estimates) => {
                estimates
                    .get(symbol)
                    .copied()
                    .ok_or_else(|| PricingRefusal::Unpriced {
                        symbol: symbol.clone(),
                    })?
            }
            CostBasis::BySpreadBin(bins) => bins.estimate(spread),
        };
        Ok(PricedCost {
            point: estimate
                .point()?
                .plus(self.fees.per_share(liquidity, side, price)?)?,
            floor: estimate.error()?,
        })
    }
}

/// What an estimate is keyed by in its model: a name, or a spread bin and the spread in ticks that opens it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "key", rename_all = "snake_case")]
pub enum EstimateKey {
    Name {
        symbol: Symbol,
    },
    Bin {
        bin: SpreadBin,
        /// `None` for the narrowest bin, which no spread opens.
        lower_ticks: Option<u64>,
    },
}

/// What an estimate measures from its fills: its point and the error that is its floor, or why it measures none,
/// whose refusal counts the fills.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "read", rename_all = "snake_case")]
pub enum EstimateRead {
    Measured {
        fills: u64,
        point: PerShare,
        error: PerShare,
    },
    /// No error, which a point without one cannot be read against.
    Unmeasured { refusal: EstimateRefusal },
}

/// One estimate of a model as journaled: its key and what it measures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyedEstimate {
    #[serde(flatten)]
    key: EstimateKey,
    #[serde(flatten)]
    read: EstimateRead,
}

impl KeyedEstimate {
    fn read(key: EstimateKey, estimate: CostEstimate) -> Self {
        let read = match estimate
            .point()
            .and_then(|point| Ok((point, estimate.error()?)))
        {
            Ok((point, error)) => EstimateRead::Measured {
                fills: estimate.fills(),
                point,
                error,
            },
            Err(refusal) => EstimateRead::Unmeasured { refusal },
        };
        Self { key, read }
    }

    pub fn key(&self) -> &EstimateKey {
        &self.key
    }

    pub fn fills(&self) -> u64 {
        match self.read {
            EstimateRead::Measured { fills, .. } => fills,
            EstimateRead::Unmeasured { refusal } => refusal.fills(),
        }
    }

    pub fn measured(&self) -> EstimateRead {
        self.read
    }
}

/// Where stored cost models sit, one directory per name and version, as models do.
pub const COSTS_ROOT: &str = "costs";
pub const COST_FILE: &str = "cost.json";
pub const COST_ROOT_FILE: &str = "root.json";

/// One version of one cost model, named by a model's rules, stored under `costs/<name>/<version>/`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostKey {
    name: ModelName,
    version: NonZeroU32,
}

impl CostKey {
    pub fn new(name: ModelName, version: NonZeroU32) -> Self {
        Self { name, version }
    }

    pub fn directory(&self) -> String {
        format!("{COSTS_ROOT}/{}/{}", self.name, self.version)
    }

    pub fn name(&self) -> &ModelName {
        &self.name
    }

    pub fn version(&self) -> NonZeroU32 {
        self.version
    }

    /// The same model's next version, `None` past the last.
    pub fn next(&self) -> Option<Self> {
        Some(Self {
            name: self.name.clone(),
            version: self.version.checked_add(1)?,
        })
    }
}

/// A cost model version and the digest of its stored bytes, as a playbook holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "CostPinFields", into = "CostPinFields")]
pub struct CostPin {
    key: CostKey,
    digest: Digest,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CostPinFields {
    name: ModelName,
    version: NonZeroU32,
    sha256: Digest,
}

impl From<CostPinFields> for CostPin {
    fn from(fields: CostPinFields) -> Self {
        Self {
            key: CostKey::new(fields.name, fields.version),
            digest: fields.sha256,
        }
    }
}

impl From<CostPin> for CostPinFields {
    fn from(pin: CostPin) -> Self {
        Self {
            name: pin.key.name,
            version: pin.key.version,
            sha256: pin.digest,
        }
    }
}

impl CostPin {
    /// The pin a playbook or a refit states: `digest` is what the bytes under `key` must hash to, unchecked until opened.
    pub fn new(key: CostKey, digest: Digest) -> Self {
        Self { key, digest }
    }

    /// The pin of stored `bytes` under `key`, whatever they hold; `CostModel::open` reads them.
    pub fn of(key: CostKey, bytes: &[u8]) -> Self {
        Self {
            key,
            digest: Digest::of(bytes),
        }
    }

    pub fn key(&self) -> &CostKey {
        &self.key
    }

    pub fn digest(&self) -> &Digest {
        &self.digest
    }
}

/// Why a pinned cost model would not open, with the digests or cause that stopped it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CostOpenRefusal {
    #[error("the cost model's digest is {}, and the pin holds {}", .actual.as_str(), .pinned.as_str())]
    Digest { pinned: Digest, actual: Digest },
    #[error("the cost model is unreadable: {cause}")]
    Unreadable { cause: String },
}

/// An estimate as stored: its exact sums as decimal text, since a tagged record cannot buffer a 128-bit integer.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "sums", rename_all = "snake_case", deny_unknown_fields)]
enum EstimateFields {
    Exact {
        fills: u64,
        sum: String,
        sum_of_squares: String,
    },
    Overflowed {
        fills: u64,
    },
}

impl From<CostEstimate> for EstimateFields {
    fn from(estimate: CostEstimate) -> Self {
        match estimate.sums {
            Sums::Exact {
                sum,
                sum_of_squares,
            } => Self::Exact {
                fills: estimate.fills,
                sum: sum.to_string(),
                sum_of_squares: sum_of_squares.to_string(),
            },
            Sums::Overflowed => Self::Overflowed {
                fills: estimate.fills,
            },
        }
    }
}

impl TryFrom<EstimateFields> for CostEstimate {
    type Error = String;

    fn try_from(fields: EstimateFields) -> Result<Self, Self::Error> {
        match fields {
            EstimateFields::Exact {
                fills,
                sum,
                sum_of_squares,
            } => Ok(Self {
                fills,
                sums: Sums::Exact {
                    sum: sum
                        .parse()
                        .map_err(|error| format!("sum {sum:?}: {error}"))?,
                    sum_of_squares: sum_of_squares
                        .parse()
                        .map_err(|error| format!("sum of squares {sum_of_squares:?}: {error}"))?,
                },
            }),
            EstimateFields::Overflowed { fills } => Ok(Self {
                fills,
                sums: Sums::Overflowed,
            }),
        }
    }
}

/// A cost model's basis as stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::enum_variant_names,
    reason = "the variants are the stored tags, one of them shipped"
)]
enum BasisFields {
    ByName(BTreeMap<Symbol, EstimateFields>),
    BySpreadBin {
        lower_bounds: Vec<u64>,
        estimates: Vec<EstimateFields>,
    },
    /// Ten deciles whose tied bounds left bins between them unreachable; read, converted and never written.
    BySpreadDecile {
        lower_bounds: [u64; 9],
        estimates: Box<[EstimateFields; 10]>,
    },
}

/// What a refit stored with the version it wrote: the version it folded into, the session it ran in, and the runs
/// whose fills it folded by the session whose journal holds each, which no later refit folds again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Folding {
    pub prior: CostPin,
    pub session: SessionDate,
    pub runs: BTreeMap<SessionDate, BTreeSet<RunId>>,
}

impl Folding {
    /// Every run folded, whichever session it ran in.
    pub fn folded(&self) -> impl Iterator<Item = RunId> + '_ {
        self.runs.values().flatten().copied()
    }

    /// The sessions whose journals the folding names: the one it was written in and each folded run's.
    pub fn sessions(&self) -> BTreeSet<SessionDate> {
        std::iter::once(self.session)
            .chain(self.runs.keys().copied())
            .collect()
    }
}

/// What a refit stored before refits named their prior and each run's session: the session it ran in and the runs it
/// folded, which no later refit folds again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnlinkedFolding {
    pub session: SessionDate,
    pub runs: BTreeSet<RunId>,
}

/// Where a stored version came from: an operator's upload names no prior, a refit names its folding, and an unlinked
/// refit folded runs but names no prior, so it roots a lineage and never joins one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    Uploaded,
    Refitted(Folding),
    Unlinked(UnlinkedFolding),
}

/// A stored folding, told apart by its fields: only a linked one names a prior.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum FoldingFields {
    Linked(Folding),
    Unlinked(UnlinkedFolding),
}

/// A cost model as stored: its basis, the fee regime it prices under, and the folding of the refit that wrote it,
/// absent from a version an operator uploaded.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CostModelFields {
    basis: BasisFields,
    fees: FeeRegime,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    folding: Option<FoldingFields>,
}

/// A stored cost model's fields with only its folding decoded.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(dead_code, reason = "the basis and fees are present but never read")]
struct OriginFields {
    basis: serde::de::IgnoredAny,
    fees: serde::de::IgnoredAny,
    #[serde(default)]
    folding: Option<FoldingFields>,
}

impl From<Option<FoldingFields>> for Origin {
    fn from(folding: Option<FoldingFields>) -> Self {
        match folding {
            Some(FoldingFields::Linked(folding)) => Self::Refitted(folding),
            Some(FoldingFields::Unlinked(folding)) => Self::Unlinked(folding),
            None => Self::Uploaded,
        }
    }
}

impl CostModel {
    /// The bytes a cost model is stored as, exact sums included, so a refit from later fills combines with them.
    pub fn encode(&self) -> Vec<u8> {
        self.encode_with(None)
    }

    /// The bytes of a refit stored with its `folding`.
    pub fn encode_folding(&self, folding: &Folding) -> Vec<u8> {
        self.encode_with(Some(FoldingFields::Linked(folding.clone())))
    }

    /// The bytes a refit stored with its `folding` before refits named their prior, as #1472's writer wrote them.
    #[cfg(test)]
    pub(crate) fn encode_unlinked(&self, folding: &UnlinkedFolding) -> Vec<u8> {
        self.encode_with(Some(FoldingFields::Unlinked(folding.clone())))
    }

    fn encode_with(&self, folding: Option<FoldingFields>) -> Vec<u8> {
        let basis = match &self.basis {
            CostBasis::ByName(estimates) => BasisFields::ByName(
                estimates
                    .iter()
                    .map(|(symbol, estimate)| (symbol.clone(), EstimateFields::from(*estimate)))
                    .collect(),
            ),
            CostBasis::BySpreadBin(bins) => BasisFields::BySpreadBin {
                lower_bounds: bins
                    .lower_bounds
                    .iter()
                    .map(|bound| bound.ticks())
                    .collect(),
                estimates: bins
                    .estimates
                    .iter()
                    .map(|estimate| EstimateFields::from(*estimate))
                    .collect(),
            },
        };
        serde_json::to_vec_pretty(&CostModelFields {
            basis,
            fees: self.fees,
            folding,
        })
        .expect("a cost model serializes to JSON")
    }

    /// The pin of these bytes under `key`.
    pub fn pin(&self, key: CostKey) -> CostPin {
        CostPin {
            key,
            digest: Digest::of(&self.encode()),
        }
    }

    /// Opens the stored `bytes`, refused unless they are the bytes `pin` names and decode whole.
    pub fn open(pin: &CostPin, bytes: &[u8]) -> Result<Self, CostOpenRefusal> {
        let actual = Digest::of(bytes);
        if actual != pin.digest {
            return Err(CostOpenRefusal::Digest {
                pinned: pin.digest.clone(),
                actual,
            });
        }
        Self::read(bytes).map(|(model, _)| model)
    }

    /// Where a stored version came from, refused unless its fields are a cost model's and its folding decodes; its
    /// basis and fees are not decoded, so an older version still names what it folded.
    pub fn origin(bytes: &[u8]) -> Result<Origin, CostOpenRefusal> {
        serde_json::from_slice::<OriginFields>(bytes)
            .map(|fields| Origin::from(fields.folding))
            .map_err(|error| CostOpenRefusal::Unreadable {
                cause: error.to_string(),
            })
    }

    /// The model stored as `bytes` and where it came from, refused unless they decode whole; the digest is the caller's.
    pub fn read(bytes: &[u8]) -> Result<(Self, Origin), CostOpenRefusal> {
        let unreadable = |cause: String| CostOpenRefusal::Unreadable { cause };
        let fields: CostModelFields =
            serde_json::from_slice(bytes).map_err(|error| unreadable(error.to_string()))?;
        let basis = match fields.basis {
            BasisFields::ByName(estimates) => CostBasis::ByName(
                estimates
                    .into_iter()
                    .map(|(symbol, estimate)| Ok((symbol, CostEstimate::try_from(estimate)?)))
                    .collect::<Result<_, String>>()
                    .map_err(unreadable)?,
            ),
            BasisFields::BySpreadBin {
                lower_bounds,
                estimates,
            } => {
                let estimates = estimates
                    .into_iter()
                    .map(CostEstimate::try_from)
                    .collect::<Result<_, String>>()
                    .map_err(unreadable)?;
                let lower_bounds = lower_bounds.into_iter().map(Spread::from_ticks).collect();
                CostBasis::BySpreadBin(Box::new(
                    SpreadBins::new(lower_bounds, estimates)
                        .map_err(|refusal| unreadable(refusal.to_string()))?,
                ))
            }
            BasisFields::BySpreadDecile {
                lower_bounds,
                estimates,
            } => {
                let estimates: Vec<CostEstimate> = estimates
                    .into_iter()
                    .map(CostEstimate::try_from)
                    .collect::<Result<_, String>>()
                    .map_err(unreadable)?;
                // A spread at a run of tied bounds fell in the widest decile they open, so only the last is kept.
                let kept: Vec<usize> = (0..lower_bounds.len())
                    .filter(|index| lower_bounds.get(index + 1) != Some(&lower_bounds[*index]))
                    .collect();
                let bounds = kept
                    .iter()
                    .map(|index| Spread::from_ticks(lower_bounds[*index]));
                let kept_estimates = std::iter::once(estimates[0])
                    .chain(kept.iter().map(|index| estimates[index + 1]));
                CostBasis::BySpreadBin(Box::new(
                    SpreadBins::new(bounds.collect(), kept_estimates.collect())
                        .map_err(|refusal| unreadable(refusal.to_string()))?,
                ))
            }
        };
        Ok((Self::new(basis, fields.fees), Origin::from(fields.folding)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use proptest::prelude::*;

    use crate::common::cost::fees::{PassThroughSchedule, RegulatoryFees};
    use crate::common::market::{Dollars, PRICE_SCALE};
    use crate::common::monoid::{concatenate, laws};

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    /// Thirteen fills either side of `point` by five times `error`, whose mean is `point` and whose standard error
    /// is exactly `error`.
    fn estimate(point: i64, error: i64) -> CostEstimate {
        let pair = CostEstimate::of(per_share(point - 5 * error))
            .combine(CostEstimate::of(per_share(point + 5 * error)));
        concatenate(std::iter::repeat_n(pair, 13))
    }

    fn exact(fills: u64, sum: i128, sum_of_squares: u128) -> CostEstimate {
        CostEstimate {
            fills,
            sums: Sums::Exact {
                sum,
                sum_of_squares,
            },
        }
    }

    fn fills(costs: &[i64]) -> CostEstimate {
        concatenate(costs.iter().map(|cost| CostEstimate::of(per_share(*cost))))
    }

    fn spread(ticks: u64) -> Spread {
        Spread::from_ticks(ticks)
    }

    /// Bounds at 1 to 9 cents, each bin's point its number in cents and its error a tenth of that.
    fn bins() -> SpreadBins {
        SpreadBins::new(
            (1..=9).map(|cents| spread(10_000 * cents)).collect(),
            (1..=10)
                .map(|number| estimate(10_000 * number, 1_000 * number))
                .collect(),
        )
        .unwrap()
    }

    fn free() -> FeeRegime {
        FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), per_share(0)).unwrap(),
        }
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn price() -> Price {
        Price::from_ticks(50 * PRICE_SCALE).unwrap()
    }

    #[test]
    fn test_a_spread_at_a_bound_falls_in_the_wider_bin() {
        let bins = bins();
        let numbers = [0, 9_999, 10_000, 10_001, 89_999, 90_000, u64::MAX]
            .map(|ticks| bins.bin(spread(ticks)).number());
        assert_eq!(numbers, [1, 1, 2, 2, 9, 10, 10]);
        assert_eq!(bins.estimate(spread(25_000)), estimate(30_000, 3_000));
    }

    #[test]
    fn test_bounds_not_ascending_or_miscounted_are_refused_naming_the_bin_they_open() {
        let mut bounds: Vec<Spread> = (0..9).map(|index| spread(index * 10)).collect();
        bounds[4] = spread(5);
        assert_eq!(
            SpreadBins::new(bounds, vec![estimate(0, 0); 10]),
            Err(SpreadBinsRefusal::NotAscending {
                bin: SpreadBin(6),
                previous: spread(30),
                lower: spread(5),
            })
        );
        // A tied bound would leave the bin it opens unreachable.
        assert_eq!(
            SpreadBins::new(vec![spread(7), spread(7)], vec![estimate(0, 0); 3]),
            Err(SpreadBinsRefusal::NotAscending {
                bin: SpreadBin(3),
                previous: spread(7),
                lower: spread(7),
            })
        );
        assert_eq!(
            SpreadBins::new(vec![spread(7)], vec![estimate(0, 0); 3]),
            Err(SpreadBinsRefusal::Count {
                bounds: 1,
                estimates: 3
            })
        );
        assert_eq!(
            SpreadBins::new((1..=10).map(spread).collect(), vec![estimate(0, 0); 11])
                .map(|bins| bins.bins()),
            Ok(11)
        );
        assert_eq!(
            SpreadBins::new(
                (1..=65_534).map(spread).collect(),
                vec![estimate(0, 0); 65_535]
            )
            .map(|bins| bins.bins()),
            Ok(65_535)
        );
        assert_eq!(
            SpreadBins::new(
                (1..=65_535).map(spread).collect(),
                vec![estimate(0, 0); 65_536]
            ),
            Err(SpreadBinsRefusal::TooMany { bins: 65_536 })
        );
        assert_eq!(
            SpreadBins::new(Vec::new(), vec![estimate(0, 0)]).map(|bins| bins.bins()),
            Ok(1)
        );
    }

    #[test]
    fn test_an_estimate_needs_a_fill_for_its_point_and_two_for_its_error() {
        let empty = CostEstimate::empty();
        assert_eq!(
            empty.point(),
            Err(EstimateRefusal::TooFewFills { fills: 0 })
        );
        assert_eq!(
            empty.error(),
            Err(EstimateRefusal::TooFewFills { fills: 0 })
        );
        let single = fills(&[4_000]);
        assert_eq!(single.point(), Ok(per_share(4_000)));
        assert_eq!(
            single.error(),
            Err(EstimateRefusal::TooFewFills { fills: 1 })
        );
        assert_eq!(
            fills(&[4_000; 2]).error(),
            Err(EstimateRefusal::IdenticalFills { fills: 2 })
        );
        // Two distinct fills measure a Student-t scaled standard error (1,000 * 1.837338 = 1,838).
        assert_eq!(fills(&[3_000, 5_000]).error(), Ok(per_share(1_838)));
        // 26 fills (df = 25) scale 500 by 1.020404 -> 511.
        assert_eq!(estimate(4_000, 500).point(), Ok(per_share(4_000)));
        assert_eq!(estimate(4_000, 500).error(), Ok(per_share(511)));
    }

    #[test]
    fn test_two_equal_fills_cannot_admit_a_positive_edge() {
        let model = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAPL"), fills(&[3_000, 3_000]))])),
            free(),
        );
        assert_eq!(
            model.price(
                &symbol("AAPL"),
                spread(10_000),
                price(),
                Side::Buy,
                Liquidity::Removing
            ),
            Err(PricingRefusal::Unmeasured(
                EstimateRefusal::IdenticalFills { fills: 2 }
            ))
        );
    }

    #[test]
    fn test_overflowing_squares_are_refused_rather_than_panicking() {
        let half = exact(10, 0, u128::MAX / 2 + 1);
        let overflowed = half.combine(half);
        assert_eq!(overflowed.fills(), 20);
        assert_eq!(
            overflowed.point(),
            Err(EstimateRefusal::Overflowed { fills: 20 })
        );
        assert_eq!(
            overflowed.error(),
            Err(EstimateRefusal::Overflowed { fills: 20 })
        );
        let absorbed = overflowed.combine(fills(&[1_000; 30]));
        assert_eq!(
            absorbed.error(),
            Err(EstimateRefusal::Overflowed { fills: 50 })
        );
        let counted = exact(u64::MAX, 0, 0).combine(fills(&[1_000]));
        assert_eq!(
            counted.point(),
            Err(EstimateRefusal::Overflowed { fills: u64::MAX })
        );
    }

    #[test]
    fn test_the_point_and_error_round_up() {
        // Variance of the mean 25,000,000 / 380 = 65,789.5 -> SE 257, scaled by t(df=19) 1.027018 -> 264.
        let measured = fills(&[1_000, 2_000, 3_000, 4_000].repeat(5));
        assert_eq!(
            (measured.fills(), measured.point(), measured.error()),
            (20, Ok(per_share(2_500)), Ok(per_share(264)))
        );
        assert_eq!(fills(&[-1, -2]).point(), Ok(per_share(-1)));
        assert_eq!(fills(&[1, 2]).point(), Ok(per_share(2)));
        assert_eq!(
            fills(&[7; 20]).error(),
            Err(EstimateRefusal::IdenticalFills { fills: 20 })
        );
    }

    #[test]
    fn test_a_spread_past_an_i128_is_refused_rather_than_wrapped() {
        // A million fills at each end of the bound.
        let wide = exact(2_000_000, 0, 2_000_000 * 10_000_000_000_000u128.pow(2));
        assert_eq!(wide.point(), Ok(PerShare::ZERO));
        assert_eq!(
            wide.error(),
            Err(EstimateRefusal::Unrepresentable { fills: 2_000_000 })
        );
    }

    #[test]
    fn test_repeating_a_batch_of_fills_lowers_the_floor() {
        let model = |estimate: CostEstimate| {
            CostModel::new(
                CostBasis::ByName(BTreeMap::from([(symbol("AAPL"), estimate)])),
                free(),
            )
            .price(
                &symbol("AAPL"),
                spread(10_000),
                price(),
                Side::Buy,
                Liquidity::Removing,
            )
        };
        let batch = fills(&[3_000, 5_000]);
        assert_eq!(
            model(CostEstimate::of(per_share(3_000))),
            Err(PricingRefusal::Unmeasured(EstimateRefusal::TooFewFills {
                fills: 1
            }))
        );
        let floors = [1, 10, 20, 40, 160].map(|copies| {
            model(concatenate(std::iter::repeat_n(batch, copies)))
                .unwrap()
                .floor()
                .millionths()
        });
        // Student-t scaled standard error shrinks strictly as copies accumulate.
        assert_eq!(floors, [1_838, 237, 164, 114, 57]);
    }

    #[test]
    fn test_a_name_outside_the_map_is_unpriced_rather_than_free() {
        let model = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAPL"), estimate(4_000, 500))])),
            free(),
        );
        let priced = model
            .price(
                &symbol("AAPL"),
                spread(10_000),
                price(),
                Side::Buy,
                Liquidity::Removing,
            )
            .unwrap();
        assert_eq!(
            (priced.point(), priced.floor()),
            (per_share(4_000), per_share(511))
        );
        assert_eq!(
            model.price(
                &symbol("MSFT"),
                spread(10_000),
                price(),
                Side::Buy,
                Liquidity::Removing
            ),
            Err(PricingRefusal::Unpriced {
                symbol: symbol("MSFT")
            })
        );
    }

    #[test]
    fn test_fees_add_to_the_point_and_never_to_the_floor() {
        let schedule =
            PassThroughSchedule::new(per_share(2_000), per_share(3_000), per_share(2_500)).unwrap();
        let regulatory =
            RegulatoryFees::new(Dollars::from_millionths(10_000_000), per_share(100)).unwrap();
        let fees = FeeRegime::PassThrough {
            regulatory,
            schedule,
        };
        let model = CostModel::new(CostBasis::BySpreadBin(Box::new(bins())), fees);
        // Bin 2's 2 cents, plus 5,000 removing or less 500 adding, plus a $50 sale's 600 levy.
        let sold = |liquidity: Liquidity| {
            model
                .price(
                    &symbol("AAPL"),
                    spread(15_000),
                    price(),
                    Side::Sell,
                    liquidity,
                )
                .unwrap()
        };
        assert_eq!(sold(Liquidity::Removing).point(), per_share(25_600));
        assert_eq!(sold(Liquidity::Adding).point(), per_share(20_100));
        assert_eq!(sold(Liquidity::Removing).floor(), per_share(2_041));
        assert_eq!(sold(Liquidity::Adding).floor(), per_share(2_041));
    }

    #[test]
    fn test_an_edge_at_the_floor_is_refused_and_one_above_admitted() {
        let priced = PricedCost {
            point: per_share(3_000),
            floor: per_share(500),
        };
        assert_eq!(
            priced.admit(per_share(3_500)),
            Err(AdmissionRefusal::InsideFloor {
                net: per_share(500),
                floor: per_share(500)
            })
        );
        assert_eq!(priced.admit(per_share(3_501)), Ok(per_share(501)));
        assert_eq!(
            priced.admit(per_share(-1_000)),
            Err(AdmissionRefusal::InsideFloor {
                net: per_share(-4_000),
                floor: per_share(500)
            })
        );
    }

    #[test]
    fn test_a_cost_or_net_edge_past_the_bound_is_refused() {
        let bound = 10_000_000_000_000;
        let model = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAPL"), estimate(bound, 0))])),
            FeeRegime::CommissionFree {
                regulatory: RegulatoryFees::new(Dollars::from_millionths(0), per_share(1)).unwrap(),
            },
        );
        assert_eq!(
            model.price(
                &symbol("AAPL"),
                spread(10_000),
                price(),
                Side::Sell,
                Liquidity::Removing
            ),
            Err(PricingRefusal::OutOfRange(PerShareRefusal {
                millionths: bound + 1
            }))
        );
        let priced = PricedCost {
            point: per_share(1),
            floor: per_share(0),
        };
        assert_eq!(
            priced.admit(per_share(-bound)),
            Err(AdmissionRefusal::OutOfRange(PerShareRefusal {
                millionths: -bound - 1
            }))
        );
    }

    /// Built from sums directly rather than through `combine`, so the law test does not lean on what it checks;
    /// counts and squares near half their range overflow when combined, so the laws are read through overflow too.
    fn any_estimate() -> impl Strategy<Value = CostEstimate> {
        let fills = prop_oneof![0u64..1_000, u64::MAX / 3..=u64::MAX / 2 + 1];
        let sum_of_squares = prop_oneof![
            0u128..1_000_000_000_000_000_000,
            u128::MAX / 3..=u128::MAX / 2 + 1,
        ];
        prop_oneof![
            (
                fills.clone(),
                -1_000_000_000i128..1_000_000_000,
                sum_of_squares
            )
                .prop_map(|(fills, sum, sum_of_squares)| exact(
                    fills,
                    sum,
                    sum_of_squares
                )),
            fills.prop_map(|fills| CostEstimate {
                fills,
                sums: Sums::Overflowed,
            }),
        ]
    }

    proptest! {
        #[test]
        fn property_a_cost_estimate_is_a_commutative_monoid(
            first in any_estimate(),
            second in any_estimate(),
            third in any_estimate(),
        ) {
            laws::check(first, second, third)?;
        }

        /// The point lies within the fills, and the error lies between the standard error and the standard error scaled
        /// by the one-degree-of-freedom quantile, the widest a Student-t factor reaches, rounded up.
        #[test]
        fn test_the_estimate_agrees_with_the_textbook_formulas(
            costs in prop::collection::vec(-10_000_000i64..10_000_000, 2..60),
        ) {
            let estimate = fills(&costs);
            let point = estimate.point().unwrap().millionths();
            prop_assert!(*costs.iter().min().unwrap() <= point && point <= *costs.iter().max().unwrap());
            let count = costs.len() as f64;
            let mean = costs.iter().sum::<i64>() as f64 / count;
            let variance = costs.iter().map(|cost| (*cost as f64 - mean).powi(2)).sum::<f64>() / (count - 1.0);
            if variance == 0.0 {
                prop_assert_eq!(estimate.error(), Err(EstimateRefusal::IdenticalFills { fills: costs.len() as u64 }));
                return Ok(());
            }
            let standard_error = (variance / count).sqrt();
            let widest = standard_error * 1.837_339;
            let error = estimate.error().unwrap().millionths() as f64;
            prop_assert!(
                error >= standard_error - 1e-6 && error < widest + 3.0,
                "{error} against {standard_error} to {widest}"
            );
        }

        /// Repeating a batch of fills never raises the error.
        #[test]
        fn test_more_fills_of_the_same_costs_never_raise_the_error(
            costs in prop::collection::vec(-10_000_000i64..10_000_000, 20..40),
            copies in 1usize..20,
        ) {
            let batch = fills(&costs);
            let fewer = concatenate(std::iter::repeat_n(batch, copies)).error().unwrap();
            let more = concatenate(std::iter::repeat_n(batch, copies + 1)).error().unwrap();
            prop_assert!(more <= fewer);
        }

        /// A wider spread never lands in a narrower bin, and every spread lands in one of the bins.
        #[test]
        fn test_bins_are_monotone_in_the_spread(
            bounds in prop::collection::btree_set(0u64..1_000_000, 0..10),
            narrower in 0u64..2_000_000,
            widening in 0u64..2_000_000,
        ) {
            let count = bounds.len() + 1;
            let bins = SpreadBins::new(
                bounds.into_iter().map(Spread::from_ticks).collect(),
                vec![estimate(0, 0); count],
            ).unwrap();
            let low = bins.bin(spread(narrower));
            let high = bins.bin(spread(narrower + widening));
            prop_assert!(low <= high);
            let numbers = 1..=u16::try_from(count).unwrap();
            prop_assert!(numbers.contains(&low.number()) && numbers.contains(&high.number()));
        }

        /// Raising the floor by any amount never admits a candidate it refused.
        #[test]
        fn test_a_higher_floor_admits_no_more(
            point in -100_000i64..100_000,
            floor in 0i64..100_000,
            raise in 0i64..100_000,
            edge in -1_000_000i64..1_000_000,
        ) {
            let lower = PricedCost { point: per_share(point), floor: per_share(floor) };
            let higher = PricedCost { point: per_share(point), floor: per_share(floor + raise) };
            prop_assert!(higher.admit(per_share(edge)).is_err() || lower.admit(per_share(edge)).is_ok());
        }
    }

    /// Two hundred observations at 1 to 200 ticks, each costing a hundred millionths a tick, in `fold`.
    fn realized(fold: u8) -> Vec<(u8, Spread, PerShare)> {
        (1..=200)
            .map(|ticks| (fold, spread(ticks), per_share(100 * ticks as i64)))
            .collect()
    }

    #[test]
    fn test_spread_bins_split_by_measured_error_without_fixed_minimum_or_tenths_cap() {
        // Uniform costs across 100 distinct spreads never separate past error, so they stay one bin.
        let flat: Vec<(Spread, PerShare)> = (1..=100)
            .map(|ticks| {
                (
                    spread(ticks),
                    per_share(if ticks % 2 == 0 { 1_000 } else { 2_000 }),
                )
            })
            .collect();
        let flat_bins = SpreadBins::fit(&flat).unwrap();
        assert_eq!(
            (flat_bins.bins(), flat_bins.estimate(spread(1)).fills()),
            (1, 100)
        );

        // Two well-separated regimes with only four fills each split cleanly below the old 20-fill setting.
        let small = vec![
            (spread(1), per_share(1_000)),
            (spread(1), per_share(1_100)),
            (spread(2), per_share(1_000)),
            (spread(2), per_share(1_100)),
            (spread(3), per_share(5_000)),
            (spread(3), per_share(5_100)),
            (spread(4), per_share(5_000)),
            (spread(4), per_share(5_100)),
        ];
        let small_bins = SpreadBins::fit(&small).unwrap();
        assert_eq!(small_bins.bins(), 2);
        let lowers: Vec<Option<u64>> = small_bins
            .estimates()
            .map(|(_, lower, _)| lower.map(Spread::ticks))
            .collect();
        assert_eq!(lowers, [None, Some(3)]);

        // Twelve well-separated spread regimes produce twelve bins, past the old ten-bin cap.
        let mut twelve = Vec::new();
        for tier in 1..=12_u64 {
            let base = tier as i64 * 10_000;
            for offset in [0, 10, 0, 10] {
                twelve.push((spread(tier * 100), per_share(base + offset)));
            }
        }
        let twelve_bins = SpreadBins::fit(&twelve).unwrap();
        assert_eq!(twelve_bins.bins(), 12);

        // Fewer than two fills cannot measure an error and refuse.
        assert_eq!(
            SpreadBins::fit(&small[..1]),
            Err(BinFitRefusal {
                bin: SpreadBin(1),
                refusal: EstimateRefusal::TooFewFills { fills: 1 },
            })
        );
    }

    /// Eight regimes in two far-apart halves, each separated past any bar, fill a limit of four bins and no more,
    /// though the right half's splits are still pending when the left reaches the limit.
    #[test]
    fn test_separated_regimes_past_the_limit_fill_it_exactly() {
        let groups: Vec<(Spread, CostEstimate)> = (1..=8_u64)
            .map(|tier| {
                let estimate = concatenate([0, 10, 0, 10].map(|offset| {
                    let gap = if tier > 4 { 1_000_000 } else { 0 };
                    CostEstimate::of(per_share(tier as i64 * 10_000 + gap + offset))
                }));
                (spread(tier), estimate)
            })
            .collect();
        let whole = concatenate(groups.iter().map(|(_, estimate)| *estimate));
        let (mut lower_bounds, mut estimates) = (Vec::new(), Vec::new());
        split_by_error(&groups, whole, &mut lower_bounds, &mut estimates, 0, 4);
        assert_eq!((lower_bounds.len(), estimates.len()), (3, 4));
    }

    /// Two spreads of 50 fills each, alternating 10,000 either side of costs 4,300 apart, separate by 4,300 over an error
    /// of 2,021, about 2.13 standard errors: past the single split's bar of 2.01 at 49 degrees of freedom, short of two splits' 2.31.
    #[test]
    fn test_two_spreads_are_held_to_the_bar_of_their_one_candidate_split() {
        let side = |center: i64| {
            concatenate((0..50).map(|index| {
                CostEstimate::of(per_share(
                    center + if index % 2 == 0 { 10_000 } else { -10_000 },
                ))
            }))
        };
        let groups = vec![(spread(1), side(100_000)), (spread(2), side(104_300))];
        let whole = concatenate(groups.iter().map(|(_, estimate)| *estimate));
        let (mut lower_bounds, mut estimates) = (Vec::new(), Vec::new());
        split_by_error(&groups, whole, &mut lower_bounds, &mut estimates, 0, 64);
        assert_eq!((lower_bounds, estimates.len()), (vec![spread(2)], 2));
    }

    proptest! {
        /// Clearing by the tail refuses every difference at or below the bar rounded up to whole millionths of the
        /// error, as comparing against that bar in integers does; differences are drawn within a few units of it.
        #[test]
        fn test_a_split_clears_only_past_its_bar_rounded_up(
            tests in 1u32..10_000,
            freedom in 3u64..100_000,
            combined_error in 1u128..10_000_000_000,
            offset in -3i64..=3,
        ) {
            let haircut = Haircut::new(NonZeroU32::new(tests).unwrap());
            let degrees = DegreesOfFreedom::new(freedom as f64).unwrap();
            let bar = (haircut.required_standard_errors(degrees) * 1_000_000.0).ceil() as u128;
            let at_bar = (combined_error * bar).div_ceil(1_000_000);
            let difference = at_bar.saturating_add_signed(i128::from(offset)).max(1);
            prop_assert_eq!(
                clears_rounded_up(haircut, difference, combined_error, degrees),
                difference * 1_000_000 > combined_error * bar,
            );
        }
    }

    /// The least bar a split is first held to lies at or below the haircut of a single split at any degrees of freedom.
    #[test]
    fn test_the_least_bar_lies_below_every_haircut() {
        let single = Haircut::new(NonZeroU32::new(1).unwrap());
        let widest = DegreesOfFreedom::new(1e12).unwrap();
        assert!(LEAST_BAR as f64 <= single.required_standard_errors(widest) * 1_000_000.0);
        assert_eq!(LEAST_BAR, 1_959_963);
    }

    /// A uniform draw in (0, 1) mixed by splitmix64 from `seed` and `index`, so a fixture carries noise without a
    /// generator.
    fn uniform(seed: u64, index: u64) -> f64 {
        let mut mixed = (seed << 32 | index).wrapping_add(0x9E37_79B9_7F4A_7C15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        ((mixed >> 11) as f64 + 0.5) / (1_u64 << 53) as f64
    }

    /// 64 fills drawn from one cost, 5,000 millionths with a deviation of 1,500, spread over 8 distinct spreads, so any
    /// split is chance and few of 100 such samples split.
    #[test]
    fn test_a_one_cost_sample_stays_one_bin_across_many_candidate_splits() {
        let split = (0..100_u64)
            .filter(|seed| {
                let sample: Vec<(Spread, PerShare)> = (0..64_u64)
                    .map(|fill| {
                        let (first, second) =
                            (uniform(*seed, 2 * fill), uniform(*seed, 2 * fill + 1));
                        let normal = (-2.0 * first.ln()).sqrt()
                            * (2.0 * std::f64::consts::PI * second).cos();
                        let cost = (5_000.0 + 1_500.0 * normal).round() as i64;
                        (spread(fill % 8 + 1), per_share(cost))
                    })
                    .collect();
                SpreadBins::fit(&sample).unwrap().bins() > 1
            })
            .count();
        assert_eq!(split, 1);
    }

    /// Each bin's lower bound in ticks, fills, point and error in millionths, narrowest first.
    fn floors(bins: &SpreadBins) -> Vec<(Option<u64>, u64, i64, i64)> {
        bins.estimates()
            .map(|(_, lower, estimate)| {
                (
                    lower.map(Spread::ticks),
                    estimate.fills(),
                    estimate.point().unwrap().millionths(),
                    estimate.error().unwrap().millionths(),
                )
            })
            .collect()
    }

    /// Two close fills at one spread measure a tiny error that separates from anything, so a side that thin would be
    /// carved out with that error as its floor while the rest of the sample disperses a hundred times wider.
    #[test]
    fn test_two_close_fills_cannot_carve_out_a_bin_with_a_near_zero_floor() {
        let dispersed: Vec<(Spread, PerShare)> = [
            (1, 1_000),
            (1, 1_010),
            (2, 3_000),
            (2, 1_000),
            (3, 1_000),
            (3, 3_000),
            (4, 3_000),
            (4, 1_000),
            (5, 1_000),
            (5, 3_000),
        ]
        .into_iter()
        .map(|(ticks, cost)| (spread(ticks), per_share(cost)))
        .collect();
        // Mean 18,010 / 10 = 1,801; variance of the mean 95,840,900 / 900 -> SE 327, scaled by t(df=9) 1.058728 -> 347.
        assert_eq!(
            floors(&SpreadBins::fit(&dispersed).unwrap()),
            [(None, 10, 1_801, 347)]
        );
    }

    /// Sides of fewer than four fills that separate far past their errors still cannot split, so the behaviour at the
    /// minimum is decided rather than left to whichever side measures the smaller error.
    #[test]
    fn test_fewer_than_four_fills_a_side_stay_one_bin_however_far_apart() {
        let separated: Vec<(Spread, PerShare)> = [(1, 1_000), (1, 1_001), (2, 5_000), (2, 5_100)]
            .into_iter()
            .map(|(ticks, cost)| (spread(ticks), per_share(cost)))
            .collect();
        // Two fills a side are too few to split, so the floor is the whole sample's: mean 12,101 / 4 -> 3,026,
        // variance of the mean 65,613,803 / 48 -> SE 1,170, scaled by t(df=3) 1.196882 -> 1,401.
        assert_eq!(
            floors(&SpreadBins::fit(&separated).unwrap()),
            [(None, 4, 3_026, 1_401)]
        );
        let three: Vec<(Spread, PerShare)> = [
            (1, 1_000),
            (1, 1_001),
            (1, 1_000),
            (2, 5_000),
            (2, 5_100),
            (2, 5_000),
        ]
        .into_iter()
        .map(|(ticks, cost)| (spread(ticks), per_share(cost)))
        .collect();
        // Three a side: mean 18,101 / 6 -> 3,017, one bin as above.
        assert_eq!(
            floors(&SpreadBins::fit(&three).unwrap()),
            [(None, 6, 3_017, 1_002)]
        );
    }

    /// Issue #1469's shape: whole-cent spreads where most fills share one, split only where costs separate past error.
    #[test]
    fn test_tied_spreads_fit_fewer_wider_bins() {
        let clustered: Vec<(Spread, PerShare)> = (0..200)
            .map(|index| (spread(5), per_share(100 * index)))
            .collect();
        let one = SpreadBins::fit(&clustered).unwrap();
        assert_eq!((one.bins(), one.estimate(spread(5)).fills()), (1, 200));
        // 150 at one cent, 30 at two and 20 at three, each tier's cost cleanly separated past error.
        let cents: Vec<(Spread, PerShare)> = (0..200_i64)
            .map(|index| {
                let ticks = match index {
                    0..150 => 10_000,
                    150..180 => 20_000,
                    _ => 30_000,
                };
                (spread(ticks), per_share(ticks as i64 / 10 + index))
            })
            .collect();
        let bins = SpreadBins::fit(&cents).unwrap();
        let counts: Vec<u64> = bins
            .estimates()
            .map(|(_, _, estimate)| estimate.fills())
            .collect();
        assert_eq!(counts, [150, 30, 20]);
        let lowers: Vec<Option<u64>> = bins
            .estimates()
            .map(|(_, lower, _)| lower.map(Spread::ticks))
            .collect();
        assert_eq!(lowers, [None, Some(20_000), Some(30_000)]);
    }

    #[test]
    fn test_all_identical_costs_measure_no_error_while_one_constant_spread_joins_a_measurable_bin()
    {
        let mixed: Vec<(Spread, PerShare)> = (1..=200)
            .map(|ticks| {
                let cost = match (ticks <= 20, ticks % 2) {
                    (true, _) => 1_000,
                    (false, 0) => 5_000,
                    (false, _) => 6_000,
                };
                (spread(ticks), per_share(cost))
            })
            .collect();
        // A run of identical costs cannot stand alone as a bin, so it stays joined to neighbors that measure an error.
        // The identical run takes the first alternating fill to measure an error, and the rest never separate.
        assert_eq!(
            floors(&SpreadBins::fit(&mixed).unwrap()),
            [(None, 21, 1_239, 246), (Some(22), 179, 5_498, 39)]
        );

        let tied: Vec<(Spread, PerShare)> = (0..40).map(|_| (spread(5), per_share(700))).collect();
        assert_eq!(
            SpreadBins::fit(&tied),
            Err(BinFitRefusal {
                bin: SpreadBin(1),
                refusal: EstimateRefusal::IdenticalFills { fills: 40 },
            })
        );
    }

    proptest! {
        /// Every realized row lands in exactly one bin, every bin measures an error with at least two fills and holds four
        /// wherever the fit split, and the bin counts sum to the input; a fit refuses only all-identical costs.
        #[test]
        fn property_a_fit_partitions_the_rows_into_non_empty_bins(
            rows in prop::collection::vec((0u64..6, -50_000i64..50_000), 2..400),
            width in prop_oneof![Just(1u64), Just(10_000), Just(1_000_000)],
        ) {
            let rows: Vec<(Spread, PerShare)> = rows
                .into_iter()
                .map(|(ticks, cost)| (spread(ticks * width), per_share(cost)))
                .collect();
            let bins = match SpreadBins::fit(&rows) {
                Ok(bins) => bins,
                Err(BinFitRefusal { refusal: EstimateRefusal::IdenticalFills { .. }, .. }) => {
                    return Err(TestCaseError::reject("all costs identical"));
                }
                Err(refusal) => return Err(TestCaseError::fail(refusal.to_string())),
            };
            prop_assert!(bins.bins() >= 1);
            let mut landed = vec![0u64; bins.bins()];
            for (spread, _) in &rows {
                let number = usize::from(bins.bin(*spread).number());
                prop_assert!((1..=bins.bins()).contains(&number));
                landed[number - 1] += 1;
            }
            let held: Vec<u64> = bins.estimates().map(|(_, _, estimate)| estimate.fills()).collect();
            prop_assert_eq!(&landed, &held);
            prop_assert_eq!(held.iter().sum::<u64>(), rows.len() as u64);
            prop_assert!(bins.estimates().all(|(_, _, estimate)| estimate.fills() >= 2 && estimate.error().is_ok()));
            prop_assert!(held.len() == 1 || held.iter().all(|fills| *fills >= 4), "{:?}", held);
        }
    }

    #[test]
    fn test_the_student_t_factor_falls_from_its_table_into_its_tail() {
        assert!(
            STUDENT_T_MILLIONTHS
                .windows(2)
                .all(|pair| pair[0] >= pair[1])
        );
        // 1 + 1 / 2v + 1 / 4v^2 + 1 / 8v^3 past the table, each term rounded up: at 31, 16,130 + 261 + 5.
        assert_eq!(
            [1, 30, 31, 100].map(student_t_millionths),
            [1_837_338, 1_016_947, 1_016_396, 1_005_026]
        );
        assert!(student_t_millionths(31) <= 1_016_947);
    }

    #[test]
    fn test_a_held_out_model_is_fit_on_the_other_folds_only() {
        let mut rows = realized(1);
        rows.extend(
            realized(2)
                .into_iter()
                .map(|(fold, spread, cost)| (fold, spread, per_share(cost.millionths() + 7))),
        );
        let models = held_out(&rows, free()).unwrap();
        assert_eq!(models.keys().copied().collect::<Vec<_>>(), [1, 2]);
        // Fold 1's model reads fold 2's costs, seven millionths above its own, and fold 2's reads fold 1's.
        let fitted = |fold: u8| match &models[&fold].basis {
            CostBasis::BySpreadBin(bins) => floors(bins),
            CostBasis::ByName(_) => panic!("a held-out model is keyed by spread bin"),
        };
        // Costs a hundred millionths a tick apart separate into 36 bins at the haircut, the first nine fills wide; fold
        // 1's are fold 2's to the bound, fill and error, each point seven millionths higher.
        let fold_two = fitted(2);
        assert_eq!((fold_two.len(), fold_two[0]), (36, (None, 9, 500, 99)));
        assert_eq!(
            fitted(1),
            fold_two
                .iter()
                .map(|(lower, fills, point, error)| (*lower, *fills, point + 7, *error))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            held_out(&realized(1), free()),
            Err(BinFitRefusal {
                bin: SpreadBin(1),
                refusal: EstimateRefusal::TooFewFills { fills: 0 },
            })
        );
    }

    proptest! {
        #[test]
        fn property_a_held_out_model_never_reads_its_own_fold(
            rows in prop::collection::vec((0u8..4, 0u64..100_000, -50_000i64..50_000), 600..900),
            held in 0u8..4,
            planted in prop::collection::vec((0u64..100_000, -1_000_000i64..1_000_000), 900),
        ) {
            let rows: Vec<(u8, Spread, PerShare)> =
                rows.into_iter().map(|(fold, ticks, cost)| (fold, spread(ticks), per_share(cost))).collect();
            // Both the held fold's spreads and its costs are replanted, since either could leak into its model.
            let mut planted = planted.into_iter();
            let replanted: Vec<(u8, Spread, PerShare)> = rows
                .iter()
                .map(|(fold, ticks, cost)| match (*fold == held, planted.next()) {
                    (true, Some((planted_ticks, planted_cost))) => {
                        (*fold, spread(planted_ticks), per_share(planted_cost))
                    }
                    (true, None) | (false, _) => (*fold, *ticks, *cost),
                })
                .collect();
            // Replanting can leave another fold's bin of identical costs, which says nothing of the held
            // fold's model; with these sizes both fits all but always succeed.
            let (Ok(models), Ok(replanted_models)) = (held_out(&rows, free()), held_out(&replanted, free())) else {
                return Err(TestCaseError::reject("a fold other than the held one could not be fit"));
            };
            let folds: BTreeSet<u8> = rows.iter().map(|(fold, _, _)| *fold).collect();
            prop_assert_eq!(models.keys().copied().collect::<BTreeSet<_>>(), folds);
            prop_assert!(models.contains_key(&held));
            prop_assert_eq!(models.get(&held), replanted_models.get(&held));
        }
    }

    fn regimes() -> [FeeRegime; 3] {
        let regulatory =
            RegulatoryFees::new(Dollars::from_millionths(27_800_000), per_share(166)).unwrap();
        let schedule =
            PassThroughSchedule::new(per_share(2_500), per_share(3_000), per_share(2_000)).unwrap();
        [
            FeeRegime::CommissionFree { regulatory },
            FeeRegime::PassThrough {
                regulatory,
                schedule,
            },
            FeeRegime::AccessFeeCapped {
                regulatory,
                schedule,
                cap: crate::common::cost::fees::AccessFeeCap::new(per_share(1_000)).unwrap(),
            },
        ]
    }

    fn name() -> ModelName {
        ModelName::new("spread_bins").unwrap()
    }

    /// A model by name and one by spread bin, under each fee regime, open from their stored bytes as themselves.
    #[test]
    fn test_a_stored_cost_model_opens_as_itself_under_each_regime() {
        let by_name = CostBasis::ByName(BTreeMap::from([
            (Symbol::new("AAA").unwrap(), estimate(3_000, 300)),
            (
                Symbol::new("BBB").unwrap(),
                CostEstimate::of(per_share(-12)),
            ),
        ]));
        let by_bin = CostBasis::BySpreadBin(Box::new(
            SpreadBins::new(
                (0..6).map(|index| Spread::from_ticks(index * 10)).collect(),
                (0..7).map(|index| estimate(1_000 + index, 50)).collect(),
            )
            .unwrap(),
        ));
        for basis in [by_name, by_bin] {
            for fees in regimes() {
                let model = CostModel::new(basis.clone(), fees);
                let pin = model.pin(CostKey::new(name(), NonZeroU32::MIN));
                assert_eq!(CostModel::open(&pin, &model.encode()), Ok(model));
            }
        }
    }

    /// Bytes other than the pinned ones are refused naming both digests before they are read; a negative rate in the
    /// pinned bytes is refused on the way in.
    #[test]
    fn test_a_cost_model_opens_only_from_the_bytes_its_pin_names() {
        let model = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(
                Symbol::new("AAA").unwrap(),
                estimate(3_000, 300),
            )])),
            regimes()[0],
        );
        let pin = model.pin(CostKey::new(name(), NonZeroU32::MIN));
        let other = b"{}".to_vec();
        assert_eq!(
            CostModel::open(&pin, &other),
            Err(CostOpenRefusal::Digest {
                pinned: pin.digest().clone(),
                actual: Digest::of(&other),
            })
        );
        let negative = String::from_utf8(model.encode())
            .unwrap()
            .replace("\"sale_per_share\": 166", "\"sale_per_share\": -166");
        assert_ne!(negative.as_bytes(), model.encode().as_slice());
        let repinned = CostPin {
            key: CostKey::new(name(), NonZeroU32::MIN),
            digest: Digest::of(negative.as_bytes()),
        };
        assert!(matches!(
            CostModel::open(&repinned, negative.as_bytes()),
            Err(CostOpenRefusal::Unreadable { .. })
        ));
    }

    proptest! {
        /// Any estimates, overflowed ones included, read back exactly from their stored form.
        #[test]
        fn property_stored_estimates_read_back_exactly(
            costs in prop::collection::vec(-1_000_000i64..1_000_000, 0..30),
            overflowed in any::<bool>(),
        ) {
            let mut estimate = concatenate(costs.into_iter().map(|cost| CostEstimate::of(per_share(cost))));
            if overflowed {
                estimate.sums = Sums::Overflowed;
            }
            let model = CostModel::new(
                CostBasis::ByName(BTreeMap::from([(Symbol::new("AAA").unwrap(), estimate)])),
                regimes()[1],
            );
            let pin = model.pin(CostKey::new(name(), NonZeroU32::MIN));
            prop_assert_eq!(CostModel::open(&pin, &model.encode()), Ok(model));
        }
    }

    /// An estimate without an error journals the refusal with its count, and reads back as itself.
    #[test]
    fn test_an_unmeasured_estimate_journals_its_refusal_and_reads_back() {
        let keyed = KeyedEstimate::read(
            EstimateKey::Bin {
                bin: SpreadBin(2),
                lower_ticks: Some(10_000),
            },
            fills(&[4_000]),
        );
        let journaled = serde_json::to_value(&keyed).unwrap();
        assert_eq!(
            journaled,
            serde_json::json!({
                "key": "bin", "bin": 2, "lower_ticks": 10_000,
                "read": "unmeasured", "refusal": {"refusal": "too_few_fills", "fills": 1}
            })
        );
        assert_eq!(keyed.fills(), 1);
        assert_eq!(
            serde_json::from_value::<KeyedEstimate>(journaled).unwrap(),
            keyed
        );
    }

    /// Stored deciles, tied bounds included, open as bins that price every spread from the estimate it priced from.
    #[test]
    fn test_stored_deciles_open_as_bins_with_their_tied_bounds_dropped() {
        let estimate_fields = |index: i64| {
            let estimate = estimate(1_000 * (index + 1), 50);
            serde_json::to_value(EstimateFields::from(estimate)).unwrap()
        };
        let bounds = [0_u64, 10, 10, 10, 20, 30, 30, 40, 50];
        let stored = serde_json::json!({
            "basis": {"by_spread_decile": {
                "lower_bounds": bounds,
                "estimates": (0..10).map(estimate_fields).collect::<Vec<_>>(),
            }},
            "fees": regimes()[0],
        });
        let bytes = serde_json::to_vec(&stored).unwrap();
        let model = CostModel::open(
            &CostPin::of(CostKey::new(name(), NonZeroU32::MIN), &bytes),
            &bytes,
        )
        .unwrap();
        let CostBasis::BySpreadBin(bins) = &model.basis else {
            panic!("stored deciles open as spread bins");
        };
        assert_eq!(bins.bins(), 7);
        // A decile was the count of bounds at or below the spread, plus one.
        for ticks in [0, 5, 9, 10, 15, 20, 29, 30, 45, 50, 1_000] {
            let decile = bounds.iter().filter(|bound| **bound <= ticks).count() as i64;
            assert_eq!(
                bins.estimate(spread(ticks)),
                estimate(1_000 * (decile + 1), 50),
                "{ticks}"
            );
        }
        let reencoded = String::from_utf8(model.encode()).unwrap();
        assert!(reencoded.contains("by_spread_bin") && !reencoded.contains("by_spread_decile"));
    }
}
