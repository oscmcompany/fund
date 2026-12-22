//! The one per-read decision both interpreters run: a fitted model scores a fold read, the forecast is priced under the
//! cost model at the read's touch, and only a candidate past its cost's floor is admitted.

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

use crate::common::book::Side;
use crate::common::cost::admission::{Admitted, ExpectRefusal, Expected, expect};
use crate::common::cost::fees::Liquidity;
use crate::common::cost::model::{AdmissionRefusal, CostModel, PricedCost};
use crate::common::cost::{PerShare, PerShareRefusal};
use crate::common::drift::{Forecast, Priced};
use crate::common::fold::halt::{HaltSignal, HaltState};
use crate::common::fold::read::{Feature, Read};
use crate::common::laboratory::entry::{basis_points_millionths, displayed, trailing_spread};
use crate::common::learning::boosting::ensemble::{Booster, WidthError};
use crate::common::learning::matrix::Matrix;
use crate::common::learning::recipe::{Recipe, RecipeRefusal};
use crate::common::learning::registry::{Fitted, Model, Weights, WeightsRefusal};
use crate::common::learning::ridge::Ridge;
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{DollarVolume, Price, Shares};

/// A fitted model read inline on one read's feature vector, dispatched statically over the closed model set.
#[derive(Debug, Clone, PartialEq)]
pub enum Scorer {
    Ridge(Ridge),
    Booster(Booster),
}

impl Scorer {
    pub fn width(&self) -> usize {
        match self {
            Self::Ridge(ridge) => ridge.coefficients().len(),
            Self::Booster(booster) => booster.width(),
        }
    }

    /// Scores one row of inputs; a ridge model returns `NaN` when any input is `NaN`, while a booster branches on it.
    pub fn score_row(&self, row: &[f64]) -> Result<f64, WidthError> {
        let Some(width) = NonZeroUsize::new(row.len()) else {
            return Err(WidthError {
                expected: self.width(),
                actual: 0,
            });
        };
        let matrix = Matrix::new(row, width).expect("one row of its own length is rectangular");
        let predictions = match self {
            Self::Ridge(ridge) => ridge.predict(&matrix)?,
            Self::Booster(booster) => booster.predict(&matrix)?,
        };
        Ok(predictions[0].get())
    }
}

impl From<Ridge> for Scorer {
    fn from(ridge: Ridge) -> Self {
        Self::Ridge(ridge)
    }
}

impl From<Booster> for Scorer {
    fn from(booster: Booster) -> Self {
        Self::Booster(booster)
    }
}

/// Why a forecast model could not be assembled.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ModelRefusal {
    #[error(transparent)]
    Recipe(#[from] RecipeRefusal),
    #[error(transparent)]
    Weights(#[from] WeightsRefusal),
}

/// The factor a raw score is multiplied by to forecast basis points: finite and non-negative.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct CalibrationSlope(f64);

/// A calibration slope refused for being non-finite or negative, with the slope offered.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("a calibration slope must be finite and non-negative, got {slope}")]
pub struct InvalidSlope {
    pub slope: f64,
}

impl CalibrationSlope {
    /// The slope that leaves a raw score as it is.
    pub const UNIT: Self = Self(1.0);

    pub fn new(slope: f64) -> Result<Self, InvalidSlope> {
        match slope.is_finite() && slope >= 0.0 {
            true => Ok(Self(if slope == 0.0 { 0.0 } else { slope })),
            false => Err(InvalidSlope { slope }),
        }
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

impl Eq for CalibrationSlope {}

impl PartialOrd for CalibrationSlope {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CalibrationSlope {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl TryFrom<f64> for CalibrationSlope {
    type Error = InvalidSlope;

    fn try_from(slope: f64) -> Result<Self, Self::Error> {
        Self::new(slope)
    }
}

impl From<CalibrationSlope> for f64 {
    fn from(slope: CalibrationSlope) -> Self {
        slope.0
    }
}

/// A fitted `Scorer` bound to the recipe that builds its rows and its calibration slope, predicting returns in basis
/// points.
#[derive(Debug, Clone, PartialEq)]
pub struct ForecastModel {
    scorer: Scorer,
    recipe: Recipe,
    calibration_slope: CalibrationSlope,
}

impl ForecastModel {
    /// The model `weights` hold, refused unless they read `recipe`'s inputs in this order.
    pub fn new<M: Fitted + Clone + Into<Scorer>>(
        weights: &Weights<M>,
        recipe: Recipe,
        calibration_slope: CalibrationSlope,
    ) -> Result<Self, ModelRefusal> {
        weights.read_by(&recipe.inputs())?;
        Ok(Self {
            scorer: weights.fitted().clone().into(),
            recipe,
            calibration_slope,
        })
    }

    /// The model a pin opened, its rows built by the recipe its stored input names spell.
    pub fn opened<M: Fitted + Clone + Into<Scorer>>(
        model: &Model<M>,
        calibration_slope: CalibrationSlope,
    ) -> Result<Self, ModelRefusal> {
        Self::new(
            model.weights(),
            Recipe::try_from(model.inputs())?,
            calibration_slope,
        )
    }

    pub fn scorer(&self) -> &Scorer {
        &self.scorer
    }

    pub fn recipe(&self) -> &Recipe {
        &self.recipe
    }

    pub fn uncalibrated<M: Fitted + Clone + Into<Scorer>>(
        weights: &Weights<M>,
        recipe: Recipe,
    ) -> Result<Self, ModelRefusal> {
        Self::new(weights, recipe, CalibrationSlope::UNIT)
    }

    /// Calibrated basis-points forecast for `read`, or `None` when the raw score is missing or non-finite.
    pub fn score(&self, read: &Read, buffer: &mut Vec<f64>) -> Option<f64> {
        self.recipe.row(read.features(), buffer);
        let raw = self
            .scorer
            .score_row(buffer)
            .expect("the weights read the recipe's inputs, checked at construction");
        let calibrated = raw * self.calibration_slope.get();
        calibrated.is_finite().then_some(calibrated)
    }
}

/// Whether each trade's share ask is capped at the touch's displayed depth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DepthCap {
    Uncapped,
    Displayed,
}

/// How an arm sizes each admitted trade.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sizing {
    notional: DollarVolume,
    cap: DepthCap,
}

/// Why a sizing rule was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a trade sizing rule needs positive notional")]
pub struct ZeroNotional;

impl Sizing {
    pub fn new(notional: DollarVolume, cap: DepthCap) -> Result<Self, ZeroNotional> {
        match notional.units() > 0 {
            true => Ok(Self { notional, cap }),
            false => Err(ZeroNotional),
        }
    }

    pub fn notional(self) -> DollarVolume {
        self.notional
    }

    pub fn cap(self) -> DepthCap {
        self.cap
    }

    /// Share count for `side` at `entry_price` against `touch`, or `None` when capped or rounded down to zero shares.
    pub fn shares(self, touch: &StandingQuote, side: Side, entry_price: Price) -> Option<Shares> {
        // `DollarVolume` stores `price.ticks() * shares.units()`, so dividing by ticks yields exact share units.
        let units = self.notional.units() / u128::from(entry_price.ticks_unsigned());
        let raw = u64::try_from(units).ok().map(Shares::from_units)?;
        let sized = match self.cap {
            DepthCap::Uncapped => raw,
            DepthCap::Displayed => {
                let limit = displayed(touch, side);
                match raw.units() <= limit.units() {
                    true => raw,
                    false => limit,
                }
            }
        };
        (!sized.is_zero()).then_some(sized)
    }
}

/// `basis_points` of `touch`'s mid as a signed amount per share, `None` when out of range.
pub fn forecast_per_share(basis_points: f64, touch: &StandingQuote) -> Option<PerShare> {
    let doubled_mid = (touch.bid().ticks() + touch.ask().ticks()) as f64;
    basis_points_millionths(basis_points, doubled_mid)
        .and_then(|millionths| PerShare::from_millionths(millionths).ok())
}

/// The trailing spread `read` measured, in ticks at `touch`'s mid, `None` when unmeasured.
pub fn read_trailing_spread(read: &Read, touch: &StandingQuote) -> Option<Spread> {
    let doubled_mid = touch.bid().ticks() + touch.ask().ticks();
    read.features()
        .get(Feature::ScreenTrailingSpread)
        .ok()
        .and_then(|basis_points| trailing_spread(basis_points, doubled_mid))
}

/// Why a read produced no admitted candidate, with the refusal beneath where one carries numbers.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Declined {
    /// The name was halted at the read, so nothing enters it, whatever the model would say.
    #[error("the name was halted at the read ({signal})")]
    Halted { signal: HaltSignal },
    #[error("the read held no standing touch")]
    Untouched,
    #[error("the read measured no trailing spread")]
    UnmeasuredTrailingSpread,
    #[error("the model scored nothing")]
    Unscored,
    #[error("a forecast of {basis_points} basis points is out of range per share")]
    ForecastOutOfRange { basis_points: f64 },
    #[error(transparent)]
    Expect(#[from] ExpectRefusal),
    #[error(transparent)]
    Admission(#[from] AdmissionRefusal),
}

/// Scores `read` with `model`, prices it under `cost` at the read's touch and admits it past the cost's floor, unless
/// the name was halted at the read; the single path from a read to a priced candidate.
pub fn assess(
    model: &ForecastModel,
    cost: &CostModel,
    read: &Read,
    buffer: &mut Vec<f64>,
) -> Result<Admitted, Declined> {
    assessed(model, cost, read, buffer)
        .priced?
        .admit()
        .map_err(Declined::from)
}

/// What assessing a read saw: its forecast when scored, and its candidate when priced, admitted or not.
#[derive(Debug, Clone, PartialEq)]
pub struct Assessed {
    pub forecast: Option<Forecast>,
    pub priced: Result<Expected, Declined>,
}

/// What a read scores before any candidate is priced: its touch, trailing spread and forecast per share, up positive.
struct Scored {
    touch: StandingQuote,
    trailing: Spread,
    forecast: PerShare,
}

/// Scores `read` with `model` at its standing touch, refused when the name was halted, the touch or trailing spread
/// unmeasured, or the model's forecast unscored or out of range.
fn scored(model: &ForecastModel, read: &Read, buffer: &mut Vec<f64>) -> Result<Scored, Declined> {
    match read.halted() {
        HaltState::Halted(signal) => return Err(Declined::Halted { signal }),
        HaltState::Trading => {}
    }
    let touch = read.touch().standing().ok_or(Declined::Untouched)?;
    let trailing = read_trailing_spread(read, &touch).ok_or(Declined::UnmeasuredTrailingSpread)?;
    let basis_points = model.score(read, buffer).ok_or(Declined::Unscored)?;
    let forecast = forecast_per_share(basis_points, &touch)
        .ok_or(Declined::ForecastOutOfRange { basis_points })?;
    Ok(Scored {
        touch,
        trailing,
        forecast,
    })
}

/// The forecast and the priced candidate `assess` reads, before its single-name admission.
pub fn assessed(
    model: &ForecastModel,
    cost: &CostModel,
    read: &Read,
    buffer: &mut Vec<f64>,
) -> Assessed {
    let Scored {
        touch,
        trailing,
        forecast,
    } = match scored(model, read, buffer) {
        Ok(scored) => scored,
        Err(declined) => {
            return Assessed {
                forecast: None,
                priced: Err(declined),
            };
        }
    };
    match expect(cost, read.symbol(), &touch, trailing, forecast) {
        Ok(expected) => Assessed {
            forecast: Some(Forecast::new(forecast, Some(Priced::of(&expected)))),
            priced: Ok(expected),
        },
        Err(refusal) => Assessed {
            forecast: Some(Forecast::new(forecast, None)),
            priced: Err(Declined::from(refusal)),
        },
    }
}

/// A held name's field: its forecast per share along the side the book holds it, a forecast against it negative, with
/// no cost netted, since a kept share pays its exit whether sold now or later, and the priced cost of that exit, whose
/// point and error together lie within range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldField {
    forecast: PerShare,
    exit: PricedCost,
}

/// Whether a held forecast's loss strictly clears `reduction`, floored at zero for a net rebate.
pub(crate) fn clears_reduction(value: PerShare, reduction: PerShare) -> bool {
    value.negated() > reduction.max(PerShare::ZERO)
}

impl HeldField {
    pub(crate) fn new(forecast: PerShare, exit: PricedCost) -> Result<Self, PerShareRefusal> {
        exit.point().plus(exit.floor())?;
        Ok(Self { forecast, exit })
    }

    pub fn forecast(&self) -> PerShare {
        self.forecast
    }

    #[cfg(test)]
    pub fn exit(&self) -> PricedCost {
        self.exit
    }

    /// What selling a share now must clear: the exit's priced cost and its error, as an entry clears its own.
    pub fn reduction(&self) -> PerShare {
        self.exit
            .point()
            .plus(self.exit.floor())
            .expect("checked in range when the field was built")
    }

    /// This field's reduction cost floored at zero for a net rebate, so selling still requires a negative forecast.
    pub(crate) fn non_negative_reduction(&self) -> PerShare {
        self.reduction().max(PerShare::ZERO)
    }

    /// Whether this field's loss strictly clears its reduction cost, floored at zero for a net rebate.
    pub fn clears_exit(&self) -> bool {
        clears_reduction(self.forecast, self.reduction())
    }
}

/// `read`'s field along a holding on `held`, its exit priced under `cost` by taking the touch's other side at the
/// trailing spread; refused as `assessed` refuses before pricing, or when the exit is unpriced.
pub fn forecast_along(
    model: &ForecastModel,
    cost: &CostModel,
    read: &Read,
    held: Side,
    buffer: &mut Vec<f64>,
) -> Result<HeldField, Declined> {
    let Scored {
        touch,
        trailing,
        forecast,
    } = scored(model, read, buffer)?;
    let (forecast, exit_side, exit) = match held {
        Side::Buy => (forecast, Side::Sell, touch.bid()),
        Side::Sell => (forecast.negated(), Side::Buy, touch.ask()),
    };
    let exit = cost
        .price(
            read.symbol(),
            trailing,
            exit,
            exit_side,
            Liquidity::Removing,
        )
        .map_err(|refusal| Declined::Expect(ExpectRefusal::Pricing(refusal)))?;
    HeldField::new(forecast, exit)
        .map_err(|refusal| Declined::Expect(ExpectRefusal::OutOfRange(refusal)))
}

/// Fixtures for the live decision's tests: a ridge reading quote imbalance, a cost model and a read at a quoted touch.
#[cfg(test)]
pub(crate) mod fixtures {
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;

    use chrono::{DateTime, TimeZone, Utc};

    use super::ForecastModel;
    use crate::common::cost::PerShare;
    use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
    use crate::common::cost::model::{CostBasis, CostEstimate, CostModel};
    use crate::common::fold::event::EventNumber;
    use crate::common::fold::read::{Feature, Features, Read, Unmeasured};
    use crate::common::learning::boosting::Penalty;
    use crate::common::learning::loss::Loss;
    use crate::common::learning::matrix::{Matrix, Sample};
    use crate::common::learning::recipe::Recipe;
    use crate::common::learning::registry::{Inputs, Weights};
    use crate::common::learning::ridge::Ridge;
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::market::{Dollars, Price, Shares, Symbol};
    use crate::common::monoid::Monoid;
    use crate::common::order::DecisionQuote;

    pub fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    pub fn instant(seconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 15, 0, 0).unwrap() + chrono::TimeDelta::seconds(seconds)
    }

    /// A ridge predicting `200 x quote_imbalance` basis points.
    pub fn model() -> ForecastModel {
        let values = [-1.0, 0.0, 1.0, -0.5, 0.5];
        let labels: Vec<f64> = values.iter().map(|value| 200.0 * value).collect();
        let matrix = Matrix::new(&values, NonZeroUsize::MIN).unwrap();
        let sample = Sample::new(matrix, &labels, Loss::SquaredError).unwrap();
        let ridge = Ridge::fit(&sample, Penalty::new(1e-9).unwrap()).unwrap();
        let weights = Weights::new(
            Inputs::try_from(vec!["quote_imbalance".to_string()]).unwrap(),
            ridge,
        )
        .unwrap();
        ForecastModel::uncalibrated(&weights, Recipe::raw(&[Feature::QuoteImbalance]).unwrap())
            .unwrap()
    }

    /// `AAA` and `BBB` at a mean of 10,000 millionths a share over 24 fills either side of it by 1,000, fee-free.
    pub fn cost() -> CostModel {
        let estimate = (0..24)
            .map(|index| match index % 2 == 0 {
                true => CostEstimate::of(PerShare::from_millionths(9_000).unwrap()),
                false => CostEstimate::of(PerShare::from_millionths(11_000).unwrap()),
            })
            .fold(CostEstimate::empty(), CostEstimate::combine);
        CostModel::new(
            CostBasis::ByName(BTreeMap::from([
                (symbol("AAA"), estimate),
                (symbol("BBB"), estimate),
            ])),
            FeeRegime::CommissionFree {
                regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO)
                    .unwrap(),
            },
        )
    }

    /// The touch 9.99 by 10.01, a hundred shares a side.
    pub fn touch() -> StandingQuote {
        let size = Shares::whole(100).unwrap();
        StandingQuote::new(
            instant(0),
            Price::from_ticks(9_990_000).unwrap(),
            Price::from_ticks(10_010_000).unwrap(),
            size,
            size,
        )
        .unwrap()
    }

    /// `raw`'s read at `seconds` holding `imbalance` and a trailing spread of 20 basis points at `touch()`.
    pub fn read(raw: &str, seconds: i64, imbalance: f64) -> Read {
        read_at(
            raw,
            seconds,
            imbalance,
            DecisionQuote::Quoted(LastQuote::of_standing(&touch())),
        )
    }

    pub fn read_at(raw: &str, seconds: i64, imbalance: f64, quote: DecisionQuote) -> Read {
        read_when(raw, instant(seconds), imbalance, quote)
    }

    /// `raw`'s read at `at` holding `imbalance`, quoted at `quote`, with a trailing spread of 20 basis points.
    pub fn read_when(raw: &str, at: DateTime<Utc>, imbalance: f64, quote: DecisionQuote) -> Read {
        Read::new(
            symbol(raw),
            EventNumber::FIRST,
            at,
            quote,
            Features::measure(|feature| {
                [
                    (Feature::QuoteImbalance, imbalance),
                    (Feature::ScreenTrailingSpread, 20.0),
                ]
                .into_iter()
                .find(|(measured, _)| *measured == feature)
                .map(|(_, value)| value)
                .ok_or(Unmeasured::BeforeFirstLookback)
            }),
            crate::common::fold::halt::HaltState::Trading,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{cost, model, read, read_at, symbol, touch};
    use super::*;
    use crate::common::cost::model::PricingRefusal;
    use crate::common::fold::read::Unmeasured;
    use crate::common::order::{DecisionQuote, QuoteAbsence};

    /// A read that would be admitted is declined when its name was halted at it, by either signal.
    #[test]
    fn test_a_halted_read_is_declined_before_it_is_scored() {
        use crate::common::fold::halt::HaltSignal;
        let admitted = read("AAA", 1, 1.0);
        assert!(assess(&model(), &cost(), &admitted, &mut Vec::new()).is_ok());
        for signal in [HaltSignal::Condition, HaltSignal::QuoteGap] {
            let halted = Read::new(
                admitted.symbol().clone(),
                admitted.quote(),
                admitted.at(),
                admitted.touch(),
                admitted.features().clone(),
                crate::common::fold::halt::HaltState::Halted(signal),
            );
            assert_eq!(
                assess(&model(), &cost(), &halted, &mut Vec::new()),
                Err(Declined::Halted { signal })
            );
        }
    }

    /// An imbalance of one forecasts 200 basis points of a 10.00 mid, 200,000 millionths a share; less the 10,000 half
    /// spread and the 10,000 exit cost it nets 180,000 on a buy, exactly what pricing the forecast by hand admits.
    #[test]
    fn test_a_read_is_scored_priced_and_admitted_as_its_parts_compose() {
        let assessed = assess(&model(), &cost(), &read("AAA", 1, 1.0), &mut Vec::new()).unwrap();
        let forecast = forecast_per_share(
            model()
                .score(&read("AAA", 1, 1.0), &mut Vec::new())
                .unwrap(),
            &touch(),
        )
        .unwrap();
        let by_hand = expect(
            &cost(),
            &symbol("AAA"),
            &touch(),
            Spread::from_ticks(20_000),
            forecast,
        )
        .unwrap()
        .admit()
        .unwrap();
        assert_eq!(assessed, by_hand);
        assert_eq!(assessed.side(), Side::Buy);
        assert!((179_990..=180_010).contains(&assessed.net().millionths()));
    }

    /// A held name's field is its forecast along the side held, a forecast against it negative, and its exit priced on
    /// the closing side at the touch with removing fees; sell-only regulatory fees and removing charges distinguish
    /// closing a long from closing a short, and unpriced names or out-of-range exit sums are refused.
    #[test]
    fn test_a_held_field_prices_the_exit_of_its_side() {
        use std::collections::BTreeMap;

        use crate::common::cost::fees::{FeeRegime, PassThroughSchedule, RegulatoryFees};
        use crate::common::cost::model::{CostBasis, CostEstimate, CostModel, PricedCost};
        use crate::common::market::quote_bars::StandingQuote;
        use crate::common::market::state::LastQuote;
        use crate::common::market::{Dollars, Price, Shares};
        use crate::common::monoid::Monoid;

        for (imbalance, held, along) in [
            (1.0, Side::Buy, 200_000),
            (-1.0, Side::Sell, 200_000),
            (1.0, Side::Sell, -200_000),
        ] {
            let scored = read("AAA", 1, imbalance);
            let field = forecast_along(&model(), &cost(), &scored, held, &mut Vec::new()).unwrap();
            assert_eq!(field.forecast().millionths(), along);
            assert_eq!(
                field.exit(),
                PricedCost::of(
                    PerShare::from_millionths(10_000).unwrap(),
                    PerShare::from_millionths(214).unwrap(),
                )
            );
            assert_eq!(field.reduction().millionths(), 10_214);
        }

        // Asymmetric touch ($9.98/$10.02) with sell-only regulatory fees ($100/$1M notional + 500/share) and
        // pass-through fees where removing (1_000 + 3_000 = 4_000) differs from adding (1_000 - 2_000 = -1_000).
        let estimate = (0..24)
            .map(|index| match index % 2 == 0 {
                true => CostEstimate::of(PerShare::from_millionths(9_000).unwrap()),
                false => CostEstimate::of(PerShare::from_millionths(11_000).unwrap()),
            })
            .fold(CostEstimate::empty(), CostEstimate::combine);
        let schedule = PassThroughSchedule::new(
            PerShare::from_millionths(1_000).unwrap(),
            PerShare::from_millionths(3_000).unwrap(),
            PerShare::from_millionths(2_000).unwrap(),
        )
        .unwrap();
        let regulatory = RegulatoryFees::new(
            Dollars::from_millionths(100_000_000),
            PerShare::from_millionths(500).unwrap(),
        )
        .unwrap();
        let fee_cost = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAA"), estimate)])),
            FeeRegime::PassThrough {
                schedule,
                regulatory,
            },
        );
        let asymmetric = StandingQuote::new(
            fixtures::instant(0),
            Price::from_ticks(9_980_000).unwrap(),
            Price::from_ticks(10_020_000).unwrap(),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        let scored = read_at(
            "AAA",
            1,
            1.0,
            DecisionQuote::Quoted(LastQuote::of_standing(&asymmetric)),
        );
        let long_field =
            forecast_along(&model(), &fee_cost, &scored, Side::Buy, &mut Vec::new()).unwrap();
        assert_eq!(long_field.forecast().millionths(), 200_000);
        // Long exits by selling at $9.98: 10_000 + 4_000 (removing) + 998 (notional levy) + 500 (per-share) = 15_498.
        assert_eq!(long_field.exit().point().millionths(), 15_498);
        assert_eq!(long_field.exit().floor().millionths(), 214);
        assert_eq!(long_field.reduction().millionths(), 15_712);

        let short_field =
            forecast_along(&model(), &fee_cost, &scored, Side::Sell, &mut Vec::new()).unwrap();
        assert_eq!(short_field.forecast().millionths(), -200_000);
        // Short exits by buying at $10.02: 10_000 + 4_000 (removing) + 0 (no regulatory levy on buy) = 14_000.
        assert_eq!(short_field.exit().point().millionths(), 14_000);
        assert_eq!(short_field.exit().floor().millionths(), 214);
        assert_eq!(short_field.reduction().millionths(), 14_214);

        // Unpriced symbol refusal and `HeldField::new` overflow refusal.
        let unpriced = read("ZZZ", 1, 1.0);
        assert_eq!(
            forecast_along(&model(), &cost(), &unpriced, Side::Buy, &mut Vec::new()),
            Err(Declined::Expect(ExpectRefusal::Pricing(
                PricingRefusal::Unpriced {
                    symbol: symbol("ZZZ"),
                }
            )))
        );
        let maximum_per_share =
            PerShare::from_millionths(crate::common::market::MAXIMUM_PRICE_TICKS).unwrap();
        assert_eq!(
            HeldField::new(
                PerShare::ZERO,
                PricedCost::of(maximum_per_share, PerShare::from_millionths(1).unwrap()),
            ),
            Err(PerShareRefusal {
                millionths: crate::common::market::MAXIMUM_PRICE_TICKS + 1,
            })
        );
    }

    /// The forecast a read scored is kept whether or not its candidate is admitted: an imbalance of a tenth forecasts
    /// 20,000 millionths, which the 10,000 half spread and 10,000 exit cost leave inside the floor; an unscored read
    /// keeps none; both candidates are priced, and the admission is always `assess`'s.
    #[test]
    fn test_a_scored_forecast_is_kept_through_a_decline() {
        let by_hand = |imbalance: f64| {
            let read = read("AAA", 1, imbalance);
            let forecast =
                forecast_per_share(model().score(&read, &mut Vec::new()).unwrap(), &touch())
                    .unwrap();
            let expected = expect(
                &cost(),
                &symbol("AAA"),
                &touch(),
                Spread::from_ticks(20_000),
                forecast,
            )
            .unwrap();
            Forecast::new(forecast, Some(Priced::of(&expected)))
        };
        for (imbalance, admitted) in [(1.0, true), (0.1, false)] {
            let read = read("AAA", 1, imbalance);
            let assessed = assessed(&model(), &cost(), &read, &mut Vec::new());
            assert_eq!(assessed.forecast, Some(by_hand(imbalance)), "{imbalance}");
            let priced = assessed.priced.unwrap();
            assert_eq!(priced.clone().admit().is_ok(), admitted, "{imbalance}");
            assert_eq!(
                priced.admit().map_err(Declined::from),
                assess(&model(), &cost(), &read, &mut Vec::new())
            );
        }
        let low = by_hand(0.1).forecast().millionths();
        assert!((19_990..=20_010).contains(&low), "{low}");
        let unquoted = read_at(
            "AAA",
            1,
            1.0,
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
        );
        for unscored in [unquoted, read("AAA", 1, f64::NAN)] {
            assert_eq!(
                assessed(&model(), &cost(), &unscored, &mut Vec::new()).forecast,
                None
            );
        }
    }

    #[test]
    fn test_a_read_is_declined_with_its_cause() {
        let declined = |read: &Read| assess(&model(), &cost(), read, &mut Vec::new()).unwrap_err();
        let unquoted = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        assert_eq!(
            declined(&read_at("AAA", 1, 1.0, unquoted)),
            Declined::Untouched
        );
        assert_eq!(declined(&read("AAA", 1, f64::NAN)), Declined::Unscored);
        assert_eq!(
            declined(&read("CCC", 1, 1.0)),
            Declined::Expect(ExpectRefusal::Pricing(PricingRefusal::Unpriced {
                symbol: symbol("CCC")
            }))
        );
        // A tenth of an imbalance forecasts about 20,000, which nets about nothing against the floor.
        assert!(matches!(
            declined(&read("AAA", 1, 0.1)),
            Declined::Admission(AdmissionRefusal::InsideFloor { .. })
        ));
        let spreadless = Read::new(
            symbol("AAA"),
            crate::common::fold::event::EventNumber::FIRST,
            super::fixtures::instant(1),
            read("AAA", 1, 1.0).touch(),
            crate::common::fold::read::Features::measure(|_| Err(Unmeasured::BeforeFirstLookback)),
            crate::common::fold::halt::HaltState::Trading,
        );
        assert_eq!(declined(&spreadless), Declined::UnmeasuredTrailingSpread);
    }

    /// `HeldField::clears_exit` requires a strictly negative forecast past the reduction cost floored at zero for a
    /// net rebate.
    #[test]
    fn test_held_field_clears_exit_past_non_negative_reduction() {
        use crate::common::cost::model::PricedCost;
        let per_share = |millionths| PerShare::from_millionths(millionths).unwrap();
        let positive = PricedCost::of(per_share(10_000), per_share(214));
        assert!(
            !HeldField::new(per_share(5_000), positive)
                .unwrap()
                .clears_exit()
        );
        assert!(
            !HeldField::new(per_share(-10_214), positive)
                .unwrap()
                .clears_exit()
        );
        assert!(
            HeldField::new(per_share(-10_215), positive)
                .unwrap()
                .clears_exit()
        );
        let rebate = PricedCost::of(per_share(-5_000), per_share(1_000));
        assert!(
            !HeldField::new(PerShare::ZERO, rebate)
                .unwrap()
                .clears_exit()
        );
        assert!(HeldField::new(per_share(-1), rebate).unwrap().clears_exit());
    }

    /// `CalibrationSlope` normalizes `-0.0` to `+0.0`, orders consistently with equality, and refuses negative or
    /// non-finite slopes on construction and deserialization.
    #[test]
    fn test_calibration_slope_normalizes_zero_orders_and_refuses_invalid_values() {
        let negative_zero = CalibrationSlope::new(-0.0).unwrap();
        let positive_zero = CalibrationSlope::new(0.0).unwrap();
        assert!(!negative_zero.get().is_sign_negative());
        assert_eq!(negative_zero, positive_zero);
        assert_eq!(negative_zero.cmp(&positive_zero), Ordering::Equal);
        assert!(positive_zero < CalibrationSlope::UNIT);
        let deserialized_zero = serde_json::from_str::<CalibrationSlope>("-0.0").unwrap();
        assert!(!deserialized_zero.get().is_sign_negative());
        assert_eq!(deserialized_zero, positive_zero);
        assert_eq!(
            serde_json::from_str::<CalibrationSlope>("0.5").unwrap(),
            CalibrationSlope::new(0.5).unwrap()
        );
        for refused in [-0.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(CalibrationSlope::new(refused).is_err(), "{refused}");
        }
        assert!(serde_json::from_str::<CalibrationSlope>("-0.5").is_err());
    }
}
