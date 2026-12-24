//! A candidate's expected net per share at the touch it was read at, priced under a cost model, and admitted only
//! past that cost's floor; the one admission both the laboratory and the trader read.

use std::collections::BTreeMap;

use crate::common::book::{Cash, Side};
use crate::common::cost::fees::Liquidity;
use crate::common::cost::impact::{Impact, ImpactTerm, leg_cost};
use crate::common::cost::model::{AdmissionRefusal, CostModel, PricedCost, PricingRefusal};
use crate::common::cost::{PerShare, PerShareRefusal};
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{Price, Shares, Symbol};

/// A bar on the expected net per share, in signed hundredths of a basis point of the mid.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct Threshold(i32);

impl Threshold {
    pub fn from_hundredths(hundredths: i32) -> Self {
        Self(hundredths)
    }

    pub fn hundredths(self) -> i32 {
        self.0
    }

    /// Whether `net` lies strictly above the threshold's share of `mid`, compared exactly in integers.
    pub fn clears(self, net: PerShare, mid: Price) -> bool {
        // A hundredth of a basis point is a millionth of the mid, and both amounts are in millionths of a dollar.
        i128::from(net.millionths()) * 1_000_000 > i128::from(self.0) * i128::from(mid.ticks())
    }
}

/// A candidate's trade: the name it prices, its entry side, the mid of the touch it was read at, its edge per share net
/// of the entry, what the entry costs, the trailing spread its exit was priced at, the priced cost of that exit, and
/// the impact its pricing model charges a leg at its size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expected {
    symbol: Symbol,
    side: Side,
    mid: Price,
    edge: PerShare,
    entry: PerShare,
    trailing: Spread,
    priced: PricedCost,
    impact: Impact,
}

/// Why a candidate has no expectation, with the forecast or the refusal beneath.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ExpectRefusal {
    #[error("a forecast of {forecast} names no side")]
    Flat { forecast: PerShare },
    #[error("the candidate could not be priced: {0}")]
    Pricing(#[from] PricingRefusal),
    #[error("the expectation is out of range: {0}")]
    OutOfRange(#[from] PerShareRefusal),
}

impl Expected {
    /// The name the candidate was priced for, which its admission carries.
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn side(&self) -> Side {
        self.side
    }

    /// The touch's midpoint, rounded down to the millionth; a threshold is read against it.
    pub fn mid(&self) -> Price {
        self.mid
    }

    /// The forecast's magnitude less the entry's half spread, rounded up, and its fees.
    pub fn edge(&self) -> PerShare {
        self.edge
    }

    /// The entry's half spread, rounded up, and its fees per share.
    pub fn entry(&self) -> PerShare {
        self.entry
    }

    pub fn priced(&self) -> PricedCost {
        self.priced
    }

    /// The impact the model that priced the candidate charges a leg at its size, which the viability tally reads.
    pub fn impact(&self) -> Impact {
        self.impact
    }

    /// The trailing spread the exit was priced at, which keys the exit's fills when the model is refit.
    pub fn trailing(&self) -> Spread {
        self.trailing
    }

    /// The edge net of the exit's priced cost.
    pub fn net(&self) -> PerShare {
        self.edge
            .minus(self.priced.point())
            .expect("the net is checked in range when expected")
    }

    /// The candidate, admitted only when its net clears the exit cost's floor through `PricedCost::admit`.
    pub fn admit(self) -> Result<Admitted, AdmissionRefusal> {
        let net = self.priced.admit(self.edge)?;
        Ok(Admitted {
            expected: self,
            net,
        })
    }

    /// Whether the net is admitted and lies strictly above `threshold`'s share of the mid.
    pub fn clears(&self, threshold: Threshold) -> bool {
        self.priced
            .admit(self.edge)
            .is_ok_and(|net| threshold.clears(net, self.mid))
    }
}

/// A candidate whose net cleared its cost's floor, bound to the name it priced; built only by `Expected::admit`, so
/// holding one proves that name was priced.
///
/// ```compile_fail,E0451
/// let net = fund::common::cost::PerShare::ZERO;
/// let forged = fund::common::cost::admission::Admitted { expected: todo!(), net };
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admitted {
    expected: Expected,
    net: PerShare,
}

impl Admitted {
    pub fn expected(&self) -> &Expected {
        &self.expected
    }

    /// The name this admission priced, and the only one it licenses.
    pub fn symbol(&self) -> &Symbol {
        &self.expected.symbol
    }

    pub fn side(&self) -> Side {
        self.expected.side
    }

    pub fn mid(&self) -> Price {
        self.expected.mid
    }

    /// The edge net of the exit's priced cost, strictly above the floor.
    pub fn net(&self) -> PerShare {
        self.net
    }

    pub fn floor(&self) -> PerShare {
        self.expected.priced.floor()
    }

    /// The tightest threshold the net clears at the mid, saturating at `i32::MAX` hundredths.
    pub fn bar(&self) -> Threshold {
        tightest(self.net, self.expected.mid)
    }
}

/// The exposure-adding legs of a delta admitted as one decision: the shares each adds on the side its admission
/// priced, and their summed net strictly above their floors summed in quadrature; built only by `admit_delta`, and
/// never read back from a journal, so holding one proves the whole delta was priced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedDelta {
    legs: BTreeMap<Symbol, (Side, Shares)>,
    net: Cash,
    quadrature_floor: Cash,
}

/// An admitted delta as journaled, which licenses nothing; a record journaled as `floor` holds the floors summed
/// linearly, as the rule stood before the quadrature one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AdmittedDeltaRecord {
    legs: BTreeMap<Symbol, (Side, Shares)>,
    net: Cash,
    #[serde(alias = "floor")]
    quadrature_floor: Cash,
}

impl AdmittedDelta {
    pub fn record(&self) -> AdmittedDeltaRecord {
        AdmittedDeltaRecord {
            legs: self.legs.clone(),
            net: self.net,
            quadrature_floor: self.quadrature_floor,
        }
    }

    pub fn legs(&self) -> &BTreeMap<Symbol, (Side, Shares)> {
        &self.legs
    }

    /// Each leg's net per share on its shares less impact's point at its size, summed.
    pub fn net(&self) -> Cash {
        self.net
    }

    /// The root of the summed squares of each leg's floor on its shares, impact's error included, rounded down to the
    /// unit.
    pub fn quadrature_floor(&self) -> Cash {
        self.quadrature_floor
    }
}

/// Why a delta's exposure was not admitted, with the sums or the name that refused it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum DeltaRefusal {
    /// A refusal journaled with `floor` holds the floors summed linearly, as the rule stood before the quadrature one.
    #[error(
        "a summed net of {} units is inside the quadrature floor of {} units",
        .net.units(),
        .quadrature_floor.units()
    )]
    InsideFloor {
        net: Cash,
        #[serde(alias = "floor")]
        quadrature_floor: Cash,
    },
    /// Two legs name `symbol`, which one licence entry cannot hold.
    #[error("{symbol} is named by two legs")]
    Repeated { symbol: Symbol },
    #[error("a summed net or floor passes the integer range")]
    BeyondRange,
}

/// Admits every leg or none: `legs`, the shares each adds under the candidate that priced its name, one leg a name, are
/// licensed when their summed net lies strictly above their floors summed in quadrature, so a leg inside its own floor
/// rides on the rest. A leg's net is its net per share on its shares less `impact`'s point at its size, and its floor
/// its floor per share on them plus impact's error; the rule treats a leg's per-share error and its impact error as one
/// error, so a leg is over-floored rather than under, and assumes different names' cost errors independent, so a
/// correlated error across names is under-floored.
pub fn admit_delta<'a>(
    legs: impl IntoIterator<Item = (Shares, &'a Expected)>,
    impact: Impact,
) -> Result<AdmittedDelta, DeltaRefusal> {
    let mut admitted_legs = BTreeMap::new();
    let (mut net, mut squared): (i128, u128) = (0, 0);
    for (shares, leg) in legs {
        let leg_floor = leg_cost(leg.priced().floor(), shares, impact, ImpactTerm::Error).units();
        // The leg's net is its edge less its cost, the negated cost of its negated net per share.
        net = net
            .checked_add(-leg_cost(leg.net().negated(), shares, impact, ImpactTerm::Point).units())
            .ok_or(DeltaRefusal::BeyondRange)?;
        squared = leg_floor
            .unsigned_abs()
            .checked_mul(leg_floor.unsigned_abs())
            .and_then(|added| squared.checked_add(added))
            .ok_or(DeltaRefusal::BeyondRange)?;
        if admitted_legs
            .insert(leg.symbol().clone(), (leg.side(), shares))
            .is_some()
        {
            return Err(DeltaRefusal::Repeated {
                symbol: leg.symbol().clone(),
            });
        }
    }
    // An integer net lies above the root exactly when it lies above the root's floor.
    let root = u64::try_from(squared.isqrt()).expect("the root of a u128 fits 64 bits");
    let (net, quadrature_floor) = (Cash::from_units(net), Cash::from_units(i128::from(root)));
    match net > quadrature_floor {
        true => Ok(AdmittedDelta {
            legs: admitted_legs,
            net,
            quadrature_floor,
        }),
        false => Err(DeltaRefusal::InsideFloor {
            net,
            quadrature_floor,
        }),
    }
}

/// The tightest threshold a positive `net` clears at `mid`, saturating at `i32::MAX` hundredths.
fn tightest(net: PerShare, mid: Price) -> Threshold {
    // The net clears `h` exactly when `net x 1e6 > h x mid`, so the tightest is the ceiling of the ratio less one.
    let scaled = u128::try_from(net.millionths())
        .expect("an admitted net lies above a positive floor")
        * 1_000_000;
    let ceiling = scaled.div_ceil(u128::from(mid.ticks_unsigned()));
    Threshold(i32::try_from(ceiling - 1).unwrap_or(i32::MAX))
}

/// Half of `touch`'s spread per share, rounded up to the millionth: what taking it costs over its mid.
pub fn half_spread(touch: &StandingQuote) -> PerShare {
    // An uncrossed quote's difference is nonnegative, so adding one before halving rounds up.
    PerShare::from_millionths((touch.ask().ticks() - touch.bid().ticks() + 1) / 2)
        .expect("half an uncrossed quote's spread lies within a price")
}

/// The trade `forecast` per share implies for `symbol`: entered by taking `touch`, exited by taking its other side,
/// the exit priced by `model` at the `trailing` spread.
pub fn expect(
    model: &CostModel,
    symbol: &Symbol,
    touch: &StandingQuote,
    trailing: Spread,
    forecast: PerShare,
) -> Result<Expected, ExpectRefusal> {
    let (side, entry, exit_side, exit) = match forecast.cmp(&PerShare::ZERO) {
        std::cmp::Ordering::Greater => (Side::Buy, touch.ask(), Side::Sell, touch.bid()),
        std::cmp::Ordering::Less => (Side::Sell, touch.bid(), Side::Buy, touch.ask()),
        std::cmp::Ordering::Equal => return Err(ExpectRefusal::Flat { forecast }),
    };
    let half_spread = half_spread(touch);
    let entry_fees = model
        .fees()
        .per_share(Liquidity::Removing, side, entry)
        .map_err(PricingRefusal::from)?;
    let entry_cost = half_spread.plus(entry_fees)?;
    let edge = PerShare::from_millionths(forecast.millionths().abs())?.minus(entry_cost)?;
    let priced = model.price(symbol, trailing, exit, exit_side, Liquidity::Removing)?;
    edge.minus(priced.point())?;
    let mid = Price::from_ticks((touch.bid().ticks() + touch.ask().ticks()) / 2)
        .expect("a midpoint lies between two prices");
    Ok(Expected {
        symbol: symbol.clone(),
        side,
        mid,
        edge,
        entry: entry_cost,
        trailing,
        priced,
        impact: model.impact(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use chrono::DateTime;
    use proptest::prelude::*;

    use super::*;
    use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
    use crate::common::cost::model::{CostBasis, CostEstimate};
    use crate::common::market::{Dollars, Shares};
    use crate::common::monoid::{Monoid, concatenate};

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    fn quote(bid: i64, ask: i64) -> StandingQuote {
        let size = Shares::from_units(100);
        let price = |ticks| Price::from_ticks(ticks).unwrap();
        StandingQuote::new(DateTime::UNIX_EPOCH, price(bid), price(ask), size, size).unwrap()
    }

    /// `AAA` and `BBB` each costing `point` with an error of `error`, fee-free.
    fn model(point: i64, error: i64) -> CostModel {
        let pair = CostEstimate::of(per_share(point - 5 * error))
            .combine(CostEstimate::of(per_share(point + 5 * error)));
        let estimate = concatenate(std::iter::repeat_n(pair, 13));
        CostModel::new(
            CostBasis::ByName(BTreeMap::from([
                (Symbol::new("AAA").unwrap(), estimate),
                (Symbol::new("BBB").unwrap(), estimate),
                (Symbol::new("CCC").unwrap(), estimate),
            ])),
            FeeRegime::CommissionFree {
                regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO)
                    .unwrap(),
            },
        )
    }

    fn expected(forecast: i64, bid: i64, ask: i64, point: i64, error: i64) -> Expected {
        expected_in("AAA", forecast, bid, ask, point, error)
    }

    fn expected_in(
        symbol: &str,
        forecast: i64,
        bid: i64,
        ask: i64,
        point: i64,
        error: i64,
    ) -> Expected {
        expect(
            &model(point, error),
            &Symbol::new(symbol).unwrap(),
            &quote(bid, ask),
            Spread::from_ticks(1),
            per_share(forecast),
        )
        .unwrap()
    }

    /// A forecast of 5,000 over a 2,000-wide touch and a cost of 1,000 nets 3,000, clearing a floor of 307 (26 fills at
    /// SE 300 scaled by t(df=25)) and a bar of 59 hundredths of a basis point at a mid of 50, but not 60; at the floor
    /// itself it is refused with both numbers.
    #[test]
    fn test_an_admitted_candidate_carries_its_net_and_the_tightest_bar_it_clears() {
        let admitted = expected(5_000, 49_999_000, 50_001_000, 1_000, 300)
            .admit()
            .unwrap();
        assert_eq!(
            (admitted.net(), admitted.floor(), admitted.side()),
            (per_share(3_000), per_share(307), Side::Buy)
        );
        assert_eq!(admitted.bar(), Threshold(59));
        assert_eq!(
            expected(2_307, 49_999_000, 50_001_000, 1_000, 300).admit(),
            Err(AdmissionRefusal::InsideFloor {
                net: per_share(307),
                floor: per_share(307)
            })
        );
    }

    /// A square-root impact of `point` millionths a root share with an error of `error`.
    fn fitted(point: i64, error: i64) -> Impact {
        use crate::common::cost::impact::{ImpactCoefficient, ImpactError, ImpactForm};

        Impact::Fitted {
            form: ImpactForm::SquareRoot,
            point: ImpactCoefficient::from_millionths(point).unwrap(),
            error: ImpactError::from_millionths(error).unwrap(),
        }
    }

    /// The viability tally expects the net the licence charged: priced under a fitted impact, a leg's expected net on its
    /// ten shares is its 3,000 a share less impact on their root, the licence's own net, and not 3,000 a share alone.
    #[test]
    fn test_a_tally_expects_the_net_its_licence_charged() {
        use crate::common::viability::ViabilityTally;

        let leg = expect(
            &model(1_000, 300).with_impact(fitted(1_000, 100)),
            &Symbol::new("AAA").unwrap(),
            &quote(49_999_000, 50_001_000),
            Spread::from_ticks(1),
            per_share(5_000),
        )
        .unwrap();
        let shares = Shares::whole(10).unwrap();
        let licensed = admit_delta([(shares, &leg)], leg.impact()).unwrap();
        let tally = ViabilityTally::admitted(&leg.admit().unwrap(), shares);
        assert_eq!(
            (licensed.net(), tally.expected()),
            (
                Cash::from_units(26_837_000_000),
                Cash::from_units(26_837_000_000)
            )
        );
    }

    /// A fitted impact is charged on each leg's root shares: its point comes off the net and its error joins the leg's
    /// floor, so a leg admitted at its cost per share alone is refused once impact at its size outweighs its net.
    #[test]
    fn test_a_fitted_impact_comes_off_a_legs_net_and_joins_its_floor() {
        // Nets 3,000 a share over a floor of 307 on ten shares, whose root of 3,162.28 thousandths is charged as 3,163.
        let strong = expected(5_000, 49_999_000, 50_001_000, 1_000, 300);
        let shares = Shares::whole(10).unwrap();
        let admitted = admit_delta([(shares, &strong)], fitted(1_000, 100)).unwrap();
        assert_eq!(
            (admitted.net(), admitted.quadrature_floor()),
            (
                Cash::from_units(26_837_000_000),
                Cash::from_units(3_386_300_000)
            )
        );
        assert_eq!(
            admit_delta([(shares, &strong)], fitted(10_000, 1_000)),
            Err(DeltaRefusal::InsideFloor {
                net: Cash::from_units(-1_630_000_000),
                quadrature_floor: Cash::from_units(6_233_000_000)
            })
        );
    }

    /// A leg inside its own floor is licensed beside one far above its floor, since the delta is read whole; alone it
    /// is refused with both sums; a delta of no legs adds nothing worth a licence.
    #[test]
    fn test_a_delta_is_admitted_whole_or_not_at_all() {
        // Each nets its forecast less a half spread of 1,000 and a cost of 1,000, over a floor of 307.
        let strong = expected(5_000, 49_999_000, 50_001_000, 1_000, 300);
        let weak = expected_in("BBB", 2_200, 49_999_000, 50_001_000, 1_000, 300);
        assert!(weak.clone().admit().is_err());
        let shares = Shares::whole(10).unwrap();
        let both = admit_delta([(shares, &strong), (shares, &weak)], Impact::default()).unwrap();
        assert_eq!(
            (both.net(), both.quadrature_floor()),
            (
                Cash::from_units(32_000_000_000),
                Cash::from_units(4_341_635_636)
            )
        );
        assert_eq!(
            both.legs().keys().map(Symbol::as_str).collect::<Vec<_>>(),
            ["AAA", "BBB"]
        );
        assert_eq!(
            admit_delta([(shares, &weak)], Impact::default()),
            Err(DeltaRefusal::InsideFloor {
                net: Cash::from_units(2_000_000_000),
                quadrature_floor: Cash::from_units(3_070_000_000)
            })
        );
        assert_eq!(
            admit_delta(std::iter::empty(), Impact::default()),
            Err(DeltaRefusal::InsideFloor {
                net: Cash::default(),
                quadrature_floor: Cash::default()
            })
        );
    }

    /// Ten million shares at a floor near $10 a share square past the integer range, refused rather than wrapped.
    #[test]
    fn test_a_delta_whose_floors_square_past_the_range_is_refused() {
        let leg = expected(2_200, 49_999_000, 50_001_000, 1_000, 10_000_000);
        assert!(leg.priced().floor().millionths() > 9_000_000, "{leg:?}");
        assert_eq!(
            admit_delta(
                [(Shares::from_units(10_000_000_000_000), &leg)],
                Impact::default()
            ),
            Err(DeltaRefusal::BeyondRange)
        );
    }

    /// A delta journaled before the quadrature rule, under `floor`, still reads, and one journaled now writes the
    /// quadrature floor under its own key.
    #[test]
    fn test_a_delta_record_names_its_quadrature_floor() {
        let legacy: AdmittedDeltaRecord =
            serde_json::from_str(r#"{"legs":{},"net":"5","floor":"3"}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&legacy).unwrap(),
            r#"{"legs":{},"net":"5","quadrature_floor":"3"}"#
        );
        let refused: DeltaRefusal =
            serde_json::from_str(r#"{"inside_floor":{"net":"2","floor":"3"}}"#).unwrap();
        assert_eq!(
            refused,
            DeltaRefusal::InsideFloor {
                net: Cash::from_units(2),
                quadrature_floor: Cash::from_units(3)
            }
        );
    }

    /// Three legs each inside a floor of 3,070,000,000 units net 6,000,000,000 together, refused against the summed
    /// 9,210,000,000 but admitted against the quadrature floor of 5,317,395,979; two of them are still refused.
    #[test]
    fn test_a_delta_s_floors_add_in_quadrature_across_names() {
        let shares = Shares::whole(10).unwrap();
        let legs: Vec<Expected> = ["AAA", "BBB", "CCC"]
            .map(|symbol| expected_in(symbol, 2_200, 49_999_000, 50_001_000, 1_000, 300))
            .into();
        let admitted =
            admit_delta(legs.iter().map(|leg| (shares, leg)), Impact::default()).unwrap();
        assert_eq!(
            (admitted.net(), admitted.quadrature_floor()),
            (
                Cash::from_units(6_000_000_000),
                Cash::from_units(5_317_395_979)
            )
        );
        assert_eq!(
            admit_delta(legs[..2].iter().map(|leg| (shares, leg)), Impact::default()),
            Err(DeltaRefusal::InsideFloor {
                net: Cash::from_units(4_000_000_000),
                quadrature_floor: Cash::from_units(4_341_635_636)
            })
        );
    }

    /// Two legs naming one symbol are refused rather than summed twice into a licence that keeps only the later leg.
    #[test]
    fn test_a_delta_naming_a_symbol_twice_is_refused() {
        let strong = expected(5_000, 49_999_000, 50_001_000, 1_000, 300);
        let weak = expected(2_200, 49_999_000, 50_001_000, 1_000, 300);
        let shares = Shares::whole(10).unwrap();
        assert_eq!(
            admit_delta([(shares, &strong), (shares, &weak)], Impact::default()),
            Err(DeltaRefusal::Repeated {
                symbol: Symbol::new("AAA").unwrap()
            })
        );
    }

    proptest! {
        /// The quadrature floor lies between the largest leg's floor and the legs' floors summed, does not depend on the
        /// legs' order, and admits exactly a net above it.
        #[test]
        fn property_the_quadrature_floor_lies_between_the_largest_and_the_sum(
            errors in proptest::collection::vec(1i64..2_000, 1..=3),
            forecasts in proptest::collection::vec(1i64..20_000, 3),
            whole in proptest::collection::vec(1u64..1_000, 3),
        ) {
            let legs: Vec<(Shares, Expected)> = ["AAA", "BBB", "CCC"]
                .iter()
                .zip(&errors)
                .enumerate()
                .map(|(index, (symbol, error))| {
                    let leg = expected_in(symbol, forecasts[index], 49_999_000, 50_001_000, 1_000, *error);
                    (Shares::whole(whole[index]).unwrap(), leg)
                })
                .collect();
            let floors: Vec<i128> = legs
                .iter()
                .map(|(shares, leg)| i128::from(shares.units()) * i128::from(leg.priced().floor().millionths()))
                .collect();
            let net: i128 = legs
                .iter()
                .map(|(shares, leg)| i128::from(shares.units()) * i128::from(leg.net().millionths()))
                .sum();
            let floor = |delta: Result<AdmittedDelta, DeltaRefusal>| match delta {
                Ok(admitted) => admitted.quadrature_floor().units(),
                Err(DeltaRefusal::InsideFloor { quadrature_floor, .. }) => quadrature_floor.units(),
                Err(DeltaRefusal::Repeated { .. } | DeltaRefusal::BeyondRange) => -1,
            };
            let forward = admit_delta(legs.iter().map(|(shares, leg)| (*shares, leg)), Impact::default());
            let quadrature = floor(forward.clone());
            prop_assert!(quadrature >= *floors.iter().max().unwrap());
            prop_assert!(quadrature <= floors.iter().sum::<i128>());
            prop_assert_eq!(quadrature, floor(admit_delta(legs.iter().rev().map(|(shares, leg)| (*shares, leg)), Impact::default())));
            prop_assert_eq!(forward.is_ok(), net > quadrature);
        }

        /// The bar is cleared and the next tighter one is not, and admission is exactly `PricedCost::admit`.
        #[test]
        fn property_the_bar_is_the_tightest_threshold_cleared(
            forecast in prop_oneof![1i64..2_000_000, -2_000_000i64..-1],
            half in 1i64..50_000,
            mid in 1_000_000i64..500_000_000,
            point in 0i64..20_000,
            error in 1i64..2_000,
        ) {
            let candidate = expected(forecast, mid - half, mid + half, point, error);
            let admitted = candidate.clone().admit();
            prop_assert_eq!(
                admitted.as_ref().map(|admitted| admitted.net()).map_err(Clone::clone),
                candidate.priced().admit(candidate.edge())
            );
            if let Ok(admitted) = admitted {
                prop_assert_eq!(admitted.net(), candidate.net());
                let bar = admitted.bar();
                prop_assert!(bar.clears(admitted.net(), admitted.mid()));
                if bar.hundredths() < i32::MAX {
                    prop_assert!(!Threshold(bar.hundredths() + 1).clears(admitted.net(), admitted.mid()));
                }
            }
        }
    }
}
