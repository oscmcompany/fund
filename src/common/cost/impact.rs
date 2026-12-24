//! The price a leg moves against itself as it grows, charged beside its cost per share: a coefficient on the square
//! root of its shares, unfitted until live fills read it, and the one sum of a leg's cost on its shares.

use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::cost::PerShare;
use crate::common::market::{SHARE_SCALE, Shares};

/// The shape impact grows in with a leg's size; a second shape is a new variant every reader must handle.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ImpactForm {
    SquareRoot,
}

/// A non-negative impact coefficient in millionths of a dollar per square-root share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "i64", into = "i64")]
pub struct ImpactCoefficient(i64);

/// An impact coefficient refused for being negative, with the value offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{millionths} millionths of a dollar per square-root share is a negative impact")]
pub struct ImpactRefusal {
    pub millionths: i64,
}

impl ImpactCoefficient {
    pub fn from_millionths(millionths: i64) -> Result<Self, ImpactRefusal> {
        match millionths >= 0 {
            true => Ok(Self(millionths)),
            false => Err(ImpactRefusal { millionths }),
        }
    }

    pub fn millionths(self) -> i64 {
        self.0
    }
}

impl TryFrom<i64> for ImpactCoefficient {
    type Error = ImpactRefusal;

    fn try_from(millionths: i64) -> Result<Self, Self::Error> {
        Self::from_millionths(millionths)
    }
}

impl From<ImpactCoefficient> for i64 {
    fn from(coefficient: ImpactCoefficient) -> Self {
        coefficient.0
    }
}

/// A positive impact error in millionths of a dollar per square-root share; zero would claim a coefficient known
/// exactly, which no fit over finitely many fills reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "i64", into = "i64")]
pub struct ImpactError(ImpactCoefficient);

/// An impact error refused for not being positive, with the value offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{millionths} millionths of a dollar per square-root share is not a positive impact error")]
pub struct ImpactErrorRefusal {
    pub millionths: i64,
}

impl ImpactError {
    pub fn from_millionths(millionths: i64) -> Result<Self, ImpactErrorRefusal> {
        match millionths > 0 {
            true => Ok(Self(ImpactCoefficient(millionths))),
            false => Err(ImpactErrorRefusal { millionths }),
        }
    }

    pub fn millionths(self) -> i64 {
        self.0.millionths()
    }
}

impl TryFrom<i64> for ImpactError {
    type Error = ImpactErrorRefusal;

    fn try_from(millionths: i64) -> Result<Self, Self::Error> {
        Self::from_millionths(millionths)
    }
}

impl From<ImpactError> for i64 {
    fn from(error: ImpactError) -> Self {
        error.millionths()
    }
}

/// Why no impact coefficient is read.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ImpactUnfitted {
    /// Paper fills carry no impact, so the coefficient waits on live fills to read it against.
    NoLiveFills,
}

/// The impact a leg is charged: unfitted with its cause, or a fitted coefficient in its form with its error, carried
/// as a cost estimate's is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Impact {
    Unfitted {
        cause: ImpactUnfitted,
    },
    Fitted {
        form: ImpactForm,
        point: ImpactCoefficient,
        error: ImpactError,
    },
}

/// Unfitted, since no live fill has read a coefficient.
impl Default for Impact {
    fn default() -> Self {
        Self::Unfitted {
            cause: ImpactUnfitted::NoLiveFills,
        }
    }
}

/// Which of an impact's terms a leg is charged: its point, for a net, or its error, for a floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImpactTerm {
    Point,
    Error,
}

impl Impact {
    /// The impact a leg of `shares` is charged at `term`; nothing while unfitted.
    pub fn on(self, term: ImpactTerm, shares: Shares) -> Cash {
        match (self, term) {
            (Self::Unfitted { .. }, ImpactTerm::Point | ImpactTerm::Error) => Cash::default(),
            (Self::Fitted { form, point, .. }, ImpactTerm::Point) => charged(form, point, shares),
            (Self::Fitted { form, error, .. }, ImpactTerm::Error) => charged(form, error.0, shares),
        }
    }
}

// A millionth of a share has a root of a thousandth of a root share only because the scale is a perfect square.
const _: () = assert!(SHARE_SCALE.isqrt().pow(2) == SHARE_SCALE);

/// `coefficient` on `shares` in `form`, the root rounded up so impact is never under-charged.
fn charged(form: ImpactForm, coefficient: ImpactCoefficient, shares: Shares) -> Cash {
    match form {
        ImpactForm::SquareRoot => {
            let units = shares.units();
            let root = units.isqrt() + u64::from(units.isqrt().pow(2) < units);
            on_root(coefficient.millionths(), root)
        }
    }
}

/// A coefficient of `millionths` a root share on `root`, the rounded-up root of a leg's millionths of a share, in `Cash`.
fn on_root(millionths: i64, root: u64) -> Cash {
    // A dollar per root share on `units` millionths of a share is root(units) / 1e3 dollars.
    let per_root_unit = i128::from(SHARE_SCALE.isqrt());
    Cash::from_units(i128::from(millionths) * i128::from(root) * per_root_unit)
}

/// A leg's cost on `shares`: `per_share` on every share plus `impact`'s `term` at their size, the one sum of a leg's
/// cost on its shares.
pub fn leg_cost(per_share: PerShare, shares: Shares, impact: Impact, term: ImpactTerm) -> Cash {
    Cash::from_units(
        i128::from(per_share.millionths()) * i128::from(shares.units())
            + impact.on(term, shares).units(),
    )
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_per_share() -> PerShare {
        let per_share = PerShare::from_millionths(kani::any());
        kani::assume(per_share.is_ok());
        per_share.expect("assumed valid")
    }

    /// Unfitted, any amount a share on any count of shares is exact: the product, signed as the amount is.
    #[kani::proof]
    fn an_unfitted_leg_cost_is_the_exact_linear_cost() {
        let (per_share, shares) = (any_per_share(), Shares::from_units(kani::any()));
        for term in [ImpactTerm::Point, ImpactTerm::Error] {
            let cost = leg_cost(per_share, shares, Impact::default(), term);
            assert_eq!(
                cost.units(),
                i128::from(per_share.millionths()) * i128::from(shares.units())
            );
            assert!(cost.units().signum() * i128::from(per_share.millionths()).signum() >= 0);
        }
    }

    /// A fitted impact never overflows and is never negative: any non-negative coefficient on any root a share count
    /// can have, at most 2^32, is charged exactly their product in `Cash`; the root itself is the property tests'.
    #[kani::proof]
    fn a_fitted_impact_charges_its_coefficient_on_its_root_exactly() {
        let coefficient = ImpactCoefficient::from_millionths(kani::any());
        kani::assume(coefficient.is_ok());
        let millionths = coefficient.expect("assumed valid").millionths();
        let root: u64 = kani::any();
        kani::assume(root <= 1 << 32);
        let charged = on_root(millionths, root).units();
        assert!(charged >= 0);
        assert_eq!(charged, i128::from(millionths) * i128::from(root) * 1_000);
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;

    fn fitted(point: i64, error: i64) -> Impact {
        Impact::Fitted {
            form: ImpactForm::SquareRoot,
            point: ImpactCoefficient::from_millionths(point).unwrap(),
            error: ImpactError::from_millionths(error).unwrap(),
        }
    }

    /// The point a coefficient of `millionths` charges `units` millionths of a share, in `Cash` units.
    fn point(millionths: i64, units: u64) -> i128 {
        fitted(millionths, 1)
            .on(ImpactTerm::Point, Shares::from_units(units))
            .units()
    }

    proptest! {
        /// Unfitted, a leg's cost is its cost per share on its shares at either term, for every count of shares.
        #[test]
        fn test_an_unfitted_impact_leaves_every_leg_its_linear_cost(
            millionths in -10_000_000i64..10_000_000,
            units in 0u64..u64::MAX / 2,
        ) {
            let (per_share, shares) = (PerShare::from_millionths(millionths).unwrap(), Shares::from_units(units));
            for term in [ImpactTerm::Point, ImpactTerm::Error] {
                prop_assert_eq!(
                    leg_cost(per_share, shares, Impact::default(), term).units(),
                    i128::from(millionths) * i128::from(units)
                );
            }
        }

        /// A fitted impact charges nothing on no shares and never less on more.
        #[test]
        fn test_a_fitted_impact_is_zero_at_no_shares_and_monotone(
            millionths in 1i64..1_000_000_000,
            low in 0u64..u64::MAX / 2,
            high in 0u64..u64::MAX / 2,
        ) {
            let (low, high) = (low.min(high), low.max(high));
            prop_assert_eq!(point(millionths, 0), 0);
            prop_assert!(point(millionths, low) <= point(millionths, high));
        }

        /// Splitting a leg in two never charges less impact than trading it whole, the rounded-up root included.
        #[test]
        fn test_a_fitted_impact_is_subadditive(
            millionths in 1i64..1_000_000_000,
            left in 0u64..u64::MAX / 4,
            right in 0u64..u64::MAX / 4,
        ) {
            prop_assert!(point(millionths, left + right) <= point(millionths, left) + point(millionths, right));
        }

        /// A coefficient `k` times larger charges exactly `k` times the impact.
        #[test]
        fn test_a_fitted_impact_is_linear_in_its_coefficient(
            millionths in 1i64..1_000_000,
            times in 0i64..1_000,
            units in 0u64..u64::MAX / 2,
        ) {
            prop_assert_eq!(point(times * millionths, units), i128::from(times) * point(millionths, units));
        }

        /// The charged root lies between the integer root and one above it, on the integer root exactly when the
        /// count of millionths is a perfect square.
        #[test]
        fn test_a_fitted_impact_rounds_its_root_up_by_less_than_one(
            millionths in 1i64..1_000_000_000,
            units in 0u64..u64::MAX / 2,
        ) {
            let per_root = i128::from(millionths) * 1_000;
            let floor = per_root * i128::from(units.isqrt());
            let charged = point(millionths, units);
            prop_assert!(floor <= charged && charged <= floor + per_root);
            prop_assert_eq!(charged == floor, units.isqrt().pow(2) == units);
        }
    }

    /// Every count of millionths up to ten thousand is charged no less than the count below it, so a perfect square,
    /// where the rounded-up root steps, is never charged above its successor.
    #[test]
    fn test_a_fitted_impact_never_falls_from_one_millionth_to_the_next() {
        for units in 0..10_000 {
            assert!(point(1_000, units) <= point(1_000, units + 1), "{units}");
        }
    }

    /// A fitted coefficient charges a leg on the square root of its shares: four times the shares cost twice the
    /// impact, and a part share's root rounds up.
    #[test]
    fn test_a_fitted_impact_grows_with_the_root_of_the_shares() {
        // A tenth of a cent per root share: 100 shares are $0.01 and 400 shares $0.02, in trillionths of a dollar.
        let impact = fitted(1_000, 250);
        let (hundred, four_hundred) = (Shares::whole(100).unwrap(), Shares::whole(400).unwrap());
        assert_eq!(
            impact.on(ImpactTerm::Point, hundred),
            Cash::from_units(10_000_000_000)
        );
        assert_eq!(
            impact.on(ImpactTerm::Point, four_hundred),
            Cash::from_units(20_000_000_000)
        );
        assert_eq!(
            impact.on(ImpactTerm::Error, hundred),
            Cash::from_units(2_500_000_000)
        );
        // Two millionths of a share has a root of 1.41 thousandths, charged as two.
        assert_eq!(point(1_000, 2), 2_000_000);
        let per_share = PerShare::from_millionths(5_000).unwrap();
        assert_eq!(
            leg_cost(per_share, hundred, impact, ImpactTerm::Point),
            Cash::from_units(510_000_000_000)
        );
        assert_eq!(
            leg_cost(per_share, hundred, impact, ImpactTerm::Error),
            Cash::from_units(502_500_000_000)
        );
    }

    #[test]
    fn test_a_negative_coefficient_and_a_zero_error_are_refused() {
        assert_eq!(
            ImpactCoefficient::from_millionths(-1),
            Err(ImpactRefusal { millionths: -1 })
        );
        assert!(serde_json::from_str::<ImpactCoefficient>("-1").is_err());
        assert_eq!(
            ImpactCoefficient::from_millionths(0).unwrap().millionths(),
            0
        );
        assert_eq!(
            ImpactError::from_millionths(0),
            Err(ImpactErrorRefusal { millionths: 0 })
        );
        assert!(serde_json::from_str::<ImpactError>("0").is_err());
        assert_eq!(ImpactError::from_millionths(1).unwrap().millionths(), 1);
    }

    /// An impact round-trips through its wire format, the form spelled as its column name.
    #[test]
    fn test_an_impact_round_trips_and_its_form_is_spelled_snake_case() {
        let forms: Vec<&str> = ImpactForm::iter().map(Into::into).collect();
        assert_eq!(forms, ["square_root"]);
        let causes: Vec<&str> = ImpactUnfitted::iter().map(Into::into).collect();
        assert_eq!(causes, ["no_live_fills"]);
        for cause in ImpactUnfitted::iter() {
            assert_eq!(cause.to_string().parse::<ImpactUnfitted>(), Ok(cause));
            assert_eq!(
                serde_json::to_string(&cause).unwrap(),
                format!("\"{cause}\"")
            );
        }
        assert_eq!(
            "square_root".parse::<ImpactForm>(),
            Ok(ImpactForm::SquareRoot)
        );
        let encoded = serde_json::to_string(&fitted(1_000, 250)).unwrap();
        assert_eq!(
            encoded,
            r#"{"fitted":{"form":"square_root","point":1000,"error":250}}"#
        );
        assert_eq!(
            serde_json::from_str::<Impact>(&encoded).unwrap(),
            fitted(1_000, 250)
        );
        assert!(
            serde_json::from_str::<Impact>(
                r#"{"fitted":{"form":"square_root","point":1000,"error":0}}"#
            )
            .is_err()
        );
        assert_eq!(
            serde_json::to_string(&Impact::default()).unwrap(),
            r#"{"unfitted":{"cause":"no_live_fills"}}"#
        );
    }
}
