//! The price a leg moves against itself as it grows, charged beside its cost per share: a coefficient on the square
//! root of its shares, unfitted until live fills read it, and the one sum of a leg's cost on its shares.

use serde::{Deserialize, Serialize};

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
        error: ImpactCoefficient,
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

impl Impact {
    /// The impact a leg of `shares` is charged at the coefficient's point, in `Cash` units; nothing while unfitted.
    pub fn point_on(self, shares: Shares) -> i128 {
        match self {
            Self::Unfitted { .. } => 0,
            Self::Fitted { form, point, .. } => on(form, point, shares),
        }
    }

    /// The impact a leg of `shares` is charged at the coefficient's error, in `Cash` units; nothing while unfitted.
    pub fn error_on(self, shares: Shares) -> i128 {
        match self {
            Self::Unfitted { .. } => 0,
            Self::Fitted { form, error, .. } => on(form, error, shares),
        }
    }
}

/// `coefficient` on `shares` in `form`, in `Cash` units, the root rounded up so impact is never under-charged.
fn on(form: ImpactForm, coefficient: ImpactCoefficient, shares: Shares) -> i128 {
    match form {
        ImpactForm::SquareRoot => {
            let units = shares.units();
            let root = units.isqrt() + u64::from(units.isqrt().pow(2) < units);
            // A dollar per root share on `units` millionths of a share is root(units) / 1e3 dollars.
            let per_root_unit = i128::from(SHARE_SCALE.isqrt());
            i128::from(coefficient.millionths()) * i128::from(root) * per_root_unit
        }
    }
}

/// A leg's cost on `shares`: `per_share` on every share plus `impact` already charged at its size, in `Cash` units.
pub fn leg_cost(per_share: PerShare, shares: Shares, impact: i128) -> i128 {
    i128::from(per_share.millionths()) * i128::from(shares.units()) + impact
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// An unfitted impact charges every leg exactly its cost per share on its shares.
    #[kani::proof]
    fn an_unfitted_impact_leaves_the_linear_cost() {
        let per_share = PerShare::from_millionths(kani::any());
        kani::assume(per_share.is_ok());
        let per_share = per_share.expect("assumed valid");
        let shares = Shares::from_units(kani::any());
        let impact = Impact::default();
        assert_eq!(
            leg_cost(per_share, shares, impact.point_on(shares)),
            i128::from(per_share.millionths()) * i128::from(shares.units())
        );
        assert_eq!(impact.error_on(shares), 0);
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
            error: ImpactCoefficient::from_millionths(error).unwrap(),
        }
    }

    proptest! {
        /// Unfitted, a leg's cost is its cost per share on its shares, for every count of shares.
        #[test]
        fn test_an_unfitted_impact_leaves_every_leg_its_linear_cost(
            millionths in -10_000_000i64..10_000_000,
            units in 0u64..u64::MAX / 2,
        ) {
            let (per_share, shares) = (PerShare::from_millionths(millionths).unwrap(), Shares::from_units(units));
            let impact = Impact::default();
            prop_assert_eq!(
                leg_cost(per_share, shares, impact.point_on(shares)),
                i128::from(millionths) * i128::from(units)
            );
            prop_assert_eq!(impact.error_on(shares), 0);
        }
    }

    /// A fitted coefficient charges a leg on the square root of its shares: four times the shares cost twice the
    /// impact, and a part share's root rounds up.
    #[test]
    fn test_a_fitted_impact_grows_with_the_root_of_the_shares() {
        // A tenth of a cent per root share: 100 shares are $0.01 and 400 shares $0.02, in trillionths of a dollar.
        let impact = fitted(1_000, 250);
        let (hundred, four_hundred) = (Shares::whole(100).unwrap(), Shares::whole(400).unwrap());
        assert_eq!(impact.point_on(hundred), 10_000_000_000);
        assert_eq!(impact.point_on(four_hundred), 20_000_000_000);
        assert_eq!(impact.error_on(hundred), 2_500_000_000);
        // Two millionths of a share has a root of 1.41 thousandths, charged as two.
        assert_eq!(impact.point_on(Shares::from_units(2)), 2_000_000);
        assert_eq!(
            leg_cost(
                PerShare::from_millionths(5_000).unwrap(),
                hundred,
                impact.point_on(hundred)
            ),
            510_000_000_000
        );
    }

    #[test]
    fn test_a_negative_coefficient_is_refused() {
        assert_eq!(
            ImpactCoefficient::from_millionths(-1),
            Err(ImpactRefusal { millionths: -1 })
        );
        assert!(serde_json::from_str::<ImpactCoefficient>("-1").is_err());
        assert_eq!(
            ImpactCoefficient::from_millionths(0).unwrap().millionths(),
            0
        );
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
        assert_eq!(
            serde_json::to_string(&Impact::default()).unwrap(),
            r#"{"unfitted":{"cause":"no_live_fills"}}"#
        );
    }
}
