//! A model's input recipe: how each input is derived from a read's features, spelled as the input's stored name so
//! the weights carry the recipe and its fitted cut-offs.

use std::fmt;
use std::str::FromStr;

use crate::common::fold::read::{Feature, Features};
use crate::common::learning::registry::{Inputs, InputsRefusal};

/// A magnitude a gate's absolute value must exceed, finite and non-negative.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Cutoff(f64);

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CutoffRefusal {
    #[error("a cut-off must be finite and non-negative, got {value}")]
    Invalid { value: f64 },
}

impl Cutoff {
    pub fn new(value: f64) -> Result<Self, CutoffRefusal> {
        match value.is_finite() && value >= 0.0 {
            // Adding zero turns -0 into 0, so a cut-off has one spelling.
            true => Ok(Self(value + 0.0)),
            false => Err(CutoffRefusal::Invalid { value }),
        }
    }

    pub fn value(self) -> f64 {
        self.0
    }

    fn passed_by(self, gate: f64) -> bool {
        gate.abs() > self.0
    }
}

/// One model input, derived from a read's features; an unmeasured feature makes the input missing.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Derivation {
    Raw(Feature),
    /// `value` where the gate's magnitude exceeds `beyond`, missing otherwise.
    Gated {
        value: Feature,
        gate: Feature,
        beyond: Cutoff,
    },
    /// One where the gate's magnitude exceeds `beyond`, zero otherwise.
    Flag {
        gate: Feature,
        beyond: Cutoff,
    },
    Product(Feature, Feature),
}

/// Why a stored input name does not spell a derivation.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum DerivationRefusal {
    #[error("`{name}` is not a feature or a derivation of features")]
    Malformed { name: String },
    #[error("`{column}` names no feature")]
    UnknownFeature { column: String },
    #[error("`{raw}` is not a number")]
    UnreadableCutoff { raw: String },
    #[error(transparent)]
    Cutoff(#[from] CutoffRefusal),
}

impl Derivation {
    fn value(self, features: &Features) -> f64 {
        let measured = |feature: Feature| features.get(feature).ok();
        let derived = match self {
            Self::Raw(feature) => measured(feature),
            Self::Gated {
                value,
                gate,
                beyond,
            } => measured(gate)
                .filter(|gate| beyond.passed_by(*gate))
                .and_then(|_| measured(value)),
            Self::Flag { gate, beyond } => {
                measured(gate).map(|gate| f64::from(u8::from(beyond.passed_by(gate))))
            }
            Self::Product(left, right) => measured(left)
                .zip(measured(right))
                .map(|(left, right)| left * right),
        };
        derived.unwrap_or(f64::NAN)
    }
}

impl fmt::Display for Derivation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Raw(feature) => write!(formatter, "{}", feature.column()),
            Self::Gated {
                value,
                gate,
                beyond,
            } => write!(
                formatter,
                "gated({},{},{})",
                value.column(),
                gate.column(),
                beyond.value()
            ),
            Self::Flag { gate, beyond } => {
                write!(formatter, "flag({},{})", gate.column(), beyond.value())
            }
            Self::Product(left, right) => {
                write!(formatter, "product({},{})", left.column(), right.column())
            }
        }
    }
}

impl FromStr for Derivation {
    type Err = DerivationRefusal;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        let feature = |column: &str| {
            Feature::from_column(column).ok_or_else(|| DerivationRefusal::UnknownFeature {
                column: column.to_string(),
            })
        };
        let cutoff = |raw: &str| {
            let value = raw
                .parse::<f64>()
                .map_err(|_| DerivationRefusal::UnreadableCutoff {
                    raw: raw.to_string(),
                })?;
            Ok::<_, DerivationRefusal>(Cutoff::new(value)?)
        };
        let malformed = || DerivationRefusal::Malformed {
            name: name.to_string(),
        };
        let Some((form, rest)) = name.split_once('(') else {
            return Ok(Self::Raw(feature(name)?));
        };
        let arguments = rest
            .strip_suffix(')')
            .ok_or_else(malformed)?
            .split(',')
            .collect::<Vec<_>>();
        let derivation = match (form, arguments.as_slice()) {
            ("gated", [value, gate, beyond]) => Self::Gated {
                value: feature(value)?,
                gate: feature(gate)?,
                beyond: cutoff(beyond)?,
            },
            ("flag", [gate, beyond]) => Self::Flag {
                gate: feature(gate)?,
                beyond: cutoff(beyond)?,
            },
            ("product", [left, right]) => Self::Product(feature(left)?, feature(right)?),
            (_, _) => return Err(malformed()),
        };
        // A cut-off spelled otherwise (`1.0`, `1e3`) would name an input the weights do not store.
        match derivation.to_string() == name {
            true => Ok(derivation),
            false => Err(malformed()),
        }
    }
}

/// A model's inputs in row order, whose names are the ones its weights store.
#[derive(Debug, Clone, PartialEq)]
pub struct Recipe(Vec<Derivation>);

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum RecipeRefusal {
    #[error(transparent)]
    Inputs(#[from] InputsRefusal),
    #[error("input {position}: {cause}")]
    Unparsed {
        position: usize,
        cause: DerivationRefusal,
    },
}

impl Recipe {
    /// Refused when empty or when two derivations share a name.
    pub fn new(derivations: Vec<Derivation>) -> Result<Self, RecipeRefusal> {
        let recipe = Self(derivations);
        recipe.names()?;
        Ok(recipe)
    }

    pub fn raw(features: &[Feature]) -> Result<Self, RecipeRefusal> {
        Self::new(features.iter().copied().map(Derivation::Raw).collect())
    }

    pub fn derivations(&self) -> &[Derivation] {
        &self.0
    }

    pub fn inputs(&self) -> Inputs {
        self.names().expect("names are checked at construction")
    }

    fn names(&self) -> Result<Inputs, InputsRefusal> {
        Inputs::try_from(self.0.iter().map(ToString::to_string).collect::<Vec<_>>())
    }

    /// Replaces `row` with each input's value in recipe order, `NaN` where an input is missing.
    pub fn row(&self, features: &Features, row: &mut Vec<f64>) {
        row.clear();
        row.extend(self.0.iter().map(|derivation| derivation.value(features)));
    }
}

impl TryFrom<&Inputs> for Recipe {
    type Error = RecipeRefusal;

    fn try_from(inputs: &Inputs) -> Result<Self, Self::Error> {
        let derivations = inputs
            .names()
            .iter()
            .enumerate()
            .map(|(position, name)| {
                name.parse()
                    .map_err(|cause| RecipeRefusal::Unparsed { position, cause })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::new(derivations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::fold::read::Unmeasured;
    use proptest::prelude::*;

    const VALUE: Feature = Feature::QuoteImbalance;
    const GATE: Feature = Feature::MicropriceOffset;

    fn features(value: Option<f64>, gate: Option<f64>) -> Features {
        Features::measure(|feature| {
            [(VALUE, value), (GATE, gate)]
                .into_iter()
                .find(|(named, _)| *named == feature)
                .and_then(|(_, reading)| reading)
                .ok_or(Unmeasured::ZeroDenominator)
        })
    }

    fn row(recipe: &Recipe, features: &Features) -> Vec<f64> {
        let mut row = vec![99.0];
        recipe.row(features, &mut row);
        row
    }

    fn cutoff(value: f64) -> Cutoff {
        Cutoff::new(value).unwrap()
    }

    fn derivation() -> impl Strategy<Value = Derivation> {
        let feature = proptest::sample::select(Feature::all().to_vec());
        let beyond = (0.0..1e6_f64).prop_map(cutoff);
        prop_oneof![
            feature.clone().prop_map(Derivation::Raw),
            (feature.clone(), feature.clone(), beyond.clone()).prop_map(|(value, gate, beyond)| {
                Derivation::Gated {
                    value,
                    gate,
                    beyond,
                }
            }),
            (feature.clone(), beyond).prop_map(|(gate, beyond)| Derivation::Flag { gate, beyond }),
            (feature.clone(), feature).prop_map(|(left, right)| Derivation::Product(left, right)),
        ]
    }

    proptest! {
        #[test]
        fn test_a_derivation_reads_back_from_its_name(derivation in derivation()) {
            prop_assert_eq!(derivation.to_string().parse::<Derivation>(), Ok(derivation));
        }
    }

    #[test]
    fn test_names_spell_each_derivation() {
        let recipe = Recipe::new(vec![
            Derivation::Raw(VALUE),
            Derivation::Gated {
                value: VALUE,
                gate: GATE,
                beyond: cutoff(4.0),
            },
            Derivation::Flag {
                gate: GATE,
                beyond: cutoff(0.5),
            },
            Derivation::Product(VALUE, GATE),
        ])
        .unwrap();
        assert_eq!(
            recipe.inputs().names(),
            [
                "quote_imbalance",
                "gated(quote_imbalance,microprice_offset,4)",
                "flag(microprice_offset,0.5)",
                "product(quote_imbalance,microprice_offset)",
            ]
        );
        assert_eq!(Recipe::try_from(&recipe.inputs()), Ok(recipe));
        let negative_zero = Derivation::Flag {
            gate: GATE,
            beyond: cutoff(-0.0),
        };
        assert_eq!(negative_zero.to_string(), "flag(microprice_offset,0)");
    }

    #[test]
    fn test_a_gate_fires_only_past_its_cut_off_in_either_direction() {
        let recipe = Recipe::new(vec![
            Derivation::Gated {
                value: VALUE,
                gate: GATE,
                beyond: cutoff(4.0),
            },
            Derivation::Flag {
                gate: GATE,
                beyond: cutoff(4.0),
            },
        ])
        .unwrap();
        let at = row(&recipe, &features(Some(0.25), Some(4.0)));
        assert!(at[0].is_nan(), "{at:?}");
        assert_eq!(at[1], 0.0);
        assert_eq!(row(&recipe, &features(Some(0.25), Some(4.5))), [0.25, 1.0]);
        assert_eq!(row(&recipe, &features(Some(0.25), Some(-4.5))), [0.25, 1.0]);
    }

    #[test]
    fn test_an_unmeasured_feature_makes_its_derivations_missing() {
        let recipe = Recipe::new(vec![
            Derivation::Raw(VALUE),
            Derivation::Gated {
                value: VALUE,
                gate: GATE,
                beyond: cutoff(1.0),
            },
            Derivation::Flag {
                gate: GATE,
                beyond: cutoff(1.0),
            },
            Derivation::Product(VALUE, GATE),
        ])
        .unwrap();
        let gate_unmeasured = row(&recipe, &features(Some(3.0), None));
        assert_eq!(gate_unmeasured[0], 3.0);
        assert!(
            gate_unmeasured[1..].iter().all(|value| value.is_nan()),
            "{gate_unmeasured:?}"
        );
        let value_unmeasured = row(&recipe, &features(None, Some(2.0)));
        assert!(value_unmeasured[0].is_nan() && value_unmeasured[1].is_nan());
        assert_eq!(value_unmeasured[2], 1.0);
        assert!(value_unmeasured[3].is_nan(), "{value_unmeasured:?}");
        assert_eq!(
            row(&recipe, &features(Some(3.0), Some(2.0))),
            [3.0, 3.0, 1.0, 6.0]
        );
    }

    #[test]
    fn test_unreadable_names_and_repeats_are_refused_with_their_cause() {
        let parse = |name: &str| name.parse::<Derivation>();
        assert_eq!(
            parse("gated(quote_imbalance,microprice_offset)"),
            Err(DerivationRefusal::Malformed {
                name: "gated(quote_imbalance,microprice_offset)".into()
            })
        );
        assert_eq!(
            parse("flag(nothing,1)"),
            Err(DerivationRefusal::UnknownFeature {
                column: "nothing".into()
            })
        );
        assert_eq!(
            parse("flag(quote_imbalance,wide)"),
            Err(DerivationRefusal::UnreadableCutoff { raw: "wide".into() })
        );
        assert_eq!(
            parse("flag(quote_imbalance,1.0)"),
            Err(DerivationRefusal::Malformed {
                name: "flag(quote_imbalance,1.0)".into()
            })
        );
        assert_eq!(
            parse("flag(quote_imbalance,-1)"),
            Err(DerivationRefusal::Cutoff(CutoffRefusal::Invalid {
                value: -1.0
            }))
        );
        assert_eq!(
            Recipe::raw(&[VALUE, VALUE]),
            Err(RecipeRefusal::Inputs(InputsRefusal::Repeated {
                name: "quote_imbalance".into(),
                first: 0,
                second: 1
            }))
        );
        let inputs = Inputs::new(&["quote_imbalance", "product(quote_imbalance)"]).unwrap();
        assert_eq!(
            Recipe::try_from(&inputs),
            Err(RecipeRefusal::Unparsed {
                position: 1,
                cause: DerivationRefusal::Malformed {
                    name: "product(quote_imbalance)".into()
                }
            })
        );
    }
}
