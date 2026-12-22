//! Forecast specification identity for drift: which pinned model, horizon, and calibration slope a playbook or
//! session traded, or why none uniquely keys it.

use std::collections::BTreeSet;
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use crate::common::decision::CalibrationSlope;
use crate::common::learning::registry::ModelKey;
use crate::common::playbook::Playbook;

/// What identifies one forecast configuration across sessions: its pinned model version, its horizon in seconds, and
/// its calibration slope, so recalibrating or changing horizon starts a fresh drift series.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DriftKey {
    model: ModelKey,
    horizon_seconds: NonZeroU32,
    calibration_slope: CalibrationSlope,
}

impl DriftKey {
    pub fn new(
        model: ModelKey,
        horizon_seconds: NonZeroU32,
        calibration_slope: CalibrationSlope,
    ) -> Self {
        Self {
            model,
            horizon_seconds,
            calibration_slope,
        }
    }

    pub fn model(&self) -> &ModelKey {
        &self.model
    }

    pub fn horizon_seconds(&self) -> NonZeroU32 {
        self.horizon_seconds
    }

    pub fn calibration_slope(&self) -> CalibrationSlope {
        self.calibration_slope
    }

    /// The distinct forecast specifications read by `playbook`'s entries, ignoring unused model pins.
    pub(crate) fn of_playbook(playbook: &Playbook) -> BTreeSet<Self> {
        playbook
            .forecast_specifications()
            .into_iter()
            .map(|(model, horizon_seconds, calibration_slope)| {
                Self::new(model, horizon_seconds, calibration_slope)
            })
            .collect()
    }
}

/// Two or more distinct forecast specifications present in one playbook or session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "BTreeSet<DriftKey>", into = "BTreeSet<DriftKey>")]
pub struct MultipleModels(BTreeSet<DriftKey>);

/// Refusal to construct `MultipleModels` from fewer than two distinct specifications, with the count offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("multiple forecast specifications requires at least two, got {count}")]
pub struct MultipleModelsRefusal {
    pub count: usize,
}

impl MultipleModels {
    pub fn new(models: BTreeSet<DriftKey>) -> Result<Self, MultipleModelsRefusal> {
        match models.len() >= 2 {
            true => Ok(Self(models)),
            false => Err(MultipleModelsRefusal {
                count: models.len(),
            }),
        }
    }

    pub fn models(&self) -> &BTreeSet<DriftKey> {
        &self.0
    }
}

impl TryFrom<BTreeSet<DriftKey>> for MultipleModels {
    type Error = MultipleModelsRefusal;

    fn try_from(models: BTreeSet<DriftKey>) -> Result<Self, Self::Error> {
        Self::new(models)
    }
}

impl From<MultipleModels> for BTreeSet<DriftKey> {
    fn from(multiple: MultipleModels) -> Self {
        multiple.0
    }
}

/// Why a session or playbook carries no single forecast specification for drift.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum DriftUnkeyed {
    /// No entry of the playbook trades a forecast (flat or noise only).
    Unforecast,
    /// More than one forecast specification was present.
    MultipleModels { models: MultipleModels },
    /// No `playbook_read` record was found for the runs that traded.
    PlaybookAbsent,
    /// A `playbook_read` record failed to parse as a playbook.
    PlaybookUnreadable,
}

/// The forecast specification a session's drift read belongs to, or why the session is keyed to none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DriftModel {
    Keyed { key: DriftKey },
    Unkeyed { unkeyed: DriftUnkeyed },
}

impl DriftModel {
    /// Classifies a set of distinct forecast specifications: none is `Unforecast`, one is `Keyed`, and two or more
    /// are `MultipleModels`.
    pub fn of(keys: BTreeSet<DriftKey>) -> Self {
        match keys.len() {
            0 => Self::Unkeyed {
                unkeyed: DriftUnkeyed::Unforecast,
            },
            1 => Self::Keyed {
                key: keys.into_iter().next().expect("one key present"),
            },
            2.. => Self::Unkeyed {
                unkeyed: DriftUnkeyed::MultipleModels {
                    models: MultipleModels::new(keys).expect("at least two keys present"),
                },
            },
        }
    }

    /// Classifies the forecast specifications read by `playbook`'s entries, ignoring unused model pins.
    pub fn of_playbook(playbook: &Playbook) -> Self {
        Self::of(DriftKey::of_playbook(playbook))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::learning::registry::ModelName;

    fn key(name: &str, version: u32, horizon: u32, slope: f64) -> DriftKey {
        DriftKey::new(
            ModelKey::new(
                ModelName::new(name).unwrap(),
                NonZeroU32::new(version).unwrap(),
            ),
            NonZeroU32::new(horizon).unwrap(),
            CalibrationSlope::new(slope).unwrap(),
        )
    }

    /// `DriftKey` validates model, horizon, and calibration slope on deserialization, distinguishes horizon and
    /// calibration slope in equality and ordering, and refuses unknown fields.
    #[test]
    fn test_drift_key_validates_orders_and_separates_horizon_and_slope() {
        let base = key("short_ridge", 1, 300, 0.5);
        let recalibrated = key("short_ridge", 1, 300, 0.75);
        let longer_horizon = key("short_ridge", 1, 900, 0.5);
        assert_ne!(base, recalibrated);
        assert_ne!(base, longer_horizon);
        assert!(base < recalibrated);
        assert!(recalibrated < longer_horizon);
        assert_eq!(base.horizon_seconds().get(), 300);
        assert_eq!(base.calibration_slope().get(), 0.5);

        let written = serde_json::to_value(&base).unwrap();
        assert_eq!(
            written,
            serde_json::json!({
                "model": {"name": "short_ridge", "version": 1},
                "horizon_seconds": 300,
                "calibration_slope": 0.5,
            })
        );
        assert_eq!(serde_json::from_value::<DriftKey>(written).unwrap(), base);

        for invalid in [
            r#"{"model":{"name":"short_ridge","version":1},"horizon_seconds":0,"calibration_slope":0.5}"#,
            r#"{"model":{"name":"short_ridge","version":1},"horizon_seconds":300,"calibration_slope":-0.1}"#,
            r#"{"model":{"name":"Invalid","version":1},"horizon_seconds":300,"calibration_slope":0.5}"#,
            r#"{"model":{"name":"short_ridge","version":1},"horizon_seconds":300,"calibration_slope":0.5,"extra":1}"#,
        ] {
            assert!(
                serde_json::from_str::<DriftKey>(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    /// `MultipleModels` requires at least two distinct keys in Rust and on deserialization.
    #[test]
    fn test_multiple_models_refuses_fewer_than_two_keys() {
        let first = key("short_ridge", 1, 300, 0.5);
        let second = key("long_ridge", 1, 300, 0.5);
        assert_eq!(
            MultipleModels::new(BTreeSet::new()),
            Err(MultipleModelsRefusal { count: 0 })
        );
        assert_eq!(
            MultipleModels::new(BTreeSet::from([first.clone()])),
            Err(MultipleModelsRefusal { count: 1 })
        );
        assert!(serde_json::from_str::<MultipleModels>("[]").is_err());
        let singleton = serde_json::to_string(&vec![&first]).unwrap();
        assert!(serde_json::from_str::<MultipleModels>(&singleton).is_err());

        let both = MultipleModels::new(BTreeSet::from([first.clone(), second.clone()])).unwrap();
        assert_eq!(both.models().len(), 2);
        let round_trip: MultipleModels =
            serde_json::from_value(serde_json::to_value(&both).unwrap()).unwrap();
        assert_eq!(round_trip, both);
    }

    /// `DriftModel::of` classifies 0, 1, and 2+ keys into `Unforecast`, `Keyed`, and `MultipleModels`, and every
    /// variant round-trips cleanly through JSON.
    #[test]
    fn test_drift_model_of_classifies_counts_and_round_trips_all_variants() {
        let first = key("short_ridge", 1, 300, 0.5);
        let second = key("short_ridge", 1, 300, 0.75);
        assert_eq!(
            DriftModel::of(BTreeSet::new()),
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::Unforecast,
            }
        );
        assert_eq!(
            DriftModel::of(BTreeSet::from([first.clone()])),
            DriftModel::Keyed { key: first.clone() }
        );
        let multiple = DriftModel::of(BTreeSet::from([first.clone(), second.clone()]));
        assert_eq!(
            multiple,
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::MultipleModels {
                    models: MultipleModels::new(BTreeSet::from([first.clone(), second])).unwrap(),
                },
            }
        );
        for model in [
            DriftModel::Keyed { key: first },
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::Unforecast,
            },
            multiple,
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::PlaybookAbsent,
            },
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::PlaybookUnreadable,
            },
        ] {
            let written = serde_json::to_value(&model).unwrap();
            assert_eq!(
                serde_json::from_value::<DriftModel>(written).unwrap(),
                model
            );
        }
    }
}
