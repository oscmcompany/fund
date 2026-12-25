//! What the catalog records about a study: each dataset it read and each experiment it ran, with the inputs,
//! outputs and machine behind them, so past work can be found and read back rather than redone blind.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::common::journal::SinceSchema;
use crate::common::laboratory::blocks::Coarsening;
use crate::common::laboratory::dataset::Fingerprint;
use crate::common::laboratory::estimate::Estimate;
use crate::common::laboratory::sharpe::IndexReading;
use crate::common::laboratory::verdict::Checks;

/// Free text naming what a study is about, for searching the catalog; it gates nothing, and `check-families` keys a
/// family on it only beside the question the experiment was read for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Label(String);

/// The machine a study ran on: hostname, architecture, operating system and core count, any of which can change how a
/// result reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "MachineFields")]
pub struct Machine {
    hostname: String,
    architecture: String,
    operating_system: String,
    cores: NonZeroU32,
}

#[derive(Deserialize)]
struct MachineFields {
    hostname: String,
    architecture: String,
    operating_system: String,
    cores: NonZeroU32,
}

impl TryFrom<MachineFields> for Machine {
    type Error = ExperimentRefusal;

    fn try_from(fields: MachineFields) -> Result<Self, Self::Error> {
        Self::new(
            fields.hostname,
            fields.architecture,
            fields.operating_system,
            fields.cores,
        )
    }
}

/// Milliseconds since a study opened, measured on the study's monotonic clock and stored as a count so a pure module
/// holds no clock type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Elapsed(u64);

impl Elapsed {
    pub fn from_milliseconds(milliseconds: u64) -> Self {
        Self(milliseconds)
    }

    pub fn milliseconds(self) -> u64 {
        self.0
    }
}

/// The name of a setting, estimate or metric; validated wherever it is built, deserialization included.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Name(String);

/// A metric's value, finite by construction since JSON holds no NaN or infinity.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "f64", into = "f64")]
pub struct Metric(f64);

/// A metric value that is not finite, with the value.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
#[error("{value} is not finite")]
pub struct NotFinite {
    value: f64,
}

impl Metric {
    pub fn new(value: f64) -> Result<Self, NotFinite> {
        match value.is_finite() {
            true => Ok(Self(value)),
            false => Err(NotFinite { value }),
        }
    }

    pub fn value(self) -> f64 {
        self.0
    }
}

impl TryFrom<f64> for Metric {
    type Error = NotFinite;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Metric> for f64 {
    fn from(metric: Metric) -> Self {
        metric.0
    }
}

/// One experiment's settings by name, kept as strings so two runs tried the same variant exactly when their settings
/// are equal.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Parameters(BTreeMap<Name, String>);

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ExperimentRefusal {
    #[error("a study needs a label")]
    BlankLabel,
    #[error("a machine needs a hostname, an architecture and an operating system")]
    BlankMachine,
    /// Text with a line break would split a catalog line.
    #[error("{text:?} holds a line break")]
    LineBreak { text: String },
    #[error("a parameter, estimate or metric needs a name")]
    BlankName,
    /// A parameter, estimate or metric named twice, where keeping either value would hide the other.
    #[error("{name} is named twice")]
    Duplicate { name: String },
    /// JSON has no NaN or infinity, so a metric that is neither finite nor absent cannot be journaled.
    #[error("metric {metric} is {value}, which is not finite")]
    NotFinite { metric: String, value: f64 },
    #[error("a question, scope, reopen condition or cause needs text")]
    BlankStatement,
    #[error("{undefined} undefined exceeds a population of {population}")]
    UndefinedExceedsPopulation { undefined: u64, population: u64 },
}

pub(super) fn text(raw: String, blank: ExperimentRefusal) -> Result<String, ExperimentRefusal> {
    match (raw.trim().is_empty(), raw.contains(['\n', '\r'])) {
        (true, _) => Err(blank),
        (false, true) => Err(ExperimentRefusal::LineBreak { text: raw }),
        (false, false) => Ok(raw),
    }
}

impl Label {
    pub fn new(raw: impl Into<String>) -> Result<Self, ExperimentRefusal> {
        text(raw.into(), ExperimentRefusal::BlankLabel).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Machine {
    pub fn new(
        hostname: impl Into<String>,
        architecture: impl Into<String>,
        operating_system: impl Into<String>,
        cores: NonZeroU32,
    ) -> Result<Self, ExperimentRefusal> {
        let field = |raw: String| text(raw.trim().to_string(), ExperimentRefusal::BlankMachine);
        Ok(Self {
            hostname: field(hostname.into())?,
            architecture: field(architecture.into())?,
            operating_system: field(operating_system.into())?,
            cores,
        })
    }

    pub fn hostname(&self) -> &str {
        &self.hostname
    }

    pub fn architecture(&self) -> &str {
        &self.architecture
    }

    pub fn operating_system(&self) -> &str {
        &self.operating_system
    }

    pub fn cores(&self) -> NonZeroU32 {
        self.cores
    }
}

impl Name {
    pub fn new(raw: impl Into<String>) -> Result<Self, ExperimentRefusal> {
        text(raw.into(), ExperimentRefusal::BlankName).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// So a map keyed by `Name` is indexed by a plain `&str`.
impl Borrow<str> for Name {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl Parameters {
    pub fn new<Setting: Into<String>, Value: Into<String>>(
        settings: impl IntoIterator<Item = (Setting, Value)>,
    ) -> Result<Self, ExperimentRefusal> {
        let mut held = BTreeMap::new();
        for (name, value) in settings {
            let name = Name::new(name)?;
            if held.contains_key(&name) {
                return Err(ExperimentRefusal::Duplicate { name: name.0 });
            }
            held.insert(name, value.into());
        }
        Ok(Self(held))
    }

    pub fn settings(&self) -> &BTreeMap<Name, String> {
        &self.0
    }
}

macro_rules! string_conversions {
    ($type:ty, $inner:ty) => {
        impl TryFrom<$inner> for $type {
            type Error = ExperimentRefusal;

            fn try_from(raw: $inner) -> Result<Self, Self::Error> {
                Self::new(raw)
            }
        }

        impl From<$type> for $inner {
            fn from(value: $type) -> Self {
                value.0
            }
        }
    };
}

string_conversions!(Label, String);
string_conversions!(Name, String);

/// A loader read `fingerprint` for the study `label` names, on `machine`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DatasetRead {
    label: Label,
    machine: Machine,
    fingerprint: Fingerprint,
}

impl DatasetRead {
    pub fn new(label: Label, machine: Machine, fingerprint: Fingerprint) -> Self {
        Self {
            label,
            machine,
            fingerprint,
        }
    }

    pub fn label(&self) -> &Label {
        &self.label
    }

    pub fn machine(&self) -> &Machine {
        &self.machine
    }

    pub fn fingerprint(&self) -> &Fingerprint {
        &self.fingerprint
    }
}

/// One experiment: its inputs (settings and the data read), its outputs (named estimates and metrics), and where
/// and how long into its study it ran. The run and commit are on the record that carries it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExperimentRan {
    label: Label,
    machine: Machine,
    parameters: Parameters,
    fingerprints: Vec<Fingerprint>,
    estimates: BTreeMap<Name, Estimate>,
    metrics: BTreeMap<Name, Metric>,
    /// Cumulative from the study's opening, not this experiment's own time, which is the difference from the
    /// experiment recorded before it.
    since_opened: Elapsed,
    /// `None` on records journaled before studies captured their source.
    #[serde(default)]
    source_digest: Option<SourceDigest>,
    /// `None` when the study reported no checks, as every record before checks existed.
    #[serde(default)]
    checks: Option<Checks>,
    /// Empty on every record journaled before coarsenings existed.
    #[serde(default)]
    coarsenings: BTreeMap<Name, Coarsening>,
    /// `None` when the study set nothing beside the index, as every record before comparisons were gated.
    #[serde(default)]
    index: Option<IndexReading>,
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    behaviour: SinceSchema<Behaviour>,
}

/// The SHA-256 of an experiment's estimates, metrics and reading beside the index as JSON, exact rather than rounded, so
/// `check-families` counts a bit-identical re-run once and any change anew. Checks and coarsenings are left out, so
/// experiments differing only there count as one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Behaviour(SourceDigest);

impl Behaviour {
    fn of(
        estimates: &BTreeMap<Name, Estimate>,
        metrics: &BTreeMap<Name, Metric>,
        index: Option<&IndexReading>,
    ) -> Self {
        let encoded = serde_json::to_vec(&(estimates, metrics, index))
            .expect("named estimates, metrics and the index reading serialize");
        let hexadecimal: String = Sha256::digest(encoded)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Self(SourceDigest::new(&hexadecimal).expect("a SHA-256 is 64 lowercase hexadecimal digits"))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl TryFrom<String> for Behaviour {
    type Error = SourceDigestRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        SourceDigest::new(&raw).map(Self)
    }
}

impl From<Behaviour> for String {
    fn from(behaviour: Behaviour) -> Self {
        behaviour.0.into()
    }
}

/// The SHA-256 of a study's captured source as 64 lowercase hexadecimal digits, which keys the object holding it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SourceDigest(String);

/// Why a source digest was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SourceDigestRefusal {
    #[error("`{raw}` is not 64 lowercase hexadecimal digits")]
    Malformed { raw: String },
}

impl SourceDigest {
    pub fn new(raw: &str) -> Result<Self, SourceDigestRefusal> {
        let hexadecimal = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
        if raw.len() == 64 && raw.bytes().all(hexadecimal) {
            Ok(Self(raw.to_string()))
        } else {
            Err(SourceDigestRefusal::Malformed {
                raw: raw.to_string(),
            })
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for SourceDigest {
    type Error = SourceDigestRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(&raw)
    }
}

impl From<SourceDigest> for String {
    fn from(digest: SourceDigest) -> Self {
        digest.0
    }
}

/// The outputs an experiment reports, kept apart from its inputs so a caller names each once.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outputs {
    estimates: BTreeMap<Name, Estimate>,
    metrics: BTreeMap<Name, Metric>,
    checks: Option<Checks>,
    coarsenings: BTreeMap<Name, Coarsening>,
    index: Option<IndexReading>,
}

impl Outputs {
    pub fn estimate(
        mut self,
        name: impl Into<String>,
        estimate: Estimate,
    ) -> Result<Self, ExperimentRefusal> {
        let name = Name::new(name)?;
        if self.estimates.contains_key(&name) {
            return Err(ExperimentRefusal::Duplicate { name: name.0 });
        }
        self.estimates.insert(name, estimate);
        Ok(self)
    }

    pub fn metric(
        mut self,
        name: impl Into<String>,
        value: f64,
    ) -> Result<Self, ExperimentRefusal> {
        let name = Name::new(name)?;
        let metric = match Metric::new(value) {
            Ok(metric) => metric,
            Err(NotFinite { value }) => {
                return Err(ExperimentRefusal::NotFinite {
                    metric: name.0,
                    value,
                });
            }
        };
        if self.metrics.contains_key(&name) {
            return Err(ExperimentRefusal::Duplicate { name: name.0 });
        }
        self.metrics.insert(name, metric);
        Ok(self)
    }

    pub fn coarsening(
        mut self,
        name: impl Into<String>,
        coarsening: Coarsening,
    ) -> Result<Self, ExperimentRefusal> {
        let name = Name::new(name)?;
        if self.coarsenings.contains_key(&name) {
            return Err(ExperimentRefusal::Duplicate { name: name.0 });
        }
        self.coarsenings.insert(name, coarsening);
        Ok(self)
    }

    /// Attaches the experiment's checks; refused a second time, since keeping either would hide the other.
    pub fn checks(mut self, checks: Checks) -> Result<Self, ExperimentRefusal> {
        match self.checks.replace(checks) {
            Some(..) => Err(ExperimentRefusal::Duplicate {
                name: "checks".to_string(),
            }),
            None => Ok(self),
        }
    }

    /// Attaches the result set beside the index; refused a second time, as checks are.
    pub fn index(mut self, index: IndexReading) -> Result<Self, ExperimentRefusal> {
        match self.index.replace(index) {
            Some(..) => Err(ExperimentRefusal::Duplicate {
                name: "index".to_string(),
            }),
            None => Ok(self),
        }
    }
}

impl ExperimentRan {
    pub fn new(
        label: Label,
        machine: Machine,
        parameters: Parameters,
        fingerprints: Vec<Fingerprint>,
        outputs: Outputs,
        since_opened: Elapsed,
        source_digest: SourceDigest,
    ) -> Self {
        let behaviour = Behaviour::of(&outputs.estimates, &outputs.metrics, outputs.index.as_ref());
        Self {
            label,
            machine,
            parameters,
            fingerprints,
            estimates: outputs.estimates,
            metrics: outputs.metrics,
            since_opened,
            source_digest: Some(source_digest),
            checks: outputs.checks,
            coarsenings: outputs.coarsenings,
            index: outputs.index,
            behaviour: SinceSchema::Recorded(behaviour),
        }
    }

    pub fn label(&self) -> &Label {
        &self.label
    }

    pub fn machine(&self) -> &Machine {
        &self.machine
    }

    pub fn parameters(&self) -> &Parameters {
        &self.parameters
    }

    pub fn fingerprints(&self) -> &[Fingerprint] {
        &self.fingerprints
    }

    pub fn estimates(&self) -> &BTreeMap<Name, Estimate> {
        &self.estimates
    }

    pub fn metrics(&self) -> &BTreeMap<Name, Metric> {
        &self.metrics
    }

    pub fn since_opened(&self) -> Elapsed {
        self.since_opened
    }

    pub fn source_digest(&self) -> Option<&SourceDigest> {
        self.source_digest.as_ref()
    }

    pub fn checks(&self) -> Option<&Checks> {
        self.checks.as_ref()
    }

    pub fn coarsenings(&self) -> &BTreeMap<Name, Coarsening> {
        &self.coarsenings
    }

    pub fn index(&self) -> Option<&IndexReading> {
        self.index.as_ref()
    }

    pub fn behaviour(&self) -> &SinceSchema<Behaviour> {
        &self.behaviour
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use proptest::prelude::*;

    use super::*;
    use crate::common::laboratory::blocks::{Observations, coarsen};
    use crate::common::laboratory::dataset::{DatasetLeg, PartitionRead};
    use crate::common::laboratory::estimate::summarize;
    use crate::common::laboratory::series::Series;
    use crate::common::laboratory::sharpe::{BesideIndexRefusal, SharpeRefusal};
    use crate::common::laboratory::verdict::NullReading;
    use crate::common::storage::{EntityTag, Provider};
    use crate::common::time::calendar::{TradingCalendar, TradingSession};
    use crate::common::time::{SessionDate, SessionRange};

    fn session(day: i64) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap()).plus_calendar_days(day)
    }

    fn coarsened() -> Coarsening {
        let at = |minutes: i64| {
            chrono::DateTime::<chrono::Utc>::from_timestamp(1_772_463_600 + minutes * 60, 0)
                .unwrap()
        };
        let symbol = crate::common::market::Symbol::new("SPY").unwrap();
        coarsen(
            &Observations::new(
                (0..4).map(|minute| (at(minute), symbol.clone(), Some(minute as f64))),
            )
            .unwrap(),
        )
        .unwrap()
    }

    fn fingerprint() -> Fingerprint {
        let (open, close) = (
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        let calendar = TradingCalendar::new(
            (0..3)
                .map(|day| TradingSession::new(session(day), open, close).unwrap())
                .collect(),
            SessionRange::new(session(0), session(2)).unwrap(),
        )
        .unwrap();
        let read = [0, 2]
            .map(|day| {
                (
                    session(day),
                    PartitionRead::new(
                        Provider::Massive,
                        EntityTag::new(&format!("\"tag-{day}\"")),
                    ),
                )
            })
            .into();
        Fingerprint::new(
            DatasetLeg::DailyTradeBars,
            SessionRange::new(session(0), session(2)).unwrap(),
            &calendar,
            read,
        )
        .unwrap()
    }

    #[test]
    fn test_catalog_text_refuses_what_would_not_search_or_split_a_line() {
        assert_eq!(Label::new("  "), Err(ExperimentRefusal::BlankLabel));
        assert_eq!(
            Label::new("gap\npersists"),
            Err(ExperimentRefusal::LineBreak {
                text: "gap\npersists".to_string()
            })
        );
        let cores = NonZeroU32::new(8).unwrap();
        assert_eq!(
            Machine::new("\n", "aarch64", "macos", cores),
            Err(ExperimentRefusal::BlankMachine)
        );
        assert_eq!(
            Machine::new("laptop", "", "macos", cores),
            Err(ExperimentRefusal::BlankMachine)
        );
        assert_eq!(
            Machine::new("ip-10-0-0-1\n", "x86_64", "linux", cores)
                .unwrap()
                .hostname(),
            "ip-10-0-0-1"
        );
        assert!(
            serde_json::from_str::<Machine>(
                r#"{"hostname":"laptop","architecture":" ","operating_system":"macos","cores":8}"#
            )
            .is_err()
        );
        assert!(
            serde_json::from_str::<Machine>(
                r#"{"hostname":"laptop","architecture":"aarch64","operating_system":"macos","cores":0}"#
            )
            .is_err()
        );
        assert_eq!(
            Parameters::new([("", "1")]),
            Err(ExperimentRefusal::BlankName)
        );
        assert_eq!(
            Outputs::default()
                .metric("hit rate", f64::NAN)
                .map_err(|refusal| refusal.to_string()),
            Err("metric hit rate is NaN, which is not finite".to_string())
        );
        assert!(matches!(
            Outputs::default().metric("hit rate", f64::INFINITY),
            Err(ExperimentRefusal::NotFinite { .. })
        ));
        assert!(serde_json::from_str::<Label>("\" \"").is_err());
        assert!(serde_json::from_str::<Parameters>(r#"{"":"1"}"#).is_err());
        assert!(serde_json::from_str::<Name>("\"net\\nreturn\"").is_err());
    }

    #[test]
    fn test_a_metric_is_finite_and_written_as_its_number() {
        assert_eq!(
            Metric::new(f64::NAN)
                .map(Metric::value)
                .map_err(|refusal| refusal.to_string()),
            Err("NaN is not finite".to_string())
        );
        assert!(Metric::new(f64::NEG_INFINITY).is_err());
        let metric = Metric::new(-0.25).unwrap();
        assert_eq!(serde_json::to_string(&metric).unwrap(), "-0.25");
        assert_eq!(serde_json::from_str::<Metric>("-0.25").unwrap(), metric);
    }

    /// A name given twice is refused with itself, for a setting, an estimate and a metric alike, rather than the
    /// later value quietly replacing the earlier.
    #[test]
    fn test_a_name_given_twice_is_refused() {
        let duplicate = Err(ExperimentRefusal::Duplicate {
            name: "side".to_string(),
        });
        assert_eq!(
            Parameters::new([("side", "long"), ("side", "short")]).map(|_| ()),
            duplicate
        );
        assert_eq!(
            Outputs::default()
                .metric("side", 1.0)
                .and_then(|outputs| outputs.metric("side", 2.0))
                .map(|_| ()),
            duplicate
        );
        let estimate = Estimate::from_summary(summarize(
            &Series::new([(session(0), Some(1.0)), (session(1), Some(2.0))]).unwrap(),
        ))
        .unwrap();
        assert_eq!(
            Outputs::default()
                .estimate("side", estimate)
                .and_then(|outputs| outputs.estimate("side", estimate))
                .map(|_| ()),
            duplicate
        );
        let coarsening = coarsened();
        assert_eq!(
            Outputs::default()
                .coarsening("side", coarsening.clone())
                .and_then(|outputs| outputs.coarsening("side", coarsening))
                .map(|_| ()),
            duplicate
        );
        let checks = Checks::new(2, 0, NullReading::Measured(Metric::new(0.0).unwrap())).unwrap();
        assert_eq!(
            Outputs::default()
                .checks(checks.clone())
                .and_then(|outputs| outputs.checks(checks))
                .map(|_| ()),
            Err(ExperimentRefusal::Duplicate {
                name: "checks".to_string()
            })
        );
        let index = IndexReading::Refused {
            cause: crate::common::laboratory::sharpe::BesideIndexRefusal::IndexMissing {
                session: crate::common::time::SessionDate::from_date(
                    NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
                ),
            },
        };
        assert_eq!(
            Outputs::default()
                .index(index)
                .and_then(|outputs| outputs.index(index))
                .map(|_| ()),
            Err(ExperimentRefusal::Duplicate {
                name: "index".to_string()
            })
        );
    }

    #[test]
    fn test_parameters_compare_as_written() {
        let written = Parameters::new([("lookback", "0.1"), ("side", "long")]).unwrap();
        assert_ne!(
            written,
            Parameters::new([("lookback", "0.10"), ("side", "long")]).unwrap()
        );
        assert_eq!(
            serde_json::to_string(&written).unwrap(),
            r#"{"lookback":"0.1","side":"long"}"#
        );
    }

    #[test]
    fn test_a_source_digest_is_64_lowercase_hexadecimal_digits() {
        assert_eq!(
            SourceDigest::new(&"a1".repeat(32)).unwrap().as_str(),
            "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"
        );
        for raw in [
            "A1".repeat(32),
            "a1".repeat(31),
            "a1".repeat(33),
            "g1".repeat(32),
        ] {
            assert_eq!(
                SourceDigest::new(&raw),
                Err(SourceDigestRefusal::Malformed { raw: raw.clone() })
            );
        }
    }

    fn ran(outputs: Outputs, milliseconds: u64) -> ExperimentRan {
        ExperimentRan::new(
            Label::new("overnight gap").unwrap(),
            Machine::new("laptop", "aarch64", "macos", NonZeroU32::new(8).unwrap()).unwrap(),
            Parameters::default(),
            Vec::new(),
            outputs,
            Elapsed::from_milliseconds(milliseconds),
            SourceDigest::new(&"0f".repeat(32)).unwrap(),
        )
    }

    /// The behaviour is the SHA-256 of the estimates, metrics and index reading as JSON, the same however long into the
    /// study it ran and different when one metric or the index reading moves.
    #[test]
    fn test_a_behaviour_digests_the_outputs_and_moves_with_any_metric() {
        let outputs = |net: f64| {
            Outputs::default()
                .metric("net", net)
                .and_then(|outputs| outputs.metric("hit rate", 0.5))
                .unwrap()
        };
        let digest = |ran: &ExperimentRan| match ran.behaviour() {
            SinceSchema::Recorded(behaviour) => behaviour.as_str().to_string(),
            SinceSchema::Predated => panic!("a new experiment records its behaviour"),
        };
        let first = ran(outputs(-1.25), 5);
        assert_eq!(
            digest(&first),
            "faed6f3c059520f802cf2f124919c4aeff586f70b905dd0b21d0f7dbec03f17c"
        );
        assert_eq!(digest(&ran(outputs(-1.25), 900)), digest(&first));
        assert_ne!(
            digest(&ran(outputs(-1.250_000_000_000_1), 5)),
            digest(&first)
        );
        let encoded = serde_json::to_string(&first).unwrap();
        assert!(encoded.ends_with(
            r#""behaviour":"faed6f3c059520f802cf2f124919c4aeff586f70b905dd0b21d0f7dbec03f17c"}"#
        ));
        assert!(serde_json::from_str::<Behaviour>(&format!("\"{}\"", "A1".repeat(32))).is_err());
        let beside = |cause: SharpeRefusal| {
            ran(
                Outputs::default()
                    .index(IndexReading::Refused {
                        cause: BesideIndexRefusal::Result(cause),
                    })
                    .unwrap(),
                5,
            )
        };
        assert_ne!(
            digest(&beside(SharpeRefusal::NoDispersion { sessions: 60 })),
            digest(&beside(SharpeRefusal::NoDispersion { sessions: 61 }))
        );
        assert_ne!(
            digest(&beside(SharpeRefusal::NoDispersion { sessions: 60 })),
            digest(&ran(Outputs::default(), 5))
        );
    }

    #[test]
    fn test_an_experiment_journaled_before_sources_and_checks_reads_back_without_them() {
        let ran: ExperimentRan = serde_json::from_str(
            r#"{"label":"overnight gap","machine":{"hostname":"laptop","architecture":"aarch64",
            "operating_system":"macos","cores":8},"parameters":{},"fingerprints":[],"estimates":{},
            "metrics":{},"since_opened":5}"#,
        )
        .unwrap();
        assert_eq!(ran.source_digest(), None);
        assert_eq!(ran.checks(), None);
        assert!(ran.coarsenings().is_empty());
        assert_eq!(ran.behaviour(), &SinceSchema::Predated);
        assert!(!serde_json::to_string(&ran).unwrap().contains("behaviour"));
        assert_eq!(ran.since_opened(), Elapsed::from_milliseconds(5));
    }

    proptest! {
        /// An experiment reads back from the journal as written, estimates and all.
        #[test]
        fn test_an_experiment_round_trips(
            readings in prop::collection::vec(-1000.0..1000.0f64, 2..20),
            settings in prop::collection::btree_map("[a-z]{1,8}", "[ -~]{0,8}", 0..4),
            metric in -1e6..1e6f64,
            milliseconds in 0..100_000u64,
        ) {
            let series = Series::new(
                readings.iter().enumerate().map(|(day, value)| (session(day as i64), Some(*value))),
            )
            .unwrap();
            let estimate = Estimate::from_summary(summarize(&series)).unwrap();
            let ran = ExperimentRan::new(
                Label::new("overnight gap").unwrap(),
                Machine::new("laptop", "aarch64", "macos", NonZeroU32::new(8).unwrap()).unwrap(),
                Parameters::new(settings).unwrap(),
                vec![fingerprint()],
                Outputs::default()
                    .estimate("net", estimate)
                    .unwrap()
                    .metric("hit rate", metric)
                    .unwrap()
                    .coarsening("net by block", coarsened())
                    .unwrap()
                    .checks(Checks::new(20, 1, NullReading::Measured(Metric::new(metric).unwrap())).unwrap())
                    .unwrap(),
                Elapsed::from_milliseconds(milliseconds),
                SourceDigest::new(&"0f".repeat(32)).unwrap(),
            );
            let encoded = serde_json::to_string(&ran).unwrap();
            prop_assert_eq!(serde_json::from_str::<ExperimentRan>(&encoded).unwrap(), ran);
        }
    }
}
