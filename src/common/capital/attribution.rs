//! The founders' attribution file: its TOML format, founder names, inception date, and matching reported flows to
//! founders. Its contents never live in git.

use std::collections::{BTreeMap, BTreeSet};

use chrono::NaiveDate;
use serde::{Deserialize, Serialize};

use super::flow::{CapitalFlow, FlowId, FlowIdRefusal};
use crate::common::time::{SessionDate, SessionRange};

/// One founder, as the attribution file names them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Founder(String);

/// Why a founder's name was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum FounderRefusal {
    /// Empty, longer than 64 bytes, or holding anything but lowercase letters, digits, `.`, `-` and `_`.
    #[error("`{raw}` is not a founder's name")]
    Malformed { raw: String },
}

/// The session the founders recorded as inception, or that they have recorded none yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Inception {
    Unset,
    Set(SessionDate),
}

/// The founders' attribution file: who each flow belongs to, and inception once it is recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribution {
    inception: Inception,
    founders: BTreeMap<FlowId, Founder>,
}

/// The attribution file as written.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttributionFile {
    inception: Option<toml::value::Datetime>,
    #[serde(default)]
    flow: Vec<AttributionEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttributionEntry {
    id: String,
    founder: String,
}

/// Why the attribution file was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum AttributionRefusal {
    #[error("the attribution file does not read: {reason}")]
    Unreadable { reason: String },
    #[error("inception `{raw}` is not a bare date")]
    InceptionNotADate { raw: String },
    #[error("{0}")]
    FlowId(FlowIdRefusal),
    #[error("{0}")]
    Founder(FounderRefusal),
    #[error("flow {id:?} is attributed twice")]
    AttributedTwice { id: FlowId },
}

/// A flow with the founder it belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributedFlow {
    flow: CapitalFlow,
    founder: Founder,
}

/// The flows and attributions that did not match: both lists, so one refusal names every mismatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{} flows unattributed and {} attributions naming no flow", .unattributed.len(), .unknown.len())]
pub struct Unmatched {
    /// Flows Alpaca reports that the file attributes to no one.
    unattributed: Vec<FlowId>,
    /// Ids the file attributes that Alpaca reports no flow under.
    unknown: Vec<FlowId>,
}

impl Founder {
    pub fn new(raw: String) -> Result<Self, FounderRefusal> {
        let allowed =
            |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b".-_".contains(&byte);
        match (1..=64).contains(&raw.len()) && raw.bytes().all(allowed) {
            true => Ok(Self(raw)),
            false => Err(FounderRefusal::Malformed { raw }),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Founder {
    type Error = FounderRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(raw)
    }
}

impl From<Founder> for String {
    fn from(founder: Founder) -> Self {
        founder.0
    }
}

impl Inception {
    /// The sessions a fold through `through` reads, inception through it; `None` before inception is recorded or
    /// reached.
    pub fn range_through(self, through: SessionDate) -> Option<SessionRange> {
        match self {
            Self::Set(inception) => SessionRange::new(inception, through).ok(),
            Self::Unset => None,
        }
    }
}

impl Attribution {
    /// Reads the attribution file's TOML: an optional bare-date `inception` and one `[[flow]]` per attributed flow,
    /// each naming its `id` and `founder`; any other key is refused.
    pub fn parse(text: &str) -> Result<Self, AttributionRefusal> {
        let file: AttributionFile =
            toml::from_str(text).map_err(|error| AttributionRefusal::Unreadable {
                reason: error.to_string(),
            })?;
        let inception = match file.inception {
            None => Inception::Unset,
            Some(written) => {
                let refused = || AttributionRefusal::InceptionNotADate {
                    raw: written.to_string(),
                };
                match (written.date, written.time, written.offset) {
                    (Some(date), None, None) => NaiveDate::from_ymd_opt(
                        i32::from(date.year),
                        u32::from(date.month),
                        u32::from(date.day),
                    )
                    .map(|date| Inception::Set(SessionDate::from_date(date)))
                    .ok_or_else(refused)?,
                    (Some(_) | None, _, _) => return Err(refused()),
                }
            }
        };
        let mut founders = BTreeMap::new();
        for entry in file.flow {
            let id = FlowId::new(entry.id).map_err(AttributionRefusal::FlowId)?;
            let founder = Founder::new(entry.founder).map_err(AttributionRefusal::Founder)?;
            if founders.insert(id.clone(), founder).is_some() {
                return Err(AttributionRefusal::AttributedTwice { id });
            }
        }
        Ok(Self {
            inception,
            founders,
        })
    }

    pub fn inception(&self) -> Inception {
        self.inception
    }

    /// Matches every flow to its founder, refused with every mismatch when a flow is unattributed or an attribution
    /// names no flow.
    pub fn attribute(&self, flows: &[CapitalFlow]) -> Result<Vec<AttributedFlow>, Unmatched> {
        let reported: BTreeSet<&FlowId> = flows.iter().map(CapitalFlow::id).collect();
        let unknown: Vec<FlowId> = self
            .founders
            .keys()
            .filter(|id| !reported.contains(id))
            .cloned()
            .collect();
        let mut unattributed = Vec::new();
        let mut attributed = Vec::new();
        for flow in flows {
            match self.founders.get(flow.id()) {
                Some(founder) => attributed.push(AttributedFlow {
                    flow: flow.clone(),
                    founder: founder.clone(),
                }),
                None => unattributed.push(flow.id().clone()),
            }
        }
        match unattributed.is_empty() && unknown.is_empty() {
            true => Ok(attributed),
            false => Err(Unmatched {
                unattributed,
                unknown,
            }),
        }
    }
}

impl AttributedFlow {
    /// An attributed flow built directly, for tests of the ledger fold.
    #[cfg(test)]
    pub(super) fn new(flow: CapitalFlow, founder: Founder) -> Self {
        Self { flow, founder }
    }

    pub fn flow(&self) -> &CapitalFlow {
        &self.flow
    }

    pub fn founder(&self) -> &Founder {
        &self.founder
    }
}

impl Unmatched {
    pub fn unattributed(&self) -> &[FlowId] {
        &self.unattributed
    }

    pub fn unknown(&self) -> &[FlowId] {
        &self.unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::book::Cash;
    use crate::common::capital::flow::FlowKind;

    /// January 2027, whose 1st is a Friday; weekends and the 1st do not trade.
    fn day(of: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, of).unwrap())
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    fn founder(name: &str) -> Founder {
        Founder::new(name.to_string()).unwrap()
    }

    fn id(raw: &str) -> FlowId {
        FlowId::new(raw.to_string()).unwrap()
    }

    fn flow(raw: &str, kind: FlowKind, date: SessionDate, amount: i128) -> CapitalFlow {
        CapitalFlow::new(id(raw), kind, date, None, dollars(amount)).unwrap()
    }

    #[test]
    fn test_the_attribution_file_reads_inception_and_each_flow() {
        let read = Attribution::parse(
            "inception = 2027-01-04\n\n[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\n\
             [[flow]]\nid = \"b-1\"\nfounder = \"founder-b\"\n",
        )
        .unwrap();
        assert_eq!(read.inception(), Inception::Set(day(4)));
        assert_eq!(
            read.founders,
            BTreeMap::from([
                (id("a-1"), founder("founder-a")),
                (id("b-1"), founder("founder-b"))
            ])
        );
        let unset =
            Attribution::parse("[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n").unwrap();
        assert_eq!(unset.inception(), Inception::Unset);
        assert_eq!(
            Attribution::parse("").unwrap(),
            Attribution {
                inception: Inception::Unset,
                founders: BTreeMap::new()
            }
        );
    }

    #[test]
    fn test_the_attribution_file_refuses_what_it_cannot_trust() {
        let twice = "[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\
                     [[flow]]\nid = \"a-1\"\nfounder = \"founder-b\"\n";
        assert_eq!(
            Attribution::parse(twice),
            Err(AttributionRefusal::AttributedTwice { id: id("a-1") })
        );
        assert_eq!(
            Attribution::parse("inception = 2027-01-04T16:00:00Z\n"),
            Err(AttributionRefusal::InceptionNotADate {
                raw: "2027-01-04T16:00:00Z".to_string()
            })
        );
        assert_eq!(
            Attribution::parse("[[flow]]\nid = \"a-1\"\nfounder = \"Founder A\"\n"),
            Err(AttributionRefusal::Founder(FounderRefusal::Malformed {
                raw: "Founder A".to_string()
            }))
        );
        assert_eq!(
            Attribution::parse("[[flow]]\nid = \"\"\nfounder = \"founder-a\"\n"),
            Err(AttributionRefusal::FlowId(FlowIdRefusal::Empty))
        );
        for unreadable in [
            "inception = \"2027-01-04\"\n",
            "[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\namount = \"5\"\n",
            "[[flow]]\nid = \"a-1\"\n",
            "equity = \"5\"\n",
        ] {
            assert!(
                matches!(
                    Attribution::parse(unreadable),
                    Err(AttributionRefusal::Unreadable { .. })
                ),
                "{unreadable}"
            );
        }
        assert!(Founder::new("a".repeat(64)).is_ok());
        assert!(Founder::new("a".repeat(65)).is_err());
        assert!(Founder::new(String::new()).is_err());
        assert!(Founder::new("founder.a_1-b".to_string()).is_ok());
    }

    #[test]
    fn test_attribution_refuses_with_every_mismatch_on_both_sides() {
        let attribution = Attribution::parse(
            "[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\
             [[flow]]\nid = \"ghost\"\nfounder = \"founder-b\"\n",
        )
        .unwrap();
        let flows = [
            flow("a-1", FlowKind::Deposit, day(4), 600),
            flow("b-1", FlowKind::Journal, day(5), 400),
            flow("b-2", FlowKind::Journal, day(6), 50),
        ];
        assert_eq!(
            attribution.attribute(&flows),
            Err(Unmatched {
                unattributed: vec![id("b-1"), id("b-2")],
                unknown: vec![id("ghost")],
            })
        );
        let unmatched = attribution.attribute(&flows).unwrap_err();
        assert_eq!(unmatched.unattributed(), [id("b-1"), id("b-2")]);
        assert_eq!(unmatched.unknown(), [id("ghost")]);
        assert_eq!(
            serde_json::to_string(&unmatched).unwrap(),
            r#"{"unattributed":["b-1","b-2"],"unknown":["ghost"]}"#
        );
        assert_eq!(
            serde_json::to_string(&founder("founder-a")).unwrap(),
            r#""founder-a""#
        );
        assert_eq!(
            attribution.attribute(&flows[..1]),
            Err(Unmatched {
                unattributed: Vec::new(),
                unknown: vec![id("ghost")],
            })
        );
        let exact =
            Attribution::parse("[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n").unwrap();
        assert_eq!(
            exact.attribute(&flows[..1]).unwrap(),
            vec![AttributedFlow {
                flow: flows[0].clone(),
                founder: founder("founder-a")
            }]
        );
    }

    /// Inception's range runs through the fold's session, and there is none before inception is set or reached.
    #[test]
    fn test_inception_ranges_through_a_session_on_or_after_it() {
        assert_eq!(
            Inception::Set(day(4)).range_through(day(6)),
            Some(SessionRange::new(day(4), day(6)).unwrap())
        );
        assert_eq!(
            Inception::Set(day(4)).range_through(day(4)),
            Some(SessionRange::single(day(4)))
        );
        assert_eq!(Inception::Set(day(5)).range_through(day(4)), None);
        assert_eq!(Inception::Unset.range_through(day(4)), None);
    }
}
