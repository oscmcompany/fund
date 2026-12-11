//! Which stored cost model version a run prices with: exactly the playbook's pin, or the newest version a verified chain
//! of refits reaches from the operator's root, each link naming its prior and the runs it folded, and journaled.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::model::{CostKey, CostModel, CostOpenRefusal, CostPin, Origin};
use super::refit::{
    CostModelRefitted, Reach, RefitRefusal, Refitting, after, costed, reached, refit_into,
};
use crate::common::journal::{Observation, ReadLine, RunId};
use crate::common::learning::registry::{Digest, ModelName};
use crate::common::monoid::Monoid;
use crate::common::time::SessionDate;

/// How a playbook names the cost model every decision is priced with.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "CostRuleFields")]
pub enum CostRule {
    /// Exactly this version, whatever refits store after it.
    Pinned(CostPin),
    /// The newest version a verified chain of refits reaches from this root; the operator approves the lineage and the
    /// fit method, never each version.
    Lineage { root: CostPin },
}

/// The rule a playbook's `[cost]` table states beside its pin, the exact pin when it states none.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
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
pub enum Follow {
    #[default]
    Pin,
    Lineage,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CostRuleFields {
    name: ModelName,
    version: NonZeroU32,
    sha256: Digest,
    #[serde(default)]
    follow: Follow,
}

impl From<CostRuleFields> for CostRule {
    fn from(fields: CostRuleFields) -> Self {
        let pin = CostPin::new(CostKey::new(fields.name, fields.version), fields.sha256);
        match fields.follow {
            Follow::Pin => Self::Pinned(pin),
            Follow::Lineage => Self::Lineage { root: pin },
        }
    }
}

impl CostRule {
    /// The version the rule starts from: the pinned version, or the lineage's root, which refits fold forward from.
    pub fn root(&self) -> &CostPin {
        match self {
            Self::Pinned(pin) => pin,
            Self::Lineage { root } => root,
        }
    }
}

/// What the session journals hold that a lineage is checked against: every run that journaled a readable line, by the
/// session it journaled in, and the pin of every version a refit journaled before writing it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Journaled {
    runs: BTreeMap<SessionDate, BTreeSet<RunId>>,
    refits: Vec<CostPin>,
}

impl Journaled {
    /// What `lines`, the journal of `session`, hold, a `cost_model_refitted` line that does not type naming no
    /// version.
    pub fn of(session: SessionDate, lines: &[ReadLine]) -> Self {
        let mut journaled = Self::default();
        for line in lines {
            let line = match line {
                ReadLine::Read(line) => line,
                ReadLine::Unreadable { .. } => continue,
            };
            journaled
                .runs
                .entry(session)
                .or_default()
                .insert(line.run_id());
            match line.typed().ok().and_then(cost_record) {
                Some(CostRecord::Refitted(refitted)) => {
                    journaled.refits.push(refitted.refit().clone())
                }
                Some(CostRecord::Followed(_)) | None => {}
            }
        }
        journaled
    }
}

/// A journal record the lineage reads: a run's choice of version, or a refit's.
enum CostRecord {
    Followed(Box<CostModelFollowed>),
    Refitted(Box<CostModelRefitted>),
}

/// The cost record `observation` is, if it is one.
fn cost_record(observation: Observation) -> Option<CostRecord> {
    match observation {
        Observation::CostModelFollowed(followed) => Some(CostRecord::Followed(followed)),
        Observation::CostModelRefitted(refitted) => Some(CostRecord::Refitted(refitted)),
        Observation::ConfigurationResolved(_)
        | Observation::PartitionWritten(_)
        | Observation::PartitionFailed(_)
        | Observation::ConditionsWritten(_)
        | Observation::TicksCopied(_)
        | Observation::TicksFound(_)
        | Observation::TicksDeleted(_)
        | Observation::HealFinished(_)
        | Observation::ArchiveSurveyed(_)
        | Observation::ViewsChecked(_)
        | Observation::DatasetRead(_)
        | Observation::ExperimentRan(_)
        | Observation::QuestionDeclared(_)
        | Observation::VerdictReached(_)
        | Observation::OrderSubmitted(_)
        | Observation::OrderAcknowledged(_)
        | Observation::OrderClosed(_)
        | Observation::OrderFilled(_)
        | Observation::OrderFillsUnmatched(_)
        | Observation::FillUncosted(_)
        | Observation::OrderRefused(_)
        | Observation::OrderUnresolved(_)
        | Observation::OrderGuarded(_)
        | Observation::TradabilityRead(_)
        | Observation::TradabilityUnread(_)
        | Observation::BookReconciled(_)
        | Observation::TargetDecided(_)
        | Observation::DecisionSkipped(_)
        | Observation::SessionOpened(_)
        | Observation::NamesWatched(_)
        | Observation::BarBuilt(_)
        | Observation::MinuteAbandoned(_)
        | Observation::PlaybookRead(_)
        | Observation::PlaybookUploaded(_)
        | Observation::ModelUploaded(_)
        | Observation::CostModelUploaded(_)
        | Observation::CostModelRefitRefused(_)
        | Observation::SessionHalted(_)
        | Observation::BookFlattened(_)
        | Observation::ViabilityRead(_)
        | Observation::DriftRead(_)
        | Observation::ReadsTallied(_)
        | Observation::MarkoutRead(_)
        | Observation::EquityObserved(_)
        | Observation::CapitalFlowsRead(_)
        | Observation::LedgerFolded(_)
        | Observation::LedgerRefused(_)
        | Observation::SessionClosed(_) => None,
    }
}

impl Monoid for Journaled {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(mut self, other: Self) -> Self {
        for (session, runs) in other.runs {
            self.runs.entry(session).or_default().extend(runs);
        }
        self.refits.extend(other.refits);
        self
    }
}

/// Why a stored version above the root is off the verified chain, with the version and the fact that refused it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "refusal", rename_all = "snake_case")]
pub enum LinkRefusal {
    #[error("version {version} did not read: {cause}")]
    Unreadable { version: NonZeroU32, cause: String },
    /// The version names no prior, as an uploaded version and an unlinked refit do, so it ends the chain.
    #[error("version {version} names no prior")]
    Unlinked { version: NonZeroU32 },
    /// The version's prior names another version than the verified one below it, and no verified version a sibling
    /// linked from.
    #[error("version {version} names version {} as its prior, not version {}", .prior.key().version(), .below.key().version())]
    OffChain {
        version: NonZeroU32,
        prior: CostPin,
        below: CostPin,
    },
    /// The version's prior names the verified version below by its key, with other bytes than were verified.
    #[error("version {version} names version {} with other bytes than were verified as its prior", .below.key().version())]
    PriorDigest {
        version: NonZeroU32,
        prior: CostPin,
        below: CostPin,
    },
    /// The version's prior is a verified version that `sibling`, linked first, already names, so the two fork.
    #[error(
        "version {version} forks from version {sibling}, which names the same prior and linked first"
    )]
    Forked {
        version: NonZeroU32,
        sibling: NonZeroU32,
    },
    /// The version names a run under a session whose journal does not hold it.
    #[error("version {version} names run {run} in {session}, whose journal does not hold it")]
    UnknownRun {
        version: NonZeroU32,
        session: SessionDate,
        run: RunId,
    },
    /// No refit journaled the version's stored bytes: their digest, and those journaled under its key.
    #[error("version {version} is stored as {}, which no refit journaled", .stored.as_str())]
    Digest {
        version: NonZeroU32,
        stored: Digest,
        journaled: Vec<Digest>,
    },
}

/// How the version a run prices with was reached.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "chain", rename_all = "snake_case")]
pub enum Chain {
    /// The playbook pins the version exactly, so no chain was walked.
    Pinned,
    /// The lineage was walked: each version refused, and how many hang from a refused or unreached version and so were
    /// not reached.
    Lineage {
        refusals: Vec<LinkRefusal>,
        unreached: u32,
    },
}

/// Why no version could be followed: the root itself did not open, or an ancestor whose runs it carries did not read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RootRefusal {
    #[error("the root version {version} is not among the versions read")]
    Absent { version: NonZeroU32 },
    #[error("the root was refused: {0}")]
    Refused(CostOpenRefusal),
    /// A version the root descends from, written in or after the root's session, was not read, so the runs it folded
    /// are unknown and a refit could fold them again.
    #[error("the root's ancestor version {version} is not among the versions read")]
    AncestorAbsent { version: NonZeroU32 },
    #[error("the root's ancestor version {version} was refused: {cause}")]
    AncestorRefused {
        version: NonZeroU32,
        cause: AncestorCause,
    },
}

/// Why an ancestor the root carries runs from was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AncestorCause {
    #[error("it is stored as {}, not the {} its descendant names", .stored.as_str(), .named.as_str())]
    Digest { stored: Digest, named: Digest },
    #[error("{0}")]
    Unreadable(CostOpenRefusal),
}

/// The newest-first read of a lineage's stored versions: on through the root, then below it through every version
/// written in the root's session or after, any of which may be an ancestor whose runs the root carries, ending at the
/// first written before; a root that names no session ends the read there. Assumes versions are numbered in the order
/// they were written.
#[derive(Debug, Clone)]
pub struct LineageRead {
    root: CostPin,
    session: Option<SessionDate>,
}

impl LineageRead {
    pub fn new(root: &CostPin) -> Self {
        Self {
            root: root.clone(),
            session: None,
        }
    }

    /// Takes the next older version, `key` stored as `bytes`.
    pub fn step(&mut self, key: &CostKey, bytes: &[u8]) -> Step {
        let written = match CostModel::origin(bytes) {
            Ok(Origin::Refitted(folding)) => Some(folding.session),
            Ok(Origin::Unlinked(folding)) => Some(folding.session),
            Ok(Origin::Uploaded) | Err(_) => None,
        };
        match key.version().cmp(&self.root.key().version()) {
            std::cmp::Ordering::Greater => Step::Continue,
            std::cmp::Ordering::Equal => {
                self.session = written;
                match written {
                    Some(_) => Step::Continue,
                    None => Step::End,
                }
            }
            // An upload or an unreadable version names no session, so it never ends the read.
            std::cmp::Ordering::Less => match (self.session, written) {
                (Some(root), Some(written)) if written < root => Step::End,
                (Some(_), Some(_) | None) => Step::Continue,
                (None, Some(_) | None) => Step::End,
            },
        }
    }
}

/// Whether a walk goes on past the version it just took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Continue,
    End,
}

/// A newest-first walk of the stored versions under one name for a refit in `today`. It anchors at the newest version
/// an earlier session's refit wrote, whose session is the first whose journal the refit reads, since every run of a
/// session before it was in reach of that refit, and ends at the first version written before that session, which no
/// run since can be named by; the uploads it passes before anchoring are where an unanchored refit's runs begin.
/// Assumes versions are numbered in the order they were written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Walk {
    today: SessionDate,
    anchor: Option<SessionDate>,
    uploads: Vec<CostPin>,
}

impl Walk {
    pub fn new(today: SessionDate) -> Self {
        Self {
            today,
            anchor: None,
            uploads: Vec::new(),
        }
    }

    /// Takes the next older version, stored as `pin`, and its origin; an upload names no run and so never ends the
    /// walk.
    pub fn step(&mut self, pin: &CostPin, origin: &Origin) -> Step {
        let session = match origin {
            Origin::Uploaded => {
                if self.anchor.is_none() {
                    self.uploads.push(pin.clone());
                }
                return Step::Continue;
            }
            Origin::Refitted(folding) => folding.session,
            Origin::Unlinked(folding) => folding.session,
        };
        match self.anchor {
            None => {
                if session < self.today {
                    self.anchor = Some(session);
                }
                Step::Continue
            }
            Some(anchor) if session < anchor => Step::End,
            Some(_) => Step::Continue,
        }
    }

    /// Whether `reach` reads the journals before `today`: no earlier session's refit anchored the walk and it passed an
    /// upload.
    pub fn searches(&self) -> bool {
        self.anchor.is_none() && !self.uploads.is_empty()
    }

    /// Where the refit's reading begins: the anchor's session; with none, the earliest session of `journals` through
    /// `today` in which a run followed an upload the walk passed, since a refused refit after an upload leaves its
    /// session's runs to the next; and with no journal naming one, `today`.
    pub fn reach(&self, journals: &[(SessionDate, Vec<ReadLine>)]) -> Reach {
        match self.anchor {
            Some(session) => Reach::Refitted { session },
            None => self.first_followed(journals),
        }
    }

    /// The earliest session of `journals` through `today` in which a run followed an upload the walk passed, or
    /// `today` when none did.
    fn first_followed(&self, journals: &[(SessionDate, Vec<ReadLine>)]) -> Reach {
        journals
            .iter()
            .filter(|(session, _)| *session <= self.today)
            .filter_map(|(session, lines)| Some((*session, self.followed_upload(lines)?)))
            .min_by_key(|(session, _)| *session)
            .map_or(
                Reach::Unfollowed {
                    session: self.today,
                },
                |(session, upload)| Reach::Followed { upload, session },
            )
    }

    /// The upload the walk passed that a `cost_model_followed` record of `lines` names, if any does.
    fn followed_upload(&self, lines: &[ReadLine]) -> Option<CostPin> {
        lines.iter().find_map(|line| {
            let line = match line {
                ReadLine::Read(line) => line,
                ReadLine::Unreadable { .. } => return None,
            };
            let followed = match cost_record(line.typed().ok()?)? {
                CostRecord::Followed(followed) => followed,
                CostRecord::Refitted(_) => return None,
            };
            self.uploads
                .iter()
                .find(|upload| *upload == followed.chosen())
                .cloned()
        })
    }
}

/// The version a run prices with, journaled at its start so a replay opens the same bytes: the rule's root, the version
/// chosen, how many versions the verified chain holds with the root, and how it was walked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostModelFollowed {
    root: CostPin,
    chosen: CostPin,
    length: NonZeroU32,
    chain: Chain,
}

impl CostModelFollowed {
    /// The record of a run pricing with exactly `pin`.
    pub fn pinned(pin: &CostPin) -> Self {
        Self {
            root: pin.clone(),
            chosen: pin.clone(),
            length: NonZeroU32::MIN,
            chain: Chain::Pinned,
        }
    }

    pub fn chosen(&self) -> &CostPin {
        &self.chosen
    }

    pub fn length(&self) -> NonZeroU32 {
        self.length
    }

    pub fn chain(&self) -> &Chain {
        &self.chain
    }
}

/// A lineage followed at a run's start: its record, the chosen version's model, the verified chain's links root first
/// with where each came from, and the runs they folded.
#[derive(Debug, Clone, PartialEq)]
pub struct Followed {
    record: CostModelFollowed,
    model: CostModel,
    chain: Vec<(CostPin, Origin)>,
    folded: BTreeSet<RunId>,
}

impl Followed {
    pub fn record(&self) -> &CostModelFollowed {
        &self.record
    }

    pub fn model(&self) -> &CostModel {
        &self.model
    }

    /// The newest-first walk of the verified chain for a refit in `today`, whose reach is where the refit's reading of
    /// the journals begins; a version off the chain folded nothing the chain holds, so it never anchors the walk.
    pub fn walk(&self, today: SessionDate) -> Walk {
        let mut walk = Walk::new(today);
        for (pin, origin) in self.chain.iter().rev() {
            match walk.step(pin, origin) {
                Step::Continue => {}
                Step::End => break,
            }
        }
        walk
    }

    /// Refits the chosen version, never a newer one above a refused link, with the fills `journals` hold from where
    /// `reach` began through `today` of every run the verified chain has not folded, into the version after `newest`,
    /// the newest stored when the refit runs rather than when the lineage was followed, naming the chosen as its prior
    /// and journaled at `at`.
    pub fn next_version(
        &self,
        newest: &CostKey,
        reach: Reach,
        absent: BTreeSet<SessionDate>,
        journals: &[(SessionDate, Vec<ReadLine>)],
        today: SessionDate,
        at: DateTime<Utc>,
    ) -> Result<Refitting, RefitRefusal> {
        let costed = costed(&reached(journals, &reach, today), &self.folded);
        if costed.fills().is_empty() {
            return Ok(Refitting::NothingCosted {
                uncosted: costed.uncosted().clone(),
            });
        }
        let key = after(newest)?;
        let chosen = self.record.chosen.clone();
        Ok(Refitting::Next(Box::new(refit_into(
            chosen,
            &self.model,
            key,
            &costed,
            reach,
            absent,
            at,
        ))))
    }
}

/// The sessions whose journals the refit versions of `versions` above `root` name, the one each was written in and each
/// folded run's, so a reader knows which to read; an unlinked refit, which ends the chain, and a version that does not
/// read name none.
pub fn sessions(root: &CostPin, versions: &[(CostKey, Vec<u8>)]) -> BTreeSet<SessionDate> {
    above(root, versions)
        .flat_map(|(_, bytes)| match CostModel::origin(bytes) {
            Ok(Origin::Refitted(folding)) => folding.sessions(),
            Ok(Origin::Uploaded) | Ok(Origin::Unlinked(_)) | Err(_) => BTreeSet::new(),
        })
        .collect()
}

/// The versions of `versions` above `root` under its name, oldest first.
fn above<'a>(
    root: &CostPin,
    versions: &'a [(CostKey, Vec<u8>)],
) -> impl Iterator<Item = &'a (CostKey, Vec<u8>)> {
    let mut above: Vec<&(CostKey, Vec<u8>)> = versions
        .iter()
        .filter(|(key, _)| key.name() == root.key().name() && key.version() > root.key().version())
        .collect();
    above.sort_by_key(|(key, _)| key.version());
    above.into_iter()
}

/// Follows the lineage from `root` through the stored `versions` under its name, in any order: each version above it,
/// in order, joins the chain when it reads, names the verified version below as its prior, names only runs `journaled`
/// holds, and is stored as bytes a refit journaled; one naming a refused or unreached version is unreached, and any other
/// is refused. Refused only when the root does not open.
pub fn follow(
    root: &CostPin,
    versions: &[(CostKey, Vec<u8>)],
    journaled: &Journaled,
) -> Result<Followed, RootRefusal> {
    let (_, root_bytes) =
        versions
            .iter()
            .find(|(key, _)| key == root.key())
            .ok_or(RootRefusal::Absent {
                version: root.key().version(),
            })?;
    let mut model = CostModel::open(root, root_bytes).map_err(RootRefusal::Refused)?;
    let root_origin = CostModel::origin(root_bytes).map_err(RootRefusal::Refused)?;
    let mut folded: BTreeSet<RunId> = match &root_origin {
        Origin::Uploaded => BTreeSet::new(),
        Origin::Refitted(folding) => folding.folded().collect(),
        Origin::Unlinked(folding) => folding.runs.clone(),
    };
    folded.extend(ancestors(root, &root_origin, versions)?);
    let mut chain = vec![(root.clone(), root_origin)];
    let mut refusals = Vec::new();
    let mut skipped: BTreeSet<NonZeroU32> = BTreeSet::new();
    for (key, bytes) in above(root, versions) {
        if hangs_from(bytes, &skipped) {
            skipped.insert(key.version());
            continue;
        }
        match link(&chain, key, bytes, journaled) {
            Ok((pin, linked, origin)) => {
                match &origin {
                    Origin::Refitted(folding) => folded.extend(folding.folded()),
                    Origin::Uploaded | Origin::Unlinked(_) => {}
                }
                chain.push((pin, origin));
                model = linked;
            }
            Err(refusal) => {
                skipped.insert(key.version());
                refusals.push(refusal);
            }
        }
    }
    let unreached = u32::try_from(skipped.len() - refusals.len()).unwrap_or(u32::MAX);
    let (chosen, _) = chain.last().expect("the chain holds its root");
    let record = CostModelFollowed {
        root: root.clone(),
        chosen: chosen.clone(),
        length: NonZeroU32::new(u32::try_from(chain.len()).unwrap_or(u32::MAX))
            .expect("the chain holds its root"),
        chain: Chain::Lineage {
            refusals,
            unreached,
        },
    };
    Ok(Followed {
        record,
        model,
        chain,
        folded,
    })
}

/// The runs folded by every version `root`, of `origin`, descends from that was written in its session or after, so a
/// refit from it never folds them again: a linked refit's priors in turn, each checked against the pin naming it, and
/// below an unlinked refit, which names no prior, every version so written, as refits before the lineage wrote them
/// one on another.
fn ancestors(
    root: &CostPin,
    origin: &Origin,
    versions: &[(CostKey, Vec<u8>)],
) -> Result<BTreeSet<RunId>, RootRefusal> {
    let (session, mut below) = match origin {
        Origin::Uploaded => return Ok(BTreeSet::new()),
        Origin::Refitted(folding) => (folding.session, Below::Named(folding.prior.clone())),
        Origin::Unlinked(folding) => (folding.session, Below::Every(root.key().version())),
    };
    // The newest version read below the root that was written before its session, the one that ended the read.
    let before = versions
        .iter()
        .filter(|(key, _)| key.name() == root.key().name() && key.version() < root.key().version())
        .filter(|(_, bytes)| match CostModel::origin(bytes) {
            Ok(Origin::Refitted(folding)) => folding.session < session,
            Ok(Origin::Unlinked(folding)) => folding.session < session,
            Ok(Origin::Uploaded) | Err(_) => false,
        })
        .map(|(key, _)| key.version())
        .max();
    // A version below one written before the root's session was written before it too, so it carries none of its runs.
    let written_before = |version: NonZeroU32| before.is_some_and(|before| version < before);
    let mut runs = BTreeSet::new();
    loop {
        let prior = match below {
            Below::Named(prior) => prior,
            Below::Every(version) => {
                for (key, bytes) in versions
                    .iter()
                    .filter(|(key, _)| key.name() == root.key().name() && key.version() < version)
                    .filter(|(key, _)| !written_before(key.version()))
                {
                    let refused = |refusal| RootRefusal::AncestorRefused {
                        version: key.version(),
                        cause: AncestorCause::Unreadable(refusal),
                    };
                    match CostModel::origin(bytes).map_err(refused)? {
                        Origin::Refitted(folding) if folding.session >= session => {
                            runs.extend(folding.folded())
                        }
                        Origin::Unlinked(folding) if folding.session >= session => {
                            runs.extend(folding.runs)
                        }
                        Origin::Refitted(_) | Origin::Unlinked(_) | Origin::Uploaded => {}
                    }
                }
                return Ok(runs);
            }
        };
        let version = prior.key().version();
        if written_before(version) {
            return Ok(runs);
        }
        let Some((key, bytes)) = versions.iter().find(|(key, _)| key == prior.key()) else {
            return Err(RootRefusal::AncestorAbsent { version });
        };
        let refused = |cause| RootRefusal::AncestorRefused { version, cause };
        let stored = CostPin::of(key.clone(), bytes);
        if stored != prior {
            return Err(refused(AncestorCause::Digest {
                stored: stored.digest().clone(),
                named: prior.digest().clone(),
            }));
        }
        below = match CostModel::origin(bytes)
            .map_err(|refusal| refused(AncestorCause::Unreadable(refusal)))?
        {
            Origin::Refitted(folding) if folding.session >= session => {
                runs.extend(folding.folded());
                Below::Named(folding.prior)
            }
            Origin::Unlinked(folding) if folding.session >= session => {
                runs.extend(folding.runs);
                Below::Every(version)
            }
            Origin::Refitted(_) | Origin::Unlinked(_) | Origin::Uploaded => return Ok(runs),
        };
    }
}

/// Where the next of a root's ancestors is read: the version a linked refit names, or every version below an unlinked
/// refit's version.
enum Below {
    Named(CostPin),
    Every(NonZeroU32),
}

/// Whether the stored `bytes` are a refit whose prior is one of `skipped`, refused or unreached, so it is not reached.
fn hangs_from(bytes: &[u8], skipped: &BTreeSet<NonZeroU32>) -> bool {
    match CostModel::origin(bytes) {
        Ok(Origin::Refitted(folding)) => skipped.contains(&folding.prior.key().version()),
        Ok(Origin::Uploaded) | Ok(Origin::Unlinked(_)) | Err(_) => false,
    }
}

/// The pin, model and origin of version `key`, stored as `bytes`, as the link above the newest of `chain`, the verified
/// links root first, or why it is not.
fn link(
    chain: &[(CostPin, Origin)],
    key: &CostKey,
    bytes: &[u8],
    journaled: &Journaled,
) -> Result<(CostPin, CostModel, Origin), LinkRefusal> {
    let (below, _) = chain.last().expect("the chain holds its root");
    let version = key.version();
    let (model, origin) = CostModel::read(bytes).map_err(|refusal| LinkRefusal::Unreadable {
        version,
        cause: refusal.to_string(),
    })?;
    let folding = match &origin {
        Origin::Refitted(folding) => folding,
        Origin::Uploaded | Origin::Unlinked(_) => return Err(LinkRefusal::Unlinked { version }),
    };
    if &folding.prior != below {
        // A verified link other than the newest is a prior the newest's own link already names.
        let sibling = chain
            .windows(2)
            .find(|pair| pair[0].0 == folding.prior)
            .map(|pair| pair[1].0.key().version());
        return Err(match (folding.prior.key() == below.key(), sibling) {
            (true, Some(_) | None) => LinkRefusal::PriorDigest {
                version,
                prior: folding.prior.clone(),
                below: below.clone(),
            },
            (false, Some(sibling)) => LinkRefusal::Forked { version, sibling },
            (false, None) => LinkRefusal::OffChain {
                version,
                prior: folding.prior.clone(),
                below: below.clone(),
            },
        });
    }
    let unknown = folding.runs.iter().find_map(|(session, runs)| {
        let held = journaled.runs.get(session);
        runs.iter()
            .find(|run| !held.is_some_and(|held| held.contains(run)))
            .map(|run| (*session, *run))
    });
    if let Some((session, run)) = unknown {
        return Err(LinkRefusal::UnknownRun {
            version,
            session,
            run,
        });
    }
    let pin = CostPin::of(key.clone(), bytes);
    if !journaled.refits.contains(&pin) {
        return Err(LinkRefusal::Digest {
            version,
            stored: pin.digest().clone(),
            journaled: journaled
                .refits
                .iter()
                .filter(|journaled| journaled.key() == key)
                .map(|journaled| journaled.digest().clone())
                .collect(),
        });
    }
    Ok((pin, model, origin))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroU64;
    use std::str::FromStr;

    use chrono::{DateTime, NaiveDate, Utc};
    use proptest::prelude::*;
    use strum::IntoEnumIterator;
    use uuid::Uuid;

    use super::*;
    use crate::common::book::Book;
    use crate::common::cost::PerShare;
    use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
    use crate::common::cost::model::{CostBasis, CostEstimate, Folding, Origin, UnlinkedFolding};
    use crate::common::cost::refit::{CostedFill, NextVersion, next_version};
    use crate::common::journal::{Observation, Record, read};
    use crate::common::market::quote_bars::{Spread, StandingQuote};
    use crate::common::market::state::LastQuote;
    use crate::common::market::{Dollars, Price, Shares, Symbol};
    use crate::common::monoid::Tally;
    use crate::common::monoid::concatenate;
    use crate::common::order::{
        ClientOrderId, DecisionQuote, EntrySpread, FillId, OrderFilled, OrderRequest,
        OrderSubmitted, Pricing,
    };
    use crate::common::strategy::{Target, orders};

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    fn price(millionths: i64) -> Price {
        Price::from_ticks(millionths).unwrap()
    }

    fn symbol() -> Symbol {
        Symbol::new("AAA").unwrap()
    }

    fn run(id: u128) -> RunId {
        RunId::new(Uuid::from_u128(id))
    }

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
    }

    fn name() -> ModelName {
        ModelName::new("by_name").unwrap()
    }

    fn key(version: u32) -> CostKey {
        CostKey::new(name(), NonZeroU32::new(version).unwrap())
    }

    fn version(number: u32) -> NonZeroU32 {
        NonZeroU32::new(number).unwrap()
    }

    fn at() -> DateTime<Utc> {
        "2026-10-06T15:00:00Z".parse().unwrap()
    }

    fn model() -> CostModel {
        let free = FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), per_share(0)).unwrap(),
        };
        let costs = [1_000, 3_000].repeat(10);
        CostModel::new(
            CostBasis::ByName(BTreeMap::from([(
                symbol(),
                concatenate(
                    costs
                        .into_iter()
                        .map(|cost| CostEstimate::of(per_share(cost))),
                ),
            )])),
            free,
        )
    }

    /// The operator's uploaded root, version 1, and its pin.
    fn root() -> ((CostKey, Vec<u8>), CostPin) {
        let bytes = model().encode();
        let pin = CostPin::of(key(1), &bytes);
        ((key(1), bytes), pin)
    }

    /// The lineage walked past `refusals`, with `unreached` versions hanging from them.
    fn walked(refusals: Vec<LinkRefusal>, unreached: u32) -> Chain {
        Chain::Lineage {
            refusals,
            unreached,
        }
    }

    /// The version a refit came to, which these tests' fills always cost.
    fn wrote(refitting: Refitting) -> NextVersion {
        match refitting {
            Refitting::Next(next) => *next,
            Refitting::NothingCosted { uncosted } => panic!("{uncosted:?}"),
        }
    }

    /// The journal of `session` holding `lines`, as the refit reads it.
    fn journal(day: u32, lines: &[String]) -> (SessionDate, Vec<ReadLine>) {
        (session(day), read(&lines.join("\n")))
    }

    /// `follow`'s record and model.
    fn walk_from(
        root: &CostPin,
        versions: &[(CostKey, Vec<u8>)],
        journaled: &Journaled,
    ) -> Result<(CostModelFollowed, CostModel), RootRefusal> {
        follow(root, versions, journaled).map(|followed| (followed.record, followed.model))
    }

    fn line(run: RunId, sequence: u64, observation: Observation) -> String {
        Record::new(
            run,
            NonZeroU64::new(sequence).unwrap(),
            at(),
            None,
            observation,
        )
        .encode()
    }

    /// One run's journal: an entry into AAA admitted at a 2 cent spread, then its exit at that touch filled at the
    /// mirror of each of `prices` about the mid, so each fill costs what a buy at its price would.
    fn run_lines(id: RunId, prices: &[i64]) -> Vec<String> {
        let quote = StandingQuote::new(
            at(),
            price(50_000_000),
            price(50_020_000),
            Shares::whole(1).unwrap(),
            Shares::whole(1).unwrap(),
        )
        .unwrap();
        let decision = DecisionQuote::Quoted(LastQuote::of_standing(&quote));
        let submitted = |book: &Book, target: BTreeMap<Symbol, Shares>, sequence, spread| {
            let order = orders(book, &Target::new(target)).remove(0);
            let pricing = Pricing::of(&order, decision).unwrap();
            let request = OrderRequest::priced(order, ClientOrderId::new(id, sequence), pricing);
            Observation::OrderSubmitted(OrderSubmitted::of(&request, decision, spread))
        };
        let held = BTreeMap::from([(symbol(), Shares::whole(1).unwrap())]);
        let entry = submitted(
            &Book::default(),
            held,
            0,
            EntrySpread::Admitted(crate::common::order::AdmittedEntry::new(
                Spread::from_ticks(20_000),
                crate::common::drift::priced_fixture(20_000, 5_000, 1_000),
            )),
        );
        let bought = crate::common::book::Fill::new(
            at(),
            symbol(),
            crate::common::book::Side::Buy,
            Shares::whole(1).unwrap(),
            price(50_020_000),
            crate::common::market::DollarVolume::default(),
        )
        .unwrap();
        let exit = submitted(
            &Book::of(&bought),
            BTreeMap::new(),
            1,
            EntrySpread::Reducing,
        );
        let fills = prices.iter().enumerate().map(|(index, ticks)| {
            let filled = OrderFilled::new(
                ClientOrderId::new(id, 1),
                FillId::new(format!("fill-{index}")),
                at(),
                Shares::whole(1).unwrap(),
                price(100_020_000 - ticks),
            );
            line(id, index as u64 + 3, Observation::OrderFilled(filled))
        });
        [line(id, 1, entry), line(id, 2, exit)]
            .into_iter()
            .chain(fills)
            .collect()
    }

    /// A lineage as the trader's refit writes it: the stored versions, root first, each session's journal lines as the
    /// hosts that wrote them together hold them, and each host's own.
    struct Written {
        stored: Vec<(CostKey, Vec<u8>)>,
        sessions: Vec<Vec<String>>,
        hosts: Vec<[Vec<String>; 2]>,
    }

    impl Written {
        fn journaled(&self) -> Journaled {
            journaled_of(&self.sessions)
        }

        /// What `host`'s own journals hold, as a host that read no other's would follow from.
        fn journaled_by(&self, host: usize) -> Journaled {
            let own: Vec<Vec<String>> = self.hosts.iter().map(|by| by[host].clone()).collect();
            journaled_of(&own)
        }

        fn pin(&self, index: usize) -> CostPin {
            let (key, bytes) = &self.stored[index];
            CostPin::of(key.clone(), bytes)
        }
    }

    /// What the journals of `sessions`, the first on 2026-10-01, hold.
    fn journaled_of(sessions: &[Vec<String>]) -> Journaled {
        concatenate(sessions.iter().enumerate().map(|(day, lines)| {
            let (session, lines) = journal(day as u32 + 1, lines);
            Journaled::of(session, &lines)
        }))
    }

    /// `followed`'s refit on `day` into the version after the newest of `stored`, journaled at that day's midnight.
    fn refit_on(
        followed: &Followed,
        stored: &[(CostKey, Vec<u8>)],
        reach: Reach,
        journals: &[(SessionDate, Vec<ReadLine>)],
        day: u32,
    ) -> Result<Refitting, RefitRefusal> {
        let newest = stored
            .iter()
            .map(|(key, _)| key)
            .max_by_key(|key| key.version())
            .expect("a lineage stores its root");
        followed.next_version(
            newest,
            reach,
            BTreeSet::new(),
            journals,
            session(day),
            session(day).midnight(),
        )
    }

    /// Runs that follow the lineage at once, each its host, 0 or 1, and its fill prices.
    type Wave = Vec<(usize, Vec<i64>)>;

    /// Writes `sessions`, each a list of runs' fill prices, as one host running them one after another does.
    fn written(sessions: &[Vec<Vec<i64>>]) -> Written {
        let waves: Vec<Vec<Wave>> = sessions
            .iter()
            .map(|runs| {
                runs.iter()
                    .map(|prices| vec![(0, prices.clone())])
                    .collect()
            })
            .collect();
        written_by(&waves)
    }

    /// Writes `sessions`, each a list of waves of runs, each run its host, 0 or 1, and its fill prices, as the trader
    /// does under the lineage rule: every run of a wave follows the lineage at its start before any of the wave
    /// refits, as hosts running at once do, and at its end refits the version it followed from the journals its walk
    /// reaches into the version after the newest stored, journals the record in its host's journal and stores the
    /// version unless its key is stored already, as `Bucket::create` refuses.
    fn written_by(sessions: &[Vec<Wave>]) -> Written {
        let (root_version, root_pin) = root();
        let mut stored = vec![root_version];
        let mut journals: Vec<Vec<String>> = Vec::new();
        let mut hosts: Vec<[Vec<String>; 2]> = Vec::new();
        let mut next_run = 1;
        for (day, waves) in sessions.iter().enumerate() {
            let today = day as u32 + 1;
            let mut lines = Vec::new();
            let mut by_host: [Vec<String>; 2] = Default::default();
            for wave in waves {
                let so_far: Vec<Vec<String>> =
                    journals.iter().cloned().chain([lines.clone()]).collect();
                let journaled = journaled_of(&so_far);
                let lineages: Vec<Followed> = wave
                    .iter()
                    .map(|_| follow(&root_pin, &stored, &journaled).unwrap())
                    .collect();
                for ((host, prices), lineage) in wave.iter().zip(lineages) {
                    let id = run(next_run);
                    next_run += 1;
                    let mut ran = run_lines(id, prices);
                    let followed =
                        Observation::CostModelFollowed(Box::new(lineage.record().clone()));
                    ran.push(line(id, prices.len() as u64 + 3, followed));
                    lines.extend(ran.iter().cloned());
                    by_host[*host].extend(ran);
                    let read: Vec<_> = journals
                        .iter()
                        .chain([&lines])
                        .enumerate()
                        .map(|(day, lines)| journal(day as u32 + 1, lines))
                        .collect();
                    let reach = lineage.walk(session(today)).reach(&read);
                    match refit_on(&lineage, &stored, reach, &read, today) {
                        Ok(Refitting::Next(next)) => {
                            let record = Observation::CostModelRefitted(Box::new(next.refitted));
                            let record = line(id, prices.len() as u64 + 4, record);
                            lines.push(record.clone());
                            by_host[*host].push(record);
                            if stored.iter().all(|(key, _)| *key != next.key) {
                                stored.push((next.key, next.bytes));
                            }
                        }
                        Ok(Refitting::NothingCosted { .. }) => {}
                        Err(refusal) => panic!("{refusal}"),
                    }
                }
            }
            journals.push(lines);
            hosts.push(by_host);
        }
        Written {
            stored,
            sessions: journals,
            hosts,
        }
    }

    /// Rooted at a refit whose session also wrote the version it refit, the lineage carries both versions' runs as
    /// folded, so the next session's refit folds neither again; an ancestor that was not read refuses the root.
    #[test]
    fn test_a_root_refit_carries_the_runs_its_same_session_ancestors_folded() {
        let written = written(&[vec![vec![50_020_000], vec![50_016_000]]]);
        assert_eq!(written.stored.len(), 3);
        let root = written.pin(2);
        let followed = follow(&root, &written.stored, &written.journaled()).unwrap();
        assert_eq!(followed.folded, BTreeSet::from([run(1), run(2)]));
        let read = vec![journal(1, &written.sessions[0]), journal(2, &[])];
        let reach = followed.walk(session(2)).reach(&read);
        assert!(matches!(
            refit_on(&followed, &written.stored, reach, &read, 2),
            Ok(Refitting::NothingCosted { .. })
        ));
        let without = |version: u32| -> Vec<(CostKey, Vec<u8>)> {
            written
                .stored
                .iter()
                .filter(|(key, _)| key.version().get() != version)
                .cloned()
                .collect()
        };
        assert_eq!(
            follow(&root, &without(2), &written.journaled()).map(|_| ()),
            Err(RootRefusal::AncestorAbsent {
                version: version(2)
            })
        );
        // With nothing read below the root, no version shows the missing ancestor was written before its session.
        assert_eq!(
            follow(&root, &written.stored[2..], &written.journaled()).map(|_| ()),
            Err(RootRefusal::AncestorAbsent {
                version: version(2)
            })
        );
        let mut altered = written.stored.clone();
        altered[1].1 = model().encode();
        assert!(matches!(
            follow(&root, &altered, &written.journaled()),
            Err(RootRefusal::AncestorRefused { version: refused, .. }) if refused == version(2)
        ));
    }

    /// Rooted at a refit stored before refits named their prior, the lineage carries the runs of every version below it
    /// written in its session or after, since those refits each folded into the one before, and of none written before.
    #[test]
    fn test_an_unlinked_root_carries_the_runs_of_its_sessions_versions_below_it() {
        let ((upload_key, upload_bytes), _) = root();
        let stored = vec![
            (upload_key, upload_bytes),
            (
                key(2),
                stored_unlinked(
                    &model(),
                    "2026-09-30",
                    &["00000000-0000-0000-0000-000000000001"],
                ),
            ),
            (
                key(3),
                stored_unlinked(
                    &model(),
                    "2026-10-01",
                    &["00000000-0000-0000-0000-000000000002"],
                ),
            ),
            (
                key(4),
                stored_unlinked(
                    &model(),
                    "2026-10-01",
                    &["00000000-0000-0000-0000-000000000003"],
                ),
            ),
        ];
        let rooted = CostPin::of(key(4), &stored[3].1);
        let followed = follow(&rooted, &stored, &Journaled::default()).unwrap();
        assert_eq!(followed.folded, BTreeSet::from([run(2), run(3)]));
    }

    /// A lineage's read goes on above and through its root, then below it through the root's session, and ends at the
    /// first version written before; a root uploaded names no session and ends it.
    #[test]
    fn test_a_lineage_read_goes_below_its_root_through_the_roots_session() {
        let written = written(&[
            vec![vec![50_020_000]],
            vec![vec![50_016_000], vec![50_010_000]],
        ]);
        assert_eq!(written.stored.len(), 4);
        let steps = |root: usize| {
            let mut read = LineageRead::new(&written.pin(root));
            written
                .stored
                .iter()
                .rev()
                .map(|(key, bytes)| read.step(key, bytes))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            steps(3),
            [Step::Continue, Step::Continue, Step::End, Step::Continue]
        );
        assert_eq!(
            steps(2),
            [Step::Continue, Step::Continue, Step::End, Step::Continue]
        );
        assert_eq!(steps(0)[3], Step::End);
    }

    #[test]
    fn test_follow_names_agree_between_strum_and_serde() {
        for follow in Follow::iter() {
            let serialized = serde_json::to_string(&follow).unwrap();
            assert_eq!(serialized, format!("\"{follow}\""));
            assert_eq!(Follow::from_str(&follow.to_string()), Ok(follow));
        }
        assert_eq!(Follow::Lineage.to_string(), "lineage");
    }

    /// The exact pin reads as it always has; the same table with `follow = "lineage"` names a root, and any other rule
    /// or field is refused.
    #[test]
    fn test_a_cost_table_reads_as_a_pin_or_a_lineage() {
        #[derive(Debug, Deserialize)]
        struct Table {
            cost: CostRule,
        }
        let digest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let table = |rule: &str| {
            toml::from_str::<Table>(&format!(
                "[cost]\nname = \"by_name\"\nversion = 3\nsha256 = \"{digest}\"\n{rule}"
            ))
            .map(|table| table.cost)
        };
        let pin = CostPin::of(key(3), b"");
        assert_eq!(table("").unwrap(), CostRule::Pinned(pin.clone()));
        assert_eq!(
            table("follow = \"pin\"").unwrap(),
            CostRule::Pinned(pin.clone())
        );
        let lineage = table("follow = \"lineage\"").unwrap();
        assert_eq!(lineage, CostRule::Lineage { root: pin.clone() });
        assert_eq!(lineage.root(), &pin);
        assert_eq!(CostRule::Pinned(pin.clone()).root(), &pin);
        assert!(table("follow = \"newest\"").is_err());
        assert!(table("follow = \"lineage\"\nwindow = 5").is_err());
    }

    /// The journals hold every run that journaled a readable line and the pin of each refit they recorded, and
    /// combining two sessions' holds both.
    #[test]
    fn test_journaled_holds_every_run_and_each_refits_pin() {
        let written = written(&[vec![vec![50_020_000], vec![]], vec![vec![50_016_000]]]);
        assert_eq!(written.stored.len(), 3);
        let of = |day: u32| {
            let (session, lines) = journal(day, &written.sessions[day as usize - 1]);
            Journaled::of(session, &lines)
        };
        let (first, second) = (of(1), of(2));
        assert_eq!(
            (first.runs.clone(), first.refits.clone()),
            (
                BTreeMap::from([(session(1), BTreeSet::from([run(1), run(2)]))]),
                vec![written.pin(1)]
            )
        );
        assert_eq!(
            (second.runs.clone(), second.refits.clone()),
            (
                BTreeMap::from([(session(2), BTreeSet::from([run(3)]))]),
                vec![written.pin(2)]
            )
        );
        let both = first.clone().combine(second.clone());
        assert_eq!(
            both.runs,
            BTreeMap::from([
                (session(1), BTreeSet::from([run(1), run(2)])),
                (session(2), BTreeSet::from([run(3)])),
            ])
        );
        assert_eq!(both.refits, [written.pin(1), written.pin(2)]);
        assert_eq!(Journaled::empty().combine(first.clone()), first);
        assert_eq!(first.clone().combine(Journaled::empty()), first);
        let torn = format!("{}\n{{\"run_id\":", written.sessions[1].join("\n"));
        assert_eq!(Journaled::of(session(2), &read(&torn)), second);
    }

    /// Each refit version names the session it was written in and each folded run's; the root and a version that does
    /// not read name none.
    #[test]
    fn test_the_sessions_a_lineage_names_are_its_refits() {
        let written = written(&[vec![vec![50_020_000]], vec![vec![]], vec![vec![50_016_000]]]);
        let mut stored = written.stored.clone();
        stored.push((key(9), b"{}".to_vec()));
        assert_eq!(
            sessions(&root().1, &stored),
            BTreeSet::from([session(1), session(3)])
        );
    }

    /// A lineage the refit wrote is followed to its newest version, the record naming the root, the version chosen and
    /// the chain's length with the root.
    #[test]
    fn test_a_written_lineage_is_followed_to_its_newest_version() {
        let written = written(&[
            vec![vec![50_020_000], vec![50_016_000]],
            vec![vec![50_010_000]],
        ]);
        let (followed, model) =
            walk_from(&root().1, &written.stored, &written.journaled()).unwrap();
        assert_eq!(
            (followed.chosen(), followed.length().get(), followed.chain()),
            (&written.pin(3), 4, &walked(vec![], 0))
        );
        let (newest, _) = CostModel::read(&written.stored[3].1).unwrap();
        assert_eq!(model, newest);
        let journaled = serde_json::to_value(&followed).unwrap();
        assert_eq!(journaled["root"]["version"], 1);
        assert_eq!(journaled["chosen"]["version"], 4);
        assert_eq!(journaled["length"], 4);
        assert_eq!(
            journaled["chain"],
            serde_json::json!({"chain": "lineage", "refusals": [], "unreached": 0})
        );
        assert_eq!(
            serde_json::from_value::<CostModelFollowed>(journaled).unwrap(),
            followed
        );
    }

    /// Runs a refused version folded never reached the verified chain, so the lineage's refit folds them again into the
    /// version below it, where the exact pin's refit folds only the rest into the newest stored version.
    #[test]
    fn test_a_lineage_refit_folds_again_what_a_refused_version_folded() {
        let written = written(&[vec![vec![50_020_000]]]);
        let mut stored = written.stored.clone();
        let (model, origin) = CostModel::read(&stored[1].1).unwrap();
        let folding = match origin {
            Origin::Refitted(folding) => folding,
            Origin::Uploaded | Origin::Unlinked(_) => panic!("version 2 is unlinked"),
        };
        let fill = CostedFill::new(symbol(), Spread::from_ticks(20_000), per_share(1));
        stored[1].1 = model.refit(&[fill]).encode_folding(&folding);
        let mut lines = written.sessions[0].clone();
        lines.extend(run_lines(run(2), &[50_016_000]));
        let today = [journal(1, &lines)];
        let journaled = written
            .journaled()
            .combine(Journaled::of(session(1), &today[0].1));
        let lineage = follow(&root().1, &stored, &journaled).unwrap();
        let reach = lineage.walk(session(1)).reach(&today);
        let next = wrote(refit_on(&lineage, &stored, reach.clone(), &today, 1).unwrap());
        assert_eq!(
            (next.key.version().get(), next.refitted.prior()),
            (3, &root().1)
        );
        let (_, origin) = CostModel::read(&next.bytes).unwrap();
        assert_eq!(
            origin,
            Origin::Refitted(Folding {
                prior: root().1,
                session: session(1),
                runs: BTreeMap::from([(session(1), BTreeSet::from([run(1), run(2)]))]),
            })
        );
        let newest_first: Vec<_> = stored.iter().rev().cloned().collect();
        let pinned = wrote(
            next_version(
                &root().1,
                &newest_first,
                reach,
                BTreeSet::new(),
                &today,
                session(1),
                session(1).midnight(),
            )
            .unwrap(),
        );
        let (_, origin) = CostModel::read(&pinned.bytes).unwrap();
        assert_eq!(
            (pinned.refitted.prior(), origin),
            (
                &CostPin::of(key(2), &stored[1].1),
                Origin::Refitted(Folding {
                    prior: CostPin::of(key(2), &stored[1].1),
                    session: session(1),
                    runs: BTreeMap::from([(session(1), BTreeSet::from([run(2)]))]),
                })
            )
        );
    }

    /// The root alone is a chain of one; a root not read or not the bytes the playbook pins refuses outright.
    #[test]
    fn test_only_a_root_that_does_not_open_refuses() {
        let ((root_key, root_bytes), pin) = root();
        let alone = [(root_key.clone(), root_bytes.clone())];
        let (followed, model) = walk_from(&pin, &alone, &Journaled::default()).unwrap();
        assert_eq!(
            (followed.chosen(), followed.length().get(), followed.chain()),
            (&pin, 1, &walked(vec![], 0))
        );
        assert_eq!(model, CostModel::read(&root_bytes).unwrap().0);
        assert_eq!(
            walk_from(&pin, &[(key(2), root_bytes.clone())], &Journaled::default()),
            Err(RootRefusal::Absent {
                version: version(1)
            })
        );
        let other = CostPin::of(key(1), b"other");
        assert_eq!(
            walk_from(&other, &alone, &Journaled::default()),
            Err(RootRefusal::Refused(CostOpenRefusal::Digest {
                pinned: Digest::of(b"other"),
                actual: Digest::of(&root_bytes),
            }))
        );
    }

    /// An uploaded version above the root names no prior and ends the chain, as one that does not read does; a version
    /// below the root is not walked, and the exact pin's record names no chain.
    #[test]
    fn test_an_uploaded_or_unreadable_version_ends_the_chain() {
        let written = written(&[vec![vec![50_020_000]], vec![vec![50_016_000]]]);
        let journaled = written.journaled();
        let mut uploaded = written.stored.clone();
        uploaded[1].1 = model().encode();
        let (followed, _) = walk_from(&root().1, &uploaded, &journaled).unwrap();
        assert_eq!(
            (followed.chosen(), followed.chain()),
            (
                &root().1,
                &walked(
                    vec![LinkRefusal::Unlinked {
                        version: version(2)
                    }],
                    1
                )
            )
        );
        let mut unreadable = written.stored.clone();
        unreadable[2].1 = b"{}".to_vec();
        let (followed, _) = walk_from(&root().1, &unreadable, &journaled).unwrap();
        assert_eq!(followed.chosen(), &written.pin(1));
        match followed.chain() {
            Chain::Lineage {
                refusals,
                unreached,
            } => match refusals.as_slice() {
                [LinkRefusal::Unreadable { version, .. }] => {
                    assert_eq!((version.get(), unreached), (3, &0))
                }
                [..] => panic!("{refusals:?}"),
            },
            Chain::Pinned => panic!("pinned"),
        }
        let mut below = written.stored.clone();
        below.insert(0, (key(1), b"below".to_vec()));
        below[1].0 = key(2);
        let rooted = CostPin::of(key(2), &below[1].1);
        let (followed, _) = walk_from(&rooted, &below[..2], &journaled).unwrap();
        assert_eq!(
            (followed.chosen(), followed.chain()),
            (&rooted, &walked(vec![], 0))
        );
        assert_eq!(
            CostModelFollowed::pinned(&rooted),
            CostModelFollowed {
                root: rooted.clone(),
                chosen: rooted,
                length: NonZeroU32::MIN,
                chain: Chain::Pinned,
            }
        );
    }

    /// `model` stored by #1472's writer as a refit stored it before refits named their prior: the session and the runs,
    /// but no prior.
    fn stored_unlinked(model: &CostModel, session: &str, runs: &[&str]) -> Vec<u8> {
        let folding: UnlinkedFolding =
            serde_json::from_value(serde_json::json!({"session": session, "runs": runs})).unwrap();
        model.encode_unlinked(&folding)
    }

    /// The bytes #1472's writer stored an unlinked refit as, pinned so a change to how a stored version serializes is
    /// seen rather than carried into the fixtures that stand for #1472's versions.
    #[test]
    fn test_an_unlinked_refit_is_stored_as_1472_wrote_it() {
        let bytes = stored_unlinked(
            &model(),
            "2026-10-01",
            &["00000000-0000-0000-0000-000000000001"],
        );
        assert_eq!(
            Digest::of(&bytes).as_str(),
            "9c57b84e0b8434e18486d939dfb94b3ff35b04ecaa3bdf4b792a2c4f170b1c3d"
        );
    }

    /// A `cost_model_refitted` line as a refit journaled it before records named their reach.
    fn journaled_unreached(id: RunId, sequence: u64, prior: CostPin, refit: CostPin) -> String {
        let costed = costed(
            &[journal(1, &run_lines(id, &[50_020_000]))],
            &BTreeSet::new(),
        );
        let reach = Reach::Unfollowed {
            session: session(1),
        };
        let record =
            CostModelRefitted::new(prior, refit, reach, BTreeSet::new(), &model(), &costed);
        let encoded = line(
            id,
            sequence,
            Observation::CostModelRefitted(Box::new(record)),
        );
        let mut fields: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        fields["payload"]
            .as_object_mut()
            .unwrap()
            .remove("reach")
            .unwrap();
        serde_json::to_string(&fields).unwrap()
    }

    /// An unlinked refit roots a lineage and records naming no reach read as journal input; an unlinked refit above the
    /// root ends the chain, so the next refit folds into the root what that version folded and none of what the root did.
    #[test]
    fn test_an_unlinked_refit_roots_a_lineage_and_one_above_it_ends_the_chain() {
        let ((upload_key, upload_bytes), upload) = root();
        let first = "00000000-0000-0000-0000-000000000001";
        let third = "00000000-0000-0000-0000-000000000003";
        let rooted_bytes = stored_unlinked(&model(), "2026-10-01", &[first]);
        let rooted = CostPin::of(key(2), &rooted_bytes);
        let above_bytes = stored_unlinked(&model(), "2026-10-01", &[third]);
        let above = CostPin::of(key(3), &above_bytes);
        assert_eq!(
            CostModel::origin(&rooted_bytes),
            Ok(Origin::Unlinked(UnlinkedFolding {
                session: session(1),
                runs: BTreeSet::from([run(1)]),
            }))
        );
        let mut yesterday = run_lines(run(1), &[50_020_000]);
        yesterday.push(journaled_unreached(run(1), 3, upload, rooted.clone()));
        yesterday.extend(run_lines(run(3), &[50_016_000]));
        yesterday.push(journaled_unreached(
            run(3),
            3,
            rooted.clone(),
            above.clone(),
        ));
        let stored = vec![
            (upload_key, upload_bytes),
            (key(2), rooted_bytes),
            (key(3), above_bytes),
        ];
        let today = run_lines(run(4), &[50_010_000]);
        let journals = [journal(1, &yesterday), journal(2, &today)];
        let journaled = Journaled::of(session(1), &journals[0].1)
            .combine(Journaled::of(session(2), &journals[1].1));
        assert_eq!(journaled.refits, [rooted.clone(), above.clone()]);
        let lineage = follow(&rooted, &stored, &journaled).unwrap();
        assert_eq!(
            (
                lineage.record().chosen(),
                lineage.record().length().get(),
                lineage.record().chain()
            ),
            (
                &rooted,
                1,
                &walked(
                    vec![LinkRefusal::Unlinked {
                        version: version(3)
                    }],
                    0
                )
            )
        );
        let reach = lineage.walk(session(2)).reach(&journals);
        assert_eq!(
            reach,
            Reach::Refitted {
                session: session(1)
            }
        );
        let next = wrote(refit_on(&lineage, &stored, reach, &journals, 2).unwrap());
        let (_, origin) = CostModel::read(&next.bytes).unwrap();
        assert_eq!(
            (next.key.version().get(), origin),
            (
                4,
                Origin::Refitted(Folding {
                    prior: rooted.clone(),
                    session: session(2),
                    runs: BTreeMap::from([
                        (session(1), BTreeSet::from([run(3)])),
                        (session(2), BTreeSet::from([run(4)])),
                    ]),
                })
            )
        );
        let uncosted = costed(&journals, &BTreeSet::from([run(1)]))
            .uncosted()
            .clone();
        assert_eq!(uncosted, Tally::empty());
    }

    /// Two hosts following at once each refit the version they followed, as a replacement box does while the first
    /// still runs: each writes after the newest stored, so neither write is refused, and the later is refused as a fork
    /// of the earlier rather than as an altered prior.
    #[test]
    fn test_two_hosts_refitting_at_once_fork_and_the_later_is_refused_as_forked() {
        let written = written_by(&[vec![vec![(0, vec![50_020_000]), (1, vec![50_016_000])]]]);
        let versions: Vec<u32> = written
            .stored
            .iter()
            .map(|(key, _)| key.version().get())
            .collect();
        assert_eq!(versions, [1, 2, 3]);
        let (followed, _) = walk_from(&root().1, &written.stored, &written.journaled()).unwrap();
        assert_eq!(
            (followed.chosen(), followed.length().get(), followed.chain()),
            (
                &written.pin(1),
                2,
                &walked(
                    vec![LinkRefusal::Forked {
                        version: version(3),
                        sibling: version(2)
                    }],
                    0
                )
            )
        );
    }

    /// A session two hosts journaled, the second replacing the first, verifies through both hosts' refits when both
    /// journals are read, and from the second host's alone the first's refit names a run no journal read holds.
    #[test]
    fn test_a_session_two_hosts_journaled_verifies_only_through_both_journals() {
        let written = written_by(&[vec![
            vec![(0, vec![50_020_000])],
            vec![(1, vec![50_016_000])],
        ]]);
        assert_eq!(written.stored.len(), 3);
        let (both, _) = walk_from(&root().1, &written.stored, &written.journaled()).unwrap();
        assert_eq!(
            (both.chosen(), both.length().get(), both.chain()),
            (&written.pin(2), 3, &walked(vec![], 0))
        );
        let (second, _) = walk_from(&root().1, &written.stored, &written.journaled_by(1)).unwrap();
        assert_eq!(
            (second.chosen(), second.length().get(), second.chain()),
            (
                &root().1,
                1,
                &walked(
                    vec![LinkRefusal::UnknownRun {
                        version: version(2),
                        session: session(1),
                        run: run(1)
                    }],
                    1
                )
            )
        );
    }

    /// A version another host stored while the run traded is newer than any the run saw at its start, so the refit
    /// writes after it rather than onto its key, which `Bucket::create` would refuse.
    #[test]
    fn test_the_refit_writes_after_the_newest_version_stored_since_the_run_started() {
        let (root_version, root_pin) = root();
        let lineage = follow(&root_pin, &[root_version], &Journaled::default()).unwrap();
        let journals = [journal(1, &run_lines(run(1), &[50_020_000]))];
        let reach = lineage.walk(session(1)).reach(&journals);
        let next = wrote(
            lineage
                .next_version(
                    &key(4),
                    reach,
                    BTreeSet::new(),
                    &journals,
                    session(1),
                    session(1).midnight(),
                )
                .unwrap(),
        );
        assert_eq!(next.key.version().get(), 5);
    }

    /// A refit journaled after midnight Eastern is filed in the next session's journal, so the version it writes names
    /// that session and a lineage reading the sessions its versions name reads the record that vouches for it.
    #[test]
    fn test_a_refit_journaled_after_midnight_is_verified_from_the_journal_it_is_filed_in() {
        let (root_version, root_pin) = root();
        let mut stored = vec![root_version];
        let lineage = follow(&root_pin, &stored, &Journaled::default()).unwrap();
        let lines = run_lines(run(1), &[50_020_000]);
        let journals = [journal(1, &lines)];
        let reach = lineage.walk(session(1)).reach(&journals);
        let after_midnight: DateTime<Utc> = "2026-10-02T04:10:00Z".parse().unwrap();
        let next = wrote(
            lineage
                .next_version(
                    &key(1),
                    reach,
                    BTreeSet::new(),
                    &journals,
                    session(1),
                    after_midnight,
                )
                .unwrap(),
        );
        let record = Record::new(
            run(1),
            NonZeroU64::new(9).unwrap(),
            after_midnight,
            None,
            Observation::CostModelRefitted(Box::new(next.refitted)),
        );
        assert_eq!(record.session(), session(2));
        let filed = BTreeMap::from([
            (session(1), journals[0].1.clone()),
            (session(2), read(&record.encode())),
        ]);
        stored.push((next.key.clone(), next.bytes.clone()));
        let journaled = concatenate(sessions(&root_pin, &stored).into_iter().map(|session| {
            Journaled::of(session, filed.get(&session).map_or(&[][..], Vec::as_slice))
        }));
        let followed = follow(&root_pin, &stored, &journaled).unwrap();
        assert_eq!(
            (followed.record().chosen(), followed.record().chain()),
            (&CostPin::of(key(2), &next.bytes), &walked(vec![], 0))
        );
    }

    /// A version below an unlinked root that does not read, numbered below one written before the root's session, was
    /// written before it too and so carries no run the root does: the root is followed rather than refused.
    #[test]
    fn test_an_unreadable_version_written_before_the_roots_session_does_not_refuse_it() {
        let stored = vec![
            (key(1), b"not a cost model".to_vec()),
            (
                key(2),
                stored_unlinked(
                    &model(),
                    "2026-10-01",
                    &["00000000-0000-0000-0000-000000000001"],
                ),
            ),
            (
                key(3),
                stored_unlinked(
                    &model(),
                    "2026-10-02",
                    &["00000000-0000-0000-0000-000000000002"],
                ),
            ),
        ];
        let rooted = CostPin::of(key(3), &stored[2].1);
        assert_eq!(
            follow(&rooted, &stored, &Journaled::default()).map(|followed| followed.folded),
            Ok(BTreeSet::from([run(2)]))
        );
        let unread = vec![stored[0].clone(), stored[2].clone()];
        assert!(matches!(
            follow(&rooted, &unread, &Journaled::default()),
            Err(RootRefusal::AncestorRefused { version: refused, .. }) if refused == version(1)
        ));
    }

    /// A version whose prior names the version below with other bytes is refused as naming other bytes, and one
    /// naming another version as off the chain.
    #[test]
    fn test_a_prior_naming_other_bytes_is_refused_apart_from_one_naming_another_version() {
        let written = written(&[vec![vec![50_020_000]]]);
        let (model, origin) = CostModel::read(&written.stored[1].1).unwrap();
        let folding = match origin {
            Origin::Refitted(folding) => folding,
            Origin::Uploaded | Origin::Unlinked(_) => panic!("version 2 is a linked refit"),
        };
        let refused = |prior: CostPin| {
            let bytes = model.encode_folding(&Folding {
                prior,
                ..folding.clone()
            });
            let stored = vec![written.stored[0].clone(), (key(2), bytes)];
            let (followed, _) = walk_from(&root().1, &stored, &written.journaled()).unwrap();
            followed.chain().clone()
        };
        let other_bytes = CostPin::of(key(1), b"other");
        let other_version = CostPin::of(key(8), b"other");
        assert_eq!(
            refused(other_bytes.clone()),
            walked(
                vec![LinkRefusal::PriorDigest {
                    version: version(2),
                    prior: other_bytes,
                    below: root().1
                }],
                0
            )
        );
        assert_eq!(
            refused(other_version.clone()),
            walked(
                vec![LinkRefusal::OffChain {
                    version: version(2),
                    prior: other_version,
                    below: root().1
                }],
                0
            )
        );
    }

    /// One alteration of one stored link.
    #[derive(Debug, Clone, Copy)]
    enum Alteration {
        /// The estimates change and the lineage stays.
        Bytes,
        /// The prior names the right version with other bytes.
        PriorDigest,
        /// The prior names a version that is not the one below.
        PriorVersion,
        /// A run no session journal holds is added.
        UnknownRun,
        /// A run the journals hold is dropped.
        DroppedRun,
    }

    /// `bytes` of version `number` altered by `alteration`, with the refusal the follower owes it.
    fn altered(bytes: &[u8], number: u32, alteration: Alteration) -> (Vec<u8>, LinkRefusal) {
        let (model, origin) = CostModel::read(bytes).unwrap();
        let folding = match origin {
            Origin::Refitted(folding) => folding,
            Origin::Uploaded | Origin::Unlinked(_) => panic!("version {number} is the root"),
        };
        let unjournaled = |altered: &[u8]| LinkRefusal::Digest {
            version: version(number),
            stored: Digest::of(altered),
            journaled: vec![Digest::of(bytes)],
        };
        let relinked = |prior: CostPin, runs: BTreeMap<SessionDate, BTreeSet<RunId>>| {
            model.encode_folding(&Folding {
                prior,
                session: folding.session,
                runs,
            })
        };
        let runs = folding.runs.clone();
        match alteration {
            Alteration::Bytes => {
                let fill = CostedFill::new(symbol(), Spread::from_ticks(20_000), per_share(7_000));
                let altered = model.refit(&[fill]).encode_folding(&folding);
                let refusal = unjournaled(&altered);
                (altered, refusal)
            }
            Alteration::PriorDigest | Alteration::PriorVersion => {
                let prior = match alteration {
                    Alteration::PriorDigest => CostPin::of(folding.prior.key().clone(), b"other"),
                    Alteration::PriorVersion
                    | Alteration::Bytes
                    | Alteration::UnknownRun
                    | Alteration::DroppedRun => CostPin::of(key(number + 7), b"other"),
                };
                let refusal = match alteration {
                    Alteration::PriorDigest => LinkRefusal::PriorDigest {
                        version: version(number),
                        prior: prior.clone(),
                        below: folding.prior.clone(),
                    },
                    Alteration::PriorVersion
                    | Alteration::Bytes
                    | Alteration::UnknownRun
                    | Alteration::DroppedRun => LinkRefusal::OffChain {
                        version: version(number),
                        prior: prior.clone(),
                        below: folding.prior.clone(),
                    },
                };
                (relinked(prior, runs), refusal)
            }
            Alteration::UnknownRun => {
                let mut runs = runs;
                runs.entry(folding.session).or_default().insert(run(999));
                let refusal = LinkRefusal::UnknownRun {
                    version: version(number),
                    session: folding.session,
                    run: run(999),
                };
                (relinked(folding.prior.clone(), runs), refusal)
            }
            Alteration::DroppedRun => {
                let mut runs = runs;
                let mut first = runs.first_entry().expect("a refit folds at least one run");
                let dropped = *first.get().first().expect("a session names a run");
                first.get_mut().remove(&dropped);
                if first.get().is_empty() {
                    first.remove();
                }
                let altered = relinked(folding.prior.clone(), runs);
                let refusal = unjournaled(&altered);
                (altered, refusal)
            }
        }
    }

    fn any_sessions() -> impl Strategy<Value = Vec<Vec<Vec<i64>>>> {
        let run = prop::collection::vec(49_990_000i64..50_030_000, 0..5);
        prop::collection::vec(prop::collection::vec(run, 1..4), 1..5)
    }

    /// Sessions of runs one after another, each on either host, a session with none journaling nothing.
    fn any_hosted_sessions() -> impl Strategy<Value = Vec<Vec<Wave>>> {
        let run = (
            0..2usize,
            prop::collection::vec(49_990_000i64..50_030_000, 0..5),
        );
        let wave = run.prop_map(|run| vec![run]);
        prop::collection::vec(prop::collection::vec(wave, 0..4), 1..5)
    }

    proptest! {
        /// Whatever sessions, hosts and runs the refit wrote, sessions with no journal among them, the lineage verifies
        /// to its newest version from any version on it taken as the root, the versions listed in either order.
        #[test]
        fn property_a_lineage_the_refit_wrote_verifies(
            sessions in any_hosted_sessions(),
            rooted in any::<prop::sample::Index>(),
            reversed in any::<bool>(),
        ) {
            let written = written_by(&sessions);
            let mut stored = written.stored.clone();
            if reversed {
                stored.reverse();
            }
            let root = rooted.index(written.stored.len());
            let (followed, _) = walk_from(&written.pin(root), &stored, &written.journaled()).unwrap();
            let newest = written.stored.len() - 1;
            prop_assert_eq!(followed.chosen(), &written.pin(newest));
            prop_assert_eq!(followed.length().get() as usize, written.stored.len() - root);
            prop_assert_eq!(followed.chain(), &walked(vec![], 0));
        }

        /// Altering any one link's bytes, prior or runs refuses that link and no other: every version below it is
        /// followed, the one below it chosen, and the versions above it counted as not reached.
        #[test]
        fn property_an_altered_link_is_refused_there_and_nowhere_else(
            sessions in any_sessions(),
            link in any::<prop::sample::Index>(),
            alteration in prop::sample::select(vec![
                Alteration::Bytes,
                Alteration::PriorDigest,
                Alteration::PriorVersion,
                Alteration::UnknownRun,
                Alteration::DroppedRun,
            ]),
        ) {
            let written = written(&sessions);
            prop_assume!(written.stored.len() > 1);
            let index = 1 + link.index(written.stored.len() - 1);
            let (bytes, refusal) = altered(&written.stored[index].1, index as u32 + 1, alteration);
            let mut stored = written.stored.clone();
            stored[index].1 = bytes;
            let (followed, _) = walk_from(&root().1, &stored, &written.journaled()).unwrap();
            prop_assert_eq!(followed.chosen(), &written.pin(index - 1));
            prop_assert_eq!(followed.length().get() as usize, index);
            let beyond = (written.stored.len() - 1 - index) as u32;
            prop_assert_eq!(followed.chain(), &walked(vec![refusal.clone()], beyond));

            // The next refit folds into the version below the refused link and names it, so the chain from the root
            // stays whole and the versions above the refusal stay unreached.
            let mut journaled = written.journaled();
            let id = run(1_000);
            let mut lines = run_lines(id, &[50_012_000]);
            let lineage = follow(&root().1, &stored, &journaled).unwrap();
            let read = [journal(28, &lines)];
            let reach = lineage.walk(session(28)).reach(&read);
            let next = wrote(refit_on(&lineage, &stored, reach, &read, 28).unwrap());
            prop_assert_eq!(next.key.version().get() as usize, written.stored.len() + 1);
            prop_assert_eq!(next.refitted.prior(), &written.pin(index - 1));
            let fill = CostedFill::new(symbol(), Spread::from_ticks(20_000), per_share(2_000));
            prop_assert_eq!(CostModel::read(&next.bytes).unwrap().0, lineage.model().refit(&[fill]));
            lines.push(line(id, 3, Observation::CostModelRefitted(Box::new(next.refitted.clone()))));
            let (today, read) = journal(28, &lines);
            journaled = journaled.combine(Journaled::of(today, &read));
            stored.push((next.key.clone(), next.bytes.clone()));
            let (refollowed, _) = walk_from(&root().1, &stored, &journaled).unwrap();
            prop_assert_eq!(refollowed.chosen(), &CostPin::of(next.key, &next.bytes));
            prop_assert_eq!(refollowed.length().get() as usize, index + 1);
            prop_assert_eq!(refollowed.chain(), &walked(vec![refusal], beyond));
        }
    }
}
