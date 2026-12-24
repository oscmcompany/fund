//! The journal's records: observations only, one record per state change, each line naming the schema version that
//! wrote it so a reader never infers it.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::common::book::{Book, Cash, Position};
use crate::common::capital::{CapitalFlowsRead, EquityObserved, LedgerFolded, LedgerRefused};
use crate::common::cost::lineage::CostModelFollowed;
use crate::common::cost::refit::{CostModelRefitRefused, CostModelRefitted};
use crate::common::couplings::CouplingsFitted;
use crate::common::drift::{DriftFollowed, DriftRead};
use crate::common::fold::arrival::{ArrivalBounds, ArrivalLag};
use crate::common::guard::{OrderGuarded, TradabilityRead, TradabilityUnread};
use crate::common::heal::{
    Coverage, Leg, Owed, PartitionFailureKind, SessionOutcome, Unrecognized, Window,
};
use crate::common::laboratory::experiment::{DatasetRead, ExperimentRan};
use crate::common::laboratory::verdict::{QuestionDeclared, VerdictReached};
use crate::common::market::Symbol;
use crate::common::market::quote_bars::QuoteFoldCounts;
use crate::common::market::refusal::RowRefusalKind;
use crate::common::market::ticks::RefusedCasts;
use crate::common::market::trade_bars::{BarBuilt, MinuteAbandoned, TradeFoldCounts};
use crate::common::monoid::Tally;
use crate::common::order::{
    FillUncosted, MarkoutRead, OrderAcknowledged, OrderClosed, OrderFilled, OrderFillsUnmatched,
    OrderRefused, OrderSubmitted, OrderUnresolved,
};
use crate::common::parameter::Parameter;
use crate::common::performance::{
    IndexSharpeRead, LiveRecordRead, TradedListingUnread, TradedSessionsCompared,
};
use crate::common::playbook::{PlaybookRead, PlaybookUploaded, VersionUploaded};
use crate::common::reconcile::BookReconciled;
use crate::common::risk::{DecisionSkipped, ReadsTallied, TargetDecided};
use crate::common::standing::{BookFlattened, SessionClosed, SessionHalted};
use crate::common::storage::{Key, TickKind, TickProvider, TicksKey};
use crate::common::time::SessionDate;
use crate::common::viability::{LossAttributed, ViabilityRead, ViabilityTally};

/// A field journaled since a schema change: recorded, or absent from a record written before the change, which is no
/// statement that the value was unmeasurable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SinceSchema<T> {
    Recorded(T),
    #[default]
    Predated,
}

impl<T> SinceSchema<T> {
    /// Whether the record predates the field, so it is written absent.
    pub fn predates(&self) -> bool {
        match self {
            Self::Recorded(_) => false,
            Self::Predated => true,
        }
    }
}

/// Stamped on every record this build writes.
const SCHEMA_VERSION: u64 = 1;

/// One process's run, within which `sequence` orders records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RunId(Uuid);

impl RunId {
    /// The writer draws the id, since randomness is an effect.
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }
}

impl std::fmt::Display for RunId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// A 40-character git sha and whether the tree that built it differed from it, written with a `-dirty` suffix if so.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Commit {
    sha: String,
    tree: Tree,
}

/// Whether the working tree that built a commit matched it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Tree {
    Clean,
    Dirty,
}

/// Why a commit was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CommitRefusal {
    #[error("`{raw}` is not a 40-character git sha")]
    Malformed { raw: String },
}

impl Commit {
    pub fn new(raw: &str) -> Result<Self, CommitRefusal> {
        let (sha, tree) = match raw.strip_suffix(DIRTY_SUFFIX) {
            Some(sha) => (sha, Tree::Dirty),
            None => (raw, Tree::Clean),
        };
        let hexadecimal = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
        if sha.len() == 40 && sha.bytes().all(hexadecimal) {
            Ok(Self {
                sha: sha.to_string(),
                tree,
            })
        } else {
            Err(CommitRefusal::Malformed {
                raw: raw.to_string(),
            })
        }
    }

    pub fn is_dirty(&self) -> bool {
        match self.tree {
            Tree::Clean => false,
            Tree::Dirty => true,
        }
    }
}

const DIRTY_SUFFIX: &str = "-dirty";

impl std::fmt::Display for Commit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let suffix = match self.tree {
            Tree::Clean => "",
            Tree::Dirty => DIRTY_SUFFIX,
        };
        write!(formatter, "{}{suffix}", self.sha)
    }
}

impl std::str::FromStr for Commit {
    type Err = CommitRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::new(raw)
    }
}

impl TryFrom<String> for Commit {
    type Error = CommitRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(&raw)
    }
}

impl From<Commit> for String {
    fn from(commit: Commit) -> Self {
        commit.to_string()
    }
}

/// One line of the journal: an observation and the envelope that orders and attributes it.
///
/// Nothing derivable is stored: the session comes from `timestamp` and the host from the `producer=` partition.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[cfg_attr(test, derive(Deserialize))]
pub struct Record {
    schema_version: u64,
    run_id: RunId,
    /// Counts from 1 within a run, so a gap is a lost record.
    sequence: NonZeroU64,
    timestamp: DateTime<Utc>,
    /// Absent when the build could not ask git.
    commit: Option<Commit>,
    #[serde(flatten)]
    observation: Observation,
}

impl Record {
    pub fn new(
        run_id: RunId,
        sequence: NonZeroU64,
        timestamp: DateTime<Utc>,
        commit: Option<Commit>,
        observation: Observation,
    ) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            run_id,
            sequence,
            timestamp,
            commit,
            observation,
        }
    }

    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn sequence(&self) -> u64 {
        self.sequence.get()
    }

    pub fn timestamp(&self) -> DateTime<Utc> {
        self.timestamp
    }

    pub fn commit(&self) -> Option<&Commit> {
        self.commit.as_ref()
    }

    pub fn observation(&self) -> &Observation {
        &self.observation
    }

    /// The session the record happened in, which files it.
    pub fn session(&self) -> SessionDate {
        SessionDate::at(self.timestamp)
    }

    /// The record as one JSON line, without the newline.
    pub fn encode(&self) -> String {
        serde_json::to_string(self).expect("a record has only string keys, so it serializes")
    }
}

/// What happened, named `<subject>_<past participle>`. Each variant is one whole state change, so a crash can
/// lose a record but never leave half of one.
#[derive(
    Debug, Clone, PartialEq, Serialize, Deserialize, strum::IntoStaticStr, strum::EnumDiscriminants,
)]
#[serde(tag = "event_type", content = "payload", rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
#[strum_discriminants(
    name(ObservationKind),
    derive(strum::IntoStaticStr),
    strum(serialize_all = "snake_case")
)]
pub enum Observation {
    ConfigurationResolved(ConfigurationResolved),
    PartitionWritten(PartitionWritten),
    PartitionFailed(PartitionFailed),
    ConditionsWritten(ConditionsWritten),
    TicksCopied(TicksCopied),
    TicksFound(TicksFound),
    TicksDeleted(TicksDeleted),
    HealFinished(HealFinished),
    ArchiveSurveyed(ArchiveSurveyed),
    ViewsChecked(ViewsChecked),
    DatasetRead(Box<DatasetRead>),
    ExperimentRan(Box<ExperimentRan>),
    QuestionDeclared(Box<QuestionDeclared>),
    VerdictReached(Box<VerdictReached>),
    OrderSubmitted(OrderSubmitted),
    OrderAcknowledged(OrderAcknowledged),
    OrderClosed(OrderClosed),
    OrderFilled(OrderFilled),
    FillUncosted(FillUncosted),
    OrderFillsUnmatched(OrderFillsUnmatched),
    OrderRefused(OrderRefused),
    OrderUnresolved(OrderUnresolved),
    OrderGuarded(OrderGuarded),
    TradabilityRead(TradabilityRead),
    TradabilityUnread(TradabilityUnread),
    BookReconciled(BookReconciled),
    TargetDecided(TargetDecided),
    DecisionSkipped(DecisionSkipped),
    SessionOpened(SessionOpened),
    NamesWatched(NamesWatched),
    StreamSubscribed(Subscription),
    StreamResubscribed(Subscription),
    ArrivalBoundsDerived(ArrivalBounds),
    ArrivalLagRead(ArrivalLag),
    BarBuilt(BarBuilt),
    MinuteAbandoned(MinuteAbandoned),
    PlaybookRead(PlaybookRead),
    PlaybookUploaded(PlaybookUploaded),
    ModelUploaded(VersionUploaded),
    CostModelUploaded(VersionUploaded),
    CostModelRefitted(Box<CostModelRefitted>),
    CostModelRefitRefused(CostModelRefitRefused),
    CostModelFollowed(Box<CostModelFollowed>),
    SessionHalted(SessionHalted),
    BookFlattened(BookFlattened),
    ViabilityRead(Box<ViabilityRead>),
    ReadsTallied(ReadsTallied),
    /// Retired snapshot of open horizon holdings, no longer written now that the book is the single source of truth;
    /// kept read-only so historical journals decode without unread lines.
    HorizonsHeld(Retired),
    /// A run's cumulative tally, journaled on change, so its latest line is the run's whole; a snapshot because the
    /// deduplicated `target_decided` stream cannot replay the decisions that priced it.
    ViabilityTallied(ViabilityTally),
    MarkoutRead(MarkoutRead),
    DriftRead(DriftRead),
    DriftFollowed(Box<DriftFollowed>),
    SessionClosed(SessionClosed),
    EquityObserved(EquityObserved),
    CapitalFlowsRead(CapitalFlowsRead),
    LedgerFolded(Box<LedgerFolded>),
    LedgerRefused(LedgerRefused),
    LiveRecordRead(Box<LiveRecordRead>),
    IndexSharpeRead(Box<IndexSharpeRead>),
    CouplingsFitted(Box<CouplingsFitted>),
    TradedSessionsCompared(TradedSessionsCompared),
    TradedSessionsUnlisted(TradedListingUnread),
    LossAttributed(Box<LossAttributed>),
}

/// Payload of a retired observation variant, accepting any historical JSON object without failing journal readers;
/// unconstructible outside tests, so retired variants remain read-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Retired {
    #[serde(skip)]
    sealed: (),
}

#[cfg(test)]
impl Retired {
    pub(crate) fn decoded() -> Self {
        Self { sealed: () }
    }
}

impl Observation {
    pub fn event_type(&self) -> &'static str {
        self.into()
    }
}

/// Every parameter a binary resolved at startup and where each value came from, written once per run so replay
/// reads the run's own values rather than today's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigurationResolved {
    parameters: BTreeMap<Parameter, ResolvedParameter>,
}

impl ConfigurationResolved {
    pub fn new(parameters: BTreeMap<Parameter, ResolvedParameter>) -> Self {
        Self { parameters }
    }

    pub fn parameters(&self) -> &BTreeMap<Parameter, ResolvedParameter> {
        &self.parameters
    }
}

/// The book a trading session started from, as the broker reported it less every fill it reports since the open, and
/// its worth at the previous session's closes, from which the session's loss is measured.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionOpened {
    session: SessionDate,
    cash: Cash,
    positions: BTreeMap<Symbol, Position>,
    opening: Cash,
}

impl SessionOpened {
    pub fn new(session: SessionDate, book: &Book, opening: Cash) -> Self {
        Self {
            session,
            cash: book.cash(),
            positions: book.positions().clone(),
            opening,
        }
    }
}

/// The names a trading session's fold watched for their quotes and never read, as the daily ranking left them out of
/// the traded names; journaled once as the session opens, an empty set included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamesWatched {
    names: BTreeSet<Symbol>,
}

impl NamesWatched {
    pub fn new(names: BTreeSet<Symbol>) -> Self {
        Self { names }
    }
}

/// An instant the live stream subscribed at: the run's first, journaled as `stream_subscribed`, is where replay keeps
/// pre-open pauses from, and each after a loss is journaled as `stream_resubscribed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subscription {
    at: DateTime<Utc>,
}

impl Subscription {
    pub fn new(at: DateTime<Utc>) -> Self {
        Self { at }
    }

    pub fn at(self) -> DateTime<Utc> {
        self.at
    }
}

/// How long before the open a run journaled before `stream_subscribed` kept pre-open pauses.
pub const PREDATED_PRE_OPEN_HALT_WINDOW: TimeDelta = TimeDelta::minutes(60);

/// Where a replay of one run keeps pre-open pauses from, as that run's live fold did: its `stream_subscribed`
/// instant, or for a run journaled before subscriptions were, `PREDATED_PRE_OPEN_HALT_WINDOW` before `open`.
pub fn pause_window_start<'a>(
    run: impl IntoIterator<Item = &'a Observation>,
    open: DateTime<Utc>,
) -> DateTime<Utc> {
    run.into_iter()
        .find_map(|observation| match observation {
            Observation::StreamSubscribed(subscribed) => Some(subscribed.at()),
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
            | Observation::FillUncosted(_)
            | Observation::OrderFillsUnmatched(_)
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
            | Observation::StreamResubscribed(_)
            | Observation::ArrivalBoundsDerived(_)
            | Observation::ArrivalLagRead(_)
            | Observation::BarBuilt(_)
            | Observation::MinuteAbandoned(_)
            | Observation::PlaybookRead(_)
            | Observation::PlaybookUploaded(_)
            | Observation::ModelUploaded(_)
            | Observation::CostModelUploaded(_)
            | Observation::CostModelRefitted(_)
            | Observation::CostModelRefitRefused(_)
            | Observation::CostModelFollowed(_)
            | Observation::SessionHalted(_)
            | Observation::BookFlattened(_)
            | Observation::ViabilityRead(_)
            | Observation::ReadsTallied(_)
            | Observation::HorizonsHeld(_)
            | Observation::ViabilityTallied(_)
            | Observation::MarkoutRead(_)
            | Observation::DriftRead(_)
            | Observation::DriftFollowed(_)
            | Observation::SessionClosed(_)
            | Observation::EquityObserved(_)
            | Observation::CapitalFlowsRead(_)
            | Observation::LedgerFolded(_)
            | Observation::LedgerRefused(_)
            | Observation::IndexSharpeRead(_)
            | Observation::CouplingsFitted(_)
            | Observation::TradedSessionsCompared(_)
            | Observation::TradedSessionsUnlisted(_)
            | Observation::LossAttributed(_)
            | Observation::LiveRecordRead(_) => None,
        })
        .unwrap_or(open - PREDATED_PRE_OPEN_HALT_WINDOW)
}

/// One leg's session written to the archive and read back as `rows` rows, with every symbol and row that was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionWritten {
    leg: Leg,
    session: SessionDate,
    rows: u64,
    refused: Tally<RowRefusalKind>,
    unanswered: BTreeMap<Symbol, Unanswered>,
    /// What a tick leg's fold did with each row it was offered; empty for a leg that folds nothing.
    folded: BTreeMap<FoldCount, u64>,
    /// Values a tick leg's clean stored absent because they did not cast, by column; left out when none were.
    #[serde(default, skip_serializing_if = "RefusedCasts::is_empty")]
    refused_casts: RefusedCasts,
    /// Every archive object the write deleted before rewriting it, in order; a key may have held nothing, since S3
    /// answers a delete of an absent object as done. Empty on a line journaled before deletes were recorded, which
    /// leaves the key out rather than writing an empty list.
    #[serde(default)]
    deleted: Vec<Key>,
}

impl PartitionWritten {
    pub fn new(
        leg: Leg,
        session: SessionDate,
        rows: u64,
        refused: Tally<RowRefusalKind>,
        unanswered: BTreeMap<Symbol, Unanswered>,
        folded: BTreeMap<FoldCount, u64>,
        deleted: Vec<Key>,
    ) -> Self {
        Self {
            leg,
            session,
            rows,
            refused,
            unanswered,
            folded,
            refused_casts: RefusedCasts::default(),
            deleted,
        }
    }

    /// The same write with the values its clean stored absent, by column.
    pub fn with_refused_casts(self, refused_casts: RefusedCasts) -> Self {
        Self {
            refused_casts,
            ..self
        }
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn refused(&self) -> &Tally<RowRefusalKind> {
        &self.refused
    }

    pub fn unanswered(&self) -> &BTreeMap<Symbol, Unanswered> {
        &self.unanswered
    }
}

/// One count a tick leg's fold keeps, named as the fold's counts name it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum FoldCount {
    Accepted,
    OutOfOrder,
    OneSided,
    Restated,
    Folded,
    OtherSession,
    Withdrawn,
    VolumeIneligible,
    UnsizedPrints,
    Unresolved,
    Late,
    /// Rows cast into the session's ticks file, every row the vendor served.
    Cleaned,
}

/// Every count of a quote fold, with the one-sided quotes and the restatements left out before it.
pub fn quotes_folded(
    counts: QuoteFoldCounts,
    one_sided: u64,
    restated: u64,
) -> BTreeMap<FoldCount, u64> {
    BTreeMap::from([
        (FoldCount::Accepted, counts.accepted()),
        (FoldCount::OutOfOrder, counts.out_of_order()),
        (FoldCount::OneSided, one_sided),
        (FoldCount::Restated, restated),
    ])
}

/// Every count of a trade fold; the unresolved prints are counted whole, their causes left to the log.
pub fn trades_folded(counts: &TradeFoldCounts) -> BTreeMap<FoldCount, u64> {
    BTreeMap::from([
        (FoldCount::Folded, counts.folded()),
        (FoldCount::OtherSession, counts.other_session()),
        (FoldCount::Withdrawn, counts.withdrawn()),
        (FoldCount::VolumeIneligible, counts.volume_ineligible()),
        (FoldCount::UnsizedPrints, counts.unsized_prints()),
        (FoldCount::Unresolved, counts.unresolved().total()),
        (FoldCount::Late, counts.late()),
    ])
}

/// One owed partition of a leg left unwritten, recorded when it failed rather than when the run finished.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionFailed {
    leg: Leg,
    session: SessionDate,
    failure: PartitionFailureKind,
    cause: String,
    /// Every archive object the write deleted before it failed, in order, as `PartitionWritten` records them, and
    /// empty on a line journaled before deletes were recorded.
    #[serde(default)]
    deleted: Vec<Key>,
}

impl PartitionFailed {
    pub fn new(
        leg: Leg,
        session: SessionDate,
        failure: PartitionFailureKind,
        cause: String,
        deleted: Vec<Key>,
    ) -> Self {
        Self {
            leg,
            session,
            failure,
            cause,
            deleted,
        }
    }
}

/// A conditions snapshot fetched and written because none in the archive read, which the trade leg folds under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConditionsWritten {
    as_of: SessionDate,
    conditions: u64,
}

impl ConditionsWritten {
    pub fn new(as_of: SessionDate, conditions: u64) -> Self {
        Self { as_of, conditions }
    }
}

/// One session of a study's cleaned ticks copied from scratch into the archive's ticks family, with the rows written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicksCopied {
    kind: TickKind,
    provider: TickProvider,
    session: SessionDate,
    rows: u64,
}

impl TicksCopied {
    pub fn new(key: TicksKey, rows: u64) -> Self {
        Self {
            kind: key.kind(),
            provider: key.provider(),
            session: key.session(),
            rows,
        }
    }
}

/// One session of the ticks family already present when a copy ran, its footer's row count verified against the
/// scratch file's, so the journal records every session the family holds even when the copy that wrote it went
/// unrecorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicksFound {
    kind: TickKind,
    provider: TickProvider,
    session: SessionDate,
    length: u64,
    rows: u64,
    /// The run that wrote it, absent when its metadata records none.
    run_id: Option<RunId>,
    /// When the bytes it was cleaned from were fetched, absent when its metadata records none.
    fetched_at: Option<DateTime<Utc>>,
}

impl TicksFound {
    pub fn new(
        key: TicksKey,
        length: u64,
        rows: u64,
        run_id: Option<RunId>,
        fetched_at: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            kind: key.kind(),
            provider: key.provider(),
            session: key.session(),
            length,
            rows,
            run_id,
            fetched_at,
        }
    }
}

/// Why a session of the ticks family failed its check against the scratch file it was copied from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "cause", rename_all = "snake_case")]
pub enum Unverified {
    /// The family's footer counts other rows than the scratch file's.
    FooterMismatch { archived: i64, scratch: u64 },
    /// The family's footer could not be read as Parquet.
    UnreadableFooter { reason: String },
}

/// A session of the ticks family the copy is about to delete and copy again, journaled before the delete is sent so
/// the record stands even when the delete fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicksDeleted {
    kind: TickKind,
    provider: TickProvider,
    session: SessionDate,
    #[serde(flatten)]
    cause: Unverified,
}

impl TicksDeleted {
    pub fn new(key: TicksKey, cause: Unverified) -> Self {
        Self {
            kind: key.kind(),
            provider: key.provider(),
            session: key.session(),
            cause,
        }
    }
}

/// Why a symbol asked for returned no rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unanswered {
    /// Left out of the answer without a word, as Alpaca does with a name it does not know.
    Missing,
    /// Named invalid by the vendor and dropped from the request.
    Invalid,
}

/// A run's heal: the window it covered, how each owed session of each leg ended, and every path under a leg's
/// series that was not one of its keys. A session of the window with no outcome was already held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealFinished {
    window: Window,
    outcomes: BTreeMap<Leg, BTreeMap<SessionDate, SessionOutcome>>,
    unrecognized: BTreeMap<Leg, BTreeMap<String, Unrecognized>>,
    /// Why each owed session was owed; empty on a line journaled before causes were recorded.
    #[serde(default)]
    owed: BTreeMap<Leg, BTreeMap<SessionDate, Owed>>,
}

impl HealFinished {
    pub fn new(
        window: Window,
        outcomes: BTreeMap<Leg, BTreeMap<SessionDate, SessionOutcome>>,
        unrecognized: BTreeMap<Leg, BTreeMap<String, Unrecognized>>,
        owed: BTreeMap<Leg, BTreeMap<SessionDate, Owed>>,
    ) -> Self {
        Self {
            window,
            outcomes,
            unrecognized,
            owed,
        }
    }

    pub fn owed(&self) -> &BTreeMap<Leg, BTreeMap<SessionDate, Owed>> {
        &self.owed
    }

    pub fn window(&self) -> &Window {
        &self.window
    }

    pub fn outcomes(&self) -> &BTreeMap<Leg, BTreeMap<SessionDate, SessionOutcome>> {
        &self.outcomes
    }
}

/// Every dated archive series' coverage against the trading calendar, keyed by its prefix, each raw series' sessions
/// its parsed counterpart holds and it lacks, and how many listed paths were not read as keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveSurveyed {
    series: BTreeMap<String, Coverage>,
    raw_uncovered: BTreeMap<String, Vec<SessionDate>>,
    unrecognized: u64,
    /// How many sessions each series sparse by design holds, never measured against the calendar; empty on a line
    /// journaled before such series were set apart.
    #[serde(default)]
    sparse: BTreeMap<String, u64>,
}

impl ArchiveSurveyed {
    pub fn new(
        series: BTreeMap<String, Coverage>,
        raw_uncovered: BTreeMap<String, Vec<SessionDate>>,
        unrecognized: u64,
        sparse: BTreeMap<String, u64>,
    ) -> Self {
        Self {
            series,
            raw_uncovered,
            unrecognized,
            sparse,
        }
    }

    pub fn sparse(&self) -> &BTreeMap<String, u64> {
        &self.sparse
    }

    pub fn series(&self) -> &BTreeMap<String, Coverage> {
        &self.series
    }

    pub fn raw_uncovered(&self) -> &BTreeMap<String, Vec<SessionDate>> {
        &self.raw_uncovered
    }

    pub fn unrecognized(&self) -> u64 {
        self.unrecognized
    }
}

/// How `check-views` ended, read from its exit status: 0, 3 and 1 are its own answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewsCheck {
    /// Every view created and read as this profile expects.
    Expected,
    /// At least one view did not create, or a required one read no rows.
    Unexpected,
    /// No live view could be read, so the check was not made.
    NotMade,
    /// The script ended some other way; `code` is absent when a signal stopped it or it never started.
    Stopped { code: Option<i32> },
}

impl ViewsCheck {
    pub fn from_exit(code: Option<i32>) -> Self {
        match code {
            Some(0) => Self::Expected,
            Some(3) => Self::Unexpected,
            Some(1) => Self::NotMade,
            code => Self::Stopped { code },
        }
    }
}

/// A run's check of the archive's views, with every line the script printed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewsChecked {
    check: ViewsCheck,
    report: Vec<String>,
}

impl ViewsChecked {
    pub fn new(check: ViewsCheck, report: Vec<String>) -> Self {
        Self { check, report }
    }

    pub fn check(&self) -> ViewsCheck {
        self.check
    }
}

/// A parameter's value as text, and whether someone set it or nobody did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedParameter {
    value: String,
    source: ParameterSource,
}

impl ResolvedParameter {
    pub fn new(value: String, source: ParameterSource) -> Self {
        Self { value, source }
    }

    pub fn value(&self) -> &str {
        &self.value
    }

    pub fn source(&self) -> ParameterSource {
        self.source
    }
}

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
pub enum ParameterSource {
    Environment,
    Default,
}

/// One journal line read back; a line is kept, never dropped, so a reader never reports a shorter run than the one
/// that happened.
#[derive(Debug, Clone, PartialEq)]
pub enum ReadLine {
    Read(Box<Line>),
    /// The envelope does not read; `text` is the line as written, kept so it can be preserved or migrated.
    Unreadable {
        line: usize,
        text: String,
        cause: UnreadableCause,
    },
}

/// A line's envelope with its payload held as the JSON it was written as, which the reader never types.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Line {
    schema_version: u64,
    run_id: RunId,
    sequence: NonZeroU64,
    timestamp: DateTime<Utc>,
    #[serde(default)]
    commit: Option<Commit>,
    event_type: String,
    #[serde(default)]
    payload: serde_json::Value,
}

impl Line {
    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    pub fn sequence(&self) -> u64 {
        self.sequence.get()
    }

    pub fn timestamp(&self) -> DateTime<Utc> {
        self.timestamp
    }

    pub fn commit(&self) -> Option<&Commit> {
        self.commit.as_ref()
    }

    pub fn event_type(&self) -> &str {
        &self.event_type
    }

    pub fn payload(&self) -> &serde_json::Value {
        &self.payload
    }

    /// The line's observation typed as this build's, refused when its payload does not read as its event type.
    pub fn typed(&self) -> Result<Observation, serde_json::Error> {
        serde_json::from_value(serde_json::json!({
            "event_type": self.event_type,
            "payload": self.payload,
        }))
    }

    /// The session the line happened in, which files it.
    pub fn session(&self) -> SessionDate {
        SessionDate::at(self.timestamp)
    }

    /// The key the views read a session's newest record by.
    pub fn recency(&self) -> Recency {
        Recency {
            timestamp: self.timestamp,
            sequence: self.sequence(),
            run_id: self.run_id,
        }
    }

    /// The line typed as this build's `Record`, panicking with its event type when it does not type.
    #[cfg(test)]
    pub fn record(&self) -> Record {
        let value = serde_json::json!({
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "sequence": self.sequence,
            "timestamp": self.timestamp,
            "commit": self.commit,
            "event_type": self.event_type,
            "payload": self.payload,
        });
        serde_json::from_value(value)
            .unwrap_or_else(|error| panic!("{} does not type: {error}", self.event_type))
    }
}

impl ReadLine {
    /// The line with its payload typed, or why it did not read; every reader of a session's lines counts what is
    /// unread through this one rule.
    pub fn observation(&self) -> Result<(&Line, Observation), Unread<'_>> {
        match self {
            Self::Read(line) => match line.typed() {
                Ok(observation) => Ok((line, observation)),
                Err(_) => Err(Unread::Untyped { line }),
            },
            Self::Unreadable { cause, .. } => Err(Unread::Torn { cause }),
        }
    }
}

/// Why a journal line did not read: its envelope did not, or its payload did not type as its event.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Unread<'a> {
    Torn { cause: &'a UnreadableCause },
    Untyped { line: &'a Line },
}

impl Unread<'_> {
    /// The event type the line names, `None` when its envelope did not read far enough to name one.
    pub fn event_type(&self) -> Option<&str> {
        match self {
            Self::Torn {
                cause: UnreadableCause::Malformed { event_type, .. },
            } => event_type.as_deref(),
            Self::Torn {
                cause: UnreadableCause::NotJson { .. } | UnreadableCause::NoVersion,
            } => None,
            Self::Untyped { line } => Some(line.event_type()),
        }
    }
}

/// Reads each line of `lines` once, passing every typed observation to `visit` and returning the lines that did not
/// parse or type, in order.
pub fn observations<'a>(
    lines: &'a [ReadLine],
    mut visit: impl FnMut(&'a Line, Observation),
) -> Vec<Unread<'a>> {
    let mut skipped = Vec::new();
    for line in lines {
        match line.observation() {
            Ok((line, observation)) => visit(line, observation),
            Err(unread) => skipped.push(unread),
        }
    }
    skipped
}

/// How new a line is, ordered as the views order a session's records: by timestamp, then sequence, then run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Recency {
    timestamp: DateTime<Utc>,
    sequence: u64,
    run_id: RunId,
}

/// The value offered beside the newest line by `Line::recency`, whatever order lines are offered in, so a session two
/// hosts shipped reads as the views read it; of two lines at one key, the later offered is kept.
#[derive(Debug, Clone, PartialEq)]
pub struct Newest<T> {
    held: Option<(Recency, T)>,
}

impl<T> Default for Newest<T> {
    fn default() -> Self {
        Self { held: None }
    }
}

impl<T> Newest<T> {
    /// Keeps `value` when `line` is at least as new as the line held.
    pub fn offer(&mut self, line: &Line, value: T) {
        let recency = line.recency();
        match &self.held {
            Some((held, _)) if *held > recency => {}
            Some(_) | None => self.held = Some((recency, value)),
        }
    }

    pub fn into_value(self) -> Option<T> {
        self.held.map(|(_, value)| value)
    }
}

/// Why a line's envelope did not read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnreadableCause {
    NotJson {
        reason: String,
    },
    NoVersion,
    Malformed {
        event_type: Option<String>,
        reason: String,
    },
}

/// Reads every line of a journal file in the order it was written. The writer never emits a blank line, so one reads
/// back as unreadable rather than being skipped.
pub fn read(contents: &str) -> Vec<ReadLine> {
    contents
        .lines()
        .enumerate()
        .map(|(index, text)| read_one(index + 1, text))
        .collect()
}

/// Line `line` of a journal file, as `read` would give it.
pub fn read_one(line: usize, text: &str) -> ReadLine {
    match read_line(text) {
        Ok(read) => ReadLine::Read(Box::new(read)),
        Err(cause) => ReadLine::Unreadable {
            line,
            text: text.to_string(),
            cause,
        },
    }
}

fn read_line(line: &str) -> Result<Line, UnreadableCause> {
    let value: serde_json::Value =
        serde_json::from_str(line).map_err(|error| UnreadableCause::NotJson {
            reason: error.to_string(),
        })?;
    value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        .ok_or(UnreadableCause::NoVersion)?;
    let event_type = value
        .get("event_type")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    serde_json::from_value::<Line>(value).map_err(|error| UnreadableCause::Malformed {
        event_type,
        reason: error.to_string(),
    })
}

/// `held` with every line of `adding` it lacks appended, so two writers shipping one session's object both keep
/// their records. A record is the same record by run and sequence; an unreadable line by its text.
pub fn merge(held: Vec<ReadLine>, adding: Vec<ReadLine>) -> Vec<ReadLine> {
    let identity = |line: &ReadLine| match line {
        ReadLine::Read(read) => (Some((read.run_id(), read.sequence())), None),
        ReadLine::Unreadable { text, .. } => (None, Some(text.clone())),
    };
    let mut seen: std::collections::BTreeSet<_> = held.iter().map(identity).collect();
    let mut merged = held;
    merged.extend(
        adding
            .into_iter()
            .filter(|line| seen.insert(identity(line))),
    );
    merged
}

/// The session of each journal key among `paths`, every other path left out.
pub fn listed_sessions(paths: &[String]) -> BTreeSet<SessionDate> {
    paths
        .iter()
        .filter_map(|path| match path.parse::<Key>() {
            Ok(Key::Journal(key)) => Some(key.session()),
            Ok(
                Key::Quotes(_)
                | Key::Trades(_)
                | Key::Reference(_)
                | Key::RawQuotes { .. }
                | Key::RawTrades { .. }
                | Key::RawReference(_)
                | Key::Ticks(_)
                | Key::Logs(_),
            )
            | Err(_) => None,
        })
        .collect()
}

/// A session's journal lines, or that neither this host nor the shipped copies hold any.
/// Always non-empty when present.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionLines(Option<Vec<ReadLine>>);

impl SessionLines {
    /// The shipped copy's lines with each of `local`'s it lacks after them, a record known by its run and sequence;
    /// absent when neither holds a line.
    pub fn of(local: Vec<ReadLine>, shipped: Option<Vec<ReadLine>>) -> Self {
        let lines = match shipped {
            Some(shipped) => merge(shipped, local),
            None => local,
        };
        match lines.is_empty() {
            true => Self(None),
            false => Self(Some(lines)),
        }
    }

    /// True when neither this host nor the shipped copies hold a line for the session.
    pub fn is_absent(&self) -> bool {
        self.0.is_none()
    }

    /// The non-empty lines found, or `None` when absent.
    pub fn into_lines(self) -> Option<Vec<ReadLine>> {
        self.0
    }

    /// The lines found, none when absent.
    pub fn lines(self) -> Vec<ReadLine> {
        self.0.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::record::BarInterval;
    use crate::common::market::trade_bars::{
        HighLow, Incomplete, MinuteLost, OpenClose, TradeBar, TradeSums,
    };
    use crate::common::market::{DollarVolume, Price, Shares, StampedPrice, TradeCount};
    use crate::common::monoid::concatenate;

    const SHA: &str = "0123456789abcdef0123456789abcdef01234567";

    /// A kind is named as its observation's `event_type` is, so a reader matching a raw line by kind reads its name.
    #[test]
    fn test_an_observation_kind_is_named_as_its_event_type() {
        let tallied = Observation::ReadsTallied(ReadsTallied::default());
        assert_eq!(
            <&str>::from(ObservationKind::from(&tallied)),
            tallied.event_type()
        );
        assert_eq!(
            [
                ObservationKind::SessionOpened,
                ObservationKind::TargetDecided
            ]
            .map(<&str>::from),
            ["session_opened", "target_decided"]
        );
    }

    fn record(commit: Option<Commit>) -> Record {
        let parameters = BTreeMap::from([
            (
                Parameter::BudgetMinutes,
                ResolvedParameter::new("240".to_string(), ParameterSource::Default),
            ),
            (
                Parameter::LookbackSessions,
                ResolvedParameter::new("20".to_string(), ParameterSource::Environment),
            ),
        ]);
        Record::new(
            RunId::new(Uuid::from_u128(1)),
            NonZeroU64::MIN,
            "2026-07-31T14:30:00Z".parse().unwrap(),
            commit,
            Observation::ConfigurationResolved(ConfigurationResolved::new(parameters)),
        )
    }

    /// A line for run `run` at `sequence`, or an unreadable line holding `text` when `run` is zero.
    fn line(run: u128, sequence: u64) -> ReadLine {
        match run {
            0 => read_one(1, &format!("torn {sequence}")),
            _ => read_one(
                1,
                &Record::new(
                    RunId::new(Uuid::from_u128(run)),
                    NonZeroU64::new(sequence).unwrap(),
                    "2026-07-31T14:30:00Z".parse().unwrap(),
                    None,
                    Observation::ConfigurationResolved(ConfigurationResolved::new(BTreeMap::new())),
                )
                .encode(),
            ),
        }
    }

    #[test]
    fn test_a_merge_keeps_both_writers_records_once() {
        let held = vec![line(1, 1), line(1, 2), line(0, 7)];
        let adding = vec![line(2, 1), line(1, 2), line(0, 7), line(0, 8)];
        assert_eq!(
            merge(held, adding),
            [line(1, 1), line(1, 2), line(0, 7), line(2, 1), line(0, 8)]
        );
    }

    #[test]
    fn test_listed_sessions_keeps_only_journal_keys() {
        use crate::common::storage::{Host, JournalKey, Provider, TradesKey};
        let day =
            |day| SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, day).unwrap());
        let paths = [
            Key::from(JournalKey::new(Host::Trader, day(6))).path(),
            Key::from(JournalKey::new(Host::Trader, day(8))).path(),
            Key::from(TradesKey::new(
                Provider::Alpaca,
                BarInterval::OneMinute,
                day(7),
            ))
            .path(),
            "records/journal/producer=trader/year=2026/month=10/day=09/data.parquet.metadata"
                .to_string(),
            "not/a/key".to_string(),
        ];
        assert_eq!(listed_sessions(&paths), BTreeSet::from([day(6), day(8)]));
    }

    #[test]
    fn test_session_lines_merges_local_and_shipped_and_marks_neither_absent() {
        let absent = SessionLines::of(Vec::new(), None);
        assert!(absent.is_absent());
        assert_eq!(absent.clone().into_lines(), None);
        assert_eq!(absent.lines(), Vec::new());

        let local = vec![line(1, 1), line(1, 2)];
        let local_only = SessionLines::of(local.clone(), None);
        assert!(!local_only.is_absent());
        assert_eq!(local_only.clone().into_lines(), Some(local.clone()));
        assert_eq!(local_only.lines(), local);

        let shipped = vec![line(1, 1), line(1, 2)];
        let extra = vec![line(1, 2), line(2, 1)];
        assert_eq!(
            SessionLines::of(extra, Some(shipped)).into_lines(),
            Some(vec![line(1, 1), line(1, 2), line(2, 1)])
        );
    }

    #[test]
    fn test_session_lines_marks_empty_shipped_copy_absent() {
        let empty_shipped = SessionLines::of(Vec::new(), Some(Vec::new()));
        assert!(empty_shipped.is_absent());
        assert_eq!(empty_shipped.clone().into_lines(), None);
        assert_eq!(empty_shipped.lines(), Vec::new());

        let shipped = vec![line(1, 1)];
        let shipped_only = SessionLines::of(Vec::new(), Some(shipped.clone()));
        assert!(!shipped_only.is_absent());
        assert_eq!(shipped_only.into_lines(), Some(shipped));
    }

    #[test]
    fn test_observations_visits_typed_records_and_returns_unread_in_order() {
        let run = RunId::new(Uuid::from_u128(1));
        let day = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 6).unwrap());
        let first_record = Record::new(
            run,
            NonZeroU64::new(1).unwrap(),
            "2026-10-06T14:00:00Z".parse().unwrap(),
            None,
            Observation::ConfigurationResolved(ConfigurationResolved::new(BTreeMap::new())),
        )
        .encode();
        let second_record = Record::new(
            run,
            NonZeroU64::new(2).unwrap(),
            "2026-10-06T20:00:00Z".parse().unwrap(),
            None,
            Observation::SessionClosed(SessionClosed::new(
                day,
                crate::common::standing::SessionEnding::ToTheClose,
            )),
        )
        .encode();
        let untyped = serde_json::json!({
            "schema_version": 1,
            "run_id": run,
            "sequence": 3,
            "timestamp": "2026-10-06T14:02:00Z",
            "event_type": "order_filled",
            "payload": {"unexpected": true},
        })
        .to_string();
        let mixed = read(
            &[
                first_record,
                "not json".to_string(),
                r#"{"event_type":"order_filled"}"#.to_string(),
                second_record,
                r#"{"schema_version":1,"event_type":"order_acknowledged"}"#.to_string(),
                untyped,
            ]
            .join("\n"),
        );

        let mut visited = Vec::new();
        let unread = observations(&mixed, |line, observation| {
            visited.push((line.sequence(), observation.event_type()));
        });
        assert_eq!(
            visited,
            [(1, "configuration_resolved"), (2, "session_closed")]
        );
        assert_eq!(unread.len(), 4);
        assert!(matches!(
            unread[0],
            Unread::Torn {
                cause: UnreadableCause::NotJson { .. }
            }
        ));
        assert_eq!(unread[0].event_type(), None);
        assert_eq!(
            unread[1],
            Unread::Torn {
                cause: &UnreadableCause::NoVersion
            }
        );
        assert_eq!(unread[1].event_type(), None);
        assert!(matches!(
            unread[2],
            Unread::Torn {
                cause: UnreadableCause::Malformed {
                    event_type: Some(event),
                    ..
                }
            } if event == "order_acknowledged"
        ));
        assert_eq!(unread[2].event_type(), Some("order_acknowledged"));
        assert!(matches!(
            unread[3],
            Unread::Untyped { line } if line.sequence() == 3 && line.event_type() == "order_filled"
        ));
        assert_eq!(unread[3].event_type(), Some("order_filled"));
    }

    #[test]
    fn test_a_record_encodes_to_its_wire_format() {
        assert_eq!(
            record(Some(Commit::new(SHA).unwrap())).encode(),
            concat!(
                r#"{"schema_version":1,"run_id":"00000000-0000-0000-0000-000000000001","sequence":1,"#,
                r#""timestamp":"2026-07-31T14:30:00Z","commit":"0123456789abcdef0123456789abcdef01234567","#,
                r#""event_type":"configuration_resolved","payload":{"parameters":{"#,
                r#""lookback_sessions":{"value":"20","source":"environment"},"#,
                r#""budget_minutes":{"value":"240","source":"default"}}}}"#,
            )
        );
    }

    #[test]
    fn test_the_heal_records_encode_to_their_wire_format() {
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 9, 29).unwrap());
        let envelope = |observation| {
            Record::new(
                RunId::new(Uuid::from_u128(1)),
                NonZeroU64::MIN,
                "2026-09-30T07:00:00Z".parse().unwrap(),
                None,
                observation,
            )
            .encode()
        };
        let raw_trades = Key::RawTrades {
            provider: crate::common::storage::Provider::Massive,
            session,
        };
        let written = PartitionWritten::new(
            Leg::AlpacaQuotes,
            session,
            1_872_987,
            concatenate(
                [
                    RowRefusalKind::Duplicate,
                    RowRefusalKind::DollarVolume,
                    RowRefusalKind::Duplicate,
                ]
                .map(Tally::of),
            ),
            BTreeMap::from([
                (Symbol::new("ABC").unwrap(), Unanswered::Missing),
                (Symbol::new("BC.PRC").unwrap(), Unanswered::Invalid),
            ]),
            quotes_folded(QuoteFoldCounts::default(), 3, 2),
            vec![raw_trades.clone()],
        )
        .with_refused_casts({
            let mut refused = RefusedCasts::default();
            refused.note("bid_price");
            refused
        });
        let failed = PartitionFailed::new(
            Leg::AlpacaTrades,
            session,
            PartitionFailureKind::NoRows,
            "the vendor answered with no rows".to_string(),
            vec![raw_trades],
        );
        let conditions = ConditionsWritten::new(session, 70);
        let finished = HealFinished::new(
            Window::new(vec![session]).unwrap(),
            BTreeMap::from([(
                Leg::MassiveSplits,
                BTreeMap::from([
                    (
                        session,
                        SessionOutcome::Failed {
                            failure: PartitionFailureKind::Fetch,
                            cause: "refused with 403".to_string(),
                        },
                    ),
                    (session.plus_calendar_days(-1), SessionOutcome::Unreached),
                ]),
            )]),
            BTreeMap::from([(
                Leg::AlpacaQuotes,
                BTreeMap::from([("data/stray.parquet".to_string(), Unrecognized::NotAKey)]),
            )]),
            BTreeMap::from([(
                Leg::MassiveSplits,
                BTreeMap::from([
                    (session.plus_calendar_days(-1), Owed::Absent),
                    (
                        session,
                        Owed::Older {
                            stamped: crate::common::heal::FoldVersion::FIRST,
                        },
                    ),
                ]),
            )]),
        );
        let raw_path =
            "data/equity/stage=raw/trades/provider=massive/year=2026/month=09/day=29/data.csv.gz";
        let prefix = concat!(
            r#"{"schema_version":1,"run_id":"00000000-0000-0000-0000-000000000001","sequence":1,"#,
            r#""timestamp":"2026-09-30T07:00:00Z","commit":null,"#,
        );
        assert_eq!(
            envelope(Observation::PartitionWritten(written)),
            format!(
                "{prefix}{}{raw_path}{}",
                concat!(
                    r#""event_type":"partition_written","payload":{"leg":"alpaca_quotes","#,
                    r#""session":"2026-09-29","rows":1872987,"#,
                    r#""refused":{"dollar_volume":1,"duplicate":2},"#,
                    r#""unanswered":{"ABC":"missing","BC.PRC":"invalid"},"#,
                    r#""folded":{"accepted":0,"out_of_order":0,"one_sided":3,"restated":2},"#,
                    r#""refused_casts":{"bid_price":1},"#,
                    r#""deleted":[""#,
                ),
                r#""]}}"#,
            )
        );
        assert_eq!(
            envelope(Observation::PartitionFailed(failed)),
            format!(
                "{prefix}{}{raw_path}{}",
                concat!(
                    r#""event_type":"partition_failed","payload":{"leg":"alpaca_trades","#,
                    r#""session":"2026-09-29","failure":"no_rows","#,
                    r#""cause":"the vendor answered with no rows","deleted":[""#,
                ),
                r#""]}}"#,
            )
        );
        assert_eq!(
            envelope(Observation::ConditionsWritten(conditions)),
            format!(
                "{prefix}{}",
                concat!(
                    r#""event_type":"conditions_written","#,
                    r#""payload":{"as_of":"2026-09-29","conditions":70}}"#,
                )
            )
        );
        assert_eq!(
            envelope(Observation::HealFinished(finished)),
            format!(
                "{prefix}{}",
                concat!(
                    r#""event_type":"heal_finished","payload":{"window":["2026-09-29"],"#,
                    r#""outcomes":{"massive_splits":{"2026-09-28":{"outcome":"unreached"},"#,
                    r#""2026-09-29":{"outcome":"failed","failure":"fetch","#,
                    r#""cause":"refused with 403"}}},"#,
                    r#""unrecognized":{"alpaca_quotes":{"data/stray.parquet":"not_a_key"}},"#,
                    r#""owed":{"massive_splits":{"2026-09-28":{"cause":"absent"},"#,
                    r#""2026-09-29":{"cause":"older","stamped":1}}}}}"#,
                )
            )
        );
    }

    #[test]
    fn test_a_heal_record_written_before_deletes_were_recorded_still_reads() {
        let written: PartitionWritten = serde_json::from_str(concat!(
            r#"{"leg":"alpaca_quotes","session":"2026-09-29","rows":3,"refused":{},"#,
            r#""unanswered":{},"folded":{}}"#,
        ))
        .unwrap();
        assert_eq!(written.deleted, Vec::<Key>::new());
        let failed: PartitionFailed = serde_json::from_str(concat!(
            r#"{"leg":"alpaca_trades","session":"2026-09-29","failure":"no_rows","#,
            r#""cause":"the vendor answered with no rows"}"#,
        ))
        .unwrap();
        assert_eq!(failed.deleted, Vec::<Key>::new());
    }

    #[test]
    fn test_serde_and_strum_agree_on_every_fold_count() {
        let names: Vec<String> = FoldCount::iter()
            .map(|count| {
                let json = serde_json::to_string(&count).unwrap();
                assert_eq!(json, format!("\"{count}\""));
                assert_eq!(count.to_string().parse::<FoldCount>(), Ok(count));
                assert_eq!(serde_json::from_str::<FoldCount>(&json).unwrap(), count);
                json
            })
            .collect();
        assert_eq!(names.len(), 12);
        assert_eq!(names[11], r#""cleaned""#);
        assert_eq!(
            names[..4],
            [
                r#""accepted""#,
                r#""out_of_order""#,
                r#""one_sided""#,
                r#""restated""#
            ]
        );
    }

    /// Each count reaches the journal under its own name: one print unresolved, two withdrawn and three of another
    /// session, so a swapped field changes the map.
    #[test]
    fn test_a_trade_fold_journals_every_count_under_its_name() {
        use crate::common::market::record::Trade;
        use crate::common::market::trade_bars::{
            ConditionCode, Correction, Print, TradeConditions, TradeFold,
        };
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 2).unwrap());
        let print = |at: &str| {
            Print::Trade(
                Trade::new(
                    Symbol::new("AAPL").unwrap(),
                    at.parse().unwrap(),
                    Price::from_dollars(100.0).unwrap(),
                    Shares::whole(10).unwrap(),
                )
                .unwrap(),
            )
        };
        let mut fold = TradeFold::new(session, TradeConditions::new(BTreeMap::new()));
        fold.push(
            &print("2026-10-02T13:30:00Z"),
            &[ConditionCode::new(99)],
            Correction::Stands,
        );
        for _ in 0..2 {
            fold.push(&print("2026-10-02T13:31:00Z"), &[], Correction::Withdrawn);
        }
        for _ in 0..3 {
            fold.push(&print("2026-10-03T13:30:00Z"), &[], Correction::Stands);
        }
        let (_, counts) = fold.finish();
        let folded: Vec<(&'static str, u64)> = trades_folded(&counts)
            .into_iter()
            .map(|(count, value)| (count.into(), value))
            .collect();
        assert_eq!(
            folded,
            [
                ("folded", 1),
                ("other_session", 3),
                ("withdrawn", 2),
                ("volume_ineligible", 0),
                ("unsized_prints", 0),
                ("unresolved", 1),
                ("late", 0),
            ]
        );
    }

    /// The order records as the trader writes them, pinned so a rename shows up as a changed wire format.
    #[test]
    fn test_the_order_records_encode_to_their_wire_format() {
        use crate::common::book::{Book, Cash, Position, ValuationRefusal};
        use crate::common::guard::{
            Shortability, Tradability, TradabilityRead, TradabilityUnread, guard,
        };
        use crate::common::market::{Price, Shares};
        use crate::common::order::{
            BrokerFailure, ClientOrderId, OrderClosed, OrderEnding, OrderExecution, OrderRefused,
            OrderReport, OrderRequest, OrderState, OrderStatus, OrderUnresolved, UnresolvedCause,
        };
        use crate::common::problem::{Venue, formulate};
        use crate::common::reconcile::{reconcile, rounding_allowance};
        use crate::common::risk::{
            DecideLatency, DecisionTrigger, Limits, NameLosses, TargetDecided,
        };
        use crate::common::solver::Solver;
        use crate::common::strategy::{Target, orders};
        use crate::common::time::calendar::SessionPhase;

        let id = ClientOrderId::new(RunId::new(Uuid::from_u128(2)), 7);
        let target = Target::new(BTreeMap::from([(
            Symbol::new("SPY").unwrap(),
            Shares::whole(5).unwrap(),
        )]));
        let order = orders(&Book::default(), &target).remove(0);
        let closed = OrderState::submitted()
            .observe(
                &order,
                OrderReport::new(
                    OrderStatus::Closed(OrderEnding::Canceled),
                    OrderExecution::new(
                        Shares::whole(3).unwrap(),
                        Price::from_ticks(12_500_000).unwrap(),
                    ),
                    "2026-10-06T14:00:00Z".parse().unwrap(),
                ),
            )
            .unwrap();
        let fraction = Target::new(BTreeMap::from([(
            Symbol::new("VWDRY").unwrap(),
            Shares::from_units(1_500_000),
        )]));
        let wide = crate::common::risk::DollarLimit::new(crate::common::book::Cash::from_units(
            1_000_000_000_000_000_000_000,
        ))
        .unwrap();
        let whole_only = TradabilityRead::new(
            BTreeMap::from([(Symbol::new("VWDRY").unwrap(), Tradability::WholeSharesOnly)]),
            BTreeMap::from([(Symbol::new("VWDRY").unwrap(), Shortability::EasyToBorrow)]),
        )
        .stamped("2026-10-07T14:04:59Z".parse().unwrap());
        let guarded =
            guard(&Book::default(), &fraction, &whole_only, wide, |_| None).held()[0].clone();
        let sliver = Target::new(BTreeMap::from([(
            Symbol::new("DIA").unwrap(),
            Shares::from_units(19),
        )]));
        let fractionable = TradabilityRead::new(
            BTreeMap::from([(Symbol::new("DIA").unwrap(), Tradability::Fractionable)]),
            BTreeMap::new(),
        );
        let rolling = crate::common::playbook::Playbook::parse(
            "roll_off_minutes = 10\n\n[[entries]]\nfrom = \"09:30\"\nuntil = \"12:00\"\nstrategy = { kind = \"flat\" }\nnote = \"n\"\n\n[[entries]]\nfrom = \"12:00\"\nuntil = \"16:00\"\nstrategy = { kind = \"flat\" }\nnote = \"n\"\n\n[cost]\nname = \"spread_deciles\"\nversion = 1\nsha256 = \"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"\n",
        )
        .unwrap()
        .play(
            &std::collections::BTreeSet::new(),
            &BTreeMap::new(),
            None,
        )
        .unwrap()
        .stretch_at(&crate::common::market::state::MarketState::of(
            crate::common::market::state::MarketEvent::Clock(
                "2026-10-07T16:05:00Z".parse().unwrap(),
            ),
        ));
        let below = guard(&Book::default(), &sliver, &fractionable, wide, |_| {
            Price::from_ticks(470_000_000).ok()
        })
        .held()[0]
            .clone();
        let observations = [
            Observation::OrderSubmitted(OrderSubmitted::of(
                &OrderRequest::priced(
                    order,
                    id,
                    crate::common::order::Pricing::Market(
                        crate::common::order::MarketCause::Unquoted,
                    ),
                ),
                crate::common::order::DecisionQuote::Unquoted {
                    cause: crate::common::order::QuoteAbsence::NoneFolded,
                },
                crate::common::order::EntrySpread::Unpriced,
            )),
            Observation::OrderClosed(OrderClosed::of(id, closed).unwrap()),
            Observation::OrderRefused(OrderRefused::new(
                id,
                403,
                "insufficient buying power".to_string(),
            )),
            Observation::OrderUnresolved(OrderUnresolved::new(
                id,
                UnresolvedCause::OpenPastCancel {
                    reads: 20,
                    last: None,
                },
                OrderExecution::new(
                    Shares::from_units(500_000),
                    Price::from_ticks(12_400_000).unwrap(),
                ),
            )),
            Observation::OrderGuarded(guarded),
            Observation::OrderGuarded(below),
            Observation::TradabilityRead(whole_only.clone()),
            Observation::TradabilityUnread(TradabilityUnread::new(BrokerFailure::Exhausted {
                attempts: 3,
                last: "timed out".to_string(),
            })),
            Observation::BookReconciled(reconcile(
                &Book::reported(Cash::from_units(1_000), []),
                &Book::reported(
                    Cash::from_units(-5),
                    [(
                        Symbol::new("SPY").unwrap(),
                        Position::from_units(-2_000_000),
                    )],
                ),
                rounding_allowance(&[]),
            )),
            Observation::TargetDecided(TargetDecided::new(
                "2026-10-07T14:05:00Z".parse().unwrap(),
                DecisionTrigger::Bar,
                DecideLatency::new(1_200, None),
                rolling,
                target.clone(),
                Vec::new(),
                Solver::Clip,
                formulate(
                    &Limits::new(
                        Cash::from_units(1),
                        Cash::from_units(1),
                        Cash::from_units(1),
                        Cash::from_units(1),
                        chrono::TimeDelta::zero(),
                    )
                    .unwrap(),
                    SessionPhase::BeforeOpen {
                        until_open: chrono::TimeDelta::minutes(5),
                    },
                    Cash::from_units(0),
                    &Book::default(),
                    Ok(&NameLosses::default()),
                    |_| None,
                    target.clone(),
                    &Venue::Unrestricted,
                )
                .map(|problem| Solver::Clip.solve(&problem)),
            )),
            Observation::TargetDecided(TargetDecided::new(
                "2026-10-07T14:05:01Z".parse().unwrap(),
                DecisionTrigger::Read {
                    symbol: Symbol::new("SPY").unwrap(),
                    quote: crate::common::fold::event::EventNumber::new(
                        std::num::NonZeroU64::new(12).unwrap(),
                    ),
                    touch: crate::common::order::DecisionQuote::Unquoted {
                        cause: crate::common::order::QuoteAbsence::NoneFolded,
                    },
                },
                DecideLatency::new(2_500, Some(40_000)),
                None,
                target.clone(),
                Vec::new(),
                Solver::Clip,
                Err(ValuationRefusal::Unpriced {
                    symbol: Symbol::new("SPY").unwrap(),
                }),
            )),
            Observation::SessionOpened(SessionOpened::new(
                SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 7).unwrap()),
                &Book::reported(
                    Cash::from_units(-7),
                    [(Symbol::new("SPY").unwrap(), Position::from_units(2_000_000))],
                ),
                Cash::from_units(9),
            )),
            Observation::NamesWatched(NamesWatched::new(BTreeSet::from([
                Symbol::new("AAPL").unwrap(),
                Symbol::new("MSFT").unwrap(),
            ]))),
            Observation::StreamSubscribed(Subscription::new(
                "2026-10-07T13:20:00Z".parse().unwrap(),
            )),
            Observation::StreamResubscribed(Subscription::new(
                "2026-10-07T14:40:00Z".parse().unwrap(),
            )),
            Observation::ArrivalBoundsDerived(ArrivalBounds::cold_start(
                crate::common::fold::timing::ModelReadDelay::Under(
                    crate::common::fold::timing::ReadDelay::from_milliseconds(1_000),
                ),
            )),
            Observation::ArrivalLagRead({
                let mut lag = ArrivalLag::default();
                lag.record(chrono::TimeDelta::milliseconds(40));
                lag
            }),
            Observation::ReadsTallied({
                let mut tallied = crate::common::risk::ReadsTallied::default();
                let symbol = Symbol::new("SPY").unwrap();
                let at = |text: &str| text.parse().unwrap();
                tallied.add_repeated(
                    &symbol,
                    at("2026-10-07T14:04:01Z"),
                    DecideLatency::new(1_200, Some(40_000)),
                );
                tallied.add_repeated(
                    &symbol,
                    at("2026-10-07T14:04:30Z"),
                    DecideLatency::new(900, Some(30_000)),
                );
                tallied.add_stale(
                    &symbol,
                    at("2026-10-07T14:04:02Z"),
                    chrono::TimeDelta::milliseconds(2_500),
                );
                tallied
            }),
            Observation::DecisionSkipped(DecisionSkipped::new(
                "2026-10-07T14:05:00Z".parse().unwrap(),
                crate::common::risk::DecisionSkip::MinuteAbandoned {
                    minute: "2026-10-07T14:03:00Z".parse().unwrap(),
                },
            )),
            Observation::MinuteAbandoned(MinuteAbandoned::new(
                "2026-10-07T14:03:00Z".parse().unwrap(),
                MinuteLost::Discarded {
                    at: "2026-10-07T14:04:31Z".parse().unwrap(),
                },
                Incomplete::from(crate::common::fetch::FetchError::Exhausted {
                    attempts: 3,
                    last: "timed out".to_string(),
                }),
            )),
            Observation::PlaybookRead(crate::common::playbook::PlaybookRead::new(
                "roll_off_minutes = 5\n".to_string(),
            )),
            Observation::PlaybookUploaded(crate::common::playbook::PlaybookUploaded::new(
                "roll_off_minutes = 5\n".to_string(),
                Some(crate::common::storage::EntityTag::new("\"abc\"")),
            )),
            Observation::PlaybookUploaded(crate::common::playbook::PlaybookUploaded::new(
                "roll_off_minutes = 5\n".to_string(),
                None,
            )),
            Observation::ViewsChecked(ViewsChecked::new(
                ViewsCheck::Unexpected,
                vec!["journal: reads no rows".to_string()],
            )),
            Observation::ViewsChecked(ViewsChecked::new(
                ViewsCheck::Stopped { code: None },
                Vec::new(),
            )),
        ];
        let payloads: Vec<String> = observations
            .iter()
            .map(|observation| serde_json::to_string(observation).unwrap())
            .collect();
        let id = r#""client_order_id":"fund:00000000-0000-0000-0000-000000000002:7""#;
        assert_eq!(
            payloads,
            [
                format!(
                    r#"{{"event_type":"order_submitted","payload":{{{id},"symbol":"SPY","side":"buy","shares":5000000,"quote":{{"unquoted":{{"cause":"none_folded"}}}},"pricing":{{"market":"unquoted"}},"entry_spread":"unpriced"}}}}"#
                ),
                format!(
                    r#"{{"event_type":"order_closed","payload":{{{id},"ending":"canceled","executed":{{"shares":3000000,"average_price":12500000}},"closed_at":"2026-10-06T14:00:00Z"}}}}"#
                ),
                format!(
                    r#"{{"event_type":"order_refused","payload":{{{id},"status":403,"body":"insufficient buying power"}}}}"#
                ),
                format!(
                    r#"{{"event_type":"order_unresolved","payload":{{{id},"cause":{{"open_past_cancel":{{"reads":20,"last":null}}}},"executed":{{"shares":500000,"average_price":12400000}}}}}}"#
                ),
                r#"{"event_type":"order_guarded","payload":{"symbol":"VWDRY","side":"buy","shares":1500000,"cause":"fractional"}}"#.to_string(),
                r#"{"event_type":"order_guarded","payload":{"symbol":"DIA","side":"buy","shares":19,"cause":{"below_minimum":{"price":470000000}}}}"#.to_string(),
                r#"{"event_type":"tradability_read","payload":{"readings":{"VWDRY":"whole_shares_only"},"shortability":{"VWDRY":"easy_to_borrow"},"read_at":{"VWDRY":"2026-10-07T14:04:59Z"}}}"#.to_string(),
                r#"{"event_type":"tradability_unread","payload":{"cause":{"exhausted":{"attempts":3,"last":"timed out"}}}}"#.to_string(),
                r#"{"event_type":"book_reconciled","payload":{"expected_cash":"1000","reported_cash":"-5","allowance":"0","gaps":[{"symbol":"SPY","expected":"0","reported":"-2000000"}]}}"#.to_string(),
                r#"{"event_type":"target_decided","payload":{"bar":"2026-10-07T14:05:00Z","trigger":{"kind":"bar"},"latency":{"step_microseconds":1200,"read_lag_microseconds":null},"stretch":{"from":"12:00:00","progress":500000},"wanted":{"SPY":5000000},"solver":"clip","solution":{"target":{},"cuts":[{"outside_trading_window":{"phase":{"before_open":{"until_open":300000000000}}}}],"risk":{"flat":{"outside_trading_window":{"phase":{"before_open":{"until_open":300000000000}}}}},"relaxation":"skipped"}}}"#.to_string(),
                r#"{"event_type":"target_decided","payload":{"bar":"2026-10-07T14:05:01Z","trigger":{"kind":"read","symbol":"SPY","quote":12,"touch":{"unquoted":{"cause":"none_folded"}}},"latency":{"step_microseconds":2500,"read_lag_microseconds":40000},"stretch":null,"wanted":{"SPY":5000000},"solver":"clip","refused":{"unpriced":{"symbol":"SPY"}}}}"#.to_string(),
                r#"{"event_type":"session_opened","payload":{"session":"2026-10-07","cash":"-7","positions":{"SPY":"2000000"},"opening":"9"}}"#.to_string(),
                r#"{"event_type":"names_watched","payload":{"names":["AAPL","MSFT"]}}"#.to_string(),
                r#"{"event_type":"stream_subscribed","payload":{"at":"2026-10-07T13:20:00Z"}}"#.to_string(),
                r#"{"event_type":"stream_resubscribed","payload":{"at":"2026-10-07T14:40:00Z"}}"#.to_string(),
                r#"{"event_type":"arrival_bounds_derived","payload":{"window_microseconds":500000,"stale_after_microseconds":1500000,"source":"cold_start"}}"#.to_string(),
                r#"{"event_type":"arrival_lag_read","payload":{"min_microseconds":40000,"max_microseconds":40000,"buckets":{"50000":1},"late":{}}}"#.to_string(),
                r#"{"event_type":"reads_tallied","payload":{"repeated":{"SPY":{"reads":2,"largest_step_microseconds":1200}},"stale":{"SPY":{"reads":1,"largest_lag_microseconds":2500000}},"between":{"first":"2026-10-07T14:04:01Z","last":"2026-10-07T14:04:30Z"}}}"#.to_string(),
                r#"{"event_type":"decision_skipped","payload":{"bar_end":"2026-10-07T14:05:00Z","cause":{"minute_abandoned":{"minute":"2026-10-07T14:03:00Z"}}}}"#.to_string(),
                r#"{"event_type":"minute_abandoned","payload":{"start":"2026-10-07T14:03:00Z","lost":{"discarded":{"at":"2026-10-07T14:04:31Z"}},"cause":{"read_back":{"exhausted":{"attempts":3,"last":"timed out"}}}}}"#.to_string(),
                r#"{"event_type":"playbook_read","payload":{"contents":"roll_off_minutes = 5\n"}}"#.to_string(),
                r#"{"event_type":"playbook_uploaded","payload":{"contents":"roll_off_minutes = 5\n","replaced":"\"abc\""}}"#.to_string(),
                r#"{"event_type":"playbook_uploaded","payload":{"contents":"roll_off_minutes = 5\n","replaced":null}}"#.to_string(),
                r#"{"event_type":"views_checked","payload":{"check":"unexpected","report":["journal: reads no rows"]}}"#.to_string(),
                r#"{"event_type":"views_checked","payload":{"check":{"stopped":{"code":null}},"report":[]}}"#.to_string(),
            ]
        );
        for (observation, payload) in observations.iter().zip(&payloads) {
            assert_eq!(
                &serde_json::from_str::<Observation>(payload).unwrap(),
                observation
            );
        }
    }

    /// Every cause an unresolved order or an unread tradability journals, pinned so a rename shows up as a changed
    /// wire format.
    #[test]
    fn test_the_order_causes_encode_to_their_wire_format() {
        use crate::common::guard::TradabilityUnread;
        use crate::common::market::{Price, Shares, SymbolRefusal};
        use crate::common::order::{
            BrokerFailure, ClientOrderId, OrderEnding, OrderExecution, OrderRefusal, OrderReport,
            OrderStatus, OrderTrouble, OrderUnresolved, UnresolvedCause,
        };

        let id = ClientOrderId::new(RunId::new(Uuid::from_u128(2)), 7);
        let shares = |count| Shares::whole(count).unwrap();
        let failures = [
            BrokerFailure::NotPaper,
            BrokerFailure::Unanswered {
                cause: "status 503".to_string(),
            },
            BrokerFailure::Refused {
                status: 403,
                body: "forbidden".to_string(),
            },
            BrokerFailure::Exhausted {
                attempts: 3,
                last: "timed out".to_string(),
            },
            BrokerFailure::Unparsed {
                reason: "EOF".to_string(),
            },
            BrokerFailure::Malformed {
                field: "qty".to_string(),
                raw: "1e3".to_string(),
            },
            BrokerFailure::Symbol(SymbolRefusal::Malformed {
                raw: "spy".to_string(),
            }),
            BrokerFailure::UnmappedStatus {
                status: "replaced".to_string(),
            },
        ];
        let refusals = [
            OrderRefusal::ExecutionShrank {
                held: shares(2),
                reported: shares(1),
            },
            OrderRefusal::Overfilled {
                ordered: shares(1),
                reported: shares(2),
            },
            OrderRefusal::FilledShort {
                ordered: shares(2),
                reported: shares(1),
            },
            OrderRefusal::ChangedAfterClosing {
                ending: OrderEnding::Canceled,
                executed: None,
                report: OrderReport::new(
                    OrderStatus::Closed(OrderEnding::Filled),
                    OrderExecution::new(shares(1), Price::from_ticks(1_000_000).unwrap()),
                    "2026-10-06T14:00:00Z".parse().unwrap(),
                ),
            },
        ];
        let causes =
            [
                UnresolvedCause::SubmittedThenUnreadable {
                    failure: BrokerFailure::NotPaper,
                },
                UnresolvedCause::OpenPastCancel {
                    reads: 20,
                    last: Some(OrderTrouble::CancelFailed(BrokerFailure::NotPaper)),
                },
                UnresolvedCause::OpenPastCancel {
                    reads: 20,
                    last: Some(OrderTrouble::Unreadable(BrokerFailure::NotPaper)),
                },
            ]
            .into_iter()
            .chain(refusals.into_iter().map(|refusal| {
                UnresolvedCause::OpenPastCancel {
                    reads: 20,
                    last: Some(OrderTrouble::ReportRefused(refusal)),
                }
            }));
        let observations: Vec<Observation> =
            failures
                .into_iter()
                .map(|failure| Observation::TradabilityUnread(TradabilityUnread::new(failure)))
                .chain(causes.map(|cause| {
                    Observation::OrderUnresolved(OrderUnresolved::new(id, cause, None))
                }))
                .collect();
        let payloads: Vec<String> = observations
            .iter()
            .map(|observation| serde_json::to_string(observation).unwrap())
            .collect();
        let unread = |cause: &str| {
            format!(r#"{{"event_type":"tradability_unread","payload":{{"cause":{cause}}}}}"#)
        };
        let unresolved = |cause: &str| {
            format!(
                r#"{{"event_type":"order_unresolved","payload":{{"client_order_id":"fund:00000000-0000-0000-0000-000000000002:7","cause":{cause},"executed":null}}}}"#
            )
        };
        let past_cancel = |last: &str| {
            unresolved(&format!(
                r#"{{"open_past_cancel":{{"reads":20,"last":{last}}}}}"#
            ))
        };
        assert_eq!(
            payloads,
            [
                unread(r#""not_paper""#),
                unread(r#"{"unanswered":{"cause":"status 503"}}"#),
                unread(r#"{"refused":{"status":403,"body":"forbidden"}}"#),
                unread(r#"{"exhausted":{"attempts":3,"last":"timed out"}}"#),
                unread(r#"{"unparsed":{"reason":"EOF"}}"#),
                unread(r#"{"malformed":{"field":"qty","raw":"1e3"}}"#),
                unread(r#"{"symbol":{"malformed":{"raw":"spy"}}}"#),
                unread(r#"{"unmapped_status":{"status":"replaced"}}"#),
                unresolved(r#"{"submitted_then_unreadable":{"failure":"not_paper"}}"#),
                past_cancel(r#"{"cancel_failed":"not_paper"}"#),
                past_cancel(r#"{"unreadable":"not_paper"}"#),
                past_cancel(
                    r#"{"report_refused":{"execution_shrank":{"held":2000000,"reported":1000000}}}"#
                ),
                past_cancel(
                    r#"{"report_refused":{"overfilled":{"ordered":1000000,"reported":2000000}}}"#
                ),
                past_cancel(
                    r#"{"report_refused":{"filled_short":{"ordered":2000000,"reported":1000000}}}"#
                ),
                past_cancel(concat!(
                    r#"{"report_refused":{"changed_after_closing":{"ending":"canceled","executed":null,"#,
                    r#""report":{"status":{"closed":"filled"},"executed":{"shares":1000000,"average_price":1000000},"#,
                    r#""at":"2026-10-06T14:00:00Z"}}}}"#
                )),
            ]
        );
        for (observation, payload) in observations.iter().zip(&payloads) {
            assert_eq!(
                &serde_json::from_str::<Observation>(payload).unwrap(),
                observation
            );
        }
    }

    /// Every record of a session's standing, each cause and ending among them, pinned so a rename shows up as a changed
    /// wire format.
    #[test]
    fn test_the_standing_records_encode_to_their_wire_format() {
        use crate::common::order::{BrokerFailure, ClientOrderId};
        use crate::common::standing::{HaltCause, SessionClosed, SessionEnding, SessionHalted};

        let causes = [
            HaltCause::JournalRefused {
                error: "disk full".to_string(),
            },
            HaltCause::ReconcileUnread(BrokerFailure::NotPaper),
            HaltCause::Diverged,
            HaltCause::Unresolved {
                client_order_id: ClientOrderId::new(RunId::new(Uuid::from_u128(2)), 7),
            },
        ];
        let endings = [
            SessionEnding::NoSession,
            SessionEnding::ToTheClose,
            SessionEnding::HeldAtTheClose { positions: 2 },
            SessionEnding::Halted,
            SessionEnding::StoppedBeforeTheOpen,
            SessionEnding::StoppedTrading,
        ];
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 7).unwrap());
        let observations: Vec<Observation> = causes
            .into_iter()
            .map(|cause| Observation::SessionHalted(SessionHalted::new(cause)))
            .chain(
                endings
                    .into_iter()
                    .map(|ending| Observation::SessionClosed(SessionClosed::new(session, ending))),
            )
            .collect();
        let payloads: Vec<String> = observations
            .iter()
            .map(|observation| serde_json::to_string(observation).unwrap())
            .collect();
        let halted = |cause: &str| {
            format!(r#"{{"event_type":"session_halted","payload":{{"cause":{cause}}}}}"#)
        };
        let closed = |ending: &str| {
            format!(
                r#"{{"event_type":"session_closed","payload":{{"session":"2026-10-07","ending":{ending}}}}}"#
            )
        };
        assert_eq!(
            payloads,
            [
                halted(r#"{"journal_refused":{"error":"disk full"}}"#),
                halted(r#"{"reconcile_unread":"not_paper"}"#),
                halted(r#""diverged""#),
                halted(
                    r#"{"unresolved":{"client_order_id":"fund:00000000-0000-0000-0000-000000000002:7"}}"#
                ),
                closed(r#""no_session""#),
                closed(r#""to_the_close""#),
                closed(r#"{"held_at_the_close":{"positions":2}}"#),
                closed(r#""halted""#),
                closed(r#""stopped_before_the_open""#),
                closed(r#""stopped_trading""#),
            ]
        );
        for (observation, payload) in observations.iter().zip(&payloads) {
            assert_eq!(
                &serde_json::from_str::<Observation>(payload).unwrap(),
                observation
            );
        }
    }

    /// Each way a book can be left by closing every position, pinned to its wire format and read back.
    #[test]
    fn test_a_flattened_book_encodes_to_its_wire_format() {
        use crate::common::order::BrokerFailure;
        use crate::common::standing::{BookFlattened, FlatReading, FlattenCause};
        use std::num::NonZeroU32;

        let one = NonZeroU32::MIN;

        let lines = [
            (
                BookFlattened::new(FlattenCause::Halted, one, FlatReading::Flat),
                r#"{"cause":"halted","closes":1,"reading":"flat"}"#,
            ),
            (
                BookFlattened::new(
                    FlattenCause::ClosingBackstop,
                    NonZeroU32::new(3).unwrap(),
                    FlatReading::Held { positions: 2 },
                ),
                r#"{"cause":"closing_backstop","closes":3,"reading":{"held":{"positions":2}}}"#,
            ),
            (
                BookFlattened::new(
                    FlattenCause::Halted,
                    one,
                    FlatReading::Unread(BrokerFailure::NotPaper),
                ),
                r#"{"cause":"halted","closes":1,"reading":{"unread":"not_paper"}}"#,
            ),
        ];
        for (flattened, payload) in lines {
            let line = format!(r#"{{"event_type":"book_flattened","payload":{payload}}}"#);
            let observation = Observation::BookFlattened(flattened);
            assert_eq!(serde_json::to_string(&observation).unwrap(), line);
            assert_eq!(
                serde_json::from_str::<Observation>(&line).unwrap(),
                observation
            );
        }
    }

    /// A copied session is journaled by its key's parts in the casing its path spells them, with the rows written.
    #[test]
    fn test_a_copied_session_encodes_to_its_wire_format() {
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 1, 5).unwrap());
        let copied = Observation::TicksCopied(TicksCopied::new(
            TicksKey::new(TickKind::Quotes, TickProvider::Massive, session),
            42,
        ));
        let line = r#"{"event_type":"ticks_copied","payload":{"kind":"quotes","provider":"massive","session":"2026-01-05","rows":42}}"#;
        assert_eq!(serde_json::to_string(&copied).unwrap(), line);
        assert_eq!(serde_json::from_str::<Observation>(line).unwrap(), copied);
    }

    /// A session found present is journaled from its metadata, an absent run or fetch time kept absent.
    #[test]
    fn test_a_found_session_encodes_to_its_wire_format() {
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 1, 5).unwrap());
        let found = Observation::TicksFound(TicksFound::new(
            TicksKey::new(TickKind::Trades, TickProvider::Alpaca, session),
            4_096,
            12,
            Some(RunId::new(uuid::Uuid::from_u128(7))),
            None,
        ));
        let line = r#"{"event_type":"ticks_found","payload":{"kind":"trades","provider":"alpaca","session":"2026-01-05","length":4096,"rows":12,"run_id":"00000000-0000-0000-0000-000000000007","fetched_at":null}}"#;
        assert_eq!(serde_json::to_string(&found).unwrap(), line);
        assert_eq!(serde_json::from_str::<Observation>(line).unwrap(), found);
    }

    /// A deletion is journaled with its key and its typed cause, both counts or the footer's reason.
    #[test]
    fn test_a_deletion_encodes_to_its_wire_format() {
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 1, 5).unwrap());
        let key = TicksKey::new(TickKind::Quotes, TickProvider::Massive, session);
        for (cause, payload) in [
            (
                Unverified::FooterMismatch {
                    archived: 11,
                    scratch: 12,
                },
                r#""cause":"footer_mismatch","archived":11,"scratch":12"#,
            ),
            (
                Unverified::UnreadableFooter {
                    reason: "does not end as Parquet".to_string(),
                },
                r#""cause":"unreadable_footer","reason":"does not end as Parquet""#,
            ),
        ] {
            let deleted = Observation::TicksDeleted(TicksDeleted::new(key, cause));
            let line = format!(
                r#"{{"event_type":"ticks_deleted","payload":{{"kind":"quotes","provider":"massive","session":"2026-01-05",{payload}}}}}"#
            );
            assert_eq!(serde_json::to_string(&deleted).unwrap(), line);
            assert_eq!(serde_json::from_str::<Observation>(&line).unwrap(), deleted);
        }
    }

    /// The tick enums' serde names are the strum names their paths spell.
    #[test]
    fn test_serde_and_strum_agree_on_every_tick_kind_and_provider() {
        for kind in TickKind::iter() {
            assert_eq!(serde_json::to_string(&kind).unwrap(), format!("\"{kind}\""));
        }
        for provider in TickProvider::iter() {
            assert_eq!(
                serde_json::to_string(&provider).unwrap(),
                format!("\"{provider}\"")
            );
        }
    }

    /// The survey's wire format reads back to itself: one series with one gap and nothing off the calendar, one raw
    /// series missing a session its parsed counterpart holds, and one sparse series; a line journaled before sparse
    /// series were set apart still reads, with none.
    #[test]
    fn test_an_archive_survey_encodes_to_its_wire_format() {
        let before = r#"{"event_type":"archive_surveyed","payload":{"series":{"data/equity/stage=parsed/bars/provider=alpaca/origin=vendor/interval=one_minute/":{"first":"2026-09-28","last":"2026-10-09","held":9,"gaps":["2026-10-01"],"off_calendar":[]}},"raw_uncovered":{"data/equity/stage=raw/trades/provider=alpaca/":["2026-09-24"]},"unrecognized":2"#;
        let line = format!(
            r#"{before},"sparse":{{"data/equity/stage=parsed/ticks/kind=quotes/provider=massive/":3}}}}}}"#
        );
        let observation: Observation = serde_json::from_str(&line).unwrap();
        assert_eq!(observation.event_type(), "archive_surveyed");
        assert_eq!(serde_json::to_string(&observation).unwrap(), line);
        let earlier: Observation = serde_json::from_str(&format!("{before}}}}}")).unwrap();
        assert_eq!(
            serde_json::to_string(&earlier).unwrap(),
            format!(r#"{before},"sparse":{{}}}}}}"#)
        );
    }

    #[test]
    fn test_a_views_check_reads_the_scripts_exit_status() {
        let checks: Vec<ViewsCheck> = [Some(0), Some(3), Some(1), Some(2), None]
            .into_iter()
            .map(ViewsCheck::from_exit)
            .collect();
        assert_eq!(
            checks,
            [
                ViewsCheck::Expected,
                ViewsCheck::Unexpected,
                ViewsCheck::NotMade,
                ViewsCheck::Stopped { code: Some(2) },
                ViewsCheck::Stopped { code: None },
            ]
        );
    }

    #[test]
    fn test_the_event_type_agrees_with_the_serialized_tag() {
        let record = record(None);
        let value: serde_json::Value = serde_json::from_str(&record.encode()).unwrap();
        assert_eq!(value["event_type"], "configuration_resolved");
        assert_eq!(record.observation().event_type(), "configuration_resolved");
    }

    #[test]
    fn test_parameter_source_names_agree_between_strum_and_serde() {
        let names: Vec<&str> = ParameterSource::iter().map(Into::into).collect();
        assert_eq!(names, ["environment", "default"]);
        for source in ParameterSource::iter() {
            assert_eq!(
                serde_json::to_string(&source).unwrap(),
                format!("\"{source}\"")
            );
            assert_eq!(source.to_string().parse(), Ok(source));
        }
    }

    #[test]
    fn test_a_commit_is_a_sha_or_a_dirty_sha() {
        assert!(!Commit::new(SHA).unwrap().is_dirty());
        assert!(Commit::new(&format!("{SHA}-dirty")).unwrap().is_dirty());
        for raw in [
            "",
            "unknown",
            &SHA[..39],
            &SHA.to_uppercase(),
            &format!("{SHA}-clean"),
        ] {
            assert_eq!(
                Commit::new(raw),
                Err(CommitRefusal::Malformed {
                    raw: raw.to_string()
                }),
                "{raw}"
            );
        }
    }

    #[test]
    fn test_a_commit_writes_back_the_text_it_was_read_from() {
        let clean = Commit::new("0123456789abcdef0123456789abcdef01234567").unwrap();
        let dirty = Commit::new("0123456789abcdef0123456789abcdef01234567-dirty").unwrap();
        assert_eq!(
            serde_json::to_string(&clean).unwrap(),
            r#""0123456789abcdef0123456789abcdef01234567""#
        );
        assert_eq!(
            serde_json::to_string(&dirty).unwrap(),
            r#""0123456789abcdef0123456789abcdef01234567-dirty""#
        );
        assert_eq!(
            String::from(dirty),
            "0123456789abcdef0123456789abcdef01234567-dirty"
        );
    }

    proptest! {
        #[test]
        fn test_a_commit_round_trips_through_its_text(
            sha in "[0-9a-f]{40}",
            dirty in any::<bool>(),
        ) {
            let raw = if dirty { format!("{sha}-dirty") } else { sha };
            let commit = Commit::new(&raw).unwrap();
            prop_assert_eq!(commit.is_dirty(), dirty);
            prop_assert_eq!(commit.to_string(), raw.clone());
            let serialized = serde_json::to_string(&commit).unwrap();
            prop_assert_eq!(&serialized, &format!("\"{raw}\""));
            prop_assert_eq!(serde_json::from_str::<Commit>(&serialized).unwrap(), commit);
        }
    }

    #[test]
    fn test_a_record_is_filed_under_its_eastern_session() {
        let late = Record::new(
            RunId::new(Uuid::from_u128(1)),
            NonZeroU64::new(2).unwrap(),
            // 23:00 Eastern on July 31.
            "2026-08-01T03:00:00Z".parse().unwrap(),
            None,
            record(None).observation().clone(),
        );
        assert_eq!(late.session().to_string(), "2026-07-31");
    }

    #[test]
    fn test_every_line_reads_back_or_says_why_not() {
        let good = record(None).encode();
        let unreadable = [
            "",
            "not json",
            r#"{"sequence":1}"#,
            r#"{"schema_version":2,"event_type":"configuration_resolved"}"#,
        ];
        let contents = [&[good.as_str()][..], &unreadable].concat().join("\n");
        let lines = read(&contents);
        assert_eq!(lines.len(), 5);
        let ReadLine::Read(first) = &lines[0] else {
            panic!("not read: {:?}", lines[0]);
        };
        assert_eq!(first.record(), record(None));
        // Parser messages are serde's, so the reasons are blanked before comparing.
        let found: Vec<(usize, String, UnreadableCause)> = lines[1..]
            .iter()
            .map(|line| match line {
                ReadLine::Unreadable { line, text, cause } => {
                    let cause = match cause.clone() {
                        UnreadableCause::NotJson { .. } => UnreadableCause::NotJson {
                            reason: String::new(),
                        },
                        UnreadableCause::Malformed { event_type, .. } => {
                            UnreadableCause::Malformed {
                                event_type,
                                reason: String::new(),
                            }
                        }
                        UnreadableCause::NoVersion => UnreadableCause::NoVersion,
                    };
                    (*line, text.clone(), cause)
                }
                ReadLine::Read(read) => panic!("read {read:?}"),
            })
            .collect();
        let not_json = UnreadableCause::NotJson {
            reason: String::new(),
        };
        // A line of another version with no run, sequence or timestamp has no envelope to keep.
        let causes = [
            not_json.clone(),
            not_json,
            UnreadableCause::NoVersion,
            UnreadableCause::Malformed {
                event_type: Some("configuration_resolved".to_string()),
                reason: String::new(),
            },
        ];
        let expected: Vec<(usize, String, UnreadableCause)> = unreadable
            .iter()
            .zip(causes)
            .enumerate()
            .map(|(index, (text, cause))| (index + 2, text.to_string(), cause))
            .collect();
        assert_eq!(found, expected);
    }

    /// The reader types only the envelope, so a retired event, a payload that no longer types, a payload with a field
    /// no build writes and a line from a later schema version all read with the envelope and payload as written.
    #[test]
    fn test_a_line_reads_whatever_its_payload_or_version() {
        let good = record(None).encode();
        let retired = good.replace("configuration_resolved", "configuration_guessed");
        let mut changed: serde_json::Value = serde_json::from_str(&good).unwrap();
        changed["payload"] = serde_json::json!({"parameters": "no longer a map"});
        let changed = changed.to_string();
        let later = good.replace(r#""schema_version":1"#, r#""schema_version":2"#);
        let mut extended: serde_json::Value = serde_json::from_str(&good).unwrap();
        extended["payload"]["kept"] = serde_json::json!(true);
        let extended = extended.to_string();
        for (text, event_type, version) in [
            (retired.as_str(), "configuration_guessed", 1),
            (changed.as_str(), "configuration_resolved", 1),
            (extended.as_str(), "configuration_resolved", 1),
            (later.as_str(), "configuration_resolved", 2),
        ] {
            let lines = read(text);
            let [ReadLine::Read(read)] = lines.as_slice() else {
                panic!("not read: {text}");
            };
            let written: serde_json::Value = serde_json::from_str(text).unwrap();
            assert_eq!(read.event_type(), event_type);
            assert_eq!(read.schema_version(), version);
            assert_eq!(read.run_id(), RunId::new(Uuid::from_u128(1)));
            assert_eq!(read.sequence(), 1);
            assert_eq!(read.timestamp(), record(None).timestamp());
            assert_eq!(read.commit(), None);
            assert_eq!(read.payload(), &written["payload"]);
        }
    }

    /// A line whose payload does not type is the same line by run and sequence, so merging it twice keeps one.
    #[test]
    fn test_a_retired_line_merges_once() {
        let retired = record(None)
            .encode()
            .replace("configuration_resolved", "configuration_guessed");
        let merged = merge(read(&retired), read(&retired));
        assert_eq!(merged.len(), 1, "{merged:?}");
        let next = retired.replace(r#""sequence":1"#, r#""sequence":2"#);
        let merged = merge(read(&retired), read(&next));
        assert_eq!(merged.len(), 2, "{merged:?}");
    }

    #[test]
    fn test_a_zero_sequence_is_refused_on_read() {
        let contents = record(None)
            .encode()
            .replace(r#""sequence":1"#, r#""sequence":0"#);
        assert!(matches!(
            read(&contents).as_slice(),
            [ReadLine::Unreadable {
                line: 1,
                cause: UnreadableCause::Malformed { .. },
                ..
            }]
        ));
    }

    #[test]
    fn test_a_malformed_commit_is_refused_on_read() {
        let contents = record(None)
            .encode()
            .replace(r#""commit":null"#, r#""commit":"unknown""#);
        assert!(matches!(
            read(&contents).as_slice(),
            [ReadLine::Unreadable {
                line: 1,
                cause: UnreadableCause::Malformed { .. },
                ..
            }]
        ));
    }

    fn any_session() -> impl Strategy<Value = SessionDate> {
        (0_i64..40_000).prop_map(|days| {
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(1990, 1, 1).unwrap())
                .plus_calendar_days(days)
        })
    }

    /// A one-minute bar with each price pair present or absent, the open at or before the close.
    fn any_bar_built() -> impl Strategy<Value = BarBuilt> {
        (
            0_i64..1_440,
            (any::<u64>(), any::<u64>(), any::<u128>()),
            prop::option::of((
                0_i64..60_000_000_000,
                0_i64..60_000_000_000,
                1_i64..2_000_000,
                1_i64..2_000_000,
            )),
            prop::option::of((1_i64..2_000_000, 1_i64..2_000_000)),
        )
            .prop_map(|(minute, (count, volume, dollars), open_close, high_low)| {
                let start = DateTime::from_timestamp(1_791_000_000 + minute * 60, 0).unwrap();
                let price = |ticks| Price::from_ticks(ticks).unwrap();
                let open_close = open_close.map(|(first, second, open, close)| {
                    let at = |nanoseconds| start + chrono::TimeDelta::nanoseconds(nanoseconds);
                    let (open, close) = (
                        StampedPrice::new(at(first), price(open)),
                        StampedPrice::new(at(second), price(close)),
                    );
                    OpenClose::new(open.min(close), open.max(close)).unwrap()
                });
                let high_low = high_low.map(|(first, second)| {
                    HighLow::new(price(first.max(second)), price(first.min(second))).unwrap()
                });
                let totals = TradeTotals::new(
                    TradeCount::new(count),
                    Shares::from_units(volume),
                    DollarVolume::from_units(dollars),
                );
                BarBuilt::of(
                    &TradeBar::new(
                        Symbol::new("AAPL").unwrap(),
                        BarInterval::OneMinute,
                        start,
                        TradeSums::new(totals, open_close, high_low),
                    )
                    .unwrap(),
                )
            })
    }

    fn any_observation() -> impl Strategy<Value = Observation> {
        let parameter = prop::sample::select(Parameter::iter().collect::<Vec<_>>());
        let source = prop::sample::select(ParameterSource::iter().collect::<Vec<_>>());
        let leg = prop::sample::select(Leg::iter().collect::<Vec<_>>());
        let symbol = "[A-Z]{1,5}(\\.[A-Z]{1,3})?".prop_map(|raw| Symbol::new(&raw).unwrap());
        let unanswered = prop::sample::select(vec![Unanswered::Missing, Unanswered::Invalid]);
        let refusal = prop::sample::select(RowRefusalKind::iter().collect::<Vec<_>>());
        let fold_count = prop::sample::select(FoldCount::iter().collect::<Vec<_>>());
        let stray = prop::sample::select(Unrecognized::iter().collect::<Vec<_>>());
        let outcome = prop_oneof![
            Just(SessionOutcome::Written),
            Just(SessionOutcome::Unreached),
            (
                prop::sample::select(PartitionFailureKind::iter().collect::<Vec<_>>()),
                ".{0,20}"
            )
                .prop_map(|(failure, cause)| SessionOutcome::Failed { failure, cause }),
        ];
        prop_oneof![
            prop::collection::btree_map(parameter, (".{0,20}", source), 0..6).prop_map(
                |parameters| {
                    Observation::ConfigurationResolved(ConfigurationResolved::new(
                        parameters
                            .into_iter()
                            .map(|(name, (value, source))| {
                                (name, ResolvedParameter::new(value, source))
                            })
                            .collect(),
                    ))
                }
            ),
            (
                leg.clone(),
                any_session(),
                any::<u64>(),
                prop::collection::vec(refusal, 0..6),
                prop::collection::btree_map(symbol, unanswered, 0..6),
                prop::collection::btree_map(fold_count, any::<u64>(), 0..4),
                prop::collection::vec(
                    prop::sample::select(vec!["price", "size", "timestamp"]),
                    0..4
                ),
                prop::collection::vec(crate::common::storage::tests::any_key(), 0..3),
            )
                .prop_map(
                    |(leg, session, rows, refused, unanswered, folded, uncast, deleted)| {
                        let mut refused_casts = RefusedCasts::default();
                        uncast
                            .into_iter()
                            .for_each(|column| refused_casts.note(column));
                        Observation::PartitionWritten(
                            PartitionWritten::new(
                                leg,
                                session,
                                rows,
                                concatenate(refused.into_iter().map(Tally::of)),
                                unanswered,
                                folded,
                                deleted,
                            )
                            .with_refused_casts(refused_casts),
                        )
                    },
                ),
            (
                leg.clone(),
                any_session(),
                prop::sample::select(PartitionFailureKind::iter().collect::<Vec<_>>()),
                ".{0,20}",
                prop::collection::vec(crate::common::storage::tests::any_key(), 0..3),
            )
                .prop_map(|(leg, session, failure, cause, deleted)| {
                    Observation::PartitionFailed(PartitionFailed::new(
                        leg, session, failure, cause, deleted,
                    ))
                }),
            (any_session(), any::<u64>()).prop_map(|(as_of, conditions)| {
                Observation::ConditionsWritten(ConditionsWritten::new(as_of, conditions))
            }),
            (
                prop::sample::select(TickKind::iter().collect::<Vec<_>>()),
                prop::sample::select(TickProvider::iter().collect::<Vec<_>>()),
                any_session(),
                any::<u64>()
            )
                .prop_map(|(kind, provider, session, rows)| {
                    Observation::TicksCopied(TicksCopied::new(
                        TicksKey::new(kind, provider, session),
                        rows,
                    ))
                }),
            (
                prop::sample::select(TickKind::iter().collect::<Vec<_>>()),
                any_session(),
                any::<u64>(),
                any::<u64>(),
                prop::option::of(any::<u128>()),
                prop::option::of(0_i64..4_000_000_000),
            )
                .prop_map(|(kind, session, length, rows, run, seconds)| {
                    Observation::TicksFound(TicksFound::new(
                        TicksKey::new(kind, TickProvider::Massive, session),
                        length,
                        rows,
                        run.map(|run| RunId::new(uuid::Uuid::from_u128(run))),
                        seconds.map(|seconds| DateTime::from_timestamp(seconds, 0).unwrap()),
                    ))
                }),
            (
                prop::sample::select(TickKind::iter().collect::<Vec<_>>()),
                prop::sample::select(TickProvider::iter().collect::<Vec<_>>()),
                any_session(),
                any::<i64>(),
                any::<u64>(),
                ".{0,12}",
                any::<bool>(),
            )
                .prop_map(
                    |(kind, provider, session, archived, scratch, reason, mismatched)| {
                        let cause = match mismatched {
                            true => Unverified::FooterMismatch { archived, scratch },
                            false => Unverified::UnreadableFooter { reason },
                        };
                        Observation::TicksDeleted(TicksDeleted::new(
                            TicksKey::new(kind, provider, session),
                            cause,
                        ))
                    }
                ),
            (
                prop::collection::btree_set(any_session(), 1..6),
                prop::collection::btree_map(
                    leg.clone(),
                    prop::collection::btree_map(any_session(), outcome, 0..4),
                    0..3
                ),
                prop::collection::btree_map(
                    leg.clone(),
                    prop::collection::btree_map(".{0,20}", stray, 0..3),
                    0..3
                ),
                prop::collection::btree_map(
                    leg,
                    prop::collection::btree_map(
                        any_session(),
                        prop_oneof![
                            Just(Owed::Absent),
                            Just(Owed::Unstamped),
                            (1_u16..).prop_map(|stamped| Owed::Older {
                                stamped: crate::common::heal::FoldVersion::new(
                                    std::num::NonZeroU16::new(stamped).unwrap()
                                )
                            }),
                        ],
                        0..3
                    ),
                    0..3
                ),
            )
                .prop_map(|(window, outcomes, unrecognized, owed)| {
                    let window = Window::new(window.into_iter().collect::<Vec<_>>()).unwrap();
                    Observation::HealFinished(HealFinished::new(
                        window,
                        outcomes,
                        unrecognized,
                        owed,
                    ))
                }),
            any_bar_built().prop_map(Observation::BarBuilt),
            (0_i64..4_000_000_000, any::<bool>()).prop_map(|(seconds, first)| {
                let subscription = Subscription::new(DateTime::from_timestamp(seconds, 0).unwrap());
                match first {
                    true => Observation::StreamSubscribed(subscription),
                    false => Observation::StreamResubscribed(subscription),
                }
            }),
            (
                prop::option::of(1_u32..5_000),
                prop::collection::vec(0_i64..2_000_000, 0..10),
                0_u32..25,
            )
                .prop_map(|(delay_milliseconds, lags, sessions)| {
                    use crate::common::fold::timing::{ModelReadDelay, ReadDelay};
                    let read_delay = match delay_milliseconds {
                        Some(milliseconds) => {
                            ModelReadDelay::Under(ReadDelay::from_milliseconds(milliseconds))
                        }
                        None => ModelReadDelay::Unforecast,
                    };
                    let mut prior = ArrivalLag::default();
                    for lag in lags {
                        prior.record(chrono::TimeDelta::microseconds(lag));
                    }
                    Observation::ArrivalBoundsDerived(ArrivalBounds::derive(
                        read_delay, &prior, sessions,
                    ))
                }),
            (
                prop::collection::vec(-5_000_i64..20_000_000, 0..10),
                prop::collection::vec(
                    prop::sample::select(
                        crate::common::fold::arrival::LateKind::iter().collect::<Vec<_>>(),
                    ),
                    0..5,
                ),
            )
                .prop_map(|(microseconds, late_kinds)| {
                    let mut lag = ArrivalLag::default();
                    for value in microseconds {
                        lag.record(chrono::TimeDelta::microseconds(value));
                    }
                    for kind in late_kinds {
                        lag.record_late(kind);
                    }
                    Observation::ArrivalLagRead(lag)
                }),
            Just(Observation::HorizonsHeld(Retired::decoded())),
        ]
    }

    /// Historical `horizons_held` records, both with and without `until`, decode cleanly as the retired variant so
    /// journal readers never count them as unreadable.
    #[test]
    fn test_retired_horizons_held_decodes_historical_records() {
        let with_until = r#"{"schema_version":1,"run_id":"00000000-0000-0000-0000-000000000001","sequence":1,"timestamp":"2026-10-06T14:10:00Z","commit":null,"event_type":"horizons_held","payload":{"stretches":{"09:30:00":{"AAA":{"side":"buy","shares":1000000,"until":"close"}}}}}"#;
        let without_until = r#"{"schema_version":1,"run_id":"00000000-0000-0000-0000-000000000001","sequence":2,"timestamp":"2026-12-19T14:10:00Z","commit":null,"event_type":"horizons_held","payload":{"stretches":{"09:30:00":{"AAA":{"side":"buy","shares":1000000}}}}}"#;
        let lines = read(&format!("{with_until}\n{without_until}"));
        let mut seen = Vec::new();
        let unread = observations(&lines, |_, observation| seen.push(observation));
        assert!(unread.is_empty(), "{unread:?}");
        assert_eq!(
            seen,
            [
                Observation::HorizonsHeld(Retired::decoded()),
                Observation::HorizonsHeld(Retired::decoded()),
            ]
        );
    }

    fn any_record() -> impl Strategy<Value = Record> {
        (
            any::<u128>(),
            1_u64..u64::MAX,
            0_i64..4_102_444_800,
            0_u32..1_000_000_000,
            prop::option::of(("[0-9a-f]{40}", any::<bool>())),
            any_observation(),
        )
            .prop_map(
                |(run, sequence, seconds, nanoseconds, commit, observation)| {
                    let commit = commit.map(|(sha, dirty)| {
                        Commit::new(&if dirty { format!("{sha}-dirty") } else { sha }).unwrap()
                    });
                    Record::new(
                        RunId::new(Uuid::from_u128(run)),
                        NonZeroU64::new(sequence).unwrap(),
                        DateTime::from_timestamp(seconds, nanoseconds).unwrap(),
                        commit,
                        observation,
                    )
                },
            )
    }

    fn lines() -> impl Strategy<Value = Vec<ReadLine>> {
        prop::collection::btree_set((0..4u128, 1..6u64), 0..12).prop_map(|keys| {
            keys.into_iter()
                .map(|(run, sequence)| line(run, sequence))
                .collect()
        })
    }

    proptest! {
        /// Shipping a file twice changes nothing, and a merge loses no line either writer held.
        #[test]
        fn test_merge_is_idempotent_and_loses_nothing(held in lines(), adding in lines()) {
            let merged = merge(held.clone(), adding.clone());
            prop_assert_eq!(merge(merged.clone(), adding.clone()), merged.clone());
            prop_assert_eq!(merge(held.clone(), held.clone()), held.clone());
            prop_assert!(held.iter().chain(&adding).all(|line| merged.contains(line)));
            prop_assert_eq!(&merged[..held.len()], &held[..]);
        }

        /// On files of distinct lines, an empty file changes nothing on either side, and three writers' files merge
        /// to the same object whichever pair ships first.
        #[test]
        fn property_merge_has_an_identity_and_is_associative(
            first in lines(),
            second in lines(),
            third in lines(),
        ) {
            prop_assert_eq!(merge(Vec::new(), first.clone()), first.clone());
            prop_assert_eq!(merge(first.clone(), Vec::new()), first.clone());
            prop_assert_eq!(
                merge(merge(first.clone(), second.clone()), third.clone()),
                merge(first, merge(second, third))
            );
        }

        #[test]
        fn property_a_record_reads_back_as_itself(record in any_record()) {
            let lines = read(&record.encode());
            let [ReadLine::Read(read)] = lines.as_slice() else {
                panic!("not one read line: {lines:?}");
            };
            prop_assert_eq!(read.record(), record);
        }
    }

    /// A replayed run keeps pauses from its first subscription, a resubscription moving nothing, and a run journaled
    /// before subscriptions were keeps the hour before the open it ran under.
    #[test]
    fn test_a_replay_keeps_pauses_from_the_runs_first_subscription() {
        let at = |text: &str| -> DateTime<Utc> { format!("2026-10-06T{text}Z").parse().unwrap() };
        let open = at("13:30:00");
        let run = [
            Observation::StreamResubscribed(Subscription::new(at("13:45:00"))),
            Observation::StreamSubscribed(Subscription::new(at("13:52:10"))),
            Observation::StreamResubscribed(Subscription::new(at("14:20:00"))),
        ];
        assert_eq!(pause_window_start(&run, open), at("13:52:10"));
        assert_eq!(pause_window_start(&run[..1], open), at("12:30:00"));
        assert_eq!(pause_window_start(&[], open), at("12:30:00"));
    }
}
