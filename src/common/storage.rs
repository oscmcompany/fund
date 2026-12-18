//! Object keys for the archive and the records: each `Key` is a hive path whose partition values a reader surfaces as
//! columns, parses back to its parts and has one producer allowed to write it; a `ConfigurationKey` is a host's
//! configuration, which an operator uploads, save the cost versions and roots a trader writes.

use crate::common::cost::model::{COST_FILE, COST_ROOT_FILE, COSTS_ROOT, CostKey};
use crate::common::learning::registry::{MANIFEST_FILE, ModelKey, ModelName, WEIGHTS_FILE};
use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};

use crate::common::journal::RunId;
use crate::common::laboratory::experiment::SourceDigest;
use crate::common::market::record::BarInterval;
use crate::common::time::SessionDate;

/// Everything this layout writes lives under these roots.
const DATA_ROOT: &str = "data/equity";
const RECORDS_ROOT: &str = "records";
const CONFIGURATION_ROOT: &str = "configuration";

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Provider {
    Alpaca,
    /// Its quote and trade families, raw and parsed, have had no writer since 2026-10-26 and stay readable; no heal
    /// leg keys them, which `common::heal`'s tests check, while its reference tables are still written.
    Massive,
    /// The SEC's EDGAR filings.
    Sec,
}

/// A provider whose cleaned ticks a study reads, the subset of `Provider` that sells quotes and trades.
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
pub enum TickProvider {
    Massive,
    Alpaca,
}

impl TickProvider {
    pub fn provider(self) -> Provider {
        match self {
            Self::Massive => Provider::Massive,
            Self::Alpaca => Provider::Alpaca,
        }
    }
}

/// Which reference table a snapshot holds.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum ReferenceTable {
    Conditions,
    /// The bbo quote conditions, parsed from the same listing as `Conditions`.
    QuoteConditions,
    SecurityDetails,
    Splits,
    SeriesBoundaries,
    /// Massive's grouped daily bars for a session, kept only as the list of symbols that traded, from the endpoint the
    /// tick legs take their symbols from; never read as prices.
    TradedSymbols,
    /// The industry code each annual report's header assigned its filer, for the filers of common stock or a depositary
    /// receipt Massive gives no code.
    FiledIndustryCodes,
    /// Whether each active asset is shortable and easy to borrow, as the broker's asset listing reported it after a
    /// session's close.
    BorrowFlags,
}

/// Where a reference table's `known_at` comes from: the earliest instant a decision may read one of its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnownAt {
    /// The snapshot's fetch, since the vendor stamps no publication time; earlier sessions may be described, never
    /// backtested.
    Fetched,
    /// The vendor's own publication stamp, held in each row's `column`.
    Published { column: &'static str },
}

impl ReferenceTable {
    /// Where this table's `known_at` comes from, which its view in `views.sql` must derive alike.
    pub fn known_at(self) -> KnownAt {
        match self {
            Self::Conditions
            | Self::QuoteConditions
            | Self::SecurityDetails
            | Self::Splits
            | Self::SeriesBoundaries
            | Self::TradedSymbols
            | Self::BorrowFlags => KnownAt::Fetched,
            Self::FiledIndustryCodes => KnownAt::Published {
                column: "accepted_at",
            },
        }
    }
}

/// The S3 storage class an object is written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageClass {
    Standard,
    /// Read in milliseconds like Standard, billed per gigabyte read and for at least 90 days.
    GlacierInstantRetrieval,
    DeepArchive,
}

/// The storage class S3 reports holding an object in, named as S3 names it; a class not listed is not read.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
pub enum HeldClass {
    #[strum(serialize = "STANDARD")]
    Standard,
    #[strum(serialize = "REDUCED_REDUNDANCY")]
    ReducedRedundancy,
    #[strum(serialize = "INTELLIGENT_TIERING")]
    IntelligentTiering,
    #[strum(serialize = "STANDARD_IA")]
    StandardInfrequentAccess,
    #[strum(serialize = "ONEZONE_IA")]
    OneZoneInfrequentAccess,
    #[strum(serialize = "GLACIER_IR")]
    GlacierInstantRetrieval,
    #[strum(serialize = "GLACIER")]
    GlacierFlexibleRetrieval,
    #[strum(serialize = "DEEP_ARCHIVE")]
    DeepArchive,
}

impl HeldClass {
    /// Whether every byte read from an object held in this class is billed; a class read only after a restore bills
    /// the restore instead.
    pub fn billed_on_read(self) -> bool {
        match self {
            Self::StandardInfrequentAccess
            | Self::OneZoneInfrequentAccess
            | Self::GlacierInstantRetrieval => true,
            Self::Standard
            | Self::ReducedRedundancy
            | Self::IntelligentTiering
            | Self::GlacierFlexibleRetrieval
            | Self::DeepArchive => false,
        }
    }
}

/// What a `Bucket` needs of any key: where the object lives and the class it is written in.
pub trait ObjectKey {
    fn path(&self) -> String;
    fn storage_class(&self) -> StorageClass;
}

/// A Databento dataset code such as `XNAS.ITCH`: upper-case letters and digits either side of one dot.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Dataset(String);

impl TryFrom<String> for Dataset {
    type Error = DatasetRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(&raw)
    }
}

impl From<Dataset> for String {
    fn from(dataset: Dataset) -> Self {
        dataset.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DatasetRefusal {
    #[error("`{raw}` is not a dataset code")]
    Malformed { raw: String },
}

impl Dataset {
    pub fn new(raw: &str) -> Result<Self, DatasetRefusal> {
        let part = |text: &str| {
            !text.is_empty()
                && text
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        };
        match raw.split_once('.') {
            Some((venue, feed)) if part(venue) && part(feed) => Ok(Self(raw.to_string())),
            Some(_) | None => Err(DatasetRefusal::Malformed {
                raw: raw.to_string(),
            }),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One venue's order books over one session, sampled for the session's universe, in the profile bucket's scratch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthKey {
    dataset: Dataset,
    session: SessionDate,
}

impl DepthKey {
    pub fn new(dataset: Dataset, session: SessionDate) -> Self {
        Self { dataset, session }
    }

    /// The path under `scratch/ticks/`.
    pub fn scratch_path(&self) -> String {
        format!(
            "kind=depth/provider=databento/dataset={}/session={}/data.parquet",
            self.dataset.as_str(),
            self.session
        )
    }
}

impl ObjectKey for DepthKey {
    fn path(&self) -> String {
        format!("scratch/ticks/{}", self.scratch_path())
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Standard
    }
}

/// Which of a provider's cleaned ticks a scratch file holds.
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
pub enum TickKind {
    Quotes,
    Trades,
}

/// One kind of a provider's cleaned ticks over one session, in the profile bucket's scratch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScratchTicksKey {
    kind: TickKind,
    provider: TickProvider,
    session: SessionDate,
}

impl ScratchTicksKey {
    pub fn new(kind: TickKind, provider: TickProvider, session: SessionDate) -> Self {
        Self {
            kind,
            provider,
            session,
        }
    }

    /// The path under `scratch/ticks/`.
    pub fn scratch_path(&self) -> String {
        format!(
            "kind={}/provider={}/session={}/data.parquet",
            self.kind, self.provider, self.session
        )
    }

    /// The key whose `path()` is `path`, or `None` for any other path.
    pub fn from_path(path: &str) -> Option<Self> {
        let parts: Vec<&str> = path.split('/').collect();
        let key = match parts.as_slice() {
            ["scratch", "ticks", kind, provider, session, "data.parquet"] => Self::new(
                hive(kind, "kind")?,
                hive(provider, "provider")?,
                hive::<NaiveDate>(session, "session").map(SessionDate::from_date)?,
            ),
            _ => return None,
        };
        (key.path() == path).then_some(key)
    }

    /// The archive key the same ticks are kept under.
    pub fn archived(&self) -> TicksKey {
        TicksKey::new(self.kind, self.provider, self.session)
    }
}

impl ObjectKey for ScratchTicksKey {
    fn path(&self) -> String {
        format!("scratch/ticks/{}", self.scratch_path())
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Standard
    }
}

/// One kind of a provider's ticks over one session in the archive, every row and column kept, cast to our types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TicksKey {
    kind: TickKind,
    provider: TickProvider,
    session: SessionDate,
}

impl TicksKey {
    pub fn new(kind: TickKind, provider: TickProvider, session: SessionDate) -> Self {
        Self {
            kind,
            provider,
            session,
        }
    }

    pub fn kind(&self) -> TickKind {
        self.kind
    }

    pub fn provider(&self) -> TickProvider {
        self.provider
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }
}

impl From<TicksKey> for Key {
    fn from(key: TicksKey) -> Self {
        Self::Ticks(key)
    }
}

impl ObjectKey for TicksKey {
    fn path(&self) -> String {
        Key::from(*self).path()
    }

    fn storage_class(&self) -> StorageClass {
        Key::from(*self).storage_class()
    }
}

/// A host's configuration in the profile bucket, written by an operator rather than a host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigurationKey {
    /// The trader's playbook, as TOML.
    Playbook,
    /// One file of a model version the playbook may pin.
    Model { key: ModelKey, file: ModelFile },
    /// A cost model version the playbook pins.
    CostModel(CostKey),
    /// The record that a cost model version is the root its derived lineage starts from, written by the trader.
    CostRoot(CostKey),
    /// The founders' attribution of each capital flow, as TOML: private state, kept out of git.
    CapitalFlows,
    /// The fund's fee terms, costs and capital the economics report reads, as TOML: private state, kept out of git.
    Economics,
}

/// The two files a stored model version holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelFile {
    Manifest,
    Weights,
}

impl ModelFile {
    fn name(self) -> &'static str {
        match self {
            Self::Manifest => MANIFEST_FILE,
            Self::Weights => WEIGHTS_FILE,
        }
    }
}

impl ObjectKey for ConfigurationKey {
    fn path(&self) -> String {
        match self {
            Self::Playbook => format!("{CONFIGURATION_ROOT}/playbook.toml"),
            Self::Model { key, file } => {
                format!("{CONFIGURATION_ROOT}/{}/{}", key.directory(), file.name())
            }
            Self::CostModel(key) => format!("{CONFIGURATION_ROOT}/{}/{COST_FILE}", key.directory()),
            Self::CostRoot(key) => {
                format!("{CONFIGURATION_ROOT}/{}/{COST_ROOT_FILE}", key.directory())
            }
            Self::CapitalFlows => format!("{CONFIGURATION_ROOT}/capital_flows.toml"),
            Self::Economics => format!("{CONFIGURATION_ROOT}/economics.toml"),
        }
    }

    fn storage_class(&self) -> StorageClass {
        match self {
            Self::Playbook
            | Self::Model { .. }
            | Self::CostModel(_)
            | Self::CostRoot(_)
            | Self::CapitalFlows
            | Self::Economics => StorageClass::Standard,
        }
    }
}

impl ConfigurationKey {
    /// The cost model version stored at `path`, accepting only the exact path its key writes, `None` for any other.
    pub fn cost_model(path: &str) -> Option<CostKey> {
        let key = Self::cost_key(path)?;
        (Self::CostModel(key.clone()).path() == path).then_some(key)
    }

    /// The cost model version whose root record is stored at `path`, accepting only the exact path its key writes,
    /// `None` for any other.
    pub fn cost_root(path: &str) -> Option<CostKey> {
        let key = Self::cost_key(path)?;
        (Self::CostRoot(key.clone()).path() == path).then_some(key)
    }

    /// The cost model version whose directory `path` lies in, if it lies in one.
    fn cost_key(path: &str) -> Option<CostKey> {
        let rest = path.strip_prefix(&format!("{CONFIGURATION_ROOT}/{COSTS_ROOT}/"))?;
        let mut parts = rest.split('/');
        let name = ModelName::new(parts.next()?).ok()?;
        let version = parts.next()?.parse().ok()?;
        Some(CostKey::new(name, version))
    }
}

/// A study's captured source, keyed by its digest so an unchanged rerun names the object already written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceKey(SourceDigest);

impl SourceKey {
    pub fn new(digest: SourceDigest) -> Self {
        Self(digest)
    }
}

impl ObjectKey for SourceKey {
    fn path(&self) -> String {
        format!(
            "{RECORDS_ROOT}/sources/producer={}/sha256={}/source.json",
            Host::Researcher,
            self.0.as_str()
        )
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Standard
    }
}

/// A file a study run wrote beside its journal, kept under the source it ran so the notes read with the code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoteKey {
    digest: SourceDigest,
    run: RunId,
    name: NoteName,
}

impl NoteKey {
    pub fn new(digest: SourceDigest, run: RunId, name: NoteName) -> Self {
        Self { digest, run, name }
    }
}

impl ObjectKey for NoteKey {
    fn path(&self) -> String {
        format!(
            "{RECORDS_ROOT}/sources/producer={}/sha256={}/notes/run={}/{}",
            Host::Researcher,
            self.digest.as_str(),
            self.run,
            self.name.as_str()
        )
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Standard
    }
}

/// A note's file name: ASCII letters, digits, `.`, `_` and `-`, not starting with `.`, so it is one path segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoteName(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoteNameRefusal {
    #[error("`{raw}` is not a note file name")]
    Malformed { raw: String },
}

impl NoteName {
    pub fn new(raw: &str) -> Result<Self, NoteNameRefusal> {
        let allowed = |character: char| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-')
        };
        if !raw.is_empty() && !raw.starts_with('.') && raw.chars().all(allowed) {
            Ok(Self(raw.to_string()))
        } else {
            Err(NoteNameRefusal::Malformed {
                raw: raw.to_string(),
            })
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl ObjectKey for Key {
    fn path(&self) -> String {
        Key::path(self)
    }

    fn storage_class(&self) -> StorageClass {
        Key::storage_class(self)
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum Host {
    Archiver,
    Trader,
    Researcher,
}

/// The binary a log came from: lowercase letters, digits, `-` and `_`, so it cannot break a path segment.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Service(String);

/// Why a service name was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceRefusal {
    Malformed { raw: String },
}

impl Service {
    pub fn new(raw: &str) -> Result<Self, ServiceRefusal> {
        let mut bytes = raw.bytes();
        let starts_with_letter = bytes.next().is_some_and(|byte| byte.is_ascii_lowercase());
        let rest_allowed = bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
        });
        if starts_with_letter && rest_allowed {
            Ok(Self(raw.to_string()))
        } else {
            Err(ServiceRefusal::Malformed {
                raw: raw.to_string(),
            })
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Which parsed series a key belongs to, named in its path.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum ParsedKind {
    Quotes,
    Trades,
}

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::Quotes {}
    impl Sealed for super::Trades {}
}

/// A parsed kind as a type, so a codec's key admits only the kind it reads; sealed to the two below.
pub trait Family: sealed::Sealed + Copy + Default {
    const KIND: ParsedKind;

    fn wrap(key: ParsedKey<Self>) -> Key;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Quotes;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Trades;

impl Family for Quotes {
    const KIND: ParsedKind = ParsedKind::Quotes;

    fn wrap(key: ParsedKey<Self>) -> Key {
        Key::Quotes(key)
    }
}

impl Family for Trades {
    const KIND: ParsedKind = ParsedKind::Trades;

    fn wrap(key: ParsedKey<Self>) -> Key {
        Key::Trades(key)
    }
}

/// One session of a parsed series of family `F`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedKey<F> {
    provider: Provider,
    interval: BarInterval,
    session: SessionDate,
    family: F,
}

pub type QuotesKey = ParsedKey<Quotes>;
pub type TradesKey = ParsedKey<Trades>;

impl<F: Family> ParsedKey<F> {
    pub fn new(provider: Provider, interval: BarInterval, session: SessionDate) -> Self {
        Self {
            provider,
            interval,
            session,
            family: F::default(),
        }
    }

    pub fn provider(&self) -> Provider {
        self.provider
    }

    pub fn interval(&self) -> BarInterval {
        self.interval
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }

    /// The same provider, kind and session at another interval, which names another series.
    pub fn at_interval(self, interval: BarInterval) -> Self {
        Self { interval, ..self }
    }
}

impl<F: Family> From<ParsedKey<F>> for Key {
    fn from(key: ParsedKey<F>) -> Self {
        F::wrap(key)
    }
}

/// One snapshot of a reference table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReferenceKey {
    provider: Provider,
    table: ReferenceTable,
    as_of: SessionDate,
}

impl ReferenceKey {
    pub fn new(provider: Provider, table: ReferenceTable, as_of: SessionDate) -> Self {
        Self {
            provider,
            table,
            as_of,
        }
    }

    pub fn provider(&self) -> Provider {
        self.provider
    }

    pub fn table(&self) -> ReferenceTable {
        self.table
    }

    pub fn as_of(&self) -> SessionDate {
        self.as_of
    }
}

impl From<ReferenceKey> for Key {
    fn from(key: ReferenceKey) -> Self {
        Self::Reference(key)
    }
}

impl TryFrom<Key> for ReferenceKey {
    type Error = Key;

    fn try_from(key: Key) -> Result<Self, Key> {
        match key {
            Key::Reference(key) => Ok(key),
            Key::Quotes(..)
            | Key::Trades(..)
            | Key::RawQuotes { .. }
            | Key::RawTrades { .. }
            | Key::RawReference(..)
            | Key::Ticks(..)
            | Key::Journal(..)
            | Key::Logs(..) => Err(key),
        }
    }
}

/// Who writes a journal: one of the hosts, or an operator recording a change made by hand, which no host makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Producer {
    Host(Host),
    Operator,
}

impl std::fmt::Display for Producer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Host(host) => write!(formatter, "{host}"),
            Self::Operator => formatter.write_str("operator"),
        }
    }
}

impl std::str::FromStr for Producer {
    type Err = strum::ParseError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "operator" => Ok(Self::Operator),
            _ => raw.parse().map(Self::Host),
        }
    }
}

/// One session of a producer's journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalKey {
    producer: Producer,
    session: SessionDate,
}

impl JournalKey {
    pub fn new(host: Host, session: SessionDate) -> Self {
        Self {
            producer: Producer::Host(host),
            session,
        }
    }

    /// The session's journal of changes an operator made by hand.
    pub fn operator(session: SessionDate) -> Self {
        Self {
            producer: Producer::Operator,
            session,
        }
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }
}

impl From<JournalKey> for Key {
    fn from(key: JournalKey) -> Self {
        Self::Journal(key)
    }
}

/// One session of one service's log on a host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogsKey {
    host: Host,
    service: Service,
    session: SessionDate,
}

impl LogsKey {
    pub fn new(host: Host, service: Service, session: SessionDate) -> Self {
        Self {
            host,
            service,
            session,
        }
    }
}

impl From<LogsKey> for Key {
    fn from(key: LogsKey) -> Self {
        Self::Logs(key)
    }
}

/// One object's place in the bucket, serialized as its path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Key {
    Quotes(QuotesKey),
    Trades(TradesKey),
    Reference(ReferenceKey),
    /// A vendor's quote file exactly as served.
    RawQuotes {
        provider: Provider,
        session: SessionDate,
    },
    /// A vendor's trade file exactly as served.
    RawTrades {
        provider: Provider,
        session: SessionDate,
    },
    /// The vendor's responses fetched for a reference snapshot, one per line.
    RawReference(ReferenceKey),
    /// A vendor's tick session with every row and column kept, cast to our types.
    Ticks(TicksKey),
    Journal(JournalKey),
    Logs(LogsKey),
}

/// The version of an object a read or listing saw, as the store's entity tag names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EntityTag(String);

impl EntityTag {
    pub fn new(raw: &str) -> Self {
        Self(raw.to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn reference_series(stage: &str, provider: Provider, table: ReferenceTable) -> String {
    format!("{DATA_ROOT}/stage={stage}/reference/provider={provider}/table={table}/")
}

/// The prefix every session of one series shares, so listing it finds what is held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeriesPrefix(String);

impl SeriesPrefix {
    /// Every stored version of the cost model `name`.
    pub fn cost_versions(name: &ModelName) -> Self {
        Self(format!("{CONFIGURATION_ROOT}/{COSTS_ROOT}/{name}/"))
    }

    /// The founders' attribution file's own key, listed to tell its absence from a refused read.
    pub fn capital_flows() -> Self {
        Self(ObjectKey::path(&ConfigurationKey::CapitalFlows))
    }

    /// The economics file's own key, listed to tell its absence from a refused read.
    pub fn economics() -> Self {
        Self(ObjectKey::path(&ConfigurationKey::Economics))
    }

    /// Every shipped session of `host`'s journal.
    pub fn journals(host: Host) -> Self {
        Self(format!(
            "{RECORDS_ROOT}/journal/producer={}/",
            Producer::Host(host)
        ))
    }

    /// Every session of the operator's journal.
    pub fn operator_journals() -> Self {
        Self(format!(
            "{RECORDS_ROOT}/journal/producer={}/",
            Producer::Operator
        ))
    }

    /// Every series of market data, raw and parsed.
    pub fn market_data() -> Self {
        Self(format!("{DATA_ROOT}/"))
    }

    /// Every kind and session of cleaned ticks a study left in a profile bucket's scratch.
    pub fn scratch_ticks() -> Self {
        Self("scratch/ticks/".to_string())
    }

    /// Every snapshot of `provider`'s `table`, whatever its date.
    pub fn reference(provider: Provider, table: ReferenceTable) -> Self {
        Self(reference_series("parsed", provider, table))
    }

    /// The instrument definitions `dataset` delivered for the month holding `session`, as Databento named them.
    pub fn delivered_definitions(dataset: &Dataset, session: SessionDate) -> Self {
        let date = session.date();
        Self(format!(
            "scratch/databento/dataset={}/schema=definition/year={}/month={:02}/",
            dataset.as_str(),
            date.year(),
            date.month()
        ))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for SeriesPrefix {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Why a path was not read as a key.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeyRefusal {
    #[error("`{path}` is not a key")]
    Unrecognized { path: String },
}

/// Accepts only the exact path `path()` writes, so no two paths name one key.
impl std::str::FromStr for Key {
    type Err = KeyRefusal;

    fn from_str(path: &str) -> Result<Self, Self::Err> {
        parse_segments(&path.split('/').collect::<Vec<_>>())
            .filter(|key| key.path() == path)
            .ok_or_else(|| KeyRefusal::Unrecognized {
                path: path.to_string(),
            })
    }
}

impl TryFrom<String> for Key {
    type Error = KeyRefusal;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        path.parse()
    }
}

impl From<Key> for String {
    fn from(key: Key) -> Self {
        key.path()
    }
}

impl Key {
    pub fn path(&self) -> String {
        let series = self.series();
        match self {
            Self::Reference(key) => format!("{series}as_of={}/data.parquet", key.as_of),
            Self::RawReference(key) => format!("{series}as_of={}/data.jsonl.gz", key.as_of),
            Self::Quotes(..)
            | Self::Trades(..)
            | Self::Ticks(..)
            | Self::Journal(..)
            | Self::Logs(..) => {
                format!("{series}{}/data.parquet", date_partition(self.session()))
            }
            Self::RawQuotes { provider, .. } | Self::RawTrades { provider, .. } => format!(
                "{series}{}/{}",
                date_partition(self.session()),
                raw_ticks_file(*provider)
            ),
        }
    }

    pub fn series(&self) -> SeriesPrefix {
        SeriesPrefix(match self {
            Self::Quotes(key) => parsed_series(key),
            Self::Trades(key) => parsed_series(key),
            Self::Reference(key) => reference_series("parsed", key.provider, key.table),
            Self::RawReference(key) => reference_series("raw", key.provider, key.table),
            Self::RawQuotes { provider, .. } => {
                format!("{DATA_ROOT}/stage=raw/quotes/provider={provider}/")
            }
            Self::RawTrades { provider, .. } => {
                format!("{DATA_ROOT}/stage=raw/trades/provider={provider}/")
            }
            Self::Ticks(key) => format!(
                "{DATA_ROOT}/stage=parsed/ticks/kind={}/provider={}/",
                key.kind, key.provider
            ),
            Self::Journal(key) => format!("{RECORDS_ROOT}/journal/producer={}/", key.producer),
            Self::Logs(key) => format!(
                "{RECORDS_ROOT}/logs/producer={}/service={}/",
                key.host,
                key.service.as_str()
            ),
        })
    }

    /// The session a key is for.
    pub fn session(&self) -> SessionDate {
        match self {
            Self::Quotes(key) => key.session,
            Self::Trades(key) => key.session,
            Self::Reference(key) | Self::RawReference(key) => key.as_of,
            Self::Journal(key) => key.session,
            Self::Logs(key) => key.session,
            Self::RawQuotes { session, .. } | Self::RawTrades { session, .. } => *session,
            Self::Ticks(key) => key.session,
        }
    }

    /// The class this key is written in: Deep Archive for raw quotes, trades and reference responses, Glacier Instant
    /// Retrieval for parsed ticks, Standard for everything else.
    pub fn storage_class(&self) -> StorageClass {
        match self {
            Self::RawQuotes { .. } | Self::RawTrades { .. } | Self::RawReference(..) => {
                StorageClass::DeepArchive
            }
            Self::Ticks(..) => StorageClass::GlacierInstantRetrieval,
            Self::Quotes(..)
            | Self::Trades(..)
            | Self::Reference(..)
            | Self::Journal(..)
            | Self::Logs(..) => StorageClass::Standard,
        }
    }
}

impl Host {
    /// The prefixes this host may write; `tests/test_host.rs` checks its IAM grant allows each.
    pub fn writable_prefixes(self) -> Vec<String> {
        let records = |kinds: &[&str]| {
            kinds
                .iter()
                .map(|kind| format!("{RECORDS_ROOT}/{kind}/producer={self}/"))
                .collect::<Vec<_>>()
        };
        match self {
            Self::Archiver => {
                [vec![format!("{DATA_ROOT}/")], records(&["journal", "logs"])].concat()
            }
            Self::Trader => records(&["journal", "logs"]),
            Self::Researcher => records(&["journal", "logs", "sources"]),
        }
    }
}

fn date_partition(session: SessionDate) -> String {
    let date = session.date();
    format!(
        "year={}/month={:02}/day={:02}",
        date.year(),
        date.month(),
        date.day()
    )
}

/// The file a vendor's tick session is stored as: Massive's historical flat file, or Alpaca's REST pages one per line.
fn raw_ticks_file(provider: Provider) -> &'static str {
    match provider {
        Provider::Massive => "data.csv.gz",
        Provider::Alpaca | Provider::Sec => "data.jsonl.gz",
    }
}

fn parse_segments(segments: &[&str]) -> Option<Key> {
    match segments {
        // Ahead of the parsed bars, whose arm has the same length and refuses `ticks` as a kind.
        [
            "data",
            "equity",
            "stage=parsed",
            "ticks",
            kind,
            provider,
            year,
            month,
            day,
            "data.parquet",
        ] => Some(Key::Ticks(TicksKey::new(
            hive(kind, "kind")?,
            hive(provider, "provider")?,
            session(year, month, day)?,
        ))),
        [
            "data",
            "equity",
            "stage=parsed",
            kind,
            provider,
            interval,
            year,
            month,
            day,
            "data.parquet",
        ] => {
            let (provider, interval, session) = (
                hive(provider, "provider")?,
                hive(interval, "interval")?,
                session(year, month, day)?,
            );
            Some(match kind.parse::<ParsedKind>().ok()? {
                ParsedKind::Quotes => QuotesKey::new(provider, interval, session).into(),
                ParsedKind::Trades => TradesKey::new(provider, interval, session).into(),
            })
        }
        [
            "data",
            "equity",
            "stage=parsed",
            "reference",
            provider,
            table,
            as_of,
            "data.parquet",
        ] => Some(Key::Reference(ReferenceKey::new(
            hive(provider, "provider")?,
            hive(table, "table")?,
            hive::<NaiveDate>(as_of, "as_of").map(SessionDate::from_date)?,
        ))),
        [
            "data",
            "equity",
            "stage=raw",
            "reference",
            provider,
            table,
            as_of,
            "data.jsonl.gz",
        ] => Some(Key::RawReference(ReferenceKey::new(
            hive(provider, "provider")?,
            hive(table, "table")?,
            hive::<NaiveDate>(as_of, "as_of").map(SessionDate::from_date)?,
        ))),
        [
            "data",
            "equity",
            "stage=raw",
            "quotes",
            provider,
            year,
            month,
            day,
            _file,
        ] => Some(Key::RawQuotes {
            provider: hive(provider, "provider")?,
            session: session(year, month, day)?,
        }),
        [
            "data",
            "equity",
            "stage=raw",
            "trades",
            provider,
            year,
            month,
            day,
            _file,
        ] => Some(Key::RawTrades {
            provider: hive(provider, "provider")?,
            session: session(year, month, day)?,
        }),
        [
            "records",
            "journal",
            producer,
            year,
            month,
            day,
            "data.parquet",
        ] => Some(Key::Journal(JournalKey {
            producer: hive(producer, "producer")?,
            session: session(year, month, day)?,
        })),
        [
            "records",
            "logs",
            host,
            service,
            year,
            month,
            day,
            "data.parquet",
        ] => Some(Key::Logs(LogsKey::new(
            hive(host, "producer")?,
            Service::new(service.strip_prefix("service=")?).ok()?,
            session(year, month, day)?,
        ))),
        _ => None,
    }
}

fn parsed_series<F: Family>(key: &ParsedKey<F>) -> String {
    format!(
        "{DATA_ROOT}/stage=parsed/{}/provider={}/interval={}/",
        F::KIND,
        key.provider,
        key.interval
    )
}

/// The value of a `name=value` segment.
fn hive<T: std::str::FromStr>(segment: &str, name: &str) -> Option<T> {
    segment.strip_prefix(name)?.strip_prefix('=')?.parse().ok()
}

fn session(year: &str, month: &str, day: &str) -> Option<SessionDate> {
    NaiveDate::from_ymd_opt(
        hive(year, "year")?,
        hive(month, "month")?,
        hive(day, "day")?,
    )
    .map(SessionDate::from_date)
}

#[cfg(test)]
pub(crate) mod tests {
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;

    /// Each held class parses from the name S3 gives it and back, and only the infrequent-access and Glacier Instant
    /// classes bill a read.
    #[test]
    fn test_a_held_class_round_trips_its_s3_name_and_names_whether_a_read_is_billed() {
        let named: Vec<(String, bool)> = HeldClass::iter()
            .map(|class| (class.to_string(), class.billed_on_read()))
            .collect();
        let expected = [
            ("STANDARD", false),
            ("REDUCED_REDUNDANCY", false),
            ("INTELLIGENT_TIERING", false),
            ("STANDARD_IA", true),
            ("ONEZONE_IA", true),
            ("GLACIER_IR", true),
            ("GLACIER", false),
            ("DEEP_ARCHIVE", false),
        ];
        assert_eq!(
            named,
            expected.map(|(name, billed)| (name.to_string(), billed))
        );
        for class in HeldClass::iter() {
            assert_eq!(class.to_string().parse::<HeldClass>(), Ok(class));
        }
        assert!("EXPRESS_ONEZONE".parse::<HeldClass>().is_err());
    }

    #[test]
    fn test_a_dataset_code_is_two_upper_case_parts() {
        assert!(Dataset::new("XNAS.ITCH").is_ok());
        assert!(Dataset::new("EQUS.MINI").is_ok());
        for raw in [
            "XNAS",
            "xnas.itch",
            "XNAS.",
            ".ITCH",
            "XNAS.ITCH.X",
            "XNAS/ITCH",
            "",
        ] {
            assert!(Dataset::new(raw).is_err(), "{raw:?} read as a dataset");
        }
    }

    /// A dataset code is written as its text and refused on the way back in when malformed.
    #[test]
    fn test_a_dataset_round_trips_through_json_and_refuses_a_malformed_code() {
        let dataset = Dataset::new("XNAS.ITCH").unwrap();
        assert_eq!(serde_json::to_string(&dataset).unwrap(), "\"XNAS.ITCH\"");
        assert_eq!(
            serde_json::from_str::<Dataset>("\"XNAS.ITCH\"").unwrap(),
            dataset
        );
        assert!(serde_json::from_str::<Dataset>("\"xnas.itch\"").is_err());
    }

    #[test]
    fn test_a_depth_key_and_the_delivered_definitions_spell_their_scratch_paths() {
        let dataset = Dataset::new("XNAS.ITCH").unwrap();
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 14).unwrap());
        assert_eq!(
            DepthKey::new(dataset.clone(), session).path(),
            "scratch/ticks/kind=depth/provider=databento/dataset=XNAS.ITCH/session=2026-10-14/data.parquet"
        );
        assert_eq!(
            SeriesPrefix::delivered_definitions(&dataset, session).as_str(),
            "scratch/databento/dataset=XNAS.ITCH/schema=definition/year=2026/month=10/"
        );
    }

    #[test]
    fn test_a_tick_key_spells_the_cleaning_jobs_scratch_path() {
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        assert_eq!(
            ScratchTicksKey::new(TickKind::Quotes, TickProvider::Alpaca, session).path(),
            "scratch/ticks/kind=quotes/provider=alpaca/session=2026-03-02/data.parquet"
        );
        assert_eq!(
            ScratchTicksKey::new(TickKind::Trades, TickProvider::Massive, session).scratch_path(),
            "kind=trades/provider=massive/session=2026-03-02/data.parquet"
        );
    }

    /// The one producer that may write `key`: the archiver for data, the producer for a record.
    fn writer(key: &Key) -> Producer {
        match key {
            Key::Quotes(..)
            | Key::Trades(..)
            | Key::Reference(..)
            | Key::RawQuotes { .. }
            | Key::RawTrades { .. }
            | Key::RawReference(..)
            | Key::Ticks(..) => Producer::Host(Host::Archiver),
            Key::Journal(key) => key.producer,
            Key::Logs(key) => Producer::Host(key.host),
        }
    }

    #[test]
    fn test_a_provider_serializes_under_its_display_name() {
        let names: Vec<(String, String)> = Provider::iter()
            .map(|provider| {
                (
                    provider.to_string(),
                    serde_json::to_string(&provider).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            names,
            [
                ("alpaca".to_string(), "\"alpaca\"".to_string()),
                ("massive".to_string(), "\"massive\"".to_string()),
                ("sec".to_string(), "\"sec\"".to_string()),
            ]
        );
        for provider in Provider::iter() {
            let json = serde_json::to_string(&provider).unwrap();
            assert_eq!(serde_json::from_str::<Provider>(&json).unwrap(), provider);
        }
    }

    #[test]
    fn test_a_tick_provider_names_its_provider() {
        let names: Vec<(String, Provider)> = TickProvider::iter()
            .map(|tick_provider| (tick_provider.to_string(), tick_provider.provider()))
            .collect();
        assert_eq!(
            names,
            [
                ("massive".to_string(), Provider::Massive),
                ("alpaca".to_string(), Provider::Alpaca),
            ]
        );
        for tick_provider in TickProvider::iter() {
            assert_eq!(
                tick_provider.to_string(),
                tick_provider.provider().to_string()
            );
        }
    }

    fn session() -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 8, 3).unwrap())
    }

    #[test]
    fn test_the_playbook_lives_beside_the_records() {
        assert_eq!(
            ObjectKey::path(&ConfigurationKey::Playbook),
            "configuration/playbook.toml"
        );
        assert_eq!(
            ObjectKey::path(&ConfigurationKey::CapitalFlows),
            "configuration/capital_flows.toml"
        );
        assert_eq!(
            SeriesPrefix::capital_flows().as_str(),
            "configuration/capital_flows.toml"
        );
        assert_eq!(
            ObjectKey::path(&ConfigurationKey::Economics),
            "configuration/economics.toml"
        );
        assert_eq!(
            SeriesPrefix::economics().as_str(),
            "configuration/economics.toml"
        );
    }

    /// A pinned model's two files and a pinned cost model sit under the configuration, one directory per version.
    #[test]
    fn test_pinned_models_live_beside_the_playbook() {
        let name = || crate::common::learning::registry::ModelName::new("short_ridge").unwrap();
        let version = std::num::NonZeroU32::new(3).unwrap();
        let model = |file| ConfigurationKey::Model {
            key: ModelKey::new(name(), version),
            file,
        };
        assert_eq!(
            [
                model(ModelFile::Manifest),
                model(ModelFile::Weights),
                ConfigurationKey::CostModel(CostKey::new(name(), version)),
            ]
            .map(|key| key.path()),
            [
                "configuration/models/short_ridge/3/manifest.json",
                "configuration/models/short_ridge/3/model.weights.json",
                "configuration/costs/short_ridge/3/cost.json",
            ]
        );
    }

    /// A listed cost model path reads back as the key that wrote it, under the prefix its name lists, and any other
    /// path under that prefix reads as none.
    #[test]
    fn test_a_listed_cost_model_path_reads_back_as_its_key() {
        let name = crate::common::learning::registry::ModelName::new("short_ridge").unwrap();
        assert_eq!(
            SeriesPrefix::cost_versions(&name).as_str(),
            "configuration/costs/short_ridge/"
        );
        assert_eq!(
            ConfigurationKey::cost_model("configuration/costs/short_ridge/12/cost.json"),
            Some(CostKey::new(name, std::num::NonZeroU32::new(12).unwrap()))
        );
        for other in [
            "configuration/costs/short_ridge/012/cost.json",
            "configuration/costs/short_ridge/0/cost.json",
            "configuration/costs/short_ridge/12/cost.json.tmp",
            "configuration/costs/short_ridge/12/other.json",
            "configuration/costs/short_ridge/12/cost.json/extra",
            "configuration/models/short_ridge/12/cost.json",
            "configuration/costs/Short/12/cost.json",
        ] {
            assert_eq!(ConfigurationKey::cost_model(other), None, "{other}");
        }
    }

    /// A cost model version's root record sits beside its bytes and reads back as its key, while its bytes and every
    /// other path read as no root record, and the root record reads as no version.
    #[test]
    fn test_a_root_record_sits_beside_its_version() {
        let name = crate::common::learning::registry::ModelName::new("short_ridge").unwrap();
        let key = CostKey::new(name, std::num::NonZeroU32::new(12).unwrap());
        assert_eq!(
            ConfigurationKey::CostRoot(key.clone()).path(),
            "configuration/costs/short_ridge/12/root.json"
        );
        assert_eq!(
            ConfigurationKey::cost_root("configuration/costs/short_ridge/12/root.json"),
            Some(key)
        );
        for other in [
            "configuration/costs/short_ridge/12/cost.json",
            "configuration/costs/short_ridge/012/root.json",
            "configuration/costs/short_ridge/12/root.json/extra",
        ] {
            assert_eq!(ConfigurationKey::cost_root(other), None, "{other}");
        }
        assert_eq!(
            ConfigurationKey::cost_model("configuration/costs/short_ridge/12/root.json"),
            None
        );
    }

    #[test]
    fn test_each_key_has_its_path() {
        let cases = [
            (
                QuotesKey::new(Provider::Alpaca, BarInterval::FiveMinute, session()).into(),
                "data/equity/stage=parsed/quotes/provider=alpaca/interval=five_minute/year=2026/month=08/day=03/data.parquet",
            ),
            (
                TradesKey::new(Provider::Massive, BarInterval::OneDay, session()).into(),
                "data/equity/stage=parsed/trades/provider=massive/interval=one_day/year=2026/month=08/day=03/data.parquet",
            ),
            (
                ReferenceKey::new(
                    Provider::Massive,
                    ReferenceTable::SecurityDetails,
                    session(),
                )
                .into(),
                "data/equity/stage=parsed/reference/provider=massive/table=security_details/as_of=2026-08-03/data.parquet",
            ),
            (
                ReferenceKey::new(Provider::Sec, ReferenceTable::FiledIndustryCodes, session())
                    .into(),
                "data/equity/stage=parsed/reference/provider=sec/table=filed_industry_codes/as_of=2026-08-03/data.parquet",
            ),
            (
                Key::RawReference(ReferenceKey::new(
                    Provider::Sec,
                    ReferenceTable::FiledIndustryCodes,
                    session(),
                )),
                "data/equity/stage=raw/reference/provider=sec/table=filed_industry_codes/as_of=2026-08-03/data.jsonl.gz",
            ),
            (
                ReferenceKey::new(
                    Provider::Alpaca,
                    ReferenceTable::SeriesBoundaries,
                    session(),
                )
                .into(),
                "data/equity/stage=parsed/reference/provider=alpaca/table=series_boundaries/as_of=2026-08-03/data.parquet",
            ),
            (
                ReferenceKey::new(Provider::Alpaca, ReferenceTable::BorrowFlags, session()).into(),
                "data/equity/stage=parsed/reference/provider=alpaca/table=borrow_flags/as_of=2026-08-03/data.parquet",
            ),
            (
                Key::RawQuotes {
                    provider: Provider::Massive,
                    session: session(),
                },
                "data/equity/stage=raw/quotes/provider=massive/year=2026/month=08/day=03/data.csv.gz",
            ),
            (
                Key::RawTrades {
                    provider: Provider::Massive,
                    session: session(),
                },
                "data/equity/stage=raw/trades/provider=massive/year=2026/month=08/day=03/data.csv.gz",
            ),
            (
                Key::RawQuotes {
                    provider: Provider::Alpaca,
                    session: session(),
                },
                "data/equity/stage=raw/quotes/provider=alpaca/year=2026/month=08/day=03/data.jsonl.gz",
            ),
            (
                Key::RawTrades {
                    provider: Provider::Alpaca,
                    session: session(),
                },
                "data/equity/stage=raw/trades/provider=alpaca/year=2026/month=08/day=03/data.jsonl.gz",
            ),
            (
                Key::RawReference(ReferenceKey::new(
                    Provider::Massive,
                    ReferenceTable::Splits,
                    session(),
                )),
                "data/equity/stage=raw/reference/provider=massive/table=splits/as_of=2026-08-03/data.jsonl.gz",
            ),
            (
                Key::Ticks(TicksKey::new(
                    TickKind::Quotes,
                    TickProvider::Massive,
                    session(),
                )),
                "data/equity/stage=parsed/ticks/kind=quotes/provider=massive/year=2026/month=08/day=03/data.parquet",
            ),
            (
                Key::Ticks(TicksKey::new(
                    TickKind::Trades,
                    TickProvider::Alpaca,
                    session(),
                )),
                "data/equity/stage=parsed/ticks/kind=trades/provider=alpaca/year=2026/month=08/day=03/data.parquet",
            ),
            (
                JournalKey::new(Host::Trader, session()).into(),
                "records/journal/producer=trader/year=2026/month=08/day=03/data.parquet",
            ),
            (
                JournalKey::operator(session()).into(),
                "records/journal/producer=operator/year=2026/month=08/day=03/data.parquet",
            ),
            (
                LogsKey::new(Host::Archiver, Service::new("archiver").unwrap(), session()).into(),
                "records/logs/producer=archiver/service=archiver/year=2026/month=08/day=03/data.parquet",
            ),
        ];
        for (key, path) in cases {
            assert_eq!(key.path(), path);
            assert_eq!(path.parse::<Key>(), Ok(key));
        }
    }

    #[test]
    fn test_a_path_outside_the_layout_is_refused_with_itself() {
        for path in [
            "data/derived/equity/trades/interval=one_day/year=2026/month=08/day=03/data.parquet",
            "data/equity/trades/provider=massive/interval=one_day/year=2026/month=08/day=03/data.parquet",
            // The retired origin segment no longer names a key.
            "data/equity/stage=parsed/trades/provider=massive/origin=derived/interval=one_day/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/trades/provider=databento/interval=one_day/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/year=2026/month=8/day=03/data.parquet",
            "data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/year=2026/month=02/day=30/data.parquet",
            "data/equity/stage=parsed/trades/interval=one_day/provider=alpaca/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/year=2026/month=08/day=03/data.csv.gz",
            "data/equity/stage=parsed/options/provider=alpaca/interval=one_day/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/Trades/provider=alpaca/interval=one_day/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/reference/provider=alpaca/interval=one_day/year=2026/month=08/day=03/data.parquet",
            // Vendor bars are retired, so their once-valid paths are no keys.
            "data/equity/stage=parsed/bars/provider=alpaca/interval=one_minute/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=raw/bars/provider=massive/interval=one_day/year=2026/month=08/day=03/data.csv.gz",
            "data/equity/stage=raw/bars/provider=massive/interval=one_day/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=raw/quotes/provider=massive/interval=one_day/year=2026/month=08/day=03/data.csv.gz",
            "data/equity/stage=raw/quotes/provider=alpaca/year=2026/month=08/day=03/data.csv.gz",
            "data/equity/stage=raw/trades/provider=massive/year=2026/month=08/day=03/data.jsonl.gz",
            "data/equity/stage=raw/reference/provider=massive/table=conditions/as_of=2026-08-03/data.parquet",
            "data/equity/stage=parsed/reference/provider=massive/table=conditions/as_of=2026-08-03/data.jsonl.gz",
            "data/equity/stage=parsed/reference/provider=massive/as_of=2026-08-03/data.parquet",
            "data/equity/stage=parsed/reference/provider=massive/table=conditions/as_of=2026-8-3/data.parquet",
            "records/logs/producer=archiver/service=Archiver/year=2026/month=08/day=03/data.parquet",
            "records/journal/producer=archiver/year=2026/month=08/day=03/data.parquet.metadata",
            "data/equity/stage=parsed/ticks/kind=depth/provider=massive/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/ticks/kind=quotes/provider=sec/year=2026/month=08/day=03/data.parquet",
            "data/equity/stage=parsed/ticks/kind=quotes/provider=alpaca/year=2026/month=08/day=03/data.jsonl.gz",
            "data/equity/stage=parsed/ticks/provider=alpaca/kind=quotes/year=2026/month=08/day=03/data.parquet",
        ] {
            assert_eq!(
                path.parse::<Key>(),
                Err(KeyRefusal::Unrecognized {
                    path: path.to_string()
                }),
                "{path}"
            );
            let refused = serde_json::from_str::<Key>(&format!("\"{path}\""));
            assert!(refused.is_err(), "{path}");
        }
    }

    /// Every producer reads back from the name its partition is written under, and the operator's name is no host's.
    #[test]
    fn test_a_producer_round_trips_through_its_partition_name() {
        let producers: Vec<Producer> = Host::iter()
            .map(Producer::Host)
            .chain([Producer::Operator])
            .collect();
        let names: Vec<String> = producers.iter().map(Producer::to_string).collect();
        assert_eq!(names, ["archiver", "trader", "researcher", "operator"]);
        for (producer, name) in producers.iter().zip(&names) {
            assert_eq!(name.parse::<Producer>(), Ok(*producer));
        }
        assert!("operator".parse::<Host>().is_err());
    }

    #[test]
    fn test_each_host_writes_only_its_own_prefixes() {
        assert_eq!(
            Host::Archiver.writable_prefixes(),
            [
                "data/equity/",
                "records/journal/producer=archiver/",
                "records/logs/producer=archiver/"
            ]
        );
        assert_eq!(
            Host::Trader.writable_prefixes(),
            [
                "records/journal/producer=trader/",
                "records/logs/producer=trader/"
            ]
        );
        assert_eq!(
            Host::Researcher.writable_prefixes(),
            [
                "records/journal/producer=researcher/",
                "records/logs/producer=researcher/",
                "records/sources/producer=researcher/"
            ]
        );
    }

    #[test]
    fn test_a_note_is_keyed_by_its_run_under_its_source() {
        let key = NoteKey::new(
            SourceDigest::new(&"0a".repeat(32)).unwrap(),
            RunId::new(uuid::Uuid::from_u128(1)),
            NoteName::new("findings_v2.md").unwrap(),
        );
        assert_eq!(
            key.path(),
            "records/sources/producer=researcher/\
             sha256=0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a/\
             notes/run=00000000-0000-0000-0000-000000000001/findings_v2.md"
        );
        assert!(
            Host::Researcher
                .writable_prefixes()
                .iter()
                .any(|prefix| key.path().starts_with(prefix))
        );
        for raw in ["", ".hidden", "a/b", "..", "with space.md", "é.md"] {
            assert_eq!(
                NoteName::new(raw),
                Err(NoteNameRefusal::Malformed {
                    raw: raw.to_string()
                })
            );
        }
    }

    #[test]
    fn test_a_source_is_keyed_by_its_digest_under_the_researcher() {
        let key = SourceKey::new(SourceDigest::new(&"0a".repeat(32)).unwrap());
        assert_eq!(
            key.path(),
            "records/sources/producer=researcher/\
             sha256=0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a/source.json"
        );
        assert!(
            Host::Researcher
                .writable_prefixes()
                .iter()
                .any(|prefix| key.path().starts_with(prefix))
        );
    }

    #[test]
    fn test_a_service_is_one_safe_path_segment() {
        assert!(Service::new("archiver").is_ok());
        assert!(Service::new("laboratory_null-2").is_ok());
        for raw in ["", "Archiver", "2archiver", "a/b", "a=b", "a b"] {
            assert_eq!(
                Service::new(raw),
                Err(ServiceRefusal::Malformed {
                    raw: raw.to_string()
                }),
                "{raw}"
            );
        }
    }

    /// `key` moved to `to`'s session, within its own series.
    fn moved(key: &Key, to: &Key) -> Key {
        let session = to.session();
        match key.clone() {
            Key::Quotes(key) => Key::Quotes(ParsedKey { session, ..key }),
            Key::Trades(key) => Key::Trades(ParsedKey { session, ..key }),
            Key::Reference(key) => Key::Reference(ReferenceKey {
                as_of: session,
                ..key
            }),
            Key::RawReference(key) => Key::RawReference(ReferenceKey {
                as_of: session,
                ..key
            }),
            Key::RawQuotes { provider, .. } => Key::RawQuotes { provider, session },
            Key::RawTrades { provider, .. } => Key::RawTrades { provider, session },
            Key::Ticks(key) => Key::Ticks(TicksKey { session, ..key }),
            Key::Journal(key) => Key::Journal(JournalKey { session, ..key }),
            Key::Logs(key) => Key::Logs(LogsKey { session, ..key }),
        }
    }

    pub(crate) fn any_key() -> impl Strategy<Value = Key> {
        let provider = prop::sample::select(Provider::iter().collect::<Vec<_>>());
        let interval = prop::sample::select(BarInterval::iter().collect::<Vec<_>>());
        let table = prop::sample::select(ReferenceTable::iter().collect::<Vec<_>>());
        let host = prop::sample::select(Host::iter().collect::<Vec<_>>());
        let session = (0_i64..47_000).prop_map(|days| {
            SessionDate::from_date(
                NaiveDate::from_ymd_opt(1970, 1, 1).unwrap() + chrono::TimeDelta::days(days),
            )
        });
        let service = "[a-z][a-z0-9_-]{0,15}".prop_map(|raw| Service::new(&raw).unwrap());
        let kind = prop::sample::select(ParsedKind::iter().collect::<Vec<_>>());
        let tick_kind = prop::sample::select(TickKind::iter().collect::<Vec<_>>());
        let tick_provider = prop::sample::select(TickProvider::iter().collect::<Vec<_>>());
        prop_oneof![
            (kind, provider.clone(), interval.clone(), session.clone()).prop_map(
                |(kind, provider, interval, session)| match kind {
                    ParsedKind::Quotes => {
                        QuotesKey::new(provider, interval, session).into()
                    }
                    ParsedKind::Trades => {
                        TradesKey::new(provider, interval, session).into()
                    }
                }
            ),
            (provider.clone(), table.clone(), session.clone()).prop_map(
                |(provider, table, as_of)| ReferenceKey::new(provider, table, as_of).into()
            ),
            (provider.clone(), table, session.clone()).prop_map(|(provider, table, as_of)| {
                Key::RawReference(ReferenceKey::new(provider, table, as_of))
            }),
            (provider.clone(), session.clone())
                .prop_map(|(provider, session)| Key::RawQuotes { provider, session }),
            (provider, session.clone())
                .prop_map(|(provider, session)| Key::RawTrades { provider, session }),
            (tick_kind, tick_provider, session.clone()).prop_map(|(kind, provider, session)| {
                Key::Ticks(TicksKey::new(kind, provider, session))
            }),
            (host.clone(), session.clone())
                .prop_map(|(host, session)| JournalKey::new(host, session).into()),
            session
                .clone()
                .prop_map(|session| JournalKey::operator(session).into()),
            (host, service, session)
                .prop_map(|(host, service, session)| LogsKey::new(host, service, session).into()),
        ]
    }

    proptest! {
        /// A round trip makes `path` injective: two keys that shared a path would parse back to the same key.
        #[test]
        fn property_a_path_parses_back_to_its_key(key in any_key()) {
            prop_assert_eq!(key.path().parse::<Key>(), Ok(key));
        }

        /// A key serializes as its path string and deserializes back to itself.
        #[test]
        fn property_a_key_serializes_as_its_path(key in any_key()) {
            let json = serde_json::to_string(&key).unwrap();
            prop_assert_eq!(&json, &format!("\"{}\"", key.path()));
            prop_assert_eq!(serde_json::from_str::<Key>(&json).unwrap(), key);
        }

        #[test]
        fn property_each_key_is_written_in_its_class(key in any_key()) {
            let path = key.path();
            let deep = path.starts_with("data/equity/stage=raw/quotes/")
                || path.starts_with("data/equity/stage=raw/trades/")
                || path.starts_with("data/equity/stage=raw/reference/");
            let instant = path.starts_with("data/equity/stage=parsed/ticks/");
            let expected = match (deep, instant) {
                (true, _) => StorageClass::DeepArchive,
                (false, true) => StorageClass::GlacierInstantRetrieval,
                (false, false) => StorageClass::Standard,
            };
            prop_assert_eq!(key.storage_class(), expected, "{}", path);
        }

        #[test]
        fn property_a_path_lies_under_its_series(key in any_key()) {
            let path = key.path();
            let rest = path.strip_prefix(key.series().as_str());
            prop_assert!(rest.is_some(), "{} outside {}", path, key.series());
            prop_assert!(!rest.unwrap().contains("provider="), "{}", path);
            prop_assert_eq!(path.parse::<Key>().map(|parsed| parsed.session()), Ok(key.session()));
        }

        /// A listing under one series finds exactly one key's series, and never a neighbour's.
        #[test]
        fn property_two_keys_share_a_series_when_only_their_position_differs(
            first in any_key(),
            second in any_key(),
        ) {
            prop_assert_eq!(first.series() == second.series(), moved(&first, &second) == second);
            prop_assert_eq!(moved(&first, &second).series(), first.series());
        }

        #[test]
        fn property_only_the_writer_may_write_a_key(key in any_key()) {
            let path = key.path();
            for host in Host::iter() {
                let allowed = host
                    .writable_prefixes()
                    .iter()
                    .any(|prefix| path.starts_with(prefix));
                prop_assert_eq!(allowed, Producer::Host(host) == writer(&key), "{} {}", host, path);
            }
        }
    }
}
