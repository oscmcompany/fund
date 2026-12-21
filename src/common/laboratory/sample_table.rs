//! A session's sampled reads and their labels under one design, written once to the profile bucket's scratch and read
//! thereafter: the typed design whose digest keys them, the generation each build writes, the sidecar that names the
//! generation it vouches for, and the pure judgment of what a fetch found.

use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::common::fold::read::{Feature, Unmeasured};
use crate::common::fold::timing::PointInTime;
use crate::common::heal::FoldVersion;
use crate::common::laboratory::forward::{ForwardHorizons, HaltRule};
use crate::common::laboratory::sample::{SampleDesign, Stratum};
use crate::common::market::Symbol;
use crate::common::storage::{ObjectKey, StorageClass};
use crate::common::time::SessionDate;

/// The version of the rows a walk writes for a design, raised by hand whenever a change to the fold, its features, the
/// labeler or the writers changes them, so every table written before it is keyed apart and rebuilt.
pub const WALK_OUTPUT_VERSION: WalkOutputVersion =
    WalkOutputVersion(NonZeroU16::new(2).expect("non-zero"));

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WalkOutputVersion(NonZeroU16);

/// How a session's names are split into shards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ShardPartition {
    /// Contiguous alphabetical ranges, the first shards one name longer when the names do not divide evenly.
    AlphabeticalRanges,
}

/// Why a session's names were not split.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PartitionRefusal {
    #[error("{names} names cannot fill {shards} shards")]
    TooFewNames { names: usize, shards: NonZeroUsize },
}

impl ShardPartition {
    /// `names` split into exactly `shards` non-empty shards, each sorted.
    pub fn split(
        self,
        mut names: Vec<Symbol>,
        shards: NonZeroUsize,
    ) -> Result<Vec<Vec<Symbol>>, PartitionRefusal> {
        match self {
            Self::AlphabeticalRanges => {
                names.sort();
                names.dedup();
                if names.len() < shards.get() {
                    return Err(PartitionRefusal::TooFewNames {
                        names: names.len(),
                        shards,
                    });
                }
                let (size, longer) = (names.len() / shards.get(), names.len() % shards.get());
                let mut rest = names.into_iter();
                Ok((0..shards.get())
                    .map(|index| {
                        rest.by_ref()
                            .take(size + usize::from(index < longer))
                            .collect()
                    })
                    .collect())
            }
        }
    }
}

/// Whether a design writes the panel beside its sample, every traded member read at each instant of a clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelClock {
    /// Only the sample and its labels are written.
    Unwritten,
    /// Read at each whole multiple of `seconds` after the open and before the close, plus the read delay.
    Every { seconds: NonZeroU32 },
}

impl PanelClock {
    /// The instants this clock reads at in a session of `hours`, each delayed by `read_delay` as a scheduled read is.
    pub fn instants(
        self,
        hours: (DateTime<Utc>, DateTime<Utc>),
        read_delay: TimeDelta,
    ) -> Vec<DateTime<Utc>> {
        let (open, close) = hours;
        match self {
            Self::Unwritten => Vec::new(),
            Self::Every { seconds } => (1..)
                .map(|multiple| open + TimeDelta::seconds(i64::from(seconds.get()) * multiple))
                .take_while(|tick| *tick < close)
                .map(|tick| tick + read_delay)
                .collect(),
        }
    }
}

/// Why a traded member had no panel row at a clock instant, which the walk tallies and never writes as zeros.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelRefusal {
    /// The name had held no valid quote by the instant.
    Unquoted,
    /// A quote condition held the name halted at the instant.
    Halted,
    /// No firm quote or print for the halt rule's gap, which the rule reads as a halt.
    Silent,
    /// The quote in force or the instant fell outside the entry window.
    OutsideEntryWindow,
    /// The instant fell after the session's last read.
    AfterLastRead,
}

/// Everything that shapes a session table's rows: the walk's output version, the ticks' fold version where their
/// partition stamps one, each typed input of the walk, the panel's clock, how many shards and how names are split into
/// them, and a study's own knobs by name.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TableDesign {
    walk: WalkOutputVersion,
    ticks: Option<FoldVersion>,
    point_in_time: PointInTime,
    horizons: ForwardHorizons,
    sample: SampleDesign,
    panel: PanelClock,
    #[serde(serialize_with = "columns")]
    features: Vec<Feature>,
    halts: HaltRule,
    shards: NonZeroUsize,
    partition: ShardPartition,
    extra: BTreeMap<String, String>,
}

/// Each feature by its column name, the spelling its sample column carries.
fn columns<S: serde::Serializer>(features: &[Feature], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(features.iter().map(|feature| feature.column()))
}

impl TableDesign {
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one input that shapes the rows"
    )]
    pub fn new(
        ticks: Option<FoldVersion>,
        point_in_time: PointInTime,
        horizons: ForwardHorizons,
        sample: SampleDesign,
        panel: PanelClock,
        features: Vec<Feature>,
        halts: HaltRule,
        shards: NonZeroUsize,
        partition: ShardPartition,
        extra: impl IntoIterator<Item = (impl Into<String>, String)>,
    ) -> Self {
        Self {
            walk: WALK_OUTPUT_VERSION,
            ticks,
            point_in_time,
            horizons,
            sample,
            panel,
            features,
            halts,
            shards,
            partition,
            extra: extra
                .into_iter()
                .map(|(name, value)| (name.into(), value))
                .collect(),
        }
    }

    pub fn point_in_time(&self) -> PointInTime {
        self.point_in_time
    }

    pub fn horizons(&self) -> &ForwardHorizons {
        &self.horizons
    }

    pub fn sample(&self) -> &SampleDesign {
        &self.sample
    }

    pub fn panel(&self) -> PanelClock {
        self.panel
    }

    pub fn features(&self) -> &[Feature] {
        &self.features
    }

    pub fn halts(&self) -> HaltRule {
        self.halts
    }

    pub fn shards(&self) -> NonZeroUsize {
        self.shards
    }

    pub fn partition(&self) -> ShardPartition {
        self.partition
    }

    /// The design as JSON with every map's keys sorted, the form its digest is taken over and a sidecar stores.
    pub fn canonical(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("a design always serializes")
    }

    /// The SHA-256 of the canonical JSON in lowercase hexadecimal, so equal designs share one digest.
    pub fn digest(&self) -> DesignDigest {
        DesignDigest::of(&self.canonical())
    }
}

/// A design's digest in lowercase hexadecimal, which names the scratch prefix its tables sit under.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DesignDigest(String);

impl DesignDigest {
    fn of(canonical: &serde_json::Value) -> Self {
        let encoded = serde_json::to_vec(canonical).expect("a JSON value always serializes");
        Self(
            Sha256::digest(encoded)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        )
    }
}

impl std::fmt::Display for DesignDigest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// One build of a session's tables, so each build's shards sit apart and a sidecar names the one it vouches for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BuildId(Uuid);

impl BuildId {
    /// The caller draws the id, since randomness is an effect.
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }
}

impl std::fmt::Display for BuildId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// One session's tables under one design digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableKey {
    digest: DesignDigest,
    session: SessionDate,
}

/// One file of a session's tables: the sidecar, or a shard's sampled reads, panel reads or either's horizon labels
/// under its build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFile {
    Sidecar,
    Sample { build: BuildId, shard: usize },
    Horizons { build: BuildId, shard: usize },
    Panel { build: BuildId, shard: usize },
    PanelHorizons { build: BuildId, shard: usize },
}

/// One object of a session's tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableObject<'a> {
    key: &'a TableKey,
    file: TableFile,
}

impl TableKey {
    pub fn new(digest: DesignDigest, session: SessionDate) -> Self {
        Self { digest, session }
    }

    pub fn object(&self, file: TableFile) -> TableObject<'_> {
        TableObject { key: self, file }
    }
}

impl ObjectKey for TableObject<'_> {
    fn path(&self) -> String {
        let name = match self.file {
            TableFile::Sidecar => "sidecar.json".to_string(),
            TableFile::Sample { build, shard } => {
                format!("build={build}/shard={shard:03}/sample.parquet")
            }
            TableFile::Horizons { build, shard } => {
                format!("build={build}/shard={shard:03}/horizons.parquet")
            }
            TableFile::Panel { build, shard } => {
                format!("build={build}/shard={shard:03}/panel.parquet")
            }
            TableFile::PanelHorizons { build, shard } => {
                format!("build={build}/shard={shard:03}/panel_horizons.parquet")
            }
        };
        format!(
            "scratch/samples/design={}/session={}/{name}",
            self.key.digest,
            self.key.session.date()
        )
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::Standard
    }
}

/// What a shard's walk tallied besides the rows it wrote, so a table read back reports what a fresh walk did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalkTallies {
    reads: u64,
    sample_rows: u64,
    spanning: u64,
    strata: Vec<(Stratum, u64)>,
    /// Each feature by its column name, why it was unmeasured, and how often.
    unmeasured: Vec<(String, Unmeasured, u64)>,
    /// The panel rows written, zero where none were or the sidecar predates the panel.
    #[serde(default)]
    panel_rows: u64,
    /// Each cause a member had no panel row at an instant, and how often.
    #[serde(default)]
    panel_refused: Vec<(PanelRefusal, u64)>,
}

impl WalkTallies {
    pub fn new(
        reads: u64,
        sample_rows: u64,
        spanning: u64,
        strata: impl IntoIterator<Item = (Stratum, u64)>,
        unmeasured: impl IntoIterator<Item = (Feature, Unmeasured, u64)>,
    ) -> Self {
        Self {
            reads,
            sample_rows,
            spanning,
            strata: strata.into_iter().collect(),
            unmeasured: unmeasured
                .into_iter()
                .map(|(feature, cause, count)| (feature.column(), cause, count))
                .collect(),
            panel_rows: 0,
            panel_refused: Vec::new(),
        }
    }

    /// These tallies with the panel rows a walk wrote and each cause it refused a member's row.
    pub fn with_panel(
        self,
        rows: u64,
        refused: impl IntoIterator<Item = (PanelRefusal, u64)>,
    ) -> Self {
        Self {
            panel_rows: rows,
            panel_refused: refused.into_iter().collect(),
            ..self
        }
    }

    pub fn reads(&self) -> u64 {
        self.reads
    }

    pub fn sample_rows(&self) -> u64 {
        self.sample_rows
    }

    pub fn spanning(&self) -> u64 {
        self.spanning
    }

    pub fn strata(&self) -> &[(Stratum, u64)] {
        &self.strata
    }

    pub fn unmeasured(&self) -> &[(String, Unmeasured, u64)] {
        &self.unmeasured
    }

    pub fn panel_rows(&self) -> u64 {
        self.panel_rows
    }

    pub fn panel_refused(&self) -> &[(PanelRefusal, u64)] {
        &self.panel_refused
    }
}

/// A shard's panel reads and their horizon labels, each one Parquet file, or none under a design that writes none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardPanel {
    Unwritten,
    Written { rows: Vec<u8>, horizons: Vec<u8> },
}

/// One shard's sampled reads, horizon labels and panel, each a Parquet file, with what its walk tallied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardTables {
    sample: Vec<u8>,
    horizons: Vec<u8>,
    panel: ShardPanel,
    tallies: WalkTallies,
}

impl ShardTables {
    pub fn new(
        sample: Vec<u8>,
        horizons: Vec<u8>,
        panel: ShardPanel,
        tallies: WalkTallies,
    ) -> Self {
        Self {
            sample,
            horizons,
            panel,
            tallies,
        }
    }

    pub fn panel(&self) -> &ShardPanel {
        &self.panel
    }

    pub fn sample(&self) -> &[u8] {
        &self.sample
    }

    pub fn horizons(&self) -> &[u8] {
        &self.horizons
    }

    pub fn tallies(&self) -> &WalkTallies {
        &self.tallies
    }
}

/// A session's tables in shard order, stamped with the digest of the design and the session they were walked under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionTables {
    digest: DesignDigest,
    session: SessionDate,
    shards: Vec<ShardTables>,
}

impl SessionTables {
    pub fn new(digest: DesignDigest, session: SessionDate, shards: Vec<ShardTables>) -> Self {
        Self {
            digest,
            session,
            shards,
        }
    }

    pub fn digest(&self) -> &DesignDigest {
        &self.digest
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn shards(&self) -> &[ShardTables] {
        &self.shards
    }

    /// The rows every shard sampled.
    pub fn sample_rows(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.tallies.sample_rows)
            .sum()
    }

    /// The panel rows every shard wrote.
    pub fn panel_rows(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.tallies.panel_rows)
            .sum()
    }
}

/// What a session's tables were built under, the generation whose shards it vouches for, and each shard's tallies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sidecar {
    digest: DesignDigest,
    /// The design's canonical JSON, kept so its digest can be taken again rather than trusted by label.
    design: serde_json::Value,
    session: SessionDate,
    build: BuildId,
    /// Each shard's tallies in shard order, so their count is the generation's shard count.
    tallies: Vec<WalkTallies>,
}

impl Sidecar {
    /// The sidecar for `tables` under `design` built as `build`, or `None` when they hold no shard.
    pub fn new(design: &TableDesign, build: BuildId, tables: &SessionTables) -> Option<Self> {
        NonZeroUsize::new(tables.shards.len())?;
        Some(Self {
            digest: design.digest(),
            design: design.canonical(),
            session: tables.session,
            build,
            tallies: tables
                .shards
                .iter()
                .map(|shard| shard.tallies.clone())
                .collect(),
        })
    }

    pub fn build(&self) -> BuildId {
        self.build
    }

    pub fn shards(&self) -> usize {
        self.tallies.len()
    }

    /// Whether the sidecar vouches for `session`'s tables under `design`: its stored digest, the digest of its stored
    /// design, its shard count and its session all agree with what was asked, or the first that does not.
    pub fn vouches(&self, design: &TableDesign, session: SessionDate) -> Result<(), Mismatch> {
        let asked = design.digest();
        let recomputed = DesignDigest::of(&self.design);
        match (
            self.digest == asked,
            recomputed == asked,
            self.shards() == design.shards.get(),
            self.session == session,
        ) {
            (true, true, true, true) => Ok(()),
            (false, _, _, _) => Err(Mismatch::Digest {
                asked,
                found: self.digest.clone(),
            }),
            (true, false, _, _) => Err(Mismatch::Design {
                asked,
                found: recomputed,
            }),
            (true, true, false, _) => Err(Mismatch::Shards {
                asked: design.shards,
                found: self.shards(),
            }),
            (true, true, true, false) => Err(Mismatch::Session {
                asked: session,
                found: self.session,
            }),
        }
    }
}

/// Why stored tables were not read as the design asked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum Mismatch {
    #[error("the sidecar's digest {found} is not the {asked} asked for")]
    Digest {
        asked: DesignDigest,
        found: DesignDigest,
    },
    #[error("the sidecar's design digests to {found}, not the {asked} asked for")]
    Design {
        asked: DesignDigest,
        found: DesignDigest,
    },
    #[error("the sidecar holds {found} shards, not the {asked} asked for")]
    Shards { asked: NonZeroUsize, found: usize },
    #[error("the sidecar is for session {found}, not {asked}")]
    Session {
        asked: SessionDate,
        found: SessionDate,
    },
}

/// Why stored tables were rebuilt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum Unvouched {
    #[error(transparent)]
    Mismatch(Mismatch),
    #[error("the sidecar did not decode: {reason}")]
    Undecoded { reason: String },
    #[error("the sidecar's generation is missing shard {shard}")]
    MissingShard { shard: usize },
}

/// What a sidecar read from the bucket says of a session's tables under a design.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Judged {
    Absent,
    Unvouched(Unvouched),
    Vouched(Sidecar),
}

/// The sidecar's bytes, if any, judged against `design` and `session`.
pub fn judge(encoded: Option<&[u8]>, design: &TableDesign, session: SessionDate) -> Judged {
    let Some(encoded) = encoded else {
        return Judged::Absent;
    };
    let sidecar: Sidecar = match serde_json::from_slice(encoded) {
        Ok(sidecar) => sidecar,
        Err(error) => {
            return Judged::Unvouched(Unvouched::Undecoded {
                reason: error.to_string(),
            });
        }
    };
    match sidecar.vouches(design, session) {
        Ok(()) => Judged::Vouched(sidecar),
        Err(mismatch) => Judged::Unvouched(Unvouched::Mismatch(mismatch)),
    }
}

/// A shard's objects as fetched, each `None` where it was missing or, for the panel's, not fetched.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FetchedShard {
    pub sample: Option<Vec<u8>>,
    pub horizons: Option<Vec<u8>>,
    pub panel: Option<Vec<u8>>,
    pub panel_horizons: Option<Vec<u8>>,
}

/// A vouched sidecar's tables from each of its shards' objects, or the first shard missing one that `clock` writes.
pub fn assemble(
    sidecar: Sidecar,
    clock: PanelClock,
    shards: Vec<FetchedShard>,
) -> Result<SessionTables, Unvouched> {
    let mut stored = shards.into_iter();
    let mut assembled = Vec::with_capacity(sidecar.shards());
    for (shard, tallies) in sidecar.tallies.into_iter().enumerate() {
        let missing = Unvouched::MissingShard { shard };
        let fetched = stored.next().ok_or(missing.clone())?;
        let (Some(sample), Some(horizons)) = (fetched.sample, fetched.horizons) else {
            return Err(missing);
        };
        let panel = match (clock, fetched.panel, fetched.panel_horizons) {
            (PanelClock::Unwritten, _, _) => ShardPanel::Unwritten,
            (PanelClock::Every { .. }, Some(rows), Some(horizons)) => {
                ShardPanel::Written { rows, horizons }
            }
            (PanelClock::Every { .. }, None, _) | (PanelClock::Every { .. }, _, None) => {
                return Err(missing);
            }
        };
        assembled.push(ShardTables::new(sample, horizons, panel, tallies));
    }
    Ok(SessionTables::new(
        sidecar.digest,
        sidecar.session,
        assembled,
    ))
}

/// What a fetch found of a session's tables.
#[derive(Debug)]
pub enum Fetched {
    Absent,
    Vouched(SessionTables),
    Unvouched(Unvouched),
}

/// How a session's tables were come by: read as stored, built where none were, or rebuilt over stored ones the
/// sidecar did not vouch for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "obtained")]
pub enum TableRead {
    Read,
    Built,
    Rebuilt { cause: Unvouched },
}

/// What to do with what a fetch found: use the stored tables, or build them and record why.
#[derive(Debug)]
pub enum Plan {
    Use(SessionTables),
    Build(TableRead),
}

pub fn plan(fetched: Fetched) -> Plan {
    match fetched {
        Fetched::Vouched(tables) => Plan::Use(tables),
        Fetched::Absent => Plan::Build(TableRead::Built),
        Fetched::Unvouched(cause) => Plan::Build(TableRead::Rebuilt { cause }),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::NonZeroU32;

    use chrono::NaiveDate;

    use super::*;
    use crate::common::fold::halt::HaltSpan;
    use crate::common::fold::timing::{EntryWindow, Horizon, KnownAtSource, ReadDelay};
    use crate::common::laboratory::sample::{InclusionRate, SampleSeed, SpikeFloor};

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2025, 12, day).unwrap())
    }

    fn shards(count: usize) -> NonZeroUsize {
        NonZeroUsize::new(count).unwrap()
    }

    fn point_in_time(milliseconds: u32) -> PointInTime {
        PointInTime::new(
            ReadDelay::from_milliseconds(milliseconds),
            EntryWindow::new(0, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        )
    }

    fn horizons(seconds: u32) -> ForwardHorizons {
        ForwardHorizons::from_seconds(BTreeSet::from([NonZeroU32::new(seconds).unwrap()]))
    }

    fn sample(seed: u32) -> SampleDesign {
        SampleDesign::new(
            SampleSeed::new(seed),
            SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
            InclusionRate::ALL,
        )
    }

    fn halts(seconds: i64) -> HaltRule {
        HaltRule::Conditions {
            unresumed_pause: HaltSpan::new(chrono::TimeDelta::seconds(seconds)).unwrap(),
        }
    }

    /// The design every test varies one input of.
    fn design() -> TableDesign {
        TableDesign::new(
            None,
            point_in_time(1_000),
            horizons(30),
            sample(7),
            PanelClock::Unwritten,
            vec![Feature::QuoteImbalance],
            halts(60),
            shards(3),
            ShardPartition::AlphabeticalRanges,
            [("universe", "top 100".to_string())],
        )
    }

    fn tables(day: u32, count: usize) -> SessionTables {
        SessionTables::new(
            design().digest(),
            session(day),
            (0..count)
                .map(|shard| {
                    let marker = u8::try_from(shard).unwrap();
                    ShardTables::new(
                        vec![marker, 1],
                        vec![marker, 2],
                        ShardPanel::Unwritten,
                        WalkTallies::new(
                            10,
                            4,
                            1,
                            [(Stratum::Quiet, 4)],
                            [(Feature::QuoteImbalance, Unmeasured::ZeroDenominator, 2)],
                        ),
                    )
                })
                .collect(),
        )
    }

    fn build() -> BuildId {
        BuildId::new(Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef))
    }

    fn sidecar_for(design: &TableDesign, tables: &SessionTables) -> Sidecar {
        Sidecar::new(design, build(), tables).unwrap()
    }

    /// The digest is pinned: a different encoding, hash or field name would re-key every stored table.
    #[test]
    fn test_the_digest_is_pinned_to_its_literal() {
        assert_eq!(
            design().digest().to_string(),
            "2062abee26e6899ef6ffecc55752dbae5d21ef653a11d41bebd760c93a93ca94"
        );
    }

    /// Every typed input, the walk's version, the ticks' fold version, the panel's clock and a study's knob each move the
    /// digest.
    #[test]
    fn test_each_input_moves_the_digest() {
        let base = design().digest();
        let varied = [
            TableDesign {
                walk: WalkOutputVersion(NonZeroU16::new(3).unwrap()),
                ..design()
            },
            TableDesign {
                ticks: Some(FoldVersion::FIRST),
                ..design()
            },
            TableDesign {
                point_in_time: point_in_time(2_000),
                ..design()
            },
            TableDesign {
                horizons: horizons(120),
                ..design()
            },
            TableDesign {
                sample: sample(8),
                ..design()
            },
            TableDesign {
                panel: PanelClock::Every {
                    seconds: NonZeroU32::new(30).unwrap(),
                },
                ..design()
            },
            TableDesign {
                features: vec![Feature::QuoteImbalance, Feature::QuoteImbalance],
                ..design()
            },
            TableDesign {
                halts: halts(120),
                ..design()
            },
            TableDesign {
                shards: shards(4),
                ..design()
            },
            TableDesign {
                extra: BTreeMap::from([("universe".to_string(), "top 200".to_string())]),
                ..design()
            },
        ];
        let digests: BTreeSet<DesignDigest> = varied.iter().map(TableDesign::digest).collect();
        assert_eq!(digests.len(), 10);
        assert!(!digests.contains(&base));
    }

    #[test]
    fn test_a_table_key_spells_its_scratch_paths() {
        let key = TableKey::new(DesignDigest("ab".repeat(32)), session(15));
        let prefix = format!(
            "scratch/samples/design={}/session=2025-12-15",
            "ab".repeat(32)
        );
        let generation = format!("{prefix}/build=01234567-89ab-cdef-0123-456789abcdef");
        assert_eq!(
            key.object(TableFile::Sample {
                build: build(),
                shard: 7
            })
            .path(),
            format!("{generation}/shard=007/sample.parquet")
        );
        assert_eq!(
            key.object(TableFile::Horizons {
                build: build(),
                shard: 31
            })
            .path(),
            format!("{generation}/shard=031/horizons.parquet")
        );
        assert_eq!(
            key.object(TableFile::Panel {
                build: build(),
                shard: 2
            })
            .path(),
            format!("{generation}/shard=002/panel.parquet")
        );
        assert_eq!(
            key.object(TableFile::PanelHorizons {
                build: build(),
                shard: 2
            })
            .path(),
            format!("{generation}/shard=002/panel_horizons.parquet")
        );
        assert_eq!(
            key.object(TableFile::Sidecar).path(),
            format!("{prefix}/sidecar.json")
        );
    }

    /// Names split into exactly the shards asked, the first one longer, sorted and de-duplicated; too few are refused.
    #[test]
    fn test_alphabetical_ranges_fill_every_shard() {
        let names = ["E", "A", "D", "B", "C", "A"]
            .map(|name| Symbol::new(name).unwrap())
            .to_vec();
        let split = ShardPartition::AlphabeticalRanges
            .split(names.clone(), shards(2))
            .unwrap();
        let spelled: Vec<Vec<&str>> = split
            .iter()
            .map(|shard| shard.iter().map(Symbol::as_str).collect())
            .collect();
        assert_eq!(spelled, [vec!["A", "B", "C"], vec!["D", "E"]]);
        assert_eq!(
            ShardPartition::AlphabeticalRanges.split(names, shards(6)),
            Err(PartitionRefusal::TooFewNames {
                names: 5,
                shards: shards(6)
            })
        );
    }

    /// A sidecar vouches only for its own design, shard count and session, the digest checked first, and a stored
    /// design that no longer digests to its stored digest is refused rather than trusted by its label.
    #[test]
    fn test_a_sidecar_vouches_only_for_its_design_and_session() {
        let asked = design();
        let sidecar = sidecar_for(&asked, &tables(15, 3));
        assert_eq!(sidecar.vouches(&asked, session(15)), Ok(()));
        let other = TableDesign {
            sample: sample(8),
            ..design()
        };
        assert_eq!(
            sidecar.vouches(&other, session(16)),
            Err(Mismatch::Digest {
                asked: other.digest(),
                found: asked.digest(),
            })
        );
        assert_eq!(
            sidecar.vouches(&asked, session(16)),
            Err(Mismatch::Session {
                asked: session(16),
                found: session(15),
            })
        );
        let mut relabelled = serde_json::to_value(&sidecar).unwrap();
        relabelled["design"]["sample"]["seed"] = serde_json::json!(8);
        let relabelled: Sidecar = serde_json::from_value(relabelled).unwrap();
        assert!(matches!(
            relabelled.vouches(&asked, session(15)),
            Err(Mismatch::Design { .. })
        ));
    }

    /// A sidecar for two shards does not vouch for a design asking three, though both carry the same digest.
    #[test]
    fn test_a_sidecar_with_another_shard_count_is_refused() {
        let asked = design();
        let two = sidecar_for(&asked, &tables(15, 2));
        assert_eq!(
            two.vouches(&asked, session(15)),
            Err(Mismatch::Shards {
                asked: shards(3),
                found: 2,
            })
        );
    }

    /// No sidecar is absent, undecodable bytes are unvouched with the reason, a foreign design's sidecar is unvouched
    /// as a mismatch, and the sidecar `Sidecar::new` encodes is vouched for.
    #[test]
    fn test_judge_reads_each_kind_of_sidecar() {
        let asked = design();
        assert_eq!(judge(None, &asked, session(15)), Judged::Absent);
        assert!(matches!(
            judge(Some(b"{"), &asked, session(15)),
            Judged::Unvouched(Unvouched::Undecoded { .. })
        ));
        let foreign = TableDesign {
            sample: sample(8),
            ..design()
        };
        let encoded = serde_json::to_vec(&sidecar_for(&foreign, &tables(15, 3))).unwrap();
        assert_eq!(
            judge(Some(&encoded), &asked, session(15)),
            Judged::Unvouched(Unvouched::Mismatch(Mismatch::Digest {
                asked: asked.digest(),
                found: foreign.digest(),
            }))
        );
        let sidecar = sidecar_for(&asked, &tables(15, 3));
        let encoded = serde_json::to_vec(&sidecar).unwrap();
        assert_eq!(
            judge(Some(&encoded), &asked, session(15)),
            Judged::Vouched(sidecar)
        );
    }

    /// A vouched sidecar's shards assemble whole with their tallies, and a shard missing its sample or its horizons is
    /// named.
    #[test]
    fn test_assemble_names_the_first_missing_shard() {
        let stored = tables(15, 3);
        let sidecar = sidecar_for(&design(), &stored);
        let bytes = |shard: &ShardTables| FetchedShard {
            sample: Some(shard.sample.clone()),
            horizons: Some(shard.horizons.clone()),
            ..FetchedShard::default()
        };
        let whole: Vec<_> = stored.shards.iter().map(bytes).collect();
        let unwritten = PanelClock::Unwritten;
        assert_eq!(
            assemble(sidecar.clone(), unwritten, whole.clone()),
            Ok(stored.clone())
        );
        assert_eq!(stored.sample_rows(), 12);
        let mut no_sample = whole.clone();
        no_sample[1].sample = None;
        assert_eq!(
            assemble(sidecar.clone(), unwritten, no_sample),
            Err(Unvouched::MissingShard { shard: 1 })
        );
        let mut no_horizons = whole;
        no_horizons[0].horizons = None;
        assert_eq!(
            assemble(sidecar, unwritten, no_horizons),
            Err(Unvouched::MissingShard { shard: 0 })
        );
    }

    /// Vouched tables are used, absent ones built and unvouched ones rebuilt with their cause.
    #[test]
    fn test_plan_uses_or_builds_by_what_was_fetched() {
        assert!(matches!(
            plan(Fetched::Vouched(tables(15, 1))),
            Plan::Use(used) if used == tables(15, 1)
        ));
        assert!(matches!(
            plan(Fetched::Absent),
            Plan::Build(TableRead::Built)
        ));
        let cause = Unvouched::MissingShard { shard: 2 };
        assert!(matches!(
            plan(Fetched::Unvouched(cause.clone())),
            Plan::Build(TableRead::Rebuilt { cause: rebuilt }) if rebuilt == cause
        ));
    }

    fn hours(open: (u32, u32), close: (u32, u32)) -> (DateTime<Utc>, DateTime<Utc>) {
        use crate::common::time::calendar::TradingSession;
        let at = |(hour, minute)| chrono::NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(session(15), at(open), at(close))
            .unwrap()
            .hours()
    }

    /// A 30-second clock lands 779 times in a full session and 419 in a 13:00 close, each instant a whole multiple
    /// after the open plus the read delay and strictly before the close; an unwritten panel lands nowhere.
    #[test]
    fn test_a_panel_clock_lands_inside_the_session() {
        let every = PanelClock::Every {
            seconds: NonZeroU32::new(30).unwrap(),
        };
        let delay = TimeDelta::milliseconds(1_000);
        let full = hours((9, 30), (16, 0));
        let instants = every.instants(full, delay);
        assert_eq!(instants.len(), 779);
        assert_eq!(instants[0], full.0 + TimeDelta::seconds(31));
        assert_eq!(instants[778], full.1 - TimeDelta::seconds(29));
        assert!(
            instants
                .windows(2)
                .all(|pair| pair[1] - pair[0] == TimeDelta::seconds(30))
        );
        assert_eq!(every.instants(hours((9, 30), (13, 0)), delay).len(), 419);
        assert!(PanelClock::Unwritten.instants(full, delay).is_empty());
    }

    /// A sidecar stored before the panel existed decodes with no panel rows and no refusals.
    #[test]
    fn test_a_sidecar_without_panel_tallies_decodes() {
        let mut encoded = serde_json::to_value(sidecar_for(&design(), &tables(15, 1))).unwrap();
        for tallies in encoded["tallies"].as_array_mut().unwrap() {
            let tallies = tallies.as_object_mut().unwrap();
            assert!(tallies.remove("panel_rows").is_some());
            assert!(tallies.remove("panel_refused").is_some());
        }
        let decoded: Sidecar = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.tallies[0].panel_rows(), 0);
        assert_eq!(decoded.tallies[0].panel_refused(), []);
        assert_eq!(decoded.tallies[0].sample_rows(), 4);
    }

    /// Under a written clock a shard assembles with its panel and is missing without either panel object; under an
    /// unwritten clock panel objects are not read.
    #[test]
    fn test_assemble_requires_the_panel_its_clock_writes() {
        let every = PanelClock::Every {
            seconds: NonZeroU32::new(30).unwrap(),
        };
        let stored = tables(15, 1);
        let sidecar = sidecar_for(&design(), &stored);
        let whole = FetchedShard {
            sample: Some(vec![0, 1]),
            horizons: Some(vec![0, 2]),
            panel: Some(vec![0, 3]),
            panel_horizons: Some(vec![0, 4]),
        };
        let assembled = assemble(sidecar.clone(), every, vec![whole.clone()]).unwrap();
        assert_eq!(
            assembled.shards()[0].panel(),
            &ShardPanel::Written {
                rows: vec![0, 3],
                horizons: vec![0, 4]
            }
        );
        assert_eq!(
            assemble(sidecar.clone(), PanelClock::Unwritten, vec![whole.clone()]),
            Ok(stored)
        );
        for missing in [
            FetchedShard {
                panel: None,
                ..whole.clone()
            },
            FetchedShard {
                panel_horizons: None,
                ..whole
            },
        ] {
            assert_eq!(
                assemble(sidecar.clone(), every, vec![missing]),
                Err(Unvouched::MissingShard { shard: 0 })
            );
        }
    }
}
