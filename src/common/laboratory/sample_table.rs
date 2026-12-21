//! A session's sampled reads and their labels under one design, written once to the profile bucket's scratch and read
//! thereafter: the digest of everything that shapes the rows, the key it places them under, and the sidecar that
//! vouches for them.

use std::collections::BTreeMap;
use std::num::NonZeroU16;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::common::heal::FoldVersion;
use crate::common::storage::{ObjectKey, StorageClass};
use crate::common::time::SessionDate;

/// The version of the rows a walk writes for a design, raised by hand whenever a change to the fold, its features, the
/// labeler or the writers changes them, so every table written before it is keyed apart and rebuilt.
pub const WALK_OUTPUT_VERSION: WalkOutputVersion = WalkOutputVersion(NonZeroU16::MIN);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WalkOutputVersion(NonZeroU16);

/// Everything that shapes a session table's rows: the walk's output version, the ticks' fold version where their
/// partition stamps one, and the design's settings by name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDesign {
    walk: WalkOutputVersion,
    ticks: Option<FoldVersion>,
    settings: BTreeMap<String, String>,
}

impl TableDesign {
    pub fn new(
        ticks: Option<FoldVersion>,
        settings: impl IntoIterator<Item = (impl Into<String>, String)>,
    ) -> Self {
        Self {
            walk: WALK_OUTPUT_VERSION,
            ticks,
            settings: settings
                .into_iter()
                .map(|(name, value)| (name.into(), value))
                .collect(),
        }
    }

    /// The SHA-256 of the design's JSON, whose maps are ordered, so equal designs share one digest.
    pub fn digest(&self) -> DesignDigest {
        let encoded = serde_json::to_vec(self).expect("a design of strings always serializes");
        DesignDigest(
            Sha256::digest(encoded)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        )
    }
}

/// A design's digest in lowercase hexadecimal, which names the scratch prefix its tables sit under.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DesignDigest(String);

impl std::fmt::Display for DesignDigest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// One session's tables under one design digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableKey {
    digest: DesignDigest,
    session: SessionDate,
}

/// One file of a session's tables: a shard's sampled reads, a shard's horizon labels, or the sidecar written last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFile {
    Sample { shard: usize },
    Horizons { shard: usize },
    Sidecar,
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

    pub fn digest(&self) -> &DesignDigest {
        &self.digest
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn object(&self, file: TableFile) -> TableObject<'_> {
        TableObject { key: self, file }
    }
}

impl ObjectKey for TableObject<'_> {
    fn path(&self) -> String {
        let name = match self.file {
            TableFile::Sample { shard } => format!("shard={shard:03}/sample.parquet"),
            TableFile::Horizons { shard } => format!("shard={shard:03}/horizons.parquet"),
            TableFile::Sidecar => "sidecar.json".to_string(),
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

/// What a session's tables were built under and how many shards they hold, written after every shard so its presence
/// says the tables are whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sidecar {
    design: TableDesign,
    digest: DesignDigest,
    session: SessionDate,
    shards: usize,
    sample_rows: u64,
}

impl Sidecar {
    pub fn new(design: TableDesign, session: SessionDate, shards: usize, sample_rows: u64) -> Self {
        Self {
            digest: design.digest(),
            design,
            session,
            shards,
            sample_rows,
        }
    }

    pub fn shards(&self) -> usize {
        self.shards
    }

    pub fn sample_rows(&self) -> u64 {
        self.sample_rows
    }

    /// Whether the sidecar vouches for `key`'s tables under `design`: its stored digest, the digest of its stored design
    /// and the session all agree with what was asked, or the first that does not.
    pub fn vouches(&self, design: &TableDesign, key: &TableKey) -> Result<(), Mismatch> {
        let asked = design.digest();
        let recomputed = self.design.digest();
        match (
            self.digest == asked,
            recomputed == asked,
            self.session == key.session,
        ) {
            (true, true, true) => Ok(()),
            (false, _, _) => Err(Mismatch::Digest {
                asked,
                found: self.digest.clone(),
            }),
            (true, false, _) => Err(Mismatch::Design {
                asked,
                found: recomputed,
            }),
            (true, true, false) => Err(Mismatch::Session {
                asked: key.session,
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
    #[error("the sidecar is for session {found}, not {asked}")]
    Session {
        asked: SessionDate,
        found: SessionDate,
    },
}

/// How a session's tables were come by: read as stored, built where none were, or rebuilt over stored ones the
/// sidecar did not vouch for, or whose sidecar did not decode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "obtained")]
pub enum TableRead {
    Read,
    Built,
    Rebuilt { cause: Unvouched },
}

/// Why stored tables were rebuilt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum Unvouched {
    #[error(transparent)]
    Mismatch(Mismatch),
    #[error("the sidecar did not decode: {reason}")]
    Undecoded { reason: String },
    #[error("the sidecar names shard {shard}, which is missing")]
    MissingShard { shard: usize },
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2025, 12, day).unwrap())
    }

    fn design(seed: &str) -> TableDesign {
        TableDesign::new(
            None,
            [
                ("sample_seed", seed.to_string()),
                ("horizons", "30s,120s".to_string()),
            ],
        )
    }

    /// The digest is a function of the design alone, whatever order its settings were given in, and moves with any one.
    #[test]
    fn test_a_digest_names_the_design_and_nothing_else() {
        let reordered = TableDesign::new(
            None,
            [
                ("horizons", "30s,120s".to_string()),
                ("sample_seed", "7".to_string()),
            ],
        );
        assert_eq!(design("7").digest(), reordered.digest());
        assert_ne!(design("7").digest(), design("8").digest());
        assert_ne!(
            design("7").digest(),
            TableDesign::new(
                Some(FoldVersion::FIRST),
                [
                    ("sample_seed", "7".to_string()),
                    ("horizons", "30s,120s".to_string())
                ]
            )
            .digest()
        );
        assert_eq!(design("7").digest().to_string().len(), 64);
    }

    #[test]
    fn test_a_table_key_spells_its_scratch_paths() {
        let key = TableKey::new(DesignDigest("ab".repeat(32)), session(15));
        let prefix = format!(
            "scratch/samples/design={}/session=2025-12-15",
            "ab".repeat(32)
        );
        assert_eq!(
            key.object(TableFile::Sample { shard: 7 }).path(),
            format!("{prefix}/shard=007/sample.parquet")
        );
        assert_eq!(
            key.object(TableFile::Horizons { shard: 31 }).path(),
            format!("{prefix}/shard=031/horizons.parquet")
        );
        assert_eq!(
            key.object(TableFile::Sidecar).path(),
            format!("{prefix}/sidecar.json")
        );
    }

    /// A sidecar vouches only for its own design and session, and a stored design that no longer digests to its stored
    /// digest is refused rather than trusted by its label.
    #[test]
    fn test_a_sidecar_vouches_only_for_its_design_and_session() {
        let asked = design("7");
        let key = TableKey::new(asked.digest(), session(15));
        let sidecar = Sidecar::new(asked.clone(), session(15), 32, 10);
        assert_eq!(sidecar.vouches(&asked, &key), Ok(()));
        assert_eq!(
            sidecar.vouches(&design("8"), &key),
            Err(Mismatch::Digest {
                asked: design("8").digest(),
                found: asked.digest(),
            })
        );
        let other_day = TableKey::new(asked.digest(), session(16));
        assert_eq!(
            sidecar.vouches(&asked, &other_day),
            Err(Mismatch::Session {
                asked: session(16),
                found: session(15),
            })
        );
        let mut relabelled = serde_json::to_value(&sidecar).unwrap();
        relabelled["design"]["settings"]["sample_seed"] = serde_json::json!("8");
        let relabelled: Sidecar = serde_json::from_value(relabelled).unwrap();
        assert_eq!(
            relabelled.vouches(&asked, &key),
            Err(Mismatch::Design {
                asked: asked.digest(),
                found: design("8").digest(),
            })
        );
    }
}
