//! The panel a walk writes beside its sample: the clock it reads every traded member at, why a member had no row at
//! an instant, and what a shard's panel tallied.

use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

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
    /// The instants this clock reads at in a session of `hours`, each delayed by `read_delay` as a scheduled read is;
    /// the delay may carry the last instant to the close, where the fold refuses it and the walk tallies why.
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
    /// The quote in force was one-sided or crossed, so the name had no touch to read.
    InvalidQuote,
    /// A quote condition held the name halted at the instant.
    Halted,
    /// No firm quote or print for the halt rule's gap, which the rule reads as a halt.
    Silent,
    /// The quote in force or the instant fell outside the entry window.
    OutsideEntryWindow,
    /// The instant fell after the session's last read.
    AfterLastRead,
}

/// What a shard's walk wrote of the panel: nothing under an unwritten clock, or its rows and each refusal's count.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PanelTallies {
    /// The design's clock writes no panel.
    #[default]
    Unwritten,
    /// The panel rows written and each cause a member had no row at an instant, with its count.
    Written {
        rows: u64,
        refused: Vec<(PanelRefusal, u64)>,
    },
}
