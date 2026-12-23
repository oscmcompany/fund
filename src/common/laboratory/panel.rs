//! The panel a walk writes beside its sample: the clock it reads every traded member at, why a member had no row at
//! an instant, what a shard's panel tallied, and the cross-section a fit reads back at each instant.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use crate::common::cost::SignedBasisPoints;
use crate::common::fold::event::EventNumber;
use crate::common::laboratory::entry::Touch;
use crate::common::laboratory::forward::{ExitCauseKind, IndexUnquoted};
use crate::common::market::Symbol;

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

/// A read's key within its session: the name, the quote in force when it was read, and the instant it was read at.
pub type ReadKey = (Symbol, EventNumber, DateTime<Utc>);

/// One traded name read at a panel instant: the screen touch it was read at, its inputs in the design's feature order
/// with `None` where a feature had no value, its moves to the declared horizon, and how that horizon's exit was priced.
#[derive(Debug, Clone, PartialEq)]
pub struct PanelName {
    symbol: Symbol,
    touch: Touch,
    features: Box<[Option<f64>]>,
    raw: SignedBasisPoints,
    net: Result<SignedBasisPoints, IndexUnquoted>,
    cause: ExitCauseKind,
}

impl PanelName {
    pub fn new(
        symbol: Symbol,
        touch: Touch,
        features: Box<[Option<f64>]>,
        raw: SignedBasisPoints,
        net: Result<SignedBasisPoints, IndexUnquoted>,
        cause: ExitCauseKind,
    ) -> Self {
        Self {
            symbol,
            touch,
            features,
            raw,
            net,
            cause,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn touch(&self) -> Touch {
        self.touch
    }

    pub fn features(&self) -> &[Option<f64>] {
        &self.features
    }

    /// The mid's move from the read to the horizon (`raw`).
    pub fn raw(&self) -> SignedBasisPoints {
        self.raw
    }

    /// The move net of the index's over the same span (`net`), refused where the index had no quote.
    pub fn net(&self) -> Result<SignedBasisPoints, IndexUnquoted> {
        self.net
    }

    /// How the exit was priced (`cause`), so a fit can weight or drop a name halted through the close.
    pub fn cause(&self) -> ExitCauseKind {
        self.cause
    }
}

/// Every labeled traded name read at one panel instant, in symbol order.
#[derive(Debug, Clone, PartialEq)]
pub struct PanelInstant {
    at: DateTime<Utc>,
    names: Vec<PanelName>,
}

/// A name read twice at one instant, which no partition of names into shards writes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{symbol} was read twice at {at}")]
pub struct RepeatedName {
    pub symbol: Symbol,
    pub at: DateTime<Utc>,
}

impl PanelInstant {
    /// `reads` gathered by instant, in time order and each instant's names in symbol order.
    pub fn gathered(
        reads: impl IntoIterator<Item = (DateTime<Utc>, PanelName)>,
    ) -> Result<Vec<Self>, RepeatedName> {
        let mut instants: BTreeMap<DateTime<Utc>, BTreeMap<Symbol, PanelName>> = BTreeMap::new();
        for (at, name) in reads {
            let symbol = name.symbol.clone();
            if instants
                .entry(at)
                .or_default()
                .insert(symbol.clone(), name)
                .is_some()
            {
                return Err(RepeatedName { symbol, at });
            }
        }
        Ok(instants
            .into_iter()
            .map(|(at, names)| Self {
                at,
                names: names.into_values().collect(),
            })
            .collect())
    }

    pub fn at(&self) -> DateTime<Utc> {
        self.at
    }

    pub fn names(&self) -> &[PanelName] {
        &self.names
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::market::Price;

    fn name(symbol: &str, raw: f64) -> PanelName {
        PanelName::new(
            Symbol::new(symbol).unwrap(),
            Touch::new(
                Price::from_ticks(1_000).unwrap(),
                Price::from_ticks(1_002).unwrap(),
            )
            .unwrap(),
            Box::new([Some(raw), None]),
            SignedBasisPoints::new(raw).unwrap(),
            Err(IndexUnquoted),
            ExitCauseKind::Horizon,
        )
    }

    /// Reads arriving out of order gather by instant in time order with each instant's names in symbol order, and a
    /// name read twice at one instant is refused naming it, though the same name at two instants is not.
    #[test]
    fn test_reads_gather_by_instant_in_symbol_order_refusing_a_repeated_name() {
        let first = DateTime::from_timestamp(1_000, 0).unwrap();
        let second = DateTime::from_timestamp(2_000, 0).unwrap();
        let gathered = PanelInstant::gathered([
            (second, name("BBB", 4.0)),
            (first, name("CCC", 3.0)),
            (second, name("AAA", 2.0)),
            (first, name("BBB", 1.0)),
        ])
        .unwrap();
        type Read<'a> = (DateTime<Utc>, Vec<(&'a str, f64)>);
        let read: Vec<Read<'_>> = gathered
            .iter()
            .map(|instant| {
                (
                    instant.at(),
                    instant
                        .names()
                        .iter()
                        .map(|name| (name.symbol().as_str(), name.raw().value()))
                        .collect(),
                )
            })
            .collect();
        assert_eq!(
            read,
            [
                (first, vec![("BBB", 1.0), ("CCC", 3.0)]),
                (second, vec![("AAA", 2.0), ("BBB", 4.0)]),
            ]
        );
        assert_eq!(
            PanelInstant::gathered([(first, name("AAA", 1.0)), (first, name("AAA", 2.0))]),
            Err(RepeatedName {
                symbol: Symbol::new("AAA").unwrap(),
                at: first,
            })
        );
    }
}
