//! The fold's inputs, each validated where it is built and stamped with the instant a decision may first read it.

use std::num::NonZeroU64;

use chrono::{DateTime, Utc};

use crate::common::market::{Price, Shares, Symbol};

/// Our own count of a name's events of one kind in the session, from 1, in tape order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventNumber(NonZeroU64);

impl EventNumber {
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    pub fn get(self) -> u64 {
        self.0.get()
    }

    /// The number after this one.
    pub fn next(self) -> Self {
        Self(
            self.0
                .checked_add(1)
                .expect("a session holds fewer than u64::MAX events"),
        )
    }
}

/// The trader's rule: a locked quote (bid equal to ask) is valid, and a crossed or one-sided quote leaves none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteSides {
    /// Its bid is not above its ask, which `QuoteUpdate::new` checks.
    TwoSided {
        bid: Price,
        ask: Price,
        bid_size: Shares,
        ask_size: Shares,
    },
    OneSided,
    Crossed {
        bid: Price,
        ask: Price,
    },
}

/// One top-of-book update for a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteUpdate {
    symbol: Symbol,
    known_at: DateTime<Utc>,
    venue_time: DateTime<Utc>,
    sides: QuoteSides,
}

/// Why an event was refused, with the values at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EventRefusal {
    #[error("known at {known_at}, before the venue's stamp {venue_time}")]
    ReceivedBeforeVenue {
        venue_time: DateTime<Utc>,
        known_at: DateTime<Utc>,
    },
    #[error("two-sided with the bid {bid} above the ask {ask}")]
    Crossed { bid: Price, ask: Price },
}

impl QuoteUpdate {
    pub fn new(
        symbol: Symbol,
        known_at: DateTime<Utc>,
        venue_time: DateTime<Utc>,
        sides: QuoteSides,
    ) -> Result<Self, EventRefusal> {
        if known_at < venue_time {
            return Err(EventRefusal::ReceivedBeforeVenue {
                venue_time,
                known_at,
            });
        }
        match sides {
            QuoteSides::TwoSided { bid, ask, .. } if bid > ask => {
                Err(EventRefusal::Crossed { bid, ask })
            }
            QuoteSides::TwoSided { .. } | QuoteSides::OneSided | QuoteSides::Crossed { .. } => {
                Ok(Self {
                    symbol,
                    known_at,
                    venue_time,
                    sides,
                })
            }
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The SIP's stamp, the instant a decision may first read the update.
    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn venue_time(&self) -> DateTime<Utc> {
        self.venue_time
    }

    pub fn sides(&self) -> QuoteSides {
        self.sides
    }
}
