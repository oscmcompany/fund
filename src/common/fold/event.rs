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

#[cfg(test)]
mod tests {
    use chrono::{TimeDelta, TimeZone};

    use super::*;

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn price(ticks: i64) -> Price {
        Price::from_ticks(ticks).unwrap()
    }

    fn two_sided(bid: i64, ask: i64) -> QuoteSides {
        QuoteSides::TwoSided {
            bid: price(bid),
            ask: price(ask),
            bid_size: Shares::whole(1).unwrap(),
            ask_size: Shares::whole(2).unwrap(),
        }
    }

    fn update(
        known_at: i64,
        venue_time: i64,
        sides: QuoteSides,
    ) -> Result<QuoteUpdate, EventRefusal> {
        QuoteUpdate::new(
            Symbol::new("AAA").unwrap(),
            instant(known_at),
            instant(venue_time),
            sides,
        )
    }

    #[test]
    fn test_an_update_is_refused_receipt_before_its_venue_stamp_or_crossed_sides() {
        assert_eq!(
            update(0, 1, QuoteSides::OneSided),
            Err(EventRefusal::ReceivedBeforeVenue {
                venue_time: instant(1),
                known_at: instant(0)
            })
        );
        assert_eq!(
            update(0, 0, two_sided(10_000_001, 10_000_000)),
            Err(EventRefusal::Crossed {
                bid: price(10_000_001),
                ask: price(10_000_000)
            })
        );
    }

    #[test]
    fn test_an_update_is_accepted_at_both_boundaries_and_when_invalid_sides_are_declared() {
        let crossed = QuoteSides::Crossed {
            bid: price(10_000_001),
            ask: price(10_000_000),
        };
        for (known_at, venue_time, sides) in [
            (0, 0, two_sided(10_000_000, 10_000_000)),
            (5, 0, two_sided(10_000_000, 10_010_000)),
            (0, 0, QuoteSides::OneSided),
            (0, 0, crossed),
        ] {
            let accepted = update(known_at, venue_time, sides).unwrap();
            assert_eq!(
                (
                    accepted.symbol().as_str(),
                    accepted.known_at(),
                    accepted.venue_time(),
                    accepted.sides()
                ),
                ("AAA", instant(known_at), instant(venue_time), sides)
            );
        }
    }
}
