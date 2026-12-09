//! The fold's inputs, each validated where it is built and stamped with the instant a decision may first read it.

use std::num::NonZeroU64;

use chrono::{DateTime, Utc};

use crate::common::market::order_book::DepthState;
use crate::common::market::quote_bars::StandingQuote;
use crate::common::market::quote_conditions::Halt;
use crate::common::market::trade_bars::Eligibility;
use crate::common::market::{Price, Shares, Symbol};
use crate::common::storage::Dataset;

/// Our own count of a name's events of one kind in the session, from 1, in tape order.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct EventNumber(NonZeroU64);

impl EventNumber {
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    pub fn new(number: NonZeroU64) -> Self {
        Self(number)
    }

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
    TwoSided(TwoSides),
    OneSided,
    Crossed(CrossedSides),
}

/// Both sides of a quote whose bid is not above its ask, sizes as quoted, zero included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TwoSides {
    bid: Price,
    ask: Price,
    bid_size: Shares,
    ask_size: Shares,
}

/// Both prices of a quote whose bid is above its ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrossedSides {
    bid: Price,
    ask: Price,
}

impl QuoteSides {
    /// Classifies a quote's sides, live and in replay alike: one-sided where a price is absent, crossed where the bid
    /// is above the ask, and two-sided otherwise, locked included. A price that is zero or negative is not a `Price`,
    /// so a caller passes it as absent.
    pub fn of(bid: Option<Price>, ask: Option<Price>, bid_size: Shares, ask_size: Shares) -> Self {
        match (bid, ask) {
            (Some(bid), Some(ask)) if bid > ask => Self::Crossed(CrossedSides { bid, ask }),
            (Some(bid), Some(ask)) => Self::TwoSided(TwoSides {
                bid,
                ask,
                bid_size,
                ask_size,
            }),
            (None, _) | (_, None) => Self::OneSided,
        }
    }
}

impl TwoSides {
    pub fn bid(self) -> Price {
        self.bid
    }

    pub fn ask(self) -> Price {
        self.ask
    }

    pub fn bid_size(self) -> Shares {
        self.bid_size
    }

    pub fn ask_size(self) -> Shares {
        self.ask_size
    }

    /// The sides as the quote standing from `since`.
    pub fn standing(self, since: DateTime<Utc>) -> StandingQuote {
        StandingQuote::new(since, self.bid, self.ask, self.bid_size, self.ask_size)
            .expect("two sides are never crossed")
    }
}

impl CrossedSides {
    pub fn bid(self) -> Price {
        self.bid
    }

    pub fn ask(self) -> Price {
        self.ask
    }
}

/// One top-of-book update for a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteUpdate {
    symbol: Symbol,
    known_at: DateTime<Utc>,
    venue_time: DateTime<Utc>,
    sides: QuoteSides,
}

/// A name's trading pausing or resuming, read off a quote whose condition says so; it carries no touch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HaltUpdate {
    symbol: Symbol,
    known_at: DateTime<Utc>,
    halt: Halt,
}

impl HaltUpdate {
    pub fn new(symbol: Symbol, known_at: DateTime<Utc>, halt: Halt) -> Self {
        Self {
            symbol,
            known_at,
            halt,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn halt(&self) -> Halt {
        self.halt
    }
}

/// Why an event was refused, with the values at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EventRefusal {
    #[error("known at {known_at}, before the venue's stamp {venue_time}")]
    ReceivedBeforeVenue {
        venue_time: DateTime<Utc>,
        known_at: DateTime<Utc>,
    },
    #[error("a print at {price} of no shares")]
    NoShares { price: Price },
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
        Ok(Self {
            symbol,
            known_at,
            venue_time,
            sides,
        })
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

/// Where a print executed: on an exchange, or off one (the trade reporting facilities).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrintVenue {
    Exchange,
    OffExchange,
}

/// One print for a name, its condition codes already decoded by the reader that built it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrintUpdate {
    symbol: Symbol,
    known_at: DateTime<Utc>,
    venue_time: DateTime<Utc>,
    price: Price,
    shares: Shares,
    sweep: bool,
    venue: PrintVenue,
    eligibility: Eligibility,
}

impl PrintUpdate {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        symbol: Symbol,
        known_at: DateTime<Utc>,
        venue_time: DateTime<Utc>,
        price: Price,
        shares: Shares,
        sweep: bool,
        venue: PrintVenue,
        eligibility: Eligibility,
    ) -> Result<Self, EventRefusal> {
        if known_at < venue_time {
            return Err(EventRefusal::ReceivedBeforeVenue {
                venue_time,
                known_at,
            });
        }
        if shares.is_zero() {
            return Err(EventRefusal::NoShares { price });
        }
        Ok(Self {
            symbol,
            known_at,
            venue_time,
            price,
            shares,
            sweep,
            venue,
            eligibility,
        })
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The SIP's stamp, the instant a decision may first read the print.
    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn venue_time(&self) -> DateTime<Utc> {
        self.venue_time
    }

    pub fn price(&self) -> Price {
        self.price
    }

    pub fn shares(&self) -> Shares {
        self.shares
    }

    /// Whether the print was an intermarket sweep.
    pub fn sweep(&self) -> bool {
        self.sweep
    }

    pub fn venue(&self) -> PrintVenue {
        self.venue
    }

    pub fn eligibility(&self) -> Eligibility {
        self.eligibility
    }

    /// Whether the print may set the session's high and low, which an unplaced condition never does.
    pub fn sets_high_low(&self) -> bool {
        match self.eligibility {
            Eligibility::Resolved(rules) => rules.high_low,
            Eligibility::Unresolved(_) => false,
        }
    }
}

/// One venue's sampled book for a name, known when its state was.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthUpdate {
    symbol: Symbol,
    venue: Dataset,
    state: DepthState,
}

impl DepthUpdate {
    pub fn new(symbol: Symbol, venue: Dataset, state: DepthState) -> Self {
        Self {
            symbol,
            venue,
            state,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn venue(&self) -> &Dataset {
        &self.venue
    }

    pub fn state(&self) -> &DepthState {
        &self.state
    }

    /// The instant the venue's book was received, the first a decision may read it.
    pub fn known_at(&self) -> DateTime<Utc> {
        self.state.known_at()
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeDelta, TimeZone};
    use proptest::prelude::*;

    use super::*;
    use crate::common::market::trade_bars::UpdateRules;

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn price(ticks: i64) -> Price {
        Price::from_ticks(ticks).unwrap()
    }

    fn sides(bid: i64, ask: i64) -> QuoteSides {
        QuoteSides::of(
            Some(price(bid)),
            Some(price(ask)),
            Shares::whole(1).unwrap(),
            Shares::whole(2).unwrap(),
        )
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
    fn test_an_update_is_refused_receipt_before_its_venue_stamp() {
        assert_eq!(
            update(0, 1, QuoteSides::OneSided),
            Err(EventRefusal::ReceivedBeforeVenue {
                venue_time: instant(1),
                known_at: instant(0)
            })
        );
    }

    fn print(known_at: i64, venue_time: i64, shares: u64) -> Result<PrintUpdate, EventRefusal> {
        PrintUpdate::new(
            Symbol::new("AAA").unwrap(),
            instant(known_at),
            instant(venue_time),
            price(10_000_000),
            Shares::from_units(shares),
            false,
            PrintVenue::Exchange,
            Eligibility::Resolved(UpdateRules::EVERYTHING),
        )
    }

    #[test]
    fn test_a_print_is_refused_receipt_before_its_venue_stamp_or_no_shares() {
        assert_eq!(
            print(0, 1, 1),
            Err(EventRefusal::ReceivedBeforeVenue {
                venue_time: instant(1),
                known_at: instant(0)
            })
        );
        assert_eq!(
            print(1, 1, 0),
            Err(EventRefusal::NoShares {
                price: price(10_000_000)
            })
        );
        let accepted = print(1, 1, 1).unwrap();
        assert_eq!(
            (
                accepted.known_at(),
                accepted.venue_time(),
                accepted.shares()
            ),
            (instant(1), instant(1), Shares::from_units(1))
        );
    }

    #[test]
    fn test_an_update_is_accepted_at_both_boundaries_and_when_invalid_sides_are_declared() {
        for (known_at, venue_time, sides) in [
            (0, 0, sides(10_000_000, 10_000_000)),
            (5, 0, sides(10_000_000, 10_010_000)),
            (0, 0, QuoteSides::OneSided),
            (0, 0, sides(10_000_001, 10_000_000)),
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

    #[test]
    fn test_sides_are_classified_locked_as_two_sided_and_zero_sizes_kept() {
        let zero = Shares::from_units(0);
        let locked = QuoteSides::of(Some(price(10_000_000)), Some(price(10_000_000)), zero, zero);
        let QuoteSides::TwoSided(locked) = locked else {
            panic!("a locked quote is two-sided: {locked:?}");
        };
        assert_eq!(
            (
                locked.bid().ticks(),
                locked.ask().ticks(),
                locked.bid_size(),
                locked.ask_size()
            ),
            (10_000_000, 10_000_000, zero, zero)
        );
        let crossed = QuoteSides::of(Some(price(10_000_001)), Some(price(10_000_000)), zero, zero);
        let QuoteSides::Crossed(crossed) = crossed else {
            panic!("a bid a tick above the ask is crossed: {crossed:?}");
        };
        assert_eq!(
            (crossed.bid().ticks(), crossed.ask().ticks()),
            (10_000_001, 10_000_000)
        );
        assert_eq!(
            QuoteSides::of(None, Some(price(1)), zero, zero),
            QuoteSides::OneSided
        );
        assert_eq!(
            QuoteSides::of(Some(price(1)), None, zero, zero),
            QuoteSides::OneSided
        );
    }

    /// A price a few ticks either side of ten dollars, so locked and crossed quotes are common.
    fn any_price() -> impl Strategy<Value = Option<Price>> {
        prop::option::weighted(0.9, (9_999_998..10_000_003i64).prop_map(price))
    }

    proptest! {
        /// The classes partition every quote: one-sided exactly when a price is absent, crossed exactly when the bid
        /// is above the ask, two-sided otherwise, each holding the prices and sizes it was given.
        #[test]
        fn property_sides_partition_every_quote(
            bid in any_price(),
            ask in any_price(),
            bid_units in prop_oneof![Just(0u64), 0..1_000_000_000u64],
            ask_units in prop_oneof![Just(0u64), 0..1_000_000_000u64],
        ) {
            let (bid_size, ask_size) = (Shares::from_units(bid_units), Shares::from_units(ask_units));
            match (QuoteSides::of(bid, ask, bid_size, ask_size), bid, ask) {
                (QuoteSides::OneSided, bid, ask) => prop_assert!(bid.is_none() || ask.is_none()),
                (QuoteSides::Crossed(crossed), Some(bid), Some(ask)) => {
                    prop_assert!(bid > ask);
                    prop_assert_eq!((crossed.bid(), crossed.ask()), (bid, ask));
                }
                (QuoteSides::TwoSided(two), Some(bid), Some(ask)) => {
                    prop_assert!(bid <= ask);
                    prop_assert_eq!(
                        (two.bid(), two.ask(), two.bid_size(), two.ask_size()),
                        (bid, ask, bid_size, ask_size)
                    );
                    let standing = two.standing(instant(0));
                    prop_assert_eq!(
                        (standing.since(), standing.bid(), standing.ask(), standing.bid_size(), standing.ask_size()),
                        (instant(0), bid, ask, bid_size, ask_size)
                    );
                }
                (QuoteSides::Crossed(_) | QuoteSides::TwoSided(_), None, _)
                | (QuoteSides::Crossed(_) | QuoteSides::TwoSided(_), _, None) => {
                    prop_assert!(false, "a quote missing a price is one-sided");
                }
            }
        }
    }
}
