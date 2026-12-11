//! The tape's order of one instant's events, spelled once for the laboratory's tape and the live stream: by instant,
//! then name, then a name's quotes by their sides in millionths and class before its prints by their fields.

use chrono::{DateTime, Utc};

use crate::common::fold::event::{PrintUpdate, PrintVenue};
use crate::common::market::quote_conditions::QuoteClass;
use crate::common::market::{Price, Shares, Symbol};

/// Where an event sits among one instant's events of one name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Placed {
    Quote {
        sides: [Option<i128>; 4],
        class: QuoteClass,
    },
    Print {
        price: Price,
        shares: Shares,
        sweep: bool,
        off_exchange: bool,
        sets_high_low: bool,
    },
}

/// An event's place in the tape's order; events with equal keys keep the order they were read or arrived in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TapeKey {
    known_at: DateTime<Utc>,
    symbol: Symbol,
    placed: Placed,
}

impl TapeKey {
    /// A quote's place, its sides in raw millionths (bid, ask, bid size, ask size) as read.
    pub fn quote(
        known_at: DateTime<Utc>,
        symbol: Symbol,
        sides: [Option<i128>; 4],
        class: QuoteClass,
    ) -> Self {
        Self {
            known_at,
            symbol,
            placed: Placed::Quote { sides, class },
        }
    }

    pub fn print(print: &PrintUpdate) -> Self {
        Self {
            known_at: print.known_at(),
            symbol: print.symbol().clone(),
            placed: Placed::Print {
                price: print.price(),
                shares: print.shares(),
                sweep: print.sweep(),
                off_exchange: print.venue() == PrintVenue::OffExchange,
                sets_high_low: print.sets_high_low(),
            },
        }
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }
}
