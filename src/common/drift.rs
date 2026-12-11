//! What a forecast said at each read and how far it moved past its own read-to-read noise, and each session's drift
//! read: its entries' forecast and priced cost against what they marked out at, read from the session's journal.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::book::{Cash, Side};
use crate::common::cost::PerShare;
use crate::common::cost::admission::Expected;
use crate::common::journal::{Observation, ReadLine, RunId};
use crate::common::market::{MAXIMUM_PRICE_TICKS, Price, Shares, Symbol};
use crate::common::monoid::Monoid;
use crate::common::order::{ClientOrderId, FillId, Marked};
use crate::common::risk::DecisionTrigger;
use crate::common::time::SessionDate;

/// A candidate's priced terms per share: its edge net of the entry, its exit's priced cost and that cost's error, and
/// whether `PricedCost::admit` admitted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Priced {
    edge: PerShare,
    exit: PerShare,
    floor: PerShare,
    admitted: bool,
}

impl Priced {
    pub fn of(expected: &Expected, admitted: bool) -> Self {
        todo!()
    }
}

/// A read's forecast per share at its touch, positive for a rise, and its priced terms when it named a side and priced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Forecast {
    forecast: PerShare,
    priced: Option<Priced>,
}

impl Forecast {
    pub fn new(forecast: PerShare, priced: Option<Priced>) -> Self {
        Self { forecast, priced }
    }

    pub fn forecast(self) -> PerShare {
        self.forecast
    }

    /// The side an admitted forecast enters on, `None` when it was not admitted.
    pub fn admitted_side(self) -> Option<Side> {
        todo!()
    }
}

/// Why a read's forecast was journaled: its decision was, or the decision repeated the last but the forecast had not
/// been journaled for its name or had moved past its own noise since it last was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ForecastJournaled {
    Decided,
    First,
    Moved { from: PerShare, noise: PerShare },
}

/// A read's forecast as journaled beside its decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForecastRead {
    #[serde(flatten)]
    forecast: Forecast,
    journaled: ForecastJournaled,
}

impl ForecastRead {
    pub fn new(forecast: Forecast, journaled: ForecastJournaled) -> Self {
        Self {
            forecast,
            journaled,
        }
    }

    pub fn forecast(&self) -> Forecast {
        self.forecast
    }
}

/// One name's forecasts over a session: the last read, the last journaled, and the read-to-read changes whose root mean
/// square is the forecast's own noise, in millionths squared.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ForecastNoise {
    last: Option<PerShare>,
    journaled: Option<PerShare>,
    changes: u64,
    squared: u128,
}

impl ForecastNoise {
    /// Takes `forecast` as the name's next read, and says why a repeated decision should journal it: `First` before
    /// any was journaled, `Moved` once its distance from the last journaled exceeds the root mean square of every
    /// read-to-read change so far, this one included, and `None` inside that noise.
    pub fn observe(&mut self, forecast: PerShare) -> Option<ForecastJournaled> {
        todo!()
    }

    /// Marks `forecast` as the name's last journaled.
    pub fn journaled(&mut self, forecast: PerShare) {
        self.journaled = Some(forecast);
    }
}

/// A session's entry fills against what their admissions forecast and priced, in `Cash` units of share-weighted sums.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftTally {
    /// Entry fills whose markout read a standing quote at their decision's horizon.
    marked: u64,
    /// Entry fills whose markout was missed, ended before its horizon, or read no standing quote.
    unmarked: u64,
    /// The admissions' edge net of the entry times the marked fills' shares.
    forecast: Cash,
    /// The exits' priced cost times the marked fills' shares.
    priced: Cash,
    /// The move from each marked fill's price to the horizon's mid on its side, rounded down, times its shares.
    markout: Cash,
}

impl Monoid for DriftTally {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        todo!()
    }
}

/// One session's drift read, journaled at its close: its entries' tally, and its net and admitted decisions as its last
/// viability reading valued them, `None` when none did; decay is read across sessions and never gated on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftRead {
    session: SessionDate,
    tally: DriftTally,
    net: Option<Cash>,
    admitted: u64,
}

impl DriftRead {
    pub fn tally(&self) -> DriftTally {
        self.tally
    }
}

/// The drift read of `session` from its journal `lines`: an order on the side of its run's last journaled admitted
/// forecast for its name is that admission's entry, and each of its fills is read at its markout.
pub fn drift(session: SessionDate, lines: &[ReadLine]) -> DriftRead {
    todo!()
}
