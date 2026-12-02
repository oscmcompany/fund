//! Market flow: the declared market names' prints, signed against each name's own mid, summed in dollars per second.

use chrono::{DateTime, TimeDelta, Timelike, Utc};

use super::lookback::{SecondsBack, TimeTrail};
use super::read::{FeatureValue, Unmeasured};
use crate::common::book::Side;
use crate::common::market::DollarVolume;

/// Signed and total dollars through the end of a second, in `DollarVolume` units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct MarketSums {
    signed: i128,
    dollars: u128,
}

/// The market's prints summed by the second they fell in, each second counting once it has ended.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MarketFlow {
    latest: MarketSums,
    /// Keyed by each second's end, so a read at an instant holds only the seconds ended by it.
    by_second: TimeTrail<MarketSums>,
}

impl MarketFlow {
    /// Adds a print of `dollars` at `at` on `side`, or unsigned; `at` must not precede the latest print added.
    pub fn add(&mut self, at: DateTime<Utc>, side: Option<Side>, dollars: DollarVolume) {
        let units = dollars.units();
        let signed = i128::try_from(units).expect("a print's dollars fit i128");
        self.latest = MarketSums {
            signed: self.latest.signed
                + match side {
                    Some(Side::Buy) => signed,
                    Some(Side::Sell) => -signed,
                    None => 0,
                },
            dollars: self.latest.dollars + units,
        };
        let second_end =
            at.with_nanosecond(0).expect("zero nanoseconds is valid") + TimeDelta::seconds(1);
        self.by_second.push(second_end, self.latest);
    }

    /// Signed over total dollars across the seconds ended within `back` of `at`.
    pub fn trade_sign(&self, at: DateTime<Utc>, back: SecondsBack) -> FeatureValue {
        let now = self
            .by_second
            .at_or_before(at)
            .ok_or(Unmeasured::NoPrintYet)?;
        let base = self
            .by_second
            .at_or_before(at - back.duration())
            .unwrap_or_default();
        let dollars = now.dollars - base.dollars;
        match dollars {
            0 => Err(Unmeasured::ZeroDenominator),
            _ => Ok((now.signed - base.signed) as f64 / dollars as f64),
        }
    }
}
