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
    /// The end of the latest print's second and the sums through it, held out of `closed` until a later second opens.
    open: Option<(DateTime<Utc>, MarketSums)>,
    /// Keyed by each closed second's end, none past the latest print, so the trail prunes only what no read reaches.
    closed: TimeTrail<MarketSums>,
}

impl MarketFlow {
    /// Adds a print of `dollars` at `at` on `side`, or unsigned; `at` must not precede the latest print added.
    pub fn add(&mut self, at: DateTime<Utc>, side: Option<Side>, dollars: DollarVolume) {
        let units = dollars.units();
        let signed = i128::try_from(units).expect("a print's dollars fit i128");
        let second_end =
            at.with_nanosecond(0).expect("zero nanoseconds is valid") + TimeDelta::seconds(1);
        let latest = match self.open {
            Some((end, sums)) if end == second_end => sums,
            Some((end, sums)) => {
                self.closed.push(end, sums);
                sums
            }
            None => MarketSums::default(),
        };
        let sums = MarketSums {
            signed: latest.signed
                + match side {
                    Some(Side::Buy) => signed,
                    Some(Side::Sell) => -signed,
                    None => 0,
                },
            dollars: latest.dollars + units,
        };
        self.open = Some((second_end, sums));
    }

    /// The sums through the seconds ended by `instant`, or `None` before the first has.
    fn through(&self, instant: DateTime<Utc>) -> Option<MarketSums> {
        match self.open {
            Some((end, sums)) if end <= instant => Some(sums),
            Some(_) | None => self.closed.at_or_before(instant),
        }
    }

    /// Signed over total dollars across the seconds ended within `back` of `at`, which must not precede the latest
    /// print added.
    pub fn trade_sign(&self, at: DateTime<Utc>, back: SecondsBack) -> FeatureValue {
        let now = self.through(at).ok_or(Unmeasured::NoPrintYet)?;
        let base = self.through(at - back.duration()).unwrap_or_default();
        let dollars = now.dollars - base.dollars;
        match dollars {
            0 => Err(Unmeasured::ZeroDenominator),
            _ => Ok((now.signed - base.signed) as f64 / dollars as f64),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    #[test]
    fn test_the_longest_lookback_keeps_its_baseline_while_a_second_is_open() {
        let mut flow = MarketFlow::default();
        let dollars = DollarVolume::from_units(1_000);
        flow.add(instant(100), Some(Side::Buy), dollars);
        flow.add(instant(1_100), Some(Side::Sell), dollars);
        flow.add(instant(1_801_100), Some(Side::Buy), dollars);
        flow.add(instant(1_801_200), Some(Side::Buy), dollars);
        assert_eq!(
            flow.trade_sign(instant(1_801_500), SecondsBack::EighteenHundred),
            Ok(-1.0)
        );
        // The open second counts from the instant it ends, with no later print to close it.
        assert_eq!(
            flow.trade_sign(instant(1_802_000), SecondsBack::EighteenHundred),
            Ok(1.0)
        );
    }
}
