//! Market flow: the declared market names' prints, signed against each name's own mid, summed in dollars per second.

use std::collections::BTreeSet;

use chrono::{DateTime, TimeDelta, Timelike, Utc};

use super::lookback::{SecondsBack, TimeTrail};
use super::read::{FeatureValue, Unmeasured};
use crate::common::book::Side;
use crate::common::laboratory::universe::{Universe, UniverseSize};
use crate::common::market::{DollarVolume, Symbol};
use crate::common::monoid::Monoid;
use crate::common::time::SessionDate;

/// The names market flow sums the prints of: a universe's first `size` names by prior-month dollar volume, selected
/// for the universe's session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketSet {
    session: SessionDate,
    names: BTreeSet<Symbol>,
}

/// Why a market set was not built from a universe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "the universe kept {members} names and left more beyond its size, short of the {size} declared"
)]
pub struct MarketSetRefusal {
    members: usize,
    size: u16,
}

impl MarketSet {
    /// The first `size` of `universe`'s ranked names, refused where the universe was cut below `size` by its own.
    pub fn of(universe: &Universe, size: UniverseSize) -> Result<Self, MarketSetRefusal> {
        let size = size.names().get();
        let members = universe.members();
        if members.len() < usize::from(size) && universe.beyond_size() > 0 {
            return Err(MarketSetRefusal {
                members: members.len(),
                size,
            });
        }
        Ok(Self {
            session: universe.session(),
            names: members
                .iter()
                .filter(|member| member.rank().get() <= size)
                .map(|member| member.symbol().clone())
                .collect(),
        })
    }

    /// The session the universe ranked its names for.
    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn contains(&self, symbol: &Symbol) -> bool {
        self.names.contains(symbol)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Symbol> {
        self.names.iter()
    }
}

/// Signed and total dollars through the end of a second, in `DollarVolume` units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct MarketSums {
    signed: i128,
    dollars: u128,
}

impl MarketSums {
    /// What one print of `dollars` adds, signed by `side` or unsigned.
    fn of(side: Option<Side>, dollars: DollarVolume) -> Self {
        let units = dollars.units();
        let signed = i128::try_from(units).expect("a print's dollars fit i128");
        Self {
            signed: match side {
                Some(Side::Buy) => signed,
                Some(Side::Sell) => -signed,
                None => 0,
            },
            dollars: units,
        }
    }
}

impl Monoid for MarketSums {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        Self {
            signed: self.signed + other.signed,
            dollars: self.dollars + other.dollars,
        }
    }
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
        let second_end =
            at.with_nanosecond(0).expect("zero nanoseconds is valid") + TimeDelta::seconds(1);
        debug_assert!(
            self.open.is_none_or(|(end, _)| end <= second_end),
            "market flow is added in instant order"
        );
        let latest = match self.open {
            Some((end, sums)) if end == second_end => sums,
            Some((end, sums)) => {
                self.closed.push(end, sums);
                sums
            }
            None => MarketSums::empty(),
        };
        self.open = Some((second_end, latest.combine(MarketSums::of(side, dollars))));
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

/// A market set of `names`, ranked in order through a universe of the session 2026-03-02.
/// A market set of `names` for `session`, taken as given rather than ranked.
#[cfg(test)]
pub(crate) fn listed(session: SessionDate, names: &[&str]) -> MarketSet {
    MarketSet {
        session,
        names: names.iter().map(|raw| Symbol::new(raw).unwrap()).collect(),
    }
}

#[cfg(test)]
pub(crate) fn market_set(names: &[&str]) -> MarketSet {
    market_set_for(session_of(2), names)
}

/// A market set of `names`, ranked in order through a universe of `session`, a March 2026 session.
#[cfg(test)]
pub(crate) fn market_set_for(session: SessionDate, names: &[&str]) -> MarketSet {
    let size = size_of(u16::try_from(names.len()).unwrap());
    MarketSet::of(&universe_of(session, names, size), size).unwrap()
}

#[cfg(test)]
fn session_of(day: u32) -> SessionDate {
    SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, day).unwrap())
}

#[cfg(test)]
fn size_of(names: u16) -> UniverseSize {
    UniverseSize::new(std::num::NonZeroU16::new(names).unwrap())
}

/// `session`'s universe of at most `size` of `names`, ranked in the order given by February 2026 bars.
#[cfg(test)]
fn universe_of(session: SessionDate, names: &[&str], size: UniverseSize) -> Universe {
    use chrono::NaiveDate;

    use crate::common::laboratory::universe::{Admission, universe};
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::record::BarInterval;
    use crate::common::market::security_details::{DetailsSnapshot, SecurityDetails, SecurityType};
    use crate::common::market::trade_bars::{TradeBar, TradeSums};
    use crate::common::market::{Price, Shares, TradeCount};

    let day =
        |month, day| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, month, day).unwrap());
    let count = u64::try_from(names.len()).unwrap();
    let bars: Vec<TradeBar> = (0..)
        .zip(names)
        .map(|(position, raw)| {
            let shares = Shares::whole(100 * (count - position)).unwrap();
            TradeBar::new(
                Symbol::new(raw).unwrap(),
                BarInterval::OneDay,
                day(2, 2).regular_close(),
                TradeSums::new(
                    TradeTotals::new(
                        TradeCount::new(1),
                        shares,
                        DollarVolume::of(Price::from_dollars(10.0).unwrap(), shares),
                    ),
                    None,
                    None,
                ),
            )
            .unwrap()
        })
        .collect();
    let details = names
        .iter()
        .map(|raw| {
            SecurityDetails::new(
                Symbol::new(raw).unwrap(),
                Some(SecurityType::CommonStock),
                None,
                None,
                None,
                None,
                None,
                None,
            )
        })
        .collect();
    universe(
        session,
        &bars,
        &DetailsSnapshot::new(day(3, 1), details),
        |_, _| true,
        size,
        Admission::CommonStocks,
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use proptest::prelude::*;

    use super::*;
    use crate::common::monoid::laws;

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

    #[test]
    fn test_a_second_counts_once_it_has_ended() {
        let mut flow = MarketFlow::default();
        let dollars = DollarVolume::from_units(1_000);
        flow.add(instant(1_000), Some(Side::Buy), dollars);
        flow.add(
            instant(5_300),
            Some(Side::Sell),
            DollarVolume::from_units(3_000),
        );
        // The print at 5.3 s falls in the second ending at 6 s: out of a read at 5.5 s, in at exactly 6 s.
        assert_eq!(
            flow.trade_sign(instant(5_500), SecondsBack::Thirty),
            Ok(1.0)
        );
        assert_eq!(
            flow.trade_sign(instant(5_999), SecondsBack::Thirty),
            Ok(1.0)
        );
        assert_eq!(
            flow.trade_sign(instant(6_000), SecondsBack::Thirty),
            Ok(-0.5)
        );
        // The base at exactly 30 s back holds the second ending at 2 s, so only the print at 5.3 s remains.
        assert_eq!(
            flow.trade_sign(instant(32_000), SecondsBack::Thirty),
            Ok(-1.0)
        );
        assert_eq!(
            flow.trade_sign(instant(31_999), SecondsBack::Thirty),
            Ok(-0.5)
        );
        // With no print in the window there is nothing to divide by.
        assert_eq!(
            flow.trade_sign(instant(36_000), SecondsBack::Thirty),
            Err(Unmeasured::ZeroDenominator)
        );
    }

    #[test]
    fn test_an_unsigned_print_adds_dollars_but_no_sign_and_nothing_reads_before_a_second_ends() {
        let mut flow = MarketFlow::default();
        assert_eq!(
            flow.trade_sign(instant(0), SecondsBack::Thirty),
            Err(Unmeasured::NoPrintYet)
        );
        flow.add(instant(200), None, DollarVolume::from_units(3_000));
        assert_eq!(
            flow.trade_sign(instant(999), SecondsBack::Thirty),
            Err(Unmeasured::NoPrintYet)
        );
        assert_eq!(
            flow.trade_sign(instant(1_000), SecondsBack::Thirty),
            Ok(0.0)
        );
        flow.add(
            instant(1_200),
            Some(Side::Buy),
            DollarVolume::from_units(1_000),
        );
        assert_eq!(
            flow.trade_sign(instant(2_000), SecondsBack::Thirty),
            Ok(0.25)
        );
    }

    fn any_sums() -> impl Strategy<Value = MarketSums> {
        (
            prop::option::of(prop::sample::select(vec![Side::Buy, Side::Sell])),
            0..u64::MAX,
        )
            .prop_map(|(side, units)| {
                MarketSums::of(side, DollarVolume::from_units(u128::from(units)))
            })
    }

    proptest! {
        /// Law 10: market sums are a commutative monoid over signed values.
        #[test]
        fn property_market_sums_are_a_monoid(
            first in any_sums(),
            second in any_sums(),
            third in any_sums(),
        ) {
            laws::check(first, second, third)?;
        }
    }

    #[test]
    fn test_a_market_set_is_a_universe_cut_to_its_size_and_refused_when_cut_shorter() {
        let names = ["AAA", "BBB", "CCC"];
        let held = |set: &MarketSet| {
            names
                .into_iter()
                .filter(|raw| set.contains(&Symbol::new(raw).unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(held(&market_set(&["CCC", "AAA", "BBB"])), names);
        // Ranked CCC, AAA, BBB, so the first two by rank are not the first two by name.
        let three = universe_of(session_of(2), &["CCC", "AAA", "BBB"], size_of(3));
        assert_eq!(
            held(&MarketSet::of(&three, size_of(2)).unwrap()),
            ["AAA", "CCC"]
        );
        let two = universe_of(session_of(2), &names, size_of(2));
        // A universe cut at exactly the declared size holds every name the set needs.
        assert_eq!(
            held(&MarketSet::of(&two, size_of(2)).unwrap()),
            ["AAA", "BBB"]
        );
        assert_eq!(
            MarketSet::of(&two, size_of(3)),
            Err(MarketSetRefusal {
                members: 2,
                size: 3
            })
        );
        // A universe holding every name screened was not cut, so a larger size keeps them all.
        let whole = universe_of(session_of(2), &names, size_of(5));
        assert_eq!(held(&MarketSet::of(&whole, size_of(4)).unwrap()), names);
    }
}
