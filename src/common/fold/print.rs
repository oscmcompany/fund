//! One name's prints: each signed against the mid in force before its instant, classed by price and shares, and summed
//! exactly in share units and dollars.

use std::cmp::Ordering;
use std::ops::RangeInclusive;

use chrono::{DateTime, Utc};

use super::event::{PrintUpdate, PrintVenue};
use super::lookback::{PrintWindow, TimeTrail, UpdateTrail};
use super::read::Unmeasured;
use crate::common::book::Side;
use crate::common::market::trade_bars::{Eligibility, HighLow};
use crate::common::market::{DollarVolume, PRICE_SCALE, SHARE_SCALE};
use crate::common::monoid::{Monoid, Semigroup};

/// A print of at least this many shares, or of at least `BLOCK_DOLLARS`, is a block.
pub const BLOCK_SHARES: u32 = 10_000;

pub const BLOCK_DOLLARS: u32 = 200_000;

/// `BLOCK_DOLLARS` in `DollarVolume` units.
const BLOCK_DOLLAR_UNITS: u128 = BLOCK_DOLLARS as u128 * PRICE_SCALE as u128 * SHARE_SCALE as u128;

/// A print of fewer shares is an odd lot.
pub const ROUND_LOT_SHARES: u32 = 100;

/// The hundredths of a cent an off-exchange print's price ends in that mark it a retail buy, and a retail sell.
pub const RETAIL_BUY_HUNDREDTHS: RangeInclusive<u8> = 61..=99;

pub const RETAIL_SELL_HUNDREDTHS: RangeInclusive<u8> = 1..=39;

/// Signed and total shares over one class of prints, in share units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SignedVolume {
    signed: i128,
    volume: i128,
}

impl SignedVolume {
    fn of(units: i128, sign: Option<Side>) -> Self {
        let signed = match sign {
            Some(Side::Buy) => units,
            Some(Side::Sell) => -units,
            None => 0,
        };
        Self {
            signed,
            volume: units,
        }
    }

    pub fn signed(self) -> i128 {
        self.signed
    }

    pub fn volume(self) -> i128 {
        self.volume
    }
}

/// Running sums over a name's prints: signed and total shares by class, off-exchange shares, the count of prints and of
/// those at the mid, and dollars.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrintCumulative {
    all: SignedVolume,
    sweep: SignedVolume,
    retail: SignedVolume,
    block: SignedVolume,
    odd_lot: SignedVolume,
    off_exchange: i128,
    prints: i64,
    midpoints: i64,
    dollars: DollarVolume,
}

/// The side an off-exchange price marks a retail order on, by the hundredths of a cent it ends in.
fn retail_side(print: &PrintUpdate) -> Option<Side> {
    // Half a hundredth of a cent rounds up, where the event table's float cast may round either way.
    let hundredths =
        u8::try_from((print.price().ticks() + 50) / 100 % 100).expect("below a hundred");
    match print.venue() {
        PrintVenue::OffExchange if RETAIL_BUY_HUNDREDTHS.contains(&hundredths) => Some(Side::Buy),
        PrintVenue::OffExchange if RETAIL_SELL_HUNDREDTHS.contains(&hundredths) => Some(Side::Sell),
        PrintVenue::OffExchange | PrintVenue::Exchange => None,
    }
}

/// The side a print's price against the mid before its instant marks it, or `None` at the mid or with no mid.
pub fn print_side(against_mid: Option<Ordering>) -> Option<Side> {
    match against_mid {
        Some(Ordering::Greater) => Some(Side::Buy),
        Some(Ordering::Less) => Some(Side::Sell),
        Some(Ordering::Equal) | None => None,
    }
}

impl PrintCumulative {
    /// What one print adds, given where its price lay against the mid in force before its instant, if one was.
    pub fn of(print: &PrintUpdate, against_mid: Option<Ordering>) -> Self {
        let units = i128::from(print.shares().units());
        let sign = print_side(against_mid);
        let only = |holds: bool, volume: SignedVolume| match holds {
            true => volume,
            false => SignedVolume::default(),
        };
        let dollars = DollarVolume::of(print.price(), print.shares());
        let block = print.shares().units() >= u64::from(BLOCK_SHARES) * SHARE_SCALE
            || dollars.units() >= BLOCK_DOLLAR_UNITS;
        let retail = retail_side(print);
        Self {
            all: SignedVolume::of(units, sign),
            sweep: only(print.sweep(), SignedVolume::of(units, sign)),
            retail: only(retail.is_some(), SignedVolume::of(units, retail)),
            block: only(block, SignedVolume::of(units, sign)),
            odd_lot: only(
                print.shares().units() < u64::from(ROUND_LOT_SHARES) * SHARE_SCALE,
                SignedVolume::of(units, sign),
            ),
            off_exchange: match print.venue() {
                PrintVenue::OffExchange => units,
                PrintVenue::Exchange => 0,
            },
            prints: 1,
            midpoints: i64::from(against_mid == Some(Ordering::Equal)),
            dollars,
        }
    }

    /// What the prints after `base` added, `base` being an earlier state of the same sums.
    pub fn since(self, base: Self) -> Self {
        let less = |now: SignedVolume, then: SignedVolume| SignedVolume {
            signed: now.signed - then.signed,
            volume: now.volume - then.volume,
        };
        Self {
            all: less(self.all, base.all),
            sweep: less(self.sweep, base.sweep),
            retail: less(self.retail, base.retail),
            block: less(self.block, base.block),
            odd_lot: less(self.odd_lot, base.odd_lot),
            off_exchange: self.off_exchange - base.off_exchange,
            prints: self.prints - base.prints,
            midpoints: self.midpoints - base.midpoints,
            dollars: DollarVolume::from_units(
                self.dollars
                    .units()
                    .checked_sub(base.dollars.units())
                    .expect(
                        "a base is an earlier state of the same sums, so it holds no more dollars",
                    ),
            ),
        }
    }

    pub fn all(self) -> SignedVolume {
        self.all
    }

    pub fn sweep(self) -> SignedVolume {
        self.sweep
    }

    /// Off-exchange prints signed by the retail side their price marks, rather than against the mid.
    pub fn retail(self) -> SignedVolume {
        self.retail
    }

    pub fn block(self) -> SignedVolume {
        self.block
    }

    pub fn odd_lot(self) -> SignedVolume {
        self.odd_lot
    }

    pub fn off_exchange(self) -> i128 {
        self.off_exchange
    }

    pub fn prints(self) -> i64 {
        self.prints
    }

    pub fn midpoints(self) -> i64 {
        self.midpoints
    }

    pub fn dollars(self) -> DollarVolume {
        self.dollars
    }
}

impl Monoid for PrintCumulative {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        let plus = |left: SignedVolume, right: SignedVolume| SignedVolume {
            signed: left.signed + right.signed,
            volume: left.volume + right.volume,
        };
        Self {
            all: plus(self.all, other.all),
            sweep: plus(self.sweep, other.sweep),
            retail: plus(self.retail, other.retail),
            block: plus(self.block, other.block),
            odd_lot: plus(self.odd_lot, other.odd_lot),
            off_exchange: self.off_exchange + other.off_exchange,
            prints: self.prints + other.prints,
            midpoints: self.midpoints + other.midpoints,
            dollars: self.dollars.plus(other.dollars),
        }
    }
}

/// Everything a name holds once a print has arrived.
#[derive(Debug, Clone, PartialEq)]
pub struct PrintHistory {
    latest: PrintCumulative,
    /// Over the prints eligible to set the session's high and low, or `None` before the first.
    range: Option<HighLow>,
    last_sweep: Option<(DateTime<Utc>, Side)>,
    time_trail: TimeTrail<PrintCumulative>,
    update_trail: UpdateTrail<PrintCumulative>,
}

impl PrintHistory {
    /// The history after one print, given where its price lay against the mid before its instant.
    pub fn first(print: &PrintUpdate, against_mid: Option<Ordering>) -> Self {
        let mut history = Self {
            latest: PrintCumulative::empty(),
            range: None,
            last_sweep: None,
            time_trail: TimeTrail::default(),
            update_trail: UpdateTrail::default(),
        };
        history.apply(print, against_mid);
        history
    }

    pub fn apply(&mut self, print: &PrintUpdate, against_mid: Option<Ordering>) {
        let at = print.known_at();
        self.latest = self.latest.combine(PrintCumulative::of(print, against_mid));
        let eligible = match print.eligibility() {
            Eligibility::Resolved(rules) => rules.high_low,
            Eligibility::Unresolved(_) => false,
        };
        if eligible {
            let price =
                HighLow::new(print.price(), print.price()).expect("one price is its own range");
            self.range = Some(self.range.map_or(price, |range| range.combine(price)));
        }
        self.last_sweep = match (print.sweep(), print_side(against_mid)) {
            (true, Some(side)) => Some((at, side)),
            (true, None) | (false, Some(_) | None) => self.last_sweep,
        };
        self.time_trail.push(at, self.latest);
        self.update_trail.push(self.latest);
    }

    /// The prints within `window` of `at`; a span reaching before the first print reads from the session's start.
    pub fn within(
        &self,
        at: DateTime<Utc>,
        window: PrintWindow,
    ) -> Result<PrintCumulative, Unmeasured> {
        let base = match window {
            PrintWindow::Seconds(back) => Ok(self
                .time_trail
                .at_or_before(at - back.duration())
                .unwrap_or_default()),
            PrintWindow::Prints(back) => self
                .update_trail
                .back(back)
                .ok_or(Unmeasured::BeforeFirstLookback),
        };
        base.map(|base| self.latest.since(base))
    }

    pub fn total(&self) -> PrintCumulative {
        self.latest
    }

    pub fn range(&self) -> Option<HighLow> {
        self.range
    }

    /// The instant and side of the latest sweep at a price off the mid.
    pub fn last_sweep(&self) -> Option<(DateTime<Utc>, Side)> {
        self.last_sweep
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use proptest::prelude::*;

    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::fold::lookback::{SecondsBack, UpdatesBack};
    use crate::common::market::trade_bars::UpdateRules;
    use crate::common::market::{Price, Shares, Symbol};
    use crate::common::monoid::laws;

    fn print(price_ticks: i64, shares: u64, venue: PrintVenue, sweep: bool) -> PrintUpdate {
        let at = Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap();
        PrintUpdate::new(
            Symbol::new("AAA").unwrap(),
            at,
            at,
            Price::from_ticks(price_ticks).unwrap(),
            Shares::whole(shares).unwrap(),
            sweep,
            venue,
            Eligibility::Resolved(UpdateRules::EVERYTHING),
        )
        .unwrap()
    }

    #[test]
    fn test_a_print_is_classed_by_its_shares_dollars_and_price() {
        let block = |price_ticks, shares| {
            PrintCumulative::of(
                &print(price_ticks, shares, PrintVenue::Exchange, false),
                None,
            )
            .block()
            .volume()
                > 0
        };
        assert_eq!(
            [
                block(20_010_000, 9_999),
                block(20_000_000, 9_999),
                block(25_000_000, 8_000),
                block(1_000_000, 10_000),
                block(1_000_000, 9_999),
            ],
            [true, false, true, true, false]
        );
        let odd_lot = |shares| {
            PrintCumulative::of(&print(1_000_000, shares, PrintVenue::Exchange, false), None)
                .odd_lot()
                .volume()
        };
        assert_eq!([odd_lot(99), odd_lot(100)], [99_000_000, 0]);
        let retail = |price_ticks, venue| {
            let sums = PrintCumulative::of(&print(price_ticks, 1, venue, false), None).retail();
            (sums.signed(), sums.volume())
        };
        let off = PrintVenue::OffExchange;
        assert_eq!(
            [
                retail(10_006_100, off),
                retail(10_009_900, off),
                retail(10_006_000, off),
                retail(10_004_000, off),
                retail(10_003_900, off),
                retail(10_000_100, off),
                retail(10_000_000, off),
                retail(10_006_050, off),
                retail(10_006_100, PrintVenue::Exchange),
            ],
            [
                (1_000_000, 1_000_000),
                (1_000_000, 1_000_000),
                (0, 0),
                (0, 0),
                (-1_000_000, 1_000_000),
                (-1_000_000, 1_000_000),
                (0, 0),
                (1_000_000, 1_000_000),
                (0, 0),
            ]
        );
        let at_mid = PrintCumulative::of(
            &print(1_000_000, 1, PrintVenue::OffExchange, true),
            Some(Ordering::Equal),
        );
        assert_eq!(
            (
                at_mid.midpoints(),
                at_mid.all().signed(),
                at_mid.sweep().volume(),
                at_mid.off_exchange()
            ),
            (1, 0, 1_000_000, 1_000_000)
        );
        let unsigned = PrintCumulative::of(&print(1_000_000, 1, PrintVenue::Exchange, false), None);
        assert_eq!(
            (
                unsigned.midpoints(),
                unsigned.sweep().volume(),
                unsigned.off_exchange()
            ),
            (0, 0, 0)
        );
    }

    #[test]
    fn test_a_print_past_i64_share_units_sums_without_panicking() {
        let sums = PrintCumulative::of(
            &print(1_000_000, 9_223_372_036_855, PrintVenue::OffExchange, true),
            Some(Ordering::Less),
        );
        let twice = sums.combine(sums);
        assert_eq!(
            (
                twice.all().signed(),
                twice.sweep().volume(),
                twice.off_exchange(),
                twice.since(sums).all().volume(),
            ),
            (
                -18_446_744_073_710_000_000,
                18_446_744_073_710_000_000,
                18_446_744_073_710_000_000,
                9_223_372_036_855_000_000,
            )
        );
    }

    fn any_cumulative() -> impl Strategy<Value = PrintCumulative> {
        (
            1..30_000_000i64,
            1..20_000u64,
            any::<bool>(),
            any::<bool>(),
            prop::option::of(prop::sample::select(vec![
                Ordering::Less,
                Ordering::Equal,
                Ordering::Greater,
            ])),
        )
            .prop_map(|(price_ticks, shares, off_exchange, sweep, against_mid)| {
                let venue = match off_exchange {
                    true => PrintVenue::OffExchange,
                    false => PrintVenue::Exchange,
                };
                PrintCumulative::of(&print(price_ticks, shares, venue, sweep), against_mid)
            })
    }

    /// Prints a whole number of seconds apart, so a seconds window's start lands on print instants, with occasional
    /// long gaps so a history outlasts the longest seconds window.
    fn any_prints() -> impl Strategy<Value = Vec<(PrintUpdate, Option<Ordering>)>> {
        let one = (
            prop_oneof![4 => 0..4i64, 1 => 0..120i64],
            1..30_000_000i64,
            1..20_000u64,
            any::<bool>(),
            any::<bool>(),
            prop::option::of(prop::sample::select(vec![
                Ordering::Less,
                Ordering::Equal,
                Ordering::Greater,
            ])),
        );
        prop::collection::vec(one, 1..300).prop_map(|prints| {
            let start = Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap();
            let mut seconds = 0;
            prints
                .into_iter()
                .map(
                    |(gap, price_ticks, shares, off_exchange, sweep, against_mid)| {
                        seconds += gap;
                        let at = start + chrono::TimeDelta::seconds(seconds);
                        let venue = match off_exchange {
                            true => PrintVenue::OffExchange,
                            false => PrintVenue::Exchange,
                        };
                        let print = PrintUpdate::new(
                            Symbol::new("AAA").unwrap(),
                            at,
                            at,
                            Price::from_ticks(price_ticks).unwrap(),
                            Shares::whole(shares).unwrap(),
                            sweep,
                            venue,
                            Eligibility::Resolved(UpdateRules::EVERYTHING),
                        )
                        .unwrap();
                        (print, against_mid)
                    },
                )
                .collect()
        })
    }

    proptest! {
        /// Law 7, prints: every window read after each print equals a filter-and-sum over the prints folded so far.
        #[test]
        fn property_print_windows_equal_a_scan_of_the_prints(prints in any_prints(), ahead in 0..3i64) {
            let mut history: Option<PrintHistory> = None;
            for (folded, (print, against_mid)) in prints.iter().enumerate() {
                match &mut history {
                    Some(history) => history.apply(print, *against_mid),
                    None => history = Some(PrintHistory::first(print, *against_mid)),
                }
                let history = history.as_ref().unwrap();
                let so_far = &prints[..=folded];
                let at = print.known_at() + chrono::TimeDelta::seconds(ahead);
                let sum = |kept: &[(PrintUpdate, Option<Ordering>)]| {
                    kept.iter().fold(PrintCumulative::empty(), |sums, (print, against_mid)| {
                        sums.combine(PrintCumulative::of(print, *against_mid))
                    })
                };
                for back in SecondsBack::iter() {
                    let start = at - back.duration();
                    let kept: Vec<_> = so_far
                        .iter()
                        .filter(|(print, _)| print.known_at() > start)
                        .cloned()
                        .collect();
                    prop_assert_eq!(history.within(at, PrintWindow::Seconds(back)), Ok(sum(&kept)));
                }
                for back in UpdatesBack::iter() {
                    let count = usize::from(back.updates().get());
                    let expected = match so_far.len() > count {
                        true => Ok(sum(&so_far[so_far.len() - count..])),
                        false => Err(Unmeasured::BeforeFirstLookback),
                    };
                    prop_assert_eq!(history.within(at, PrintWindow::Prints(back)), expected);
                }
            }
        }

        /// Law 10: print sums are a commutative monoid, and `since` takes back what `combine` added.
        #[test]
        fn property_print_sums_are_a_monoid(
            first in any_cumulative(),
            second in any_cumulative(),
            third in any_cumulative(),
        ) {
            laws::check(first, second, third)?;
            prop_assert_eq!(first.combine(second).since(first), second);
        }
    }
}
