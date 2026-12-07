//! Each venue's sampled book for a name and the order flow counted through it, summed across the venues at a read into
//! the consolidated depth features, so the touch is the depth books' own best bid and offer.

use std::collections::{BTreeMap, VecDeque};

use chrono::{DateTime, Utc};
use strum::IntoEnumIterator;

use super::event::DepthUpdate;
use super::lookback::SecondsBack;
use super::name::{ratio, seconds};
use super::read::{FeatureValue, Unmeasured};
use crate::common::book::Side;
use crate::common::market::order_book::{DepthState, Level, OrderFlow};
use crate::common::monoid::Monoid;
use crate::common::storage::Dataset;

/// How far back a depth flow feature reads.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, strum::EnumIter, strum::IntoStaticStr,
)]
pub enum DepthWindow {
    Five,
    Thirty,
    OneHundredTwenty,
}

impl DepthWindow {
    pub fn back(self) -> SecondsBack {
        match self {
            Self::Five => SecondsBack::Five,
            Self::Thirty => SecondsBack::Thirty,
            Self::OneHundredTwenty => SecondsBack::OneHundredTwenty,
        }
    }
}

/// A band around the consolidated mid that depth is summed within; only sampled levels count.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, strum::EnumIter, strum::IntoStaticStr,
)]
pub enum DepthBand {
    Ten,
    Fifty,
}

impl DepthBand {
    pub fn basis_points(self) -> u32 {
        match self {
            Self::Ten => 10,
            Self::Fifty => 50,
        }
    }
}

/// Which of a book's flows a depth feature counts.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, strum::EnumIter, strum::IntoStaticStr,
)]
pub enum DepthFlow {
    Added,
    Cancelled,
}

/// What a read measures of the venues' summed books and flow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DepthFeature {
    ImbalanceTouch,
    ImbalanceBand(DepthBand),
    /// The touch's mean size over the session's mean print size.
    TouchRelative,
    /// Shares behind the touch within the band over shares at it.
    BehindBand(DepthBand),
    ImbalanceBehindBandTen,
    VenuesAtTouch,
    /// The flow's rate over the window against its rate since the open.
    Intensity {
        flow: DepthFlow,
        back: DepthWindow,
    },
    Imbalance {
        flow: DepthFlow,
        back: DepthWindow,
    },
    CancelToAdd(DepthWindow),
}

impl DepthFeature {
    /// Every depth feature, in the event table's column order.
    pub fn all() -> impl Iterator<Item = Self> {
        [Self::ImbalanceTouch]
            .into_iter()
            .chain(DepthBand::iter().map(Self::ImbalanceBand))
            .chain([Self::TouchRelative])
            .chain(DepthBand::iter().map(Self::BehindBand))
            .chain([Self::ImbalanceBehindBandTen, Self::VenuesAtTouch])
            .chain(DepthWindow::iter().flat_map(|back| {
                DepthFlow::iter()
                    .flat_map(move |flow| {
                        [
                            Self::Intensity { flow, back },
                            Self::Imbalance { flow, back },
                        ]
                    })
                    .chain([Self::CancelToAdd(back)])
            }))
    }

    pub fn column(self) -> String {
        let seconds = |back: DepthWindow| back.back().seconds().get();
        match self {
            Self::ImbalanceTouch => "depth_imbalance_touch".into(),
            Self::ImbalanceBand(band) => format!("depth_imbalance_band_{}", band.basis_points()),
            Self::TouchRelative => "depth_touch_relative".into(),
            Self::BehindBand(band) => format!("depth_behind_band_{}", band.basis_points()),
            Self::ImbalanceBehindBandTen => "depth_imbalance_behind_band_10".into(),
            Self::VenuesAtTouch => "depth_venues_at_touch".into(),
            Self::Intensity {
                flow: DepthFlow::Added,
                back,
            } => format!("order_arrival_seconds_{}", seconds(back)),
            Self::Imbalance {
                flow: DepthFlow::Added,
                back,
            } => format!("order_arrival_imbalance_seconds_{}", seconds(back)),
            Self::Intensity {
                flow: DepthFlow::Cancelled,
                back,
            } => format!("cancel_intensity_seconds_{}", seconds(back)),
            Self::Imbalance {
                flow: DepthFlow::Cancelled,
                back,
            } => format!("cancel_imbalance_seconds_{}", seconds(back)),
            Self::CancelToAdd(back) => format!("cancel_to_add_seconds_{}", seconds(back)),
        }
    }
}

/// Shares added and cancelled on each side since a book's counting began, in share units, summed exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FlowCounts {
    added_bid: i128,
    added_ask: i128,
    cancelled_bid: i128,
    cancelled_ask: i128,
}

impl FlowCounts {
    pub fn of(flow: &OrderFlow) -> Self {
        let units = |shares: crate::common::market::Shares| i128::from(shares.units());
        Self {
            added_bid: units(flow.added().side(Side::Buy)),
            added_ask: units(flow.added().side(Side::Sell)),
            cancelled_bid: units(flow.cancelled().side(Side::Buy)),
            cancelled_ask: units(flow.cancelled().side(Side::Sell)),
        }
    }

    /// The flow's bid and ask counts.
    fn sides(self, flow: DepthFlow) -> (i128, i128) {
        match flow {
            DepthFlow::Added => (self.added_bid, self.added_ask),
            DepthFlow::Cancelled => (self.cancelled_bid, self.cancelled_ask),
        }
    }

    fn total(self, flow: DepthFlow) -> i128 {
        let (bid, ask) = self.sides(flow);
        bid + ask
    }

    /// These counts less `base`'s, as a window's flow is its cumulative now less its cumulative then.
    fn since(self, base: Self) -> Self {
        Self {
            added_bid: self.added_bid - base.added_bid,
            added_ask: self.added_ask - base.added_ask,
            cancelled_bid: self.cancelled_bid - base.cancelled_bid,
            cancelled_ask: self.cancelled_ask - base.cancelled_ask,
        }
    }
}

impl Monoid for FlowCounts {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        Self {
            added_bid: self.added_bid + other.added_bid,
            added_ask: self.added_ask + other.added_ask,
            cancelled_bid: self.cancelled_bid + other.cancelled_bid,
            cancelled_ask: self.cancelled_ask + other.cancelled_ask,
        }
    }
}

/// Every window in declaration order, so a window's position is its discriminant.
const WINDOWS: [DepthWindow; 3] = [
    DepthWindow::Five,
    DepthWindow::Thirty,
    DepthWindow::OneHundredTwenty,
];

/// Every band in declaration order, so a band's position is its discriminant.
const BANDS: [DepthBand; 2] = [DepthBand::Ten, DepthBand::Fifty];

/// The longest a depth feature reads back, past which a trail keeps only the one count still answering it.
const LONGEST: DepthWindow = DepthWindow::OneHundredTwenty;

/// One venue's sampled book for a name: its latest levels, its flow back to the longest window before its latest
/// state, and its flow as it stood at the open.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DepthTrail {
    bids: Vec<Level>,
    asks: Vec<Level>,
    flows: VecDeque<(DateTime<Utc>, FlowCounts)>,
    at_open: FlowCounts,
}

impl DepthTrail {
    /// Records `state`, which must not precede the latest pushed; a state known at or before `open` is the open's.
    pub fn push(&mut self, open: DateTime<Utc>, state: &DepthState) {
        let (at, counts) = (state.known_at(), FlowCounts::of(&state.flow()));
        debug_assert!(
            self.flows.back().is_none_or(|(latest, _)| *latest <= at),
            "a depth trail is pushed in instant order"
        );
        self.bids = state.bids().to_vec();
        self.asks = state.asks().to_vec();
        if at <= open {
            self.at_open = counts;
        }
        match self.flows.back_mut() {
            Some((latest, held)) if *latest == at => *held = counts,
            Some(_) | None => self.flows.push_back((at, counts)),
        }
        let oldest_read = at - LONGEST.back().duration();
        while self
            .flows
            .get(1)
            .is_some_and(|(second, _)| *second <= oldest_read)
        {
            self.flows.pop_front();
        }
    }

    /// The flow at or before `instant`, zero before the first state; `instant` must not precede the latest state by
    /// more than the longest window.
    pub fn flow_at_or_before(&self, instant: DateTime<Utc>) -> FlowCounts {
        let after = self.flows.partition_point(|(at, _)| *at <= instant);
        after
            .checked_sub(1)
            .map_or(FlowCounts::empty(), |index| self.flows[index].1)
    }
}

/// One side's shares at the touch, and within and behind each band, in share units.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct SideDepth {
    touch: i128,
    band: [i128; 2],
    behind: [i128; 2],
}

/// The venues' summed books at a read, where the summed touch is two-sided and not crossed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SummedTouch {
    bid: SideDepth,
    ask: SideDepth,
    venues_at_touch: u32,
}

/// A name's depth read at one instant, from which every depth feature is measured.
#[derive(Debug, Clone, PartialEq)]
pub struct DepthReading {
    touch: Result<SummedTouch, Unmeasured>,
    now: FlowCounts,
    opened: FlowCounts,
    back: [FlowCounts; 3],
    seconds_since_open: f64,
}

/// Every venue's trail of one name.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DepthBook(BTreeMap<Dataset, DepthTrail>);

impl DepthBook {
    pub fn apply(&mut self, update: &DepthUpdate, open: DateTime<Utc>) {
        match self.0.get_mut(update.venue()) {
            Some(trail) => trail.push(open, update.state()),
            None => {
                let mut trail = DepthTrail::default();
                trail.push(open, update.state());
                self.0.insert(update.venue().clone(), trail);
            }
        }
    }

    /// The venues' books summed at `at`, which must not precede any state applied, or `NoDepthYet` before the first.
    pub fn read(&self, at: DateTime<Utc>, open: DateTime<Utc>) -> Result<DepthReading, Unmeasured> {
        if self.0.is_empty() {
            return Err(Unmeasured::NoDepthYet);
        }
        Ok(DepthReading {
            touch: self.touch(),
            now: self.summed(|trail| trail.flow_at_or_before(at)),
            opened: self.summed(|trail| trail.at_open),
            back: WINDOWS.map(|window| {
                self.summed(|trail| trail.flow_at_or_before(at - window.back().duration()))
            }),
            seconds_since_open: seconds(at - open),
        })
    }

    /// One count of every venue's trail, summed across the venues.
    fn summed(&self, count: impl Fn(&DepthTrail) -> FlowCounts) -> FlowCounts {
        self.0
            .values()
            .map(count)
            .fold(FlowCounts::empty(), FlowCounts::combine)
    }

    fn touch(&self) -> Result<SummedTouch, Unmeasured> {
        let best = |levels: fn(&DepthTrail) -> &[Level], pick: fn(i64, i64) -> i64| {
            self.0
                .values()
                .filter_map(|trail| levels(trail).first())
                .map(|level| level.price().ticks())
                .reduce(pick)
        };
        let (Some(best_bid), Some(best_ask)) = (
            best(|trail| &trail.bids, i64::max),
            best(|trail| &trail.asks, i64::min),
        ) else {
            return Err(Unmeasured::DepthOneSided);
        };
        if best_bid > best_ask {
            return Err(Unmeasured::DepthCrossed);
        }
        let both = i128::from(best_bid) + i128::from(best_ask);
        let mut summed = SummedTouch {
            bid: SideDepth::default(),
            ask: SideDepth::default(),
            venues_at_touch: 0,
        };
        for trail in self.0.values() {
            let mut at_touch = false;
            for (levels, depth, touch, side) in [
                (&trail.bids, &mut summed.bid, best_bid, Side::Buy),
                (&trail.asks, &mut summed.ask, best_ask, Side::Sell),
            ] {
                for level in levels {
                    let (price, shares) =
                        (level.price().ticks(), i128::from(level.shares().units()));
                    // Within the band in integer ticks: 10000 x |2p - (bid + ask)| <= band x (bid + ask).
                    let distance = match side {
                        Side::Buy => both - 2 * i128::from(price),
                        Side::Sell => 2 * i128::from(price) - both,
                    };
                    if price == touch {
                        depth.touch += shares;
                        at_touch = true;
                    }
                    for band in BANDS {
                        if 10_000 * distance <= i128::from(band.basis_points()) * both {
                            depth.band[band as usize] += shares;
                            if price != touch {
                                depth.behind[band as usize] += shares;
                            }
                        }
                    }
                }
            }
            summed.venues_at_touch += u32::from(at_touch);
        }
        Ok(summed)
    }
}

impl DepthReading {
    /// `feature` at this reading, with the name's mean print size in share units where it has printed.
    pub fn measure(&self, feature: DepthFeature, mean_print_size: FeatureValue) -> FeatureValue {
        let imbalance = |bid: i128, ask: i128| ratio((bid - ask) as f64, (bid + ask) as f64);
        let window = |back: DepthWindow| self.now.since(self.back[back as usize]);
        let band = |band: DepthBand| band as usize;
        match feature {
            DepthFeature::ImbalanceTouch => {
                let touch = self.touch?;
                imbalance(touch.bid.touch, touch.ask.touch)
            }
            DepthFeature::ImbalanceBand(each) => {
                let touch = self.touch?;
                imbalance(touch.bid.band[band(each)], touch.ask.band[band(each)])
            }
            DepthFeature::TouchRelative => {
                let touch = self.touch?;
                ratio(
                    (touch.bid.touch + touch.ask.touch) as f64 / 2.0,
                    mean_print_size?,
                )
            }
            DepthFeature::BehindBand(each) => {
                let touch = self.touch?;
                ratio(
                    (touch.bid.behind[band(each)] + touch.ask.behind[band(each)]) as f64,
                    (touch.bid.touch + touch.ask.touch) as f64,
                )
            }
            DepthFeature::ImbalanceBehindBandTen => {
                let touch = self.touch?;
                let ten = band(DepthBand::Ten);
                imbalance(touch.bid.behind[ten], touch.ask.behind[ten])
            }
            DepthFeature::VenuesAtTouch => Ok(f64::from(self.touch?.venues_at_touch)),
            DepthFeature::Intensity { flow, back } => {
                let since_open = self.now.since(self.opened).total(flow) as f64;
                let rate = ratio(since_open, self.seconds_since_open)?;
                let total = window(back).total(flow) as f64;
                ratio(total / f64::from(back.back().seconds().get()), rate)
            }
            DepthFeature::Imbalance { flow, back } => {
                let (bid, ask) = window(back).sides(flow);
                imbalance(bid, ask)
            }
            DepthFeature::CancelToAdd(back) => {
                let counts = window(back);
                ratio(
                    counts.total(DepthFlow::Cancelled) as f64,
                    counts.total(DepthFlow::Added) as f64,
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeDelta, TimeZone};
    use proptest::prelude::*;

    use super::*;
    use crate::common::market::order_book::{OrderCount, Sided};
    use crate::common::market::{Price, Shares, Symbol};
    use crate::common::monoid::laws;

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn open() -> DateTime<Utc> {
        instant(0)
    }

    /// A book known at `milliseconds`, levels as (cents, shares) best first, flow as added bid and ask then cancelled
    /// bid and ask, in shares.
    fn state(
        milliseconds: i64,
        bids: &[(i64, u64)],
        asks: &[(i64, u64)],
        flow: [u64; 4],
    ) -> DepthState {
        let levels = |levels: &[(i64, u64)]| {
            levels
                .iter()
                .map(|(cents, shares)| {
                    Level::new(
                        Price::from_ticks(cents * 10_000).unwrap(),
                        Shares::whole(*shares).unwrap(),
                    )
                })
                .collect()
        };
        let whole = |shares: u64| Shares::whole(shares).unwrap();
        let flow = OrderFlow::new(
            Sided::new(whole(flow[0]), whole(flow[1])),
            Sided::new(whole(flow[2]), whole(flow[3])),
            Sided::default(),
            Sided::new(OrderCount::new(1), OrderCount::new(1)),
            Sided::default(),
        );
        let at = instant(milliseconds);
        DepthState::new(at, at, levels(bids), levels(asks), flow).unwrap()
    }

    fn update(venue: &str, state: DepthState) -> DepthUpdate {
        DepthUpdate::new(
            Symbol::new("AAA").unwrap(),
            Dataset::new(venue).unwrap(),
            state,
        )
    }

    fn book(updates: &[DepthUpdate]) -> DepthBook {
        let mut book = DepthBook::default();
        for update in updates {
            book.apply(update, open());
        }
        book
    }

    fn assert_near(value: FeatureValue, expected: f64) {
        let value = value.unwrap();
        assert!(
            (value - expected).abs() <= 1e-12 * expected.abs().max(1.0),
            "{value} against {expected}"
        );
    }

    /// `back[back as usize]` reads a window's own count only while each table lists its variants at their discriminants.
    #[test]
    fn test_each_window_and_band_sits_at_its_own_discriminant() {
        for window in [
            DepthWindow::Five,
            DepthWindow::Thirty,
            DepthWindow::OneHundredTwenty,
        ] {
            assert_eq!(WINDOWS[window as usize], window);
        }
        for band in [DepthBand::Ten, DepthBand::Fifty] {
            assert_eq!(BANDS[band as usize], band);
        }
    }

    #[test]
    fn test_venues_sum_into_one_touch_and_their_flow_is_read_back_and_since_the_open() {
        let book = book(&[
            update(
                "XNAS.ITCH",
                state(
                    -1_000,
                    &[(1000, 100)],
                    &[(1002, 100)],
                    [1000, 2000, 100, 200],
                ),
            ),
            update(
                "XNAS.ITCH",
                state(
                    10_000,
                    &[(1000, 300), (999, 200)],
                    &[(1001, 100), (1005, 400)],
                    [5000, 4000, 1100, 700],
                ),
            ),
            update(
                "XBOS.ITCH",
                state(
                    50_000,
                    &[(1000, 100), (998, 50)],
                    &[(1002, 600)],
                    [600, 300, 60, 0],
                ),
            ),
        ]);
        let reading = book.read(instant(60_000), open()).unwrap();
        let mean_print_size = Ok(50.0 * 1e6);
        let measure = |feature| reading.measure(feature, mean_print_size);
        assert_near(measure(DepthFeature::ImbalanceTouch), 0.6);
        assert_near(measure(DepthFeature::ImbalanceBand(DepthBand::Ten)), 0.6);
        assert_near(
            measure(DepthFeature::ImbalanceBand(DepthBand::Fifty)),
            -450.0 / 1750.0,
        );
        assert_near(measure(DepthFeature::TouchRelative), 5.0);
        assert_near(measure(DepthFeature::BehindBand(DepthBand::Ten)), 0.0);
        assert_near(measure(DepthFeature::BehindBand(DepthBand::Fifty)), 2.5);
        assert_eq!(
            measure(DepthFeature::ImbalanceBehindBandTen),
            Err(Unmeasured::ZeroDenominator)
        );
        assert_eq!(measure(DepthFeature::VenuesAtTouch), Ok(2.0));
        let (added, cancelled) = (DepthFlow::Added, DepthFlow::Cancelled);
        let intensity = |flow, back| measure(DepthFeature::Intensity { flow, back });
        let imbalance = |flow, back| measure(DepthFeature::Imbalance { flow, back });
        // Since the open, 6,900 shares were added and 1,560 cancelled over sixty seconds.
        assert_near(intensity(added, DepthWindow::Five), 0.0);
        assert_eq!(
            imbalance(added, DepthWindow::Five),
            Err(Unmeasured::ZeroDenominator)
        );
        assert_eq!(
            measure(DepthFeature::CancelToAdd(DepthWindow::Five)),
            Err(Unmeasured::ZeroDenominator)
        );
        assert_near(
            intensity(added, DepthWindow::Thirty),
            (900.0 / 30.0) / (6900.0 / 60.0),
        );
        assert_near(imbalance(added, DepthWindow::Thirty), 300.0 / 900.0);
        assert_near(
            intensity(cancelled, DepthWindow::Thirty),
            (60.0 / 30.0) / (1560.0 / 60.0),
        );
        assert_near(imbalance(cancelled, DepthWindow::Thirty), 1.0);
        assert_near(
            measure(DepthFeature::CancelToAdd(DepthWindow::Thirty)),
            60.0 / 900.0,
        );
        // Two minutes back reaches before every state, so the window holds all the flow counted.
        assert_near(
            intensity(added, DepthWindow::OneHundredTwenty),
            (9900.0 / 120.0) / (6900.0 / 60.0),
        );
        assert_near(
            imbalance(added, DepthWindow::OneHundredTwenty),
            1300.0 / 9900.0,
        );
        assert_near(
            intensity(cancelled, DepthWindow::OneHundredTwenty),
            (1860.0 / 120.0) / (1560.0 / 60.0),
        );
        assert_near(
            imbalance(cancelled, DepthWindow::OneHundredTwenty),
            460.0 / 1860.0,
        );
        assert_near(
            measure(DepthFeature::CancelToAdd(DepthWindow::OneHundredTwenty)),
            1860.0 / 9900.0,
        );
    }

    #[test]
    fn test_a_one_sided_or_crossed_sum_leaves_the_touch_unmeasured_and_the_flow_read() {
        let one_sided = book(&[update(
            "XNAS.ITCH",
            state(0, &[(1000, 1)], &[], [5, 0, 0, 0]),
        )]);
        let crossed = book(&[
            update(
                "XNAS.ITCH",
                state(0, &[(1001, 1)], &[(1002, 1)], [5, 0, 0, 0]),
            ),
            update("XBOS.ITCH", state(0, &[(999, 1)], &[(1000, 1)], [0; 4])),
        ]);
        let locked = book(&[
            update(
                "XNAS.ITCH",
                state(0, &[(1001, 1)], &[(1002, 1)], [5, 0, 0, 0]),
            ),
            update("XBOS.ITCH", state(0, &[(1000, 1)], &[(1001, 3)], [0; 4])),
        ]);
        let flow = DepthFeature::Imbalance {
            flow: DepthFlow::Added,
            back: DepthWindow::Five,
        };
        for (book, cause) in [
            (one_sided, Unmeasured::DepthOneSided),
            (crossed, Unmeasured::DepthCrossed),
        ] {
            let reading = book.read(instant(1_000), open()).unwrap();
            for feature in DepthFeature::all() {
                let value = reading.measure(feature, Ok(1.0));
                match feature {
                    DepthFeature::Intensity { .. }
                    | DepthFeature::Imbalance { .. }
                    | DepthFeature::CancelToAdd(_) => assert_ne!(value, Err(cause)),
                    DepthFeature::ImbalanceTouch
                    | DepthFeature::ImbalanceBand(_)
                    | DepthFeature::TouchRelative
                    | DepthFeature::BehindBand(_)
                    | DepthFeature::ImbalanceBehindBandTen
                    | DepthFeature::VenuesAtTouch => assert_eq!(value, Err(cause), "{feature:?}"),
                }
            }
            assert_eq!(reading.measure(flow, Ok(1.0)), Ok(1.0));
        }
        // Locked across venues is a touch: one bid share against three ask shares, both venues at it.
        let reading = locked.read(instant(1_000), open()).unwrap();
        assert_eq!(
            reading.measure(DepthFeature::ImbalanceTouch, Ok(1.0)),
            Ok(-0.5)
        );
        assert_eq!(
            reading.measure(DepthFeature::VenuesAtTouch, Ok(1.0)),
            Ok(2.0)
        );
        assert_eq!(
            DepthBook::default().read(instant(0), open()),
            Err(Unmeasured::NoDepthYet)
        );
    }

    #[test]
    fn test_depth_columns_spell_the_event_tables() {
        let columns: Vec<String> = DepthFeature::all().map(DepthFeature::column).collect();
        assert_eq!(
            columns,
            [
                "depth_imbalance_touch",
                "depth_imbalance_band_10",
                "depth_imbalance_band_50",
                "depth_touch_relative",
                "depth_behind_band_10",
                "depth_behind_band_50",
                "depth_imbalance_behind_band_10",
                "depth_venues_at_touch",
                "order_arrival_seconds_5",
                "order_arrival_imbalance_seconds_5",
                "cancel_intensity_seconds_5",
                "cancel_imbalance_seconds_5",
                "cancel_to_add_seconds_5",
                "order_arrival_seconds_30",
                "order_arrival_imbalance_seconds_30",
                "cancel_intensity_seconds_30",
                "cancel_imbalance_seconds_30",
                "cancel_to_add_seconds_30",
                "order_arrival_seconds_120",
                "order_arrival_imbalance_seconds_120",
                "cancel_intensity_seconds_120",
                "cancel_imbalance_seconds_120",
                "cancel_to_add_seconds_120",
            ]
        );
    }

    /// Every depth feature from the whole history of `states`, each venue's state at an instant found by scanning
    /// every state, as the event table's as-of join finds it.
    fn scanned(
        states: &[(usize, DepthState)],
        at: DateTime<Utc>,
        mean_print_size: FeatureValue,
    ) -> Vec<FeatureValue> {
        let as_of = |venue: usize, instant: DateTime<Utc>| {
            states
                .iter()
                .rev()
                .find(|(each, state)| *each == venue && state.known_at() <= instant)
                .map(|(_, state)| state)
        };
        let venues: Vec<usize> = (0..3)
            .filter(|venue| states.iter().any(|(each, _)| each == venue))
            .collect();
        let flow = |instant: DateTime<Utc>| {
            let mut sums = [0_i128; 4];
            for venue in &venues {
                if let Some(state) = as_of(*venue, instant) {
                    let flow = state.flow();
                    let counts = [
                        flow.added().side(Side::Buy),
                        flow.added().side(Side::Sell),
                        flow.cancelled().side(Side::Buy),
                        flow.cancelled().side(Side::Sell),
                    ];
                    for (sum, count) in sums.iter_mut().zip(counts) {
                        *sum += i128::from(count.units());
                    }
                }
            }
            sums
        };
        let now = flow(at);
        let opened = flow(open());
        let books: Vec<&DepthState> = venues
            .iter()
            .filter_map(|venue| as_of(*venue, at))
            .collect();
        let best_bid = books
            .iter()
            .flat_map(|book| book.bids())
            .map(|level| level.price())
            .max();
        let best_ask = books
            .iter()
            .flat_map(|book| book.asks())
            .map(|level| level.price())
            .min();
        let touch = match (best_bid, best_ask) {
            (Some(bid), Some(ask)) if bid <= ask => Ok((bid.ticks(), ask.ticks())),
            (Some(_), Some(_)) => Err(Unmeasured::DepthCrossed),
            (None, _) | (_, None) => Err(Unmeasured::DepthOneSided),
        };
        let shares =
            |side: Side, keep: &dyn Fn(i64, i64, i64) -> bool| -> Result<f64, Unmeasured> {
                let (bid, ask) = touch?;
                let mut total = 0_i128;
                for book in &books {
                    let levels = match side {
                        Side::Buy => book.bids(),
                        Side::Sell => book.asks(),
                    };
                    for level in levels {
                        if keep(level.price().ticks(), bid, ask) {
                            total += i128::from(level.shares().units());
                        }
                    }
                }
                Ok(total as f64)
            };
        let within = |side: Side, band: i64| {
            move |price: i64, bid: i64, ask: i64| {
                let distance = match side {
                    Side::Buy => bid + ask - 2 * price,
                    Side::Sell => 2 * price - bid - ask,
                };
                i128::from(10_000 * distance) <= i128::from(band) * i128::from(bid + ask)
            }
        };
        let at_touch = |side: Side| {
            move |price: i64, bid: i64, ask: i64| match side {
                Side::Buy => price == bid,
                Side::Sell => price == ask,
            }
        };
        let quotient = |numerator: f64, denominator: f64| match denominator == 0.0 {
            true => Err(Unmeasured::ZeroDenominator),
            false => Ok(numerator / denominator),
        };
        let seconds_since_open = (at - open()).num_nanoseconds().unwrap() as f64 / 1e9;
        let behind = |points: i64| -> Result<(f64, f64), Unmeasured> {
            let side_behind = |side: Side| {
                let inside = within(side, points);
                let touch = at_touch(side);
                shares(side, &move |price, bid, ask| {
                    inside(price, bid, ask) && !touch(price, bid, ask)
                })
            };
            Ok((side_behind(Side::Buy)?, side_behind(Side::Sell)?))
        };
        let window = |kind: DepthFlow, back: DepthWindow| {
            let then = flow(at - back.back().duration());
            let (bid, ask) = match kind {
                DepthFlow::Added => (0, 1),
                DepthFlow::Cancelled => (2, 3),
            };
            let since = (now[bid] + now[ask] - opened[bid] - opened[ask]) as f64;
            (now[bid] - then[bid], now[ask] - then[ask], since)
        };
        let touch_bid = shares(Side::Buy, &at_touch(Side::Buy));
        let touch_ask = shares(Side::Sell, &at_touch(Side::Sell));
        DepthFeature::all()
            .map(|feature| match feature {
                DepthFeature::ImbalanceTouch => {
                    quotient(touch_bid? - touch_ask?, touch_bid? + touch_ask?)
                }
                DepthFeature::ImbalanceBand(band) => {
                    let points = i64::from(band.basis_points());
                    let bid = shares(Side::Buy, &within(Side::Buy, points))?;
                    let ask = shares(Side::Sell, &within(Side::Sell, points))?;
                    quotient(bid - ask, bid + ask)
                }
                DepthFeature::TouchRelative => {
                    quotient((touch_bid? + touch_ask?) / 2.0, mean_print_size?)
                }
                DepthFeature::BehindBand(band) => {
                    let (bid, ask) = behind(i64::from(band.basis_points()))?;
                    quotient(bid + ask, touch_bid? + touch_ask?)
                }
                DepthFeature::ImbalanceBehindBandTen => {
                    let (bid, ask) = behind(10)?;
                    quotient(bid - ask, bid + ask)
                }
                DepthFeature::VenuesAtTouch => {
                    let (bid, ask) = touch?;
                    Ok(books
                        .iter()
                        .filter(|book| {
                            book.bids().iter().any(|level| level.price().ticks() == bid)
                                || book.asks().iter().any(|level| level.price().ticks() == ask)
                        })
                        .count() as f64)
                }
                DepthFeature::Intensity { flow: kind, back } => {
                    let (bid, ask, since) = window(kind, back);
                    let rate = quotient(since, seconds_since_open)?;
                    let seconds = f64::from(back.back().seconds().get());
                    quotient((bid + ask) as f64 / seconds, rate)
                }
                DepthFeature::Imbalance { flow: kind, back } => {
                    let (bid, ask, _) = window(kind, back);
                    quotient((bid - ask) as f64, (bid + ask) as f64)
                }
                DepthFeature::CancelToAdd(back) => {
                    let (cancelled_bid, cancelled_ask, _) = window(DepthFlow::Cancelled, back);
                    let (added_bid, added_ask, _) = window(DepthFlow::Added, back);
                    quotient(
                        (cancelled_bid + cancelled_ask) as f64,
                        (added_bid + added_ask) as f64,
                    )
                }
            })
            .collect()
    }

    /// A venue, a gap in milliseconds, bid and ask levels as (cents, shares) best first, and the flow.
    type Generated = (usize, i64, Vec<(i64, u64)>, Vec<(i64, u64)>, [u64; 4]);

    fn any_state() -> impl Strategy<Value = Generated> {
        (
            0..3usize,
            0..40_000i64,
            (
                995..1005i64,
                prop::collection::vec((1..3i64, 1..400u64), 0..4),
            ),
            (-1..6i64, prop::collection::vec((1..3i64, 1..400u64), 0..4)),
            [0..5_000u64, 0..5_000u64, 0..5_000u64, 0..5_000u64],
        )
            .prop_map(
                |(venue, gap, (top, bid_steps), (spread, ask_steps), flow)| {
                    let walk = |start: i64, steps: Vec<(i64, u64)>, direction: i64| {
                        let mut price = start;
                        steps
                            .into_iter()
                            .map(|(step, shares)| {
                                let level = (price, shares);
                                price += direction * step;
                                level
                            })
                            .collect()
                    };
                    (
                        venue,
                        gap,
                        walk(top, bid_steps, -1),
                        walk(top + spread, ask_steps, 1),
                        flow,
                    )
                },
            )
    }

    proptest! {
        /// Law 7 for depth: every feature equals the one scanned from the whole history, across trails cut back to
        /// the longest window and states from before the open.
        #[test]
        fn property_depth_reads_equal_a_scan_of_every_state(
            states in prop::collection::vec(any_state(), 1..40),
            start in -150_000..30_000i64,
            after in 0..200_000i64,
            mean in prop::option::of(1.0..1e9f64),
        ) {
            let mut at = start;
            let venues = ["XNAS.ITCH", "XBOS.ITCH", "XPSX.ITCH"];
            let states: Vec<(usize, DepthState)> = states
                .into_iter()
                .map(|(venue, gap, bids, asks, flow)| {
                    at += gap;
                    (venue, state(at, &bids, &asks, flow))
                })
                .collect();
            let read_at = instant(at + after).max(open() + TimeDelta::milliseconds(1));
            let mut book = DepthBook::default();
            for (venue, state) in &states {
                book.apply(&update(venues[*venue], state.clone()), open());
            }
            let mean_print_size = mean.ok_or(Unmeasured::NoPrintYet);
            let reading = book.read(read_at, open()).unwrap();
            let read: Vec<FeatureValue> =
                DepthFeature::all().map(|feature| reading.measure(feature, mean_print_size)).collect();
            let expected = scanned(&states, read_at, mean_print_size);
            prop_assert_eq!(read.len(), 23);
            for ((feature, value), expected) in DepthFeature::all().zip(read).zip(expected) {
                match (value, expected) {
                    (Ok(value), Ok(expected)) => prop_assert!(
                        (value - expected).abs() <= 1e-12 * expected.abs().max(1.0),
                        "{:?}: {} against {}", feature, value, expected
                    ),
                    (value, expected) => prop_assert_eq!(value, expected, "{:?}", feature),
                }
            }
        }

        /// Summing venues' flow is a commutative monoid, so the venues' order never changes a read.
        #[test]
        fn property_flow_counts_are_a_commutative_monoid(
            counts in prop::collection::vec([0..1_000_000_000i128, 0..1_000_000_000i128, 0..1_000_000_000i128, 0..1_000_000_000i128], 3),
        ) {
            let [first, second, third] = [0, 1, 2].map(|index| {
                let [added_bid, added_ask, cancelled_bid, cancelled_ask] = counts[index];
                FlowCounts { added_bid, added_ask, cancelled_bid, cancelled_ask }
            });
            laws::check(first, second, third)?;
        }
    }
}
