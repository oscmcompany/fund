//! A name's state copied out at a read: the decision's touch and every feature, never a forward value.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use chrono::{DateTime, TimeDelta, Utc};
use strum::IntoEnumIterator;

use super::decay::HalfLife;
use super::depth::DepthFeature;
use super::event::EventNumber;
use super::halt::HaltState;
use super::lookback::{PrintWindow, QuoteWindow, SecondsBack, UpdatesBack};
pub use crate::common::market::IndexName;
use crate::common::market::Symbol;
use crate::common::order::DecisionQuote;

/// Why a feature holds no value at a read.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Unmeasured {
    /// The window reaches back before the name's first quote, or past fewer updates than it counts.
    BeforeFirstLookback,
    ZeroDenominator,
    /// The name's mid has not changed since its first quote.
    NoMidChangeYet,
    /// No print of the name, or for market flow no second of the market's prints, has been folded.
    NoPrintYet,
    /// No print of the name has been a sweep at a price off the mid.
    NoSweepYet,
    /// No print of the name has been eligible to set the session's high and low.
    NoEligiblePrintYet,
    /// The index name has held no valid quote.
    NoIndexQuote,
    /// The name's daily closes before the session hold no close, or no return, the value reads.
    NoDailyHistory,
    /// Every daily return the value reads was left out for reaching the daily return limit.
    PastDailyReturnLimit,
    /// The name is SPY, the index its daily features are read against.
    TheIndexItself,
    /// No venue's book of the name has been folded.
    NoDepthYet,
    /// The venues' summed book holds no bid or no ask.
    DepthOneSided,
    /// The venues' best bid is above their best ask, as books sampled apart can be.
    DepthCrossed,
}

/// One input to a decision; `FeatureValue` rather than a measurement, which in this repository is a study's reading.
pub type FeatureValue = Result<f64, Unmeasured>;

/// What a read measures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Feature {
    QuoteImbalance,
    MicropriceOffset,
    SpreadBasisPoints,
    SpreadRelative,
    OneTickSpread,
    SecondsSinceMidChange,
    ScreenQuoteAge,
    ScreenTrailingSpread,
    QuoteRate,
    QuoteUpdatesAtRead,
    /// The mid now against the mid the window back, in basis points.
    Return(QuoteWindow),
    ReturnSinceOpen,
    LogMid,
    /// Signed quote flow over its magnitude across the window.
    OrderFlow(QuoteWindow),
    Volatility(SecondsBack),
    VolatilityPerMinute,
    LargestMidStepSecondsFive,
    DecayedMeanDistance(HalfLife),
    DecayedOrderFlow(HalfLife),
    DecayedVolatility(HalfLife),
    MinutesSinceOpen,
    MinutesToClose,
    /// The touch's mean size over the session's mean print size.
    TouchDepth,
    /// Signed over total shares across the window, each print signed against the mid before its instant.
    TradeSign(PrintWindow),
    Sweep(PrintWindow),
    SecondsSinceSweep,
    LastSweepSide,
    BlockSecondsOneHundredTwenty,
    OddLotPrintsFifty,
    /// Off-exchange shares signed by the retail side their price marks, over the last fifty prints.
    RetailPrintsFifty,
    RetailShare,
    OffExchangeShare,
    MidpointShare,
    PrintSizeRelative,
    /// The rate of prints across the window over the session's rate.
    IntensitySeconds(SecondsBack),
    VolumeWeightedAveragePriceDistance,
    RangePosition,
    /// The index's microprice now against the window back, in basis points.
    IndexLead {
        index: IndexName,
        back: SecondsBack,
    },
    IndexOrderFlowSecondsThirty,
    MarketTradeSignSecondsThirty,
    ResidualReturnEighteenHundred,
    DollarVolumeRank,
    /// The session's first mid against the previous daily close, in basis points.
    OvernightGap,
    Beta,
    DailyVolatilityTwenty,
    PreviousReturn,
    BetaDays,
    Industry,
    Depth(DepthFeature),
}

static ALL: LazyLock<Vec<Feature>> =
    LazyLock::new(|| {
        let windows: Vec<QuoteWindow> = SecondsBack::iter()
            .map(QuoteWindow::Seconds)
            .chain(UpdatesBack::iter().map(QuoteWindow::Updates))
            .collect();
        let print_windows: Vec<PrintWindow> = SecondsBack::iter()
            .map(PrintWindow::Seconds)
            .chain(UpdatesBack::iter().map(PrintWindow::Prints))
            .collect();
        [
            Feature::QuoteImbalance,
            Feature::MicropriceOffset,
            Feature::SpreadBasisPoints,
            Feature::SpreadRelative,
            Feature::OneTickSpread,
            Feature::SecondsSinceMidChange,
            Feature::ScreenQuoteAge,
            Feature::ScreenTrailingSpread,
            Feature::QuoteRate,
            Feature::QuoteUpdatesAtRead,
        ]
        .into_iter()
        .chain(windows.iter().copied().map(Feature::Return))
        .chain([Feature::ReturnSinceOpen, Feature::LogMid])
        .chain(windows.iter().copied().map(Feature::OrderFlow))
        .chain(SecondsBack::iter().map(Feature::Volatility))
        .chain([
            Feature::VolatilityPerMinute,
            Feature::LargestMidStepSecondsFive,
        ])
        .chain(HalfLife::all().map(Feature::DecayedMeanDistance))
        .chain(HalfLife::all().map(Feature::DecayedOrderFlow))
        .chain(HalfLife::all().map(Feature::DecayedVolatility))
        .chain([Feature::MinutesSinceOpen, Feature::MinutesToClose])
        .chain([Feature::TouchDepth])
        .chain(print_windows.iter().copied().map(Feature::TradeSign))
        .chain(print_windows.iter().copied().map(Feature::Sweep))
        .chain([
            Feature::SecondsSinceSweep,
            Feature::LastSweepSide,
            Feature::BlockSecondsOneHundredTwenty,
            Feature::OddLotPrintsFifty,
            Feature::RetailPrintsFifty,
            Feature::RetailShare,
            Feature::OffExchangeShare,
            Feature::MidpointShare,
            Feature::PrintSizeRelative,
        ])
        .chain(SecondsBack::iter().map(Feature::IntensitySeconds))
        .chain([
            Feature::VolumeWeightedAveragePriceDistance,
            Feature::RangePosition,
        ])
        .chain(IndexName::iter().flat_map(|index| {
            SecondsBack::iter().map(move |back| Feature::IndexLead { index, back })
        }))
        .chain([
            Feature::IndexOrderFlowSecondsThirty,
            Feature::MarketTradeSignSecondsThirty,
            Feature::ResidualReturnEighteenHundred,
            Feature::DollarVolumeRank,
            Feature::OvernightGap,
            Feature::Beta,
            Feature::DailyVolatilityTwenty,
            Feature::PreviousReturn,
            Feature::BetaDays,
            Feature::Industry,
        ])
        .chain(DepthFeature::all().map(Feature::Depth))
        .collect()
    });

static POSITIONS: LazyLock<BTreeMap<Feature, usize>> = LazyLock::new(|| {
    ALL.iter()
        .enumerate()
        .map(|(index, feature)| (*feature, index))
        .collect()
});

/// Which features a walk reads and tallies: a walk with a depth stream adds the depth features after every other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeatureSet {
    WithoutDepth,
    WithDepth,
}

impl FeatureSet {
    /// The set's features in a fixed order; the set without depth is a prefix of the one with it.
    pub fn features(self) -> &'static [Feature] {
        match self {
            Self::WithoutDepth => &ALL[..ALL.len() - DepthFeature::all().count()],
            Self::WithDepth => &ALL,
        }
    }

    pub fn holds(self, feature: Feature) -> bool {
        feature.index() < self.features().len()
    }
}

impl Feature {
    /// Every feature a read carries without a depth stream, which a sample's columns follow.
    pub fn all() -> &'static [Feature] {
        FeatureSet::WithoutDepth.features()
    }

    /// The feature's position in `FeatureSet::WithDepth`'s features.
    pub fn index(self) -> usize {
        POSITIONS[&self]
    }

    /// The feature whose `column` is `column`, if any.
    pub fn from_column(column: &str) -> Option<Feature> {
        ALL.iter()
            .copied()
            .find(|feature| feature.column() == column)
    }

    /// The feature's column name, which samples and studies read it under.
    pub fn column(self) -> String {
        let seconds = |back: SecondsBack| back.seconds().get();
        let window = |window: QuoteWindow| match window {
            QuoteWindow::Seconds(back) => format!("seconds_{}", seconds(back)),
            QuoteWindow::Updates(back) => format!("events_{}", back.updates()),
        };
        let print_window = |window: PrintWindow| match window {
            PrintWindow::Seconds(back) => format!("seconds_{}", seconds(back)),
            PrintWindow::Prints(back) => format!("events_{}", back.updates()),
        };
        match self {
            Self::QuoteImbalance => "quote_imbalance".into(),
            Self::MicropriceOffset => "microprice_offset".into(),
            Self::SpreadBasisPoints => "spread_basis_points".into(),
            Self::SpreadRelative => "spread_relative".into(),
            Self::OneTickSpread => "one_tick_spread".into(),
            Self::SecondsSinceMidChange => "seconds_since_mid_change".into(),
            Self::ScreenQuoteAge => "screen_quote_age".into(),
            Self::ScreenTrailingSpread => "screen_trailing_spread".into(),
            Self::QuoteRate => "quote_rate".into(),
            Self::QuoteUpdatesAtRead => "quote_updates_at_read".into(),
            Self::Return(QuoteWindow::Seconds(back)) => format!("return_{}", seconds(back)),
            Self::Return(updates @ QuoteWindow::Updates(_)) => {
                format!("return_{}", window(updates))
            }
            Self::ReturnSinceOpen => "return_since_open".into(),
            Self::LogMid => "log_mid".into(),
            Self::OrderFlow(back) => format!("order_flow_{}", window(back)),
            Self::Volatility(back) => format!("volatility_{}", seconds(back)),
            Self::VolatilityPerMinute => "volatility_per_minute".into(),
            Self::LargestMidStepSecondsFive => "largest_mid_step_seconds_5".into(),
            Self::DecayedMeanDistance(half_life) => {
                format!("decayed_mean_distance_{}", seconds(half_life.0))
            }
            Self::DecayedOrderFlow(half_life) => {
                format!("decayed_order_flow_{}", seconds(half_life.0))
            }
            Self::DecayedVolatility(half_life) => {
                format!("decayed_volatility_{}", seconds(half_life.0))
            }
            Self::MinutesSinceOpen => "minutes_since_open".into(),
            Self::MinutesToClose => "minutes_to_close".into(),
            Self::TouchDepth => "touch_depth".into(),
            Self::TradeSign(window) => format!("trade_sign_{}", print_window(window)),
            Self::Sweep(window) => format!("sweep_{}", print_window(window)),
            Self::SecondsSinceSweep => "seconds_since_sweep".into(),
            Self::LastSweepSide => "last_sweep_side".into(),
            Self::BlockSecondsOneHundredTwenty => "block_seconds_120".into(),
            Self::OddLotPrintsFifty => "odd_lot_events_50".into(),
            Self::RetailPrintsFifty => "retail_events_50".into(),
            Self::RetailShare => "retail_share_events_250".into(),
            Self::OffExchangeShare => "off_exchange_share_events_250".into(),
            Self::MidpointShare => "midpoint_share_events_250".into(),
            Self::PrintSizeRelative => "print_size_relative".into(),
            Self::IntensitySeconds(back) => format!("intensity_seconds_{}", seconds(back)),
            Self::VolumeWeightedAveragePriceDistance => "vwap_distance".into(),
            Self::RangePosition => "range_position".into(),
            Self::IndexLead { index, back } => {
                let index: &str = index.into();
                format!("{}_lead_seconds_{}", index.to_lowercase(), seconds(back))
            }
            Self::IndexOrderFlowSecondsThirty => "spy_order_flow_seconds_30".into(),
            Self::MarketTradeSignSecondsThirty => "market_trade_sign_seconds_30".into(),
            Self::ResidualReturnEighteenHundred => "residual_return_1800".into(),
            Self::DollarVolumeRank => "dollar_volume_rank".into(),
            Self::OvernightGap => "overnight_gap".into(),
            Self::Beta => "beta".into(),
            Self::DailyVolatilityTwenty => "daily_volatility_20".into(),
            Self::PreviousReturn => "previous_return".into(),
            Self::BetaDays => "beta_days".into(),
            Self::Industry => "industry".into(),
            Self::Depth(feature) => feature.column(),
        }
    }
}

/// Every feature's value at one read, depth included, in `FeatureSet::WithDepth`'s order.
#[derive(Debug, Clone, PartialEq)]
pub struct Features(Box<[FeatureValue]>);

impl Features {
    /// Each feature's value from `measure`, taken in `FeatureSet::WithDepth`'s order.
    pub fn measure(measure: impl FnMut(Feature) -> FeatureValue) -> Self {
        Self(
            FeatureSet::WithDepth
                .features()
                .iter()
                .copied()
                .map(measure)
                .collect(),
        )
    }

    pub fn get(&self, feature: Feature) -> FeatureValue {
        self.0[feature.index()]
    }

    /// Each of `set`'s features with its value, in the set's order.
    pub fn iter(&self, set: FeatureSet) -> impl Iterator<Item = (Feature, FeatureValue)> + '_ {
        set.features().iter().copied().zip(self.0.iter().copied())
    }
}

/// A name's state at one read: the decision's touch, every feature, and whether the name was halted.
#[derive(Debug, Clone, PartialEq)]
pub struct Read {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: DecisionQuote,
    features: Features,
    halted: HaltState,
}

impl Read {
    pub fn new(
        symbol: Symbol,
        quote: EventNumber,
        at: DateTime<Utc>,
        touch: DecisionQuote,
        features: Features,
        halted: HaltState,
    ) -> Self {
        Self {
            symbol,
            quote,
            at,
            touch,
            features,
            halted,
        }
    }

    /// Whether the name traded at the read or what held it halted; no entry is made on a halted read.
    pub fn halted(&self) -> HaltState {
        self.halted
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The instant's last valid quote update for a scheduled read, or the latest valid update for a read off the
    /// schedule.
    pub fn quote(&self) -> EventNumber {
        self.quote
    }

    /// How long before the read its touch was quoted, `None` when unquoted.
    pub fn quote_age(&self) -> Option<TimeDelta> {
        self.touch.quoted_at().map(|quoted_at| self.at - quoted_at)
    }

    pub fn at(&self) -> DateTime<Utc> {
        self.at
    }

    pub fn touch(&self) -> DecisionQuote {
        self.touch
    }

    pub fn features(&self) -> &Features {
        &self.features
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn test_features_are_read_and_iterated_by_position() {
        let features = Features::measure(|feature| match feature == Feature::LogMid {
            true => Err(Unmeasured::ZeroDenominator),
            false => Ok(feature.column().len() as f64),
        });
        assert_eq!(features.get(Feature::QuoteImbalance), Ok(15.0));
        assert_eq!(features.get(Feature::MinutesToClose), Ok(16.0));
        assert_eq!(
            features.get(Feature::LogMid),
            Err(Unmeasured::ZeroDenominator)
        );
        let iterated: Vec<(Feature, FeatureValue)> = features.iter(FeatureSet::WithDepth).collect();
        assert_eq!(iterated.len(), 150);
        assert_eq!(iterated[0], (Feature::QuoteImbalance, Ok(15.0)));
        assert_eq!(iterated[63], (Feature::MinutesToClose, Ok(16.0)));
        assert_eq!(iterated[102], (Feature::RangePosition, Ok(14.0)));
        assert_eq!(iterated[126], (Feature::Industry, Ok(8.0)));
        assert_eq!(
            iterated[149],
            (
                Feature::Depth(DepthFeature::CancelToAdd(
                    super::super::depth::DepthWindow::OneHundredTwenty
                )),
                Ok(25.0)
            )
        );
        for (feature, value) in iterated {
            assert_eq!(features.get(feature), value);
        }
    }

    #[test]
    fn test_every_feature_has_one_column_and_its_fixed_spelling() {
        let columns: Vec<String> = FeatureSet::WithDepth
            .features()
            .iter()
            .map(|feature| feature.column())
            .collect();
        assert_eq!(columns.iter().collect::<BTreeSet<_>>().len(), columns.len());
        assert_eq!(columns.len(), 150);
        for shared in [
            "quote_imbalance",
            "microprice_offset",
            "spread_basis_points",
            "spread_relative",
            "one_tick_spread",
            "seconds_since_mid_change",
            "screen_quote_age",
            "screen_trailing_spread",
            "quote_rate",
            "quote_updates_at_read",
            "return_5",
            "return_30",
            "return_60",
            "return_300",
            "return_900",
            "return_1800",
            "return_since_open",
            "log_mid",
            "order_flow_seconds_5",
            "order_flow_seconds_30",
            "order_flow_seconds_120",
            "order_flow_events_10",
            "order_flow_events_50",
            "order_flow_events_250",
            "largest_mid_step_seconds_5",
            "volatility_60",
            "volatility_300",
            "volatility_1800",
            "volatility_per_minute",
            "minutes_since_open",
            "minutes_to_close",
            "touch_depth",
            "trade_sign_seconds_5",
            "trade_sign_seconds_30",
            "trade_sign_seconds_120",
            "trade_sign_events_10",
            "trade_sign_events_50",
            "trade_sign_events_250",
            "sweep_seconds_5",
            "sweep_seconds_30",
            "sweep_seconds_120",
            "sweep_events_10",
            "sweep_events_50",
            "sweep_events_250",
            "seconds_since_sweep",
            "last_sweep_side",
            "block_seconds_120",
            "odd_lot_events_50",
            "retail_events_50",
            "retail_share_events_250",
            "off_exchange_share_events_250",
            "midpoint_share_events_250",
            "print_size_relative",
            "intensity_seconds_30",
            "intensity_seconds_120",
            "vwap_distance",
            "range_position",
            "spy_lead_seconds_5",
            "spy_lead_seconds_30",
            "spy_lead_seconds_120",
            "qqq_lead_seconds_5",
            "qqq_lead_seconds_30",
            "qqq_lead_seconds_120",
            "spy_order_flow_seconds_30",
            "market_trade_sign_seconds_30",
            "residual_return_1800",
            "dollar_volume_rank",
            "overnight_gap",
            "beta",
            "daily_volatility_20",
            "previous_return",
            "beta_days",
            "industry",
            "depth_imbalance_touch",
            "depth_touch_relative",
            "depth_venues_at_touch",
            "order_arrival_seconds_120",
            "cancel_to_add_seconds_5",
        ] {
            assert!(columns.iter().any(|column| column == shared), "{shared}");
        }
        assert!(columns.iter().any(|column| column == "return_events_250"));
        for (index, feature) in FeatureSet::WithDepth.features().iter().enumerate() {
            assert_eq!(feature.index(), index, "{feature:?}");
        }
        assert!(
            columns
                .iter()
                .any(|column| column == "decayed_order_flow_1800")
        );
    }

    #[test]
    fn test_a_walk_without_depth_reads_the_columns_it_read_before_depth() {
        let columns: Vec<String> = Feature::all()
            .iter()
            .map(|feature| feature.column())
            .collect();
        assert_eq!(
            columns,
            [
                "quote_imbalance",
                "microprice_offset",
                "spread_basis_points",
                "spread_relative",
                "one_tick_spread",
                "seconds_since_mid_change",
                "screen_quote_age",
                "screen_trailing_spread",
                "quote_rate",
                "quote_updates_at_read",
                "return_5",
                "return_30",
                "return_60",
                "return_120",
                "return_300",
                "return_900",
                "return_1800",
                "return_events_10",
                "return_events_50",
                "return_events_250",
                "return_since_open",
                "log_mid",
                "order_flow_seconds_5",
                "order_flow_seconds_30",
                "order_flow_seconds_60",
                "order_flow_seconds_120",
                "order_flow_seconds_300",
                "order_flow_seconds_900",
                "order_flow_seconds_1800",
                "order_flow_events_10",
                "order_flow_events_50",
                "order_flow_events_250",
                "volatility_5",
                "volatility_30",
                "volatility_60",
                "volatility_120",
                "volatility_300",
                "volatility_900",
                "volatility_1800",
                "volatility_per_minute",
                "largest_mid_step_seconds_5",
                "decayed_mean_distance_5",
                "decayed_mean_distance_30",
                "decayed_mean_distance_60",
                "decayed_mean_distance_120",
                "decayed_mean_distance_300",
                "decayed_mean_distance_900",
                "decayed_mean_distance_1800",
                "decayed_order_flow_5",
                "decayed_order_flow_30",
                "decayed_order_flow_60",
                "decayed_order_flow_120",
                "decayed_order_flow_300",
                "decayed_order_flow_900",
                "decayed_order_flow_1800",
                "decayed_volatility_5",
                "decayed_volatility_30",
                "decayed_volatility_60",
                "decayed_volatility_120",
                "decayed_volatility_300",
                "decayed_volatility_900",
                "decayed_volatility_1800",
                "minutes_since_open",
                "minutes_to_close",
                "touch_depth",
                "trade_sign_seconds_5",
                "trade_sign_seconds_30",
                "trade_sign_seconds_60",
                "trade_sign_seconds_120",
                "trade_sign_seconds_300",
                "trade_sign_seconds_900",
                "trade_sign_seconds_1800",
                "trade_sign_events_10",
                "trade_sign_events_50",
                "trade_sign_events_250",
                "sweep_seconds_5",
                "sweep_seconds_30",
                "sweep_seconds_60",
                "sweep_seconds_120",
                "sweep_seconds_300",
                "sweep_seconds_900",
                "sweep_seconds_1800",
                "sweep_events_10",
                "sweep_events_50",
                "sweep_events_250",
                "seconds_since_sweep",
                "last_sweep_side",
                "block_seconds_120",
                "odd_lot_events_50",
                "retail_events_50",
                "retail_share_events_250",
                "off_exchange_share_events_250",
                "midpoint_share_events_250",
                "print_size_relative",
                "intensity_seconds_5",
                "intensity_seconds_30",
                "intensity_seconds_60",
                "intensity_seconds_120",
                "intensity_seconds_300",
                "intensity_seconds_900",
                "intensity_seconds_1800",
                "vwap_distance",
                "range_position",
                "spy_lead_seconds_5",
                "spy_lead_seconds_30",
                "spy_lead_seconds_60",
                "spy_lead_seconds_120",
                "spy_lead_seconds_300",
                "spy_lead_seconds_900",
                "spy_lead_seconds_1800",
                "qqq_lead_seconds_5",
                "qqq_lead_seconds_30",
                "qqq_lead_seconds_60",
                "qqq_lead_seconds_120",
                "qqq_lead_seconds_300",
                "qqq_lead_seconds_900",
                "qqq_lead_seconds_1800",
                "spy_order_flow_seconds_30",
                "market_trade_sign_seconds_30",
                "residual_return_1800",
                "dollar_volume_rank",
                "overnight_gap",
                "beta",
                "daily_volatility_20",
                "previous_return",
                "beta_days",
                "industry",
            ]
        );
        assert!(FeatureSet::WithDepth.features().starts_with(Feature::all()));
        assert!(!FeatureSet::WithoutDepth.holds(Feature::Depth(DepthFeature::ImbalanceTouch)));
        assert!(FeatureSet::WithDepth.holds(Feature::Depth(DepthFeature::ImbalanceTouch)));
    }

    /// `Read::quote_age` measures positive and negative deltas across quoted, one-sided, and crossed touches and
    /// returns `None` when unquoted.
    #[test]
    fn test_read_quote_age_across_touch_variants() {
        use crate::common::fold::halt::HaltState;
        use crate::common::market::quote_bars::StandingQuote;
        use crate::common::market::state::LastQuote;
        use crate::common::market::{Price, Shares};
        use crate::common::order::QuoteAbsence;
        use chrono::{TimeDelta, TimeZone, Utc};

        let instant = |seconds: i64| {
            Utc.with_ymd_and_hms(2026, 3, 2, 15, 0, 0).unwrap() + TimeDelta::seconds(seconds)
        };
        let standing = |quoted_at| {
            StandingQuote::new(
                quoted_at,
                Price::from_ticks(9_990_000).unwrap(),
                Price::from_ticks(10_010_000).unwrap(),
                Shares::whole(10).unwrap(),
                Shares::whole(10).unwrap(),
            )
            .unwrap()
        };
        let read_with = |at, touch| {
            Read::new(
                Symbol::new("AAA").unwrap(),
                EventNumber::FIRST,
                at,
                touch,
                Features::measure(|_| Err(Unmeasured::BeforeFirstLookback)),
                HaltState::Trading,
            )
        };
        let positive = read_with(
            instant(10),
            DecisionQuote::Quoted(LastQuote::of_standing(&standing(instant(4)))),
        );
        assert_eq!(positive.quote_age(), Some(TimeDelta::seconds(6)));
        let negative = read_with(
            instant(4),
            DecisionQuote::Quoted(LastQuote::of_standing(&standing(instant(10)))),
        );
        assert_eq!(negative.quote_age(), Some(TimeDelta::seconds(-6)));
        let one_sided = read_with(
            instant(10),
            DecisionQuote::OneSided {
                quoted_at: instant(7),
            },
        );
        assert_eq!(one_sided.quote_age(), Some(TimeDelta::seconds(3)));
        let crossed = read_with(
            instant(10),
            DecisionQuote::Crossed {
                quoted_at: instant(8),
                bid: Price::from_ticks(10_020_000).unwrap(),
                ask: Price::from_ticks(10_010_000).unwrap(),
            },
        );
        assert_eq!(crossed.quote_age(), Some(TimeDelta::seconds(2)));
        let unquoted = read_with(
            instant(10),
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
        );
        assert_eq!(unquoted.quote_age(), None);
    }
}
