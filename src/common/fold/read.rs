//! A name's state copied out at a read: the decision's touch and every feature, never a forward value.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use chrono::{DateTime, Utc};
use strum::IntoEnumIterator;

use super::decay::HalfLife;
use super::event::EventNumber;
use super::lookback::{QuoteWindow, SecondsBack, UpdatesBack};
use crate::common::market::Symbol;
use crate::common::order::DecisionQuote;

/// Why a feature holds no value at a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unmeasured {
    /// The window reaches back before the name's first quote, or past fewer updates than it counts.
    BeforeFirstLookback,
    ZeroDenominator,
    /// The name's mid has not changed since its first quote.
    NoMidChangeYet,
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
}

static ALL: LazyLock<Vec<Feature>> = LazyLock::new(|| {
    let windows: Vec<QuoteWindow> = SecondsBack::iter()
        .map(QuoteWindow::Seconds)
        .chain(UpdatesBack::iter().map(QuoteWindow::Updates))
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
    .collect()
});

static POSITIONS: LazyLock<BTreeMap<Feature, usize>> = LazyLock::new(|| {
    ALL.iter()
        .enumerate()
        .map(|(index, feature)| (*feature, index))
        .collect()
});

impl Feature {
    /// Every feature in a fixed order, which a read's values and a sample's columns follow.
    pub fn all() -> &'static [Feature] {
        &ALL
    }

    /// The feature's position in `Feature::all()`.
    pub fn index(self) -> usize {
        POSITIONS[&self]
    }

    /// The feature's column name, the event table's spelling where it has one.
    pub fn column(self) -> String {
        let seconds = |back: SecondsBack| back.seconds().get();
        let window = |window: QuoteWindow| match window {
            QuoteWindow::Seconds(back) => format!("seconds_{}", seconds(back)),
            QuoteWindow::Updates(back) => format!("events_{}", back.updates()),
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
        }
    }
}

/// Every feature's value at one read, in `Feature::all()` order.
#[derive(Debug, Clone, PartialEq)]
pub struct Features(Box<[FeatureValue]>);

impl Features {
    /// Each feature's value from `measure`, taken in `Feature::all()` order.
    pub fn measure(measure: impl FnMut(Feature) -> FeatureValue) -> Self {
        Self(Feature::all().iter().copied().map(measure).collect())
    }

    pub fn get(&self, feature: Feature) -> FeatureValue {
        self.0[feature.index()]
    }

    /// Each feature with its value, in `Feature::all()` order.
    pub fn iter(&self) -> impl Iterator<Item = (Feature, FeatureValue)> + '_ {
        Feature::all().iter().copied().zip(self.0.iter().copied())
    }
}

/// A name's state at one read: the decision's touch and every feature.
#[derive(Debug, Clone, PartialEq)]
pub struct Read {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: DecisionQuote,
    features: Features,
}

impl Read {
    pub fn new(
        symbol: Symbol,
        quote: EventNumber,
        at: DateTime<Utc>,
        touch: DecisionQuote,
        features: Features,
    ) -> Self {
        Self {
            symbol,
            quote,
            at,
            touch,
            features,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The instant's last valid quote update for a scheduled read, or the latest valid update for a read off the
    /// schedule.
    pub fn quote(&self) -> EventNumber {
        self.quote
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
        let iterated: Vec<(Feature, FeatureValue)> = features.iter().collect();
        assert_eq!(iterated.len(), 64);
        assert_eq!(iterated[0], (Feature::QuoteImbalance, Ok(15.0)));
        assert_eq!(iterated[63], (Feature::MinutesToClose, Ok(16.0)));
        for (feature, value) in iterated {
            assert_eq!(features.get(feature), value);
        }
    }

    #[test]
    fn test_every_feature_has_one_column_and_the_event_tables_spelling() {
        let columns: Vec<String> = Feature::all()
            .iter()
            .map(|feature| feature.column())
            .collect();
        assert_eq!(columns.iter().collect::<BTreeSet<_>>().len(), columns.len());
        assert_eq!(columns.len(), 64);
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
        ] {
            assert!(columns.iter().any(|column| column == shared), "{shared}");
        }
        assert!(columns.iter().any(|column| column == "return_events_250"));
        for (index, feature) in Feature::all().iter().enumerate() {
            assert_eq!(feature.index(), index, "{feature:?}");
        }
        assert!(
            columns
                .iter()
                .any(|column| column == "decayed_order_flow_1800")
        );
    }
}
