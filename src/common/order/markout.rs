//! A fill's markout: the horizon after a fill at which the touch is read, and the reading recorded for that fill or
//! why none was taken.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::standing::SessionEnding;

use super::{ClientOrderId, DecisionQuote, FillId, OrderFilled};

/// How long after a fill its markout reads the touch, in whole seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MarkoutHorizon(u32);

impl MarkoutHorizon {
    pub const fn from_seconds(seconds: u32) -> Self {
        Self(seconds)
    }

    /// The instant this horizon after `filled_at`.
    pub fn after(self, filled_at: DateTime<Utc>) -> DateTime<Utc> {
        filled_at + chrono::TimeDelta::seconds(i64::from(self.0))
    }

    /// This horizon cut to the whole seconds from `filled_at` to `close`, so a fill near the close is marked out by it.
    pub fn within(self, filled_at: DateTime<Utc>, close: DateTime<Utc>) -> Self {
        let left = u32::try_from((close - filled_at).num_seconds().max(0)).unwrap_or(u32::MAX);
        Self(self.0.min(left))
    }
}

/// The touch a horizon after a fill, or why it was not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "marked", rename_all = "snake_case")]
pub enum Marked {
    /// The quote in force at the instant, as a decision would have held it, so a markout's mid is the decision's mid.
    Read { quote: DecisionQuote },
    /// The fill was learned after the session's fold had passed the instant, at `folded_through`.
    Missed { folded_through: DateTime<Utc> },
    /// The run stopped folding at `ended_at`, before the instant, ending its session as `ending`.
    Ended {
        ended_at: DateTime<Utc>,
        ending: SessionEnding,
    },
}

/// One fill's markout: the touch `horizon` after it was filled, keyed to its order and fill.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkoutRead {
    client_order_id: ClientOrderId,
    fill_id: FillId,
    filled_at: DateTime<Utc>,
    horizon: MarkoutHorizon,
    #[serde(flatten)]
    marked: Marked,
}

impl MarkoutRead {
    pub fn new(filled: &OrderFilled, horizon: MarkoutHorizon, marked: Marked) -> Self {
        Self {
            client_order_id: filled.client_order_id(),
            fill_id: filled.fill_id().clone(),
            filled_at: filled.filled_at(),
            horizon,
            marked,
        }
    }

    pub fn marked(&self) -> Marked {
        self.marked
    }

    pub fn horizon(&self) -> MarkoutHorizon {
        self.horizon
    }

    pub fn fill_id(&self) -> &FillId {
        &self.fill_id
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, TimeDelta, Utc};

    use super::MarkoutHorizon;

    fn instant(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_765_000_000 + seconds, 0).unwrap()
    }

    proptest::proptest! {
        /// A cut horizon is never longer than the horizon, never reaches past the close from a fill before it, cuts a
        /// fill at or after the close to none, and cutting twice cuts no further.
        #[test]
        fn property_a_horizon_within_the_close_never_passes_it(
            seconds in 0_u32..=100_000,
            filled in 0_i64..=100_000,
            close in 0_i64..=100_000,
        ) {
            let horizon = MarkoutHorizon::from_seconds(seconds);
            let (filled_at, close_at) = (instant(filled), instant(close));
            let cut = horizon.within(filled_at, close_at);
            proptest::prop_assert!(cut <= horizon);
            proptest::prop_assert!(cut.after(filled_at) <= close_at.max(filled_at));
            proptest::prop_assert_eq!(cut.within(filled_at, close_at), cut);
            if filled_at < close_at && horizon.after(filled_at) <= close_at {
                proptest::prop_assert_eq!(cut, horizon);
            }
            if filled_at >= close_at {
                proptest::prop_assert_eq!(cut.after(filled_at) - filled_at, TimeDelta::zero());
            }
        }
    }
}
