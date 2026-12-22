//! Block-clustered drift ratio and its Student-t interval against one, derived from per-session tallies through
//! `common::laboratory::blocks` and `Haircut`.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::drift::DriftTally;
use crate::common::laboratory::blocks::{
    BlocksRefusal, Clustered, Observations, QUOTED_BLOCKS, QuotedRefusal, coarsen,
};
use crate::common::laboratory::haircut::Haircut;
use crate::common::monoid::Monoid;
use crate::common::time::SessionDate;

/// Relative tolerance below which a block standard error is treated as floating-point cancellation around zero.
const ZERO_VARIANCE_TOLERANCE: f64 = 16.0 * f64::EPSILON;

/// Why a set of sessions' drift ratio or its block standard error could not be read.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum DriftUnread {
    /// Fewer than `QUOTED_BLOCKS` active sessions were tallied, so no block error is quoted.
    TooFewBlocks,
    /// Total forecast edge across active sessions was zero or negative, so realized over forecast is undefined.
    NonPositiveEdge,
    /// Every active session realized the same ratio of markout to edge, measuring zero block variance.
    NoVariance,
    /// An active session's ratio influence fell outside `READING_BOUND`.
    OutOfRange,
}

/// Whether a drift reading's Student-t interval around realized-over-forecast excludes one.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum DriftVerdict {
    /// The closed interval `[realized - half_width, realized + half_width]` contains one.
    Inside,
    /// The interval lies strictly above one (`realized - half_width > 1`).
    Over,
    /// The interval lies strictly below one (`realized + half_width < 1`).
    Under,
}

/// A measured realized-over-forecast ratio, its quoted block standard error, and its Student-t interval half-width.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DriftReading {
    realized: f64,
    clustered: Clustered,
    half_width: f64,
    active_sessions: u64,
    marked: u64,
}

impl DriftReading {
    pub fn realized(self) -> f64 {
        self.realized
    }

    pub fn clustered(self) -> Clustered {
        self.clustered
    }

    pub fn standard_error(self) -> f64 {
        self.clustered.standard_error()
    }

    pub fn half_width(self) -> f64 {
        self.half_width
    }

    pub fn active_sessions(self) -> u64 {
        self.active_sessions
    }

    pub fn marked(self) -> u64 {
        self.marked
    }

    /// Derived from `realized` and `half_width`, so the verdict can never disagree with the interval.
    pub fn verdict(self) -> DriftVerdict {
        if self.realized - self.half_width > 1.0 {
            DriftVerdict::Over
        } else if self.realized + self.half_width < 1.0 {
            DriftVerdict::Under
        } else {
            DriftVerdict::Inside
        }
    }
}

/// Realized-over-forecast ratio derived from active sessions' tallies via `blocks::coarsen` and `Haircut`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DriftRatio {
    Read(DriftReading),
    Unread {
        cause: DriftUnread,
        active_sessions: u64,
        marked: u64,
    },
}

/// Derives the realized-over-forecast ratio and its session-or-week block error across `sessions`: each active
/// session (`marked > 0`) contributes its ratio influence `K * (M_i - R * E_i) / E`, coarsened via `blocks::coarsen`
/// and `quoted_by_week` once `QUOTED_BLOCKS` active sessions are present, with its interval scaled by `Haircut`.
pub fn drift_ratio(sessions: &BTreeMap<SessionDate, DriftTally>) -> DriftRatio {
    let marked = sessions
        .values()
        .fold(0_u64, |sum, tally| sum.saturating_add(tally.marked()));
    let active: Vec<(SessionDate, &DriftTally)> = sessions
        .iter()
        .filter(|(_, tally)| tally.marked() > 0)
        .map(|(session, tally)| (*session, tally))
        .collect();
    let active_sessions = active.len() as u64;
    let unread = |cause: DriftUnread| DriftRatio::Unread {
        cause,
        active_sessions,
        marked,
    };
    if active_sessions < QUOTED_BLOCKS {
        return unread(DriftUnread::TooFewBlocks);
    }
    let (total_edge, total_markout) = active.iter().fold(
        (Cash::empty(), Cash::empty()),
        |(edge, markout), (_, tally)| {
            (edge.combine(tally.edge()), markout.combine(tally.markout()))
        },
    );
    if total_edge.units() <= 0 {
        return unread(DriftUnread::NonPositiveEdge);
    }
    let edge = total_edge.units() as f64;
    let markout = total_markout.units() as f64;
    let realized = if total_markout.units() == 0 {
        0.0
    } else {
        markout / edge
    };
    let count = active_sessions as f64;
    let readings = active.iter().map(|(session, tally)| {
        let influence = count
            * (tally.markout().units() as f64 - realized * tally.edge().units() as f64)
            / edge;
        (session.regular_close(), Some(influence))
    });
    let observations = match Observations::book(readings) {
        Ok(observations) => observations,
        Err(
            BlocksRefusal::OutOfRange { .. }
            | BlocksRefusal::TooFewMeasured { .. }
            | BlocksRefusal::NotOneWay { .. }
            | BlocksRefusal::OneBlock { .. },
        ) => return unread(DriftUnread::OutOfRange),
    };
    let coarsening = match coarsen(&observations) {
        Ok(coarsening) => coarsening,
        Err(BlocksRefusal::TooFewMeasured { .. }) => return unread(DriftUnread::TooFewBlocks),
        Err(
            BlocksRefusal::OutOfRange { .. }
            | BlocksRefusal::NotOneWay { .. }
            | BlocksRefusal::OneBlock { .. },
        ) => return unread(DriftUnread::OutOfRange),
    };
    let clustered = match coarsening.quoted_by_week() {
        Ok(clustered) => clustered,
        Err(QuotedRefusal::TooFewBlocks { .. }) => return unread(DriftUnread::TooFewBlocks),
    };
    let scale: f64 = active
        .iter()
        .map(|(_, tally)| {
            (tally.markout().units() as f64).abs()
                + realized.abs() * (tally.edge().units() as f64).abs()
        })
        .sum::<f64>()
        / edge;
    if clustered.standard_error() <= ZERO_VARIANCE_TOLERANCE * scale {
        return unread(DriftUnread::NoVariance);
    }
    let half_width = Haircut::new(NonZeroU32::MIN)
        .required_standard_errors(clustered.degrees_of_freedom())
        * clustered.standard_error();
    DriftRatio::Read(DriftReading {
        realized,
        clustered,
        half_width,
        active_sessions,
        marked,
    })
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::book::Side;
    use crate::common::drift::{Unmarked, priced_fixture};
    use crate::common::laboratory::blocks::Grouping;
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::market::{Price, Shares};
    use crate::common::order::{DecisionQuote, Marked};

    fn trading_day(index: i64) -> SessionDate {
        // Sequential weekdays starting Monday 2026-01-05 (five trading sessions per ISO week).
        let weeks = index / 5;
        let weekday = index % 5;
        let start = NaiveDate::from_ymd_opt(2026, 1, 5).unwrap();
        SessionDate::from_date(start + chrono::TimeDelta::days(weeks * 7 + weekday))
    }

    fn tally_of(marked: u64, edge_units: i128, markout_units: i128) -> DriftTally {
        DriftTally::from_parts(
            marked,
            Unmarked::default(),
            Cash::from_units(edge_units),
            Cash::default(),
            Cash::from_units(markout_units),
        )
    }

    fn fill_tally(shares: u64, edge: i64, markout: i64) -> DriftTally {
        let at = "2026-10-06T14:00:00Z".parse().unwrap();
        let size = Shares::whole(100).unwrap();
        let standing = StandingQuote::new(
            at,
            Price::from_ticks(50_000_000 + markout - 5_000).unwrap(),
            Price::from_ticks(50_000_000 + markout + 5_000).unwrap(),
            size,
            size,
        )
        .unwrap();
        DriftTally::of_fill(
            priced_fixture(edge, 5_000, 2_000),
            Side::Buy,
            Shares::whole(shares).unwrap(),
            Price::from_ticks(50_000_000).unwrap(),
            Marked::Read {
                quote: DecisionQuote::Quoted(LastQuote::of_standing(&standing)),
            },
        )
    }

    #[test]
    fn test_drift_ratio_enums_agree_between_strum_and_serde() {
        assert_eq!(
            DriftUnread::iter().map(<&str>::from).collect::<Vec<_>>(),
            [
                "too_few_blocks",
                "non_positive_edge",
                "no_variance",
                "out_of_range"
            ]
        );
        for cause in DriftUnread::iter() {
            assert_eq!(
                serde_json::to_string(&cause).unwrap(),
                format!("\"{cause}\"")
            );
            assert_eq!(cause.to_string().parse(), Ok(cause));
        }
        assert_eq!(
            DriftVerdict::iter().map(<&str>::from).collect::<Vec<_>>(),
            ["inside", "over", "under"]
        );
        for verdict in DriftVerdict::iter() {
            assert_eq!(
                serde_json::to_string(&verdict).unwrap(),
                format!("\"{verdict}\"")
            );
            assert_eq!(verdict.to_string().parse(), Ok(verdict));
        }
    }

    /// Twenty active sessions with alternating markouts around 0.6 (Under), 1.4 (Over), and 0.9 (Inside) match
    /// hand-computed session-block standard errors and Student-t(19) half-widths.
    #[test]
    fn test_twenty_sessions_derive_hand_computed_block_error_half_width_and_verdicts() {
        // Ten sessions at (E=100, M=50) and ten at (E=100, M=70):
        // E = 2000, M = 1200, R = 0.6, d_i = +-10, z_i = 20 * (+-10) / 2000 = +-0.1.
        // Session variance = (20/19) * (20 * 0.01) / 400 = 1 / 1900; SE = 1 / sqrt(1900) = 0.022941573387056174.
        let expected_standard_error = (1.0_f64 / 1900.0).sqrt();
        let student_quantile = Haircut::new(NonZeroU32::MIN).required_standard_errors(
            crate::common::laboratory::haircut::DegreesOfFreedom::new(19.0).unwrap(),
        );
        let expected_half_width = student_quantile * expected_standard_error;

        let build = |low: i128, high: i128| -> BTreeMap<SessionDate, DriftTally> {
            (0..20)
                .map(|index| {
                    let markout = if index % 2 == 0 { low } else { high };
                    (trading_day(index), tally_of(1, 100, markout))
                })
                .collect()
        };

        let DriftRatio::Read(under) = drift_ratio(&build(50, 70)) else {
            panic!("expected Read");
        };
        assert_eq!(under.active_sessions(), 20);
        assert_eq!(under.marked(), 20);
        assert_eq!(under.clustered().blocks(), 20);
        assert_eq!(under.clustered().degrees_of_freedom().value(), 19.0);
        assert!(
            (under.realized() - 0.6).abs() < 1e-12,
            "{}",
            under.realized()
        );
        assert!(
            (under.standard_error() - expected_standard_error).abs() < 1e-12,
            "{}",
            under.standard_error()
        );
        assert!(
            (under.half_width() - expected_half_width).abs() < 1e-12,
            "{}",
            under.half_width()
        );
        assert_eq!(under.verdict(), DriftVerdict::Under);

        let DriftRatio::Read(over) = drift_ratio(&build(130, 150)) else {
            panic!("expected Read");
        };
        assert!((over.realized() - 1.4).abs() < 1e-12);
        assert!((over.standard_error() - expected_standard_error).abs() < 1e-12);
        assert_eq!(over.verdict(), DriftVerdict::Over);

        // Ten sessions at (E=100, M=60) and ten at (E=100, M=120): R = 0.9, SE = 3 / sqrt(1900) = 0.0688,
        // half_width ≈ 0.144 -> [0.756, 1.044] contains 1.0 (`Inside`).
        let DriftRatio::Read(inside) = drift_ratio(&build(60, 120)) else {
            panic!("expected Read");
        };
        assert!((inside.realized() - 0.9).abs() < 1e-12);
        assert_eq!(inside.verdict(), DriftVerdict::Inside);
    }

    /// Splitting every order into many partial fills leaves each session's edge and markout unchanged, so `drift_ratio`
    /// is bit-for-bit invariant to fill fragmentation (regression for per-fill squaring).
    #[test]
    fn test_drift_ratio_is_invariant_to_partial_fill_splitting() {
        let mut whole_sessions = BTreeMap::new();
        let mut split_sessions = BTreeMap::new();
        for index in 0..20 {
            let (edge_a, markout_a, edge_b, markout_b) = if index % 2 == 0 {
                (20_000, 10_000, 15_000, 5_000)
            } else {
                (20_000, 16_000, 50_000, 40_000)
            };
            // Two whole orders of 100 shares each.
            let whole =
                fill_tally(100, edge_a, markout_a).combine(fill_tally(100, edge_b, markout_b));
            // Same two orders fragmented into 100 one-share partial fills each (200 fills per session).
            let split = (0..100)
                .map(|_| fill_tally(1, edge_a, markout_a).combine(fill_tally(1, edge_b, markout_b)))
                .fold(DriftTally::empty(), Monoid::combine);
            whole_sessions.insert(trading_day(index), whole);
            split_sessions.insert(trading_day(index), split);
        }
        let DriftRatio::Read(whole_read) = drift_ratio(&whole_sessions) else {
            panic!("expected Read");
        };
        let DriftRatio::Read(split_read) = drift_ratio(&split_sessions) else {
            panic!("expected Read");
        };
        assert_eq!(whole_read.marked(), 40);
        assert_eq!(split_read.marked(), 4_000);
        assert_eq!(whole_read.realized(), split_read.realized());
        assert_eq!(whole_read.standard_error(), split_read.standard_error());
        assert_eq!(whole_read.half_width(), split_read.half_width());
        assert_eq!(whole_read.verdict(), split_read.verdict());
    }

    /// Once 20 ISO weeks are present with week-level correlation, `quoted_by_week` quotes the larger weekly error with
    /// weekly degrees of freedom rather than the smaller session error.
    #[test]
    fn test_twenty_correlated_weeks_quote_weekly_block_error() {
        // 20 weeks × 5 sessions = 100 sessions; each week is uniformly low or high so weekly SE > session SE.
        let sessions: BTreeMap<SessionDate, DriftTally> = (0..100)
            .map(|index| {
                let week = index / 5;
                let markout = if week % 2 == 0 { 50 } else { 90 };
                (trading_day(index), tally_of(1, 100, markout))
            })
            .collect();
        let DriftRatio::Read(reading) = drift_ratio(&sessions) else {
            panic!("expected Read");
        };
        assert_eq!(reading.clustered().grouping(), Grouping::Week);
        assert_eq!(reading.clustered().blocks(), 20);
        assert_eq!(reading.clustered().degrees_of_freedom().value(), 19.0);
        assert_eq!(reading.active_sessions(), 100);
    }

    /// Every unread cause (`TooFewBlocks` including inactive 0-fill sessions, `NonPositiveEdge` for zero and negative
    /// total edge, `NoVariance` for repeating binary fractions like `1/13` and zero markouts, and `OutOfRange`) is
    /// reported explicitly, while small genuine variance above tolerance is still measured.
    #[test]
    fn test_unread_causes_and_small_genuine_variance() {
        // 19 active sessions plus 5 inactive sessions (marked == 0) still read TooFewBlocks.
        let mut too_few: BTreeMap<SessionDate, DriftTally> = (0..19)
            .map(|index| {
                (
                    trading_day(index),
                    tally_of(1, 100, if index % 2 == 0 { 50 } else { 70 }),
                )
            })
            .collect();
        for index in 19..24 {
            too_few.insert(trading_day(index), DriftTally::empty());
        }
        assert_eq!(
            drift_ratio(&too_few),
            DriftRatio::Unread {
                cause: DriftUnread::TooFewBlocks,
                active_sessions: 19,
                marked: 19,
            }
        );

        // Zero total edge across 20 active sessions -> NonPositiveEdge.
        let zero_edge: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| {
                let edge = if index % 2 == 0 { 100 } else { -100 };
                (trading_day(index), tally_of(1, edge, 50))
            })
            .collect();
        assert_eq!(
            drift_ratio(&zero_edge),
            DriftRatio::Unread {
                cause: DriftUnread::NonPositiveEdge,
                active_sessions: 20,
                marked: 20,
            }
        );

        // Negative total edge across 20 active sessions -> NonPositiveEdge (never inverts Over/Under).
        let negative_edge: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| {
                (
                    trading_day(index),
                    tally_of(1, -100, if index % 2 == 0 { -200 } else { -180 }),
                )
            })
            .collect();
        assert_eq!(
            drift_ratio(&negative_edge),
            DriftRatio::Unread {
                cause: DriftUnread::NonPositiveEdge,
                active_sessions: 20,
                marked: 20,
            }
        );

        // Positive-cancellation repeating binary fraction (1/13) across 20 varying-size sessions -> NoVariance.
        let repeating_thirteenth: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| {
                let scale = (index as i128) + 1;
                (
                    trading_day(index),
                    tally_of(1, 13 * scale * 10_000, scale * 10_000),
                )
            })
            .collect();
        assert_eq!(
            drift_ratio(&repeating_thirteenth),
            DriftRatio::Unread {
                cause: DriftUnread::NoVariance,
                active_sessions: 20,
                marked: 20,
            }
        );

        // All zero markouts across 20 sessions -> NoVariance.
        let all_zero_markout: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| (trading_day(index), tally_of(1, 100, 0)))
            .collect();
        assert_eq!(
            drift_ratio(&all_zero_markout),
            DriftRatio::Unread {
                cause: DriftUnread::NoVariance,
                active_sessions: 20,
                marked: 20,
            }
        );

        // Zero total markout with non-zero variance normalizes realized to +0.0.
        let zero_sum_markout: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| {
                (
                    trading_day(index),
                    tally_of(1, 100, if index % 2 == 0 { 10 } else { -10 }),
                )
            })
            .collect();
        let DriftRatio::Read(zero_mean) = drift_ratio(&zero_sum_markout) else {
            panic!("expected Read");
        };
        assert_eq!(zero_mean.realized(), 0.0);
        assert!(!zero_mean.realized().is_sign_negative());
        assert_eq!(zero_mean.verdict(), DriftVerdict::Under);

        // Small genuine variance above cancellation tolerance is measured, not dropped as NoVariance.
        let small_real_variance: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| {
                let markout = if index % 2 == 0 {
                    1_000_000_000
                } else {
                    1_000_000_010
                };
                (trading_day(index), tally_of(1, 1_000_000_000, markout))
            })
            .collect();
        assert!(matches!(
            drift_ratio(&small_real_variance),
            DriftRatio::Read(reading) if reading.verdict() == DriftVerdict::Over
        ));

        // Cancelling huge edges summing to 1 produce an influence beyond READING_BOUND -> OutOfRange.
        let mut out_of_range: BTreeMap<SessionDate, DriftTally> = (0..18)
            .map(|index| (trading_day(index), tally_of(1, 1, 1)))
            .collect();
        let huge = 1_000_000_000_000_000_000_000_000_000_000_i128; // 1e30
        out_of_range.insert(trading_day(18), tally_of(1, huge, huge));
        out_of_range.insert(trading_day(19), tally_of(1, -huge - 17, huge));
        assert_eq!(
            drift_ratio(&out_of_range),
            DriftRatio::Unread {
                cause: DriftUnread::OutOfRange,
                active_sessions: 20,
                marked: 20,
            }
        );
    }

    /// Both exact closed-interval endpoints (`realized - half_width == 1.0` and `realized + half_width == 1.0`) read
    /// `Inside`, while stepping strictly past either endpoint reads `Over` or `Under`.
    #[test]
    fn test_verdict_treats_both_exact_interval_endpoints_as_inside() {
        let sessions: BTreeMap<SessionDate, DriftTally> = (0..20)
            .map(|index| {
                (
                    trading_day(index),
                    tally_of(1, 100, if index % 2 == 0 { 50 } else { 70 }),
                )
            })
            .collect();
        let DriftRatio::Read(base) = drift_ratio(&sessions) else {
            panic!("expected Read");
        };
        let half_width = 0.25;
        let reading = |realized: f64| DriftReading {
            realized,
            clustered: base.clustered(),
            half_width,
            active_sessions: 20,
            marked: 20,
        };
        assert_eq!(reading(0.75).verdict(), DriftVerdict::Inside);
        assert_eq!(reading(0.75 - 1e-12).verdict(), DriftVerdict::Under);
        assert_eq!(reading(1.25).verdict(), DriftVerdict::Inside);
        assert_eq!(reading(1.25 + 1e-12).verdict(), DriftVerdict::Over);
    }
}
