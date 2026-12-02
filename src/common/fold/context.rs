//! A traded name's context for one session: its standing and what the daily closes of the sessions strictly before it
//! measure, all known at the prior close and fixed through the session.

use std::collections::BTreeMap;
use std::num::NonZeroU16;

use strum::IntoEnumIterator;

use super::read::{FeatureValue, IndexName, Unmeasured};
use crate::common::market::industry::Industry;
use crate::common::market::{Price, Symbol};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;

/// A daily return this large or larger in either direction is left out of the daily features.
pub const DAILY_RETURN_LIMIT: f64 = 0.4;

/// How many of the latest closes the daily volatility reads the returns of.
const VOLATILITY_CLOSES: usize = 20;

/// The trading days of daily closes read before a session, giving sixty daily returns.
const DAILY_LOOKBACK: usize = 61;

/// The trading days before a session whose daily closes are read, newest first: `DAILY_LOOKBACK` of them, or fewer
/// where the calendar starts later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyLookback {
    session: SessionDate,
    days: Vec<SessionDate>,
}

impl DailyLookback {
    pub fn before(calendar: &TradingCalendar, session: SessionDate) -> Self {
        let days = std::iter::successors(calendar.previous_trading_day(session), |day| {
            calendar.previous_trading_day(*day)
        })
        .take(DAILY_LOOKBACK)
        .collect();
        Self { session, days }
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn days(&self) -> &[SessionDate] {
        &self.days
    }

    /// The closes on the lookback's own days, so one on a weekend, a holiday or before the lookback is never read.
    fn within(&self, closes: &BTreeMap<SessionDate, Price>) -> BTreeMap<SessionDate, Price> {
        self.days
            .iter()
            .filter_map(|day| closes.get(day).map(|close| (*day, *close)))
            .collect()
    }
}

/// Ken French's number for `industry`, 1 to 12 in the order he lists them.
pub fn industry_number(industry: Industry) -> usize {
    Industry::iter()
        .position(|listed| listed == industry)
        .expect("every industry is listed")
        + 1
}

/// A traded name's standing and daily features for one session.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionContext {
    session: SessionDate,
    symbol: Symbol,
    rank: NonZeroU16,
    industry: Industry,
    previous_close: Option<Price>,
    beta: FeatureValue,
    daily_volatility: FeatureValue,
    previous_return: FeatureValue,
    beta_days: FeatureValue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a daily close of {closed} is not before the session {session}")]
pub struct ContextRefusal {
    closed: SessionDate,
    session: SessionDate,
}

/// One kept daily return: the session it closed, the session of the close before it, and how many closes back it is.
struct DailyReturn {
    closed: SessionDate,
    previous: SessionDate,
    value: f64,
    recency: usize,
}

/// Each close's return on the close before it, newest first, leaving out those at or past `DAILY_RETURN_LIMIT`.
fn kept_returns(closes: &BTreeMap<SessionDate, Price>) -> Vec<DailyReturn> {
    let newest_first: Vec<(&SessionDate, &Price)> = closes.iter().rev().collect();
    newest_first
        .windows(2)
        .enumerate()
        .map(|(index, pair)| {
            let ((closed, close), (previous, before)) = (pair[0], pair[1]);
            DailyReturn {
                closed: *closed,
                previous: *previous,
                value: close.ticks() as f64 / before.ticks() as f64 - 1.0,
                recency: index + 1,
            }
        })
        .filter(|daily| daily.value.abs() < DAILY_RETURN_LIMIT)
        .collect()
}

/// Running moments of paired values by Welford's updates, so a constant series has exactly zero variance.
#[derive(Default)]
struct Moments {
    count: u32,
    mean_x: f64,
    mean_y: f64,
    squares_x: f64,
    co_moment: f64,
}

impl Moments {
    fn push(&mut self, x: f64, y: f64) {
        self.count += 1;
        let step_x = x - self.mean_x;
        self.mean_x += step_x / f64::from(self.count);
        self.mean_y += (y - self.mean_y) / f64::from(self.count);
        self.squares_x += step_x * (x - self.mean_x);
        self.co_moment += step_x * (y - self.mean_y);
    }
}

impl SessionContext {
    /// `symbol`'s context from its daily closes and the index's within `lookback`, refusing any close not before the
    /// lookback's session; SPY's daily features are unmeasured, as the index they are read against.
    pub fn new(
        lookback: &DailyLookback,
        symbol: &Symbol,
        rank: NonZeroU16,
        industry: Industry,
        closes: &BTreeMap<SessionDate, Price>,
        index_closes: &BTreeMap<SessionDate, Price>,
    ) -> Result<Self, ContextRefusal> {
        let session = lookback.session();
        for closed in [closes, index_closes]
            .into_iter()
            .filter_map(|closes| closes.keys().next_back())
        {
            if *closed >= session {
                return Err(ContextRefusal {
                    closed: *closed,
                    session,
                });
            }
        }
        let (closes, index_closes) = (lookback.within(closes), lookback.within(index_closes));
        let returns = kept_returns(&closes);
        let unmeasured = |cause| Self {
            session,
            symbol: symbol.clone(),
            rank,
            industry,
            previous_close: closes.values().next_back().copied(),
            beta: Err(cause),
            daily_volatility: Err(cause),
            previous_return: Err(cause),
            beta_days: Err(cause),
        };
        if *symbol == IndexName::Spy.symbol() {
            return Ok(unmeasured(Unmeasured::TheIndexItself));
        }
        // With two closes or more a return existed, so an empty list means the limit refused every one.
        if returns.is_empty() {
            return Ok(unmeasured(match closes.len() {
                0 | 1 => Unmeasured::NoDailyHistory,
                _ => Unmeasured::PastDailyReturnLimit,
            }));
        }
        let mut recent = Moments::default();
        for daily in returns
            .iter()
            .filter(|daily| daily.recency <= VOLATILITY_CLOSES)
        {
            recent.push(daily.value, daily.value);
        }
        // A kept return means the latest close had one before it, so a recent stretch with none kept was refused.
        let daily_volatility = match recent.count {
            0 => Err(Unmeasured::PastDailyReturnLimit),
            1 => Err(Unmeasured::ZeroDenominator),
            count => Ok(10_000.0 * (recent.squares_x / f64::from(count - 1)).sqrt()),
        };
        let previous_return = returns
            .iter()
            .find(|daily| daily.recency == 1)
            .map(|daily| 10_000.0 * daily.value)
            .ok_or(Unmeasured::PastDailyReturnLimit);
        let index_returns = kept_returns(&index_closes);
        let mut matched = Moments::default();
        // A day counts only where the index's return spans the same two closes.
        let spanning = returns.iter().filter_map(|daily| {
            index_returns
                .iter()
                .find(|index| index.closed == daily.closed && index.previous == daily.previous)
                .map(|index| (index, daily))
        });
        for (index, daily) in spanning {
            matched.push(index.value, daily.value);
        }
        let beta = match (matched.count, matched.squares_x) {
            (0, _) => Err(Unmeasured::NoDailyHistory),
            (_, 0.0) => Err(Unmeasured::ZeroDenominator),
            (_, squares) => Ok(matched.co_moment / squares),
        };
        Ok(Self {
            beta,
            daily_volatility,
            previous_return,
            beta_days: Ok(f64::from(matched.count)),
            ..unmeasured(Unmeasured::NoDailyHistory)
        })
    }

    /// The session the context was built for, whose own close it never reads.
    pub fn session(&self) -> SessionDate {
        self.session
    }

    /// The name the context was built for, which keys it among a fold's members.
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// The name's rank by dollar volume among the session's members, first the largest.
    pub fn rank(&self) -> NonZeroU16 {
        self.rank
    }

    pub fn industry(&self) -> Industry {
        self.industry
    }

    /// The latest daily close before the session, which the overnight gap is read against.
    pub fn previous_close(&self) -> Option<Price> {
        self.previous_close
    }

    /// The slope of the name's daily returns on the index's over the days both span alike.
    pub fn beta(&self) -> FeatureValue {
        self.beta
    }

    /// The sample deviation of the returns of the latest twenty closes, in basis points.
    pub fn daily_volatility(&self) -> FeatureValue {
        self.daily_volatility
    }

    /// The latest close's return, in basis points.
    pub fn previous_return(&self) -> FeatureValue {
        self.previous_return
    }

    /// How many days the beta reads.
    pub fn beta_days(&self) -> FeatureValue {
        self.beta_days
    }
}

/// The lookback before `session` over a calendar trading every weekday from 2025-09-01 through 2026-12-31.
#[cfg(test)]
pub(crate) fn weekdays_before(session: SessionDate) -> DailyLookback {
    use chrono::{NaiveDate, NaiveTime};

    use crate::common::time::SessionRange;
    use crate::common::time::calendar::TradingSession;

    let date = |year, month, day| {
        SessionDate::from_date(NaiveDate::from_ymd_opt(year, month, day).unwrap())
    };
    let (first, last) = (date(2025, 9, 1), date(2026, 12, 31));
    let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
    let sessions = std::iter::successors(Some(first), |day| Some(day.plus_calendar_days(1)))
        .take_while(|day| *day <= last)
        .filter(|day| !day.is_weekend())
        .map(|day| TradingSession::new(day, at(9, 30), at(16, 0)).unwrap())
        .collect();
    let calendar = TradingCalendar::new(sessions, SessionRange::new(first, last).unwrap()).unwrap();
    DailyLookback::before(&calendar, session)
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;

    fn day(month: u32, day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, month, day).unwrap())
    }

    fn closes(cents: &[(SessionDate, i64)]) -> BTreeMap<SessionDate, Price> {
        cents
            .iter()
            .map(|(session, cents)| (*session, Price::from_ticks(cents * 10_000).unwrap()))
            .collect()
    }

    fn context(
        symbol: &str,
        own: &BTreeMap<SessionDate, Price>,
        index: &BTreeMap<SessionDate, Price>,
    ) -> SessionContext {
        SessionContext::new(
            &weekdays_before(day(3, 2)),
            &Symbol::new(symbol).unwrap(),
            NonZeroU16::new(3).unwrap(),
            Industry::Finance,
            own,
            index,
        )
        .unwrap()
    }

    /// The `count` latest trading days before the 2nd of March, oldest first.
    fn trading_days(count: usize) -> Vec<SessionDate> {
        let lookback = weekdays_before(day(3, 2));
        lookback.days().iter().take(count).rev().copied().collect()
    }

    fn assert_near(value: FeatureValue, expected: f64) {
        let value = value.unwrap();
        assert!(
            (value - expected).abs() <= 1e-9 * expected.abs().max(1.0),
            "{value} against {expected}"
        );
    }

    #[test]
    fn test_daily_features_read_kept_returns_and_days_both_span_alike() {
        // The 26th's near doubling is left out, and the index has no close on the 26th, so its 27th spans other closes.
        let own = closes(&[
            (day(2, 23), 1_000),
            (day(2, 24), 1_050),
            (day(2, 25), 1_029),
            (day(2, 26), 2_000),
            (day(2, 27), 2_020),
        ]);
        let index = closes(&[
            (day(2, 23), 50_000),
            (day(2, 24), 50_500),
            (day(2, 25), 49_490),
            (day(2, 27), 50_479),
        ]);
        let context = context("AAA", &own, &index);
        assert_near(context.daily_volatility(), 351.188_458_428_425_46);
        assert_near(context.previous_return(), 100.0);
        assert_near(context.beta(), 2.333_333_333_333_337);
        assert_eq!(context.beta_days(), Ok(2.0));
        assert_eq!(context.previous_close(), Price::from_ticks(20_200_000).ok());
        assert_eq!(
            (context.rank().get(), industry_number(context.industry())),
            (3, 11)
        );
    }

    #[test]
    fn test_only_the_closes_of_the_lookbacks_trading_days_are_read() {
        let lookback = weekdays_before(day(3, 2));
        assert_eq!(
            (
                lookback.days().len(),
                lookback.days().first(),
                lookback.days().last()
            ),
            (
                61,
                Some(&day(2, 27)),
                Some(&SessionDate::from_date(
                    NaiveDate::from_ymd_opt(2025, 12, 5).unwrap()
                ))
            )
        );
        // Sixty-two weekday closes, the oldest one day before the lookback, alternating so every return is kept.
        let weekdays =
            std::iter::successors(Some(day(2, 27)), |day| Some(day.plus_calendar_days(-1)))
                .filter(|day| !day.is_weekend())
                .take(62);
        let (mut own, mut index) = (Vec::new(), Vec::new());
        for (position, weekday) in (0..).zip(weekdays) {
            let (own_cents, index_cents) = match position % 2 {
                0 => (1_020, 50_500),
                _ => (1_000, 50_000),
            };
            own.push((weekday, own_cents));
            index.push((weekday, index_cents));
        }
        let context = context("AAA", &closes(&own), &closes(&index));
        assert_eq!(context.beta_days(), Ok(60.0));
        assert_eq!(context.previous_close(), Price::from_ticks(10_200_000).ok());
    }

    #[test]
    fn test_daily_volatility_reads_only_the_latest_twenty_closes() {
        let held: Vec<(SessionDate, i64)> = trading_days(22)
            .into_iter()
            .zip([1_000, 1_300].into_iter().chain(std::iter::repeat(1_313)))
            .collect();
        let context = context("AAA", &closes(&held), &BTreeMap::new());
        assert_near(context.daily_volatility(), 22.360_679_774_997_916);
        assert_eq!(context.beta(), Err(Unmeasured::NoDailyHistory));
        assert_eq!(context.beta_days(), Ok(0.0));
    }

    #[test]
    fn test_what_too_few_closes_or_a_flat_index_leave_unmeasured() {
        let one_return = closes(&[(day(2, 26), 1_000), (day(2, 27), 1_010)]);
        let flat = closes(&[(day(2, 26), 50_000), (day(2, 27), 50_000)]);
        let short = context("AAA", &one_return, &flat);
        assert_eq!(short.daily_volatility(), Err(Unmeasured::ZeroDenominator));
        assert_eq!(short.beta(), Err(Unmeasured::ZeroDenominator));
        assert_eq!(short.beta_days(), Ok(1.0));
        let no_returns = closes(&[(day(2, 27), 1_000)]);
        let alone = context("AAA", &no_returns, &flat);
        assert_eq!(alone.beta_days(), Err(Unmeasured::NoDailyHistory));
        assert_eq!(alone.previous_close(), Price::from_ticks(10_000_000).ok());
        // A previous return past the limit leaves it unmeasured while earlier returns still count.
        let jumped = closes(&[
            (day(2, 25), 1_000),
            (day(2, 26), 1_010),
            (day(2, 27), 2_000),
        ]);
        let jumped = context("AAA", &jumped, &flat);
        assert_eq!(
            jumped.previous_return(),
            Err(Unmeasured::PastDailyReturnLimit)
        );
        assert_eq!(jumped.daily_volatility(), Err(Unmeasured::ZeroDenominator));
        let spy = context("SPY", &flat, &flat);
        assert_eq!(spy.beta_days(), Err(Unmeasured::TheIndexItself));
        assert_eq!(spy.previous_close(), Price::from_ticks(500_000_000).ok());
    }

    #[test]
    fn test_a_close_on_or_after_the_session_is_refused() {
        let late = closes(&[(day(2, 27), 1_000), (day(3, 2), 1_010)]);
        for (own, index) in [(&late, &BTreeMap::new()), (&BTreeMap::new(), &late)] {
            assert_eq!(
                SessionContext::new(
                    &weekdays_before(day(3, 2)),
                    &Symbol::new("AAA").unwrap(),
                    NonZeroU16::MIN,
                    Industry::Other,
                    own,
                    index,
                ),
                Err(ContextRefusal {
                    closed: day(3, 2),
                    session: day(3, 2),
                })
            );
        }
    }

    #[test]
    fn test_a_return_at_the_limit_is_left_out_and_one_tick_under_is_kept() {
        let ticks = |closes: &[(SessionDate, i64)]| -> BTreeMap<SessionDate, Price> {
            closes
                .iter()
                .map(|(session, ticks)| (*session, Price::from_ticks(*ticks).unwrap()))
                .collect()
        };
        let at_limit = context(
            "AAA",
            &ticks(&[(day(2, 26), 1_000_000), (day(2, 27), 600_000)]),
            &BTreeMap::new(),
        );
        assert_eq!(
            (
                at_limit.previous_return(),
                at_limit.daily_volatility(),
                at_limit.beta_days()
            ),
            (
                Err(Unmeasured::PastDailyReturnLimit),
                Err(Unmeasured::PastDailyReturnLimit),
                Err(Unmeasured::PastDailyReturnLimit)
            )
        );
        let under = context(
            "AAA",
            &ticks(&[(day(2, 26), 1_000_000), (day(2, 27), 600_001)]),
            &BTreeMap::new(),
        );
        assert_near(under.previous_return(), -3_999.99);
        // The latest twenty closes' returns all refused, while an older one was kept.
        let held: Vec<(SessionDate, i64)> = (0..)
            .zip(trading_days(23))
            .map(|(position, day)| {
                let ticks = match (position, position % 2) {
                    (0, _) => 1_000_000,
                    (_, 0) => 2_020_000,
                    _ => 1_010_000,
                };
                (day, ticks)
            })
            .collect();
        let refused = context("AAA", &ticks(&held), &BTreeMap::new());
        assert_eq!(
            (refused.daily_volatility(), refused.previous_return()),
            (
                Err(Unmeasured::PastDailyReturnLimit),
                Err(Unmeasured::PastDailyReturnLimit)
            )
        );
        assert_eq!(refused.symbol(), &Symbol::new("AAA").unwrap());
    }

    #[test]
    fn test_a_close_after_the_session_is_refused() {
        let after = closes(&[(day(2, 27), 1_000), (day(3, 3), 1_010)]);
        assert_eq!(
            SessionContext::new(
                &weekdays_before(day(3, 2)),
                &Symbol::new("AAA").unwrap(),
                NonZeroU16::MIN,
                Industry::Other,
                &after,
                &BTreeMap::new(),
            ),
            Err(ContextRefusal {
                closed: day(3, 3),
                session: day(3, 2),
            })
        );
    }

    #[test]
    fn test_a_close_on_a_day_the_lookback_does_not_hold_is_not_read() {
        // Saturday the 28th is not a trading day, so its closes change neither the previous close nor the beta days.
        let own = closes(&[
            (day(2, 23), 1_000),
            (day(2, 24), 1_050),
            (day(2, 25), 1_029),
            (day(2, 26), 2_000),
            (day(2, 27), 2_020),
            (day(2, 28), 2_030),
        ]);
        let index = closes(&[
            (day(2, 23), 50_000),
            (day(2, 24), 50_500),
            (day(2, 25), 49_490),
            (day(2, 27), 50_479),
            (day(2, 28), 50_600),
        ]);
        let context = context("AAA", &own, &index);
        assert_eq!(context.previous_close(), Price::from_ticks(20_200_000).ok());
        assert_near(context.previous_return(), 100.0);
        assert_eq!(context.beta_days(), Ok(2.0));
    }
}
