//! The instants a decision may read: how long after an event its read is taken, and which events open one.

use std::fmt::Display;
use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::parameter::Parameter;
use crate::common::time::calendar::TradingSession;

/// A horizon a forward label or forecast runs over: a delay after arrival, or the session's last read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub enum Horizon {
    After(NonZeroU32),
    Close,
}

impl Horizon {
    /// The suffix of the horizon's forward columns: its whole minutes, else `seconds_` and its seconds, or `close`.
    pub fn suffix(self) -> String {
        match self {
            Self::After(seconds) => match seconds.get().is_multiple_of(60) {
                true => (seconds.get() / 60).to_string(),
                false => format!("seconds_{seconds}"),
            },
            Self::Close => "close".to_string(),
        }
    }
}

/// The longest horizon anything read under a point in time forecasts over, or none when nothing forecasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LongestHorizon {
    Within(Horizon),
    /// Nothing forecasts over a horizon, so entries run to the flatten.
    Unforecast,
}

impl LongestHorizon {
    /// Whether a read forecasting over `horizon` fits within it; nothing does when nothing forecasts.
    pub fn holds(self, horizon: Horizon) -> bool {
        match self {
            Self::Within(longest) => horizon <= longest,
            Self::Unforecast => false,
        }
    }
}

impl Display for LongestHorizon {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Within(Horizon::After(seconds)) => write!(formatter, "{seconds}"),
            Self::Within(Horizon::Close) => formatter.write_str("close"),
            Self::Unforecast => formatter.write_str("unforecast"),
        }
    }
}

/// The time from an event to the read of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ReadDelay(u32);

impl ReadDelay {
    pub fn from_milliseconds(milliseconds: u32) -> Self {
        Self(milliseconds)
    }

    pub fn milliseconds(self) -> u32 {
        self.0
    }

    pub fn duration(self) -> TimeDelta {
        TimeDelta::milliseconds(i64::from(self.0))
    }
}

/// The read delay a point in time's models were read under, or none when nothing forecasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelReadDelay {
    Under(ReadDelay),
    /// Nothing decides on a read, so nothing waits for one.
    Unforecast,
}

impl ModelReadDelay {
    /// The time from an event to its read, none when nothing forecasts, so the fold reads and orders events on arrival.
    pub fn duration(self) -> TimeDelta {
        match self {
            Self::Under(read_delay) => read_delay.duration(),
            Self::Unforecast => TimeDelta::zero(),
        }
    }
}

impl Display for ModelReadDelay {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Under(read_delay) => write!(formatter, "{}", read_delay.milliseconds()),
            Self::Unforecast => formatter.write_str("unforecast"),
        }
    }
}

/// What a point in time's models read under: the read delay every forecast reads under and the longest horizon any
/// forecasts over, or nothing when nothing forecasts, so the two cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum ForecastTiming {
    Under {
        read_delay: ReadDelay,
        longest_horizon: Horizon,
    },
    Unforecast,
}

impl ForecastTiming {
    pub fn read_delay(self) -> ModelReadDelay {
        match self {
            Self::Under { read_delay, .. } => ModelReadDelay::Under(read_delay),
            Self::Unforecast => ModelReadDelay::Unforecast,
        }
    }

    pub fn longest_horizon(self) -> LongestHorizon {
        match self {
            Self::Under {
                longest_horizon, ..
            } => LongestHorizon::Within(longest_horizon),
            Self::Unforecast => LongestHorizon::Unforecast,
        }
    }
}

/// The last instant a read may fall at on a session closing at `close`: a second before it.
pub fn last_read(close: DateTime<Utc>) -> DateTime<Utc> {
    close - TimeDelta::seconds(1)
}

/// The session's entry window: open from `after_open` minutes after the open until the earlier of
/// `flatten_before_close` minutes before close and `last_read`, less the longest finite horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct EntryWindow {
    after_open: u16,
    flatten_before_close: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the entry window from {start} to {end} is empty")]
pub struct EmptyWindow {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

impl EntryWindow {
    pub fn new(after_open: u16, flatten_before_close: u16) -> Self {
        Self {
            after_open,
            flatten_before_close,
        }
    }

    pub fn after_open(self) -> u16 {
        self.after_open
    }

    pub fn flatten_before_close(self) -> u16 {
        self.flatten_before_close
    }

    /// The last instant an entry may be made on `session`: the earlier of the flatten and `last_read` less a finite
    /// horizon, or the flatten itself for `Close` or when nothing forecasts.
    pub fn entry_end(self, session: &TradingSession, longest: LongestHorizon) -> DateTime<Utc> {
        let (_, close) = session.hours();
        let flatten = close - TimeDelta::minutes(i64::from(self.flatten_before_close));
        match longest {
            LongestHorizon::Within(Horizon::After(seconds)) => {
                flatten.min(last_read(close)) - TimeDelta::seconds(i64::from(seconds.get()))
            }
            LongestHorizon::Within(Horizon::Close) | LongestHorizon::Unforecast => flatten,
        }
    }

    /// The window on `session` under the longest horizon `longest`, as `[start, end)`, refused when empty.
    pub fn instants(
        self,
        session: &TradingSession,
        longest: LongestHorizon,
    ) -> Result<(DateTime<Utc>, DateTime<Utc>), EmptyWindow> {
        let (open, _) = session.hours();
        let start = open + TimeDelta::minutes(i64::from(self.after_open));
        let end = self.entry_end(session, longest);
        match start < end {
            true => Ok((start, end)),
            false => Err(EmptyWindow { start, end }),
        }
    }
}

/// Which stamp an event's `known_at` is: the SIP's, live and in replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum KnownAtSource {
    SipStamp,
}

/// The name a study's declaration spells the read delay under, which the trader derives from its playbook.
pub const READ_DELAY_SETTING: &str = "read_delay_milliseconds";

/// The name a study's declaration spells the longest horizon under, which the trader derives from its playbook.
pub const LONGEST_HORIZON_SETTING: &str = "longest_horizon_seconds";

/// The instants a decision may read, declared once and stated identically by a study and by the trader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct PointInTime {
    forecasting: ForecastTiming,
    entry_window: EntryWindow,
    known_at: KnownAtSource,
}

impl PointInTime {
    /// A point in time read after `read_delay` and forecasting over at most `longest_horizon`, as a study declares it.
    pub fn new(
        read_delay: ReadDelay,
        entry_window: EntryWindow,
        longest_horizon: Horizon,
        known_at: KnownAtSource,
    ) -> Self {
        Self::held_for(
            ForecastTiming::Under {
                read_delay,
                longest_horizon,
            },
            entry_window,
            known_at,
        )
    }

    /// A point in time under a derived `forecasting`, as the trader derives it from its playbook.
    pub fn held_for(
        forecasting: ForecastTiming,
        entry_window: EntryWindow,
        known_at: KnownAtSource,
    ) -> Self {
        Self {
            forecasting,
            entry_window,
            known_at,
        }
    }

    pub fn read_delay(self) -> ModelReadDelay {
        self.forecasting.read_delay()
    }

    pub fn entry_window(self) -> EntryWindow {
        self.entry_window
    }

    pub fn longest_horizon(self) -> LongestHorizon {
        self.forecasting.longest_horizon()
    }

    pub fn known_at(self) -> KnownAtSource {
        self.known_at
    }

    /// The entry window `[start, end)` on `session`, derived from the flatten time and the longest horizon.
    pub fn instants(
        self,
        session: &TradingSession,
    ) -> Result<(DateTime<Utc>, DateTime<Utc>), EmptyWindow> {
        self.entry_window.instants(session, self.longest_horizon())
    }

    /// Each value under its name, a trader parameter's where one sets it, so a study's declaration and the trader's
    /// configuration spell them alike.
    pub fn settings(self) -> [(&'static str, String); 4] {
        [
            (READ_DELAY_SETTING, self.read_delay().to_string()),
            (
                Parameter::OpeningSettleMinutes.into(),
                self.entry_window.after_open().to_string(),
            ),
            (
                Parameter::FlatBeforeCloseMinutes.into(),
                self.entry_window.flatten_before_close().to_string(),
            ),
            (LONGEST_HORIZON_SETTING, self.longest_horizon().to_string()),
        ]
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use chrono::{NaiveDate, NaiveTime, TimeZone};

    use super::*;
    use crate::common::time::SessionDate;

    fn session(close_hour: u32) -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(close_hour, 0)).unwrap()
    }

    /// A longest horizon holds every horizon up to itself, `Close` holds all, and nothing forecast holds none.
    #[test]
    fn test_the_longest_horizon_holds_only_horizons_within_it() {
        let after = |seconds| Horizon::After(NonZeroU32::new(seconds).unwrap());
        let two_minutes = LongestHorizon::Within(after(120));
        assert!(two_minutes.holds(after(120)));
        assert!(!two_minutes.holds(after(121)));
        assert!(!two_minutes.holds(Horizon::Close));
        assert!(LongestHorizon::Within(Horizon::Close).holds(after(23_400)));
        assert!(!LongestHorizon::Unforecast.holds(after(1)));
        assert!(!LongestHorizon::Unforecast.holds(Horizon::Close));
    }

    #[test]
    fn test_entry_window_derives_end_from_flatten_and_longest_horizon() {
        let full = session(16);
        let half = session(13);
        let window = EntryWindow::new(15, 10);
        let two_minutes = LongestHorizon::Within(Horizon::After(NonZeroU32::new(120).unwrap()));
        assert_eq!(
            window.instants(&full, two_minutes),
            Ok((
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 20, 48, 0).unwrap(),
            ))
        );
        assert_eq!(
            window.instants(&half, two_minutes),
            Ok((
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 17, 48, 0).unwrap(),
            ))
        );
        assert_eq!(
            window.instants(&full, LongestHorizon::Within(Horizon::Close)),
            Ok((
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 20, 50, 0).unwrap(),
            ))
        );
        // With nothing forecast, entries run to the flatten.
        assert_eq!(
            window.instants(&full, LongestHorizon::Unforecast),
            Ok((
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 20, 50, 0).unwrap(),
            ))
        );
        // With zero flatten minutes, a finite horizon is still bounded by last_read (20:59:59) less the horizon.
        let thirty = LongestHorizon::Within(Horizon::After(NonZeroU32::new(30).unwrap()));
        assert_eq!(
            EntryWindow::new(15, 0).instants(&full, thirty),
            Ok((
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 20, 59, 29).unwrap(),
            ))
        );
        // On a 210-minute half day, 15 after open and 195 before close leave nothing even at Close.
        let squeezed = EntryWindow::new(15, 195);
        assert_eq!(
            squeezed.instants(&half, LongestHorizon::Within(Horizon::Close)),
            Err(EmptyWindow {
                start: Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                end: Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
            })
        );
        // A horizon reaching back to the open empties an otherwise non-empty window.
        let one_minute_left = EntryWindow::new(15, 194);
        assert_eq!(
            one_minute_left.instants(&half, two_minutes),
            Err(EmptyWindow {
                start: Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                end: Utc.with_ymd_and_hms(2026, 3, 2, 14, 44, 0).unwrap(),
            })
        );
    }

    #[test]
    fn test_point_in_time_spells_each_setting_under_its_parameter() {
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(15, 10),
            Horizon::After(NonZeroU32::new(120).unwrap()),
            KnownAtSource::SipStamp,
        );
        assert_eq!(
            point_in_time.settings(),
            [
                ("read_delay_milliseconds", "1000".to_string()),
                ("opening_settle_minutes", "15".to_string()),
                ("flat_before_close_minutes", "10".to_string()),
                ("longest_horizon_seconds", "120".to_string()),
            ]
        );
        let to_close = PointInTime::new(
            ReadDelay::from_milliseconds(1_000),
            EntryWindow::new(15, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        assert_eq!(
            to_close.settings()[3],
            ("longest_horizon_seconds", "close".to_string())
        );
        let unforecast = PointInTime::held_for(
            ForecastTiming::Unforecast,
            EntryWindow::new(15, 0),
            KnownAtSource::SipStamp,
        );
        assert_eq!(
            [
                unforecast.settings()[0].clone(),
                unforecast.settings()[3].clone()
            ],
            [
                ("read_delay_milliseconds", "unforecast".to_string()),
                ("longest_horizon_seconds", "unforecast".to_string()),
            ]
        );
        assert_eq!(unforecast.read_delay().duration(), TimeDelta::zero());
        assert_eq!(
            point_in_time.read_delay().duration(),
            TimeDelta::milliseconds(1_000)
        );
        assert_eq!(
            point_in_time.longest_horizon(),
            LongestHorizon::Within(Horizon::After(NonZeroU32::new(120).unwrap()))
        );
        assert_eq!(point_in_time.known_at(), KnownAtSource::SipStamp);
    }
}
