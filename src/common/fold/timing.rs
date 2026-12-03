//! The instants a decision may read: how long after an event its read is taken, and which events open one.

use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::parameter::Parameter;
use crate::common::time::calendar::TradingSession;

/// A horizon a forward label or position runs to: a delay after arrival, or the session's last read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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

/// The time from an event to the read of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// The last instant a read may fall at on a session closing at `close`: a second before it.
pub fn last_read(close: DateTime<Utc>) -> DateTime<Utc> {
    close - TimeDelta::seconds(1)
}

/// The session's entry window: open from `after_open` minutes after the open until the earlier of
/// `flatten_before_close` minutes before close and `last_read`, less the arm's longest finite horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    /// horizon, or the flatten itself for `Close`.
    pub fn entry_end(self, session: &TradingSession, longest: Horizon) -> DateTime<Utc> {
        let (_, close) = session.hours();
        let flatten = close - TimeDelta::minutes(i64::from(self.flatten_before_close));
        match longest {
            Horizon::After(seconds) => {
                flatten.min(last_read(close)) - TimeDelta::seconds(i64::from(seconds.get()))
            }
            Horizon::Close => flatten,
        }
    }

    /// The window on `session` for an arm whose longest horizon is `longest`, as `[start, end)`, refused when empty.
    pub fn instants(
        self,
        session: &TradingSession,
        longest: Horizon,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnownAtSource {
    SipStamp,
}

/// The instants a decision may read, declared once and stated identically by a study and by the trader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PointInTime {
    read_delay: ReadDelay,
    entry_window: EntryWindow,
    longest_horizon: Horizon,
    known_at: KnownAtSource,
}

impl PointInTime {
    pub fn new(
        read_delay: ReadDelay,
        entry_window: EntryWindow,
        longest_horizon: Horizon,
        known_at: KnownAtSource,
    ) -> Self {
        Self {
            read_delay,
            entry_window,
            longest_horizon,
            known_at,
        }
    }

    pub fn read_delay(self) -> ReadDelay {
        self.read_delay
    }

    pub fn entry_window(self) -> EntryWindow {
        self.entry_window
    }

    pub fn longest_horizon(self) -> Horizon {
        self.longest_horizon
    }

    pub fn known_at(self) -> KnownAtSource {
        self.known_at
    }

    /// The entry window `[start, end)` on `session`, derived from the flatten time and the longest horizon.
    pub fn instants(
        self,
        session: &TradingSession,
    ) -> Result<(DateTime<Utc>, DateTime<Utc>), EmptyWindow> {
        self.entry_window.instants(session, self.longest_horizon)
    }

    /// Each value under its `Parameter` variant's name, so the study's declaration and the trader's journal spell
    /// them alike.
    pub fn settings(self) -> [(Parameter, String); 4] {
        [
            (
                Parameter::ReadDelayMilliseconds,
                self.read_delay.milliseconds().to_string(),
            ),
            (
                Parameter::OpeningSettleMinutes,
                self.entry_window.after_open().to_string(),
            ),
            (
                Parameter::FlatBeforeCloseMinutes,
                self.entry_window.flatten_before_close().to_string(),
            ),
            (
                Parameter::LongestHorizonSeconds,
                match self.longest_horizon {
                    Horizon::After(seconds) => seconds.get().to_string(),
                    Horizon::Close => "close".to_string(),
                },
            ),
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

    #[test]
    fn test_entry_window_derives_end_from_flatten_and_longest_horizon() {
        let full = session(16);
        let half = session(13);
        let window = EntryWindow::new(15, 10);
        let two_minutes = Horizon::After(NonZeroU32::new(120).unwrap());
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
            window.instants(&full, Horizon::Close),
            Ok((
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 45, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 20, 50, 0).unwrap(),
            ))
        );
        // With zero flatten minutes, a finite horizon is still bounded by last_read (20:59:59) less the horizon.
        let thirty = Horizon::After(NonZeroU32::new(30).unwrap());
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
            squeezed.instants(&half, Horizon::Close),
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
                (Parameter::ReadDelayMilliseconds, "1000".to_string()),
                (Parameter::OpeningSettleMinutes, "15".to_string()),
                (Parameter::FlatBeforeCloseMinutes, "10".to_string()),
                (Parameter::LongestHorizonSeconds, "120".to_string()),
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
            (Parameter::LongestHorizonSeconds, "close".to_string())
        );
        assert_eq!(
            point_in_time.read_delay().duration(),
            TimeDelta::milliseconds(1_000)
        );
        assert_eq!(
            point_in_time.longest_horizon(),
            Horizon::After(NonZeroU32::new(120).unwrap())
        );
        assert_eq!(point_in_time.known_at(), KnownAtSource::SipStamp);
    }
}
