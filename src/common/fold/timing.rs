//! The instants a decision may read: how long after an event its read is taken, and which events open one.

use chrono::{DateTime, TimeDelta, Utc};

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

/// The minutes after the open that events are drawn from, `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryWindow {
    start: u16,
    end: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the window from minute {start} to minute {end} is empty")]
pub struct EmptyWindow {
    start: u16,
    end: u16,
}

impl EntryWindow {
    pub fn new(start: u16, end: u16) -> Result<Self, EmptyWindow> {
        match start < end {
            true => Ok(Self { start, end }),
            false => Err(EmptyWindow { start, end }),
        }
    }

    pub fn start(self) -> u16 {
        self.start
    }

    pub fn end(self) -> u16 {
        self.end
    }

    /// The window on a session opening at `open`, as the instants `[start, end)`.
    pub fn instants(self, open: DateTime<Utc>) -> (DateTime<Utc>, DateTime<Utc>) {
        let minutes = |minute: u16| open + TimeDelta::minutes(i64::from(minute));
        (minutes(self.start), minutes(self.end))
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
    known_at: KnownAtSource,
}

impl PointInTime {
    pub fn new(read_delay: ReadDelay, entry_window: EntryWindow, known_at: KnownAtSource) -> Self {
        Self {
            read_delay,
            entry_window,
            known_at,
        }
    }

    pub fn read_delay(self) -> ReadDelay {
        self.read_delay
    }

    pub fn entry_window(self) -> EntryWindow {
        self.entry_window
    }

    pub fn known_at(self) -> KnownAtSource {
        self.known_at
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn test_an_entry_window_spans_its_minutes_from_the_open() {
        let open = Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap();
        assert_eq!(
            EntryWindow::new(20, 21).unwrap().instants(open),
            (
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 50, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 3, 2, 14, 51, 0).unwrap(),
            )
        );
        assert_eq!(
            EntryWindow::new(5, 5),
            Err(EmptyWindow { start: 5, end: 5 })
        );
        assert_eq!(
            ReadDelay::from_milliseconds(1500).duration(),
            TimeDelta::milliseconds(1500)
        );
    }
}
