//! The account's capital: the flows Alpaca reports, the founders' attribution of each, and the unit ledger folded from
//! them and the equity each session's runs observed. Trading moves the price per unit; flows move the count.
//! The attribution file's format lives here and its contents never in git.

pub mod attribution;
pub mod flow;
pub mod ledger;

pub use attribution::{
    AttributedFlow, Attribution, AttributionRefusal, Founder, FounderRefusal, Inception, Unmatched,
};
pub use flow::{
    CapitalFlow, FlowId, FlowIdRefusal, FlowKind, FlowRefusal, ReportedSign, UnmodelledCapital,
    UnmodelledKind,
};
pub use ledger::{
    Folded, Ledger, LedgerRefusal, LedgerRow, UNIT_SCALE, Units, base_unit_value, fold,
};

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::journal::{Observation, ReadLine};
use crate::common::standing::SessionEnding;
use crate::common::time::SessionDate;

/// Why a session's books were not kept, as journaled; a run that journals one fails, which raises the host's alarm.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum BooksRefusal {
    #[error("the account's equity was not read: {cause}")]
    EquityUnread { cause: String },
    #[error("the account's flows were not read: {cause}")]
    FlowsUnread { cause: String },
    /// Capital moved by an activity the ledger does not model, which it will not read as return.
    #[error("{} activities moved capital the ledger does not model", .unmodelled.len())]
    CapitalUnmodelled { unmodelled: Vec<UnmodelledCapital> },
    #[error("the attribution file was not read: {cause}")]
    AttributionUnread { cause: String },
    #[error("{0}")]
    Attribution(AttributionRefusal),
    #[error("{0}")]
    Unmatched(Unmatched),
    #[error("the shipped journals were not listed: {cause}")]
    JournalsUnlisted { cause: String },
    #[error("the journal of {session} did not read: {cause}")]
    JournalUnread { session: SessionDate, cause: String },
    #[error("the {event_type} record was not journaled: {cause}")]
    JournalUnwritten { event_type: String, cause: String },
    #[error("the calendar from inception was not read: {cause}")]
    CalendarUnread { cause: String },
    #[error("{0}")]
    Ledger(LedgerRefusal),
}

/// The account's equity observed when a run of the session ended, which may be before the close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EquityObserved {
    session: SessionDate,
    equity: Cash,
    observed_at: DateTime<Utc>,
    ending: SessionEnding,
}

/// Every external flow Alpaca reported for the account when read, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapitalFlowsRead {
    flows: Vec<CapitalFlow>,
}

/// The unit ledger's row for the session it was folded through, each founder's units then, and every session whose
/// flows were priced before its close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerFolded {
    inception: SessionDate,
    row: LedgerRow,
    holdings: BTreeMap<Founder, Units>,
    priced_before_close: BTreeSet<SessionDate>,
}

/// A session whose books were not kept, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRefused {
    session: SessionDate,
    cause: BooksRefusal,
}

/// The last `equity_observed` record of a session's journal, which a later run of the session replaces.
pub fn observed_equity(lines: &[ReadLine]) -> Option<EquityObserved> {
    lines.iter().rev().find_map(|line| match line {
        ReadLine::Read(line) => match line.typed() {
            Ok(Observation::EquityObserved(observed)) => Some(observed),
            Ok(_) | Err(_) => None,
        },
        ReadLine::Unreadable { .. } => None,
    })
}

impl EquityObserved {
    pub fn new(
        session: SessionDate,
        equity: Cash,
        observed_at: DateTime<Utc>,
        ending: SessionEnding,
    ) -> Self {
        Self {
            session,
            equity,
            observed_at,
            ending,
        }
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn equity(&self) -> Cash {
        self.equity
    }

    pub fn observed_at(&self) -> DateTime<Utc> {
        self.observed_at
    }

    pub fn ending(&self) -> SessionEnding {
        self.ending
    }
}

impl CapitalFlowsRead {
    pub fn new(flows: Vec<CapitalFlow>) -> Self {
        Self { flows }
    }
}

impl LedgerFolded {
    /// The last row of `folded`, its holdings and every session it priced before the close.
    pub fn of(folded: &Folded) -> Self {
        Self {
            inception: folded.inception(),
            row: folded
                .rows()
                .last()
                .expect("a folded ledger holds inception's row")
                .clone(),
            holdings: folded.holdings().clone(),
            priced_before_close: folded.priced_before_close().clone(),
        }
    }
}

impl LedgerRefused {
    pub fn new(session: SessionDate, cause: BooksRefusal) -> Self {
        Self { session, cause }
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;

    const CLOSED: SessionEnding = SessionEnding::ToTheClose;

    /// January 2027, whose 1st is a Friday; weekends and the 1st do not trade.
    fn day(of: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, of).unwrap())
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    #[test]
    fn test_the_equity_is_the_sessions_last_observation() {
        let line = |sequence: u64, equity: i128| {
            let record = crate::common::journal::Record::new(
                crate::common::journal::RunId::new(uuid::Uuid::nil()),
                std::num::NonZeroU64::new(sequence).unwrap(),
                day(4).regular_close(),
                None,
                Observation::EquityObserved(EquityObserved::new(
                    day(4),
                    dollars(equity),
                    day(4).regular_close(),
                    CLOSED,
                )),
            );
            crate::common::journal::read_one(1, &record.encode())
        };
        assert_eq!(observed_equity(&[]), None);
        assert_eq!(
            observed_equity(&[line(1, 1000), line(2, 1050)]).map(|observed| observed.equity()),
            Some(dollars(1050))
        );
    }
}
