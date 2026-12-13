//! The account's capital: the flows Alpaca reports, the founders' attribution of each, and the unit ledger folded from
//! them and the equity each session's runs observed. Trading moves the price per unit; flows move the count.

mod attribution;
mod flow;
mod ledger;

pub use attribution::{
    AttributedFlow, Attribution, AttributionRefusal, Founder, FounderRefusal, Inception, Unmatched,
};
pub use flow::{
    CapitalFlow, FlowId, FlowIdRefusal, FlowKind, FlowRefusal, ReportedSign, UnmodelledCapital,
    UnmodelledKind,
};
pub use ledger::{
    EquityObserved, Folded, Ledger, LedgerFolded, LedgerRefusal, LedgerRow, UNIT_SCALE, Units,
    base_unit_value, fold,
};

use serde::{Deserialize, Serialize};

use crate::common::journal::{Observation, ReadLine};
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

/// Every external flow Alpaca reported for the account when read, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapitalFlowsRead {
    flows: Vec<CapitalFlow>,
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

impl CapitalFlowsRead {
    pub fn new(flows: Vec<CapitalFlow>) -> Self {
        Self { flows }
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
    use crate::common::book::Cash;
    use crate::common::standing::SessionEnding;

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
