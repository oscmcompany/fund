//! External cash flows Alpaca reports: typed ids, kinds, signed amounts, and unmodelled activities.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::time::SessionDate;

/// The id Alpaca gives an account activity, which names a flow in the attribution file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct FlowId(String);

/// Why a flow id was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum FlowIdRefusal {
    #[error("a flow id is empty")]
    Empty,
}

/// The kind of an external flow the ledger models.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum FlowKind {
    /// A cash deposit from a bank.
    Deposit,
    /// A cash withdrawal to a bank.
    Withdrawal,
    /// Cash journaled between accounts on the broker's books, either way.
    Journal,
}

/// An external movement of capital the ledger does not model, which refuses the books rather than read as return.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum UnmodelledKind {
    /// Cash moved in or out by an account transfer.
    AccountTransferCash,
    /// Securities moved in or out by an account transfer.
    AccountTransferSecurities,
    /// A cash receipt the broker does not say is a deposit.
    CashReceipt,
    /// A journal entry the broker does not say is cash.
    JournalEntry,
    /// Securities journaled between accounts.
    JournalSecurities,
    /// A cash transaction the broker does not say is a deposit or a withdrawal.
    CashTransaction,
}

/// One activity moving capital the ledger does not model, named so an operator can decide it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnmodelledCapital {
    id: FlowId,
    kind: UnmodelledKind,
    date: SessionDate,
}

/// The sign the broker reported a flow's amount with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReportedSign {
    Positive,
    Negative,
}

/// One external flow of cash into or out of the account, signed by its effect: positive in, negative out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "CapitalFlowFields")]
pub struct CapitalFlow {
    id: FlowId,
    kind: FlowKind,
    /// The day Alpaca dates the flow, which need not trade.
    date: SessionDate,
    /// When the broker posted the flow, `None` when it reported no posting instant.
    known_at: Option<DateTime<Utc>>,
    amount: Cash,
    /// The sign the amount was reported with, which for a withdrawal may differ from its effect's.
    reported_sign: ReportedSign,
}

#[derive(Deserialize)]
struct CapitalFlowFields {
    id: FlowId,
    kind: FlowKind,
    date: SessionDate,
    known_at: Option<DateTime<Utc>>,
    amount: Cash,
    reported_sign: ReportedSign,
}

/// Why a flow was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum FlowRefusal {
    /// A reported amount whose sign the kind forbids, or zero, which moves nothing.
    #[error("a {kind} of {amount:?} has the wrong sign")]
    Sign { kind: FlowKind, amount: Cash },
}

impl FlowId {
    pub fn new(raw: String) -> Result<Self, FlowIdRefusal> {
        match raw.is_empty() {
            true => Err(FlowIdRefusal::Empty),
            false => Ok(Self(raw)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for FlowId {
    type Error = FlowIdRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(raw)
    }
}

impl From<FlowId> for String {
    fn from(id: FlowId) -> Self {
        id.0
    }
}

impl UnmodelledCapital {
    pub fn new(id: FlowId, kind: UnmodelledKind, date: SessionDate) -> Self {
        Self { id, kind, date }
    }

    pub fn id(&self) -> &FlowId {
        &self.id
    }

    pub fn kind(&self) -> UnmodelledKind {
        self.kind
    }
}

impl CapitalFlow {
    /// The flow `reported` describes, signed by its effect. A withdrawal reads as cash leaving whichever sign it was
    /// reported with, since no live withdrawal has yet shown which the broker sends.
    pub fn new(
        id: FlowId,
        kind: FlowKind,
        date: SessionDate,
        known_at: Option<DateTime<Utc>>,
        reported: Cash,
    ) -> Result<Self, FlowRefusal> {
        let refused = FlowRefusal::Sign {
            kind,
            amount: reported,
        };
        let reported_sign = match reported.units().cmp(&0) {
            std::cmp::Ordering::Greater => ReportedSign::Positive,
            std::cmp::Ordering::Less => ReportedSign::Negative,
            std::cmp::Ordering::Equal => return Err(refused),
        };
        let amount = match (kind, reported_sign) {
            (FlowKind::Deposit, ReportedSign::Positive)
            | (FlowKind::Withdrawal, ReportedSign::Negative)
            | (FlowKind::Journal, ReportedSign::Positive | ReportedSign::Negative) => reported,
            (FlowKind::Withdrawal, ReportedSign::Positive) => Cash::from_units(-reported.units()),
            (FlowKind::Deposit, ReportedSign::Negative) => return Err(refused),
        };
        Ok(Self {
            id,
            kind,
            date,
            known_at,
            amount,
            reported_sign,
        })
    }

    pub fn id(&self) -> &FlowId {
        &self.id
    }

    pub fn kind(&self) -> FlowKind {
        self.kind
    }

    pub fn date(&self) -> SessionDate {
        self.date
    }

    pub fn known_at(&self) -> Option<DateTime<Utc>> {
        self.known_at
    }

    pub fn amount(&self) -> Cash {
        self.amount
    }

    pub fn reported_sign(&self) -> ReportedSign {
        self.reported_sign
    }
}

impl TryFrom<CapitalFlowFields> for CapitalFlow {
    type Error = FlowRefusal;

    fn try_from(fields: CapitalFlowFields) -> Result<Self, Self::Error> {
        let magnitude = fields
            .amount
            .units()
            .checked_abs()
            .ok_or(FlowRefusal::Sign {
                kind: fields.kind,
                amount: fields.amount,
            })?;
        let reported = Cash::from_units(match fields.reported_sign {
            ReportedSign::Positive => magnitude,
            ReportedSign::Negative => -magnitude,
        });
        let flow = Self::new(
            fields.id,
            fields.kind,
            fields.date,
            fields.known_at,
            reported,
        )?;
        match flow.amount == fields.amount {
            true => Ok(flow),
            false => Err(FlowRefusal::Sign {
                kind: fields.kind,
                amount: fields.amount,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use strum::IntoEnumIterator;

    use super::*;

    /// January 2027, whose 1st is a Friday; weekends and the 1st do not trade.
    fn day(of: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, of).unwrap())
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    fn id(raw: &str) -> FlowId {
        FlowId::new(raw.to_string()).unwrap()
    }

    #[test]
    fn test_a_flow_kind_reads_in_our_vocabulary() {
        for kind in FlowKind::iter() {
            let named: &'static str = kind.into();
            assert_eq!(
                serde_json::to_string(&kind).unwrap(),
                format!("\"{named}\"")
            );
            assert_eq!(named.parse::<FlowKind>().unwrap(), kind);
        }
        let names: Vec<&str> = FlowKind::iter().map(Into::into).collect();
        assert_eq!(names, ["deposit", "withdrawal", "journal"]);
        for kind in UnmodelledKind::iter() {
            let named: &'static str = kind.into();
            assert_eq!(
                serde_json::to_string(&kind).unwrap(),
                format!("\"{named}\"")
            );
        }
    }

    #[test]
    fn test_a_flow_refuses_a_sign_its_kind_forbids() {
        let read = |kind, amount| CapitalFlow::new(id("x"), kind, day(4), None, dollars(amount));
        let effect = |kind, amount| {
            read(kind, amount).map(|flow| (flow.amount().units(), flow.reported_sign()))
        };
        assert_eq!(
            effect(FlowKind::Deposit, 5),
            Ok((5_000_000_000_000, ReportedSign::Positive))
        );
        assert_eq!(
            effect(FlowKind::Withdrawal, -5),
            Ok((-5_000_000_000_000, ReportedSign::Negative))
        );
        assert_eq!(
            effect(FlowKind::Journal, 5),
            Ok((5_000_000_000_000, ReportedSign::Positive))
        );
        assert_eq!(
            effect(FlowKind::Journal, -5),
            Ok((-5_000_000_000_000, ReportedSign::Negative))
        );
        for (kind, amount) in [
            (FlowKind::Deposit, -5),
            (FlowKind::Deposit, 0),
            (FlowKind::Withdrawal, 0),
            (FlowKind::Journal, 0),
        ] {
            assert_eq!(
                read(kind, amount),
                Err(FlowRefusal::Sign {
                    kind,
                    amount: dollars(amount)
                })
            );
        }
        assert_eq!(FlowId::new(String::new()), Err(FlowIdRefusal::Empty));
    }

    /// A withdrawal reported positive reads as cash leaving and keeps the sign it came with, on the wire and back.
    #[test]
    fn test_a_withdrawal_reported_positive_is_cash_leaving_with_its_sign_kept() {
        let posted = "2027-01-04T22:00:00Z".parse().unwrap();
        let flow = CapitalFlow::new(
            id("x"),
            FlowKind::Withdrawal,
            day(4),
            Some(posted),
            dollars(5),
        )
        .unwrap();
        assert_eq!(flow.amount(), dollars(-5));
        assert_eq!(flow.reported_sign(), ReportedSign::Positive);
        let written = serde_json::to_string(&flow).unwrap();
        assert_eq!(
            written,
            r#"{"id":"x","kind":"withdrawal","date":"2027-01-04","known_at":"2027-01-04T22:00:00Z","amount":"-5000000000000","reported_sign":"positive"}"#
        );
        assert_eq!(serde_json::from_str::<CapitalFlow>(&written).unwrap(), flow);
        let disagreeing = written.replace("\"-5000000000000\"", "\"5000000000000\"");
        assert!(serde_json::from_str::<CapitalFlow>(&disagreeing).is_err());
        let unsigned = written.replace(
            "\"-5000000000000\"",
            "\"-170141183460469231731687303715884105728\"",
        );
        assert!(serde_json::from_str::<CapitalFlow>(&unsigned).is_err());
    }
}
