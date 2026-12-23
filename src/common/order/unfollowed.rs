//! Account fills no run followed from a decision: sorts what the session journals left out into late fills of
//! acknowledged orders and uncosted fills beside the session's unreadable lines.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::Side;
use crate::common::journal::{self, Observation, ReadLine};
use crate::common::market::{Price, Shares, Symbol};

use super::{BrokerFill, BrokerOrderId, ClientOrderId, FillId, OrderFilled};

/// Why a fill the account reports is journaled without a cost.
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
pub enum UncostedCause {
    /// Its order is none a run of the sessions read acknowledged, as the backstop's close of every position is, so no
    /// decision quote prices it.
    Unacknowledged,
}

/// A fill no run followed from a decision, as the account reported it, and why it carries no cost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillUncosted {
    fill_id: FillId,
    broker_order_id: BrokerOrderId,
    symbol: Symbol,
    side: Side,
    filled_at: DateTime<Utc>,
    shares: Shares,
    price: Price,
    cause: UncostedCause,
    /// The session's lines that did not read when it was sorted, any of which may have been its order's
    /// acknowledgement.
    unread: Vec<LinesUnread>,
}

/// How many of a session's journal lines naming `event_type` did not read, `None` for lines that name none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinesUnread {
    event_type: Option<String>,
    lines: u64,
}

impl FillUncosted {
    pub fn new(fill: &BrokerFill, cause: UncostedCause, unread: Vec<LinesUnread>) -> Self {
        Self {
            fill_id: fill.id().clone(),
            broker_order_id: fill.order().clone(),
            symbol: fill.fill().symbol().clone(),
            side: fill.fill().side(),
            filled_at: fill.fill().filled_against(),
            shares: fill.fill().shares(),
            price: fill.fill().price(),
            cause,
            unread,
        }
    }

    pub fn cause(&self) -> UncostedCause {
        self.cause
    }

    pub fn filled_at(&self) -> DateTime<Utc> {
        self.filled_at
    }
}

/// What the journal `lines` of the sessions read, from every run, leave out of the account's `fills`: a fill of an
/// order a run acknowledged, read after its order's fill reads, as `order_filled` under that order's client id, so the
/// refit costs it against its decision, and any other as `fill_uncosted` beside the count of lines that did not read,
/// by event type; a fill already journaled either way is left out.
pub fn unfollowed(lines: &[ReadLine], fills: &[BrokerFill]) -> Vec<Observation> {
    let mut journaled: BTreeSet<FillId> = BTreeSet::new();
    let mut acknowledged: BTreeMap<BrokerOrderId, ClientOrderId> = BTreeMap::new();
    let unread_lines = journal::observations(lines, |_, observation| match observation {
        Observation::OrderAcknowledged(order) => {
            acknowledged.insert(order.broker_order_id().clone(), order.client_order_id());
        }
        Observation::OrderFilled(filled) => {
            journaled.insert(filled.fill_id().clone());
        }
        Observation::FillUncosted(uncosted) => {
            journaled.insert(uncosted.fill_id);
        }
        Observation::ConfigurationResolved(_)
        | Observation::PartitionWritten(_)
        | Observation::PartitionFailed(_)
        | Observation::ConditionsWritten(_)
        | Observation::TicksCopied(_)
        | Observation::TicksFound(_)
        | Observation::TicksDeleted(_)
        | Observation::HealFinished(_)
        | Observation::ArchiveSurveyed(_)
        | Observation::ViewsChecked(_)
        | Observation::DatasetRead(_)
        | Observation::ExperimentRan(_)
        | Observation::QuestionDeclared(_)
        | Observation::VerdictReached(_)
        | Observation::OrderSubmitted(_)
        | Observation::OrderClosed(_)
        | Observation::OrderFillsUnmatched(_)
        | Observation::OrderRefused(_)
        | Observation::OrderUnresolved(_)
        | Observation::OrderGuarded(_)
        | Observation::TradabilityRead(_)
        | Observation::TradabilityUnread(_)
        | Observation::BookReconciled(_)
        | Observation::TargetDecided(_)
        | Observation::DecisionSkipped(_)
        | Observation::SessionOpened(_)
        | Observation::NamesWatched(_)
        | Observation::StreamSubscribed(_)
        | Observation::StreamResubscribed(_)
        | Observation::ArrivalBoundsDerived(_)
        | Observation::ArrivalLagRead(_)
        | Observation::BarBuilt(_)
        | Observation::MinuteAbandoned(_)
        | Observation::PlaybookRead(_)
        | Observation::PlaybookUploaded(_)
        | Observation::ModelUploaded(_)
        | Observation::CostModelUploaded(_)
        | Observation::CostModelRefitted(_)
        | Observation::CostModelRefitRefused(_)
        | Observation::CostModelFollowed(_)
        | Observation::SessionHalted(_)
        | Observation::BookFlattened(_)
        | Observation::ViabilityRead(_)
        | Observation::ReadsTallied(_)
        | Observation::HorizonsHeld(_)
        | Observation::ViabilityTallied(_)
        | Observation::MarkoutRead(_)
        | Observation::DriftRead(_)
        | Observation::DriftFollowed(_)
        | Observation::EquityObserved(_)
        | Observation::CapitalFlowsRead(_)
        | Observation::LedgerFolded(_)
        | Observation::LedgerRefused(_)
        | Observation::IndexSharpeRead(_)
        | Observation::CouplingsFitted(_)
        | Observation::TradedSessionsCompared(_)
        | Observation::TradedSessionsUnlisted(_)
        | Observation::LossAttributed(_)
        | Observation::LiveRecordRead(_)
        | Observation::SessionClosed(_) => {}
    });
    let mut unread_counts: BTreeMap<Option<String>, u64> = BTreeMap::new();
    for item in unread_lines {
        *unread_counts
            .entry(item.event_type().map(str::to_string))
            .or_default() += 1;
    }
    let unread: Vec<LinesUnread> = unread_counts
        .into_iter()
        .map(|(event_type, lines)| LinesUnread { event_type, lines })
        .collect();
    fills
        .iter()
        .filter(|fill| !journaled.contains(fill.id()))
        .map(|fill| match acknowledged.get(fill.order()) {
            Some(client_order_id) => Observation::OrderFilled(OrderFilled::new(
                *client_order_id,
                fill.id().clone(),
                fill.fill().filled_against(),
                fill.fill().shares(),
                fill.fill().price(),
            )),
            None => Observation::FillUncosted(FillUncosted::new(
                fill,
                UncostedCause::Unacknowledged,
                unread.clone(),
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::book::Fill;
    use crate::common::journal::RunId;
    use crate::common::market::DollarVolume;
    use crate::common::order::{Acknowledgement, OrderAcknowledged};

    /// A fill the account reports and no run journaled is journaled once: as `order_filled` under its order's client id
    /// when a run acknowledged the order, so a fill read after its order's reads is costed, and otherwise, as the
    /// backstop's close of every position, as `fill_uncosted` with why.
    #[test]
    fn test_a_fill_no_run_journaled_is_journaled_once_by_its_order() {
        use crate::common::journal::{Record, read};
        use std::num::NonZeroU64;
        let run = RunId::new(uuid::Uuid::from_u128(2));
        let id = ClientOrderId::new(run, 7);
        let at = |text: &str| -> DateTime<Utc> { format!("2026-10-06T{text}Z").parse().unwrap() };
        let fill = |fill: &str, order: &str, side: Side| {
            BrokerFill::new(
                FillId::new(fill.to_string()),
                BrokerOrderId::new(order.to_string()),
                Fill::new(
                    at("14:00:01"),
                    Symbol::new("AAA").unwrap(),
                    side,
                    Shares::whole(1).unwrap(),
                    Price::from_ticks(10_000_000).unwrap(),
                    DollarVolume::default(),
                )
                .unwrap(),
            )
        };
        let followed = fill("followed", "broker-1", Side::Buy);
        let late = fill("late", "broker-1", Side::Buy);
        let closing = fill("closing", "broker-close", Side::Sell);
        let observations = [
            Observation::OrderAcknowledged(OrderAcknowledged::new(
                id,
                BrokerOrderId::new("broker-1".to_string()),
                at("14:00:00"),
                250_000,
                Acknowledgement::Answered,
            )),
            Observation::OrderFilled(OrderFilled::new(
                id,
                FillId::new("followed".to_string()),
                at("14:00:01"),
                Shares::whole(1).unwrap(),
                Price::from_ticks(10_000_000).unwrap(),
            )),
        ];
        let mut lines: Vec<String> = observations
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                let sequence = NonZeroU64::new(index as u64 + 1).unwrap();
                Record::new(run, sequence, at("14:00:02"), None, observation).encode()
            })
            .collect();
        let fills = [followed, late, closing.clone()];
        let journaled = unfollowed(&read(&lines.join("\n")), &fills);
        assert_eq!(
            journaled,
            [
                Observation::OrderFilled(OrderFilled::new(
                    id,
                    FillId::new("late".to_string()),
                    at("14:00:01"),
                    Shares::whole(1).unwrap(),
                    Price::from_ticks(10_000_000).unwrap(),
                )),
                Observation::FillUncosted(FillUncosted::new(
                    &closing,
                    UncostedCause::Unacknowledged,
                    Vec::new()
                )),
            ]
        );
        let payload = serde_json::to_value(&journaled[1]).unwrap()["payload"].clone();
        assert_eq!(
            (
                payload["broker_order_id"].as_str(),
                payload["side"].as_str(),
                payload["cause"].as_str()
            ),
            (Some("broker-close"), Some("sell"), Some("unacknowledged"))
        );
        for (index, observation) in journaled.into_iter().enumerate() {
            let sequence = NonZeroU64::new(index as u64 + 10).unwrap();
            lines.push(Record::new(run, sequence, at("16:01:00"), None, observation).encode());
        }
        assert_eq!(unfollowed(&read(&lines.join("\n")), &fills), []);
    }

    /// An uncosted fill journals beside it how many of the session's lines did not read, by the event type each names,
    /// so an acknowledgement in a schema this build does not read is visible rather than silently uncosted.
    #[test]
    fn test_an_uncosted_fill_counts_the_lines_that_did_not_read() {
        use crate::common::journal::read;
        let at = |text: &str| -> DateTime<Utc> { format!("2026-10-06T{text}Z").parse().unwrap() };
        let fill = BrokerFill::new(
            FillId::new("late".to_string()),
            BrokerOrderId::new("broker-1".to_string()),
            Fill::new(
                at("14:00:01"),
                Symbol::new("AAA").unwrap(),
                Side::Buy,
                Shares::whole(1).unwrap(),
                Price::from_ticks(10_000_000).unwrap(),
                DollarVolume::default(),
            )
            .unwrap(),
        );
        let older = |sequence: u64| {
            serde_json::json!({
                "schema_version": 1,
                "run_id": RunId::new(uuid::Uuid::from_u128(2)),
                "sequence": sequence,
                "timestamp": "2026-10-06T14:00:00Z",
                "event_type": "order_acknowledged",
                "payload": {"broker_order_id": "broker-1"},
            })
            .to_string()
        };
        let lines = [older(1), older(2), "not json".to_string()].join("\n");
        let journaled = unfollowed(&read(&lines), &[fill]);
        assert_eq!(journaled.len(), 1);
        let payload = serde_json::to_value(&journaled[0]).unwrap()["payload"].clone();
        assert_eq!(payload["cause"].as_str(), Some("unacknowledged"));
        assert_eq!(
            payload["unread"],
            serde_json::json!([
                {"event_type": null, "lines": 1},
                {"event_type": "order_acknowledged", "lines": 2},
            ])
        );
    }

    /// Each uncosted cause's name is the one serde journals.
    #[test]
    fn test_uncosted_cause_names_agree_with_their_journaled_form() {
        use strum::IntoEnumIterator;
        for cause in UncostedCause::iter() {
            let journaled = serde_json::to_value(cause).unwrap();
            assert_eq!(journaled.as_str(), Some(cause.to_string().as_str()));
            assert_eq!(cause.to_string().parse::<UncostedCause>(), Ok(cause));
        }
    }
}
