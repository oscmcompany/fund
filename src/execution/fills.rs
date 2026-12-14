//! Reads the account's fills for a batch of executed orders in one broker call, deduplicating by fill id against fills
//! already seen and reporting why any order's fills do not yet account for its execution.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};

use crate::broker::{Broker, BrokerOrderId};
use crate::common::market::{Shares, Symbol};
use crate::common::order::{
    BrokerFailure, ClientOrderId, FillsUnmatchedCause, OrderFilled, OrderFillsUnmatched,
};

/// An order followed to its close having executed `executed`, whose fills are read on the fold's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Executed {
    id: ClientOrderId,
    order: BrokerOrderId,
    symbol: Symbol,
    sent_at: DateTime<Utc>,
    /// When the broker reported the order closed, so no fill of it is stamped later.
    closed_at: DateTime<Utc>,
    executed: Shares,
}

impl Executed {
    pub fn new(
        id: ClientOrderId,
        order: BrokerOrderId,
        symbol: Symbol,
        (sent_at, closed_at): (DateTime<Utc>, DateTime<Utc>),
        executed: Shares,
    ) -> Self {
        Self {
            id,
            order,
            symbol,
            sent_at,
            closed_at,
            executed,
        }
    }

    pub fn id(&self) -> ClientOrderId {
        self.id
    }

    pub fn order(&self) -> &BrokerOrderId {
        &self.order
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn sent_at(&self) -> DateTime<Utc> {
        self.sent_at
    }

    pub fn closed_at(&self) -> DateTime<Utc> {
        self.closed_at
    }

    pub fn executed(&self) -> Shares {
        self.executed
    }
}

/// One order's newly read fills from a single broker query and why its cumulative fills still do not account for its
/// execution, if they do not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillReadOutcome {
    added: Vec<OrderFilled>,
    unmatched: Option<OrderFillsUnmatched>,
}

impl FillReadOutcome {
    pub fn added(&self) -> &[OrderFilled] {
        &self.added
    }

    pub fn into_parts(self) -> (Vec<OrderFilled>, Option<OrderFillsUnmatched>) {
        (self.added, self.unmatched)
    }

    pub fn unmatched(&self) -> Option<&OrderFillsUnmatched> {
        self.unmatched.as_ref()
    }
}

/// One broker read of the account's fills for every order in `orders`, starting a second before the earliest order's
/// `sent_at`, keeping only fills not already in `seen` and comparing `seen + added` against each order's execution.
pub async fn read_fills_once(
    broker: &impl Broker,
    orders: &[(&Executed, &[OrderFilled], u32)],
) -> BTreeMap<ClientOrderId, FillReadOutcome> {
    // The broker reads `after` to the whole second, so the read starts a second early and covers every order.
    let Some(after) = orders.iter().map(|(order, _, _)| order.sent_at).min() else {
        return BTreeMap::new();
    };
    let read = broker.fills_after(after - TimeDelta::seconds(1)).await;
    let mut outcomes = BTreeMap::new();
    for &(order, seen, prior_reads) in orders {
        let reads = prior_reads.saturating_add(1);
        let fills = match &read {
            Ok(fills) => fills,
            Err(error) => {
                outcomes.insert(
                    order.id,
                    FillReadOutcome {
                        added: Vec::new(),
                        unmatched: Some(OrderFillsUnmatched::new(
                            order.id,
                            order.executed,
                            FillsUnmatchedCause::Unread(BrokerFailure::from(error)),
                        )),
                    },
                );
                continue;
            }
        };
        let mut added: Vec<OrderFilled> = Vec::new();
        for fill in fills.iter().filter(|fill| *fill.order() == order.order) {
            if seen.iter().all(|known| known.fill_id() != fill.id())
                && added.iter().all(|known| known.fill_id() != fill.id())
            {
                added.push(OrderFilled::new(
                    order.id,
                    fill.id().clone(),
                    fill.fill().filled_against(),
                    fill.fill().shares(),
                    fill.fill().price(),
                ));
            }
        }
        let summed = seen
            .iter()
            .chain(&added)
            .try_fold(Shares::default(), |sum, fill| {
                sum.checked_plus(fill.shares())
            });
        let cause = match summed {
            Some(total) => match total.cmp(&order.executed) {
                std::cmp::Ordering::Equal => None,
                std::cmp::Ordering::Less => Some(FillsUnmatchedCause::Short { read: total, reads }),
                std::cmp::Ordering::Greater => {
                    Some(FillsUnmatchedCause::Over { read: total, reads })
                }
            },
            None => Some(FillsUnmatchedCause::Overflowed {
                fills: (seen.len() + added.len()) as u64,
            }),
        };
        let unmatched =
            cause.map(|cause| OrderFillsUnmatched::new(order.id, order.executed, cause));
        outcomes.insert(order.id, FillReadOutcome { added, unmatched });
    }
    outcomes
}
