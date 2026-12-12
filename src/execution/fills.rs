//! Reads the account's fills for a wave's executed orders together, keeping fills by id across a bounded number of
//! polls until each order's fills account for its execution or why they did not is recorded.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};

use crate::broker::{Broker, BrokerOrderId};
use crate::common::journal::Observation;
use crate::common::market::Shares;
use crate::common::order::{
    BrokerFailure, ClientOrderId, FillsUnmatchedCause, OrderFilled, OrderFillsUnmatched,
};

use super::{Followed, OrderOutcome, Patience};

/// Reads of the account's fills an executed order is given for its fills to account for its execution, a poll apart.
const FILL_READS: u32 = 3;

/// An order followed to its close having executed `executed`, whose fills are still to be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Executed {
    id: ClientOrderId,
    order: BrokerOrderId,
    sent_at: DateTime<Utc>,
    executed: Shares,
}

impl Executed {
    pub(super) fn new(
        id: ClientOrderId,
        order: BrokerOrderId,
        sent_at: DateTime<Utc>,
        executed: Shares,
    ) -> Self {
        Self {
            id,
            order,
            sent_at,
            executed,
        }
    }
}

/// `followed`, a wave's orders, with each executed order's fills read and journaled after its close, every order's
/// from one read of the account's fills at a time.
pub(super) async fn with_fills(
    broker: &impl Broker,
    followed: Vec<Followed>,
    patience: Patience,
) -> Vec<(Vec<Observation>, OrderOutcome)> {
    let unread: Vec<&Executed> = followed
        .iter()
        .filter_map(|(_, _, unread)| unread.as_ref())
        .collect();
    let mut read = read_fills(broker, &unread, patience).await;
    followed
        .into_iter()
        .map(|(mut observations, outcome, unread)| {
            let Some(unread) = unread else {
                return (observations, outcome);
            };
            let (executions, unmatched) = read.remove(&unread.id).unwrap_or_default();
            observations.extend(executions.iter().cloned().map(Observation::OrderFilled));
            observations.extend(unmatched.map(Observation::OrderFillsUnmatched));
            let outcome = match outcome {
                OrderOutcome::Closed { fill, .. } => OrderOutcome::Closed { fill, executions },
                OrderOutcome::Guarded(_)
                | OrderOutcome::Refused
                | OrderOutcome::Unresolved { .. } => outcome,
            };
            (observations, outcome)
        })
        .collect()
}

/// One order's fills as read, and why they do not account for its execution when they never do.
type OrderFills = (Vec<OrderFilled>, Option<OrderFillsUnmatched>);

/// The fills the broker reports for each of `orders`, read for all of them at once from a second before the first was
/// sent and kept by fill id across reads, an order's fills set once they sum to its execution, until every order's do
/// or `FILL_READS` reads have passed, with why an order's do not when they never do.
async fn read_fills(
    broker: &impl Broker,
    orders: &[&Executed],
    patience: Patience,
) -> BTreeMap<ClientOrderId, OrderFills> {
    let mut filled: BTreeMap<ClientOrderId, Vec<OrderFilled>> =
        orders.iter().map(|order| (order.id, Vec::new())).collect();
    let mut matched: BTreeMap<ClientOrderId, bool> =
        orders.iter().map(|order| (order.id, false)).collect();
    // The broker reads `after` to the whole second, so the read starts a second early and keeps every order's fills.
    let Some(after) = orders.iter().map(|order| order.sent_at).min() else {
        return BTreeMap::new();
    };
    let after = after - TimeDelta::seconds(1);
    let mut reads = 0;
    loop {
        reads += 1;
        let mut causes: BTreeMap<ClientOrderId, FillsUnmatchedCause> = BTreeMap::new();
        let read = broker.fills_after(after).await;
        for order in orders {
            if matched[&order.id] {
                continue;
            }
            let kept = filled.entry(order.id).or_default();
            let fills = match &read {
                Ok(fills) => fills,
                Err(error) => {
                    causes.insert(
                        order.id,
                        FillsUnmatchedCause::Unread(BrokerFailure::from(error)),
                    );
                    continue;
                }
            };
            for fill in fills.iter().filter(|fill| *fill.order() == order.order) {
                if kept.iter().all(|known| known.fill_id() != fill.id()) {
                    kept.push(OrderFilled::new(
                        order.id,
                        fill.id().clone(),
                        fill.fill().filled_against(),
                        fill.fill().shares(),
                        fill.fill().price(),
                    ));
                }
            }
            let summed = kept.iter().try_fold(Shares::default(), |sum, fill| {
                sum.checked_plus(fill.shares())
            });
            let cause = match summed {
                Some(read) => match read.cmp(&order.executed) {
                    std::cmp::Ordering::Equal => {
                        matched.insert(order.id, true);
                        continue;
                    }
                    std::cmp::Ordering::Less => FillsUnmatchedCause::Short { read, reads },
                    std::cmp::Ordering::Greater => FillsUnmatchedCause::Over { read, reads },
                },
                None => FillsUnmatchedCause::Overflowed {
                    fills: kept.len() as u64,
                },
            };
            causes.insert(order.id, cause);
        }
        if causes.is_empty() || reads >= FILL_READS {
            return orders
                .iter()
                .map(|order| {
                    let unmatched = causes
                        .remove(&order.id)
                        .map(|cause| OrderFillsUnmatched::new(order.id, order.executed, cause));
                    let fills = filled.remove(&order.id).unwrap_or_default();
                    (order.id, (fills, unmatched))
                })
                .collect();
        }
        tokio::time::sleep(patience.poll()).await;
    }
}
