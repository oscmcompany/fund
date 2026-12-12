//! Fills waiting on the live fold's clock for their markout instant, and the markouts read, missed or ended from them.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};

use crate::common::market::Symbol;
use crate::common::order::{
    DecisionQuote, FillId, Marked, MarkoutHorizon, MarkoutRead, OrderFilled,
};
use crate::common::standing::SessionEnding;

/// A fill waiting for the instant its markout reads the touch.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Pending {
    symbol: Symbol,
    filled: OrderFilled,
    horizon: MarkoutHorizon,
}

/// Fills queued by their markout instant and the markouts already read, missed or awaiting drain.
#[derive(Debug, Clone, Default)]
pub(super) struct MarkoutQueue {
    pending: BTreeMap<(DateTime<Utc>, FillId), Pending>,
    marked: Vec<MarkoutRead>,
}

impl MarkoutQueue {
    /// Queues `filled`'s touch read of `symbol` at `horizon` after the fill, or records it missed when `folded_through`
    /// has already passed that instant.
    pub(super) fn push(
        &mut self,
        symbol: Symbol,
        filled: OrderFilled,
        horizon: MarkoutHorizon,
        folded_through: Option<DateTime<Utc>>,
    ) {
        let due = horizon.after(filled.filled_at());
        match folded_through {
            Some(folded_through) if due < folded_through => {
                let marked = Marked::Missed { folded_through };
                self.marked.push(MarkoutRead::new(&filled, horizon, marked));
            }
            Some(_) | None => {
                let key = (due, filled.fill_id().clone());
                let pending = Pending {
                    symbol,
                    filled,
                    horizon,
                };
                self.pending.insert(key, pending);
            }
        }
    }

    /// Reads the touch through `quote_at` for every markout due at or before `through`, in due order.
    pub(super) fn read_due(
        &mut self,
        through: DateTime<Utc>,
        mut quote_at: impl FnMut(DateTime<Utc>, &Symbol) -> DecisionQuote,
    ) {
        while let Some(entry) = self.pending.first_entry()
            && entry.key().0 <= through
        {
            let due = entry.key().0;
            let pending = entry.remove();
            let quote = quote_at(due, &pending.symbol);
            self.marked.push(MarkoutRead::new(
                &pending.filled,
                pending.horizon,
                Marked::Read { quote },
            ));
        }
    }

    /// The earliest instant a pending markout falls due, if any.
    pub(super) fn next_due(&self) -> Option<DateTime<Utc>> {
        self.pending.keys().next().map(|(due, _)| *due)
    }

    /// The markouts read or missed since the last call, in the order they were recorded.
    pub(super) fn take_marked(&mut self) -> Vec<MarkoutRead> {
        std::mem::take(&mut self.marked)
    }

    /// Every markout already recorded and every one still waiting, ended at `ended_at` with `ending`.
    pub(super) fn end(
        &mut self,
        ended_at: DateTime<Utc>,
        ending: SessionEnding,
    ) -> Vec<MarkoutRead> {
        let mut marked = self.take_marked();
        let pending = std::mem::take(&mut self.pending);
        let ended = Marked::Ended { ended_at, ending };
        marked.extend(
            pending
                .into_values()
                .map(|pending| MarkoutRead::new(&pending.filled, pending.horizon, ended)),
        );
        marked
    }
}
