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

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::common::journal::RunId;
    use crate::common::market::{Price, Shares};
    use crate::common::order::{ClientOrderId, QuoteAbsence};

    fn at(text: &str) -> DateTime<Utc> {
        format!("2026-10-06T{text}Z").parse().unwrap()
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn filled(id: &str, filled_at: DateTime<Utc>) -> OrderFilled {
        OrderFilled::new(
            ClientOrderId::new(RunId::new(Uuid::from_u128(1)), 0),
            FillId::new(id.to_string()),
            filled_at,
            Shares::whole(1).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
        )
    }

    fn horizon(seconds: u32) -> MarkoutHorizon {
        MarkoutHorizon::from_seconds(seconds)
    }

    #[test]
    fn test_markout_queue_boundaries_read_due_and_end() {
        let mut queue = MarkoutQueue::default();
        assert_eq!(queue.next_due(), None);

        let ten = horizon(10);
        // due (14:00:10) < folded_through (14:00:11): immediately missed.
        let missed_fill = filled("missed", at("14:00:00"));
        queue.push(
            symbol("AAA"),
            missed_fill.clone(),
            ten,
            Some(at("14:00:11")),
        );
        assert_eq!(queue.next_due(), None);
        assert_eq!(
            queue.take_marked(),
            vec![MarkoutRead::new(
                &missed_fill,
                ten,
                Marked::Missed {
                    folded_through: at("14:00:11"),
                },
            )]
        );
        assert_eq!(queue.take_marked(), Vec::new());

        // due (14:00:15) == folded_through (14:00:15): queued, not missed.
        let boundary_fill = filled("boundary", at("14:00:05"));
        queue.push(
            symbol("AAA"),
            boundary_fill.clone(),
            ten,
            Some(at("14:00:15")),
        );
        assert_eq!(queue.next_due(), Some(at("14:00:15")));
        assert_eq!(queue.take_marked(), Vec::new());

        // due (14:00:30) with None folded_through, pushed before an earlier due (14:00:25) to prove due-order sorting.
        let unclocked_fill = filled("unclocked", at("14:00:20"));
        queue.push(symbol("CCC"), unclocked_fill.clone(), ten, None);
        let later_fill = filled("later", at("14:00:15"));
        queue.push(symbol("BBB"), later_fill.clone(), ten, Some(at("14:00:15")));
        assert_eq!(queue.next_due(), Some(at("14:00:15")));

        // read_due at due == through reads only the 14:00:15 fill and leaves later fills queued.
        let mut queried = Vec::new();
        let none_folded = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        queue.read_due(at("14:00:15"), |due, name| {
            queried.push((due, name.clone()));
            none_folded
        });
        assert_eq!(queried, vec![(at("14:00:15"), symbol("AAA"))]);
        assert_eq!(queue.next_due(), Some(at("14:00:25")));

        // read_due at due < through reads the 14:00:25 fill and leaves the 14:00:30 fill queued.
        let stream_lost = DecisionQuote::Unquoted {
            cause: QuoteAbsence::StreamLost {
                since: at("14:00:20"),
            },
        };
        queue.read_due(at("14:00:26"), |due, name| {
            queried.push((due, name.clone()));
            stream_lost
        });
        assert_eq!(
            queried,
            vec![
                (at("14:00:15"), symbol("AAA")),
                (at("14:00:25"), symbol("BBB")),
            ]
        );
        assert_eq!(queue.next_due(), Some(at("14:00:30")));

        // end drains already-read markouts followed by every remaining pending fill in due order.
        let ended = queue.end(at("20:00:00"), SessionEnding::ToTheClose);
        assert_eq!(
            ended,
            vec![
                MarkoutRead::new(&boundary_fill, ten, Marked::Read { quote: none_folded }),
                MarkoutRead::new(&later_fill, ten, Marked::Read { quote: stream_lost }),
                MarkoutRead::new(
                    &unclocked_fill,
                    ten,
                    Marked::Ended {
                        ended_at: at("20:00:00"),
                        ending: SessionEnding::ToTheClose,
                    },
                ),
            ]
        );
        assert_eq!(queue.next_due(), None);
        assert_eq!(queue.take_marked(), Vec::new());
    }
}
