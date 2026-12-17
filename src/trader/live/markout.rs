//! Fills waiting on the live fold's clock for their markout instant, and the markouts read, missed or ended from them.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::market::Symbol;
use crate::common::order::{
    ClientOrderId, DecisionQuote, Executed, FillId, Marked, MarkoutHorizon, MarkoutRead,
    OrderFilled,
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

    /// Records an already-read or missed markout so it drains in order with the queue's own.
    pub(super) fn record(&mut self, markout: MarkoutRead) {
        self.marked.push(markout);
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

/// The touch of an order's name from `from` until the next touch's `from`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Touch {
    from: DateTime<Utc>,
    quote: DecisionQuote,
}

/// An executed order's touches over every instant one of its fills can be marked out at: from `opens`, the horizon
/// after the earliest instant it could fill, through `closes()`, the horizon after the broker reported it closed, so
/// each fill read later is marked out at its own instant on the fold's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedFillRead {
    executed: Executed,
    horizon: MarkoutHorizon,
    opens: DateTime<Utc>,
    /// Where the fold already stood when the order was queued, if past `opens`; an instant before it is missed.
    missed_before: Option<DateTime<Utc>>,
    touches: Vec<Touch>,
    captured_through: Option<DateTime<Utc>>,
}

impl CapturedFillRead {
    pub fn executed(&self) -> &Executed {
        &self.executed
    }

    pub fn horizon(&self) -> MarkoutHorizon {
        self.horizon
    }

    /// The last instant whose touch is captured: the horizon after the broker reported the order closed, or `opens` when
    /// that is later.
    fn closes(&self) -> DateTime<Utc> {
        self.horizon
            .after(self.executed.closed_at())
            .max(self.opens)
    }

    /// The first instant whose touch is captured: `opens`, or where the fold stood if it had passed it.
    fn starts(&self) -> DateTime<Utc> {
        self.missed_before
            .map_or(self.opens, |missed| missed.max(self.opens))
    }

    /// Captures `quote`, the touch the fold holds through `through`, which no event since the last capture changed; a
    /// `through` already captured, as before a second event at one instant or a late one, captures nothing.
    fn capture(&mut self, through: DateTime<Utc>, quote: DecisionQuote) {
        let from = self.next_from();
        if through < from {
            return;
        }
        match self.touches.last() {
            Some(last) if last.quote == quote => {}
            Some(_) | None => self.touches.push(Touch { from, quote }),
        }
        self.captured_through = Some(through);
    }

    /// The instant the next touch would be captured from, which `quote_at` reads the stream's losses before.
    fn next_from(&self) -> DateTime<Utc> {
        match self.captured_through {
            Some(captured) => captured + TimeDelta::nanoseconds(1),
            None => self.starts(),
        }
    }

    fn complete(&self) -> bool {
        self.captured_through
            .is_some_and(|captured| captured >= self.closes())
            || self
                .missed_before
                .is_some_and(|missed| missed > self.closes())
    }

    /// A fill at `filled_at`'s horizon cut to `close` and its markout from what was captured, `None` past it.
    pub fn marked(
        &self,
        filled_at: DateTime<Utc>,
        close: DateTime<Utc>,
    ) -> (MarkoutHorizon, Option<Marked>) {
        let horizon = self.horizon.within(filled_at, close);
        (horizon, self.marked_at(horizon.after(filled_at)))
    }

    /// The markout at `instant`: missed when the fold had passed it before the order was queued, the touch captured
    /// there, or `None` past what was captured, for the fold to read on its own clock.
    pub fn marked_at(&self, instant: DateTime<Utc>) -> Option<Marked> {
        match self.missed_before {
            Some(folded_through) if instant < folded_through => {
                return Some(Marked::Missed { folded_through });
            }
            Some(_) | None => {}
        }
        match self.captured_through {
            Some(captured) if instant <= captured => {}
            Some(_) | None => return None,
        }
        // An instant before `opens` is the broker's clock behind the fold's, read at the first touch.
        self.touches
            .iter()
            .rev()
            .find(|touch| touch.from <= instant)
            .or(self.touches.first())
            .map(|touch| Marked::Read { quote: touch.quote })
    }
}

/// The instant a fill read anchored at `anchor` starts capturing: `horizon` after it, and by the second before `close`,
/// where a fill's own mark cut by the close lands.
pub(in crate::trader) fn capture_opens(
    horizon: MarkoutHorizon,
    anchor: DateTime<Utc>,
    close: DateTime<Utc>,
) -> DateTime<Utc> {
    horizon.after(anchor).min(close - TimeDelta::seconds(1))
}

/// Executed orders whose markout span the fold is still crossing, and those it has crossed, ready for one broker fill
/// read.
#[derive(Debug, Clone, Default)]
pub(super) struct FillReadQueue {
    pending: BTreeMap<(DateTime<Utc>, ClientOrderId), CapturedFillRead>,
    ready: Vec<CapturedFillRead>,
}

impl FillReadQueue {
    /// Queues `executed` to capture its touches from `opens` through the horizon after its close; when `folded_through`
    /// has already passed `opens`, the instants before it are missed, and past the span the order is ready at once.
    pub(super) fn push(
        &mut self,
        executed: Executed,
        horizon: MarkoutHorizon,
        opens: DateTime<Utc>,
        folded_through: Option<DateTime<Utc>>,
    ) {
        let read = CapturedFillRead {
            executed,
            horizon,
            opens,
            missed_before: folded_through.filter(|folded_through| opens < *folded_through),
            touches: Vec::new(),
            captured_through: None,
        };
        match read.complete() {
            true => self.ready.push(read),
            false => {
                self.pending.insert((opens, read.executed.id()), read);
            }
        }
    }

    /// Captures through `quote_at` the touch at `through` of every pending order whose span has opened, then readies
    /// each whose span `through` has crossed, in the order they opened.
    pub(super) fn capture_due(
        &mut self,
        through: DateTime<Utc>,
        mut quote_at: impl FnMut(DateTime<Utc>, &Symbol) -> DecisionQuote,
    ) {
        for read in self.pending.values_mut() {
            if read.starts() <= through {
                let quote = quote_at(read.next_from(), read.executed.symbol());
                read.capture(through, quote);
            }
        }
        let crossed: Vec<_> = self
            .pending
            .iter()
            .filter(|(_, read)| read.complete())
            .map(|(key, _)| *key)
            .collect();
        for key in crossed {
            if let Some(read) = self.pending.remove(&key) {
                self.ready.push(read);
            }
        }
    }

    /// The earliest instant a pending order captures its next touch from, if any.
    pub(super) fn capturing_from(&self) -> Option<DateTime<Utc>> {
        self.pending.values().map(CapturedFillRead::next_from).min()
    }

    /// The earliest instant a pending order's span closes, if any.
    pub(super) fn next_due(&self) -> Option<DateTime<Utc>> {
        self.pending.values().map(CapturedFillRead::closes).min()
    }

    /// Orders whose span the fold has crossed, still held until a broker read takes them.
    pub(super) fn ready(&self) -> &[CapturedFillRead] {
        &self.ready
    }

    /// Orders whose span the fold has crossed since the last call.
    pub(super) fn take_ready(&mut self) -> Vec<CapturedFillRead> {
        std::mem::take(&mut self.ready)
    }

    /// Every order whose span the fold had not crossed, with the touches it did capture, for the close read.
    pub(super) fn take_pending(&mut self) -> Vec<CapturedFillRead> {
        std::mem::take(&mut self.pending).into_values().collect()
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::common::journal::RunId;
    use crate::common::market::{Price, Shares};
    use crate::common::order::{BrokerOrderId, ClientOrderId, QuoteAbsence};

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

    fn executed(sent_at: &str, closed_at: &str) -> Executed {
        Executed::new(
            ClientOrderId::new(RunId::new(Uuid::from_u128(1)), 0),
            BrokerOrderId::new("broker-1".to_string()),
            symbol("AAA"),
            at(sent_at),
            at(closed_at),
            Shares::whole(2).unwrap(),
        )
    }

    /// One tick crossing two fills' markout instants marks each out at the touch at its own instant, instants the
    /// fold had passed when the order was queued are missed, and an instant past the span is left to the fold.
    #[test]
    fn test_fill_read_span_marks_each_fill_at_its_own_instant() {
        let first = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        let second = DecisionQuote::Unquoted {
            cause: QuoteAbsence::StreamLost {
                since: at("14:01:00.3"),
            },
        };
        let opens = at("14:01:00");
        let mut queue = FillReadQueue::default();
        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            opens,
            Some(at("14:00:30")),
        );
        assert_eq!(queue.next_due(), Some(at("14:01:00.5")));
        queue.capture_due(at("14:00:59"), |_, _| panic!("no span is open"));
        let mut asked = Vec::new();
        queue.capture_due(at("14:01:00.299999999"), |from, _| {
            asked.push(from);
            first
        });
        assert!(queue.ready().is_empty());
        queue.capture_due(at("14:01:01"), |from, _| {
            asked.push(from);
            second
        });
        assert_eq!(asked, [at("14:01:00"), at("14:01:00.3")]);
        let ready = queue.take_ready();
        assert_eq!(ready.len(), 1);
        let read = &ready[0];
        assert_eq!(
            read.marked_at(at("14:01:00.1")),
            Some(Marked::Read { quote: first })
        );
        assert_eq!(
            read.marked_at(at("14:01:00.299999999")),
            Some(Marked::Read { quote: first })
        );
        assert_eq!(
            read.marked_at(at("14:01:00.3")),
            Some(Marked::Read { quote: second })
        );
        assert_eq!(
            read.marked_at(at("14:01:00.5")),
            Some(Marked::Read { quote: second })
        );
        assert_eq!(read.marked_at(at("14:01:02")), None);

        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            opens,
            Some(at("14:01:00.2")),
        );
        queue.capture_due(at("14:01:01"), |_, _| second);
        let ready = queue.take_ready();
        assert_eq!(
            ready[0].marked_at(at("14:01:00.1")),
            Some(Marked::Missed {
                folded_through: at("14:01:00.2")
            })
        );
        assert_eq!(
            ready[0].marked_at(at("14:01:00.4")),
            Some(Marked::Read { quote: second })
        );

        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            opens,
            Some(at("14:01:01")),
        );
        let ready = queue.take_ready();
        assert_eq!(ready.len(), 1);
        assert_eq!(
            ready[0].marked_at(at("14:01:00.4")),
            Some(Marked::Missed {
                folded_through: at("14:01:01")
            })
        );
        assert_eq!(queue.take_pending(), []);
    }

    /// Every span comparison holds at equality: an order queued where the fold stands at `opens` misses nothing, a
    /// capture at its first instant takes the touch, one at the horizon after the close readies it, and the instants
    /// at the close and where the fold stood read; an instant before `opens`, the broker's clock behind the fold's,
    /// reads the first touch, and an order queued with the fold at its close waits rather than readies.
    #[test]
    fn test_fill_read_span_boundaries_hold_at_equality() {
        let first = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        let second = DecisionQuote::Unquoted {
            cause: QuoteAbsence::StreamLost {
                since: at("14:01:00.3"),
            },
        };
        let mut queue = FillReadQueue::default();
        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            at("14:01:00"),
            Some(at("14:01:00")),
        );
        let mut asked = Vec::new();
        queue.capture_due(at("14:01:00"), |from, _| {
            asked.push(from);
            first
        });
        assert_eq!(asked, [at("14:01:00")]);
        assert!(queue.ready().is_empty());
        queue.capture_due(at("14:01:00.5"), |_, _| second);
        let ready = queue.take_ready();
        assert_eq!(ready.len(), 1);
        assert_eq!(
            ready[0].marked_at(at("14:01:00.5")),
            Some(Marked::Read { quote: second })
        );
        assert_eq!(
            ready[0].marked_at(at("14:00:59")),
            Some(Marked::Read { quote: first })
        );

        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            at("14:01:00"),
            Some(at("14:01:00.2")),
        );
        queue.capture_due(at("14:01:00.5"), |_, _| second);
        let ready = queue.take_ready();
        assert_eq!(ready.len(), 1);
        assert_eq!(
            ready[0].marked_at(at("14:01:00.2")),
            Some(Marked::Read { quote: second })
        );

        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            at("14:01:00"),
            Some(at("14:01:00.5")),
        );
        assert!(queue.ready().is_empty());
        assert_eq!(queue.next_due(), Some(at("14:01:00.5")));
    }

    /// An order anchored at 20:59:00.900 under a 60-second horizon cut to 59 by a 21:00:00 close opens its capture at
    /// 20:59:59, not 20:59:59.900, so its fill at 20:59:01.100, whose own cut mark is 20:59:59.100, reads the touch
    /// standing then rather than the one that replaced it at 20:59:59.500.
    #[test]
    fn test_a_fill_cut_by_the_close_reads_the_touch_before_a_later_quote() {
        let close = at("21:00:00");
        let anchor = at("20:59:00.900");
        let cut = horizon(60).within(anchor, close);
        let opens = capture_opens(cut, anchor, close);
        assert_eq!(opens, at("20:59:59"));
        let earlier = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        let later = DecisionQuote::Unquoted {
            cause: QuoteAbsence::StreamLost {
                since: at("20:59:59.500"),
            },
        };
        let mut queue = FillReadQueue::default();
        queue.push(executed("20:59:00", "20:59:00.900"), cut, opens, None);
        queue.capture_due(at("20:59:59.499"), |_, _| earlier);
        queue.capture_due(close, |_, _| later);
        let ready = queue.take_ready();
        assert_eq!(ready.len(), 1);
        assert_eq!(
            ready[0].marked(at("20:59:01.100"), close),
            (horizon(58), Some(Marked::Read { quote: earlier }))
        );
    }

    /// A capture behind what was already captured, as before a late event, takes nothing, so a later touch never
    /// reaches back over instants an earlier one held.
    #[test]
    fn test_a_capture_behind_the_span_takes_nothing() {
        let touch = |cause| DecisionQuote::Unquoted { cause };
        let held = touch(QuoteAbsence::NoneFolded);
        let late = touch(QuoteAbsence::StreamLost {
            since: at("14:00:00"),
        });
        let after = touch(QuoteAbsence::StreamLost {
            since: at("14:00:01"),
        });
        let mut queue = FillReadQueue::default();
        queue.push(
            executed("14:00:00", "14:00:00.5"),
            horizon(60),
            at("14:01:00"),
            None,
        );
        queue.capture_due(at("14:01:00.4"), |_, _| held);
        queue.capture_due(at("14:01:00.2"), |_, _| late);
        queue.capture_due(at("14:01:00.6"), |_, _| after);
        let ready = queue.take_ready();
        assert_eq!(
            ready[0].marked_at(at("14:01:00.3")),
            Some(Marked::Read { quote: held })
        );
        assert_eq!(
            ready[0].marked_at(at("14:01:00.45")),
            Some(Marked::Read { quote: after })
        );
    }
}
