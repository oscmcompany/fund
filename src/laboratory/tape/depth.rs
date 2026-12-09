//! Each venue's sampled books of a session read from the scratch depth table as depth events, and merged into a tape
//! after the quotes and prints of their instant, so a tape without them folds as it did.

use std::collections::{BTreeSet, VecDeque};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_array::{
    Array, ListArray, RecordBatch, StringArray, TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::DataType;
use bytes::Bytes;
use chrono::{DateTime, Utc};

use super::{RowRefusal, SessionTape, TapeRefusal, batches, instant, parquet, spelled, typed};
use crate::common::fold::event::DepthUpdate;
use crate::common::fold::read::FeatureSet;
use crate::common::fold::{FoldEvent, Members};
use crate::common::market::order_book::{DepthState, Level, OrderCount, OrderFlow, Sided};
use crate::common::market::{Price, Shares, Symbol};
use crate::common::storage::{Dataset, DepthKey, ObjectKey};
use crate::common::time::calendar::TradingSession;
use crate::laboratory::depth::Refusals;
use crate::laboratory::depth::write::flow_column_names;
use crate::storage::Bucket;

/// The level columns, prices then shares for the bids and then the asks.
const LEVELS: [(&str, &str); 2] = [
    ("bid_price_ticks", "bid_share_units"),
    ("ask_price_ticks", "ask_share_units"),
];

/// A session's depth events of the members, every venue's, in `known_at` order and then by name and venue.
#[derive(Debug, Clone, PartialEq)]
pub struct DepthTape {
    pending: VecDeque<DepthUpdate>,
    refused: Refusals<RowRefusal>,
}

impl DepthTape {
    /// The books not yet merged, each a depth event in order, which a walk folds before it closes.
    pub fn rest(&mut self) -> Vec<FoldEvent> {
        self.pending.drain(..).map(FoldEvent::Depth).collect()
    }

    /// Each of `venues`' sampled books of `session` in scratch.
    pub async fn read(
        scratch: &Bucket,
        venues: &BTreeSet<Dataset>,
        session: &TradingSession,
        members: &Members,
    ) -> Result<Self, TapeRefusal> {
        let mut files = Vec::with_capacity(venues.len());
        for venue in venues {
            let key = DepthKey::new(venue.clone(), session.date());
            let file = scratch
                .get(&key)
                .await?
                .ok_or_else(|| TapeRefusal::Absent { path: key.path() })?;
            files.push((venue.clone(), Bytes::from(file)));
        }
        Self::of(files, session, members)
    }

    /// The members' states known before `session`'s close in each venue's depth table, the open's included.
    pub fn of(
        files: impl IntoIterator<Item = (Dataset, Bytes)>,
        session: &TradingSession,
        members: &Members,
    ) -> Result<Self, TapeRefusal> {
        let names = spelled(members);
        let (_, close) = session.hours();
        let mut columns = vec!["ticker", "known_at", "venue_time"];
        columns.extend(
            LEVELS
                .iter()
                .flat_map(|(prices, shares)| [*prices, *shares]),
        );
        columns.extend(flow_column_names());
        let (mut updates, mut refused) = (Vec::new(), Refusals::default());
        for (venue, file) in files {
            for batch in batches(file, &names, columns.iter().copied())? {
                let batch = batch.map_err(parquet)?;
                for state in states(&batch, &names, close)? {
                    match state {
                        Ok((symbol, state)) => {
                            updates.push(DepthUpdate::new(symbol, venue.clone(), state));
                        }
                        Err(refusal) => refused.note(refusal),
                    }
                }
            }
        }
        updates.sort_by(|left, right| {
            (left.known_at(), left.symbol(), left.venue()).cmp(&(
                right.known_at(),
                right.symbol(),
                right.venue(),
            ))
        });
        Ok(Self {
            pending: updates.into(),
            refused,
        })
    }

    pub fn refused(&self) -> &Refusals<RowRefusal> {
        &self.refused
    }

    /// `events`, a run of a tape holding whole instants, with every depth event known up to its last instant placed
    /// after the quotes and prints of its instant and before a clock at it, which releases the reads the book is in;
    /// the run closing the tape takes every one left.
    pub fn merge(&mut self, events: Vec<FoldEvent>) -> Vec<FoldEvent> {
        let Some(last) = events.last().map(instant) else {
            return events;
        };
        let mut merged = Vec::with_capacity(events.len());
        for event in events {
            let at = instant(&event);
            let precedes = |known_at: DateTime<Utc>| match event {
                FoldEvent::Clock(_) => known_at <= at,
                FoldEvent::Quote(_)
                | FoldEvent::Print(_)
                | FoldEvent::Depth(_)
                | FoldEvent::Halt(_) => known_at < at,
            };
            while let Some(update) = self
                .pending
                .pop_front_if(|update| precedes(update.known_at()))
            {
                merged.push(FoldEvent::Depth(update));
            }
            merged.push(event);
        }
        while let Some(update) = self
            .pending
            .pop_front_if(|update| update.known_at() <= last)
        {
            merged.push(FoldEvent::Depth(update));
        }
        merged
    }
}

impl SessionTape {
    /// This tape with `depth`'s events merged in and read with depth, even where `depth` holds no book of the
    /// members; its refused rows are noted after this tape's.
    pub fn with_depth(self, mut depth: DepthTape) -> Self {
        let events = depth.merge(self.events);
        Self {
            events,
            refused: self.refused.then(depth.refused),
            repaired: self.repaired,
            features: FeatureSet::WithDepth,
            refused_by: self.refused_by,
            withdrawn: self.withdrawn,
        }
    }
}

/// A list column of `batch` holding `item`s, refused by name when absent or of another type.
fn list<'a>(
    batch: &'a RecordBatch,
    name: &str,
    item: DataType,
) -> Result<&'a ListArray, TapeRefusal> {
    let list = typed::<ListArray>(batch, name, "a list")?;
    match list.value_type() == item {
        true => Ok(list),
        false => Err(TapeRefusal::Column {
            name: name.into(),
            expected: "a list of integers",
            found: list.data_type().to_string(),
        }),
    }
}

/// Why one side's levels of a row are not a book's.
enum LevelsRefusal {
    /// A price that is not positive.
    Price(i64),
    /// Price and share lists of different lengths, which pair no level past the shorter.
    Lengths { prices: usize, shares: usize },
}

/// One side's levels of a row, or why they are refused.
fn levels(prices: &ListArray, shares: &ListArray, row: usize) -> Result<Vec<Level>, LevelsRefusal> {
    let (prices, shares) = (prices.value(row), shares.value(row));
    let (prices, shares) = (
        prices.as_primitive::<Int64Type>().values(),
        shares.as_primitive::<UInt64Type>().values(),
    );
    if prices.len() != shares.len() {
        return Err(LevelsRefusal::Lengths {
            prices: prices.len(),
            shares: shares.len(),
        });
    }
    prices
        .iter()
        .zip(shares)
        .map(|(ticks, units)| {
            Price::from_ticks(*ticks)
                .map(|price| Level::new(price, Shares::from_units(*units)))
                .map_err(|_| LevelsRefusal::Price(*ticks))
        })
        .collect()
}

/// A member's row read as its name and state, or refused.
type StateRow = Result<(Symbol, DepthState), RowRefusal>;

/// Each member's state of `batch` known before `close`, or the refusal of the row.
fn states(
    batch: &RecordBatch,
    names: &BTreeSet<Symbol>,
    close: DateTime<Utc>,
) -> Result<Vec<StateRow>, TapeRefusal> {
    let tickers = typed::<StringArray>(batch, "ticker", "a string")?;
    let known = typed::<TimestampNanosecondArray>(batch, "known_at", "a timestamp")?;
    let venue = typed::<TimestampNanosecondArray>(batch, "venue_time", "a timestamp")?;
    let lists = LEVELS
        .iter()
        .map(|(prices, shares)| {
            Ok((
                list(batch, prices, DataType::Int64)?,
                list(batch, shares, DataType::UInt64)?,
            ))
        })
        .collect::<Result<Vec<_>, TapeRefusal>>()?;
    let flows = flow_column_names()
        .iter()
        .map(|name| typed::<UInt64Array>(batch, name, "an unsigned integer"))
        .collect::<Result<Vec<_>, TapeRefusal>>()?;
    let mut states = Vec::new();
    for row in 0..batch.num_rows() {
        let Some(symbol) = names.get(tickers.value(row)) else {
            continue;
        };
        let known_at = DateTime::from_timestamp_nanos(known.value(row));
        if known_at >= close {
            continue;
        }
        let [(bid_prices, bid_shares), (ask_prices, ask_shares)] = [lists[0], lists[1]];
        let bids = levels(bid_prices, bid_shares, row);
        let asks = levels(ask_prices, ask_shares, row);
        let (bids, asks) = match (bids, asks) {
            (Ok(bids), Ok(asks)) => (bids, asks),
            (Err(refusal), _) | (_, Err(refusal)) => {
                let symbol = symbol.clone();
                states.push(Err(match refusal {
                    LevelsRefusal::Price(ticks) => RowRefusal::DepthPrice {
                        symbol,
                        known_at,
                        ticks,
                    },
                    LevelsRefusal::Lengths { prices, shares } => RowRefusal::DepthLevels {
                        symbol,
                        known_at,
                        prices,
                        shares,
                    },
                }));
                continue;
            }
        };
        let value = |index: usize| flows[index].value(row);
        let shares = |index: usize| Shares::from_units(value(index));
        let orders = |index: usize| OrderCount::new(value(index));
        let flow = OrderFlow::new(
            Sided::new(shares(0), shares(1)),
            Sided::new(shares(2), shares(3)),
            Sided::new(shares(4), shares(5)),
            Sided::new(orders(6), orders(7)),
            Sided::new(orders(8), orders(9)),
        );
        let venue_time = DateTime::from_timestamp_nanos(venue.value(row));
        states.push(
            DepthState::new(venue_time, known_at, bids, asks, flow)
                .map(|state| (symbol.clone(), state))
                .map_err(|refusal| RowRefusal::DepthState {
                    symbol: symbol.clone(),
                    known_at,
                    refusal,
                }),
        );
    }
    Ok(states)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::super::tests::{instant as after_open, members, session};
    use super::*;
    use crate::common::fold::event::{QuoteSides, QuoteUpdate};
    use crate::laboratory::depth::write::DepthWriter;

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn venue(raw: &str) -> Dataset {
        Dataset::new(raw).unwrap()
    }

    /// A book at `milliseconds` after the open, a bid at ten dollars and an ask a cent above, every count distinct.
    fn state(milliseconds: i64, seed: u64) -> DepthState {
        let at = after_open(milliseconds);
        let level = |cents: i64, shares: u64| {
            Level::new(
                Price::from_ticks(cents * 10_000).unwrap(),
                Shares::from_units(shares),
            )
        };
        let shares = |offset: u64| Shares::from_units(seed * 100 + offset);
        let orders = |offset: u64| OrderCount::new(seed * 100 + offset);
        let flow = OrderFlow::new(
            Sided::new(shares(1), shares(2)),
            Sided::new(shares(3), shares(4)),
            Sided::new(shares(5), shares(6)),
            Sided::new(orders(7), orders(8)),
            Sided::new(orders(9), orders(10)),
        );
        DepthState::new(
            at - chrono::TimeDelta::milliseconds(1),
            at,
            vec![level(1000, seed + 1), level(999, seed + 2)],
            vec![level(1001, seed + 3)],
            flow,
        )
        .unwrap()
    }

    fn written(states: &[(&str, DepthState)]) -> Bytes {
        let mut writer = DepthWriter::new().unwrap();
        for (raw, state) in states {
            writer.push(symbol(raw), state.clone()).unwrap();
        }
        Bytes::from(writer.finish().unwrap().0)
    }

    fn quote(raw: &str, milliseconds: i64) -> FoldEvent {
        let at = after_open(milliseconds);
        let sides = QuoteSides::of(
            Some(Price::from_ticks(10_000_000).unwrap()),
            Some(Price::from_ticks(10_010_000).unwrap()),
            Shares::from_units(1),
            Shares::from_units(1),
        );
        FoldEvent::Quote(QuoteUpdate::new(symbol(raw), at, at, sides).unwrap())
    }

    /// Each event as its kind and instant in milliseconds after the open.
    fn shape(events: &[FoldEvent]) -> Vec<(&'static str, i64)> {
        events
            .iter()
            .map(|event| {
                let kind = match event {
                    FoldEvent::Quote(_) => "quote",
                    FoldEvent::Print(_) => "print",
                    FoldEvent::Depth(_) => "depth",
                    FoldEvent::Halt(_) => "halt",
                    FoldEvent::Clock(_) => "clock",
                };
                (kind, (instant(event) - after_open(0)).num_milliseconds())
            })
            .collect()
    }

    /// The seam with the depth table's writer: every count and level written is read back as it was.
    #[test]
    fn test_a_written_depth_table_reads_back_as_the_members_states_before_the_close() {
        let (open, close) = session().hours();
        let at_close = (close - open).num_milliseconds();
        let file = written(&[
            ("AAA", state(10_000, 1)),
            ("ZZZ", state(5_000, 2)),
            ("BBB", state(5_000, 3)),
            ("AAA", state(-60_000, 4)),
            ("AAA", state(at_close, 5)),
        ]);
        let nasdaq = venue("XNAS.ITCH");
        let tape = DepthTape::of([(nasdaq.clone(), file)], &session(), &members()).unwrap();
        let expected: VecDeque<DepthUpdate> =
            [("AAA", -60_000, 4), ("BBB", 5_000, 3), ("AAA", 10_000, 1)]
                .into_iter()
                .map(|(raw, milliseconds, seed)| {
                    DepthUpdate::new(symbol(raw), nasdaq.clone(), state(milliseconds, seed))
                })
                .collect();
        assert_eq!(tape.pending, expected);
        assert_eq!(tape.refused().count(), 0);
    }

    #[test]
    fn test_venues_interleave_by_instant_then_name_then_venue() {
        let tape = DepthTape::of(
            [
                (
                    venue("XNAS.ITCH"),
                    written(&[("BBB", state(0, 1)), ("AAA", state(5, 2))]),
                ),
                (
                    venue("XBOS.ITCH"),
                    written(&[("AAA", state(0, 3)), ("BBB", state(0, 4))]),
                ),
            ],
            &session(),
            &members(),
        )
        .unwrap();
        let order: Vec<(&str, &str, i64)> = tape
            .pending
            .iter()
            .map(|update| {
                (
                    update.symbol().as_str(),
                    update.venue().as_str(),
                    (update.known_at() - after_open(0)).num_milliseconds(),
                )
            })
            .collect();
        assert_eq!(
            order,
            [
                ("AAA", "XBOS.ITCH", 0),
                ("BBB", "XBOS.ITCH", 0),
                ("BBB", "XNAS.ITCH", 0),
                ("AAA", "XNAS.ITCH", 5),
            ]
        );
    }

    #[test]
    fn test_a_book_follows_every_event_of_its_instant_and_the_closing_run_takes_the_rest() {
        let file = written(&[
            ("AAA", state(-1_000, 1)),
            ("AAA", state(10, 2)),
            ("AAA", state(20, 3)),
            ("AAA", state(35, 4)),
        ]);
        let mut tape = DepthTape::of([(venue("XNAS.ITCH"), file)], &session(), &members()).unwrap();
        let first = tape.merge(vec![quote("AAA", 10), quote("BBB", 10), quote("AAA", 15)]);
        assert_eq!(
            shape(&first),
            [
                ("depth", -1_000),
                ("quote", 10),
                ("quote", 10),
                ("depth", 10),
                ("quote", 15)
            ]
        );
        let (_, close) = session().hours();
        let second = tape.merge(vec![quote("AAA", 30), FoldEvent::Clock(close)]);
        assert_eq!(
            shape(&second),
            [
                ("depth", 20),
                ("quote", 30),
                ("depth", 35),
                ("clock", (close - after_open(0)).num_milliseconds())
            ]
        );
        assert!(tape.pending.is_empty());
        let tape = SessionTape::from_events(vec![FoldEvent::Clock(close)])
            .unwrap()
            .with_depth(DepthTape::of([], &session(), &members()).unwrap());
        assert_eq!(tape.events(), [FoldEvent::Clock(close)]);
    }

    /// A clock releases the reads at its instant, which the as-of join reads a book of that instant into.
    #[test]
    fn test_a_book_precedes_a_clock_of_its_instant() {
        let file = written(&[("AAA", state(20, 1))]);
        let mut tape = DepthTape::of([(venue("XNAS.ITCH"), file)], &session(), &members()).unwrap();
        let merged = tape.merge(vec![
            quote("AAA", 20),
            FoldEvent::Clock(after_open(20)),
            quote("AAA", 25),
        ]);
        assert_eq!(
            shape(&merged),
            [("quote", 20), ("depth", 20), ("clock", 20), ("quote", 25)]
        );
    }

    #[test]
    fn test_levels_of_unequal_lists_are_refused_rather_than_cut_to_the_shorter() {
        let prices = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![
            Some(10_000_000),
            Some(9_990_000),
        ])]);
        let shares = ListArray::from_iter_primitive::<UInt64Type, _, _>([Some(vec![Some(5)])]);
        match levels(&prices, &shares, 0) {
            Err(LevelsRefusal::Lengths { prices, shares }) => assert_eq!((prices, shares), (2, 1)),
            Err(LevelsRefusal::Price(ticks)) => panic!("refused the price {ticks}"),
            Ok(levels) => panic!("read {levels:?}"),
        }
    }

    proptest! {
        /// A tape merged a run at a time, cut between any two instants, holds what it holds merged whole, in order.
        #[test]
        fn property_merging_in_runs_is_merging_whole(
            quotes in prop::collection::vec(0..50i64, 1..30),
            books in prop::collection::vec(-20..60i64, 0..30),
            cut in 0..60i64,
        ) {
            let mut quotes = quotes;
            quotes.sort_unstable();
            let (_, close) = session().hours();
            let events: Vec<FoldEvent> = quotes
                .iter()
                .map(|milliseconds| quote("AAA", *milliseconds))
                .chain([FoldEvent::Clock(close)])
                .collect();
            let states: Vec<(&str, DepthState)> =
                books.iter().map(|milliseconds| ("BBB", state(*milliseconds, 1))).collect();
            let depth = || DepthTape::of([(venue("XNAS.ITCH"), written(&states))], &session(), &members()).unwrap();
            let whole = depth().merge(events.clone());
            let (head, tail): (Vec<FoldEvent>, Vec<FoldEvent>) =
                events.into_iter().partition(|event| instant(event) < after_open(cut));
            let mut runs = depth();
            let mut merged = runs.merge(head);
            merged.extend(runs.merge(tail));
            prop_assert_eq!(&merged, &whole);
            prop_assert_eq!(whole.len(), quotes.len() + books.len() + 1);
            prop_assert!(whole.windows(2).all(|pair| instant(&pair[0]) <= instant(&pair[1])));
        }
    }
}
