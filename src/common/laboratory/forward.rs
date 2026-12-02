//! A read's forward labels, resolved from the events after it as the event table's SQL reads them save that a locked
//! quote stands, as the fold holds: each horizon's exit quote and returns, and each side's order resting at the touch.
//! Replay only, and kept apart from every `Read`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};
use strum::IntoEnumIterator;

use crate::common::book::Side;
use crate::common::cost::FillBound;
use crate::common::fold::FoldEvent;
use crate::common::fold::event::{EventNumber, QuoteSides};
use crate::common::fold::read::{Feature, FeatureValue, Read};
use crate::common::fold::timing::last_read;
use crate::common::laboratory::entry::{
    EventRow, ExitQuote, ExitUnread, RestingLabels, TouchAfterArrival, UnknownCause,
};
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{Price, Symbol};
use crate::common::order::DecisionQuote;
use crate::common::time::calendar::TradingSession;

/// The delays after arrival at which the forward targets are read, each named by its whole minutes or else by
/// `seconds_` and its seconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardHorizons(BTreeSet<NonZeroU32>);

impl ForwardHorizons {
    pub fn from_seconds(seconds: BTreeSet<NonZeroU32>) -> Self {
        Self(seconds)
    }

    /// Every horizon labeled: each delay after arrival, shortest first, then the close.
    pub fn horizons(&self) -> impl Iterator<Item = Horizon> + '_ {
        self.0
            .iter()
            .copied()
            .map(Horizon::After)
            .chain([Horizon::Close])
    }
}

/// A horizon the forward columns are read at: a delay after arrival, or the session's last read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Horizon {
    After(NonZeroU32),
    Close,
}

impl Horizon {
    /// The suffix of the horizon's forward columns: its whole minutes, else `seconds_` and its seconds, or `close`.
    pub fn suffix(self) -> String {
        match self {
            Self::After(seconds) => match seconds.get() % 60 {
                0 => (seconds.get() / 60).to_string(),
                _ => format!("seconds_{seconds}"),
            },
            Self::Close => "close".to_string(),
        }
    }
}

/// One, five, fifteen, thirty and sixty minutes.
impl Default for ForwardHorizons {
    fn default() -> Self {
        Self(
            [60, 300, 900, 1800, 3600]
                .into_iter()
                .filter_map(NonZeroU32::new)
                .collect(),
        )
    }
}

/// How long each side's order rests at the touch in force at arrival; a row whose window passes the last read has no
/// resting labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestingWindow(NonZeroU32);

impl RestingWindow {
    pub fn from_seconds(seconds: NonZeroU32) -> Self {
        Self(seconds)
    }

    pub fn seconds(self) -> u32 {
        self.0.get()
    }

    fn duration(self) -> TimeDelta {
        TimeDelta::seconds(i64::from(self.seconds()))
    }
}

/// Sixty seconds.
impl Default for RestingWindow {
    fn default() -> Self {
        Self(NonZeroU32::new(60).expect("sixty is not zero"))
    }
}

/// The index held no valid quote at the read, so no return is measured against it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexUnquoted;

/// `to`'s mid against `from`'s, in basis points.
fn basis_points(from: &StandingQuote, to: &StandingQuote) -> f64 {
    let doubled = |quote: &StandingQuote| (quote.bid().ticks() + quote.ask().ticks()) as f64;
    10_000.0 * (doubled(to) / doubled(from) - 1.0)
}

/// A read's label at one horizon: the quote in force there and the moves to it, in basis points.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HorizonLabel {
    exit: ExitQuote,
    raw: f64,
    spread: f64,
    index: Result<f64, IndexUnquoted>,
}

impl HorizonLabel {
    fn new(
        touch: &StandingQuote,
        exit: &StandingQuote,
        index: Option<(&StandingQuote, &StandingQuote)>,
    ) -> Self {
        let (bid, ask) = (exit.bid().ticks(), exit.ask().ticks());
        Self {
            exit: ExitQuote::new(exit.bid(), exit.ask()).expect("a standing quote is uncrossed"),
            raw: basis_points(touch, exit),
            spread: 20_000.0 * (ask - bid) as f64 / (ask + bid) as f64,
            index: index
                .map(|(at_read, at_exit)| basis_points(at_read, at_exit))
                .ok_or(IndexUnquoted),
        }
    }

    pub fn exit(&self) -> ExitQuote {
        self.exit
    }

    /// The mid's return from the read to the horizon (`raw_`).
    pub fn raw(&self) -> f64 {
        self.raw
    }

    /// The exit's spread over its mid (`forward_spread_`).
    pub fn spread(&self) -> f64 {
        self.spread
    }

    /// The index mid's return over the same span (`forward_spy_`).
    pub fn index(&self) -> Result<f64, IndexUnquoted> {
        self.index
    }

    /// The return net of the index's (`net_`).
    pub fn net(&self) -> Result<f64, IndexUnquoted> {
        self.index.map(|index| self.raw - index)
    }
}

/// Every label of one read, keyed as the read is.
#[derive(Debug, Clone, PartialEq)]
pub struct Forward {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    horizons: BTreeMap<Horizon, Result<HorizonLabel, ExitUnread>>,
    resting: Result<RestingLabels, UnknownCause>,
}

impl Forward {
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn quote(&self) -> EventNumber {
        self.quote
    }

    pub fn at(&self) -> DateTime<Utc> {
        self.at
    }

    pub fn horizons(&self) -> &BTreeMap<Horizon, Result<HorizonLabel, ExitUnread>> {
        &self.horizons
    }

    pub fn resting(&self) -> Result<RestingLabels, UnknownCause> {
        self.resting
    }
}

/// An instant a pending label is resolved at: a horizon, or the end of its resting window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Probe {
    Horizon(Horizon),
    WindowEnd,
}

/// A read waiting for its probes, holding the last valid quotes it was read against.
#[derive(Debug, Clone, PartialEq)]
struct PendingLabel {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
    touch: StandingQuote,
    index: Option<StandingQuote>,
    horizons: BTreeMap<Horizon, Result<HorizonLabel, ExitUnread>>,
    fills: Vec<(Side, FillBound, TimeDelta)>,
    resting: Option<Result<RestingLabels, UnknownCause>>,
}

/// Why a read was not tracked.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TrackRefusal {
    #[error("{symbol} has held no valid quote")]
    NoQuote { symbol: Symbol },
    #[error("a read at {at} precedes {through} already tracked or observed")]
    OutOfOrder {
        through: DateTime<Utc>,
        at: DateTime<Utc>,
    },
    #[error("a read at {at} falls after the last read at {last_read}")]
    AfterLastRead {
        at: DateTime<Utc>,
        last_read: DateTime<Utc>,
    },
}

/// Reads waiting for their horizons, each resolved by the last valid quotes (a locked one included) at or before its
/// probe, and emitted once every probe is resolved, in read order.
#[derive(Debug, Clone, PartialEq)]
pub struct Labeler {
    resting: RestingWindow,
    last_read: DateTime<Utc>,
    index: Symbol,
    /// Each probe with the number of tracked labels it has resolved.
    probes: Vec<(Probe, usize)>,
    quotes: BTreeMap<Symbol, StandingQuote>,
    pending: VecDeque<PendingLabel>,
    /// How many labels were emitted, the count before `pending`'s front.
    emitted: usize,
    /// Per name, the tracked numbers of labels whose resting windows a print may still fall in.
    resting_open: BTreeMap<Symbol, VecDeque<usize>>,
    /// The latest instant tracked or observed, before which a read would see later quotes and miss prints.
    through: Option<DateTime<Utc>>,
}

impl Labeler {
    /// A labeler of `session`, measuring each index return against SPY.
    pub fn new(
        horizons: &ForwardHorizons,
        resting: RestingWindow,
        session: &TradingSession,
    ) -> Self {
        let (_, close) = session.hours();
        Self {
            resting,
            last_read: last_read(close),
            index: Symbol::new("SPY").expect("SPY is a symbol"),
            probes: horizons
                .horizons()
                .map(Probe::Horizon)
                .chain([Probe::WindowEnd])
                .map(|probe| (probe, 0))
                .collect(),
            quotes: BTreeMap::new(),
            pending: VecDeque::new(),
            emitted: 0,
            resting_open: BTreeMap::new(),
            through: None,
        }
    }

    /// Holds `read` for labeling against the quotes observed so far, refusing it when it precedes a read tracked or an
    /// event observed, as it never does when each read the fold emits is tracked before its event is observed.
    pub fn track(&mut self, read: &Read) -> Result<(), TrackRefusal> {
        let at = read.at();
        if let Some(through) = self.through.filter(|through| at < *through) {
            return Err(TrackRefusal::OutOfOrder { through, at });
        }
        if at > self.last_read {
            return Err(TrackRefusal::AfterLastRead {
                at,
                last_read: self.last_read,
            });
        }
        let symbol = read.symbol();
        let touch = self
            .quotes
            .get(symbol)
            .cloned()
            .ok_or_else(|| TrackRefusal::NoQuote {
                symbol: symbol.clone(),
            })?;
        self.through = Some(at);
        if at + self.resting.duration() <= self.last_read {
            self.resting_open
                .entry(symbol.clone())
                .or_default()
                .push_back(self.emitted + self.pending.len());
        }
        self.pending.push_back(PendingLabel {
            symbol: symbol.clone(),
            quote: read.quote(),
            at,
            touch,
            index: self.quotes.get(&self.index).cloned(),
            horizons: BTreeMap::new(),
            fills: Vec::new(),
            resting: None,
        });
        Ok(())
    }

    /// Resolves every probe falling before the event's `known_at` (or, for a `Clock`, at or before its instant), emits
    /// each label now whole, then takes the event's quote.
    pub fn observe(&mut self, event: &FoldEvent, mut emit: impl FnMut(Forward)) {
        match event {
            FoldEvent::Quote(update) => {
                let known_at = update.known_at();
                self.resolve(|instant| instant < known_at, &mut emit);
                self.advance(known_at);
                match update.sides() {
                    QuoteSides::TwoSided {
                        bid,
                        ask,
                        bid_size,
                        ask_size,
                    } => {
                        let quote = StandingQuote::new(known_at, bid, ask, bid_size, ask_size)
                            .expect("a two-sided update is checked uncrossed");
                        self.quotes.insert(update.symbol().clone(), quote);
                    }
                    QuoteSides::OneSided | QuoteSides::Crossed { .. } => {}
                }
            }
            FoldEvent::Clock(now) => {
                self.resolve(|instant| instant <= *now, &mut emit);
                self.advance(*now);
            }
        }
    }

    fn advance(&mut self, instant: DateTime<Utc>) {
        self.through = self.through.max(Some(instant));
    }

    /// Resolves the probes before `known_at`, then fills each order resting on `symbol` since before it that a print
    /// at `price`, eligible to set the session's high and low, reaches under each bound.
    pub fn observe_eligible_print(
        &mut self,
        symbol: &Symbol,
        known_at: DateTime<Utc>,
        price: Price,
        mut emit: impl FnMut(Forward),
    ) {
        self.resolve(|instant| instant < known_at, &mut emit);
        self.advance(known_at);
        let Some(open) = self.resting_open.get(symbol) else {
            return;
        };
        for number in open {
            let label = &mut self.pending[number - self.emitted];
            if label.at >= known_at {
                break;
            }
            for side in Side::iter() {
                let limit = match side {
                    Side::Buy => label.touch.bid(),
                    Side::Sell => label.touch.ask(),
                };
                for bound in FillBound::iter() {
                    let filled = label.fills.iter().any(|(each_side, each_bound, _)| {
                        (*each_side, *each_bound) == (side, bound)
                    });
                    if !filled && bound.fills(side, limit, price) {
                        label.fills.push((side, bound, known_at - label.at));
                    }
                }
            }
        }
    }

    /// Resolves every probe still pending against the last quotes and emits the labels.
    pub fn close(mut self, mut emit: impl FnMut(Forward)) {
        self.resolve(|_| true, &mut emit);
    }

    fn resolve(&mut self, due: impl Fn(DateTime<Utc>) -> bool, emit: &mut impl FnMut(Forward)) {
        let Self {
            resting,
            last_read,
            index,
            probes,
            quotes,
            pending,
            emitted,
            resting_open,
            ..
        } = self;
        for (probe, resolved) in probes.iter_mut() {
            let probe = *probe;
            while let Some(label) = pending.get_mut(*resolved - *emitted) {
                let instant = match probe {
                    Probe::Horizon(Horizon::After(seconds)) => {
                        label.at + TimeDelta::seconds(i64::from(seconds.get()))
                    }
                    Probe::Horizon(Horizon::Close) => *last_read,
                    Probe::WindowEnd => label.at + resting.duration(),
                };
                let past = instant > *last_read;
                if !past && !due(instant) {
                    break;
                }
                let quote = &quotes[&label.symbol];
                match (probe, past) {
                    (Probe::Horizon(horizon), true) => {
                        label
                            .horizons
                            .insert(horizon, Err(ExitUnread::PastLastRead));
                    }
                    (Probe::Horizon(horizon), false) => {
                        let index_quotes = label.index.as_ref().zip(quotes.get(index));
                        let exit = HorizonLabel::new(&label.touch, quote, index_quotes);
                        label.horizons.insert(horizon, Ok(exit));
                    }
                    (Probe::WindowEnd, true) => {
                        label.resting = Some(Err(UnknownCause::WindowPastLastRead));
                    }
                    (Probe::WindowEnd, false) => {
                        resting_open
                            .get_mut(&label.symbol)
                            .and_then(VecDeque::pop_front)
                            .expect("a window inside the session is open until it ends");
                        let labels = RestingLabels::new(quote.bid(), quote.ask(), |side, bound| {
                            label
                                .fills
                                .iter()
                                .find(|(each_side, each_bound, _)| {
                                    (*each_side, *each_bound) == (side, bound)
                                })
                                .map(|(_, _, after)| *after)
                        })
                        .expect("fills follow arrival and a print through a limit is also at it");
                        label.resting = Some(Ok(labels));
                    }
                }
                *resolved += 1;
            }
        }
        while probes.iter().all(|(_, resolved)| *resolved > *emitted) {
            let label = pending.pop_front().expect("a resolved label is pending");
            *emitted += 1;
            emit(Forward {
                symbol: label.symbol,
                quote: label.quote,
                at: label.at,
                horizons: label.horizons,
                resting: label.resting.expect("every probe is resolved"),
            });
        }
    }
}

/// Why a read and its labels make no event row.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EventRowRefusal {
    #[error("the labels of {forward:?} at {at} are not the read's at {read_at}")]
    OtherRead {
        forward: EventNumber,
        at: DateTime<Utc>,
        read_at: DateTime<Utc>,
    },
    #[error("the read holds no valid touch: {touch:?}")]
    Untouched { touch: DecisionQuote },
    #[error("the trailing spread {value:?} converts to no spread")]
    TrailingSpread { value: FeatureValue },
    #[error("the labels hold no horizon {horizon:?}")]
    Unlabeled { horizon: Horizon },
    #[error(transparent)]
    TouchAfterArrival(TouchAfterArrival),
}

/// The event row `read` and its labels make at `horizon`, the session's mean spread taken in millionths at the touch's
/// mid.
pub fn event_row(
    read: &Read,
    forward: &Forward,
    horizon: Horizon,
) -> Result<EventRow, EventRowRefusal> {
    if (read.symbol(), read.quote(), read.at()) != (forward.symbol(), forward.quote(), forward.at())
    {
        return Err(EventRowRefusal::OtherRead {
            forward: forward.quote(),
            at: forward.at(),
            read_at: read.at(),
        });
    }
    let last = match read.touch() {
        DecisionQuote::Quoted(last) => last,
        touch @ (DecisionQuote::OneSided { .. }
        | DecisionQuote::Crossed { .. }
        | DecisionQuote::Unquoted { .. }) => return Err(EventRowRefusal::Untouched { touch }),
    };
    let touch = StandingQuote::new(
        last.quoted_at(),
        last.bid(),
        last.ask(),
        last.bid_size(),
        last.ask_size(),
    )
    .expect("a last quote is uncrossed");
    let value = read.features().get(Feature::ScreenTrailingSpread);
    let doubled = (touch.bid().ticks() + touch.ask().ticks()) as f64;
    // Checking the basis points, not the rounded ticks, refuses a tiny negative that rounds to -0.0.
    let ticks = value
        .ok()
        .filter(|basis_points| *basis_points >= 0.0)
        .map(|basis_points| (basis_points * doubled / 20_000.0).round());
    // `u64::MAX as f64` rounds up to 2^64, so the bound is strict.
    let trailing_spread = match ticks {
        Some(ticks) if (0.0..u64::MAX as f64).contains(&ticks) => Spread::from_ticks(ticks as u64),
        Some(_) | None => return Err(EventRowRefusal::TrailingSpread { value }),
    };
    let exit = forward
        .horizons()
        .get(&horizon)
        .ok_or(EventRowRefusal::Unlabeled { horizon })?
        .map(|label| label.exit());
    EventRow::new(
        read.symbol().clone(),
        read.at(),
        touch,
        trailing_spread,
        exit,
        forward.resting(),
    )
    .map_err(EventRowRefusal::TouchAfterArrival)
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveTime, TimeZone};
    use proptest::prelude::*;

    use super::*;
    use crate::common::fold::event::QuoteUpdate;
    use crate::common::fold::read::Features;
    use crate::common::laboratory::entry::Resting;
    use crate::common::market::Shares;
    use crate::common::market::state::LastQuote;
    use crate::common::time::SessionDate;

    /// 2026-03-02, 09:30 to 16:00 Eastern, which is 14:30 to 21:00 UTC, so its last read is 20:59:59 UTC.
    fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(16, 0)).unwrap()
    }

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn cents(cents: i64) -> Price {
        Price::from_ticks(cents * 10_000).unwrap()
    }

    fn two_sided(bid_cents: i64, ask_cents: i64) -> QuoteSides {
        QuoteSides::TwoSided {
            bid: cents(bid_cents),
            ask: cents(ask_cents),
            bid_size: Shares::whole(100).unwrap(),
            ask_size: Shares::whole(200).unwrap(),
        }
    }

    fn quote(raw: &str, milliseconds: i64, sides: QuoteSides) -> FoldEvent {
        let at = instant(milliseconds);
        FoldEvent::Quote(QuoteUpdate::new(symbol(raw), at, at, sides).unwrap())
    }

    /// A read of `raw` at `milliseconds`, keyed by `number`, touching AAA's quote of `quoted_at`.
    fn read(raw: &str, number: u64, milliseconds: i64, quoted_at: i64, bid: i64, ask: i64) -> Read {
        let mut quote = EventNumber::FIRST;
        for _ in 1..number {
            quote = quote.next();
        }
        let touch = StandingQuote::new(
            instant(quoted_at),
            cents(bid),
            cents(ask),
            Shares::whole(100).unwrap(),
            Shares::whole(200).unwrap(),
        )
        .unwrap();
        Read::new(
            symbol(raw),
            quote,
            instant(milliseconds),
            DecisionQuote::Quoted(LastQuote::of_standing(&touch)),
            Features::measure(|_| Ok(20.0)),
        )
    }

    fn seconds(seconds: u32) -> NonZeroU32 {
        NonZeroU32::new(seconds).unwrap()
    }

    fn labeler(horizons: &[u32], resting: u32) -> Labeler {
        let horizons =
            ForwardHorizons::from_seconds(horizons.iter().copied().map(seconds).collect());
        Labeler::new(
            &horizons,
            RestingWindow::from_seconds(seconds(resting)),
            &session(),
        )
    }

    fn assert_near(value: f64, expected: f64) {
        assert!(
            (value - expected).abs() <= 1e-9 * expected.abs().max(1.0),
            "{value} against {expected}"
        );
    }

    #[test]
    fn test_a_horizon_is_named_by_its_whole_minutes_else_its_seconds() {
        assert_eq!(
            [
                Horizon::After(seconds(300)),
                Horizon::After(seconds(90)),
                Horizon::Close
            ]
            .map(Horizon::suffix),
            ["5", "seconds_90", "close"]
        );
        assert_eq!(
            ForwardHorizons::default()
                .horizons()
                .map(Horizon::suffix)
                .collect::<Vec<_>>(),
            ["1", "5", "15", "30", "60", "close"]
        );
    }

    #[test]
    fn test_each_horizon_reads_the_last_valid_quote_at_or_before_it() {
        let mut labeler = labeler(&[1, 5, 23_398], 60);
        let mut forwards = Vec::new();
        for event in [
            quote("SPY", 0, two_sided(50_000, 50_002)),
            quote("AAA", 0, two_sided(1000, 1002)),
        ] {
            labeler.observe(&event, |forward| forwards.push(forward));
        }
        labeler.track(&read("AAA", 1, 500, 0, 1000, 1002)).unwrap();
        for event in [
            // At the one-second probe itself, so it is read there.
            quote("AAA", 1_500, two_sided(1001, 1003)),
            // Neither a crossed nor a one-sided update outdates the last valid quote a probe reads.
            quote(
                "AAA",
                2_000,
                QuoteSides::Crossed {
                    bid: cents(1010),
                    ask: cents(1005),
                },
            ),
            quote("AAA", 3_000, QuoteSides::OneSided),
            quote("SPY", 4_000, two_sided(50_100, 50_102)),
            // A locked quote is in force at the five-second probe.
            quote("AAA", 5_500, two_sided(1004, 1004)),
            quote("AAA", 5_501, two_sided(990, 992)),
        ] {
            labeler.observe(&event, |forward| forwards.push(forward));
        }
        labeler.close(|forward| forwards.push(forward));
        assert_eq!(forwards.len(), 1);
        let forward = &forwards[0];
        assert_eq!(
            (
                forward.symbol().as_str(),
                forward.quote().get(),
                forward.at()
            ),
            ("AAA", 1, instant(500))
        );
        let after =
            |seconds: u32| forward.horizons()[&Horizon::After(NonZeroU32::new(seconds).unwrap())];
        let one = after(1).unwrap();
        assert_eq!(
            one.exit(),
            ExitQuote::new(cents(1001), cents(1003)).unwrap()
        );
        assert_near(one.raw(), 10_000.0 * (2004.0 / 2002.0 - 1.0));
        assert_near(one.spread(), 10_000.0 * 0.02 / 10.02);
        assert_eq!(one.index(), Ok(0.0));
        assert_near(one.net().unwrap(), one.raw());
        let five = after(5).unwrap();
        assert_eq!(
            five.exit(),
            ExitQuote::new(cents(1004), cents(1004)).unwrap()
        );
        assert_near(five.raw(), 10_000.0 * (2008.0 / 2002.0 - 1.0));
        assert_eq!(five.spread(), 0.0);
        assert_near(
            five.index().unwrap(),
            10_000.0 * (100_202.0 / 100_002.0 - 1.0),
        );
        assert_near(
            five.net().unwrap(),
            10_000.0 * (2008.0 / 2002.0 - 1.0) - 10_000.0 * (100_202.0 / 100_002.0 - 1.0),
        );
        // 14:30:00.5 plus 23,398 seconds is 20:59:58.5, the last horizon inside the session; the close reads the last
        // quote, at 20:59:59.
        let last = after(23_398).unwrap();
        assert_eq!(last.exit(), ExitQuote::new(cents(990), cents(992)).unwrap());
        let close = forward.horizons()[&Horizon::Close].unwrap();
        assert_eq!(
            close.exit(),
            ExitQuote::new(cents(990), cents(992)).unwrap()
        );
        assert_eq!(forward.horizons().len(), 4);
    }

    #[test]
    fn test_a_horizon_past_the_last_read_is_unread_and_no_index_quote_measures_no_index_return() {
        let mut labeler = labeler(&[23_399], 60);
        let mut forwards = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler.track(&read("AAA", 1, 500, 0, 1000, 1002)).unwrap();
        labeler.observe(&quote("SPY", 1_000, two_sided(50_000, 50_002)), |_| {});
        labeler.close(|forward| forwards.push(forward));
        let forward = &forwards[0];
        assert_eq!(
            forward.horizons()[&Horizon::After(seconds(23_399))],
            Err(ExitUnread::PastLastRead)
        );
        let close = forward.horizons()[&Horizon::Close].unwrap();
        assert_eq!(close.raw(), 0.0);
        assert_eq!(
            (close.index(), close.net()),
            (Err(IndexUnquoted), Err(IndexUnquoted))
        );
    }

    #[test]
    fn test_a_resting_order_fills_on_the_first_eligible_print_inside_its_window() {
        let mut labeler = labeler(&[1], 10);
        let mut forwards = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler.observe(&quote("BBB", 0, two_sided(2000, 2002)), |_| {});
        labeler.track(&read("AAA", 1, 500, 0, 1000, 1002)).unwrap();
        labeler.track(&read("BBB", 1, 500, 0, 2000, 2002)).unwrap();
        for (raw, milliseconds, price) in [
            // At arrival, so before the window opens.
            ("AAA", 500, 990),
            // At the bid, which fills the buy only under the optimistic bound.
            ("AAA", 2_500, 1000),
            // BBB's print fills BBB's buy and nothing of AAA's.
            ("BBB", 3_000, 900),
            ("AAA", 4_000, 999),
            // At the window's end, which it reaches.
            ("AAA", 10_500, 1003),
        ] {
            labeler.observe_eligible_print(
                &symbol(raw),
                instant(milliseconds),
                cents(price),
                |forward| forwards.push(forward),
            );
        }
        // A print after the window's end fills nothing.
        labeler.observe(&quote("AAA", 10_500, two_sided(1005, 1008)), |_| {});
        labeler.observe_eligible_print(&symbol("AAA"), instant(10_501), cents(1100), |_| {});
        labeler.close(|forward| forwards.push(forward));
        assert_eq!(
            forwards
                .iter()
                .map(|forward| forward.symbol().as_str())
                .collect::<Vec<_>>(),
            vec!["AAA", "BBB"]
        );
        let labels = forwards[0].resting().unwrap();
        let row = EventRow::new(
            symbol("AAA"),
            instant(500),
            StandingQuote::new(
                instant(0),
                cents(1000),
                cents(1002),
                Shares::whole(100).unwrap(),
                Shares::whole(200).unwrap(),
            )
            .unwrap(),
            Spread::from_ticks(0),
            Err(ExitUnread::PastLastRead),
            Ok(labels),
        )
        .unwrap();
        assert_eq!(
            [
                row.resting(Side::Buy, FillBound::Optimistic),
                row.resting(Side::Buy, FillBound::Conservative),
                row.resting(Side::Sell, FillBound::Optimistic),
                row.resting(Side::Sell, FillBound::Conservative),
            ],
            [
                Resting::Filled {
                    after: TimeDelta::seconds(2),
                    price: cents(1000)
                },
                Resting::Filled {
                    after: TimeDelta::milliseconds(3_500),
                    price: cents(1000)
                },
                Resting::Filled {
                    after: TimeDelta::seconds(10),
                    price: cents(1002)
                },
                Resting::Filled {
                    after: TimeDelta::seconds(10),
                    price: cents(1002)
                },
            ]
        );
        let other = EventRow::new(
            symbol("BBB"),
            instant(500),
            StandingQuote::new(
                instant(0),
                cents(2000),
                cents(2002),
                Shares::whole(100).unwrap(),
                Shares::whole(200).unwrap(),
            )
            .unwrap(),
            Spread::from_ticks(0),
            Err(ExitUnread::PastLastRead),
            forwards[1].resting(),
        )
        .unwrap();
        assert_eq!(
            other.resting(Side::Sell, FillBound::Optimistic),
            Resting::Unfilled {
                cross_at_window: cents(2000)
            }
        );
        assert_eq!(
            other.resting(Side::Buy, FillBound::Optimistic),
            Resting::Filled {
                after: TimeDelta::milliseconds(2_500),
                price: cents(2000)
            }
        );
    }

    #[test]
    fn test_a_window_past_the_last_read_leaves_the_resting_labels_unknown() {
        let mut labeler = labeler(&[1], 60);
        let mut forwards = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        // 20:59:00 plus a minute passes 20:59:59.
        labeler
            .track(&read("AAA", 1, 23_340_000, 0, 1000, 1002))
            .unwrap();
        labeler
            .track(&read("AAA", 1, 23_339_000, 0, 1000, 1002))
            .unwrap_err();
        labeler.observe_eligible_print(&symbol("AAA"), instant(23_341_000), cents(900), |_| {});
        labeler.close(|forward| forwards.push(forward));
        assert_eq!(forwards[0].resting(), Err(UnknownCause::WindowPastLastRead));
    }

    #[test]
    fn test_labels_are_emitted_once_every_probe_is_due_in_read_order() {
        let mut labeler = labeler(&[1], 1);
        let mut emitted = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler.track(&read("AAA", 1, 0, 0, 1000, 1002)).unwrap();
        labeler.track(&read("AAA", 1, 100, 0, 1000, 1002)).unwrap();
        let mut counts = Vec::new();
        for event in [
            FoldEvent::Clock(instant(23_398_999)),
            quote("AAA", 23_399_000, two_sided(1001, 1003)),
            FoldEvent::Clock(instant(23_399_000)),
        ] {
            labeler.observe(&event, |forward| emitted.push(forward));
            counts.push(emitted.len());
        }
        // The close's probe, at the last read, waits for a clock at it, and reads the quote stamped there.
        assert_eq!(counts, vec![0, 0, 2]);
        assert_eq!(
            emitted.iter().map(Forward::at).collect::<Vec<_>>(),
            vec![instant(0), instant(100)]
        );
        assert_eq!(
            emitted[0].horizons()[&Horizon::Close].unwrap().exit(),
            ExitQuote::new(cents(1001), cents(1003)).unwrap()
        );
        let mut late = Vec::new();
        labeler.close(|forward| late.push(forward));
        assert!(late.is_empty());
    }

    #[test]
    fn test_a_read_is_refused_without_a_quote_out_of_order_or_after_the_last_read() {
        let mut labeler = labeler(&[1], 1);
        assert_eq!(
            labeler.track(&read("AAA", 1, 0, 0, 1000, 1002)),
            Err(TrackRefusal::NoQuote {
                symbol: symbol("AAA")
            })
        );
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        labeler
            .track(&read("AAA", 1, 1_000, 0, 1000, 1002))
            .unwrap();
        assert_eq!(
            labeler.track(&read("AAA", 1, 999, 0, 1000, 1002)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(1_000),
                at: instant(999)
            })
        );
        // A read behind an observed event would take a later quote as its touch.
        labeler.observe(&quote("AAA", 2_000, two_sided(1001, 1003)), |_| {});
        assert_eq!(
            labeler.track(&read("AAA", 1, 1_500, 0, 1000, 1002)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(2_000),
                at: instant(1_500)
            })
        );
        labeler
            .track(&read("AAA", 1, 2_000, 0, 1001, 1003))
            .unwrap();
        labeler.observe_eligible_print(&symbol("AAA"), instant(3_000), cents(1002), |_| {});
        assert_eq!(
            labeler.track(&read("AAA", 1, 2_500, 0, 1001, 1003)),
            Err(TrackRefusal::OutOfOrder {
                through: instant(3_000),
                at: instant(2_500)
            })
        );
        assert_eq!(
            labeler.track(&read("AAA", 1, 23_399_001, 0, 1000, 1002)),
            Err(TrackRefusal::AfterLastRead {
                at: instant(23_399_001),
                last_read: instant(23_399_000)
            })
        );
    }

    #[test]
    fn test_an_event_row_joins_a_read_to_its_labels_at_one_horizon() {
        let mut labeler = labeler(&[1], 1);
        let mut forwards = Vec::new();
        labeler.observe(&quote("AAA", 0, two_sided(1000, 1002)), |_| {});
        let first = read("AAA", 1, 500, 0, 1000, 1002);
        labeler.track(&first).unwrap();
        labeler.observe(&quote("AAA", 1_200, two_sided(1001, 1003)), |_| {});
        labeler.close(|forward| forwards.push(forward));
        let row = event_row(&first, &forwards[0], Horizon::After(seconds(1))).unwrap();
        assert_eq!(
            row.exit(),
            Ok(ExitQuote::new(cents(1001), cents(1003)).unwrap())
        );
        // Twenty basis points of a $10.01 mid is 20,020 millionths.
        assert_eq!(row.trailing_spread(), Spread::from_ticks(20_020));
        assert_eq!(
            (row.arrival(), row.touch().since()),
            (instant(500), instant(0))
        );
        assert_eq!(
            event_row(&first, &forwards[0], Horizon::After(seconds(5))),
            Err(EventRowRefusal::Unlabeled {
                horizon: Horizon::After(seconds(5))
            })
        );
        let other = read("AAA", 2, 600, 0, 1000, 1002);
        assert_eq!(
            event_row(&other, &forwards[0], Horizon::Close),
            Err(EventRowRefusal::OtherRead {
                forward: EventNumber::FIRST,
                at: instant(500),
                read_at: instant(600)
            })
        );
        let crossed = DecisionQuote::Crossed {
            quoted_at: instant(400),
            bid: cents(1003),
            ask: cents(1002),
        };
        let untouched = Read::new(
            symbol("AAA"),
            EventNumber::FIRST,
            instant(500),
            crossed,
            Features::measure(|_| Ok(1.0)),
        );
        assert_eq!(
            event_row(&untouched, &forwards[0], Horizon::Close),
            Err(EventRowRefusal::Untouched { touch: crossed })
        );
        // A billionth of a basis point below zero rounds to -0.0 ticks, which the range alone would admit.
        for basis_points in [-1.0, -1e-9] {
            let negative = Read::new(
                symbol("AAA"),
                EventNumber::FIRST,
                instant(500),
                first.touch(),
                Features::measure(|_| Ok(basis_points)),
            );
            assert_eq!(
                event_row(&negative, &forwards[0], Horizon::Close),
                Err(EventRowRefusal::TrailingSpread {
                    value: Ok(basis_points)
                })
            );
        }
    }

    /// AAA and SPY quotes and AAA prints over the first two minutes, with reads of AAA at whole tenths of a second.
    /// Quotes as (milliseconds, kind, bid cents, spread cents), prints as (milliseconds, cents), and read tenths.
    type Session = (Vec<(i64, u8, i64, i64)>, Vec<(i64, i64)>, Vec<i64>);

    fn any_session() -> impl Strategy<Value = Session> {
        let quotes = prop::collection::vec((0..120_000i64, 0..6u8, 990..1010i64, 0..3i64), 1..80);
        let prints = prop::collection::vec((0..120_000i64, 985..1015i64), 0..60);
        let reads = prop::collection::vec(0..1_200i64, 0..30);
        (quotes, prints, reads)
    }

    /// The last valid quote of `raw` at or before `at`, scanned from every quote.
    fn scanned(quotes: &[(i64, &str, QuoteSides)], raw: &str, at: i64) -> Option<(i64, i64)> {
        quotes
            .iter()
            .rev()
            .filter(|(milliseconds, name, _)| *name == raw && *milliseconds <= at)
            .find_map(|(_, _, sides)| match sides {
                QuoteSides::TwoSided { bid, ask, .. } => Some((bid.ticks(), ask.ticks())),
                QuoteSides::OneSided | QuoteSides::Crossed { .. } => None,
            })
    }

    proptest! {
        /// Every label equals a brute-force scan of the session's last valid quotes, locked ones included, however
        /// clocks are interleaved.
        #[test]
        fn property_labels_match_a_scan_of_every_event((quotes, prints, reads) in any_session(), clocked in any::<bool>()) {
            let mut quotes: Vec<(i64, &str, QuoteSides)> = quotes
                .into_iter()
                .map(|(milliseconds, kind, bid, spread)| {
                    let sides = match kind {
                        0 => QuoteSides::OneSided,
                        1 => QuoteSides::Crossed { bid: cents(bid + 1), ask: cents(bid) },
                        _ => two_sided(bid, bid + spread),
                    };
                    (milliseconds, ["AAA", "SPY"][usize::from(kind % 2)], sides)
                })
                .collect();
            quotes.sort_by_key(|(milliseconds, _, _)| *milliseconds);
            let mut prints = prints;
            prints.sort_unstable();
            let mut reads: Vec<i64> = reads.into_iter().map(|tenths| 100 * tenths).collect();
            reads.sort_unstable();
            // Every event in time order, quotes before prints at an instant; a print is (milliseconds, price).
            enum Step { Quote(FoldEvent), Print(i64, i64), Clock(i64) }
            let mut steps: Vec<(i64, u8, Step)> = quotes
                .iter()
                .map(|(milliseconds, raw, sides)| (*milliseconds, 0, Step::Quote(quote(raw, *milliseconds, *sides))))
                .chain(prints.iter().map(|(milliseconds, price)| (*milliseconds, 1, Step::Print(*milliseconds, *price))))
                .chain(reads.iter().filter(|_| clocked).map(|milliseconds| (*milliseconds, 2, Step::Clock(*milliseconds))))
                .collect();
            steps.sort_by_key(|(milliseconds, order, _)| (*milliseconds, *order));
            let horizons = [1, 7, 30];
            let mut labeler = labeler(&horizons, 20);
            let mut forwards = Vec::new();
            let mut pending_reads = reads.iter().copied().peekable();
            let mut tracked = Vec::new();
            for (milliseconds, _, step) in &steps {
                while let Some(at) = pending_reads.next_if(|at| at < milliseconds) {
                    if let Some((bid, ask)) = scanned(&quotes, "AAA", at) {
                        labeler.track(&read("AAA", 1, at, 0, bid / 10_000, ask / 10_000)).unwrap();
                        tracked.push((at, bid, ask));
                    }
                }
                match step {
                    Step::Quote(event) => labeler.observe(event, |forward| forwards.push(forward)),
                    Step::Print(at, price) => labeler.observe_eligible_print(&symbol("AAA"), instant(*at), cents(*price), |forward| forwards.push(forward)),
                    Step::Clock(at) => labeler.observe(&FoldEvent::Clock(instant(*at)), |forward| forwards.push(forward)),
                }
            }
            for at in pending_reads {
                if let Some((bid, ask)) = scanned(&quotes, "AAA", at) {
                    labeler.track(&read("AAA", 1, at, 0, bid / 10_000, ask / 10_000)).unwrap();
                    tracked.push((at, bid, ask));
                }
            }
            labeler.close(|forward| forwards.push(forward));
            prop_assert_eq!(
                forwards.iter().map(Forward::at).collect::<Vec<_>>(),
                tracked.iter().map(|(at, _, _)| instant(*at)).collect::<Vec<_>>()
            );
            let mid_return = |from: (i64, i64), to: (i64, i64)| 10_000.0 * ((to.0 + to.1) as f64 / (from.0 + from.1) as f64 - 1.0);
            for (forward, (at, bid, ask)) in forwards.iter().zip(&tracked) {
                for seconds in horizons {
                    let exit = scanned(&quotes, "AAA", at + 1000 * i64::from(seconds)).unwrap();
                    let label = forward.horizons()[&Horizon::After(NonZeroU32::new(seconds).unwrap())].unwrap();
                    prop_assert_eq!((label.exit().bid().ticks(), label.exit().ask().ticks()), exit);
                    prop_assert!((label.raw() - mid_return((*bid, *ask), exit)).abs() < 1e-9);
                    let index = scanned(&quotes, "SPY", *at)
                        .zip(scanned(&quotes, "SPY", at + 1000 * i64::from(seconds)))
                        .map(|(from, to)| mid_return(from, to));
                    prop_assert_eq!(label.index().ok(), index);
                }
                let end = at + 20_000;
                let window = scanned(&quotes, "AAA", end).unwrap();
                let first = |side: Side, bound: FillBound| {
                    let limit = match side { Side::Buy => *bid, Side::Sell => *ask };
                    prints
                        .iter()
                        .find(|(milliseconds, price)| {
                            *milliseconds > *at && *milliseconds <= end
                                && bound.fills(side, Price::from_ticks(limit).unwrap(), cents(*price))
                        })
                        .map(|(milliseconds, _)| TimeDelta::milliseconds(milliseconds - at))
                };
                let expected = RestingLabels::new(
                    Price::from_ticks(window.0).unwrap(),
                    Price::from_ticks(window.1).unwrap(),
                    first,
                )
                .unwrap();
                prop_assert_eq!(forward.resting(), Ok(expected));
            }
        }
    }
}
