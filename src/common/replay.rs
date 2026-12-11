//! Replays a strategy over archived bars: each decision bar's close is decided on and filled at the next bar's open,
//! through the trader's solver over the names' tradability, risk and the guard when restrained; bars carry no halts, so
//! none is read. The stream acts on a replay, so replaying two consecutive stretches in turn equals replaying both.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::book::{Book, Cash, Fill, Side, ValuationRefusal};
use crate::common::cost::{BasisPoints, CostRefusal, FillStyle, RoundTrip};
use crate::common::guard::{
    GuardCause, OrderGuarded, Tradability, TradabilityRead, Unclosed, guard,
};
use crate::common::laboratory::series::{Series, SeriesRefusal};
use crate::common::market::record::BarInterval;
use crate::common::market::state::{MarketEvent, MarketState, Staleness};
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{DollarVolume, Price, Symbol};
use crate::common::monoid::{Monoid, concatenate};
use crate::common::problem::{Venue, formulate};
use crate::common::risk::{Cut, Limits, NameLosses};
use crate::common::solver::Solver;
use crate::common::standing::{BookFlattened, FlatReading, Standing, backstop_at, backstop_due};
use crate::common::strategy::{Order, Strategy, Target, orders};
use crate::common::time::calendar::TradingCalendar;
use crate::common::time::{SessionDate, SessionRange};

/// The price an order reaching `bar` fills at, absent when the bar holds no priced print.
fn opening_price(bar: &TradeBar) -> Option<Price> {
    bar.sums()
        .open_close()
        .map(|open_close| open_close.open().price())
}

/// The grid a crossing's charge is rounded to: hundred-millionths of the notional, so a basis point is 10,000.
const RATE_SCALE: u128 = 100_000_000;

/// What one crossing charges: half the quoted spread's round trip, on a grid of hundred-millionths of the notional.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FillModel {
    style: FillStyle,
    quoted_spread: BasisPoints,
    rate: u64,
}

impl FillModel {
    /// Refused for a style whose cost turns on a fill rate the archive does not measure, or a spread charging more
    /// than the whole notional per crossing.
    pub fn new(style: FillStyle, quoted_spread: BasisPoints) -> Result<Self, CostRefusal> {
        let round_trip = RoundTrip::new(style, NonZeroU32::MIN).cost(quoted_spread)?;
        // A round trip crosses twice; rounded up so the grid never flatters a strategy.
        let rate = (round_trip.value() / 2.0 * (RATE_SCALE / 10_000) as f64).ceil();
        // Past the whole notional a crossing would cost more than it trades, and the charge could leave `Cash`.
        if rate > RATE_SCALE as f64 {
            return Err(CostRefusal::Unrepresentable {
                quoted_spread,
                names: NonZeroU32::MIN,
            });
        }
        let rate = rate as u64;
        Ok(Self {
            style,
            quoted_spread,
            rate,
        })
    }

    pub fn style(self) -> FillStyle {
        self.style
    }

    pub fn quoted_spread(self) -> BasisPoints {
        self.quoted_spread
    }

    /// The charge on `notional`, rounded up so rounding never flatters a strategy; never more than the notional.
    pub fn charge(self, notional: DollarVolume) -> DollarVolume {
        // Divided first, so a notional near the top of its range charges without overflowing.
        let (whole, part) = (notional.units() / RATE_SCALE, notional.units() % RATE_SCALE);
        let rate = u128::from(self.rate);
        DollarVolume::from_units(whole * rate + (part * rate).div_ceil(RATE_SCALE))
    }
}

/// Why an order went unfilled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnfilledCause {
    /// The next instant to close a decision bar held none of the symbol to fill against.
    NoBar,
    /// The symbol's bar there held no priced print to fill at.
    NoPrice,
    /// A buy needed `needed` with its charge and the book held `held`.
    InsufficientCash { needed: DollarVolume, held: Cash },
    /// The stream ended before another bar arrived.
    EndOfData,
    /// The backstop closed the book before the next bar it would have filled at.
    Flattened,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unfilled {
    order: Order,
    /// The instant the order was due to fill, or the last instant replayed when the stream ended.
    at: DateTime<Utc>,
    cause: UnfilledCause,
}

#[cfg(test)]
impl Unfilled {
    pub fn order(&self) -> &Order {
        &self.order
    }

    pub fn at(&self) -> DateTime<Utc> {
        self.at
    }

    pub fn cause(&self) -> &UnfilledCause {
        &self.cause
    }
}

/// The strategy, its fill model, the interval it decides on and what stands between its target and its orders: what
/// acts on a replay.
pub struct Replayer<S> {
    strategy: S,
    fill_model: FillModel,
    decision: BarInterval,
    controls: Controls,
}

/// What stands between a replayed strategy's target and its orders.
#[derive(Debug, Clone, PartialEq, Eq, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum Controls {
    /// Every target becomes orders as decided.
    Unrestrained,
    /// Risk and then the guard apply, as the trader applies them live.
    Restrained(Restraint),
}

/// The limits, calendar, tradability and staleness a restrained replay applies. Risk and the guard price off the
/// decision interval's last close where the trader reads the one-minute close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restraint {
    limits: Limits,
    calendar: TradingCalendar,
    tradability: BTreeMap<Symbol, Tradability>,
    stale_after: Staleness,
}

impl Restraint {
    /// A symbol `tradability` does not name trades whole and fractional shares, and a close set more than
    /// `stale_after` before a decision prices nothing, as live.
    pub fn new(
        limits: Limits,
        calendar: TradingCalendar,
        tradability: BTreeMap<Symbol, Tradability>,
        stale_after: Staleness,
    ) -> Self {
        Self {
            limits,
            calendar,
            tradability,
            stale_after,
        }
    }

    pub fn stale_after(&self) -> Staleness {
        self.stale_after
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    pub fn tradability(&self) -> &BTreeMap<Symbol, Tradability> {
        &self.tradability
    }

    /// Every symbol `orders` name, read as `read_of` reads them.
    fn tradability_of(&self, orders: &[Order]) -> TradabilityRead {
        self.read_of(orders.iter().map(Order::symbol))
    }

    /// Each of `symbols` read from the map or else fractionable; no borrow is read, so the solve holds a short to what
    /// the book shorts and the guard holds every order that would open or add to one as unread.
    fn read_of<'a>(&self, symbols: impl IntoIterator<Item = &'a Symbol>) -> TradabilityRead {
        let readings = symbols
            .into_iter()
            .map(|symbol| {
                let symbol = symbol.clone();
                let tradability = self
                    .tradability
                    .get(&symbol)
                    .copied()
                    .unwrap_or(Tradability::Fractionable);
                (symbol, tradability)
            })
            .collect();
        TradabilityRead::new(readings, BTreeMap::new())
    }

    /// The close of each session whose backstop falls at or after `reached` and before `ends`, where a step to `ends`
    /// runs it first, so each runs once however the stream is cut into stretches.
    fn backstops_crossed(
        &self,
        reached: Option<DateTime<Utc>>,
        ends: DateTime<Utc>,
    ) -> Vec<DateTime<Utc>> {
        let last = SessionDate::at(ends);
        let first = reached.map_or(last, SessionDate::at);
        let sessions = SessionRange::new(first, last).expect("a step ends after what it reached");
        self.calendar
            .trading_days_in_range(sessions)
            .into_iter()
            .filter_map(|date| Some(self.calendar.session(date)?.hours().1))
            .filter(|close| {
                let at = backstop_at(*close);
                reached.is_none_or(|reached| reached <= at) && at < ends
            })
            .collect()
    }
}

/// Why a replayer was refused its controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ControlsRefusal {
    /// A daily replay decides at the close, where the limits would flatten every target.
    #[error("limits flatten the book before the close, where a daily replay decides")]
    DailyDecision,
    /// No decision would fall inside the flat window, so a position could be held past the close.
    #[error(
        "a flat window of {flat_before_close} before the close is shorter than a {decision} decision"
    )]
    WindowShorterThanDecision {
        flat_before_close: TimeDelta,
        decision: BarInterval,
    },
}

/// A replay so far over trade bars: the state and book it has reached, the orders awaiting the next bar, and what
/// happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replay {
    state: MarketState,
    book: Book,
    pending: Vec<Order>,
    /// The latest instant replayed, after which the next stretch must start.
    reached: Option<DateTime<Utc>>,
    fills: Vec<Fill>,
    unfilled: Vec<Unfilled>,
    marks: BTreeMap<DateTime<Utc>, Result<Cash, ValuationRefusal>>,
    /// Each name's share of the book: its opening position, combined with each of its fills' `Book::of`.
    names: BTreeMap<Symbol, Book>,
    name_marks: BTreeMap<DateTime<Utc>, BTreeMap<Symbol, Result<Cash, ValuationRefusal>>>,
    /// The session decided in and each name's gain since its open, opened at the session's first decision from the
    /// closes before it, or why a position had no close, retried at each later decision until it has one; `None`
    /// before the first decision or when unrestrained.
    losses: Option<(SessionDate, Result<NameLosses, ValuationRefusal>)>,
    /// Under restraint, what the solver cut at each decision, or why risk could not judge it and nothing was sent.
    restraints: BTreeMap<DateTime<Utc>, Result<Vec<Cut>, ValuationRefusal>>,
    held: Vec<(DateTime<Utc>, OrderGuarded)>,
    /// Under restraint, each session's backstop and what the book held after it, as the trader journals it live.
    flattened: Vec<(DateTime<Utc>, BookFlattened)>,
}

/// Why a stretch of bars was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayRefusal {
    /// Two different bars of one series end at the same instant.
    Conflicting {
        symbol: Symbol,
        interval: BarInterval,
        ends: DateTime<Utc>,
    },
    /// A bar ends at or before the latest instant already replayed.
    OutOfOrder {
        ends: DateTime<Utc>,
        reached: DateTime<Utc>,
    },
}

impl Replay {
    /// A replay that has seen nothing, holding `book`.
    pub fn open(book: Book) -> Self {
        let names = book
            .positions()
            .iter()
            .map(|(symbol, position)| {
                (
                    symbol.clone(),
                    Book::reported(Cash::empty(), [(symbol.clone(), *position)]),
                )
            })
            .collect();
        Self {
            state: MarketState::empty(),
            book,
            pending: Vec::new(),
            reached: None,
            fills: Vec::new(),
            unfilled: Vec::new(),
            marks: BTreeMap::new(),
            names,
            name_marks: BTreeMap::new(),
            losses: None,
            restraints: BTreeMap::new(),
            held: Vec::new(),
            flattened: Vec::new(),
        }
    }

    /// The book, equal to the opening combined with every fill's `Book::of`.
    pub fn book(&self) -> &Book {
        &self.book
    }

    pub fn fills(&self) -> &[Fill] {
        &self.fills
    }

    pub fn unfilled(&self) -> &[Unfilled] {
        &self.unfilled
    }

    /// The book marked at each decision, to the decision interval's closes, before that decision's orders fill.
    pub fn marks(&self) -> &BTreeMap<DateTime<Utc>, Result<Cash, ValuationRefusal>> {
        &self.marks
    }

    /// Each name held at the opening or filled since, marked at each decision like `marks`: its position at the closes
    /// plus the cash its fills paid and took in, so the opening's cash and the names' marks sum to the book's.
    pub fn name_marks(
        &self,
    ) -> &BTreeMap<DateTime<Utc>, BTreeMap<Symbol, Result<Cash, ValuationRefusal>>> {
        &self.name_marks
    }

    /// Under restraint, what the solver cut at each decision, or why risk could not judge it.
    pub fn restraints(&self) -> &BTreeMap<DateTime<Utc>, Result<Vec<Cut>, ValuationRefusal>> {
        &self.restraints
    }

    /// Each order held back and when: by the guard at its decision under restraint, or as unclosed at the instant it
    /// was due to fill after its symbol's close did not.
    pub fn held(&self) -> &[(DateTime<Utc>, OrderGuarded)] {
        &self.held
    }

    /// Under restraint, each session's backstop: when it ran and what the book held once every position was closed at
    /// the last price before it.
    pub fn flattened(&self) -> &[(DateTime<Utc>, BookFlattened)] {
        &self.flattened
    }

    /// Whether `session`'s backstop has run, read from the last since backstops run in order.
    fn flattened_in(&self, session: SessionDate) -> bool {
        self.flattened
            .last()
            .is_some_and(|(at, _)| SessionDate::at(*at) == session)
    }

    /// Folds `fill` into the book, its name's share and the session's losses.
    fn take(&mut self, fill: Fill) {
        self.book = std::mem::take(&mut self.book).combine(Book::of(&fill));
        let name = self.names.remove(fill.symbol()).unwrap_or_default();
        self.names
            .insert(fill.symbol().clone(), name.combine(Book::of(&fill)));
        match &mut self.losses {
            Some((_, Ok(losses))) => losses.take(&fill),
            Some((_, Err(_))) | None => {}
        }
        self.fills.push(fill);
    }

    /// Each marked session's return from the previous session's last mark, or `opening` before the first, to its own
    /// last mark.
    pub fn session_returns(&self, opening: Cash) -> Result<Series, SeriesRefusal> {
        session_returns(&self.marks, opening)
    }

    /// Closes the replay: orders still pending are recorded unfilled at the end of data.
    pub fn finish(mut self) -> Self {
        if let Some(at) = self.reached {
            self.unfilled
                .extend(self.pending.drain(..).map(|order| Unfilled {
                    order,
                    at,
                    cause: UnfilledCause::EndOfData,
                }));
        }
        self
    }
}

/// The worth a session at `at` opened with: the previous session's last mark, or this session's first before any.
fn session_opening(
    marks: &BTreeMap<DateTime<Utc>, Result<Cash, ValuationRefusal>>,
    at: DateTime<Utc>,
) -> Result<Cash, ValuationRefusal> {
    let (start, _) = SessionDate::at(at).bounds();
    marks
        .range(..start)
        .next_back()
        .or_else(|| marks.range(start..).next())
        .map(|(_, mark)| mark.clone())
        .expect("the decision at `at` is marked before its session's opening is read")
}

/// Unmeasured where either end of a session went unpriced or its start was worth nothing or less.
fn session_returns(
    marks: &BTreeMap<DateTime<Utc>, Result<Cash, ValuationRefusal>>,
    opening: Cash,
) -> Result<Series, SeriesRefusal> {
    let mut ends: BTreeMap<SessionDate, Option<Cash>> = BTreeMap::new();
    for (at, mark) in marks {
        ends.insert(SessionDate::at(*at), mark.as_ref().ok().copied());
    }
    let mut start = Some(opening);
    Series::new(ends.into_iter().map(|(session, end)| {
        let reading = match (start, end) {
            (Some(start), Some(end)) => (start.units() > 0)
                .then(|| (end.units() - start.units()) as f64 / start.units() as f64),
            (None, Some(_)) | (Some(_), None) | (None, None) => None,
        };
        start = end;
        (session, reading)
    }))
}

impl<S: Strategy> Replayer<S> {
    pub fn new(strategy: S, fill_model: FillModel, decision: BarInterval) -> Self {
        Self {
            strategy,
            fill_model,
            decision,
            controls: Controls::Unrestrained,
        }
    }

    /// A replayer under `controls`, refused limits on a daily decision or with a flat window no decision falls in.
    pub fn controlled(
        strategy: S,
        fill_model: FillModel,
        decision: BarInterval,
        controls: Controls,
    ) -> Result<Self, ControlsRefusal> {
        // An intraday bar's length, read off the bar's own end rule.
        let interval = decision.ends(DateTime::UNIX_EPOCH) - DateTime::UNIX_EPOCH;
        match (&controls, decision) {
            (Controls::Restrained(_), BarInterval::OneDay) => Err(ControlsRefusal::DailyDecision),
            (Controls::Restrained(restraint), BarInterval::OneMinute | BarInterval::FiveMinute)
                if restraint.limits.flat_before_close() < interval =>
            {
                Err(ControlsRefusal::WindowShorterThanDecision {
                    flat_before_close: restraint.limits.flat_before_close(),
                    decision,
                })
            }
            (Controls::Restrained(_), BarInterval::OneMinute | BarInterval::FiveMinute)
            | (Controls::Unrestrained, _) => Ok(Self {
                strategy,
                fill_model,
                decision,
                controls,
            }),
        }
    }

    pub fn controls(&self) -> &Controls {
        &self.controls
    }

    pub fn fill_model(&self) -> FillModel {
        self.fill_model
    }

    pub fn decision(&self) -> BarInterval {
        self.decision
    }

    /// Replays `bars` from where `replay` stopped, grouped by the instant each ends; refused, unchanged, when a bar
    /// ends no later than what was already replayed.
    pub fn act(
        &self,
        replay: Replay,
        bars: impl IntoIterator<Item = TradeBar>,
    ) -> Result<Replay, ReplayRefusal> {
        // Keyed per series and instant, so a repeated bar counts once and a conflicting one cannot pick the fill.
        let mut distinct: BTreeMap<(DateTime<Utc>, Symbol, BarInterval), TradeBar> =
            BTreeMap::new();
        for bar in bars {
            let key = (
                bar.interval().ends(bar.timestamp()),
                bar.symbol().clone(),
                bar.interval(),
            );
            match distinct.get(&key) {
                Some(kept) if kept != &bar => {
                    return Err(ReplayRefusal::Conflicting {
                        symbol: key.1,
                        interval: key.2,
                        ends: key.0,
                    });
                }
                Some(_) => {}
                None => {
                    distinct.insert(key, bar);
                }
            }
        }
        let mut stretch: BTreeMap<DateTime<Utc>, Vec<TradeBar>> = BTreeMap::new();
        for ((ends, _, _), bar) in distinct {
            stretch.entry(ends).or_default().push(bar);
        }
        if let (Some(reached), Some(&ends)) = (replay.reached, stretch.keys().next())
            && ends <= reached
        {
            return Err(ReplayRefusal::OutOfOrder { ends, reached });
        }
        Ok(stretch
            .into_iter()
            .fold(replay, |replay, (ends, bars)| self.step(replay, ends, bars)))
    }

    /// Runs each backstop this step crosses; then, when a decision bar closes here, fills the pending orders at these
    /// bars' opens, folds the bars in and decides, unless the session's backstop has run.
    fn step(&self, mut replay: Replay, ends: DateTime<Utc>, bars: Vec<TradeBar>) -> Replay {
        match &self.controls {
            Controls::Unrestrained => {}
            Controls::Restrained(restraint) => {
                for close in restraint.backstops_crossed(replay.reached, ends) {
                    replay = self.flatten(replay, close);
                }
            }
        }
        let decides = bars.iter().any(|bar| bar.interval() == self.decision);
        let pending = if decides {
            std::mem::take(&mut replay.pending)
        } else {
            Vec::new()
        };
        let mut unclosed = Unclosed::default();
        let session = SessionDate::at(ends);
        let opened = matches!(&replay.losses, Some((opened, Ok(_))) if *opened == session);
        let restrained = match &self.controls {
            Controls::Unrestrained => false,
            Controls::Restrained(_) => true,
        };
        // Before this step's bars fold in, so a position is marked at the closes before the session.
        if decides && restrained && !opened {
            let state = &replay.state;
            let losses = NameLosses::open(&replay.book, |symbol| {
                state.last_price(symbol, self.decision)
            });
            replay.losses = Some((session, losses));
        }
        for order in pending {
            if unclosed.holds(&order) {
                let held = OrderGuarded::new(&order, GuardCause::Unclosed);
                replay.held.push((ends, held));
                continue;
            }
            let opening = bars
                .iter()
                .find(|bar| bar.symbol() == order.symbol() && bar.interval() == self.decision);
            let filled = self.fill(&replay.book, order.clone(), opening, ends);
            unclosed.record(&order, filled.is_ok());
            match filled {
                Ok(fill) => replay.take(fill),
                Err(unfilled) => replay.unfilled.push(unfilled),
            }
        }
        replay.state = replay.state.combine(concatenate(
            bars.into_iter()
                .map(MarketEvent::Trades)
                .chain([MarketEvent::Clock(ends)])
                .map(MarketState::of),
        ));
        replay.reached = Some(ends);
        if decides {
            let state = &replay.state;
            let mark = replay
                .book
                .value(|symbol| state.last_price(symbol, self.decision));
            replay.marks.insert(ends, mark);
            let name_marks = replay
                .names
                .iter()
                .map(|(symbol, name)| {
                    let mark = name.value(|symbol| state.last_price(symbol, self.decision));
                    (symbol.clone(), mark)
                })
                .collect();
            replay.name_marks.insert(ends, name_marks);
            if replay.flattened_in(session) {
                return replay;
            }
            let wanted = self.strategy.decide(state, &replay.book);
            replay.pending = match &self.controls {
                Controls::Unrestrained => orders(&replay.book, &wanted),
                Controls::Restrained(restraint) => {
                    let price = |symbol: &Symbol| {
                        state.fresh_price(symbol, self.decision, ends, restraint.stale_after)
                    };
                    let (_, losses) = replay
                        .losses
                        .as_mut()
                        .expect("a deciding step opens its session's losses");
                    if let Ok(losses) = losses {
                        losses.bar(&restraint.limits, price);
                    }
                    let read = restraint.read_of(
                        wanted
                            .holdings()
                            .keys()
                            .chain(replay.book.positions().keys()),
                    );
                    let halted = BTreeMap::new();
                    let venue = Venue::Read {
                        tradability: &read,
                        halted: &halted,
                    };
                    let solution = session_opening(&replay.marks, ends).and_then(|opening| {
                        formulate(
                            &restraint.limits,
                            restraint.calendar.phase_at(ends),
                            opening,
                            &replay.book,
                            losses.as_ref(),
                            price,
                            wanted,
                            &venue,
                        )
                        .map(|problem| Solver::Quadratic.solve(&problem))
                    });
                    match solution {
                        Ok(solution) => {
                            replay.restraints.insert(ends, Ok(solution.cuts().to_vec()));
                            let wanted = orders(&replay.book, solution.target());
                            let tradability = restraint.tradability_of(&wanted);
                            let guarded = guard(
                                &replay.book,
                                solution.target(),
                                &tradability,
                                restraint.limits.per_name(),
                                price,
                            );
                            replay
                                .held
                                .extend(guarded.held().iter().cloned().map(|held| (ends, held)));
                            guarded.passed().to_vec()
                        }
                        Err(refusal) => {
                            replay.restraints.insert(ends, Err(refusal));
                            Vec::new()
                        }
                    }
                }
            };
        }
        replay
    }

    fn fill(
        &self,
        book: &Book,
        order: Order,
        opening: Option<&TradeBar>,
        at: DateTime<Utc>,
    ) -> Result<Fill, Unfilled> {
        let Some(bar) = opening else {
            return Err(Unfilled {
                order,
                at,
                cause: UnfilledCause::NoBar,
            });
        };
        let Some(price) = opening_price(bar) else {
            return Err(Unfilled {
                order,
                at,
                cause: UnfilledCause::NoPrice,
            });
        };
        self.fill_at(book, order, price, bar.timestamp(), at)
    }

    /// Closes every position the book holds at the backstop before `close`, at each name's last price before it, as
    /// the trader's close request does live: orders pending then are canceled by it, and a short is covered whatever
    /// cash the book holds, since the broker covers it on the account's margin.
    fn flatten(&self, mut replay: Replay, close: DateTime<Utc>) -> Replay {
        let at = backstop_at(close);
        let cause = backstop_due(
            &Standing::Trading,
            replay.flattened_in(SessionDate::at(at)),
            close,
            at,
        )
        .expect("a trading session's backstop falls due at its own instant");
        replay
            .unfilled
            .extend(replay.pending.drain(..).map(|order| Unfilled {
                order,
                at,
                cause: UnfilledCause::Flattened,
            }));
        let closing: Vec<(Order, Option<Price>)> = orders(&replay.book, &Target::default())
            .into_iter()
            .map(|order| {
                let price = replay.state.last_price(order.symbol(), self.decision);
                (order, price)
            })
            .collect();
        for (order, price) in closing {
            let filled = match price {
                Some(price) => Ok(self.priced(&order, price, at)),
                None => Err(Unfilled {
                    order,
                    at,
                    cause: UnfilledCause::NoPrice,
                }),
            };
            match filled {
                Ok(fill) => replay.take(fill),
                Err(unfilled) => replay.unfilled.push(unfilled),
            }
        }
        let reading = match replay.book.positions().len() {
            0 => FlatReading::Flat,
            positions => FlatReading::Held { positions },
        };
        let flattened = BookFlattened::new(cause, NonZeroU32::MIN, reading);
        replay.flattened.push((at, flattened));
        replay
    }

    /// Fills `order` at `price`, stamped `timestamp`, unless a buy needs more cash than `book` holds.
    fn fill_at(
        &self,
        book: &Book,
        order: Order,
        price: Price,
        timestamp: DateTime<Utc>,
        at: DateTime<Utc>,
    ) -> Result<Fill, Unfilled> {
        let fill = self.priced(&order, price, timestamp);
        match order.side() {
            Side::Buy => {
                let needed = fill.notional().plus(fill.cost());
                let held = book.cash();
                if i128::try_from(needed.units()).map_or(true, |units| units > held.units()) {
                    return Err(Unfilled {
                        order,
                        at,
                        cause: UnfilledCause::InsufficientCash { needed, held },
                    });
                }
            }
            Side::Sell => {}
        }
        Ok(fill)
    }

    /// `order` filled whole at `price`, stamped `timestamp` and charged the fill model's cost, whatever cash it needs.
    fn priced(&self, order: &Order, price: Price, timestamp: DateTime<Utc>) -> Fill {
        let cost = self
            .fill_model
            .charge(DollarVolume::of(price, order.shares()));
        Fill::new(
            timestamp,
            order.symbol().clone(),
            order.side(),
            order.shares(),
            price,
            cost,
        )
        .expect("a charge is at most its notional")
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, TimeDelta};
    use proptest::prelude::*;
    use proptest::strategy::Strategy as _;

    use super::*;
    use crate::common::book::Position;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::trade_bars::{HighLow, OpenClose, TradeSums};
    use crate::common::market::{Price, Shares, StampedPrice, TradeCount};
    use crate::common::strategy::Strategy;
    use crate::common::strategy::{Holding, Target};
    use crate::common::time::SessionDate;

    /// Wants `shares` of each named symbol, whatever it has seen.
    struct Hold(Vec<(&'static str, u64)>);

    impl Strategy for Hold {
        fn decide(&self, _: &MarketState, _: &Book) -> Target {
            Target::new(
                self.0
                    .iter()
                    .map(|(raw, shares)| (symbol(raw), Shares::whole(*shares).unwrap()))
                    .collect(),
            )
        }
    }

    /// Wants 2 shares of AAPL short, whatever it has seen.
    struct Short;

    impl Strategy for Short {
        fn decide(&self, _: &MarketState, _: &Book) -> Target {
            Target::new(BTreeMap::from([(
                symbol("AAPL"),
                Holding::short(Shares::whole(2).unwrap()).unwrap(),
            )]))
        }
    }

    /// Holds one share of AAPL while its last daily close is an even number of ticks, so each decision reads state.
    struct Even;

    impl Strategy for Even {
        fn decide(&self, state: &MarketState, _: &Book) -> Target {
            let even = state
                .last_price(&symbol("AAPL"), BarInterval::OneDay)
                .is_some_and(|price| price.ticks() % 2 == 0);
            Target::new(BTreeMap::from([(
                symbol("AAPL"),
                Shares::whole(u64::from(even)).unwrap(),
            )]))
        }
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn dollars(units: u128) -> DollarVolume {
        DollarVolume::from_units(units * 1_000_000_000_000)
    }

    fn cash(whole: i128) -> Cash {
        Cash::from_units(whole * 1_000_000_000_000)
    }

    fn day(day: i64) -> DateTime<Utc> {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 9, 21).unwrap())
            .plus_calendar_days(day)
            .regular_close()
    }

    /// `raw`'s trade bar at `timestamp`, opening at the bar's start and closing a second before its end.
    fn bar(
        raw: &str,
        interval: BarInterval,
        timestamp: DateTime<Utc>,
        open: i64,
        close: i64,
    ) -> TradeBar {
        let (open, close) = (
            Price::from_ticks(open).unwrap(),
            Price::from_ticks(close).unwrap(),
        );
        let ends = interval.ends(timestamp);
        let opened = match interval {
            BarInterval::OneMinute | BarInterval::FiveMinute => timestamp,
            BarInterval::OneDay => ends - TimeDelta::minutes(390),
        };
        let shares = Shares::whole(100).unwrap();
        TradeBar::new(
            symbol(raw),
            interval,
            timestamp,
            TradeSums::new(
                TradeTotals::new(TradeCount::new(1), shares, DollarVolume::of(close, shares)),
                Some(
                    OpenClose::new(
                        StampedPrice::new(opened, open),
                        StampedPrice::new(ends - TimeDelta::seconds(1), close),
                    )
                    .unwrap(),
                ),
                Some(HighLow::new(open.max(close), open.min(close)).unwrap()),
            ),
        )
        .unwrap()
    }

    /// AAPL's trade bar for the minute at `timestamp`, opening and closing at the `(open, close)` ticks, or holding
    /// only unpriced prints.
    fn trade_bar(timestamp: DateTime<Utc>, ticks: Option<(i64, i64)>) -> TradeBar {
        let shares = Shares::whole(100).unwrap();
        let priced = ticks.map(|(open, close)| {
            let (open, close) = (
                Price::from_ticks(open).unwrap(),
                Price::from_ticks(close).unwrap(),
            );
            let stamp =
                |price, seconds| StampedPrice::new(timestamp + TimeDelta::seconds(seconds), price);
            (
                OpenClose::new(stamp(open, 1), stamp(close, 59)).unwrap(),
                HighLow::new(open.max(close), open.min(close)).unwrap(),
                DollarVolume::of(close, shares),
            )
        });
        let totals = TradeTotals::new(
            TradeCount::new(1),
            shares,
            priced.map_or(DollarVolume::from_units(0), |(_, _, dollars)| dollars),
        );
        TradeBar::new(
            symbol("AAPL"),
            BarInterval::OneMinute,
            timestamp,
            TradeSums::new(
                totals,
                priced.map(|(open_close, _, _)| open_close),
                priced.map(|(_, high_low, _)| high_low),
            ),
        )
        .unwrap()
    }

    fn daily(raw: &str, index: i64, open: i64, close: i64) -> TradeBar {
        bar(raw, BarInterval::OneDay, day(index), open, close)
    }

    fn free() -> FillModel {
        FillModel::new(FillStyle::Aggressive, BasisPoints::new(0.0).unwrap()).unwrap()
    }

    fn replayer<S: Strategy>(strategy: S) -> Replayer<S> {
        Replayer::new(strategy, free(), BarInterval::OneDay)
    }

    /// Monday 2026-09-21, `minutes` before its 16:00 Eastern close.
    fn before_close(minutes: i64) -> DateTime<Utc> {
        day(0) - TimeDelta::minutes(minutes)
    }

    /// $1,000 on every dollar limit, flat for the last 15 minutes of a 09:30 to 16:00 Monday.
    fn restraint(tradability: BTreeMap<Symbol, Tradability>) -> Controls {
        restraint_within(TimeDelta::minutes(15), tradability)
    }

    /// `restraint` going flat `flat_before_close` before the close.
    fn restraint_within(
        flat_before_close: TimeDelta,
        tradability: BTreeMap<Symbol, Tradability>,
    ) -> Controls {
        restraint_stale(flat_before_close, tradability, TimeDelta::minutes(2))
    }

    /// `restraint_within`, a close set more than `stale_after` before a decision pricing nothing.
    fn restraint_stale(
        flat_before_close: TimeDelta,
        tradability: BTreeMap<Symbol, Tradability>,
        stale_after: TimeDelta,
    ) -> Controls {
        restraint_losing(flat_before_close, tradability, stale_after, cash(1_000))
    }

    /// `restraint_stale` barring a name once it loses `per_name_loss` in the session.
    fn restraint_losing(
        flat_before_close: TimeDelta,
        tradability: BTreeMap<Symbol, Tradability>,
        stale_after: TimeDelta,
        per_name_loss: Cash,
    ) -> Controls {
        let monday = SessionDate::at(day(0));
        let session = crate::common::time::calendar::TradingSession::new(
            monday,
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        )
        .unwrap();
        let calendar = TradingCalendar::new(
            vec![session],
            crate::common::time::SessionRange::new(monday, monday).unwrap(),
        )
        .unwrap();
        let limits = Limits::new(
            cash(1_000),
            cash(1_000),
            cash(1_000),
            per_name_loss,
            flat_before_close,
        )
        .unwrap();
        Controls::Restrained(Restraint::new(
            limits,
            calendar,
            tradability,
            Staleness::new(stale_after).unwrap(),
        ))
    }

    /// One share of AAPL wanted at a minute bar's close and filled at the next one's open.
    fn one_minute_of(controls: Controls, minutes_before_close: i64) -> Replay {
        let replayer = Replayer::controlled(
            Hold(vec![("AAPL", 1)]),
            free(),
            BarInterval::OneMinute,
            controls,
        )
        .unwrap();
        let first = before_close(minutes_before_close);
        let bars = [
            bar("AAPL", BarInterval::OneMinute, first, 1000, 1000),
            bar(
                "AAPL",
                BarInterval::OneMinute,
                first + TimeDelta::minutes(1),
                1000,
                1000,
            ),
        ];
        replayer
            .act(Replay::open(Book::funded(cash(100))), bars)
            .unwrap()
            .finish()
    }

    /// Risk prices a wanted name only off a close no older than the restraint's staleness, as the live trader does: a
    /// decision five minutes after AAPL last printed holds it at zero under two minutes and sizes it under ten.
    #[test]
    fn test_a_stale_close_prices_nothing_under_restraint() {
        let at = before_close(120);
        let decided = at + TimeDelta::minutes(6);
        for (stale_after, stale) in [
            (TimeDelta::minutes(2), true),
            (TimeDelta::minutes(10), false),
        ] {
            let replayer = Replayer::controlled(
                Hold(vec![("AAPL", 1)]),
                free(),
                BarInterval::OneMinute,
                restraint_stale(TimeDelta::minutes(15), BTreeMap::new(), stale_after),
            )
            .unwrap();
            let bars = [
                bar("AAPL", BarInterval::OneMinute, at, 1000, 1000),
                bar(
                    "MSFT",
                    BarInterval::OneMinute,
                    at + TimeDelta::minutes(5),
                    1000,
                    1000,
                ),
            ];
            let replay = replayer
                .act(Replay::open(Book::funded(cash(100))), bars)
                .unwrap()
                .finish();
            assert_eq!(
                replay.restraints().keys().copied().collect::<Vec<_>>(),
                [at + TimeDelta::minutes(1), decided],
                "{stale_after}"
            );
            assert_eq!(
                replay.restraints()[&decided],
                Ok(match stale {
                    true => vec![Cut::Unpriced {
                        symbol: symbol("AAPL"),
                        wanted: Shares::from_units(1_000_000).into(),
                    }],
                    false => Vec::new(),
                }),
                "{stale_after}"
            );
        }
    }

    /// AAPL bought at $100 and marked at $94 loses $6, past a $5 limit: it is barred and sold, and stays flat when it
    /// recovers to $120, each later decision cutting it with the loss that barred it.
    #[test]
    fn test_a_restrained_replay_bars_a_name_past_its_loss_limit() {
        let replayer = Replayer::controlled(
            Hold(vec![("AAPL", 1)]),
            free(),
            BarInterval::OneMinute,
            restraint_losing(
                TimeDelta::minutes(15),
                BTreeMap::new(),
                TimeDelta::minutes(2),
                cash(5),
            ),
        )
        .unwrap();
        let first = before_close(120);
        let minute = |offset: i64, open: i64, close: i64| {
            bar(
                "AAPL",
                BarInterval::OneMinute,
                first + TimeDelta::minutes(offset),
                open,
                close,
            )
        };
        let bars = [
            minute(0, 100_000_000, 100_000_000),
            minute(1, 100_000_000, 94_000_000),
            minute(2, 94_000_000, 120_000_000),
            minute(3, 120_000_000, 120_000_000),
        ];
        let replay = replayer
            .act(Replay::open(Book::funded(cash(1_000))), bars)
            .unwrap()
            .finish();
        let barred = Ok(vec![Cut::PerNameLoss {
            symbol: symbol("AAPL"),
            wanted: Shares::whole(1).unwrap().into(),
            loss: cash(6),
        }]);
        let decisions: Vec<_> = (1..=4)
            .map(|offset| first + TimeDelta::minutes(offset))
            .collect();
        assert_eq!(
            replay.restraints().keys().copied().collect::<Vec<_>>(),
            decisions
        );
        assert_eq!(replay.restraints()[&decisions[0]], Ok(Vec::new()));
        for decided in &decisions[1..] {
            assert_eq!(replay.restraints()[decided], barred, "{decided}");
        }
        assert_eq!(
            replay
                .fills()
                .iter()
                .map(|fill| (fill.side(), fill.price().ticks()))
                .collect::<Vec<_>>(),
            [(Side::Buy, 100_000_000), (Side::Sell, 94_000_000)]
        );
        assert_eq!(replay.book(), &Book::funded(cash(994)));
    }

    /// A replay opening on one AAPL with no close before it cannot measure AAPL's loss at its first decision, yet sells
    /// it there inside the flat window; outside it, the first decision is refused for the missing close and the next,
    /// once a price has arrived, decides.
    #[test]
    fn test_an_opening_position_without_a_close_still_flattens_and_then_decides() {
        let held = Book::reported(
            cash(1_000),
            [(symbol("AAPL"), Position::from_units(1_000_000))],
        );
        let replay = |first: DateTime<Utc>| {
            let bars = (0..3).map(|offset| {
                bar(
                    "AAPL",
                    BarInterval::OneMinute,
                    first + TimeDelta::minutes(offset),
                    100_000_000,
                    100_000_000,
                )
            });
            Replayer::controlled(
                Hold(vec![("AAPL", 1)]),
                free(),
                BarInterval::OneMinute,
                restraint(BTreeMap::new()),
            )
            .unwrap()
            .act(Replay::open(held.clone()), bars)
            .unwrap()
            .finish()
        };
        let closing = replay(before_close(10));
        assert_eq!(closing.restraints().len(), 3);
        for cuts in closing.restraints().values() {
            assert!(
                matches!(cuts.as_deref(), Ok([Cut::OutsideTradingWindow { .. }])),
                "{cuts:?}"
            );
        }
        assert_eq!(
            closing
                .fills()
                .iter()
                .map(|fill| (fill.side(), fill.price().ticks()))
                .collect::<Vec<_>>(),
            [(Side::Sell, 100_000_000)]
        );
        let trading = replay(before_close(120));
        assert_eq!(
            trading.restraints().values().cloned().collect::<Vec<_>>(),
            [
                Err(ValuationRefusal::Unpriced {
                    symbol: symbol("AAPL")
                }),
                Ok(Vec::new()),
                Ok(Vec::new())
            ]
        );
        assert_eq!(trading.fills(), []);
    }

    /// AAPL barred on Monday for a $6 loss is bought again at Tuesday's first decision, as each session reopens its
    /// losses, and a $3 fall on Tuesday stays inside the $5 limit, since Monday's $6 is not carried into it.
    #[test]
    fn test_a_name_barred_in_one_session_trades_in_the_next() {
        let sessions: Vec<_> = (0..2)
            .map(|index| {
                crate::common::time::calendar::TradingSession::new(
                    SessionDate::at(day(index)),
                    chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                    chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
                )
                .unwrap()
            })
            .collect();
        let calendar = TradingCalendar::new(
            sessions,
            crate::common::time::SessionRange::new(
                SessionDate::at(day(0)),
                SessionDate::at(day(1)),
            )
            .unwrap(),
        )
        .unwrap();
        let limits = Limits::new(
            cash(1_000),
            cash(1_000),
            cash(1_000),
            cash(5),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let replayer = Replayer::controlled(
            Hold(vec![("AAPL", 1)]),
            free(),
            BarInterval::OneMinute,
            Controls::Restrained(Restraint::new(
                limits,
                calendar,
                BTreeMap::new(),
                Staleness::new(TimeDelta::minutes(2)).unwrap(),
            )),
        )
        .unwrap();
        let minute = |index: i64, offset: i64, open: i64, close: i64| {
            bar(
                "AAPL",
                BarInterval::OneMinute,
                day(index) - TimeDelta::minutes(120) + TimeDelta::minutes(offset),
                open,
                close,
            )
        };
        let bars = [
            minute(0, 0, 100_000_000, 100_000_000),
            minute(0, 1, 100_000_000, 94_000_000),
            minute(0, 2, 94_000_000, 94_000_000),
            minute(1, 0, 94_000_000, 94_000_000),
            minute(1, 1, 94_000_000, 91_000_000),
            minute(1, 2, 91_000_000, 91_000_000),
        ];
        let replay = replayer
            .act(Replay::open(Book::funded(cash(1_000))), bars)
            .unwrap()
            .finish();
        let tuesday = day(1) - TimeDelta::minutes(120);
        assert_eq!(
            replay
                .restraints()
                .range(tuesday..)
                .map(|(_, cuts)| cuts.clone())
                .collect::<Vec<_>>(),
            [Ok(Vec::new()), Ok(Vec::new()), Ok(Vec::new())]
        );
        assert_eq!(
            replay
                .fills()
                .iter()
                .map(|fill| (fill.side(), fill.price().ticks()))
                .collect::<Vec<_>>(),
            [
                (Side::Buy, 100_000_000),
                (Side::Sell, 94_000_000),
                (Side::Buy, 94_000_000)
            ]
        );
    }

    #[test]
    fn test_limits_are_refused_where_no_decision_falls_in_the_flat_window() {
        let refused = Replayer::controlled(
            Hold(vec![]),
            free(),
            BarInterval::OneDay,
            restraint(BTreeMap::new()),
        );
        assert_eq!(refused.err(), Some(ControlsRefusal::DailyDecision));
        let five_minute = Replayer::controlled(
            Hold(vec![]),
            free(),
            BarInterval::FiveMinute,
            restraint(BTreeMap::new()),
        );
        assert!(five_minute.is_ok());
        let exact = restraint_within(TimeDelta::minutes(5), BTreeMap::new());
        let exact = Replayer::controlled(Hold(vec![]), free(), BarInterval::FiveMinute, exact);
        assert!(exact.is_ok());
        let short = restraint_within(TimeDelta::minutes(4), BTreeMap::new());
        let refused = Replayer::controlled(Hold(vec![]), free(), BarInterval::FiveMinute, short);
        assert_eq!(
            refused.err(),
            Some(ControlsRefusal::WindowShorterThanDecision {
                flat_before_close: TimeDelta::minutes(4),
                decision: BarInterval::FiveMinute,
            })
        );
        let unrestrained = Replayer::controlled(
            Hold(vec![]),
            free(),
            BarInterval::OneDay,
            Controls::Unrestrained,
        );
        assert!(unrestrained.is_ok());
    }

    /// Mid-session the wanted share fills as it would unrestrained; inside the flat window risk empties the target.
    #[test]
    fn test_a_restrained_replay_goes_flat_before_the_close() {
        let midday = one_minute_of(restraint(BTreeMap::new()), 240);
        assert_eq!(midday.fills().len(), 1);
        assert_eq!(midday.restraints().values().next(), Some(&Ok(Vec::new())));
        let late = one_minute_of(restraint(BTreeMap::new()), 10);
        assert_eq!(late.fills().len(), 0);
        let cuts = late.restraints().values().next().unwrap().as_ref().unwrap();
        assert!(matches!(
            cuts.as_slice(),
            [Cut::OutsideTradingWindow { .. }]
        ));
        assert_eq!(one_minute_of(Controls::Unrestrained, 10).fills().len(), 1);
    }

    /// A share still held when a step crosses the backstop is sold at its last price two minutes before the close, as
    /// the trader's close request sells it live, and the session decides nothing after; an unrestrained replay has no
    /// calendar and so no backstop.
    #[test]
    fn test_a_restrained_replay_closes_what_it_holds_at_the_backstop() {
        let bars = [
            bar(
                "AAPL",
                BarInterval::OneMinute,
                before_close(120),
                1000,
                1000,
            ),
            bar(
                "AAPL",
                BarInterval::OneMinute,
                before_close(119),
                1000,
                1100,
            ),
            bar("MSFT", BarInterval::OneMinute, before_close(1), 1000, 1000),
        ];
        let replay = |controls: Controls| {
            Replayer::controlled(
                Hold(vec![("AAPL", 1)]),
                free(),
                BarInterval::OneMinute,
                controls,
            )
            .unwrap()
            .act(Replay::open(Book::funded(cash(100))), bars.clone())
            .unwrap()
            .finish()
        };
        let restrained = replay(restraint(BTreeMap::new()));
        assert_eq!(
            restrained.flattened(),
            [(
                before_close(2),
                BookFlattened::new(
                    crate::common::standing::FlattenCause::ClosingBackstop,
                    NonZeroU32::MIN,
                    FlatReading::Flat
                )
            )]
        );
        assert!(restrained.book().positions().is_empty());
        let sold = restrained.fills().last().unwrap();
        assert_eq!(
            (sold.side(), sold.filled_against(), sold.price()),
            (
                Side::Sell,
                before_close(2),
                Price::from_ticks(1100).unwrap()
            )
        );
        assert!(!restrained.restraints().contains_key(&day(0)));
        let unrestrained = replay(Controls::Unrestrained);
        assert!(unrestrained.flattened().is_empty());
        assert!(!unrestrained.book().positions().is_empty());
    }

    /// Monday to Wednesday's backstops each run once however the stretch is cut, a cut landing on a backstop leaving it
    /// to the step after, and Tuesday's runs though no step ends inside it.
    #[test]
    fn test_each_backstop_is_crossed_once_however_the_stream_is_cut() {
        let days: Vec<SessionDate> = (0..3).map(|offset| SessionDate::at(day(offset))).collect();
        let sessions = days
            .iter()
            .map(|date| {
                crate::common::time::calendar::TradingSession::new(
                    *date,
                    chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                    chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
                )
                .unwrap()
            })
            .collect();
        let calendar =
            TradingCalendar::new(sessions, SessionRange::new(days[0], days[2]).unwrap()).unwrap();
        let limits = Limits::new(
            cash(1_000),
            cash(1_000),
            cash(1_000),
            cash(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let restraint = Restraint::new(
            limits,
            calendar,
            BTreeMap::new(),
            Staleness::new(TimeDelta::minutes(2)).unwrap(),
        );
        let backstop = |offset: i64| day(offset) - TimeDelta::minutes(2);
        let crossed = |cuts: &[DateTime<Utc>]| {
            let mut reached = None;
            let mut closes = Vec::new();
            for &ends in cuts {
                closes.extend(restraint.backstops_crossed(reached, ends));
                reached = Some(ends);
            }
            closes
        };
        let whole = [day(0), day(1), day(2)];
        let ends = day(2) + TimeDelta::minutes(1);
        assert_eq!(crossed(&[ends]), [day(2)]);
        assert_eq!(crossed(&[day(0) - TimeDelta::hours(6), ends]), whole);
        assert_eq!(
            crossed(&[backstop(0) - TimeDelta::minutes(1), backstop(0), ends]),
            whole
        );
        assert_eq!(
            restraint.backstops_crossed(Some(backstop(0)), backstop(0) + TimeDelta::seconds(1)),
            [day(0)]
        );
        assert_eq!(
            restraint.backstops_crossed(
                Some(day(0) - TimeDelta::minutes(1)),
                day(2) - TimeDelta::hours(1)
            ),
            [day(1)]
        );
    }

    /// The solve cuts the untradable buy at each decision, as the trader's does, so the guard has nothing to hold.
    #[test]
    fn test_a_restrained_replay_cuts_an_untradable_name_in_the_solve() {
        let untradable = BTreeMap::from([(symbol("AAPL"), Tradability::Untradable)]);
        let replay = one_minute_of(restraint(untradable), 240);
        assert_eq!(replay.fills().len(), 0);
        assert!(replay.held().is_empty());
        let untraded: Vec<_> = replay
            .restraints()
            .iter()
            .filter(|(_, cuts)| match cuts.as_deref() {
                Ok([Cut::Untraded { symbol, .. }]) => symbol.as_str() == "AAPL",
                Ok(_) | Err(_) => false,
            })
            .map(|(at, _)| *at)
            .collect();
        assert_eq!(untraded, [before_close(239), before_close(238)]);
    }

    /// A session opens at the previous session's last mark, and the first session at its own first mark.
    #[test]
    fn test_a_session_opens_at_the_last_mark_before_it() {
        let units = |units: i128| Ok(Cash::from_units(units));
        let marks = BTreeMap::from([
            (day(0) - TimeDelta::hours(5), units(100)),
            (day(0) - TimeDelta::hours(1), units(90)),
            (day(1) - TimeDelta::hours(5), units(80)),
        ]);
        assert_eq!(
            session_opening(&marks, day(0) - TimeDelta::hours(1)),
            units(100)
        );
        assert_eq!(
            session_opening(&marks, day(1) - TimeDelta::hours(5)),
            units(90)
        );
    }

    /// A session runs from the last mark before it to its own last; an unpriced end leaves it and the next session
    /// unmeasured, and so does a start worth nothing or less.
    #[test]
    fn test_a_session_returns_from_the_last_mark_before_it() {
        let unpriced = || {
            Err(ValuationRefusal::Unpriced {
                symbol: symbol("AAPL"),
            })
        };
        let units = |units: i128| Ok(Cash::from_units(units));
        let marks = BTreeMap::from([
            (day(0) - TimeDelta::hours(2), units(105_000_000_000_000)),
            (day(0), units(110_000_000_000_000)),
            (day(1), unpriced()),
            (day(2), units(121_000_000_000_000)),
            (day(3), units(133_100_000_000_000)),
            (day(4), units(0)),
            (day(5), units(5_000_000_000_000)),
        ]);
        let returns = session_returns(&marks, cash(100)).unwrap();
        let readings: Vec<_> = returns.readings().values().copied().collect();
        assert_eq!(
            readings,
            [Some(0.1), None, None, Some(0.1), Some(-1.0), None]
        );
        let sessions: Vec<_> = returns.readings().keys().copied().collect();
        assert_eq!(
            sessions,
            (0..6)
                .map(|offset| SessionDate::at(day(offset)))
                .collect::<Vec<_>>()
        );
    }

    /// A 10bp spread charges 5bp a crossing, rounded up to the next unit.
    #[test]
    fn test_a_crossing_charges_half_the_quoted_spread() {
        let model = FillModel::new(FillStyle::Aggressive, BasisPoints::new(10.0).unwrap()).unwrap();
        assert_eq!(model.charge(dollars(10_000)), dollars(5));
        assert_eq!(
            model.charge(DollarVolume::from_units(1)),
            DollarVolume::from_units(1)
        );
        assert_eq!(
            model.charge(DollarVolume::from_units(0)),
            DollarVolume::from_units(0)
        );
        // A twentieth of a grid step still charges one step rather than rounding to free.
        let tiny =
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(0.00001).unwrap()).unwrap();
        assert_eq!(
            tiny.charge(DollarVolume::from_units(100_000_000)),
            DollarVolume::from_units(1)
        );
        assert_eq!(
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(1e30).unwrap()),
            Err(CostRefusal::Unrepresentable {
                quoted_spread: BasisPoints::new(1e30).unwrap(),
                names: NonZeroU32::MIN,
            })
        );
        assert_eq!(
            FillModel::new(FillStyle::Passive, BasisPoints::new(10.0).unwrap()),
            Err(CostRefusal::FillRateUnmeasured {
                style: FillStyle::Passive,
                quoted_spread: BasisPoints::new(10.0).unwrap(),
            })
        );
    }

    #[test]
    fn test_a_position_over_trade_bars_at_one_price_marks_down_by_exactly_its_charge() {
        let charged =
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(10.0).unwrap()).unwrap();
        let replayer = Replayer::new(Hold(vec![("AAPL", 1)]), charged, BarInterval::OneMinute);
        let opening = cash(1_000);
        let bars = (0..3)
            .map(|minute| trade_bar(before_close(30 - minute), Some((100_000_000, 100_000_000))));
        let replay = replayer
            .act(Replay::open(Book::funded(opening)), bars)
            .unwrap();
        assert_eq!(replay.fills().len(), 1);
        let fill = &replay.fills()[0];
        assert_eq!(fill.price(), Price::from_ticks(100_000_000).unwrap());
        // $100.00 bought at 10bp round trip: half of it, 5bp, is $0.05 charged on the one crossing.
        assert_eq!(fill.cost(), DollarVolume::from_units(50_000_000_000));
        let (_, last) = replay.marks().last_key_value().unwrap();
        assert_eq!(
            last.as_ref().unwrap().units(),
            opening.units() - 50_000_000_000
        );
    }

    #[test]
    fn test_a_decision_over_trade_bars_fills_at_the_next_bars_opening_print() {
        let replayer = Replayer::new(Hold(vec![("AAPL", 1)]), free(), BarInterval::OneMinute);
        let bars = [
            trade_bar(before_close(30), Some((100_000_000, 101_000_000))),
            trade_bar(before_close(29), Some((102_000_000, 103_000_000))),
        ];
        let replay = replayer
            .act(Replay::open(Book::funded(cash(1_000))), bars)
            .unwrap();
        assert_eq!(replay.fills().len(), 1);
        assert_eq!(
            replay.fills()[0].price(),
            Price::from_ticks(102_000_000).unwrap()
        );
    }

    #[test]
    fn test_a_trade_bar_without_a_priced_print_leaves_the_order_unfilled_for_want_of_a_price() {
        let replayer = Replayer::new(Hold(vec![("AAPL", 1)]), free(), BarInterval::OneMinute);
        let bars = [
            trade_bar(before_close(30), Some((100_000_000, 100_000_000))),
            trade_bar(before_close(29), None),
        ];
        let replay = replayer
            .act(Replay::open(Book::funded(cash(1_000))), bars)
            .unwrap();
        assert!(replay.fills().is_empty());
        assert_eq!(replay.unfilled().len(), 1);
        assert_eq!(replay.unfilled()[0].cause(), &UnfilledCause::NoPrice);
        assert_eq!(replay.unfilled()[0].at(), before_close(28));
    }

    /// Decided on day 0's close, filled at day 1's open, and marked to each close before that close's orders fill.
    #[test]
    fn test_a_decision_fills_at_the_next_open() {
        let replay = replayer(Hold(vec![("AAPL", 1)]))
            .act(
                Replay::open(Book::funded(cash(100))),
                [
                    daily("AAPL", 0, 10_000_000, 11_000_000),
                    daily("AAPL", 1, 12_000_000, 13_000_000),
                ],
            )
            .unwrap();
        let fills: Vec<_> = replay
            .fills()
            .iter()
            .map(|fill| (fill.filled_against(), fill.side(), fill.price().ticks()))
            .collect();
        assert_eq!(fills, [(day(1), Side::Buy, 12_000_000)]);
        let marks: Vec<_> = replay
            .marks()
            .iter()
            .map(|(at, mark)| (*at, mark.clone()))
            .collect();
        let cash = |whole: i128| Ok(Cash::from_units(whole * 1_000_000_000_000));
        assert_eq!(marks, [(day(0), cash(100)), (day(1), cash(100 - 12 + 13))]);
        assert!(replay.unfilled().is_empty());
    }

    /// A short target sells into a book holding nothing, leaving it 2 short at day 1's open of $12 and marked at its
    /// close of $13.
    #[test]
    fn test_a_short_target_takes_the_book_below_zero() {
        let replay = replayer(Short)
            .act(
                Replay::open(Book::funded(cash(100))),
                [
                    daily("AAPL", 0, 10_000_000, 11_000_000),
                    daily("AAPL", 1, 12_000_000, 13_000_000),
                ],
            )
            .unwrap();
        let fills: Vec<_> = replay
            .fills()
            .iter()
            .map(|fill| (fill.filled_against(), fill.side(), fill.shares()))
            .collect();
        assert_eq!(fills, [(day(1), Side::Sell, Shares::whole(2).unwrap())]);
        assert_eq!(
            replay.book().position(&symbol("AAPL")),
            Position::from_units(-2_000_000)
        );
        let marks: Vec<_> = replay.marks().values().cloned().collect();
        let cash = |whole: i128| Ok(Cash::from_units(whole * 1_000_000_000_000));
        assert_eq!(marks, [cash(100), cash(100 + 24 - 26)]);
    }

    /// A minute strategy decides on each minute's close and fills at the next minute's open.
    #[test]
    fn test_an_intraday_decision_fills_at_the_next_bar() {
        let open: DateTime<Utc> = "2026-09-21T13:30:00Z".parse().unwrap();
        let minute = |index: i64, price: i64| {
            bar(
                "AAPL",
                BarInterval::OneMinute,
                open + TimeDelta::minutes(index),
                price,
                price,
            )
        };
        let replay = Replayer::new(Hold(vec![("AAPL", 1)]), free(), BarInterval::OneMinute)
            .act(
                Replay::open(Book::funded(cash(100))),
                [
                    minute(0, 10_000_000),
                    minute(1, 11_000_000),
                    daily("AAPL", 0, 9_000_000, 9_000_000),
                ],
            )
            .unwrap();
        let fills: Vec<_> = replay
            .fills()
            .iter()
            .map(|fill| (fill.filled_against(), fill.price().ticks()))
            .collect();
        assert_eq!(fills, [(open + TimeDelta::minutes(1), 11_000_000)]);
        assert_eq!(
            replay.marks().keys().copied().collect::<Vec<_>>(),
            [open + TimeDelta::minutes(1), open + TimeDelta::minutes(2)]
        );
    }

    /// A daily decision waits through the next session's minute bars and fills at its daily open.
    #[test]
    fn test_a_daily_decision_fills_past_bars_of_another_interval() {
        let minute = bar(
            "AAPL",
            BarInterval::OneMinute,
            "2026-09-22T13:30:00Z".parse().unwrap(),
            1,
            1,
        );
        let replay = replayer(Hold(vec![("AAPL", 1)]))
            .act(
                Replay::open(Book::funded(cash(100))),
                [
                    daily("AAPL", 0, 10_000_000, 10_000_000),
                    minute,
                    daily("AAPL", 1, 12_000_000, 12_000_000),
                ],
            )
            .unwrap();
        let fills: Vec<_> = replay
            .fills()
            .iter()
            .map(|fill| (fill.filled_against(), fill.price().ticks()))
            .collect();
        assert_eq!(fills, [(day(1), 12_000_000)]);
        assert!(replay.unfilled().is_empty());
    }

    #[test]
    fn test_an_order_without_a_bar_or_cash_goes_unfilled_with_its_cause() {
        let replay = replayer(Hold(vec![("AAPL", 1), ("MSFT", 50)]))
            .act(
                Replay::open(Book::funded(cash(100))),
                [
                    daily("AAPL", 0, 10_000_000, 10_000_000),
                    daily("MSFT", 0, 10_000_000, 10_000_000),
                    daily("MSFT", 1, 10_000_000, 10_000_000),
                ],
            )
            .unwrap()
            .finish();
        let causes: Vec<_> = replay
            .unfilled()
            .iter()
            .map(|unfilled| {
                (
                    unfilled.order().symbol().as_str(),
                    unfilled.at(),
                    unfilled.cause().clone(),
                )
            })
            .collect();
        assert_eq!(
            causes,
            [
                ("AAPL", day(1), UnfilledCause::NoBar),
                (
                    "MSFT",
                    day(1),
                    UnfilledCause::InsufficientCash {
                        needed: dollars(500),
                        held: Cash::from_units(100 * 1_000_000_000_000),
                    }
                ),
                ("AAPL", day(1), UnfilledCause::EndOfData),
                ("MSFT", day(1), UnfilledCause::EndOfData),
            ]
        );
        assert!(replay.fills().is_empty());
    }

    /// A cover that cannot fill holds the buy past zero behind it, so the book stays short rather than crossing.
    #[test]
    fn test_a_failed_cover_holds_the_buy_beyond_zero() {
        let short = Fill::new(
            day(-1),
            symbol("AAPL"),
            Side::Sell,
            Shares::whole(2).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
            DollarVolume::from_units(0),
        )
        .unwrap();
        let book = Book::funded(cash(80)).combine(Book::of(&short));
        let replay = replayer(Hold(vec![("AAPL", 1)]))
            .act(
                Replay::open(book),
                [
                    daily("AAPL", 0, 60_000_000, 60_000_000),
                    daily("AAPL", 1, 60_000_000, 60_000_000),
                ],
            )
            .unwrap();
        assert_eq!(replay.book().position(&symbol("AAPL")).units(), -2_000_000);
        assert!(replay.fills().is_empty());
        let held: Vec<_> = replay
            .held()
            .iter()
            .map(|(at, held)| (*at, held.cause()))
            .collect();
        assert_eq!(held, [(day(1), GuardCause::Unclosed)]);
    }

    /// A buy costing exactly the cash held fills; a tick more would not.
    #[test]
    fn test_a_buy_of_exactly_the_cash_held_fills() {
        let replay = replayer(Hold(vec![("AAPL", 10)]))
            .act(
                Replay::open(Book::funded(cash(100))),
                [
                    daily("AAPL", 0, 10_000_000, 10_000_000),
                    daily("AAPL", 1, 10_000_000, 10_000_000),
                ],
            )
            .unwrap();
        assert_eq!(replay.fills().len(), 1);
        assert_eq!(replay.book().cash(), Cash::empty());
    }

    /// Repeated identical bars count once; two different bars of one series at one instant are refused.
    #[test]
    fn test_conflicting_bars_are_refused_and_repeats_count_once() {
        let replayer = replayer(Hold(vec![("AAPL", 1)]));
        let opening = Replay::open(Book::funded(cash(100)));
        let once = replayer
            .act(
                opening.clone(),
                [
                    daily("AAPL", 0, 1_000_000, 1_000_000),
                    daily("AAPL", 1, 1_000_000, 1_000_000),
                ],
            )
            .unwrap();
        let twice = replayer
            .act(
                opening.clone(),
                [
                    daily("AAPL", 0, 1_000_000, 1_000_000),
                    daily("AAPL", 1, 1_000_000, 1_000_000),
                    daily("AAPL", 1, 1_000_000, 1_000_000),
                ],
            )
            .unwrap();
        assert_eq!(once, twice);
        assert_eq!(
            replayer.act(
                opening,
                [
                    daily("AAPL", 1, 2_000_000, 1_000_000),
                    daily("AAPL", 1, 1_000_000, 1_000_000)
                ]
            ),
            Err(ReplayRefusal::Conflicting {
                symbol: symbol("AAPL"),
                interval: BarInterval::OneDay,
                ends: day(1),
            })
        );
    }

    /// A notional near the top of its range charges without overflowing, and a spread past the notional is refused.
    #[test]
    fn test_a_charge_is_bounded_by_its_notional() {
        let whole =
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(20_000.0).unwrap()).unwrap();
        let notional = DollarVolume::from_units(u128::MAX / 2);
        assert_eq!(whole.charge(notional), notional);
        let model = FillModel::new(FillStyle::Aggressive, BasisPoints::new(10.0).unwrap()).unwrap();
        assert_eq!(
            model.charge(notional),
            DollarVolume::from_units((u128::MAX / 2).div_ceil(2_000))
        );
        assert_eq!(
            FillModel::new(FillStyle::Aggressive, BasisPoints::new(20_000.1).unwrap()),
            Err(CostRefusal::Unrepresentable {
                quoted_spread: BasisPoints::new(20_000.1).unwrap(),
                names: NonZeroU32::MIN,
            })
        );
    }

    #[test]
    fn test_a_stretch_ending_before_the_replay_is_refused() {
        let replayer = replayer(Hold(vec![]));
        let replay = replayer
            .act(Replay::open(Book::empty()), [daily("AAPL", 1, 1, 1)])
            .unwrap();
        assert_eq!(
            replayer.act(replay, [daily("AAPL", 1, 1, 1)]),
            Err(ReplayRefusal::OutOfOrder {
                ends: day(1),
                reached: day(1)
            })
        );
    }

    /// Daily AAPL and MSFT bars over `days` days with arbitrary opens and closes.
    fn arbitrary_stream(days: usize) -> impl prop::strategy::Strategy<Value = Vec<TradeBar>> {
        prop::collection::vec((1..50_000_000i64, 1..50_000_000i64, prop::bool::ANY), days).prop_map(
            |sessions| {
                sessions
                    .into_iter()
                    .enumerate()
                    .flat_map(|(index, (open, close, msft))| {
                        let index = index as i64;
                        let aapl = daily("AAPL", index, open, close);
                        let msft = msft.then(|| daily("MSFT", index, close, open));
                        [Some(aapl), msft].into_iter().flatten()
                    })
                    .collect()
            },
        )
    }

    proptest! {
        /// Replaying a stream in two consecutive stretches, or with every bar repeated, equals replaying it whole, and no
        /// bars change nothing.
        #[test]
        fn property_replaying_in_stretches_equals_replaying_whole(
            bars in arbitrary_stream(12),
            split in 0..12i64,
            spread in 0.0..50.0f64,
        ) {
            let replayer = Replayer::new(
                Even,
                FillModel::new(FillStyle::Aggressive, BasisPoints::new(spread).unwrap()).unwrap(),
                BarInterval::OneDay,
            );
            let opening = Replay::open(Book::funded(cash(1_000)));
            let (before, after): (Vec<_>, Vec<_>) =
                bars.iter().cloned().partition(|bar| bar.interval().ends(bar.timestamp()) <= day(split));
            let stretched = replayer
                .act(replayer.act(opening.clone(), before).unwrap(), after)
                .unwrap();
            let repeated = bars.iter().chain(&bars).cloned().collect::<Vec<_>>();
            prop_assert_eq!(&replayer.act(opening.clone(), repeated).unwrap(), &stretched);
            let whole = replayer.act(opening.clone(), bars).unwrap();
            prop_assert_eq!(&stretched, &whole);
            prop_assert_eq!(replayer.act(whole.clone(), Vec::<TradeBar>::new()).unwrap(), whole);
        }

        /// A restrained replay that bars names past a per-name loss gives the same result over a one-minute stream
        /// replayed in two consecutive stretches as replayed whole.
        #[test]
        fn property_a_restrained_replay_in_stretches_equals_replaying_whole(
            minutes in prop::collection::vec(
                (90_000_000..110_000_000i64, 90_000_000..110_000_000i64, prop::bool::ANY),
                1..20,
            ),
            split in 0..20i64,
            per_name_loss in 1..10i128,
        ) {
            let replayer = Replayer::controlled(
                Hold(vec![("AAPL", 1), ("MSFT", 1)]),
                free(),
                BarInterval::OneMinute,
                restraint_losing(
                    TimeDelta::minutes(15),
                    BTreeMap::new(),
                    TimeDelta::minutes(2),
                    cash(per_name_loss),
                ),
            )
            .unwrap();
            let first = before_close(120);
            let bars: Vec<TradeBar> = minutes
                .iter()
                .enumerate()
                .flat_map(|(offset, (open, close, msft))| {
                    let at = first + TimeDelta::minutes(offset as i64);
                    let aapl = bar("AAPL", BarInterval::OneMinute, at, *open, *close);
                    let msft = msft.then(|| bar("MSFT", BarInterval::OneMinute, at, *close, *open));
                    [Some(aapl), msft].into_iter().flatten()
                })
                .collect();
            let opening = Replay::open(Book::funded(cash(1_000)));
            let (before, after): (Vec<_>, Vec<_>) = bars
                .iter()
                .cloned()
                .partition(|bar| bar.interval().ends(bar.timestamp()) <= first + TimeDelta::minutes(split));
            let stretched = replayer
                .act(replayer.act(opening.clone(), before).unwrap(), after)
                .unwrap();
            let whole = replayer.act(opening, bars).unwrap();
            prop_assert_eq!(&stretched, &whole);
        }

        /// The book a replay reaches is its opening combined with each fill, so no cash appears outside a fill.
        #[test]
        fn property_the_book_is_the_opening_and_its_fills(
            bars in arbitrary_stream(12),
            spread in 0.0..50.0f64,
        ) {
            let replayer = Replayer::new(
                Even,
                FillModel::new(FillStyle::Aggressive, BasisPoints::new(spread).unwrap()).unwrap(),
                BarInterval::OneDay,
            );
            let opening = Book::funded(cash(1_000));
            let replay = replayer.act(Replay::open(opening.clone()), bars).unwrap();
            prop_assert_eq!(
                replay.book(),
                &opening.combine(concatenate(replay.fills().iter().map(Book::of)))
            );
        }

        /// The opening's cash and each name's mark sum to the book's mark at every decision, and a decision whose book
        /// went unpriced has a name that did, so no gain is lost or invented in dividing the book among its names.
        #[test]
        fn property_the_names_marks_sum_to_the_books(
            bars in arbitrary_stream(12),
            spread in 0.0..50.0f64,
            held in -3..4i128,
        ) {
            let replayer = Replayer::new(
                Even,
                FillModel::new(FillStyle::Aggressive, BasisPoints::new(spread).unwrap()).unwrap(),
                BarInterval::OneDay,
            );
            let opening = Book::reported(
                cash(1_000),
                [(Symbol::new("MSFT").unwrap(), Position::from_units(held * 1_000_000))],
            );
            let replay = replayer.act(Replay::open(opening.clone()), bars).unwrap();
            prop_assert!(!replay.marks().is_empty());
            prop_assert!(replay.marks().keys().eq(replay.name_marks().keys()));
            for (at, mark) in replay.marks() {
                let summed = replay.name_marks()[at]
                    .values()
                    .try_fold(opening.cash(), |total, mark| {
                        mark.as_ref().ok().map(|mark| total.combine(*mark))
                    });
                prop_assert_eq!(mark.as_ref().ok().copied(), summed, "at {}", at);
            }
        }
    }
}
