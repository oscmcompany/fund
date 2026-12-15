//! One name's state: the quote in force, its cumulatives and trails, decayed values and its prints, advanced only by
//! its own events; decay is applied lazily at a read.

use chrono::{DateTime, TimeDelta, Utc};

use super::context::{SessionContext, industry_number};
use super::decay::{Decayed, DecayedMean, HalfLife};
use super::depth::DepthBook;
use super::event::{CrossedSides, DepthUpdate, EventNumber, PrintUpdate, QuoteSides, QuoteUpdate};
use super::halt::NameHalt;
use super::lookback::{
    LargestStep, Mid, PrintWindow, QuoteWindow, SecondsBack, TimeTrail, UpdateTrail, UpdatesBack,
};
use super::market::MarketFlow;
use super::print::{PrintHistory, SignedVolume, print_side};
use super::read::{Feature, FeatureValue, Features, IndexName, Unmeasured};
use crate::common::book::Side;
use crate::common::market::quote_bars::StandingQuote;
use crate::common::market::state::LastQuote;
use crate::common::market::{PRICE_SCALE, Price, Shares};
use crate::common::monoid::Monoid;
use crate::common::order::{DecisionQuote, QuoteAbsence};

/// The price ticks in a cent, the widest a rounded spread may be and still be one tick wide.
const ONE_CENT_TICKS: i64 = PRICE_SCALE / 100;

/// The price ticks in a hundredth of a cent, the unit a spread is rounded to before it is compared with a cent.
const HUNDREDTH_OF_A_CENT_TICKS: i64 = PRICE_SCALE / 10_000;

/// Whether `quote` is a cent wide or less once its spread is rounded to the nearest hundredth of a cent, half away
/// from zero.
fn one_tick_wide(quote: &StandingQuote) -> bool {
    let spread = quote.ask().ticks() - quote.bid().ticks();
    // A standing quote's spread is never negative, so adding half before truncating rounds half away from zero.
    let rounded = (spread + HUNDREDTH_OF_A_CENT_TICKS / 2) / HUNDREDTH_OF_A_CENT_TICKS
        * HUNDREDTH_OF_A_CENT_TICKS;
    rounded <= ONE_CENT_TICKS
}

/// Running sums over a name's valid quote updates: signed order flow and its magnitude in share units, and squared log
/// returns of the mid.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuoteCumulative {
    flow: i128,
    absolute_flow: i128,
    squared_return: f64,
}

impl QuoteCumulative {
    const ZERO: Self = Self {
        flow: 0,
        absolute_flow: 0,
        squared_return: 0.0,
    };
}

impl Monoid for QuoteCumulative {
    fn empty() -> Self {
        Self::ZERO
    }

    fn combine(self, other: Self) -> Self {
        Self {
            flow: self.flow + other.flow,
            absolute_flow: self.absolute_flow + other.absolute_flow,
            squared_return: self.squared_return + other.squared_return,
        }
    }
}

/// A valid quote's prices and sizes, from which a lookback reads its mid and microprice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Book {
    bid: Price,
    ask: Price,
    bid_size: Shares,
    ask_size: Shares,
}

impl Book {
    fn mid(self) -> Mid {
        Mid::of(self.bid, self.ask)
    }

    /// The touch's prices weighted by the opposite side's size, in dollars.
    fn microprice(self) -> FeatureValue {
        let sizes = |size: Shares| size.units() as f64;
        ratio(
            self.bid.dollars() * sizes(self.ask_size) + self.ask.dollars() * sizes(self.bid_size),
            sizes(self.bid_size) + sizes(self.ask_size),
        )
    }
}

/// What a trail keeps of one update: the quote in force, the cumulatives through it, and its number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuoteSnapshot {
    book: Book,
    cumulative: QuoteCumulative,
    number: EventNumber,
}

impl QuoteSnapshot {
    fn mid(self) -> Mid {
        self.book.mid()
    }
}

/// Why the latest quote left no valid one in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidQuote {
    OneSided,
    Crossed(CrossedSides),
}

/// One decayed value per half-life for each decayed quantity, in `HalfLife::all()` order.
#[derive(Debug, Clone, PartialEq)]
struct DecayedState {
    mean_mid: [DecayedMean; HalfLife::COUNT],
    /// Signed flow weighted by its magnitude, so the mean is decayed flow over decayed absolute flow.
    signed_flow: [DecayedMean; HalfLife::COUNT],
    squared_return: [Decayed; HalfLife::COUNT],
}

/// Everything a name holds once a valid quote has arrived; the quote is the last valid one.
#[derive(Debug, Clone, PartialEq)]
struct QuoteHistory {
    quote: StandingQuote,
    latest: QuoteSnapshot,
    instant_updates: u64,
    /// The last valid mid of the latest instant before the quote in force's, which signs a print stamped with it.
    before_instant: Option<Mid>,
    first_mid: Mid,
    last_mid_change: Option<DateTime<Utc>>,
    spread_sum: f64,
    time_trail: TimeTrail<QuoteSnapshot>,
    update_trail: UpdateTrail<QuoteSnapshot>,
    steps: LargestStep,
    decayed: DecayedState,
}

impl QuoteHistory {
    /// The mean relative spread in basis points over every valid quote folded.
    fn mean_spread(&self) -> f64 {
        self.spread_sum / self.latest.number.get() as f64
    }
}

/// One name's state; the touch is derived from the last valid quote and any invalid quote after it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NameState {
    history: Option<QuoteHistory>,
    outdated: Option<(DateTime<Utc>, InvalidQuote)>,
    prints: Option<PrintHistory>,
    depth: DepthBook,
    halt: NameHalt,
}

/// What a read takes from beyond its own name: the session's hours, the index names' states and market flow.
pub struct Surroundings<'a> {
    pub(super) hours: (DateTime<Utc>, DateTime<Utc>),
    pub(super) spy: Option<&'a NameState>,
    pub(super) qqq: Option<&'a NameState>,
    pub(super) market: &'a MarketFlow,
}

impl Surroundings<'_> {
    /// The index's snapshot at or before `instant`, where it has held a valid quote by then.
    fn index_at(&self, index: IndexName, instant: DateTime<Utc>) -> Option<QuoteSnapshot> {
        let state = match index {
            IndexName::Spy => self.spy,
            IndexName::Qqq => self.qqq,
        };
        state?.history.as_ref()?.time_trail.at_or_before(instant)
    }
}

fn spread_basis_points(quote: &StandingQuote) -> f64 {
    let spread = (quote.ask().ticks() - quote.bid().ticks()) as f64 / PRICE_SCALE as f64;
    10_000.0 * spread / Mid::of(quote.bid(), quote.ask()).dollars()
}

/// Cont's order-flow imbalance of `quote` against the update before it, in share units.
fn flow(before: &StandingQuote, quote: &StandingQuote) -> i128 {
    let units = |shares: Shares| i128::from(shares.units());
    let when = |holds: bool, units: i128| if holds { units } else { 0 };
    when(quote.bid() >= before.bid(), units(quote.bid_size()))
        - when(quote.bid() <= before.bid(), units(before.bid_size()))
        - when(quote.ask() <= before.ask(), units(quote.ask_size()))
        + when(quote.ask() >= before.ask(), units(before.ask_size()))
}

pub(super) fn seconds(elapsed: TimeDelta) -> f64 {
    elapsed
        .num_nanoseconds()
        .expect("a session spans under 292 years") as f64
        / 1e9
}

pub(super) fn ratio(numerator: f64, denominator: f64) -> FeatureValue {
    match denominator == 0.0 {
        true => Err(Unmeasured::ZeroDenominator),
        false => Ok(numerator / denominator),
    }
}

impl NameState {
    /// Folds `update`, returning its number where it put a valid quote in force, or the class that put none.
    pub fn apply(&mut self, update: &QuoteUpdate) -> Result<EventNumber, InvalidQuote> {
        let at = update.known_at();
        let invalid = match update.sides() {
            QuoteSides::TwoSided(sides) => Ok(sides.standing(at)),
            QuoteSides::OneSided => Err(InvalidQuote::OneSided),
            QuoteSides::Crossed(crossed) => Err(InvalidQuote::Crossed(crossed)),
        };
        let quote = match invalid {
            Ok(quote) => quote,
            Err(cause) => {
                self.outdated = Some((at, cause));
                return Err(cause);
            }
        };
        let book = Book {
            bid: quote.bid(),
            ask: quote.ask(),
            bid_size: quote.bid_size(),
            ask_size: quote.ask_size(),
        };
        let mid = book.mid();
        self.outdated = None;
        let history = match self.history.take() {
            Some(mut history) => {
                let before = history.latest;
                let squared_return = (mid.dollars() / before.mid().dollars()).ln().powi(2);
                let flow = flow(&history.quote, &quote);
                history.latest = QuoteSnapshot {
                    book,
                    cumulative: before.cumulative.combine(QuoteCumulative {
                        flow,
                        absolute_flow: flow.abs(),
                        squared_return,
                    }),
                    number: before.number.next(),
                };
                match history.quote.since() == at {
                    true => history.instant_updates += 1,
                    false => {
                        history.instant_updates = 1;
                        history.before_instant = Some(before.mid());
                    }
                }
                if mid != before.mid() {
                    history.last_mid_change = Some(at);
                }
                history.spread_sum += spread_basis_points(&quote);
                history.decayed.add(at, mid, flow, squared_return);
                history.quote = quote;
                history
            }
            None => {
                let mut decayed = DecayedState {
                    mean_mid: [DecayedMean::zero(at); HalfLife::COUNT],
                    signed_flow: [DecayedMean::zero(at); HalfLife::COUNT],
                    squared_return: [Decayed::zero(at); HalfLife::COUNT],
                };
                decayed.add(at, mid, 0, 0.0);
                QuoteHistory {
                    spread_sum: spread_basis_points(&quote),
                    quote,
                    latest: QuoteSnapshot {
                        book,
                        cumulative: QuoteCumulative::ZERO,
                        number: EventNumber::FIRST,
                    },
                    instant_updates: 1,
                    before_instant: None,
                    first_mid: mid,
                    last_mid_change: None,
                    time_trail: TimeTrail::default(),
                    update_trail: UpdateTrail::default(),
                    steps: LargestStep::default(),
                    decayed,
                }
            }
        };
        let history = self.history.insert(history);
        history.time_trail.push(at, history.latest);
        history.update_trail.push(history.latest);
        history.steps.push(at, mid);
        Ok(history.latest.number)
    }

    /// Folds `print`, returning the side its price against the mid before its instant marks it, if any.
    pub fn apply_print(&mut self, print: &PrintUpdate) -> Option<Side> {
        let at = print.known_at();
        let mid = self
            .history
            .as_ref()
            .and_then(|history| match history.quote.since() < at {
                true => Some(history.latest.mid()),
                false => history.before_instant,
            });
        let against_mid = mid.map(|mid| mid.side_of(print.price()));
        match &mut self.prints {
            Some(prints) => prints.apply(print, against_mid),
            None => self.prints = Some(PrintHistory::first(print, against_mid)),
        }
        print_side(against_mid)
    }

    /// Folds one venue's sampled book, `open` being the session's.
    pub fn apply_depth(&mut self, update: &DepthUpdate, open: DateTime<Utc>) {
        self.depth.apply(update, open);
    }

    /// Whether the name's conditions or silence hold it halted, as its events have moved it.
    pub fn halt(&self) -> NameHalt {
        self.halt
    }

    pub(super) fn halt_mut(&mut self) -> &mut NameHalt {
        &mut self.halt
    }

    /// The session's mean relative spread in basis points over every valid quote folded, a read's
    /// `ScreenTrailingSpread`, or `None` before the first.
    pub fn mean_spread(&self) -> Option<f64> {
        self.history.as_ref().map(QuoteHistory::mean_spread)
    }

    /// The number of the latest valid update, or `None` before the first.
    pub fn latest(&self) -> Option<EventNumber> {
        self.history.as_ref().map(|history| history.latest.number)
    }

    /// The quote a decision at this state holds.
    pub fn touch(&self) -> DecisionQuote {
        match (&self.history, self.outdated) {
            (_, Some((quoted_at, InvalidQuote::OneSided))) => DecisionQuote::OneSided { quoted_at },
            (_, Some((quoted_at, InvalidQuote::Crossed(crossed)))) => DecisionQuote::Crossed {
                quoted_at,
                bid: crossed.bid(),
                ask: crossed.ask(),
            },
            (Some(history), None) => DecisionQuote::Quoted(LastQuote::of_standing(&history.quote)),
            (None, None) => DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
        }
    }

    /// Every feature at `at` in the name's `context`, or `None` before the first valid quote; `at` must not precede
    /// the latest event folded anywhere in `surroundings`.
    pub fn features(
        &self,
        at: DateTime<Utc>,
        context: &SessionContext,
        surroundings: &Surroundings,
    ) -> Option<Features> {
        let history = self.history.as_ref()?;
        let (open, close) = surroundings.hours;
        let now = history.latest;
        let quote = &history.quote;
        let back = |window: QuoteWindow| match window {
            QuoteWindow::Seconds(back) => history.time_trail.at_or_before(at - back.duration()),
            QuoteWindow::Updates(back) => history.update_trail.back(back),
        };
        // A window reaching before the first quote reads from zero, as the session's start.
        let since = |window: QuoteWindow| match (window, back(window)) {
            (_, Some(snapshot)) => Ok(snapshot.cumulative),
            (QuoteWindow::Seconds(_), None) => Ok(QuoteCumulative::ZERO),
            (QuoteWindow::Updates(_), None) => Err(Unmeasured::BeforeFirstLookback),
        };
        let mean_spread = history.mean_spread();
        let minutes_since_open = seconds(at - open) / 60.0;
        let sizes = |size: Shares| size.units() as f64;
        let touch_size = sizes(quote.bid_size()) + sizes(quote.ask_size());
        let index = |half_life: HalfLife| half_life.0 as usize;
        let prints = || self.prints.as_ref().ok_or(Unmeasured::NoPrintYet);
        let within = |window: PrintWindow| prints().and_then(|prints| prints.within(at, window));
        let signed_ratio =
            |volume: SignedVolume| ratio(volume.signed() as f64, volume.volume() as f64);
        let mean_print_size = |prints: &PrintHistory| {
            let total = prints.total();
            total.all().volume() as f64 / total.prints() as f64
        };
        let depth = self.depth.read(at, open);
        let index_now = |index: IndexName| {
            surroundings
                .index_at(index, at)
                .ok_or(Unmeasured::NoIndexQuote)
        };
        let index_back = |index: IndexName, back: SecondsBack| {
            surroundings
                .index_at(index, at - back.duration())
                .ok_or(Unmeasured::BeforeFirstLookback)
        };
        Some(Features::measure(|feature| match feature {
            Feature::QuoteImbalance => ratio(
                sizes(quote.bid_size()) - sizes(quote.ask_size()),
                touch_size,
            ),
            Feature::MicropriceOffset => now.book.microprice().map(|microprice| {
                10_000.0 * (microprice - now.mid().dollars()) / now.mid().dollars()
            }),
            Feature::SpreadBasisPoints => Ok(spread_basis_points(quote)),
            Feature::SpreadRelative => ratio(spread_basis_points(quote), mean_spread),
            Feature::OneTickSpread => Ok(match one_tick_wide(quote) {
                true => 1.0,
                false => 0.0,
            }),
            Feature::SecondsSinceMidChange => history
                .last_mid_change
                .map(|changed| seconds(at - changed))
                .ok_or(Unmeasured::NoMidChangeYet),
            Feature::ScreenQuoteAge => Ok(seconds(at - quote.since())),
            Feature::ScreenTrailingSpread => Ok(mean_spread),
            Feature::QuoteRate => {
                let before = back(QuoteWindow::Seconds(SecondsBack::Thirty))
                    .map_or(0, |snapshot| snapshot.number.get());
                Ok((now.number.get() - before) as f64 / 30.0)
            }
            Feature::QuoteUpdatesAtRead => Ok(history.instant_updates as f64),
            Feature::Return(window) => back(window)
                .map(|snapshot| snapshot.mid().step_to(now.mid()))
                .ok_or(Unmeasured::BeforeFirstLookback),
            Feature::ReturnSinceOpen => Ok(history.first_mid.step_to(now.mid())),
            Feature::LogMid => Ok(now.mid().dollars().ln()),
            Feature::OrderFlow(window) => since(window).and_then(|base| {
                ratio(
                    (now.cumulative.flow - base.flow) as f64,
                    (now.cumulative.absolute_flow - base.absolute_flow) as f64,
                )
            }),
            Feature::Volatility(back) => {
                let base =
                    since(QuoteWindow::Seconds(back)).map_or(0.0, |base| base.squared_return);
                Ok(10_000.0 * (now.cumulative.squared_return - base).max(0.0).sqrt())
            }
            Feature::VolatilityPerMinute => {
                ratio(now.cumulative.squared_return, minutes_since_open)
                    .map(|per_minute| 10_000.0 * per_minute.sqrt())
            }
            // No step in the window reads as zero while a quote stands.
            Feature::LargestMidStepSecondsFive => Ok(history.steps.at(at).unwrap_or(0.0)),
            Feature::DecayedMeanDistance(half_life) => history.decayed.mean_mid[index(half_life)]
                .mean()
                .map(|mean| 10_000.0 * (now.mid().dollars() / mean - 1.0))
                .ok_or(Unmeasured::ZeroDenominator),
            Feature::DecayedOrderFlow(half_life) => history.decayed.signed_flow[index(half_life)]
                .mean()
                .ok_or(Unmeasured::ZeroDenominator),
            Feature::DecayedVolatility(half_life) => Ok(10_000.0
                * history.decayed.squared_return[index(half_life)]
                    .at(at, half_life)
                    .max(0.0)
                    .sqrt()),
            Feature::MinutesSinceOpen => Ok(minutes_since_open),
            Feature::MinutesToClose => Ok(seconds(close - at) / 60.0),
            Feature::TouchDepth => {
                prints().and_then(|prints| ratio(touch_size / 2.0, mean_print_size(prints)))
            }
            Feature::TradeSign(window) => within(window).and_then(|sums| signed_ratio(sums.all())),
            Feature::Sweep(window) => within(window).and_then(|sums| signed_ratio(sums.sweep())),
            Feature::SecondsSinceSweep => prints()?
                .last_sweep()
                .map(|(swept_at, _)| seconds(at - swept_at))
                .ok_or(Unmeasured::NoSweepYet),
            Feature::LastSweepSide => prints()?
                .last_sweep()
                .map(|(_, side)| match side {
                    Side::Buy => 1.0,
                    Side::Sell => -1.0,
                })
                .ok_or(Unmeasured::NoSweepYet),
            Feature::BlockSecondsOneHundredTwenty => {
                within(PrintWindow::Seconds(SecondsBack::OneHundredTwenty))
                    .and_then(|sums| signed_ratio(sums.block()))
            }
            Feature::OddLotPrintsFifty => within(PrintWindow::Prints(UpdatesBack::Fifty))
                .and_then(|sums| signed_ratio(sums.odd_lot())),
            Feature::RetailPrintsFifty => within(PrintWindow::Prints(UpdatesBack::Fifty))
                .and_then(|sums| signed_ratio(sums.retail())),
            Feature::RetailShare => within(PrintWindow::Prints(UpdatesBack::TwoHundredFifty))
                .and_then(|sums| ratio(sums.retail().volume() as f64, sums.all().volume() as f64)),
            Feature::OffExchangeShare => within(PrintWindow::Prints(UpdatesBack::TwoHundredFifty))
                .and_then(|sums| ratio(sums.off_exchange() as f64, sums.all().volume() as f64)),
            Feature::MidpointShare => within(PrintWindow::Prints(UpdatesBack::TwoHundredFifty))
                .map(|sums| {
                    sums.midpoints() as f64
                        / f64::from(UpdatesBack::TwoHundredFifty.updates().get())
                }),
            Feature::PrintSizeRelative => {
                let prints = prints()?;
                let count = UpdatesBack::Fifty;
                let sums = prints.within(at, PrintWindow::Prints(count))?;
                ratio(
                    sums.all().volume() as f64 / f64::from(count.updates().get()),
                    mean_print_size(prints),
                )
            }
            Feature::IntensitySeconds(back) => {
                let prints = prints()?;
                let recent = prints.within(at, PrintWindow::Seconds(back))?.prints() as f64
                    / f64::from(back.seconds().get());
                let session = ratio(prints.total().prints() as f64, seconds(at - open))?;
                ratio(recent, session)
            }
            Feature::VolumeWeightedAveragePriceDistance => {
                let total = prints()?.total();
                let volume_weighted_average_price = total.dollars().units() as f64
                    / total.all().volume() as f64
                    / PRICE_SCALE as f64;
                ratio(now.mid().dollars(), volume_weighted_average_price)
                    .map(|relative| 10_000.0 * (relative - 1.0))
            }
            Feature::RangePosition => {
                let range = prints()?.range().ok_or(Unmeasured::NoEligiblePrintYet)?;
                ratio(
                    now.mid().dollars() - range.low().dollars(),
                    range.high().dollars() - range.low().dollars(),
                )
            }
            Feature::IndexLead { index, back } => {
                let now = index_now(index)?.book.microprice()?;
                let then = index_back(index, back)?.book.microprice()?;
                ratio(now, then).map(|relative| 10_000.0 * (relative - 1.0))
            }
            Feature::IndexOrderFlowSecondsThirty => {
                let now = index_now(IndexName::Spy)?.cumulative;
                let base = index_back(IndexName::Spy, SecondsBack::Thirty)?.cumulative;
                ratio(
                    (now.flow - base.flow) as f64,
                    (now.absolute_flow - base.absolute_flow) as f64,
                )
            }
            Feature::MarketTradeSignSecondsThirty => {
                surroundings.market.trade_sign(at, SecondsBack::Thirty)
            }
            Feature::ResidualReturnEighteenHundred => {
                let span = SecondsBack::EighteenHundred;
                let own =
                    back(QuoteWindow::Seconds(span)).ok_or(Unmeasured::BeforeFirstLookback)?;
                let index_now = index_now(IndexName::Spy)?.mid();
                let index = index_back(IndexName::Spy, span)?.mid().step_to(index_now);
                Ok(own.mid().step_to(now.mid()) - index)
            }
            Feature::DollarVolumeRank => Ok(f64::from(context.rank().get())),
            Feature::OvernightGap => context
                .previous_close()
                .map(|close| Mid::of(close, close).step_to(history.first_mid))
                .ok_or(Unmeasured::NoDailyHistory),
            Feature::Beta => context.beta(),
            Feature::DailyVolatilityTwenty => context.daily_volatility(),
            Feature::PreviousReturn => context.previous_return(),
            Feature::BetaDays => context.beta_days(),
            Feature::Industry => Ok(industry_number(context.industry()) as f64),
            Feature::Depth(feature) => depth
                .as_ref()
                .map_err(|cause| *cause)
                .and_then(|depth| depth.measure(feature, prints().map(mean_print_size))),
        }))
    }
}

impl DecayedState {
    fn add(&mut self, at: DateTime<Utc>, mid: Mid, flow: i128, squared_return: f64) {
        let flow = flow as f64;
        for half_life in HalfLife::all() {
            let index = half_life.0 as usize;
            self.mean_mid[index] = self.mean_mid[index].add(at, mid.dollars(), 1.0, half_life);
            self.signed_flow[index] =
                self.signed_flow[index].add(at, flow.signum(), flow.abs(), half_life);
            self.squared_return[index] =
                self.squared_return[index].add(at, squared_return, half_life);
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::common::monoid::laws;

    /// Squared returns in whole sixteenths, so float sums are exact and the laws hold without tolerance.
    fn any_cumulative() -> impl Strategy<Value = QuoteCumulative> {
        (-1_000_000i64..1_000_000, 0..1_000_000i64, 0..1_000u32).prop_map(
            |(flow, absolute_flow, sixteenths)| QuoteCumulative {
                flow: i128::from(flow),
                absolute_flow: i128::from(absolute_flow),
                squared_return: f64::from(sixteenths) / 16.0,
            },
        )
    }

    /// A quote of `AAA` at `second` past 14:00 bidding $10.00 and asking `ask` in millionths, or one-sided without one.
    fn quoted(second: u32, ask: Option<i64>) -> QuoteUpdate {
        let at: DateTime<Utc> = format!("2026-10-06T14:00:{second:02}Z").parse().unwrap();
        let price = |ticks: i64| Price::from_ticks(ticks).unwrap();
        let sides = QuoteSides::of(
            Some(price(10_000_000)),
            ask.map(price),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        );
        QuoteUpdate::new(
            crate::common::market::Symbol::new("AAA").unwrap(),
            at,
            at,
            sides,
        )
        .unwrap()
    }

    /// The mean spread averages every valid quote's relative spread, one, two and three cents on a $10 bid here, so it
    /// is neither the first's nor the last's, and a one-sided quote between them counts for nothing.
    #[test]
    fn test_the_mean_spread_averages_every_valid_quote() {
        let mut name = NameState::default();
        assert_eq!(name.mean_spread(), None);
        for (second, ask) in [
            (0, Some(10_010_000)),
            (1, None),
            (2, Some(10_020_000)),
            (3, Some(10_030_000)),
        ] {
            assert_eq!(name.apply(&quoted(second, ask)).is_ok(), ask.is_some());
        }
        let mean = name.mean_spread().unwrap();
        assert!((mean - 19.976_696_625_890_75).abs() < 1e-9, "{mean}");
    }

    proptest! {
        /// Law 10: quote sums are a commutative monoid.
        #[test]
        fn property_quote_sums_are_a_monoid(
            first in any_cumulative(),
            second in any_cumulative(),
            third in any_cumulative(),
        ) {
            laws::check(first, second, third)?;
        }
    }
}
