//! One name's quote state: the quote in force, its cumulatives and trails, and decayed values, advanced only by its own
//! updates; decay is applied lazily at a read.

use chrono::{DateTime, TimeDelta, Utc};

use super::decay::{Decayed, DecayedMean, HalfLife};
use super::event::{EventNumber, QuoteSides, QuoteUpdate};
use super::lookback::{LargestStep, Mid, QuoteWindow, SecondsBack, TimeTrail, UpdateTrail};
use super::read::{Feature, FeatureValue, Features, Unmeasured};
use crate::common::market::quote_bars::StandingQuote;
use crate::common::market::state::LastQuote;
use crate::common::market::{PRICE_SCALE, Price, Shares};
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

/// What a trail keeps of one update: the mid in force, the cumulatives through it, and its number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuoteSnapshot {
    mid: Mid,
    cumulative: QuoteCumulative,
    number: EventNumber,
}

/// Why the latest quote left no valid one in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidQuote {
    OneSided,
    Crossed { bid: Price, ask: Price },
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
    first_mid: Mid,
    last_mid_change: Option<DateTime<Utc>>,
    spread_sum: f64,
    time_trail: TimeTrail<QuoteSnapshot>,
    update_trail: UpdateTrail<QuoteSnapshot>,
    steps: LargestStep,
    decayed: DecayedState,
}

/// One name's state; the touch is derived from the last valid quote and any invalid quote after it.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct NameState {
    history: Option<QuoteHistory>,
    outdated: Option<(DateTime<Utc>, InvalidQuote)>,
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

fn seconds(elapsed: TimeDelta) -> f64 {
    elapsed
        .num_nanoseconds()
        .expect("a session spans under 292 years") as f64
        / 1e9
}

fn ratio(numerator: f64, denominator: f64) -> FeatureValue {
    match denominator == 0.0 {
        true => Err(Unmeasured::ZeroDenominator),
        false => Ok(numerator / denominator),
    }
}

impl NameState {
    /// Folds `update`, returning its number where it put a valid quote in force.
    pub fn apply(&mut self, update: &QuoteUpdate) -> Option<EventNumber> {
        let at = update.known_at();
        let (bid, ask, bid_size, ask_size) = match update.sides() {
            QuoteSides::TwoSided {
                bid,
                ask,
                bid_size,
                ask_size,
            } => (bid, ask, bid_size, ask_size),
            QuoteSides::OneSided => {
                self.outdated = Some((at, InvalidQuote::OneSided));
                return None;
            }
            QuoteSides::Crossed { bid, ask } => {
                self.outdated = Some((at, InvalidQuote::Crossed { bid, ask }));
                return None;
            }
        };
        let quote = StandingQuote::new(at, bid, ask, bid_size, ask_size)
            .expect("a two-sided update is checked uncrossed");
        let mid = Mid::of(bid, ask);
        self.outdated = None;
        let history = match self.history.take() {
            Some(mut history) => {
                let before = history.latest;
                let squared_return = (mid.dollars() / before.mid.dollars()).ln().powi(2);
                let flow = flow(&history.quote, &quote);
                history.latest = QuoteSnapshot {
                    mid,
                    cumulative: QuoteCumulative {
                        flow: before.cumulative.flow + flow,
                        absolute_flow: before.cumulative.absolute_flow + flow.abs(),
                        squared_return: before.cumulative.squared_return + squared_return,
                    },
                    number: before.number.next(),
                };
                history.instant_updates = match history.quote.since() == at {
                    true => history.instant_updates + 1,
                    false => 1,
                };
                if mid != before.mid {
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
                        mid,
                        cumulative: QuoteCumulative::ZERO,
                        number: EventNumber::FIRST,
                    },
                    instant_updates: 1,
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
        Some(history.latest.number)
    }

    /// The number of the latest valid update, or `None` before the first.
    pub fn latest(&self) -> Option<EventNumber> {
        self.history.as_ref().map(|history| history.latest.number)
    }

    /// The quote a decision at this state holds.
    pub fn touch(&self) -> DecisionQuote {
        match (&self.history, self.outdated) {
            (_, Some((quoted_at, InvalidQuote::OneSided))) => DecisionQuote::OneSided { quoted_at },
            (_, Some((quoted_at, InvalidQuote::Crossed { bid, ask }))) => DecisionQuote::Crossed {
                quoted_at,
                bid,
                ask,
            },
            (Some(history), None) => DecisionQuote::Quoted(LastQuote::of_standing(&history.quote)),
            (None, None) => DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
        }
    }

    /// Every feature at `at` on a session of `hours`, or `None` before the first valid quote; `at` must not precede
    /// the latest update.
    pub fn features(
        &self,
        at: DateTime<Utc>,
        hours: (DateTime<Utc>, DateTime<Utc>),
    ) -> Option<Features> {
        let history = self.history.as_ref()?;
        let (open, close) = hours;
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
        let mean_spread = history.spread_sum / now.number.get() as f64;
        let minutes_since_open = seconds(at - open) / 60.0;
        let sizes = |size: Shares| size.units() as f64;
        let touch_size = sizes(quote.bid_size()) + sizes(quote.ask_size());
        let index = |half_life: HalfLife| half_life.0 as usize;
        Some(Features::measure(|feature| match feature {
            Feature::QuoteImbalance => ratio(
                sizes(quote.bid_size()) - sizes(quote.ask_size()),
                touch_size,
            ),
            Feature::MicropriceOffset => {
                let weighted = quote.bid().dollars() * sizes(quote.ask_size())
                    + quote.ask().dollars() * sizes(quote.bid_size());
                ratio(weighted, touch_size).map(|microprice| {
                    10_000.0 * (microprice - now.mid.dollars()) / now.mid.dollars()
                })
            }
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
                .map(|snapshot| snapshot.mid.step_to(now.mid))
                .ok_or(Unmeasured::BeforeFirstLookback),
            Feature::ReturnSinceOpen => Ok(history.first_mid.step_to(now.mid)),
            Feature::LogMid => Ok(now.mid.dollars().ln()),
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
            Feature::LargestMidStepSecondsFive => Ok(history.steps.at(at)),
            Feature::DecayedMeanDistance(half_life) => history.decayed.mean_mid[index(half_life)]
                .mean()
                .map(|mean| 10_000.0 * (now.mid.dollars() / mean - 1.0))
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
