//! The live forecast strategy: a fitted model read at each traded name's read, one position per name entered only on
//! an admitted candidate and kept while its live field does not clear its exit, so every exit only reduces.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::common::book::{Book, Position, Side};
use crate::common::cost::admission::Expected;
use crate::common::cost::model::{AdmissionRefusal, CostModel};
use crate::common::decision::{ForecastModel, Sizing, assessed, forecast_along};
use crate::common::fold::timing::Horizon;
use crate::common::market::state::MarketState;
use crate::common::market::{SHARE_SCALE, Shares, Symbol};
use crate::common::monoid::Tally;
use crate::common::strategy::{Decide, Decided, Decision, Holding, Trigger, Unscored};

/// One name's open position: the shares entered, and whether it still tops up to them under the candidate that priced
/// them, rests unfilled after a read stopped its top-up, or keeps what the book holds.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Opened {
    ToppingUp {
        shares: Shares,
        expected: Expected,
    },
    /// Unfilled after a read stopped its top-up, so consecutive inside-floor reads leave it alone until it fills or drops.
    Resting {
        shares: Shares,
        side: Side,
    },
    /// Keeping what the book holds on `side`, as after a read that did not renew it or in a run that resumed it.
    Keeping {
        shares: Shares,
        side: Side,
    },
}

impl Opened {
    fn shares(&self) -> Shares {
        match self {
            Self::ToppingUp { shares, .. }
            | Self::Resting { shares, .. }
            | Self::Keeping { shares, .. } => *shares,
        }
    }

    fn side(&self) -> Side {
        match self {
            Self::ToppingUp { expected, .. } => expected.side(),
            Self::Resting { side, .. } | Self::Keeping { side, .. } => *side,
        }
    }

    /// The position kept rather than topped up.
    fn keeping(&self) -> Self {
        Self::Keeping {
            shares: self.shares(),
            side: self.side(),
        }
    }

    /// The unfilled entry kept resting without topping up.
    fn resting(&self) -> Self {
        Self::Resting {
            shares: self.shares(),
            side: self.side(),
        }
    }
}

/// One name's open position as journaled, so a later run of the session keeps it; a record journaled while positions
/// were held to a horizon carries an `until` this ignores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldOpen {
    side: Side,
    shares: Shares,
}

/// Each name a strategy holds open.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Held(BTreeMap<Symbol, HeldOpen>);

impl Held {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Whether `held` is a holding on `side`.
fn holds_on(held: Position, side: Side) -> bool {
    match side {
        Side::Buy => held.units() > 0,
        Side::Sell => held.units() < 0,
    }
}

/// Whether `held` already holds at least `shares` on `side`.
fn holds_at_least(held: Position, side: Side, shares: Shares) -> bool {
    holds_on(held, side) && held.units().unsigned_abs() >= u128::from(shares.units())
}

/// `decided` wanting `opened`'s name: its entered size under its candidate while topping up below it, what the book
/// holds on its side once filled or keeping, and nothing when the book holds nothing on that side.
fn held_want(decided: Decided, book: &Book, symbol: &Symbol, opened: &Opened) -> Decided {
    let held = book.position(symbol);
    let kept = |decided: Decided| match Holding::try_from(held) {
        Ok(holding) => decided.keep(book, symbol.clone(), holding),
        Err(_) => decided,
    };
    match (holds_on(held, opened.side()), opened) {
        (true, Opened::ToppingUp { shares, expected })
            if !holds_at_least(held, opened.side(), *shares) =>
        {
            match decided
                .clone()
                .hold(book, symbol.clone(), *shares, expected.clone())
            {
                Ok(holding) => holding,
                // Unreachable while the side is checked and shorts are whole, but never exit on a refusal.
                Err(_) => kept(decided),
            }
        }
        (true, Opened::ToppingUp { .. } | Opened::Resting { .. } | Opened::Keeping { .. }) => {
            kept(decided)
        }
        (false, Opened::ToppingUp { .. } | Opened::Resting { .. } | Opened::Keeping { .. }) => {
            decided
        }
    }
}

/// What a name is on a read's side: held and opened by this strategy, held but never opened, opened and still topping
/// up while unfilled, or neither.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnSide {
    Opened(Shares),
    Unopened,
    Resting,
    Unheld,
}

impl OnSide {
    fn of(book: &Book, symbol: &Symbol, opened: Option<&Opened>, side: Side) -> Self {
        let opened = opened.filter(|opened| opened.side() == side);
        match (holds_on(book.position(symbol), side), opened) {
            (true, Some(opened)) => Self::Opened(opened.shares()),
            (true, None) => Self::Unopened,
            (false, Some(Opened::ToppingUp { .. } | Opened::Resting { .. })) => Self::Resting,
            (false, Some(Opened::Keeping { .. }) | None) => Self::Unheld,
        }
    }
}

/// What licenses an entry: its candidate admitted alone, or only the whole delta's admission, beside a resting
/// admitted entry on its side or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Licence {
    Alone,
    Delta,
    DeltaBesideResting,
}

/// Why a read entered nothing, by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unentered {
    /// Unpriced, or priced inside its own floor, which a whole delta may still admit.
    Declined,
    /// Admitted, but sized to no shares at the touch, or to less than one whole share short.
    Unsized,
    /// Admitted against an opposing holding.
    Refused,
}

/// Enters every priced candidate on a name the book does not hold on its side, forecast over `horizon`, and keeps it
/// while the book holds it so the solve and the whole delta's admission decide what trades, and a held name's live
/// field against its exit decides how long it is held; only a candidate admitted alone renews or adopts a held name.
/// Every position this strategy neither opened nor resumed is wanted flat at the next decision, scored live so it is
/// kept while its live field does not clear its exit and exited when unscored or past its exit.
#[derive(Debug, Clone)]
pub struct Forecasting {
    model: ForecastModel,
    horizon: Horizon,
    sizing: Sizing,
    open: BTreeMap<Symbol, Opened>,
    buffer: Vec<f64>,
    unentered: Tally<Unentered>,
}

impl PartialEq for Forecasting {
    /// Two strategies are equal in what they would decide next: model, horizon, sizing and open positions.
    fn eq(&self, other: &Self) -> bool {
        (&self.model, self.horizon, self.sizing, &self.open)
            == (&other.model, other.horizon, other.sizing, &other.open)
    }
}

impl Forecasting {
    pub fn new(model: ForecastModel, horizon: Horizon, sizing: Sizing) -> Self {
        Self {
            model,
            horizon,
            sizing,
            open: BTreeMap::new(),
            buffer: Vec::new(),
            unentered: Tally::default(),
        }
    }

    /// Reads that entered nothing, by why.
    pub fn unentered(&self) -> &Tally<Unentered> {
        &self.unentered
    }

    /// The read's entry if `read` is priced, sized and allowed against the book; a renewal when the name is already open
    /// and held on that side and the candidate is admitted alone, and nothing new when it is not.
    fn on_read(&mut self, decision: Decision<'_>, cost: &CostModel, decided: Decided) -> Decided {
        let Trigger::Read(read) = decision.trigger else {
            return decided;
        };
        // A read that does not renew the name stops its top-up, keeping what the book holds or resting if unfilled.
        let decided = match self.open.get_mut(read.symbol()) {
            Some(opened) if holds_on(decision.book.position(read.symbol()), opened.side()) => {
                *opened = opened.keeping();
                held_want(decided, decision.book, read.symbol(), opened)
            }
            Some(opened) => {
                *opened = opened.resting();
                decided
            }
            None => decided,
        };
        let assessed = assessed(&self.model, cost, read, &mut self.buffer);
        // Every return below carries the read's forecast out, whether or not it enters.
        let decided = decided.forecasting(assessed.forecast);
        let Ok(expected) = assessed.priced else {
            self.unentered.add(Unentered::Declined);
            return decided;
        };
        let floor = expected.priced().floor();
        let symbol = read.symbol().clone();
        let on_side = OnSide::of(
            decision.book,
            &symbol,
            self.open.get(&symbol),
            expected.side(),
        );
        let licence = match (expected.clone().admit(), on_side) {
            // Only a holding the book has renews; once filled it keeps rather than emitting a redundant entry.
            (Ok(_), OnSide::Opened(shares)) => {
                let opened = match holds_at_least(
                    decision.book.position(&symbol),
                    expected.side(),
                    shares,
                ) {
                    true => Opened::Keeping {
                        shares,
                        side: expected.side(),
                    },
                    false => Opened::ToppingUp { shares, expected },
                };
                let renewed = held_want(decided, decision.book, &symbol, &opened);
                self.open.insert(symbol, opened);
                return renewed.priced(floor);
            }
            // On a held name a field inside its floor would keep the book where it is rather than let it go.
            (Err(AdmissionRefusal::InsideFloor { .. }), OnSide::Opened(_) | OnSide::Unopened) => {
                self.unentered.add(Unentered::Declined);
                return decided.priced(floor);
            }
            (
                Err(AdmissionRefusal::OutOfRange(_)),
                OnSide::Opened(_) | OnSide::Unopened | OnSide::Resting | OnSide::Unheld,
            ) => {
                self.unentered.add(Unentered::Declined);
                return decided;
            }
            (Ok(_), OnSide::Unopened | OnSide::Resting | OnSide::Unheld) => Licence::Alone,
            (Err(AdmissionRefusal::InsideFloor { .. }), OnSide::Resting) => {
                self.unentered.add(Unentered::Declined);
                Licence::DeltaBesideResting
            }
            (Err(AdmissionRefusal::InsideFloor { .. }), OnSide::Unheld) => {
                self.unentered.add(Unentered::Declined);
                Licence::Delta
            }
        };
        let touch = read
            .touch()
            .standing()
            .expect("a priced read was priced at a standing touch");
        let entry = match expected.side() {
            Side::Buy => touch.ask(),
            Side::Sell => touch.bid(),
        };
        // A short opens only whole shares, as the laboratory's ledger opens one.
        let shares = self
            .sizing
            .shares(&touch, expected.side(), entry)
            .map(|sized| match expected.side() {
                Side::Buy => sized,
                Side::Sell => Shares::from_units(sized.units() - sized.units() % SHARE_SCALE),
            })
            .filter(|shares| !shares.is_zero());
        let Some(shares) = shares else {
            match licence {
                Licence::Alone => self.unentered.add(Unentered::Unsized),
                Licence::Delta | Licence::DeltaBesideResting => {}
            }
            return decided.priced(floor);
        };
        if holds_at_least(decision.book.position(&symbol), expected.side(), shares) {
            let opened = Opened::Keeping {
                shares,
                side: expected.side(),
            };
            let adopted = held_want(decided, decision.book, &symbol, &opened);
            self.open.insert(symbol, opened);
            return adopted.priced(floor);
        }
        match decided
            .clone()
            .enter(decision.book, symbol.clone(), shares, expected.clone())
        {
            Ok(entered) => {
                let opened = Opened::ToppingUp { shares, expected };
                // An entry only the delta licenses leaves a resting admitted entry on its side as it is.
                match licence {
                    Licence::Alone | Licence::Delta => {
                        self.open.insert(symbol, opened);
                    }
                    Licence::DeltaBesideResting => {}
                }
                entered
            }
            Err(_) => {
                match licence {
                    Licence::Alone => self.unentered.add(Unentered::Refused),
                    Licence::Delta | Licence::DeltaBesideResting => {}
                }
                decided.priced(floor)
            }
        }
    }
}

impl Decide for Forecasting {
    fn decide(&mut self, decision: Decision<'_>, cost: &CostModel) -> Decided {
        // A keeping entry whose book is already flat or on the other side closed before this decision; only a
        // topping-up or resting entry may wait unfilled for its first fill.
        self.open.retain(|symbol, opened| match opened {
            Opened::ToppingUp { .. } | Opened::Resting { .. } => true,
            Opened::Keeping { side, .. } => holds_on(decision.book.position(symbol), *side),
        });
        let trigger_symbol = match decision.trigger {
            Trigger::Read(read) => Some(read.symbol()),
            Trigger::Bar { .. } => None,
        };
        // Retire held top-ups once filled or their held read is refused, and move filled resting entries to keeping.
        let mut declined_held = BTreeMap::new();
        for (symbol, opened) in &mut self.open {
            match opened {
                Opened::Keeping { .. } => {}
                Opened::Resting { side, .. } => {
                    if holds_on(decision.book.position(symbol), *side) {
                        *opened = opened.keeping();
                    }
                }
                Opened::ToppingUp { shares, expected } => {
                    let side = expected.side();
                    let held = decision.book.position(symbol);
                    if !holds_on(held, side) {
                        continue;
                    }
                    let filled = holds_at_least(held, side, *shares);
                    let refused = !filled
                        && trigger_symbol != Some(symbol)
                        && match decision.held.get(symbol) {
                            Ok(read) => match forecast_along(
                                &self.model,
                                cost,
                                read,
                                side,
                                &mut self.buffer,
                            ) {
                                Ok(_) => false,
                                Err(declined) => {
                                    declined_held.insert(symbol.clone(), declined);
                                    true
                                }
                            },
                            Err(Unscored::Unoffered) => false,
                            Err(
                                Unscored::Aged { .. }
                                | Unscored::Stale { .. }
                                | Unscored::Unread(_)
                                | Unscored::Declined(_)
                                | Unscored::OutOfRange(_)
                                | Unscored::OpposingSide { .. }
                                | Unscored::Unforecast,
                            ) => true,
                        };
                    if filled || refused {
                        *opened = opened.keeping();
                    }
                }
            }
        }
        // Each open name the book holds on its side wants the size it entered while topping up below it, and what the
        // book holds once filled or keeping; a name never opened goes flat.
        let kept = self
            .open
            .iter()
            .fold(Decided::flat(), |decided, (symbol, opened)| {
                held_want(decided, decision.book, symbol, opened)
            });
        let decided = self.on_read(decision, cost, kept);
        // Each name the book holds is scored along its side at the decision, so the solve keeps or exits it against its
        // exit cost.
        let decided = decision
            .book
            .positions()
            .keys()
            .fold(decided, |decided, symbol| {
                decided.rescored(decision.book, symbol, |held| {
                    if let Some(declined) = declined_held.remove(symbol) {
                        return Err(Unscored::Declined(declined));
                    }
                    let read = decision.held.get(symbol)?;
                    forecast_along(&self.model, cost, read, held, &mut self.buffer)
                        .map_err(Unscored::Declined)
                })
            });
        // A position the book no longer holds on its side was exited by risk or the broker, so it is no longer open.
        self.open.retain(|symbol, opened| {
            let side = opened.side();
            decided
                .wants()
                .get(symbol)
                .is_some_and(|want| holds_on(want.holding().position(), side))
                || holds_on(decision.book.position(symbol), side)
        });
        decided
    }

    fn horizon(&self, _: &MarketState) -> Option<Horizon> {
        Some(self.horizon)
    }

    /// Each name open, as a later run of the session resumes it.
    fn held(&self) -> Held {
        Held(
            self.open
                .iter()
                .map(|(symbol, opened)| {
                    let held = HeldOpen {
                        side: opened.side(),
                        shares: opened.shares(),
                    };
                    (symbol.clone(), held)
                })
                .collect(),
        )
    }

    /// Keeps each name `held` names, as an earlier run of the session held it, without topping it up until a read
    /// renews it; a name already open is left as it is.
    fn resume(&mut self, held: &Held) {
        for (symbol, held) in &held.0 {
            self.open.entry(symbol.clone()).or_insert(Opened::Keeping {
                shares: held.shares,
                side: held.side,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use crate::common::book::{Book, Cash, Position};
    use crate::common::decision::DepthCap;
    use crate::common::decision::fixtures::{cost, model, read, symbol};
    use crate::common::market::state::MarketState;
    use crate::common::market::{DollarVolume, Shares};
    use crate::common::strategy::{HeldReads, Rescore, Want};

    /// $1,000 a trade, uncapped.
    fn sizing() -> Sizing {
        Sizing::new(
            DollarVolume::from_units(1_000 * 1_000_000_000_000),
            DepthCap::Uncapped,
        )
        .unwrap()
    }

    /// A long keep of `units` whose read the decision was never offered.
    fn unoffered(units: u64) -> Want {
        Want::Keep {
            holding: Holding::Long(Shares::from_units(units)),
            rescore: Rescore::Unscored(Unscored::Unoffered),
        }
    }

    fn forecasting() -> Forecasting {
        Forecasting::new(
            model(),
            Horizon::After(NonZeroU32::new(60).unwrap()),
            sizing(),
        )
    }

    fn book(holdings: &[(&str, i128)]) -> Book {
        Book::reported(
            Cash::default(),
            holdings
                .iter()
                .map(|(raw, units)| (symbol(raw), Position::from_units(*units))),
        )
    }

    fn on_read(
        strategy: &mut Forecasting,
        book: &Book,
        raw: &str,
        seconds: i64,
        imbalance: f64,
    ) -> Decided {
        let read = read(raw, seconds, imbalance);
        strategy.decide(
            Decision {
                state: &MarketState::default(),
                book,
                trigger: Trigger::Read(&read),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::default(),
            },
            &cost(),
        )
    }

    /// An admitted buy at the 10.01 ask of $1,000 enters 99.900099 shares licensed by its admission.
    #[test]
    fn test_an_admitted_read_enters_on_its_side_sized_at_the_touch() {
        let mut strategy = forecasting();
        let decided = on_read(&mut strategy, &book(&[]), "AAA", 1, 1.0);
        let want = decided.wants()[&symbol("AAA")].clone();
        let Want::Enter { holding, expected } = want else {
            panic!("{want:?}");
        };
        assert_eq!(holding, Holding::Long(Shares::from_units(99_900_099)));
        assert_eq!(expected.side(), Side::Buy);
        assert_eq!(decided.tally().admitted_count(), 1);
    }

    /// Every read the model scored carries its forecast out on the decision, entered, refused against a holding, or
    /// inside the floor alike, and an unscored read carries none.
    #[test]
    fn test_each_scored_read_decides_with_its_forecast() {
        use crate::common::decision::assessed;
        let scored = |imbalance: f64| {
            assessed(
                &model(),
                &cost(),
                &read("AAA", 1, imbalance),
                &mut Vec::new(),
            )
            .forecast
        };
        let mut strategy = forecasting();
        let entered = on_read(&mut strategy, &book(&[]), "AAA", 1, 1.0);
        let opposed = on_read(&mut strategy, &book(&[("AAA", 50_000_000)]), "AAA", 1, -1.0);
        let inside = on_read(&mut forecasting(), &book(&[]), "AAA", 1, 0.1);
        let unscored = on_read(&mut forecasting(), &book(&[]), "AAA", 1, f64::NAN);
        assert_eq!(
            [entered, opposed, inside, unscored].map(|decided| decided.forecast()),
            [scored(1.0), scored(-1.0), scored(0.1), None]
        );
        assert!(scored(1.0).is_some() && scored(-1.0).is_some() && scored(0.1).is_some());
    }

    /// A read inside the floor is passed to the solve, which leaves it where the book is, and counts its floor; an
    /// admitted sell against a long is refused, as the ledger refuses it, and the long is kept at what the book holds.
    #[test]
    fn test_a_refused_read_enters_nothing_and_keeps_what_is_held() {
        use crate::common::energy::{Couplings, Energy};
        let mut strategy = forecasting();
        let inside = on_read(&mut strategy, &book(&[]), "AAA", 1, 0.1);
        assert!(
            matches!(inside.wants()[&symbol("AAA")], Want::Enter { .. }),
            "{inside:?}"
        );
        assert!(!Energy::of(&inside, Couplings::Declared).clears(&symbol("AAA")));
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(inside.tally().admitted_count(), 0);
        assert_eq!(strategy.unentered().total(), 1);
        let long = book(&[("AAA", 50_000_000)]);
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 1, 1.0);
        let opposed = on_read(&mut strategy, &long, "AAA", 2, -1.0);
        assert_eq!(opposed.wants()[&symbol("AAA")], unoffered(50_000_000));
        assert_eq!(strategy.unentered().total(), 1);
    }

    /// An entry is held at the size it entered, renewed by a later admission on its side, and still held past its
    /// horizon, which sets only what the model forecasts over.
    #[test]
    fn test_a_position_is_kept_past_its_horizon() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let held = book(&[("AAA", 99_900_099)]);
        let kept = on_read(&mut strategy, &held, "BBB", 59, 0.0);
        assert_eq!(kept.wants()[&symbol("AAA")], unoffered(99_900_099));
        on_read(&mut strategy, &held, "AAA", 30, 1.0);
        let renewed = on_read(&mut strategy, &held, "BBB", 80, 0.0);
        assert_eq!(renewed.wants()[&symbol("AAA")], unoffered(99_900_099));
        let past = on_read(&mut strategy, &held, "BBB", 600, 0.0);
        assert_eq!(past.wants()[&symbol("AAA")], unoffered(99_900_099));
        assert_eq!(
            past.target().holdings().keys().collect::<Vec<_>>(),
            [&symbol("AAA")]
        );
    }

    /// A read inside the floor on a held name renews nothing, so it stops the name's top-up and keeps what the book
    /// holds.
    #[test]
    fn test_an_inside_floor_read_keeps_a_held_name() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let held = book(&[("AAA", 99_900_099)]);
        let inside = on_read(&mut strategy, &held, "AAA", 30, 0.1);
        assert_eq!(inside.wants()[&symbol("AAA")], unoffered(99_900_099));
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        let later = on_read(&mut strategy, &held, "BBB", 61, 0.0);
        assert_eq!(later.wants()[&symbol("AAA")], unoffered(99_900_099));
    }

    /// A read inside the floor on a name the book holds but the strategy never opened adopts nothing: the name is still
    /// wanted flat and counts its floor, as before the read, rather than held by a field the solve keeps at the book.
    #[test]
    fn test_an_inside_floor_read_does_not_adopt_an_unopened_holding() {
        let mut strategy = forecasting();
        let held = book(&[("AAA", 50_000_000)]);
        let inside = on_read(&mut strategy, &held, "AAA", 1, 0.1);
        assert_eq!(inside.wants()[&symbol("AAA")], unoffered(0), "{inside:?}");
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(strategy.unentered().total(), 1);
        let later = on_read(&mut strategy, &held, "BBB", 2, 0.0);
        assert_eq!(later.wants()[&symbol("AAA")], unoffered(0), "{later:?}");
    }

    /// Consecutive reads inside the floor on a name whose admitted entry is still resting leave that entry's record
    /// alone, so a late fill is kept as the admission opened it without topping up on the stale admission.
    #[test]
    fn test_an_inside_floor_read_leaves_a_resting_admitted_entry_open() {
        use crate::common::decision::fixtures::{instant, read_at};
        use crate::common::market::Price;
        use crate::common::market::quote_bars::StandingQuote;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let inside = on_read(&mut strategy, &book(&[]), "AAA", 30, 0.1);
        assert!(
            matches!(inside.wants()[&symbol("AAA")], Want::Enter { .. }),
            "{inside:?}"
        );
        // A second inside-floor read at a different touch ($20.01 -> 49.975012 shares) while still unfilled must not
        // evict or overwrite the resting 99.900099-share entry.
        let higher_touch = StandingQuote::new(
            instant(35),
            Price::from_ticks(19_990_000).unwrap(),
            Price::from_ticks(20_010_000).unwrap(),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        let second_inside = read_at(
            "AAA",
            35,
            0.05,
            DecisionQuote::Quoted(LastQuote::of_standing(&higher_touch)),
        );
        let second = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &book(&[]),
                trigger: Trigger::Read(&second_inside),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::default(),
            },
            &cost(),
        );
        assert!(
            matches!(
                second.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(49_975_012))
            ),
            "{second:?}"
        );
        let partial = book(&[("AAA", 49_950_049)]);
        let kept = on_read(&mut strategy, &partial, "BBB", 40, 0.0);
        assert_eq!(kept.wants()[&symbol("AAA")], unoffered(49_950_049));
        assert_eq!(
            strategy.held(),
            Held(BTreeMap::from([(
                symbol("AAA"),
                HeldOpen {
                    side: Side::Buy,
                    shares: Shares::from_units(99_900_099),
                }
            )]))
        );
        // Once an opposing holding replaces the position on the book, the old buy record is evicted.
        on_read(
            &mut strategy,
            &book(&[("AAA", -50_000_000)]),
            "BBB",
            45,
            0.0,
        );
        assert!(strategy.held().is_empty(), "{:?}", strategy.held());
    }

    /// An inside-floor buy against a short is refused by the book, which counts the read once, as declined, and never
    /// as refused, since no admission licensed it.
    #[test]
    fn test_an_inside_floor_read_against_an_opposing_holding_counts_once() {
        let mut strategy = forecasting();
        let opposed = on_read(&mut strategy, &book(&[("AAA", -50_000_000)]), "AAA", 1, 0.1);
        assert_eq!(opposed.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(
            strategy.unentered().counts().keys().collect::<Vec<_>>(),
            [&Unentered::Declined]
        );
        assert_eq!(strategy.unentered().total(), 1);
    }

    /// An entry's field is its forecast along its side with its exit cost and error as its reduction, and its
    /// transition the round-trip cost plus the floor: a read forecasting 0.2 cents pulls 0.2 cents against a 2.0214-cent
    /// transition, and one forecasting 2.01 cents, inside its 0.0214-cent floor, pulls 2.01 cents against 2.0214 cents.
    #[test]
    fn test_an_entry_s_energy_prices_its_net_and_its_transition() {
        use crate::common::cost::PerShare;
        use crate::common::energy::{Couplings, Energy, Pull};
        let energy = |imbalance: f64| {
            let decided = on_read(&mut forecasting(), &book(&[]), "AAA", 1, imbalance);
            assert!(
                matches!(decided.wants()[&symbol("AAA")], Want::Enter { .. }),
                "{decided:?}"
            );
            let energy = Energy::of(&decided, Couplings::Declared);
            (
                energy.fields()[&symbol("AAA")].pull(),
                energy.transition(&symbol("AAA")),
            )
        };
        let per_share = |millionths| PerShare::from_millionths(millionths).unwrap();
        assert_eq!(
            energy(0.01),
            (
                Pull::Priced {
                    value: per_share(2_000),
                    reduction: per_share(10_214),
                },
                per_share(20_214)
            )
        );
        assert_eq!(
            energy(0.1005),
            (
                Pull::Priced {
                    value: per_share(20_100),
                    reduction: per_share(10_214),
                },
                per_share(20_214)
            )
        );
    }

    /// A name the book holds is scored at each decision by its signed forecast along its holding and its exit cost,
    /// with no exit netted: a forecast against it carries a negative value, one of nothing carries zero, and one unread
    /// is kept at flat with its cause.
    #[test]
    fn test_a_held_name_is_scored_along_its_holding() {
        use crate::common::cost::PerShare;
        use crate::common::energy::{Couplings, Energy, Pull};
        use crate::common::fold::ReadRefusal;
        let long = book(&[("AAA", 100_000_000)]);
        let decide = |held: HeldReads| {
            let trigger = read("BBB", 1, 0.0);
            forecasting().decide(
                Decision {
                    state: &MarketState::default(),
                    book: &long,
                    trigger: Trigger::Read(&trigger),
                    couplings: &crate::common::couplings::CouplingsSource::declared(),
                    held: &held,
                },
                &cost(),
            )
        };
        let scored = |imbalance: f64| {
            decide(HeldReads::new([&symbol("AAA")], |raw| {
                Ok(read(raw.as_str(), 1, imbalance))
            }))
        };
        let flat = Holding::Long(Shares::default());
        let per_share = |millionths| PerShare::from_millionths(millionths).unwrap();
        let field = |decided: &Decided| match &decided.wants()[&symbol("AAA")] {
            Want::Keep {
                holding,
                rescore: Rescore::Priced(field),
            } if *holding == flat => *field,
            other @ (Want::Keep { .. } | Want::Enter { .. } | Want::Exercise { .. }) => {
                panic!("{other:?}")
            }
        };
        let pull = |decided: &Decided| {
            Energy::of(decided, Couplings::Declared).fields()[&symbol("AAA")].pull()
        };
        let toward = scored(0.5);
        assert_eq!(field(&toward).forecast(), per_share(100_000));
        assert_eq!(field(&toward).reduction(), per_share(10_214));
        assert_eq!(
            pull(&toward),
            Pull::Kept {
                value: per_share(100_000),
                reduction: per_share(10_214)
            }
        );
        let against = scored(-0.5);
        assert_eq!(field(&against).forecast(), per_share(-100_000));
        assert_eq!(
            pull(&against),
            Pull::Kept {
                value: per_share(-100_000),
                reduction: per_share(10_214)
            }
        );
        let still = scored(0.0);
        assert_eq!(field(&still).forecast(), PerShare::ZERO);
        assert_eq!(
            pull(&still),
            Pull::Kept {
                value: PerShare::ZERO,
                reduction: per_share(10_214)
            }
        );
        let refusal = ReadRefusal::NoQuoteYet {
            symbol: symbol("AAA"),
        };
        let unread = decide(HeldReads::new([&symbol("AAA")], |_| {
            Err(Unscored::Unread(refusal.clone()))
        }));
        assert_eq!(
            unread.wants()[&symbol("AAA")],
            Want::Keep {
                holding: flat,
                rescore: Rescore::Unscored(Unscored::Unread(refusal)),
            }
        );
    }

    /// An entry the book never filled is not renewed by the next admission on its side, which enters again.
    #[test]
    fn test_an_unfilled_entry_enters_again_on_the_next_admission() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let again = on_read(&mut strategy, &book(&[]), "AAA", 1, 1.0);
        assert!(
            matches!(again.wants()[&symbol("AAA")], Want::Enter { .. }),
            "{again:?}"
        );
        assert_eq!(again.tally().admitted_count(), 1);
    }

    /// An admitted sell at the 9.99 bid of $1,000 shorts 100 whole shares, since a broker lends no fraction.
    #[test]
    fn test_an_admitted_sell_enters_whole_shares_short() {
        let mut strategy = forecasting();
        let decided = on_read(&mut strategy, &book(&[]), "AAA", 1, -1.0);
        let want = decided.wants()[&symbol("AAA")].clone();
        let Want::Enter { holding, .. } = want else {
            panic!("{want:?}");
        };
        assert_eq!(
            holding,
            Holding::short(Shares::from_units(100_000_000)).unwrap()
        );
        assert_eq!(strategy.unentered().total(), 0);
    }

    /// A renewal prices its candidate, so the floor span counts it, without counting another admission.
    #[test]
    fn test_a_renewal_counts_its_floor_but_no_admission() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let held = book(&[("AAA", 99_900_099)]);
        let renewed = on_read(&mut strategy, &held, "AAA", 30, 1.0);
        assert_eq!(renewed.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(renewed.tally().admitted_count(), 0);
    }

    /// A held entry keeps wanting the size it entered under its admission, not what the book holds part way, so a roll
    /// into it from flat only ever raises the holding as it progresses.
    #[test]
    fn test_a_held_entry_wants_its_entered_size_through_a_roll() {
        use crate::common::strategy::{Progress, roll_decided};
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let half = book(&[("AAA", 49_950_049)]);
        let kept = on_read(&mut strategy, &half, "BBB", 1, 0.0);
        assert!(
            matches!(
                kept.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(99_900_099))
            ),
            "{kept:?}"
        );
        let rolled = roll_decided(
            &Decided::flat(),
            &kept,
            &half,
            Progress::new(600_000).unwrap(),
            crate::common::strategy::Clearing::Alone,
        );
        assert_eq!(
            rolled.wants()[&symbol("AAA")].holding(),
            Holding::Long(Shares::from_units(59_940_059))
        );
        assert_eq!(kept.tally().admitted_count(), 0);
    }

    /// A partly filled entry tops up only until its name's next read; a declining read keeps what the book holds, then
    /// and at every decision after, past the horizon.
    #[test]
    fn test_a_declining_read_stops_the_top_up_at_what_is_held() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let partial = book(&[("AAA", 49_950_049)]);
        let held = unoffered(49_950_049);
        let declined = on_read(&mut strategy, &partial, "AAA", 1, 0.0);
        assert_eq!(declined.wants()[&symbol("AAA")], held);
        let after = on_read(&mut strategy, &partial, "BBB", 2, 0.0);
        assert_eq!(after.wants()[&symbol("AAA")], held);
        let past = on_read(&mut strategy, &partial, "BBB", 61, 0.0);
        assert_eq!(past.wants()[&symbol("AAA")], held);
    }

    /// A same-side admission while the entry is partly filled renews its licence at the fresh read's admission and
    /// tops up to the entered size again, after a declining read stopped it.
    #[test]
    fn test_a_renewal_keeps_the_entered_size_under_the_fresh_admission() {
        let admission = |decided: &Decided| match decided.wants()[&symbol("AAA")].clone() {
            Want::Enter { holding, expected } => (holding, expected),
            want @ (Want::Keep { .. } | Want::Exercise { .. }) => panic!("{want:?}"),
        };
        let mut strategy = forecasting();
        let (_, entered) = admission(&on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0));
        let partial = book(&[("AAA", 49_950_049)]);
        on_read(&mut strategy, &partial, "AAA", 1, 0.0);
        let (holding, renewed) = admission(&on_read(&mut strategy, &partial, "AAA", 2, 2.0));
        let (_, fresh) = admission(&on_read(&mut forecasting(), &book(&[]), "AAA", 2, 2.0));
        assert_eq!(holding, Holding::Long(Shares::from_units(99_900_099)));
        assert_eq!(renewed, fresh);
        assert_ne!(renewed, entered);
    }

    /// A run resuming the session keeps what an earlier run held open, at what the book holds and without topping it
    /// up until a read renews it, where a run that resumed nothing wants it flat; what is held is journaled as written
    /// here, and a record journaled while positions were held to a horizon resumes the same.
    #[test]
    fn test_a_resumed_run_keeps_what_an_earlier_run_held_open() {
        let mut earlier = forecasting();
        on_read(&mut earlier, &book(&[]), "AAA", 0, 1.0);
        let held = earlier.held();
        assert_eq!(
            serde_json::to_value(&held).unwrap(),
            serde_json::json!({
                "AAA": {"side": "buy", "shares": 99_900_099}
            })
        );
        let horizoned: Held = serde_json::from_value(serde_json::json!({
            "AAA": {"side": "buy", "shares": 99_900_099, "until": {"instant": "2026-03-02T15:01:00Z"}}
        }))
        .unwrap();
        assert_eq!(horizoned, held);
        let partial = book(&[("AAA", 49_950_049)]);
        let mut resumed = forecasting();
        resumed.resume(&held);
        assert_eq!(resumed.held(), held);
        let kept = unoffered(49_950_049);
        assert_eq!(
            on_read(&mut resumed, &partial, "BBB", 30, 0.0).wants()[&symbol("AAA")],
            kept
        );
        let renewed = on_read(&mut resumed, &partial, "AAA", 40, 1.0);
        assert!(
            matches!(
                renewed.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(99_900_099))
            ),
            "{renewed:?}"
        );
        assert_eq!(
            on_read(&mut forecasting(), &partial, "BBB", 30, 0.0).wants()[&symbol("AAA")],
            unoffered(0)
        );
    }

    /// A filled position stays monotonically non-decreasing across the admission boundary under priced couplings, and
    /// a partially filled entry respects its exit cost when relaxing below what the book holds.
    #[test]
    fn test_a_filled_and_partial_entry_respect_exit_cost_under_priced_couplings() {
        use crate::common::book::Cash;
        use crate::common::covariance::Covariance;
        use crate::common::energy::{
            Couplings, Energy, HorizonScale, SharpeHundredths, Temperature,
        };
        use crate::common::market::Price;
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::time::calendar::SessionPhase;

        let dollar = 1_000_000_000_000_i128;
        let couplings = Couplings::Priced {
            covariance: Covariance::new(
                vec![symbol("AAA"), symbol("BBB")],
                vec![2_500_000_000, 0, 0, 2_500_000_000],
            )
            .unwrap(),
            temperature: Temperature::derived(
                SharpeHundredths::new(50),
                Cash::from_units(20_000 * dollar),
            )
            .unwrap(),
            horizon: HorizonScale::day(),
            net: crate::common::energy::fixtures::band(100_000),
        };
        let solve = |book: &Book, decided: &Decided| {
            let limits = Limits::new(
                Cash::from_units(100_000 * dollar),
                Cash::from_units(50_000 * dollar),
                Cash::from_units(1_000 * dollar),
                Cash::from_units(1_000 * dollar),
                chrono::TimeDelta::minutes(15),
            )
            .unwrap();
            let price = |_: &Symbol| Some(Price::from_ticks(10_000_000).unwrap());
            let problem = formulate(
                &limits,
                SessionPhase::Open {
                    until_close: chrono::TimeDelta::hours(2),
                },
                book.value(price).unwrap(),
                book,
                Ok(&NameLosses::default()),
                price,
                Objective::Joint(Energy::of(decided, couplings.clone())),
                &Venue::Unrestricted,
            )
            .unwrap();
            Solver::Quadratic
                .solve(&problem)
                .target()
                .holdings()
                .get(&symbol("AAA"))
                .map_or(0, |holding| holding.position().units())
        };
        let decide_with_held = |strategy: &mut Forecasting, book: &Book, imbalance: f64| {
            let trigger = read("AAA", 10, imbalance);
            let held = HeldReads::new([&symbol("AAA")], |_| Ok(trigger.clone()));
            strategy.decide(
                Decision {
                    state: &MarketState::default(),
                    book,
                    trigger: Trigger::Read(&trigger),
                    couplings: &crate::common::couplings::CouplingsSource::declared(),
                    held: &held,
                },
                &cost(),
            )
        };

        let filled = Book::reported(
            Cash::from_units(20_000 * dollar),
            [(symbol("AAA"), Position::from_units(99_900_099))],
        );
        let mut inside_strategy = forecasting();
        on_read(&mut inside_strategy, &book(&[]), "AAA", 0, 1.0);
        let inside = decide_with_held(&mut inside_strategy, &filled, 0.101);
        let mut admitted_strategy = forecasting();
        on_read(&mut admitted_strategy, &book(&[]), "AAA", 0, 1.0);
        let admitted = decide_with_held(&mut admitted_strategy, &filled, 0.102);
        let kept_inside = solve(&filled, &inside);
        let kept_admitted = solve(&filled, &admitted);
        assert_eq!(kept_inside, 78_482_718);
        assert_eq!(kept_admitted, 78_998_814);
        assert!(kept_admitted >= kept_inside);

        let partial = Book::reported(
            Cash::from_units(20_000 * dollar),
            [(symbol("AAA"), Position::from_units(6_000_000))],
        );
        let mut partial_strategy = forecasting();
        on_read(&mut partial_strategy, &book(&[]), "AAA", 0, 1.0);
        let renewed = decide_with_held(&mut partial_strategy, &partial, 0.102);
        assert!(
            matches!(renewed.wants()[&symbol("AAA")], Want::Enter { .. }),
            "{renewed:?}"
        );
        assert_eq!(solve(&partial, &renewed), 6_000_000);
    }

    /// A partially filled top-up retires to keeping when its held read is refused, and a fresh admitted read on that
    /// name renews it again.
    #[test]
    fn test_a_partially_filled_top_up_retires_when_its_held_read_is_refused() {
        use crate::common::fold::ReadRefusal;
        let partial = book(&[("AAA", 49_950_049)]);
        let aged = Unscored::Aged {
            age: chrono::TimeDelta::seconds(61),
            horizon: chrono::TimeDelta::seconds(60),
        };
        let stale = Unscored::Stale {
            lag: chrono::TimeDelta::seconds(5),
            bound: chrono::TimeDelta::seconds(1),
        };
        let unread = Unscored::Unread(ReadRefusal::NoQuoteYet {
            symbol: symbol("AAA"),
        });
        for refusal in [aged.clone(), stale, unread] {
            let mut strategy = forecasting();
            on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
            let trigger = read("BBB", 61, 0.0);
            let held = HeldReads::new([&symbol("AAA")], |_| Err(refusal.clone()));
            let decided = strategy.decide(
                Decision {
                    state: &MarketState::default(),
                    book: &partial,
                    trigger: Trigger::Read(&trigger),
                    couplings: &crate::common::couplings::CouplingsSource::declared(),
                    held: &held,
                },
                &cost(),
            );
            assert_eq!(
                decided.wants()[&symbol("AAA")],
                Want::Keep {
                    holding: Holding::Long(Shares::from_units(49_950_049)),
                    rescore: Rescore::Unscored(refusal),
                }
            );
            // Once retired, another symbol's read without a fresh renewal keeps what the book holds.
            let later = on_read(&mut strategy, &partial, "BBB", 62, 0.0);
            assert_eq!(later.wants()[&symbol("AAA")], unoffered(49_950_049));
            // A fresh admitted read on AAA renews the top-up back to the entered size.
            let renewed = on_read(&mut strategy, &partial, "AAA", 63, 1.0);
            assert!(
                matches!(
                    renewed.wants()[&symbol("AAA")],
                    Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(99_900_099))
                ),
                "{renewed:?}"
            );
        }
        // A declined held read (NaN feature) also retires the top-up.
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let trigger = read("BBB", 10, 0.0);
        let held = HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 10, f64::NAN)));
        let decided = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&trigger),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &held,
            },
            &cost(),
        );
        assert!(
            matches!(
                decided.wants()[&symbol("AAA")],
                Want::Keep {
                    holding,
                    rescore: Rescore::Unscored(Unscored::Declined(_)),
                } if holding == Holding::Long(Shares::from_units(49_950_049))
            ),
            "{decided:?}"
        );
    }

    /// A closed keeping position does not masquerade as a resting order on the next delta-licensed entry at a new size.
    #[test]
    fn test_a_closed_keeping_position_does_not_corrupt_a_later_delta_entry() {
        use crate::common::decision::fixtures::{instant, read_at};
        use crate::common::market::Price;
        use crate::common::market::quote_bars::StandingQuote;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let filled = book(&[("AAA", 99_900_099)]);
        // Transition to Keeping on a declining read; then the solver exits the book to flat.
        on_read(&mut strategy, &filled, "AAA", 1, 0.0);
        assert_eq!(
            strategy.held(),
            Held(BTreeMap::from([(
                symbol("AAA"),
                HeldOpen {
                    side: Side::Buy,
                    shares: Shares::from_units(99_900_099),
                }
            )]))
        );
        // After the exit fills (book is flat), an inside-floor buy arrives at $20.01 ask -> 49.975012 shares.
        let higher_touch = StandingQuote::new(
            instant(2),
            Price::from_ticks(19_990_000).unwrap(),
            Price::from_ticks(20_010_000).unwrap(),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        let re_entry = read_at(
            "AAA",
            2,
            0.05,
            DecisionQuote::Quoted(LastQuote::of_standing(&higher_touch)),
        );
        let entered = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &book(&[]),
                trigger: Trigger::Read(&re_entry),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::default(),
            },
            &cost(),
        );
        assert!(
            matches!(
                entered.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(49_975_012))
            ),
            "{entered:?}"
        );
        assert_eq!(
            strategy.held(),
            Held(BTreeMap::from([(
                symbol("AAA"),
                HeldOpen {
                    side: Side::Buy,
                    shares: Shares::from_units(49_975_012),
                }
            )]))
        );
        let new_filled = book(&[("AAA", 49_975_012)]);
        let renewed = on_read(&mut strategy, &new_filled, "AAA", 3, 1.0);
        assert_eq!(
            renewed.wants()[&symbol("AAA")].holding(),
            Holding::Long(Shares::from_units(49_975_012))
        );
    }

    /// End-to-end lifecycle through `Forecasting::decide -> Energy::of -> Solver::Quadratic`: non-clearing negative
    /// forecasts and aged held reads keep the position, a clearing negative forecast exits it to flat, a subsequent
    /// decision on the flat book clears `held()`, and a fresh admitted read re-enters cleanly.
    #[test]
    fn test_end_to_end_held_position_lifecycle_through_quadratic_solver() {
        use crate::common::book::Cash;
        use crate::common::energy::{Couplings, Energy};
        use crate::common::market::Price;
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::time::calendar::SessionPhase;

        let dollar = 1_000_000_000_000_i128;
        let solve = |book: &Book, decided: &Decided| {
            let limits = Limits::new(
                Cash::from_units(100_000 * dollar),
                Cash::from_units(50_000 * dollar),
                Cash::from_units(1_000 * dollar),
                Cash::from_units(1_000 * dollar),
                chrono::TimeDelta::minutes(15),
            )
            .unwrap();
            let price = |_: &Symbol| Some(Price::from_ticks(10_000_000).unwrap());
            let problem = formulate(
                &limits,
                SessionPhase::Open {
                    until_close: chrono::TimeDelta::hours(2),
                },
                book.value(price).unwrap(),
                book,
                Ok(&NameLosses::default()),
                price,
                Objective::Joint(Energy::of(decided, Couplings::Declared)),
                &Venue::Unrestricted,
            )
            .unwrap();
            Solver::Quadratic
                .solve(&problem)
                .target()
                .holdings()
                .get(&symbol("AAA"))
                .copied()
        };
        let decide_bbb = |strategy: &mut Forecasting, book: &Book, held: HeldReads| {
            let trigger = read("BBB", 20, 0.0);
            strategy.decide(
                Decision {
                    state: &MarketState::default(),
                    book,
                    trigger: Trigger::Read(&trigger),
                    couplings: &crate::common::couplings::CouplingsSource::declared(),
                    held: &held,
                },
                &cost(),
            )
        };

        let mut strategy = forecasting();
        let flat_book = Book::funded(Cash::from_units(20_000 * dollar));
        let entered = on_read(&mut strategy, &flat_book, "AAA", 0, 1.0);
        assert_eq!(
            solve(&flat_book, &entered),
            Some(Holding::Long(Shares::from_units(99_900_099)))
        );

        let filled = Book::reported(
            Cash::from_units(20_000 * dollar),
            [(symbol("AAA"), Position::from_units(99_900_099))],
        );
        // Non-clearing negative forecast (-10_000 vs reduction 10_214) keeps the position.
        let mild_against = decide_bbb(
            &mut strategy,
            &filled,
            HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 10, -0.05))),
        );
        assert_eq!(
            solve(&filled, &mild_against),
            Some(Holding::Long(Shares::from_units(99_900_099)))
        );

        // Aged held read keeps the position at what the book holds.
        let aged = decide_bbb(
            &mut strategy,
            &filled,
            HeldReads::new([&symbol("AAA")], |_| {
                Err(Unscored::Aged {
                    age: chrono::TimeDelta::seconds(61),
                    horizon: chrono::TimeDelta::seconds(60),
                })
            }),
        );
        assert_eq!(
            solve(&filled, &aged),
            Some(Holding::Long(Shares::from_units(99_900_099)))
        );

        // Clearing negative forecast (-12_000 clears reduction 10_214) exits to flat.
        let clearing = decide_bbb(
            &mut strategy,
            &filled,
            HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 15, -0.06))),
        );
        assert_eq!(solve(&filled, &clearing), None);

        // Once the exit fills and the book is flat, the next decision clears `held()`.
        decide_bbb(&mut strategy, &flat_book, HeldReads::default());
        assert!(strategy.held().is_empty());

        // A fresh admitted read on AAA re-enters cleanly.
        let re_entered = on_read(&mut strategy, &flat_book, "AAA", 30, 1.0);
        assert_eq!(
            solve(&flat_book, &re_entered),
            Some(Holding::Long(Shares::from_units(99_900_099)))
        );
        assert_eq!(
            strategy.held(),
            Held(BTreeMap::from([(
                symbol("AAA"),
                HeldOpen {
                    side: Side::Buy,
                    shares: Shares::from_units(99_900_099),
                }
            )]))
        );
    }
}
