//! The live forecast strategy: a fitted model read at each traded name's read, one position per name entered only on
//! an admitted candidate and kept while its live field does not clear its exit, so every exit only reduces.

use std::collections::BTreeMap;

use crate::common::book::{Position, Side};
use crate::common::cost::admission::{Admitted, Expected};
use crate::common::cost::model::{AdmissionRefusal, CostModel};
use crate::common::decision::{ForecastModel, Sizing, assessed, forecast_along};
use crate::common::fold::timing::Horizon;
use crate::common::market::state::MarketState;
use crate::common::market::{SHARE_SCALE, Shares, Symbol};
use crate::common::monoid::Tally;
use crate::common::strategy::{Decide, Decided, Decision, Trigger, Unscored};

/// One name's active top-up: the entered share target and the admitted candidate that priced it, inserted on an
/// admitted entry and retained across decisions only while the book holds a partial position on its side and any
/// offered live read remains admitted on that side.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TopUp {
    shares: Shares,
    admitted: Admitted,
}

/// How a priced triggering read may act against the book.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ReadAdmission {
    /// Admitted alone on a side the book does not hold: enters and starts topping up.
    Enter(Admitted),
    /// Admitted alone on a side the book already holds: sizes fresh and tops up only past what the book holds.
    Renew(Admitted),
    /// Inside its own floor on a side the book does not hold: offered for this decision's whole-delta solve only.
    Delta(Expected),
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

/// Enters every priced candidate on a name the book does not hold on its side, forecast over `horizon`, and scores
/// every position in the book live along its side so the solve decides how long it is held; unscored positions stay at
/// what the book holds with their cause, and only a candidate admitted alone tops up an existing same-side holding.
#[derive(Debug, Clone)]
pub struct Forecasting {
    model: ForecastModel,
    horizon: Horizon,
    sizing: Sizing,
    topping_up: BTreeMap<Symbol, TopUp>,
    buffer: Vec<f64>,
    unentered: Tally<Unentered>,
}

impl PartialEq for Forecasting {
    /// Two strategies are equal in what they would decide next: model, horizon, sizing and active top-ups.
    fn eq(&self, other: &Self) -> bool {
        (&self.model, self.horizon, self.sizing, &self.topping_up)
            == (&other.model, other.horizon, other.sizing, &other.topping_up)
    }
}

impl Forecasting {
    pub fn new(model: ForecastModel, horizon: Horizon, sizing: Sizing) -> Self {
        Self {
            model,
            horizon,
            sizing,
            topping_up: BTreeMap::new(),
            buffer: Vec::new(),
            unentered: Tally::default(),
        }
    }

    /// Reads that entered nothing, by why.
    pub fn unentered(&self) -> &Tally<Unentered> {
        &self.unentered
    }

    /// The read's entry if `read` is priced, sized and allowed against the book: a fresh admission on an unheld side
    /// enters and starts topping up; a fresh admission on an already-held side sizes fresh and tops up only when the
    /// book holds less than that size; an inside-floor candidate enters only for this decision's whole-delta solve on
    /// an unheld side and never tops up.
    fn on_read(&mut self, decision: Decision<'_>, cost: &CostModel, decided: Decided) -> Decided {
        let Trigger::Read(read) = decision.trigger else {
            return decided;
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
        let side = expected.side();
        let held_on_side = holds_on(decision.book.position(&symbol), side);
        let admission = match (expected.clone().admit(), held_on_side) {
            (Ok(admitted), true) => ReadAdmission::Renew(admitted),
            (Ok(admitted), false) => ReadAdmission::Enter(admitted),
            // On a held name a field inside its floor leaves it to live rescoring rather than emitting an entry.
            (Err(AdmissionRefusal::InsideFloor { .. }), true) => {
                self.unentered.add(Unentered::Declined);
                return decided.priced(floor);
            }
            (Err(AdmissionRefusal::InsideFloor { .. }), false) => {
                self.unentered.add(Unentered::Declined);
                ReadAdmission::Delta(expected)
            }
            (Err(AdmissionRefusal::OutOfRange(_)), true | false) => {
                self.unentered.add(Unentered::Declined);
                return decided;
            }
        };
        let touch = read
            .touch()
            .standing()
            .expect("a priced read was priced at a standing touch");
        let entry = match side {
            Side::Buy => touch.ask(),
            Side::Sell => touch.bid(),
        };
        // A short opens only whole shares, as the laboratory's ledger opens one.
        let shares = self
            .sizing
            .shares(&touch, side, entry)
            .map(|sized| match side {
                Side::Buy => sized,
                Side::Sell => Shares::from_units(sized.units() - sized.units() % SHARE_SCALE),
            })
            .filter(|shares| !shares.is_zero());
        let Some(shares) = shares else {
            match admission {
                ReadAdmission::Enter(_) | ReadAdmission::Renew(_) => {
                    self.unentered.add(Unentered::Unsized);
                }
                ReadAdmission::Delta(_) => {}
            }
            return decided.priced(floor);
        };
        match admission {
            ReadAdmission::Renew(admitted) => {
                if holds_at_least(decision.book.position(&symbol), side, shares) {
                    return decided.priced(floor);
                }
                match decided.clone().top_up(
                    decision.book,
                    symbol.clone(),
                    shares,
                    admitted.expected().clone(),
                ) {
                    Ok(renewed) => {
                        self.topping_up.insert(symbol, TopUp { shares, admitted });
                        renewed.priced(floor)
                    }
                    Err(_) => {
                        self.unentered.add(Unentered::Refused);
                        decided.priced(floor)
                    }
                }
            }
            ReadAdmission::Enter(admitted) => {
                match decided.clone().enter(
                    decision.book,
                    symbol.clone(),
                    shares,
                    admitted.expected().clone(),
                ) {
                    Ok(entered) => {
                        self.topping_up.insert(symbol, TopUp { shares, admitted });
                        entered
                    }
                    Err(_) => {
                        self.unentered.add(Unentered::Refused);
                        decided.priced(floor)
                    }
                }
            }
            ReadAdmission::Delta(expected) => {
                match decided
                    .clone()
                    .enter(decision.book, symbol, shares, expected)
                {
                    Ok(entered) => entered,
                    Err(_) => decided.priced(floor),
                }
            }
        }
    }
}

impl Decide for Forecasting {
    fn decide(&mut self, decision: Decision<'_>, cost: &CostModel) -> Decided {
        let trigger_symbol = match decision.trigger {
            Trigger::Read(read) => Some(read.symbol()),
            Trigger::Bar { .. } => None,
        };
        // A triggering read supersedes its name's top-up; otherwise keep a top-up only on a partial same-side position
        // whose offered live read remains admitted on that side, refreshing the admission while keeping the size.
        self.topping_up.retain(|symbol, top_up| {
            if trigger_symbol == Some(symbol) {
                return false;
            }
            let side = top_up.admitted.expected().side();
            let held = decision.book.position(symbol);
            if !holds_on(held, side) || holds_at_least(held, side, top_up.shares) {
                return false;
            }
            match decision.held.get(symbol) {
                Ok(read) => match assessed(&self.model, cost, read, &mut self.buffer).priced {
                    Ok(live_expected) if live_expected.side() == side => {
                        match live_expected.admit() {
                            Ok(live_admitted) => {
                                top_up.admitted = live_admitted;
                                true
                            }
                            Err(
                                AdmissionRefusal::InsideFloor { .. }
                                | AdmissionRefusal::OutOfRange(_),
                            ) => false,
                        }
                    }
                    Ok(_) | Err(_) => false,
                },
                Err(Unscored::Unoffered) => true,
                Err(
                    Unscored::Aged { .. }
                    | Unscored::Stale { .. }
                    | Unscored::Unread(_)
                    | Unscored::Declined(_)
                    | Unscored::OutOfRange(_)
                    | Unscored::OpposingSide { .. }
                    | Unscored::Unforecast,
                ) => false,
            }
        });
        // Every surviving active top-up wants its entered size under its live admitted candidate.
        let kept = self
            .topping_up
            .iter()
            .fold(Decided::flat(), |decided, (symbol, top_up)| {
                match decided.clone().top_up(
                    decision.book,
                    symbol.clone(),
                    top_up.shares,
                    top_up.admitted.expected().clone(),
                ) {
                    Ok(holding) => holding,
                    // Unreachable while the side is checked and shorts are whole, leaving rescore below to keep it.
                    Err(_) => decided,
                }
            });
        let decided = self.on_read(decision, cost, kept);
        // Each name the book holds outside an active top-up is scored live along its side, or kept at what the book
        // holds with its cause when unscored.
        decision
            .book
            .positions()
            .keys()
            .fold(decided, |decided, symbol| {
                decided.rescored(decision.book, symbol, |held| {
                    let read = decision.held.get(symbol)?;
                    forecast_along(&self.model, cost, read, held, &mut self.buffer)
                        .map_err(Unscored::Declined)
                })
            })
    }

    fn horizon(&self, _: &MarketState) -> Option<Horizon> {
        Some(self.horizon)
    }
}

#[cfg(test)]
mod tests {
    use crate::common::cost::impact::Impact;
    use std::num::NonZeroU32;

    use super::*;
    use crate::common::book::{Book, Cash, Position};
    use crate::common::decision::DepthCap;
    use crate::common::decision::fixtures::{cost, model, read, symbol};
    use crate::common::market::state::MarketState;
    use crate::common::market::{DollarVolume, Shares};
    use crate::common::strategy::{HeldReads, Holding, Want};

    /// $1,000 a trade, uncapped.
    fn sizing() -> Sizing {
        Sizing::new(
            DollarVolume::from_units(1_000 * 1_000_000_000_000),
            DepthCap::Uncapped,
        )
        .unwrap()
    }

    /// A long hold of `units` whose read the decision was never offered.
    fn unoffered(units: u64) -> Want {
        Want::Hold {
            holding: Holding::Long(Shares::from_units(units)),
            cause: Unscored::Unoffered,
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
        use crate::common::energy::{Couplings, Energy, Placement};
        let mut strategy = forecasting();
        let inside = on_read(&mut strategy, &book(&[]), "AAA", 1, 0.1);
        assert!(
            matches!(inside.wants()[&symbol("AAA")], Want::Enter { .. }),
            "{inside:?}"
        );
        assert_eq!(
            Energy::of(&inside, Couplings::Declared, Impact::default()).placement(&symbol("AAA")),
            Placement::Book
        );
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(inside.tally().admitted_count(), 0);
        assert_eq!(strategy.unentered().total(), 1);
        let long = book(&[("AAA", 50_000_000)]);
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 1, 1.0);
        let opposed = on_read(&mut strategy, &long, "AAA", 2, -1.0);
        assert_eq!(opposed.wants()[&symbol("AAA")], unoffered(50_000_000));
        assert_eq!(opposed.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(
            strategy.unentered().counts().keys().collect::<Vec<_>>(),
            [&Unentered::Refused]
        );
        assert_eq!(strategy.unentered().total(), 1);
    }

    /// An entry is held at what the book holds, kept by live scoring past its horizon, which sets only what the model
    /// forecasts over.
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
            past.target(&held).holdings().keys().collect::<Vec<_>>(),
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

    /// With the book as the single source of truth, a read inside the floor on a held name does not emit an entry,
    /// counts its floor, and leaves the book's position kept at what the book holds when unscored.
    #[test]
    fn test_an_inside_floor_read_on_an_existing_holding_keeps_at_book_without_entering() {
        let mut strategy = forecasting();
        let held = book(&[("AAA", 50_000_000)]);
        let inside = on_read(&mut strategy, &held, "AAA", 1, 0.1);
        assert_eq!(
            inside.wants()[&symbol("AAA")],
            unoffered(50_000_000),
            "{inside:?}"
        );
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(strategy.unentered().total(), 1);
        let later = on_read(&mut strategy, &held, "BBB", 2, 0.0);
        assert_eq!(
            later.wants()[&symbol("AAA")],
            unoffered(50_000_000),
            "{later:?}"
        );
    }

    /// Consecutive reads inside the floor on an unfilled name stop the stale top-up, offer only their own delta
    /// candidates without creating a top-up, and a late partial fill is kept at what the book holds without topping up.
    #[test]
    fn test_inside_floor_reads_stop_stale_top_up_and_keep_a_late_fill_at_book() {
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
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
        let partial = book(&[("AAA", 49_950_049)]);
        let kept = on_read(&mut strategy, &partial, "BBB", 40, 0.0);
        assert_eq!(kept.wants()[&symbol("AAA")], unoffered(49_950_049));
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
        use crate::common::energy::{Couplings, Energy, Field};
        let energy = |imbalance: f64| {
            let decided = on_read(&mut forecasting(), &book(&[]), "AAA", 1, imbalance);
            assert!(
                matches!(decided.wants()[&symbol("AAA")], Want::Enter { .. }),
                "{decided:?}"
            );
            let energy = Energy::of(&decided, Couplings::Declared, Impact::default());
            (
                energy.fields()[&symbol("AAA")],
                energy.transition(&symbol("AAA")),
            )
        };
        let per_share = |millionths| PerShare::from_millionths(millionths).unwrap();
        let wanted = Holding::Long(Shares::from_units(99_900_099));
        assert_eq!(
            energy(0.01),
            (
                Field::Priced {
                    wanted,
                    value: per_share(2_000),
                    reduction: per_share(10_214),
                },
                per_share(20_214)
            )
        );
        assert_eq!(
            energy(0.1005),
            (
                Field::Priced {
                    wanted,
                    value: per_share(20_100),
                    reduction: per_share(10_214),
                },
                per_share(20_214)
            )
        );
    }

    /// A name the book holds is scored at each decision by its signed forecast along its holding and its exit cost,
    /// with no exit netted: a forecast against it carries a negative value, one of nothing carries zero, and one unread
    /// is kept at what the book holds with its cause.
    #[test]
    fn test_a_held_name_is_scored_along_its_holding() {
        use crate::common::cost::PerShare;
        use crate::common::energy::{Couplings, Energy, Field};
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
        let per_share = |millionths| PerShare::from_millionths(millionths).unwrap();
        let held_field = |decided: &Decided| match &decided.wants()[&symbol("AAA")] {
            Want::Keep(field) => *field,
            other @ (Want::Hold { .. } | Want::Enter { .. } | Want::Exercise { .. }) => {
                panic!("{other:?}")
            }
        };
        let energy_field = |decided: &Decided| {
            Energy::of(decided, Couplings::Declared, Impact::default()).fields()[&symbol("AAA")]
        };
        let toward = scored(0.5);
        assert_eq!(held_field(&toward).forecast(), per_share(100_000));
        assert_eq!(held_field(&toward).reduction(), per_share(10_214));
        assert_eq!(
            energy_field(&toward),
            Field::Kept {
                value: per_share(100_000),
                reduction: per_share(10_214)
            }
        );
        let against = scored(-0.5);
        assert_eq!(held_field(&against).forecast(), per_share(-100_000));
        assert_eq!(
            energy_field(&against),
            Field::Kept {
                value: per_share(-100_000),
                reduction: per_share(10_214)
            }
        );
        let still = scored(0.0);
        assert_eq!(held_field(&still).forecast(), PerShare::ZERO);
        assert_eq!(
            energy_field(&still),
            Field::Kept {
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
            Want::Hold {
                holding: Holding::Long(Shares::whole(100).unwrap()),
                cause: Unscored::Unread(refusal),
            }
        );
    }

    /// An entry the book never filled is dropped on another symbol's decision (so a late partial fill does not top up
    /// on the stale admission), and enters again on the next admission.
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
        let other = on_read(&mut strategy, &book(&[]), "BBB", 2, 0.0);
        assert!(!other.wants().contains_key(&symbol("AAA")), "{other:?}");
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
        let late_partial = book(&[("AAA", 49_950_049)]);
        let kept = on_read(&mut strategy, &late_partial, "BBB", 3, 0.0);
        assert_eq!(kept.wants()[&symbol("AAA")], unoffered(49_950_049));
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
            rolled.wants()[&symbol("AAA")].holding_for(half.position(&symbol("AAA"))),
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
    /// sizes fresh at the current touch (no longer frozen to the original entry's share count).
    #[test]
    fn test_a_renewal_sizes_fresh_under_the_fresh_admission() {
        use crate::common::decision::fixtures::{instant, read_at};
        use crate::common::market::Price;
        use crate::common::market::quote_bars::StandingQuote;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let admission = |decided: &Decided| match decided.wants()[&symbol("AAA")].clone() {
            Want::Enter { holding, expected } => (holding, expected),
            want @ (Want::Hold { .. } | Want::Keep(_) | Want::Exercise { .. }) => {
                panic!("{want:?}")
            }
        };
        let mut strategy = forecasting();
        let (_, entered) = admission(&on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0));
        let partial = book(&[("AAA", 30_000_000)]);
        on_read(&mut strategy, &partial, "AAA", 1, 0.0);
        // At the same $10.01 touch, renewal sizes fresh to 99.900099 shares under the fresh admission.
        let (holding, renewed) = admission(&on_read(&mut strategy, &partial, "AAA", 2, 2.0));
        let (_, fresh) = admission(&on_read(&mut forecasting(), &book(&[]), "AAA", 2, 2.0));
        assert_eq!(holding, Holding::Long(Shares::from_units(99_900_099)));
        assert_eq!(renewed, fresh);
        assert_ne!(renewed, entered);
        // At a higher $20.01 touch ($1,000 -> 49.975012 shares), renewal sizes fresh to 49.975012 rather than 99.900099.
        let higher_touch = StandingQuote::new(
            instant(3),
            Price::from_ticks(19_990_000).unwrap(),
            Price::from_ticks(20_010_000).unwrap(),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        let higher_read = read_at(
            "AAA",
            3,
            2.0,
            DecisionQuote::Quoted(LastQuote::of_standing(&higher_touch)),
        );
        let at_higher = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&higher_read),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::default(),
            },
            &cost(),
        );
        assert!(
            matches!(
                at_higher.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(49_975_012))
            ),
            "{at_higher:?}"
        );
        // Renewing a partial fill stores the refreshed top-up so another symbol's read keeps topping up to 49.975012.
        let continued = on_read(&mut strategy, &partial, "BBB", 4, 0.0);
        assert!(
            matches!(
                continued.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(49_975_012))
            ),
            "{continued:?}"
        );
        // When the book already holds at least the fresh size (60 >= 49.975012), renewal keeps without emitting Enter.
        let larger = book(&[("AAA", 60_000_000)]);
        let kept = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &larger,
                trigger: Trigger::Read(&higher_read),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::default(),
            },
            &cost(),
        );
        assert_eq!(kept.wants()[&symbol("AAA")], unoffered(60_000_000));
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
    }

    /// A freshly constructed strategy (as after a mid-session restart) keeps what the book holds without needing
    /// journaled horizon state, and tops up only once a fresh same-side admission arrives.
    #[test]
    fn test_a_fresh_strategy_keeps_existing_book_holdings_without_shadow_state() {
        let partial = book(&[("AAA", 49_950_049)]);
        let mut restarted = forecasting();
        assert_eq!(
            on_read(&mut restarted, &partial, "BBB", 30, 0.0).wants()[&symbol("AAA")],
            unoffered(49_950_049)
        );
        let renewed = on_read(&mut restarted, &partial, "AAA", 40, 1.0);
        assert!(
            matches!(
                renewed.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(99_900_099))
            ),
            "{renewed:?}"
        );
        assert_eq!(renewed.tally().admitted_count(), 0);
        assert_eq!(renewed.tally().floor().unwrap().candidates().get(), 1);
    }

    /// A filled position stays monotonically non-decreasing across the admission boundary under priced couplings, and
    /// a partially filled entry respects its exit cost when relaxing below what the book holds.
    #[test]
    fn test_a_filled_and_partial_entry_respect_exit_cost_under_priced_couplings() {
        use crate::common::book::Cash;
        use crate::common::covariance::Covariance;
        use crate::common::energy::{Couplings, Energy, HorizonScale, RiskPrice, SharpeHundredths};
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
            risk_price: RiskPrice::derived(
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
                Objective::Joint(Energy::of(decided, couplings.clone(), Impact::default())),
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

    /// A partially filled top-up retires when its held read is refused or no longer clears same-side entry admission,
    /// refreshes its admission while it still clears, and a fresh admitted read on that name renews it again.
    #[test]
    fn test_a_partially_filled_top_up_retires_when_its_held_read_loses_admission() {
        use crate::common::cost::PerShare;
        use crate::common::energy::{Couplings, Energy, Placement};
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
                Want::Hold {
                    holding: Holding::Long(Shares::from_units(49_950_049)),
                    cause: refusal,
                }
            );
            assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
            // Once retired, another symbol's read without a fresh renewal keeps what the book holds.
            let later = on_read(&mut strategy, &partial, "BBB", 62, 0.0);
            assert_eq!(later.wants()[&symbol("AAA")], unoffered(49_950_049));
            // A fresh admitted read on AAA renews the top-up back to the freshly sized target.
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
                Want::Hold {
                    holding,
                    cause: Unscored::Declined(_),
                } if holding == Holding::Long(Shares::from_units(49_950_049))
            ),
            "{decided:?}"
        );
        // A same-side admitted read refreshes `Expected`; an inside-floor same-side read, an opposing-side admitted
        // read, or a mild/clearing adverse read retires the top-up into live `Want::Keep`.
        let mut live_gate = forecasting();
        let initial = on_read(&mut live_gate, &book(&[]), "AAA", 0, 1.0);
        let Want::Enter {
            expected: initial_expected,
            ..
        } = initial.wants()[&symbol("AAA")].clone()
        else {
            panic!("{initial:?}");
        };
        let refreshed = live_gate.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&read("BBB", 10, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 10, 2.0))),
            },
            &cost(),
        );
        let Want::Enter {
            holding: refreshed_holding,
            expected: refreshed_expected,
        } = refreshed.wants()[&symbol("AAA")].clone()
        else {
            panic!("{refreshed:?}");
        };
        assert_eq!(
            refreshed_holding,
            Holding::Long(Shares::from_units(99_900_099))
        );
        assert_ne!(refreshed_expected, initial_expected);
        assert_eq!(
            refreshed_expected.edge(),
            PerShare::from_millionths(390_000).unwrap()
        );
        // Same-side inside-floor live read (+0.05 -> +10_000 along long) retires via `admit()` refusal into RoomEnd.
        let inside_same_side = live_gate.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&read("BBB", 11, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 11, 0.05))),
            },
            &cost(),
        );
        assert!(
            live_gate.topping_up.is_empty(),
            "{:?}",
            live_gate.topping_up
        );
        let Want::Keep(inside_field) = inside_same_side.wants()[&symbol("AAA")] else {
            panic!("{inside_same_side:?}");
        };
        assert_eq!(
            inside_field.forecast(),
            PerShare::from_millionths(10_000).unwrap()
        );
        assert_eq!(
            Energy::of(&inside_same_side, Couplings::Declared, Impact::default())
                .placement(&symbol("AAA")),
            Placement::RoomEnd
        );
        // Strong opposing-side admitted live read (-1.0) must still retire via side mismatch into Flat.
        let mut opposing = forecasting();
        on_read(&mut opposing, &book(&[]), "AAA", 0, 1.0);
        let opposite_admitted = opposing.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&read("BBB", 11, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 11, -1.0))),
            },
            &cost(),
        );
        assert!(opposing.topping_up.is_empty(), "{:?}", opposing.topping_up);
        assert_eq!(
            Energy::of(&opposite_admitted, Couplings::Declared, Impact::default())
                .placement(&symbol("AAA")),
            Placement::Flat
        );
        let mut mild_strategy = forecasting();
        on_read(&mut mild_strategy, &book(&[]), "AAA", 0, 1.0);
        let mild = mild_strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&read("BBB", 11, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 11, -0.05))),
            },
            &cost(),
        );
        assert!(
            mild_strategy.topping_up.is_empty(),
            "{:?}",
            mild_strategy.topping_up
        );
        let Want::Keep(mild_field) = mild.wants()[&symbol("AAA")] else {
            panic!("{mild:?}");
        };
        assert_eq!(
            mild_field.forecast(),
            PerShare::from_millionths(-10_000).unwrap()
        );
        assert_eq!(
            Energy::of(&mild, Couplings::Declared, Impact::default()).placement(&symbol("AAA")),
            Placement::RoomEnd
        );
        let mut reversal = forecasting();
        on_read(&mut reversal, &book(&[]), "AAA", 0, 1.0);
        let exited = reversal.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial,
                trigger: Trigger::Read(&read("BBB", 12, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 12, -0.06))),
            },
            &cost(),
        );
        assert!(reversal.topping_up.is_empty(), "{:?}", reversal.topping_up);
        let Want::Keep(field) = exited.wants()[&symbol("AAA")] else {
            panic!("{exited:?}");
        };
        assert_eq!(
            field.forecast(),
            PerShare::from_millionths(-12_000).unwrap()
        );
        assert_eq!(
            Energy::of(&exited, Couplings::Declared, Impact::default()).placement(&symbol("AAA")),
            Placement::Flat
        );
    }

    /// End-to-end lifecycle through `Forecasting::decide -> Energy::of -> Solver::Quadratic`: non-clearing negative
    /// forecasts and aged held reads keep the position, a clearing negative forecast exits it to flat, a subsequent
    /// decision on the flat book leaves no stale top-up state, and a fresh admitted read re-enters cleanly.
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
                Objective::Joint(Energy::of(decided, Couplings::Declared, Impact::default())),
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
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);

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

        // Once the exit fills and the book is flat, no shadow state remains and a fresh admitted read re-enters cleanly.
        decide_bbb(&mut strategy, &flat_book, HeldReads::default());
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
        let re_entered = on_read(&mut strategy, &flat_book, "AAA", 30, 1.0);
        assert_eq!(
            solve(&flat_book, &re_entered),
            Some(Holding::Long(Shares::from_units(99_900_099)))
        );
        assert!(strategy.topping_up.contains_key(&symbol("AAA")));
    }

    /// `PartialEq` for `Forecasting` compares model, horizon, sizing, and active top-ups, ignoring `unentered` and the
    /// scratch buffer.
    #[test]
    fn test_forecasting_equality_tracks_active_top_ups() {
        let mut left = forecasting();
        let right = forecasting();
        assert_eq!(left, right);
        on_read(&mut left, &book(&[]), "AAA", 0, 1.0);
        assert_ne!(left, right);
        // Evicting the unfilled top-up on another symbol's read restores equality even though `unentered` differs.
        on_read(&mut left, &book(&[]), "BBB", 1, 0.0);
        assert_eq!(left.unentered().total(), 1);
        assert_eq!(right.unentered().total(), 0);
        assert_eq!(left, right);
    }

    /// A notional too small to open one whole short share counts `Unentered::Unsized` on both `Enter` and `Renew` and
    /// counts `Unentered::Declined` (never `Unsized`) on an inside-floor `Delta` candidate, pricing each floor.
    #[test]
    fn test_unsized_short_candidates_tally_unsized_on_admitted_reads_only() {
        let tiny_sizing = Sizing::new(
            DollarVolume::from_units(5 * 1_000_000_000_000),
            DepthCap::Uncapped,
        )
        .unwrap();
        let mut enter_strategy = Forecasting::new(
            model(),
            Horizon::After(NonZeroU32::new(60).unwrap()),
            tiny_sizing,
        );
        let entered = on_read(&mut enter_strategy, &book(&[]), "AAA", 1, -1.0);
        assert!(entered.wants().is_empty(), "{entered:?}");
        assert_eq!(entered.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(
            enter_strategy
                .unentered()
                .counts()
                .keys()
                .collect::<Vec<_>>(),
            [&Unentered::Unsized]
        );

        let mut renew_strategy = Forecasting::new(
            model(),
            Horizon::After(NonZeroU32::new(60).unwrap()),
            tiny_sizing,
        );
        let short_book = book(&[("AAA", -1_000_000)]);
        let renewed = on_read(&mut renew_strategy, &short_book, "AAA", 2, -1.0);
        assert_eq!(
            renewed.wants()[&symbol("AAA")],
            Want::Hold {
                holding: Holding::short(Shares::whole(1).unwrap()).unwrap(),
                cause: Unscored::Unoffered,
            }
        );
        assert_eq!(renewed.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(
            renew_strategy
                .unentered()
                .counts()
                .keys()
                .collect::<Vec<_>>(),
            [&Unentered::Unsized]
        );

        let mut delta_strategy = Forecasting::new(
            model(),
            Horizon::After(NonZeroU32::new(60).unwrap()),
            tiny_sizing,
        );
        let delta = on_read(&mut delta_strategy, &book(&[]), "AAA", 3, -0.1);
        assert!(delta.wants().is_empty(), "{delta:?}");
        assert_eq!(delta.tally().floor().unwrap().candidates().get(), 1);
        assert_eq!(
            delta_strategy
                .unentered()
                .counts()
                .keys()
                .collect::<Vec<_>>(),
            [&Unentered::Declined]
        );
    }

    /// Short-side lifecycle: admitted sell enters whole shares, partial short fill keeps topping up on another symbol's
    /// read, fresh same-side renewal resizes at a new touch, an inside-floor sell keeps at book without entering, and
    /// live weakening or reversal retires the top-up cleanly.
    #[test]
    fn test_short_side_lifecycle_top_up_renewal_and_live_retirement() {
        use crate::common::cost::PerShare;
        use crate::common::decision::fixtures::{instant, read_at};
        use crate::common::energy::{Couplings, Energy, Placement};
        use crate::common::market::Price;
        use crate::common::market::quote_bars::StandingQuote;
        use crate::common::market::state::LastQuote;
        use crate::common::order::DecisionQuote;

        let mut strategy = forecasting();
        let entered = on_read(&mut strategy, &book(&[]), "AAA", 0, -1.0);
        assert_eq!(entered.tally().admitted_count(), 1);
        assert!(
            matches!(
                entered.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::short(Shares::whole(100).unwrap()).unwrap()
            ),
            "{entered:?}"
        );
        // Partial short fill (-50 shares) continues topping up on another symbol's read while live read stays admitted.
        let partial_short = book(&[("AAA", -50_000_000)]);
        let continued = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial_short,
                trigger: Trigger::Read(&read("BBB", 1, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 1, -2.0))),
            },
            &cost(),
        );
        assert!(
            matches!(
                &continued.wants()[&symbol("AAA")],
                Want::Enter { holding, expected }
                    if *holding == Holding::short(Shares::whole(100).unwrap()).unwrap()
                        && expected.side() == Side::Sell
                        && expected.edge() == PerShare::from_millionths(390_000).unwrap()
            ),
            "{continued:?}"
        );
        // Fresh same-side renewal at $12.50 bid ($1,000 -> 80 whole shares short) resizes fresh to 80 shares.
        let higher_touch = StandingQuote::new(
            instant(2),
            Price::from_ticks(12_500_000).unwrap(),
            Price::from_ticks(12_520_000).unwrap(),
            Shares::whole(100).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        let higher_sell = read_at(
            "AAA",
            2,
            -1.0,
            DecisionQuote::Quoted(LastQuote::of_standing(&higher_touch)),
        );
        let renewed = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial_short,
                trigger: Trigger::Read(&higher_sell),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::default(),
            },
            &cost(),
        );
        assert!(
            matches!(
                renewed.wants()[&symbol("AAA")],
                Want::Enter { holding, .. } if holding == Holding::short(Shares::whole(80).unwrap()).unwrap()
            ),
            "{renewed:?}"
        );
        // Inside-floor sell on the held short keeps at book without entering.
        let inside = on_read(&mut strategy, &partial_short, "AAA", 3, -0.1);
        assert_eq!(
            inside.wants()[&symbol("AAA")],
            Want::Hold {
                holding: Holding::short(Shares::whole(50).unwrap()).unwrap(),
                cause: Unscored::Unoffered,
            }
        );
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
        // Re-arm short top-up, then verify mild adverse (+0.05 -> -10_000 along short) retires to RoomEnd and
        // clearing reversal (+0.06 -> -12_000 along short) retires to Flat.
        on_read(&mut strategy, &book(&[]), "AAA", 4, -1.0);
        let weakened = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial_short,
                trigger: Trigger::Read(&read("BBB", 5, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 5, 0.05))),
            },
            &cost(),
        );
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
        assert_eq!(
            Energy::of(&weakened, Couplings::Declared, Impact::default()).placement(&symbol("AAA")),
            Placement::RoomEnd
        );
        on_read(&mut strategy, &book(&[]), "AAA", 6, -1.0);
        let reversed = strategy.decide(
            Decision {
                state: &MarketState::default(),
                book: &partial_short,
                trigger: Trigger::Read(&read("BBB", 7, 0.0)),
                couplings: &crate::common::couplings::CouplingsSource::declared(),
                held: &HeldReads::new([&symbol("AAA")], |_| Ok(read("AAA", 7, 0.06))),
            },
            &cost(),
        );
        assert!(strategy.topping_up.is_empty(), "{:?}", strategy.topping_up);
        assert_eq!(
            Energy::of(&reversed, Couplings::Declared, Impact::default()).placement(&symbol("AAA")),
            Placement::Flat
        );
    }
}
