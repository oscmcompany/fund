//! The live forecast strategy: a fitted model read at each traded name's read, one position per name entered only on
//! an admitted candidate, held to its horizon and then exited, so every exit only reduces.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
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

/// Until when an open position is held.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Until {
    Instant(DateTime<Utc>),
    /// Held to the session's end, where the trader's flatten closes it.
    Close,
}

impl Until {
    fn from(at: DateTime<Utc>, horizon: Horizon) -> Self {
        match horizon {
            Horizon::After(seconds) => {
                Self::Instant(at + TimeDelta::seconds(i64::from(seconds.get())))
            }
            Horizon::Close => Self::Close,
        }
    }

    fn passed(self, now: DateTime<Utc>) -> bool {
        match self {
            Self::Instant(until) => until <= now,
            Self::Close => false,
        }
    }
}

/// One name's open position: the shares entered, until when it is held, and whether it still tops up to them under
/// the candidate that priced them, which it does only until the name's next read that does not renew it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Opened {
    ToppingUp {
        shares: Shares,
        expected: Expected,
        until: Until,
    },
    /// Keeping what the book holds on `side`, as after a read that did not renew it or in a run that resumed it.
    Keeping {
        shares: Shares,
        side: Side,
        until: Until,
    },
}

impl Opened {
    fn shares(&self) -> Shares {
        match self {
            Self::ToppingUp { shares, .. } | Self::Keeping { shares, .. } => *shares,
        }
    }

    fn side(&self) -> Side {
        match self {
            Self::ToppingUp { expected, .. } => expected.side(),
            Self::Keeping { side, .. } => *side,
        }
    }

    fn until(&self) -> Until {
        match self {
            Self::ToppingUp { until, .. } | Self::Keeping { until, .. } => *until,
        }
    }

    /// The position kept rather than topped up.
    fn keeping(&self) -> Self {
        Self::Keeping {
            shares: self.shares(),
            side: self.side(),
            until: self.until(),
        }
    }
}

/// One name's position held to its horizon as journaled, so a later run of the session keeps it until then.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldToHorizon {
    side: Side,
    shares: Shares,
    until: Until,
}

/// Each name a strategy holds to its horizon.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Held(BTreeMap<Symbol, HeldToHorizon>);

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

/// `decided` wanting `opened`'s name: its entered size under its candidate while topping up, what the book holds on its
/// side after, and nothing when the book holds nothing on that side.
fn held_want(decided: Decided, book: &Book, symbol: &Symbol, opened: &Opened) -> Decided {
    let held = book.position(symbol);
    let kept = |decided: Decided| match Holding::try_from(held) {
        Ok(holding) => decided.keep(book, symbol.clone(), holding),
        Err(_) => decided,
    };
    match (holds_on(held, opened.side()), opened) {
        (
            true,
            Opened::ToppingUp {
                shares, expected, ..
            },
        ) => {
            match decided
                .clone()
                .hold(book, symbol.clone(), *shares, expected.clone())
            {
                Ok(holding) => holding,
                // Unreachable while the side is checked and shorts are whole, but never exit on a refusal.
                Err(_) => kept(decided),
            }
        }
        (true, Opened::Keeping { .. }) => kept(decided),
        (false, _) => decided,
    }
}

/// What a name is on a read's side: held and opened by this strategy, held but never opened, opened but not yet held,
/// or neither.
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
            (false, Some(_)) => Self::Resting,
            (false, None) => Self::Unheld,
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

/// Enters every priced candidate on a name the book does not hold on its side for `horizon`, keeps until then, and lets
/// the name go flat after, so the solve and the whole delta's admission decide what trades; only a candidate admitted
/// alone renews or adopts a held name. Every position this strategy neither opened nor resumed is wanted flat at the
/// next decision, scored live so a priced solve may keep some of it: one a resumed session finds that no earlier run's
/// `held` names, or one a fill made after its entry left `open`, as when an unresolved order fills late.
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
        // A read that does not renew the name stops its top-up, keeping what the book holds until the horizon.
        let decided = match self.open.get_mut(read.symbol()) {
            Some(opened) => {
                *opened = opened.keeping();
                held_want(decided, decision.book, read.symbol(), opened)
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
        let until = Until::from(read.at(), self.horizon);
        let on_side = OnSide::of(
            decision.book,
            &symbol,
            self.open.get(&symbol),
            expected.side(),
        );
        let licence = match (expected.clone().admit(), on_side) {
            // Only a holding the book has renews, topping up to the entered size under the fresh admission.
            (Ok(_), OnSide::Opened(shares)) => {
                let opened = Opened::ToppingUp {
                    shares,
                    expected,
                    until,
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
        match decided
            .clone()
            .enter(decision.book, symbol.clone(), shares, expected.clone())
        {
            Ok(entered) => {
                let opened = Opened::ToppingUp {
                    shares,
                    expected,
                    until,
                };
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
        let now = decision.trigger.at();
        self.open.retain(|_, opened| !opened.until().passed(now));
        // Each open name the book holds on its side wants the size it entered while topping up, so a roll into it never
        // shrinks it, and what the book holds after; a name no longer open, or never opened, goes flat.
        let kept = self
            .open
            .iter()
            .fold(Decided::flat(), |decided, (symbol, opened)| {
                held_want(decided, decision.book, symbol, opened)
            });
        let decided = self.on_read(decision, cost, kept);
        // Each name the book holds is scored along its side at the decision, so a priced solve may weigh keeping more.
        let decided = decision
            .book
            .positions()
            .keys()
            .fold(decided, |decided, symbol| {
                decided.rescored(decision.book, symbol, |held| {
                    let read = decision.held.get(symbol)?;
                    forecast_along(&self.model, read, held, &mut self.buffer)
                        .map_err(Unscored::Declined)
                })
            });
        // A position the book no longer holds was exited by risk or the broker, so it is no longer open.
        self.open.retain(|symbol, _| {
            decided
                .wants()
                .get(symbol)
                .is_some_and(|want| want.holding().position().units() != 0)
                || decision.book.position(symbol).units() != 0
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
                    let held = HeldToHorizon {
                        side: opened.side(),
                        shares: opened.shares(),
                        until: opened.until(),
                    };
                    (symbol.clone(), held)
                })
                .collect(),
        )
    }

    /// Keeps each name `held` names to its horizon, as an earlier run of the session held it, without topping it up
    /// until a read renews it; a name already open is left as it is.
    fn resume(&mut self, held: &Held) {
        for (symbol, held) in &held.0 {
            self.open.entry(symbol.clone()).or_insert(Opened::Keeping {
                shares: held.shares,
                side: held.side,
                until: held.until,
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

    /// An entry is held at the size it entered until its horizon passes, renewed by a later admission on its side,
    /// and wanted flat once the horizon passes.
    #[test]
    fn test_a_position_is_held_to_its_horizon_then_wanted_flat() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let held = book(&[("AAA", 99_900_099)]);
        let kept = on_read(&mut strategy, &held, "BBB", 59, 0.0);
        assert!(matches!(
            kept.wants()[&symbol("AAA")],
            Want::Enter { holding, .. } if holding == Holding::Long(Shares::from_units(99_900_099))
        ));
        on_read(&mut strategy, &held, "AAA", 30, 1.0);
        let renewed = on_read(&mut strategy, &held, "BBB", 80, 0.0);
        assert!(renewed.wants().contains_key(&symbol("AAA")));
        let expired = on_read(&mut strategy, &held, "BBB", 90, 0.0);
        assert_eq!(expired.wants()[&symbol("AAA")], unoffered(0));
        assert!(expired.target().holdings().is_empty());
    }

    /// A read inside the floor on a held name renews nothing, so the name is still let go at its first horizon, where an
    /// admitted read at the same instant would have held it to 90.
    #[test]
    fn test_an_inside_floor_read_does_not_extend_a_held_horizon() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let held = book(&[("AAA", 99_900_099)]);
        let inside = on_read(&mut strategy, &held, "AAA", 30, 0.1);
        assert_eq!(inside.wants()[&symbol("AAA")], unoffered(99_900_099));
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        let expired = on_read(&mut strategy, &held, "BBB", 61, 0.0);
        assert_eq!(expired.wants()[&symbol("AAA")], unoffered(0));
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

    /// A read inside the floor on a name whose admitted entry is still resting leaves that entry's record alone, so a
    /// late fill is kept to the admitted horizon and let go there, never held to one no admission set.
    #[test]
    fn test_an_inside_floor_read_leaves_a_resting_admitted_entry_s_horizon() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let inside = on_read(&mut strategy, &book(&[]), "AAA", 30, 0.1);
        assert!(
            matches!(inside.wants()[&symbol("AAA")], Want::Enter { .. }),
            "{inside:?}"
        );
        let filled = book(&[("AAA", 99_900_099)]);
        let kept = on_read(&mut strategy, &filled, "BBB", 40, 0.0);
        assert_eq!(kept.wants()[&symbol("AAA")], unoffered(99_900_099));
        let entered_at = read("AAA", 0, 1.0).at();
        assert_eq!(
            strategy.held(),
            Held(BTreeMap::from([(
                symbol("AAA"),
                HeldToHorizon {
                    side: Side::Buy,
                    shares: Shares::from_units(99_900_099),
                    until: Until::Instant(entered_at + TimeDelta::seconds(60)),
                }
            )]))
        );
        let expired = on_read(&mut strategy, &filled, "BBB", 60, 0.0);
        assert_eq!(expired.wants()[&symbol("AAA")], unoffered(0), "{expired:?}");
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

    /// An entry's field is its forecast net plus the entry cost, floored at nothing, and its transition the entry cost
    /// plus the floor: a read whose net falls 0.8 cents short of its entry cost pulls with no value, and one netting
    /// 0.01 cents, inside its 0.0214-cent floor, pulls 1.01 cents and pays 1.0214 cents to enter.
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
            (Pull::Priced(PerShare::ZERO), per_share(10_214))
        );
        assert_eq!(
            energy(0.1005),
            (Pull::Priced(per_share(10_100)), per_share(10_214))
        );
    }

    /// A name the book holds is scored at each decision by its forecast along its holding, with no exit netted: one
    /// nothing wants is kept at flat with that field, a forecast against it or of nothing keeps it at a field of
    /// nothing, and one unread is kept at flat with its cause.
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
        let toward = scored(0.5);
        assert_eq!(
            toward.wants()[&symbol("AAA")],
            Want::Keep {
                holding: flat,
                rescore: Rescore::Priced(per_share(100_000)),
            }
        );
        let against = scored(-0.5);
        assert_eq!(
            against.wants()[&symbol("AAA")],
            Want::Keep {
                holding: flat,
                rescore: Rescore::Priced(per_share(-100_000)),
            }
        );
        let pull = |decided: &Decided| {
            Energy::of(decided, Couplings::Declared).fields()[&symbol("AAA")].pull()
        };
        assert_eq!(pull(&toward), Pull::Kept(per_share(100_000)));
        assert_eq!(pull(&against), Pull::Kept(PerShare::ZERO));
        let still = scored(0.0);
        assert_eq!(
            still.wants()[&symbol("AAA")],
            Want::Keep {
                holding: flat,
                rescore: Rescore::Priced(PerShare::ZERO),
            }
        );
        assert_eq!(pull(&still), Pull::Kept(PerShare::ZERO));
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
    /// and at every decision after, until the horizon.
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
        let expired = on_read(&mut strategy, &partial, "BBB", 61, 0.0);
        assert_eq!(expired.wants()[&symbol("AAA")], unoffered(0));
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

    /// A run resuming the session keeps what an earlier run held to its horizon, at what the book holds and without
    /// topping it up, until a read renews it or the horizon passes, where a run that resumed nothing exits it at once;
    /// what is held is journaled as written here.
    #[test]
    fn test_a_resumed_run_keeps_what_an_earlier_run_held_to_its_horizon() {
        let mut earlier = forecasting();
        on_read(&mut earlier, &book(&[]), "AAA", 0, 1.0);
        let held = earlier.held();
        assert_eq!(
            serde_json::to_value(&held).unwrap(),
            serde_json::json!({
                "AAA": {"side": "buy", "shares": 99_900_099, "until": {"instant": "2026-03-02T15:01:00Z"}}
            })
        );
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
            on_read(&mut resumed, &partial, "BBB", 101, 0.0).wants()[&symbol("AAA")],
            unoffered(0)
        );
        assert_eq!(
            on_read(&mut forecasting(), &partial, "BBB", 30, 0.0).wants()[&symbol("AAA")],
            unoffered(0)
        );
    }
}
