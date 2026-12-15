//! The live forecast strategy: a fitted model read at each traded name's read, one position per name entered only on
//! an admitted candidate, held to its horizon and then exited, so every exit only reduces.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use crate::common::book::{Book, Position, Side};
use crate::common::cost::admission::Admitted;
use crate::common::cost::model::{AdmissionRefusal, CostModel};
use crate::common::decision::{Declined, ForecastModel, Sizing, assessed};
use crate::common::fold::timing::Horizon;
use crate::common::market::state::MarketState;
use crate::common::market::{SHARE_SCALE, Shares, Symbol};
use crate::common::monoid::Tally;
use crate::common::strategy::{Decide, Decided, Decision, Holding, Trigger};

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
/// the admission that licensed them, which it does only until the name's next read that does not renew it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Opened {
    ToppingUp {
        shares: Shares,
        admitted: Admitted,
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
            Self::ToppingUp { admitted, .. } => admitted.side(),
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

/// `decided` wanting `opened`'s name: its entered size under its admission while topping up, what the book holds on its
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
                shares, admitted, ..
            },
        ) => {
            match decided
                .clone()
                .hold(book, symbol.clone(), *shares, admitted.clone())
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

/// Why a read entered nothing, by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unentered {
    Declined,
    /// Admitted, but sized to no shares at the touch, or to less than one whole share short.
    Unsized,
    /// Admitted against an opposing holding.
    Refused,
}

/// Enters on admission for `horizon`, keeps until then, and lets the name go flat after; a refused read changes
/// nothing already held. Every position this strategy neither opened nor resumed is exited at the next decision: one a
/// resumed session finds that no earlier run's `held` names, or one a fill made after its entry left `open`, as when an
/// unresolved order fills late.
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

    /// The read's entry if `read` is admitted, sized and allowed against the book; a renewal when the name is already
    /// open and held on that side.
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
        let admitted = match assessed.admitted {
            Ok(admitted) => admitted,
            Err(declined) => {
                self.unentered.add(Unentered::Declined);
                return match declined {
                    Declined::Admission(AdmissionRefusal::InsideFloor { floor, .. }) => {
                        decided.priced(floor)
                    }
                    Declined::Halted { .. }
                    | Declined::Untouched
                    | Declined::UnmeasuredTrailingSpread
                    | Declined::Unscored
                    | Declined::ForecastOutOfRange { .. }
                    | Declined::Expect(_)
                    | Declined::Admission(AdmissionRefusal::OutOfRange(_)) => decided,
                };
            }
        };
        let symbol = read.symbol().clone();
        let until = Until::from(read.at(), self.horizon);
        // Only a holding the book has renews, topping up to the entered size under the fresh admission; an entry left
        // unfilled enters again under it.
        let held_on_side = holds_on(decision.book.position(&symbol), admitted.side());
        match self.open.get_mut(&symbol) {
            Some(opened) if opened.side() == admitted.side() && held_on_side => {
                let floor = admitted.floor();
                *opened = Opened::ToppingUp {
                    shares: opened.shares(),
                    admitted,
                    until,
                };
                let renewed = held_want(decided, decision.book, &symbol, opened);
                return renewed.priced(floor);
            }
            Some(_) | None => {}
        }
        let touch = read
            .touch()
            .standing()
            .expect("an admitted read was priced at a standing touch");
        let entry = match admitted.side() {
            Side::Buy => touch.ask(),
            Side::Sell => touch.bid(),
        };
        // A short opens only whole shares, as the laboratory's ledger opens one.
        let shares = self
            .sizing
            .shares(&touch, admitted.side(), entry)
            .map(|sized| match admitted.side() {
                Side::Buy => sized,
                Side::Sell => Shares::from_units(sized.units() - sized.units() % SHARE_SCALE),
            })
            .filter(|shares| !shares.is_zero());
        let Some(shares) = shares else {
            self.unentered.add(Unentered::Unsized);
            return decided.priced(admitted.floor());
        };
        let floor = admitted.floor();
        match decided
            .clone()
            .enter(decision.book, symbol.clone(), shares, admitted.clone())
        {
            Ok(entered) => {
                self.open.insert(
                    symbol,
                    Opened::ToppingUp {
                        shares,
                        admitted,
                        until,
                    },
                );
                entered
            }
            Err(_) => {
                self.unentered.add(Unentered::Refused);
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
    use crate::common::strategy::Want;

    /// $1,000 a trade, uncapped.
    fn sizing() -> Sizing {
        Sizing::new(
            DollarVolume::from_units(1_000 * 1_000_000_000_000),
            DepthCap::Uncapped,
        )
        .unwrap()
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
        let Want::Enter { holding, admitted } = want else {
            panic!("{want:?}");
        };
        assert_eq!(holding, Holding::Long(Shares::from_units(99_900_099)));
        assert_eq!(admitted.side(), Side::Buy);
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

    /// A read inside the floor enters nothing and counts its floor; an admitted sell against a long is refused, as the
    /// ledger refuses it, and the long is kept at what the book holds.
    #[test]
    fn test_a_refused_read_enters_nothing_and_keeps_what_is_held() {
        let mut strategy = forecasting();
        let inside = on_read(&mut strategy, &book(&[]), "AAA", 1, 0.1);
        assert!(inside.wants().is_empty());
        assert_eq!(inside.tally().floor().unwrap().candidates().get(), 1);
        let long = book(&[("AAA", 50_000_000)]);
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 1, 1.0);
        let opposed = on_read(&mut strategy, &long, "AAA", 2, -1.0);
        assert_eq!(
            opposed.wants()[&symbol("AAA")],
            Want::Keep(Holding::Long(Shares::from_units(50_000_000)))
        );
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
        assert!(!expired.wants().contains_key(&symbol("AAA")));
        assert!(expired.target().holdings().is_empty());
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
        let held = Want::Keep(Holding::Long(Shares::from_units(49_950_049)));
        let declined = on_read(&mut strategy, &partial, "AAA", 1, 0.0);
        assert_eq!(declined.wants()[&symbol("AAA")], held);
        let after = on_read(&mut strategy, &partial, "BBB", 2, 0.0);
        assert_eq!(after.wants()[&symbol("AAA")], held);
        let expired = on_read(&mut strategy, &partial, "BBB", 61, 0.0);
        assert!(!expired.wants().contains_key(&symbol("AAA")));
    }

    /// A same-side admission while the entry is partly filled renews its licence at the fresh read's admission and
    /// tops up to the entered size again, after a declining read stopped it.
    #[test]
    fn test_a_renewal_keeps_the_entered_size_under_the_fresh_admission() {
        let admission = |decided: &Decided| match decided.wants()[&symbol("AAA")].clone() {
            Want::Enter { holding, admitted } => (holding, admitted),
            want @ (Want::Keep(_) | Want::Exercise { .. }) => panic!("{want:?}"),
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
        let kept = Want::Keep(Holding::Long(Shares::from_units(49_950_049)));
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
        assert!(
            !on_read(&mut resumed, &partial, "BBB", 101, 0.0)
                .wants()
                .contains_key(&symbol("AAA"))
        );
        assert!(
            !on_read(&mut forecasting(), &partial, "BBB", 30, 0.0)
                .wants()
                .contains_key(&symbol("AAA"))
        );
    }
}
