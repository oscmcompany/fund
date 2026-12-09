//! The live forecast strategy: a fitted model read at each traded name's read, one position per name entered only on
//! an admitted candidate, held to its horizon and then exited, so every exit only reduces.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::book::Side;
use crate::common::cost::model::{AdmissionRefusal, CostModel};
use crate::common::decision::{Declined, ForecastModel, Sizing, assess};
use crate::common::fold::timing::Horizon;
use crate::common::market::Symbol;
use crate::common::monoid::Tally;
use crate::common::strategy::{Decide, Decided, Decision, Holding, Trigger};

/// Until when an open position is held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Until {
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

/// One name's open position: the side entered and until when it is held.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Opened {
    side: Side,
    until: Until,
}

/// Why a read entered nothing, by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unentered {
    Declined,
    /// Admitted, but sized to no shares at the touch.
    Unsized,
    /// Admitted against an opposing holding, or a fractional short.
    Refused,
}

/// Enters on admission for `horizon`, keeps until then, and lets the name go flat after; a refused read changes
/// nothing already held. Open positions live only in memory, so a resumed session exits every position it did not
/// open at its first decision.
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
        let admitted = match assess(&self.model, cost, read, &mut self.buffer) {
            Ok(admitted) => admitted,
            Err(declined) => {
                self.unentered.add(Unentered::Declined);
                return match declined {
                    Declined::Admission(AdmissionRefusal::InsideFloor { floor, .. }) => {
                        decided.priced(floor)
                    }
                    Declined::Untouched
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
        // Only a holding the book has renews; an entry left unfilled enters again under this admission.
        let held_on_side = decision.book.position(&symbol).units().signum()
            == match admitted.side() {
                Side::Buy => 1,
                Side::Sell => -1,
            };
        match self.open.get_mut(&symbol) {
            Some(opened) if opened.side == admitted.side() && held_on_side => {
                opened.until = until;
                return decided;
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
        let Some(shares) = self.sizing.shares(&touch, admitted.side(), entry) else {
            self.unentered.add(Unentered::Unsized);
            return decided.priced(admitted.floor());
        };
        match decided
            .clone()
            .enter(decision.book, symbol.clone(), shares, admitted)
        {
            Ok(entered) => {
                self.open.insert(
                    symbol,
                    Opened {
                        side: admitted.side(),
                        until,
                    },
                );
                entered
            }
            Err(_) => {
                self.unentered.add(Unentered::Refused);
                decided.priced(admitted.floor())
            }
        }
    }
}

impl Decide for Forecasting {
    fn decide(&mut self, decision: Decision<'_>, cost: &CostModel) -> Decided {
        let now = decision.trigger.at();
        self.open.retain(|_, opened| !opened.until.passed(now));
        // Each open name keeps what the book holds of it; a name no longer open, or never opened, goes flat.
        let kept = self.open.keys().fold(Decided::flat(), |decided, symbol| {
            let held = decision.book.position(symbol);
            match Holding::try_from(held) {
                Ok(holding) => decided.keep(decision.book, symbol.clone(), holding),
                Err(_) => decided,
            }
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
        let want = decided.wants()[&symbol("AAA")];
        let Want::Enter { holding, admitted } = want else {
            panic!("{want:?}");
        };
        assert_eq!(holding, Holding::Long(Shares::from_units(99_900_099)));
        assert_eq!(admitted.side(), Side::Buy);
        assert_eq!(decided.tally().admitted_count(), 1);
    }

    /// A read inside the floor enters nothing and counts its floor; an admitted sell against a long is refused, as the
    /// ledger refuses it, and the long is kept.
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

    /// An entry is kept at what the book holds until its horizon passes, renewed by a later admission on its side,
    /// and wanted flat once the horizon passes.
    #[test]
    fn test_a_position_is_held_to_its_horizon_then_wanted_flat() {
        let mut strategy = forecasting();
        on_read(&mut strategy, &book(&[]), "AAA", 0, 1.0);
        let held = book(&[("AAA", 99_900_099)]);
        let kept = on_read(&mut strategy, &held, "BBB", 59, 0.0);
        assert_eq!(
            kept.wants()[&symbol("AAA")],
            Want::Keep(Holding::Long(Shares::from_units(99_900_099)))
        );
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
}
