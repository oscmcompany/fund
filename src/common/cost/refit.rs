//! The cost model refit from journaled fills: each fill costed against its order's decision quote, folded by
//! `CostModel::refit` into the prior's sums, and journaled beside the error each estimate then measures.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::model::{CostKey, CostModel, CostPin, KeyedEstimate};
use super::{PerShare, PerShareRefusal};
use crate::common::book::Side;
use crate::common::journal::{ReadLine, RunId};
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{Price, Symbol};
use crate::common::monoid::{Monoid, Tally};
use crate::common::order::{ClientOrderId, OrderFilled, OrderSubmitted};

/// One fill's execution cost per share against its decision's mid, with the name and quoted spread it is keyed by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CostedFill {
    symbol: Symbol,
    spread: Spread,
    cost: PerShare,
}

impl CostedFill {
    pub fn new(symbol: Symbol, spread: Spread, cost: PerShare) -> Self {
        Self {
            symbol,
            spread,
            cost,
        }
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn spread(&self) -> Spread {
        self.spread
    }

    pub fn cost(&self) -> PerShare {
        self.cost
    }
}

/// What filling `side` at `price` cost per share against `decision`'s mid, a cost when adverse and a credit when not,
/// rounded up so rounding never flatters.
pub fn realized(
    side: Side,
    decision: &StandingQuote,
    price: Price,
) -> Result<PerShare, PerShareRefusal> {
    // Twice the cost is exact in millionths, and halving it rounds up.
    let doubled = 2 * price.ticks() - decision.bid().ticks() - decision.ask().ticks();
    let signed = match side {
        Side::Buy => doubled,
        Side::Sell => -doubled,
    };
    PerShare::from_millionths(signed.div_euclid(2) + signed.rem_euclid(2))
}

/// Why a journaled fill was not costed.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Uncosted {
    /// No `order_submitted` of the run names the fill's order.
    NoOrder,
    /// The order's decision held no two-sided quote, so it has no mid to be costed against.
    NoDecisionQuote,
    /// The cost lies past what an amount per share holds.
    OutOfRange,
    /// The record's payload did not read as its event type.
    Unreadable,
}

/// A run's journaled fills, each costed or counted by why it was not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Costed {
    pub fills: Vec<CostedFill>,
    pub uncosted: Tally<Uncosted>,
}

/// Costs every fill `run` journaled in `lines` against its order's decision quote, in the order the fills were
/// journaled; another run's records are left to that run's own refit.
pub fn costed(lines: &[ReadLine], run: RunId) -> Costed {
    let mut orders: BTreeMap<ClientOrderId, OrderSubmitted> = BTreeMap::new();
    let mut fills = Vec::new();
    let mut uncosted = Tally::empty();
    let ours = lines.iter().filter_map(|line| match line {
        ReadLine::Read(line) if line.run_id() == run => Some(line),
        ReadLine::Read(_) | ReadLine::Unreadable { .. } => None,
    });
    for line in ours {
        match line.event_type() {
            "order_submitted" => {
                match serde_json::from_value::<OrderSubmitted>(line.payload().clone()) {
                    Ok(submitted) => {
                        orders.insert(submitted.client_order_id(), submitted);
                    }
                    Err(_) => uncosted.add(Uncosted::Unreadable),
                }
            }
            "order_filled" => {
                let cause = match serde_json::from_value::<OrderFilled>(line.payload().clone()) {
                    Ok(filled) => match cost(&orders, &filled) {
                        Ok(costed) => {
                            fills.push(costed);
                            continue;
                        }
                        Err(cause) => cause,
                    },
                    Err(_) => Uncosted::Unreadable,
                };
                uncosted.add(cause);
            }
            _ => {}
        }
    }
    Costed { fills, uncosted }
}

fn cost(
    orders: &BTreeMap<ClientOrderId, OrderSubmitted>,
    filled: &OrderFilled,
) -> Result<CostedFill, Uncosted> {
    let order = orders
        .get(&filled.client_order_id())
        .ok_or(Uncosted::NoOrder)?;
    let decision = order
        .quote()
        .and_then(|quote| quote.standing())
        .ok_or(Uncosted::NoDecisionQuote)?;
    let cost =
        realized(order.side(), &decision, filled.price()).map_err(|_| Uncosted::OutOfRange)?;
    Ok(CostedFill::new(
        order.symbol().clone(),
        decision.spread(),
        cost,
    ))
}

/// A cost model refit at a session's close: the stored version it folded into and the new version it wrote, the fills
/// folded and those that could not be, and every estimate of the refit with its error, the floor it would set once
/// pinned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostModelRefitted {
    prior: CostPin,
    refit: CostPin,
    costed: u64,
    uncosted: Tally<Uncosted>,
    estimates: Vec<KeyedEstimate>,
}

impl CostModelRefitted {
    /// The record of `refit` stored under `key`, its pin taken from its own bytes, folded from `prior` with `costed`.
    pub fn new(prior: CostPin, refit: &CostModel, key: CostKey, costed: &Costed) -> Self {
        Self {
            prior,
            refit: refit.pin(key),
            costed: costed.fills.len() as u64,
            uncosted: costed.uncosted.clone(),
            estimates: refit.estimates(),
        }
    }

    pub fn refit(&self) -> &CostPin {
        &self.refit
    }

    pub fn estimates(&self) -> &[KeyedEstimate] {
        &self.estimates
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroU64};

    use chrono::{DateTime, Utc};
    use proptest::prelude::*;
    use uuid::Uuid;

    use super::*;
    use crate::common::book::Book;
    use crate::common::cost::fees::{FeeRegime, Liquidity, RegulatoryFees};
    use crate::common::cost::model::{CostBasis, CostEstimate, SpreadBins};
    use crate::common::journal::{Observation, Record, read};
    use crate::common::learning::registry::ModelName;
    use crate::common::market::state::LastQuote;
    use crate::common::market::{Dollars, Shares};
    use crate::common::monoid::concatenate;
    use crate::common::order::{DecisionQuote, FillId, OrderRequest, QuoteAbsence};
    use crate::common::strategy::{Target, orders};

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn price(millionths: i64) -> Price {
        Price::from_ticks(millionths).unwrap()
    }

    fn at(text: &str) -> DateTime<Utc> {
        format!("2026-10-06T{text}Z").parse().unwrap()
    }

    fn quote(bid: i64, ask: i64) -> StandingQuote {
        StandingQuote::new(
            at("14:00:00"),
            price(bid),
            price(ask),
            Shares::whole(1).unwrap(),
            Shares::whole(1).unwrap(),
        )
        .unwrap()
    }

    fn free() -> FeeRegime {
        FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), per_share(0)).unwrap(),
        }
    }

    /// A taken spread costs half of it on either side, a fill inside the touch less, one better than the mid is a
    /// credit, and an odd difference rounds up.
    #[test]
    fn test_a_fill_is_costed_against_its_decisions_mid_and_rounded_up() {
        let touch = quote(100_000_000, 100_010_000);
        assert_eq!(
            realized(Side::Buy, &touch, price(100_010_000)),
            Ok(per_share(5_000))
        );
        assert_eq!(
            realized(Side::Sell, &touch, price(100_000_000)),
            Ok(per_share(5_000))
        );
        assert_eq!(
            realized(Side::Buy, &touch, price(100_002_000)),
            Ok(per_share(-3_000))
        );
        assert_eq!(
            realized(Side::Sell, &touch, price(100_012_000)),
            Ok(per_share(-7_000))
        );
        let odd = quote(1_000_000, 1_000_001);
        assert_eq!(
            realized(Side::Buy, &odd, price(1_000_001)),
            Ok(per_share(1))
        );
        assert_eq!(
            realized(Side::Sell, &odd, price(1_000_001)),
            Ok(per_share(0))
        );
    }

    fn line(run: RunId, sequence: u64, observation: Observation) -> String {
        Record::new(
            run,
            NonZeroU64::new(sequence).unwrap(),
            at("15:00:00"),
            None,
            observation,
        )
        .encode()
    }

    fn submitted(run: RunId, sequence: u32, raw: &str, decision: DecisionQuote) -> Observation {
        let target = Target::new(BTreeMap::from([(symbol(raw), Shares::whole(1).unwrap())]));
        let order = orders(&Book::default(), &target).remove(0);
        let request = OrderRequest::new(order, ClientOrderId::new(run, sequence));
        Observation::OrderSubmitted(OrderSubmitted::of(&request, decision))
    }

    fn filled(run: RunId, sequence: u32, fill: &str, ticks: i64) -> Observation {
        Observation::OrderFilled(OrderFilled::new(
            ClientOrderId::new(run, sequence),
            FillId::new(fill.to_string()),
            at("14:00:01"),
            Shares::whole(1).unwrap(),
            price(ticks),
        ))
    }

    /// Only the run's own fills are costed, each against its own order's decision quote; a fill whose order is not on
    /// record, or whose decision held no two-sided quote, is counted by why.
    #[test]
    fn test_a_runs_journaled_fills_are_costed_against_their_orders() {
        let (run, other) = (
            RunId::new(Uuid::from_u128(1)),
            RunId::new(Uuid::from_u128(2)),
        );
        let touch = DecisionQuote::Quoted(LastQuote::of_standing(&quote(50_000_000, 50_020_000)));
        let unquoted = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        let lines = [
            line(run, 1, submitted(run, 0, "AAA", touch)),
            line(run, 2, submitted(run, 1, "BBB", unquoted)),
            line(run, 3, filled(run, 0, "first", 50_020_000)),
            line(run, 4, filled(run, 0, "second", 50_016_000)),
            line(run, 5, filled(run, 1, "unquoted", 50_000_000)),
            line(run, 6, filled(run, 9, "orphan", 50_000_000)),
            line(other, 1, submitted(other, 0, "AAA", touch)),
            line(other, 2, filled(other, 0, "theirs", 50_020_000)),
        ]
        .join("\n");
        let costed = costed(&read(&lines), run);
        let spread = Spread::from_ticks(20_000);
        assert_eq!(
            costed.fills,
            [
                CostedFill::new(symbol("AAA"), spread, per_share(10_000)),
                CostedFill::new(symbol("AAA"), spread, per_share(6_000)),
            ]
        );
        let uncosted: Vec<(Uncosted, u64)> = costed
            .uncosted
            .counts()
            .iter()
            .map(|(cause, count)| (*cause, count.get()))
            .collect();
        assert_eq!(
            uncosted,
            [(Uncosted::NoOrder, 1), (Uncosted::NoDecisionQuote, 1)]
        );
    }

    fn by_name() -> CostModel {
        let costs = [1_000, 3_000].repeat(10);
        CostModel::new(
            CostBasis::ByName(BTreeMap::from([(
                symbol("AAA"),
                concatenate(
                    costs
                        .into_iter()
                        .map(|cost| CostEstimate::of(per_share(cost))),
                ),
            )])),
            free(),
        )
    }

    fn by_bin() -> CostModel {
        let bins = SpreadBins::new(
            vec![Spread::from_ticks(10_000), Spread::from_ticks(20_000)],
            vec![CostEstimate::empty(); 3],
        )
        .unwrap();
        CostModel::new(CostBasis::BySpreadBin(Box::new(bins)), free())
    }

    fn any_fills() -> impl Strategy<Value = Vec<CostedFill>> {
        let fill = (
            prop::sample::select(vec!["AAA", "BBB", "CCC"]),
            0u64..40_000,
            -50_000i64..50_000,
        );
        prop::collection::vec(fill, 0..60).prop_map(|fills| {
            fills
                .into_iter()
                .map(|(raw, ticks, cost)| {
                    CostedFill::new(symbol(raw), Spread::from_ticks(ticks), per_share(cost))
                })
                .collect()
        })
    }

    proptest! {
        /// Refitting a session's fills in two batches equals refitting them at once, in either order, and an empty
        /// session leaves the model as it was.
        #[test]
        fn property_a_refit_folds_batches_as_one(
            first in any_fills(),
            second in any_fills(),
            spread_keyed in any::<bool>(),
        ) {
            let model = match spread_keyed {
                true => by_bin(),
                false => by_name(),
            };
            let whole: Vec<CostedFill> = first.iter().chain(&second).cloned().collect();
            prop_assert_eq!(model.refit(&first).refit(&second), model.refit(&whole));
            prop_assert_eq!(model.refit(&second).refit(&first), model.refit(&whole));
            prop_assert_eq!(model.refit(&[]), model.clone());
            let fills = |model: &CostModel| model.estimates().iter().map(KeyedEstimate::fills).sum::<u64>();
            prop_assert_eq!(fills(&model.refit(&whole)), fills(&model) + whole.len() as u64);
        }
    }

    /// The seam to the next session: a refit stored and pinned opens as itself, and as fills accrue the floor it prices
    /// descends, with each estimate's error journaled beside it.
    #[test]
    fn test_a_pinned_refit_prices_a_lower_floor_on_the_next_session() {
        let prior = by_name();
        let floor = |model: &CostModel| {
            model
                .price(
                    &symbol("AAA"),
                    Spread::from_ticks(10_000),
                    price(50_000_000),
                    Side::Buy,
                    Liquidity::Removing,
                )
                .unwrap()
                .floor()
        };
        let session: Vec<CostedFill> = [1_000, 3_000]
            .repeat(20)
            .into_iter()
            .map(|cost| CostedFill::new(symbol("AAA"), Spread::from_ticks(10_000), per_share(cost)))
            .collect();
        let refit = prior.refit(&session);
        let name = ModelName::new("by_name").unwrap();
        let bytes = refit.encode();
        let pin = CostPin::of(
            CostKey::new(name.clone(), NonZeroU32::new(2).unwrap()),
            &bytes,
        );
        let opened = CostModel::open(&pin, &bytes).unwrap();
        assert_eq!(opened, refit);
        // sqrt(1,000,000 / 19) and sqrt(1,000,000 / 59), rounded up.
        assert_eq!(
            (floor(&prior).millionths(), floor(&opened).millionths()),
            (230, 131)
        );
        let costed = Costed {
            fills: session,
            uncosted: Tally::of(Uncosted::NoOrder),
        };
        let prior_pin = prior.pin(CostKey::new(name, NonZeroU32::MIN));
        let refitted = CostModelRefitted::new(prior_pin, &opened, pin.key().clone(), &costed);
        assert_eq!(refitted.refit(), &pin);
        let journaled = serde_json::to_value(&refitted).unwrap();
        assert_eq!(journaled["costed"], 40);
        assert_eq!(journaled["uncosted"], serde_json::json!({"no_order": 1}));
        assert_eq!(
            (
                journaled["prior"]["version"].as_u64(),
                journaled["refit"]["version"].as_u64()
            ),
            (Some(1), Some(2))
        );
        assert_eq!(
            journaled["estimates"],
            serde_json::json!([
                {"key": "name", "symbol": "AAA", "fills": 60, "read": "measured", "point": 2_000, "error": 131}
            ])
        );
        assert_eq!(
            serde_json::from_value::<CostModelRefitted>(journaled).unwrap(),
            refitted
        );
    }
}
