//! A strategy as an arrow from what is known, the market state and the book, to the holdings it wants; the roll that
//! blends one such target into another; and the orders that close the gap between a book and a target.

pub mod forecasting;
pub mod modelled;
pub mod noise;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::book::{Book, OpposesHolding, Position, Side, admits_entry};
use crate::common::cost::admission::{
    AdmittedDelta, AdmittedDeltaRecord, DeltaRefusal, Expected, admit_delta,
};
use crate::common::cost::impact::Impact;
use crate::common::cost::model::{AdmissionRefusal, CostModel};
use crate::common::cost::{PerShare, PerShareRefusal};
use crate::common::couplings::CouplingsSource;
use crate::common::decision::{Declined, HeldField};
use crate::common::drift::Forecast;
use crate::common::fold::ReadRefusal;
use crate::common::fold::read::Read;
use crate::common::fold::timing::Horizon;
use crate::common::market::state::MarketState;
use crate::common::market::{SHARE_SCALE, Shares, Symbol};
use crate::common::monoid::Monoid;
use crate::common::problem::{Objective, Problem};
use crate::common::solver::{Solution, Solver};
use crate::common::viability::ViabilityTally;

/// Decides the holdings wanted after each decision bar; pure, so replay and the live loop share one `decide`.
pub trait Strategy {
    fn decide(&self, state: &MarketState, book: &Book) -> Target;
}

/// A borrowed strategy decides as its owner does, so a caller that hands a replay `&strategy` still holds it after.
impl<S: Strategy + ?Sized> Strategy for &S {
    fn decide(&self, state: &MarketState, book: &Book) -> Target {
        (**self).decide(state, book)
    }
}

/// What a live decision reads: the market state, the book, what woke it, and what its couplings are priced from, which
/// decides whether a roll offers the solve its entries jointly.
#[derive(Debug, Clone, Copy)]
pub struct Decision<'a> {
    pub state: &'a MarketState,
    pub book: &'a Book,
    pub trigger: Trigger<'a>,
    pub couplings: &'a CouplingsSource,
    pub held: &'a HeldReads,
}

/// A read of each name the book holds at the decision's instant, or why none was taken, so a kept name is scored live.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HeldReads(BTreeMap<Symbol, Result<Read, Unscored>>);

impl HeldReads {
    /// Each of `symbols` read by `read`.
    pub fn new<'a>(
        symbols: impl IntoIterator<Item = &'a Symbol>,
        read: impl Fn(&Symbol) -> Result<Read, Unscored>,
    ) -> Self {
        Self(
            symbols
                .into_iter()
                .map(|symbol| (symbol.clone(), read(symbol)))
                .collect(),
        )
    }

    /// How old each read's quote was at the decision, refused as aged or not; a name refused before its quote was read
    /// has none.
    pub fn quote_ages(&self) -> BTreeMap<Symbol, TimeDelta> {
        self.0
            .iter()
            .filter_map(|(symbol, read)| {
                let age = match read {
                    Ok(read) => read.quote_age()?,
                    Err(Unscored::Aged { age, .. }) => *age,
                    Err(
                        Unscored::Unforecast
                        | Unscored::Unoffered
                        | Unscored::Unread(_)
                        | Unscored::Stale { .. }
                        | Unscored::Declined(_)
                        | Unscored::OutOfRange(_)
                        | Unscored::OpposingSide { .. },
                    ) => return None,
                };
                Some((symbol.clone(), age))
            })
            .collect()
    }

    /// `symbol`'s read, or why it has none.
    pub fn get(&self, symbol: &Symbol) -> Result<&Read, Unscored> {
        match self.0.get(symbol) {
            Some(Ok(read)) => Ok(read),
            Some(Err(unscored)) => Err(unscored.clone()),
            None => Err(Unscored::Unoffered),
        }
    }
}

/// What woke a live decision.
#[derive(Debug, Clone, Copy)]
pub enum Trigger<'a> {
    /// A traded name's quote update, released by the fold once its read delay passed.
    Read(&'a Read),
    /// The bar cadence's fallback, which keeps and rolls but enters nothing.
    Bar { end: DateTime<Utc> },
}

impl Trigger<'_> {
    /// The instant the decision stands at.
    pub fn at(&self) -> DateTime<Utc> {
        match self {
            Self::Read(read) => read.at(),
            Self::Bar { end } => *end,
        }
    }
}

/// Decides live holdings; the cost model is an argument, so no live decision is made without a priced cost.
pub trait Decide {
    fn decide(&mut self, decision: Decision<'_>, cost: &CostModel) -> Decided;

    /// The horizon the strategy deciding at `state`'s clock forecasts over, none for one that forecasts nothing.
    fn horizon(&self, state: &MarketState) -> Option<Horizon>;
}

/// That the broker is the paper account, the only licence for holdings no cost priced.
///
/// ```compile_fail,E0624
/// let forged = fund::common::strategy::Paper::attested();
/// ```
// Built only by `broker::AlpacaAccount::paper`, which `tests/test_priced_decide.rs` enforces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Paper(());

impl Paper {
    pub(crate) fn attested() -> Self {
        Self(())
    }
}

/// A bar strategy traded on the paper account's licence, its target exercised with no cost priced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exercised<S> {
    strategy: S,
    paper: Paper,
}

impl<S> Exercised<S> {
    pub fn new(strategy: S, paper: Paper) -> Self {
        Self { strategy, paper }
    }
}

impl<S: Strategy> Decide for Exercised<S> {
    fn decide(&mut self, decision: Decision<'_>, _: &CostModel) -> Decided {
        Decided::exercised(
            &self.strategy.decide(decision.state, decision.book),
            self.paper,
        )
    }

    fn horizon(&self, _: &MarketState) -> Option<Horizon> {
        None
    }
}

/// One name's live want and what licenses any exposure it adds.
#[derive(Debug, Clone, PartialEq)]
pub enum Want {
    /// No more than the book holds on that side, unscored with its cause, held fixed at `holding` with no live field.
    Hold { holding: Holding, cause: Unscored },
    /// What the book holds on its side, scored live by its field so the solve keeps or exits it against its exit cost.
    Keep(HeldField),
    /// Exposure priced by its candidate, which the whole delta's admission licenses or refuses.
    Enter {
        holding: Holding,
        expected: Expected,
    },
    /// Exposure on the paper account alone, which exercises the order path and earns nothing.
    Exercise { holding: Holding, paper: Paper },
}

impl Want {
    /// The holding wanted when the book holds `held`: a live-scored keep's room ends at what the book holds, while
    /// every other want names its own holding.
    pub fn holding_for(&self, held: Position) -> Holding {
        match self {
            Self::Keep(_) => Holding::of_position(held),
            Self::Hold { holding, .. }
            | Self::Enter { holding, .. }
            | Self::Exercise { holding, .. } => *holding,
        }
    }

    /// The live field a want sets a name held on `held`: a keep's own, an unscored hold's cause, or an entry's
    /// forecast rebuilt along `held`; an exercise has none.
    fn rescore(&self, held: Side) -> Option<Result<HeldField, Unscored>> {
        match self {
            Self::Keep(field) => Some(Ok(*field)),
            Self::Hold { cause, .. } => Some(Err(cause.clone())),
            Self::Enter { expected, .. } => Some(rescore_of_entry(expected, held)),
            Self::Exercise { .. } => None,
        }
    }

    /// The licence a want carries for exposure on `side`, if any.
    fn licence(&self, side: Side) -> Option<Licence> {
        let on_side = |holding: &Holding| holding_side(*holding) == Some(side);
        match self {
            Self::Hold { .. } | Self::Keep(_) => None,
            Self::Enter { holding, expected } => {
                on_side(holding).then(|| Licence::Priced(expected.clone()))
            }
            Self::Exercise { holding, paper } => on_side(holding).then_some(Licence::Paper(*paper)),
        }
    }
}

/// The field `expected` priced along a holding on `held`: its edge with the entry's cost added back and its exit's
/// priced cost, refused when `expected` priced the other side or the rebuilt field lies out of range.
fn rescore_of_entry(expected: &Expected, held: Side) -> Result<HeldField, Unscored> {
    if expected.side() != held {
        return Err(Unscored::OpposingSide {
            priced: expected.side(),
            held,
        });
    }
    expected
        .edge()
        .plus(expected.entry())
        .and_then(|forecast| HeldField::new(forecast, expected.priced()))
        .map_err(Unscored::OutOfRange)
}

/// Why an unscored hold carries no live field.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum Unscored {
    /// The strategy forecasts nothing, so it keeps a name with no field of its own.
    #[error("the strategy forecasts nothing")]
    Unforecast,
    /// No read of the name was offered to the decision.
    #[error("no read was offered")]
    Unoffered,
    #[error(transparent)]
    Unread(ReadRefusal),
    /// The fold trailed the decision by `lag`, past the `bound` a triggering read is decided within.
    #[error("the fold trailed the decision by {lag}, past {bound}")]
    Stale { lag: TimeDelta, bound: TimeDelta },
    #[error(transparent)]
    Declined(Declined),
    /// The name's quote was `age` old at the decision, older than the `horizon` its model forecasts over, so the
    /// forecast would cover a window its input predates.
    #[error("the quote was {age} old, past the horizon of {horizon}")]
    Aged { age: TimeDelta, horizon: TimeDelta },
    /// An entry's field, rebuilt from its edge, entry cost and exit cost, lay out of range.
    #[error(transparent)]
    OutOfRange(PerShareRefusal),
    /// An entry priced `priced`, so its exit cost does not price a holding on `held`.
    #[error("the entry priced {priced}, not a holding on {held}")]
    OpposingSide { priced: Side, held: Side },
}

/// What lets a want add exposure.
#[derive(Debug, Clone)]
enum Licence {
    Priced(Expected),
    Paper(Paper),
}

/// The side a position sits on, `None` when flat.
fn position_side(position: Position) -> Option<Side> {
    match position.units().cmp(&0) {
        Ordering::Greater => Some(Side::Buy),
        Ordering::Less => Some(Side::Sell),
        Ordering::Equal => None,
    }
}

/// The side a holding sits on, `None` when flat.
fn holding_side(holding: Holding) -> Option<Side> {
    match holding.position().units().cmp(&0) {
        Ordering::Greater => Some(Side::Buy),
        Ordering::Less => Some(Side::Sell),
        Ordering::Equal => None,
    }
}

/// Why a live entry was not made, with the holding, count or names that refused it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EntryRefusal {
    #[error(transparent)]
    Opposes(#[from] OpposesHolding),
    #[error(transparent)]
    Holding(#[from] HoldingRefusal),
    /// The candidate priced another name, so it prices nothing in this one.
    #[error("a candidate priced for {priced} cannot enter {entered}")]
    OtherSymbol { entered: Symbol, priced: Symbol },
}

/// The holdings a live decision wants, every exposure it adds licensed, and what it priced along the way; a name
/// absent is wanted flat.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Decided {
    wants: BTreeMap<Symbol, Want>,
    tally: ViabilityTally,
    /// The forecast the deciding read was scored to, `None` at a bar or a read the model did not score.
    forecast: Option<Forecast>,
}

impl Decided {
    /// Every name wanted flat.
    pub fn flat() -> Self {
        Self::default()
    }

    /// Holds `wanted` of `symbol`, capped to what `book` holds on that side, so a hold never raises exposure.
    #[cfg(test)]
    pub fn keep(mut self, book: &Book, symbol: Symbol, wanted: Holding) -> Self {
        let kept = capped_to(book.position(&symbol), wanted);
        self.wants.insert(
            symbol,
            Want::Hold {
                holding: kept,
                cause: Unscored::Unforecast,
            },
        );
        self
    }

    /// Gives `symbol`, held by `book`, the live field `score` reads along the side it is held; when `score` refuses
    /// it, preserves an existing hold's size with the refusal cause or keeps what `book` holds when nothing wanted it
    /// yet. An entry, an exercise and a name the book does not hold are left as they are.
    pub fn rescored(
        mut self,
        book: &Book,
        symbol: &Symbol,
        score: impl FnOnce(Side) -> Result<HeldField, Unscored>,
    ) -> Self {
        let position = book.position(symbol);
        let Some(held) = position_side(position) else {
            return self;
        };
        match self.wants.get(symbol) {
            Some(Want::Enter { .. } | Want::Exercise { .. }) => return self,
            Some(Want::Keep(_) | Want::Hold { .. }) | None => {}
        }
        match score(held) {
            Ok(field) => {
                self.wants.insert(symbol.clone(), Want::Keep(field));
            }
            Err(cause) => match self.wants.get_mut(symbol) {
                Some(Want::Hold {
                    cause: existing, ..
                }) => *existing = cause,
                Some(Want::Keep(_)) | None => {
                    self.wants.insert(
                        symbol.clone(),
                        Want::Hold {
                            holding: Holding::of_position(position),
                            cause,
                        },
                    );
                }
                Some(Want::Enter { .. } | Want::Exercise { .. }) => {}
            },
        }
        self
    }

    /// Enters `shares` of `symbol` on the side `expected` priced, refused for a candidate of another name, against an
    /// opposing holding in `book`, as the laboratory's ledger refuses it, or for a fractional short; tallied as admitted
    /// when the candidate alone clears its floor and as priced at the floor when it does not.
    pub fn enter(
        self,
        book: &Book,
        symbol: Symbol,
        shares: Shares,
        expected: Expected,
    ) -> Result<Self, EntryRefusal> {
        let tally = match expected.clone().admit() {
            Ok(admitted) => ViabilityTally::admitted(&admitted, shares),
            Err(AdmissionRefusal::InsideFloor { floor, .. }) => ViabilityTally::priced(floor),
            Err(AdmissionRefusal::OutOfRange(_)) => ViabilityTally::default(),
        };
        let mut entered = self.top_up(book, symbol, shares, expected)?;
        entered.tally = entered.tally.combine(tally);
        Ok(entered)
    }

    /// Wants `shares` of `symbol` under `expected` without tallying an admission, for continuing or renewing a top-up;
    /// refused as `enter` refuses.
    pub fn top_up(
        mut self,
        book: &Book,
        symbol: Symbol,
        shares: Shares,
        expected: Expected,
    ) -> Result<Self, EntryRefusal> {
        if *expected.symbol() != symbol {
            return Err(EntryRefusal::OtherSymbol {
                entered: symbol,
                priced: expected.symbol().clone(),
            });
        }
        admits_entry(book.position(&symbol), expected.side())?;
        let holding = match expected.side() {
            Side::Buy => Holding::Long(shares),
            Side::Sell => Holding::short(shares)?,
        };
        self.wants.insert(symbol, Want::Enter { holding, expected });
        Ok(self)
    }

    /// Every holding of `target` on the paper account's licence.
    pub fn exercised(target: &Target, paper: Paper) -> Self {
        Self {
            wants: target
                .holdings()
                .iter()
                .map(|(symbol, holding)| {
                    (
                        symbol.clone(),
                        Want::Exercise {
                            holding: *holding,
                            paper,
                        },
                    )
                })
                .collect(),
            tally: ViabilityTally::default(),
            forecast: None,
        }
    }

    /// Records a candidate priced and refused at `floor`.
    pub fn priced(mut self, floor: PerShare) -> Self {
        self.tally = self.tally.combine(ViabilityTally::priced(floor));
        self
    }

    pub fn wants(&self) -> &BTreeMap<Symbol, Want> {
        &self.wants
    }

    pub fn tally(&self) -> ViabilityTally {
        self.tally
    }

    /// The decision as read at `forecast`.
    pub fn forecasting(mut self, forecast: Option<Forecast>) -> Self {
        self.forecast = forecast;
        self
    }

    pub fn forecast(&self) -> Option<Forecast> {
        self.forecast
    }

    /// The decision a roll offers the delta under `clearing`: alone, without the entries whose candidate does not clear
    /// its own floor; jointly, whole.
    fn clearing(&self, clearing: Clearing) -> Self {
        let mut cleared = self.clone();
        cleared.wants.retain(|_, want| match (clearing, want) {
            (Clearing::Alone, Want::Enter { expected, .. }) => expected.clone().admit().is_ok(),
            (Clearing::Alone, Want::Hold { .. } | Want::Keep(_) | Want::Exercise { .. })
            | (
                Clearing::Jointly,
                Want::Enter { .. } | Want::Hold { .. } | Want::Keep(_) | Want::Exercise { .. },
            ) => true,
        });
        cleared
    }

    /// The holdings wanted against `book`, for risk and the orders, with each live-scored keep resolved to what `book`
    /// holds on its side.
    pub fn target(&self, book: &Book) -> Target {
        Target::new(
            self.wants
                .iter()
                .map(|(symbol, want)| (symbol.clone(), want.holding_for(book.position(symbol))))
                .collect::<BTreeMap<_, _>>(),
        )
    }
}

/// `wanted` held no larger than `held` on the same side, and flat on the other.
pub(crate) fn capped_to(held: Position, wanted: Holding) -> Holding {
    match (held.units().cmp(&0), wanted.position().units().cmp(&0)) {
        (Ordering::Greater, Ordering::Greater) | (Ordering::Less, Ordering::Less) => {
            wanted.capped(held.units().unsigned_abs())
        }
        (Ordering::Greater, Ordering::Less | Ordering::Equal)
        | (Ordering::Less, Ordering::Greater | Ordering::Equal)
        | (Ordering::Equal, Ordering::Less | Ordering::Equal | Ordering::Greater) => {
            Holding::Long(Shares::default())
        }
    }
}

/// Which entries a roll offers the solve: under declared couplings only those each clearing its own floor, since no
/// leg can lower the energy but by its own field; under priced couplings every one, since a leg short of its floor may
/// lower the energy as a hedge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clearing {
    Alone,
    Jointly,
}

/// The target a decision rolls from or toward: an exit-clearing keep resolves to flat rather than the book's holding,
/// while every other want resolves as `Decided::target` does.
fn roll_target(decided: &Decided, book: &Book) -> Target {
    Target::new(
        decided
            .wants
            .iter()
            .map(|(symbol, want)| {
                let holding = match want {
                    Want::Keep(field) if field.clears_exit() => Holding::Long(Shares::default()),
                    Want::Keep(_)
                    | Want::Hold { .. }
                    | Want::Enter { .. }
                    | Want::Exercise { .. } => want.holding_for(book.position(symbol)),
                };
                (symbol.clone(), holding)
            })
            .collect::<BTreeMap<_, _>>(),
    )
}

/// The decision `progress` of the way from `from` to `to` with the entries `clearing` offers, each name rolled as `roll`
/// rolls a target; a rolled holding past what `book` holds keeps the candidate or attestation of whichever decision
/// wanted at least as much on that side, the incoming one first, so a candidate never prices more than it sized, and
/// is capped to the book when neither did.
pub fn roll_decided(
    from: &Decided,
    to: &Decided,
    book: &Book,
    progress: Progress,
    clearing: Clearing,
) -> Decided {
    let (from, to) = (&from.clearing(clearing), &to.clearing(clearing));
    let rolled = roll(&roll_target(from, book), &roll_target(to, book), progress);
    let symbols: BTreeSet<&Symbol> = from.wants.keys().chain(to.wants.keys()).collect();
    let wants = symbols
        .into_iter()
        .filter_map(|symbol| {
            let held = book.position(symbol);
            // Only the incoming decision's want sets a live field, so rolling into a non-forecasting stretch blends
            // toward its target without inheriting the outgoing stretch's score.
            let rescore = position_side(held)
                .and_then(|side| to.wants.get(symbol).and_then(|want| want.rescore(side)));
            // A roll's target drops a flat holding, but a flat hold still carries the field, or its cause, of what the
            // book holds.
            let holding = match (rolled.holdings().get(symbol), &rescore) {
                (Some(holding), _) => *holding,
                (None, Some(_)) => Holding::Long(Shares::default()),
                (None, None) => return None,
            };
            let raises = capped_to(held, holding) != holding;
            let licence = holding_side(holding).and_then(|side| {
                [to.wants.get(symbol), from.wants.get(symbol)]
                    .into_iter()
                    .flatten()
                    .filter(|want| want.holding_for(held).shares() >= holding.shares())
                    .find_map(|want| want.licence(side))
            });
            let want = match (raises, licence) {
                (true, Some(Licence::Priced(expected))) => Want::Enter { holding, expected },
                (true, Some(Licence::Paper(paper))) => Want::Exercise { holding, paper },
                (true, None) | (false, Some(_) | None) => match rescore {
                    Some(Ok(field)) => Want::Keep(field),
                    Some(Err(cause)) => Want::Hold {
                        holding: capped_to(held, holding),
                        cause,
                    },
                    None => Want::Hold {
                        holding: capped_to(held, holding),
                        cause: Unscored::Unforecast,
                    },
                },
            };
            Some((symbol.clone(), want))
        })
        .collect();
    // The incoming decision's forecast is the read's when both scored it.
    Decided {
        wants,
        tally: from.tally.combine(to.tally),
        forecast: to.forecast.or(from.forecast),
    }
}

/// What licenses the exposure a solve's delta adds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaLicence {
    /// The delta adds no exposure, so it needs none.
    Reducing,
    /// The whole-delta admission over every leg that adds exposure.
    Admitted(AdmittedDelta),
    /// Every leg that adds exposure exercised on the paper account.
    Paper(Paper),
}

/// Why a delta's added exposure was not licensed, with the sums or the name that refused it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum Unlicensed {
    #[error(transparent)]
    Refused(DeltaRefusal),
    /// A leg adds exposure no want priced or exercised, on the side it adds.
    #[error("{symbol} adds exposure no want licenses")]
    Unwanted { symbol: Symbol },
    /// Some legs were priced and others exercised on paper, which no one licence covers.
    #[error("priced and paper legs cannot share a licence")]
    Mixed,
}

/// A delta's licence as journaled.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Licensing {
    Reducing,
    Admitted(AdmittedDeltaRecord),
    Paper,
    Unlicensed(Unlicensed),
}

/// A licensed target as journaled beside the ground state it was licensed from, and the refusal of the ground state
/// solved before it when its exposure-adding legs were held and the book solved again.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LicensedRecord {
    target: Target,
    licensing: Licensing,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refused: Option<Unlicensed>,
}

impl LicensedRecord {
    /// The refusal the decision's delta met: the first solve's, the delta it wanted, kept beside a re-solved licence,
    /// else the licence's own, which is then the first solve's; a re-solve's refusal is never read.
    pub fn refusal(&self) -> Option<&Unlicensed> {
        match &self.licensing {
            Licensing::Unlicensed(refused) => Some(self.refused.as_ref().unwrap_or(refused)),
            Licensing::Reducing | Licensing::Admitted(_) | Licensing::Paper => {
                self.refused.as_ref()
            }
        }
    }
}

/// The target a decision may trade to: the solve's ground state when its delta is licensed whole, else the ground state
/// with every exposure-adding leg returned to the book, since a reduction needs no licence and a forced exit must go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Licensed {
    target: Target,
    licence: Result<DeltaLicence, Unlicensed>,
    refused: Option<Unlicensed>,
}

impl Licensed {
    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn licence(&self) -> &Result<DeltaLicence, Unlicensed> {
        &self.licence
    }

    pub fn record(&self) -> LicensedRecord {
        LicensedRecord {
            target: self.target.clone(),
            licensing: self.licensing(),
            refused: self.refused.clone(),
        }
    }

    pub fn licensing(&self) -> Licensing {
        match &self.licence {
            Ok(DeltaLicence::Reducing) => Licensing::Reducing,
            Ok(DeltaLicence::Admitted(admitted)) => Licensing::Admitted(admitted.record()),
            Ok(DeltaLicence::Paper(_)) => Licensing::Paper,
            Err(unlicensed) => Licensing::Unlicensed(unlicensed.clone()),
        }
    }
}

/// Reads the delta from `book` to `ground` as one decision: each leg adding exposure must be wanted on its side by
/// `decided`, and the priced ones are admitted together by `admit_delta`, all or none; a ground state equal to the
/// book adds nothing and so trades nothing.
pub fn license(book: &Book, ground: &Target, decided: &Decided, impact: Impact) -> Licensed {
    let mut priced = Vec::new();
    let mut paper = None;
    let mut unwanted = None;
    for (symbol, holding) in ground.holdings() {
        let kept = capped_to(book.position(symbol), *holding);
        let added = holding.shares().units() - kept.shares().units();
        let side = holding_side(*holding);
        let (Some(side), true) = (side, added > 0) else {
            continue;
        };
        match decided.wants.get(symbol) {
            Some(Want::Enter { expected, .. }) if expected.side() == side => {
                priced.push((Shares::from_units(added), expected));
            }
            Some(Want::Exercise {
                holding,
                paper: attested,
            }) if holding_side(*holding) == Some(side) => {
                paper = Some(*attested);
            }
            Some(
                Want::Hold { .. } | Want::Keep(_) | Want::Enter { .. } | Want::Exercise { .. },
            )
            | None => {
                unwanted.get_or_insert_with(|| symbol.clone());
            }
        }
    }
    let licence = match (unwanted, priced.is_empty(), paper) {
        (Some(symbol), _, _) => Err(Unlicensed::Unwanted { symbol }),
        (None, true, None) => Ok(DeltaLicence::Reducing),
        (None, true, Some(paper)) => Ok(DeltaLicence::Paper(paper)),
        (None, false, Some(_)) => Err(Unlicensed::Mixed),
        (None, false, None) => admit_delta(priced, impact)
            .map(DeltaLicence::Admitted)
            .map_err(Unlicensed::Refused),
    };
    let target = match &licence {
        Ok(_) => ground.clone(),
        Err(_) => Target::new(
            ground
                .holdings()
                .iter()
                .map(|(symbol, holding)| {
                    (symbol.clone(), capped_to(book.position(symbol), *holding))
                })
                .collect::<BTreeMap<_, _>>(),
        ),
    };
    Licensed {
        target,
        licence,
        refused: None,
    }
}

/// Each name whose holding in `ground` adds exposure beyond what `book` holds.
fn adding(book: &Book, ground: &Target) -> BTreeSet<Symbol> {
    ground
        .holdings()
        .iter()
        .filter(|(symbol, holding)| capped_to(book.position(symbol), **holding) != **holding)
        .map(|(symbol, _)| symbol.clone())
        .collect()
}

/// Solves `problem` and licenses the ground state's delta from `book`; a refused licence holds every exposure-adding
/// leg where the book holds it and solves again, so the cuts that made room for the refused legs are undone, and that
/// second ground state is licensed with the first refusal kept beside it; each leg is charged the impact the problem's
/// energy charges, none for a nearest target.
pub fn solve_licensed(
    solver: Solver,
    problem: &Problem,
    book: &Book,
    decided: &Decided,
) -> (Solution, Licensed) {
    let impact = match problem.objective() {
        Objective::Joint(energy) => energy.impact(),
        Objective::Nearest(_) => Impact::default(),
    };
    let solution = solver.solve(problem);
    let licensed = license(book, solution.target(), decided, impact);
    match licensed.licence {
        Ok(_) => (solution, licensed),
        Err(refused) => {
            let held = problem.unlicensed(&adding(book, solution.target()));
            let solution = solver.solve(&held);
            let licensed = Licensed {
                refused: Some(refused),
                ..license(book, solution.target(), decided, impact)
            };
            (solution, licensed)
        }
    }
}

/// The holdings a strategy wants; a symbol absent from it is wanted flat.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(from = "BTreeMap<Symbol, Holding>", into = "BTreeMap<Symbol, Holding>")]
pub struct Target(BTreeMap<Symbol, Holding>);

impl From<BTreeMap<Symbol, Holding>> for Target {
    fn from(holdings: BTreeMap<Symbol, Holding>) -> Self {
        Self::new(holdings)
    }
}

impl From<Target> for BTreeMap<Symbol, Holding> {
    fn from(target: Target) -> Self {
        target.0
    }
}

impl Target {
    /// Zero holdings are dropped, so equal wants are equal targets.
    pub fn new<Wanted: Into<Holding>>(holdings: BTreeMap<Symbol, Wanted>) -> Self {
        Self(
            holdings
                .into_iter()
                .map(|(symbol, wanted)| (symbol, wanted.into()))
                .filter(|(_, holding)| !holding.shares().is_zero())
                .collect(),
        )
    }

    pub fn holdings(&self) -> &BTreeMap<Symbol, Holding> {
        &self.0
    }

    /// The signed millionths wanted in `symbol`, zero when absent.
    fn wanted(&self, symbol: &Symbol) -> i128 {
        self.0
            .get(symbol)
            .map_or(0, |holding| holding.position().units())
    }
}

/// One name's wanted holding: long any count of millionths, or short whole shares, since a broker lends no fraction.
// Written as signed millionths, so a long reads back from journals written when targets were long-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "HoldingUnits", into = "HoldingUnits")]
pub enum Holding {
    Long(Shares),
    Short(WholeShares),
}

/// A short's size: at least one whole share, at most `i64::MAX` millionths so its signed count is written exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WholeShares(Shares);

/// Why a signed count cannot be a holding, naming the count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HoldingRefusal {
    #[error("a short of {} millionths is not a whole number of shares", .position.units())]
    FractionalShort { position: Position },
    #[error("{} millionths is past what a holding holds", .position.units())]
    BeyondRange { position: Position },
}

impl From<Shares> for Holding {
    fn from(shares: Shares) -> Self {
        Self::Long(shares)
    }
}

impl TryFrom<Position> for Holding {
    type Error = HoldingRefusal;

    fn try_from(position: Position) -> Result<Self, Self::Error> {
        let units = position.units();
        if let Ok(long) = u64::try_from(units) {
            return Ok(Self::Long(Shares::from_units(long)));
        }
        let short = u64::try_from(units.unsigned_abs())
            .ok()
            .filter(|short| i64::try_from(*short).is_ok())
            .ok_or(HoldingRefusal::BeyondRange { position })?;
        if !short.is_multiple_of(SHARE_SCALE) {
            return Err(HoldingRefusal::FractionalShort { position });
        }
        Ok(Self::Short(WholeShares(Shares::from_units(short))))
    }
}

impl Holding {
    /// A short of `shares`, refused unless whole.
    pub fn short(shares: Shares) -> Result<Self, HoldingRefusal> {
        Self::try_from(Position::from_units(-i128::from(shares.units())))
    }

    /// The signed count, negative when short.
    pub fn position(self) -> Position {
        match self {
            Self::Long(shares) => Position::from_units(i128::from(shares.units())),
            Self::Short(short) => Position::from_units(-i128::from(short.0.units())),
        }
    }

    /// The count on either side, which exposure is measured on.
    pub fn shares(self) -> Shares {
        match self {
            Self::Long(shares) => shares,
            Self::Short(short) => short.0,
        }
    }

    /// The holding on the same side with at most `units` millionths, a short truncated to whole shares.
    pub fn capped(self, units: u128) -> Self {
        let kept = u64::try_from(u128::from(self.shares().units()).min(units))
            .expect("a capped holding is at most the holding");
        match self {
            Self::Long(_) => Self::Long(Shares::from_units(kept)),
            Self::Short(_) => Self::short_at_most(kept),
        }
    }

    /// The most whole shares short within `units` millionths, capped at `i64::MAX` and flat when none, so zero has one
    /// form and every short fits `WholeShares`.
    fn short_at_most(units: u64) -> Self {
        let capped = units.min(i64::MAX as u64);
        let whole = capped - capped % SHARE_SCALE;
        match whole {
            0 => Self::Long(Shares::default()),
            1.. => Self::Short(WholeShares(Shares::from_units(whole))),
        }
    }

    /// The holding `position` is, truncating fractional shorts toward flat and saturating beyond-range counts within
    /// what a holding can represent.
    pub(crate) fn of_position(position: Position) -> Self {
        match Self::try_from(position) {
            Ok(holding) => holding,
            Err(HoldingRefusal::FractionalShort { .. }) => Self::truncated(position),
            Err(HoldingRefusal::BeyondRange { .. }) => match position.units() >= 0 {
                true => Self::Long(Shares::from_units(u64::MAX)),
                false => Self::short_at_most(u64::MAX),
            },
        }
    }

    /// The holding at `position`, a short truncated toward zero to whole shares; only for a count between two holdings.
    pub(crate) fn truncated(position: Position) -> Self {
        let units = u64::try_from(position.units().unsigned_abs())
            .expect("a count between two holdings fits u64");
        match position.units() >= 0 {
            true => Self::Long(Shares::from_units(units)),
            false => Self::short_at_most(units),
        }
    }
}

/// A holding as journaled: a long's millionths, or a short's negated.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
enum HoldingUnits {
    Long(u64),
    Short(i64),
}

impl TryFrom<HoldingUnits> for Holding {
    type Error = HoldingRefusal;

    fn try_from(units: HoldingUnits) -> Result<Self, Self::Error> {
        let signed = match units {
            HoldingUnits::Long(units) => i128::from(units),
            HoldingUnits::Short(units) => i128::from(units),
        };
        Self::try_from(Position::from_units(signed))
    }
}

impl From<Holding> for HoldingUnits {
    fn from(holding: Holding) -> Self {
        match holding {
            Holding::Long(shares) => Self::Long(shares.units()),
            Holding::Short(short) => Self::Short(
                -i64::try_from(short.0.units()).expect("a short is at most i64::MAX millionths"),
            ),
        }
    }
}

/// The parts of `PROGRESS_SCALE` a switch has rolled from its outgoing target to its incoming one.
pub const PROGRESS_SCALE: u32 = 1_000_000;

/// How far a roll-off has gone, from none to all of the way, journaled as its parts of `PROGRESS_SCALE`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "u32")]
pub struct Progress(u32);

/// Parts past `PROGRESS_SCALE`, which no roll-off reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{parts} parts is past {PROGRESS_SCALE}")]
pub struct ProgressRefusal {
    parts: u32,
}

impl TryFrom<u32> for Progress {
    type Error = ProgressRefusal;

    fn try_from(parts: u32) -> Result<Self, Self::Error> {
        Self::new(parts)
    }
}

impl Progress {
    pub const NONE: Self = Self(0);
    pub const WHOLE: Self = Self(PROGRESS_SCALE);

    /// `parts` of `PROGRESS_SCALE` through a roll-off, refused past the whole.
    pub fn new(parts: u32) -> Result<Self, ProgressRefusal> {
        if parts > PROGRESS_SCALE {
            return Err(ProgressRefusal { parts });
        }
        Ok(Self(parts))
    }

    /// The share of `window` that `elapsed` covers, held to `[NONE, WHOLE]`; a zero window has already rolled.
    pub fn of(elapsed: TimeDelta, window: TimeDelta) -> Self {
        if elapsed >= window {
            return Self::WHOLE;
        }
        if elapsed <= TimeDelta::zero() {
            return Self::NONE;
        }
        let parts = nanoseconds(elapsed) * i128::from(PROGRESS_SCALE) / nanoseconds(window);
        Self(u32::try_from(parts).expect("a partial roll is under the scale"))
    }
}

fn nanoseconds(span: TimeDelta) -> i128 {
    i128::from(span.num_seconds()) * 1_000_000_000 + i128::from(span.subsec_nanos())
}

/// The target `progress` of the way from `from` to `to`, each holding moved toward `to` and truncated toward `from`,
/// and a short then toward zero to whole shares, so a switch blends from the outgoing strategy's holdings into the
/// incoming one's over its window.
pub fn roll(from: &Target, to: &Target, progress: Progress) -> Target {
    let symbols: BTreeSet<&Symbol> = from.0.keys().chain(to.0.keys()).collect();
    Target::new(
        symbols
            .into_iter()
            .map(|symbol| {
                let (start, end) = (from.wanted(symbol), to.wanted(symbol));
                let moved = (end - start) * i128::from(progress.0) / i128::from(PROGRESS_SCALE);
                let rolled = Holding::truncated(Position::from_units(start + moved));
                (symbol.clone(), rolled)
            })
            .collect(),
    )
}

/// An instruction to trade `shares` of `symbol`, never zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Order {
    symbol: Symbol,
    side: Side,
    shares: Shares,
    leg: Leg,
}

/// Whether an order takes its holding toward flat or away from it; no order does both, since a broker refuses one
/// across zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Leg {
    Reducing,
    Increasing,
}

impl Order {
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn side(&self) -> Side {
        self.side
    }

    pub fn shares(&self) -> Shares {
        self.shares
    }

    pub fn leg(&self) -> Leg {
        self.leg
    }

    /// Whether the order opens or adds to a short, the only kind that borrows.
    pub fn borrows(&self) -> bool {
        match (self.side, self.leg) {
            (Side::Sell, Leg::Increasing) => true,
            (Side::Sell, Leg::Reducing) | (Side::Buy, Leg::Reducing | Leg::Increasing) => false,
        }
    }

    /// The orders taking `symbol` from `from` to `to` millionths, which lie on one side of zero: none when equal, and
    /// a gap past one order's `u64` units as several.
    fn between(symbol: &Symbol, from: i128, to: i128) -> Vec<Self> {
        let side = match to.cmp(&from) {
            Ordering::Equal => return Vec::new(),
            Ordering::Greater => Side::Buy,
            Ordering::Less => Side::Sell,
        };
        let leg = match to.unsigned_abs() < from.unsigned_abs() {
            true => Leg::Reducing,
            false => Leg::Increasing,
        };
        let mut remaining = to.abs_diff(from);
        let mut split = Vec::new();
        while remaining > 0 {
            let units = u64::try_from(remaining).unwrap_or(u64::MAX);
            remaining -= u128::from(units);
            split.push(Self {
                symbol: symbol.clone(),
                side,
                shares: Shares::from_units(units),
                leg,
            });
        }
        split
    }
}

/// The orders that take `book` to `target`, sells before buys so a rebalance frees cash before spending it. A gap
/// across zero is split there, the close to flat going before the open beyond it.
pub fn orders(book: &Book, target: &Target) -> Vec<Order> {
    // Straight to the target, which holds while our orders are small against volume; a schedule stage goes here if not.
    let symbols = book.positions().keys().chain(target.0.keys());
    let mut orders: Vec<Order> = symbols
        .collect::<BTreeSet<_>>()
        .into_iter()
        .flat_map(|symbol| {
            let (held, wanted) = (book.position(symbol).units(), target.wanted(symbol));
            let waypoint = match held.signum() * wanted.signum() < 0 {
                true => 0,
                false => wanted,
            };
            let mut split = Order::between(symbol, held, waypoint);
            split.extend(Order::between(symbol, waypoint, wanted));
            split
        })
        .collect();
    orders.sort_by_key(|order| order.side == Side::Buy);
    orders
}

#[cfg(test)]
mod tests {
    use crate::common::cost::impact::Impact;
    use chrono::{DateTime, Utc};
    use proptest::prelude::*;

    use super::{
        BTreeMap, Book, Clearing, Decided, EntryRefusal, Holding, HoldingRefusal, Leg,
        OpposesHolding, Order, Paper, Position, Progress, ProgressRefusal, Shares, Side, Symbol,
        Target, TimeDelta, Want, capped_to, orders, roll, roll_decided,
    };
    use super::{HeldField, PerShare, Unscored, rescore_of_entry};
    use crate::common::book::{Cash, Fill};
    use crate::common::cost::admission::Expected;
    use crate::common::market::{DollarVolume, Price};
    use crate::common::monoid::{Monoid, concatenate};

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// A record's refusal is the first solve's when one was kept, whatever the re-solve's licence, else the licence's.
    #[test]
    fn test_a_record_reads_the_first_solves_refusal_before_its_licence() {
        use super::{LicensedRecord, Unlicensed};
        use crate::common::cost::admission::DeltaRefusal;
        let inside = Unlicensed::Refused(DeltaRefusal::InsideFloor {
            net: Cash::from_units(1),
            quadrature_floor: Cash::from_units(2),
        });
        let record = |licensing: serde_json::Value, refused: Option<&Unlicensed>| {
            let mut value = serde_json::json!({"target": {}, "licensing": licensing});
            if let Some(refused) = refused {
                value["refused"] = serde_json::to_value(refused).unwrap();
            }
            serde_json::from_value::<LicensedRecord>(value).unwrap()
        };
        let mixed = serde_json::json!({"unlicensed": Unlicensed::Mixed});
        assert_eq!(
            record(mixed.clone(), Some(&inside)).refusal(),
            Some(&inside)
        );
        assert_eq!(
            record(serde_json::json!("reducing"), Some(&inside)).refusal(),
            Some(&inside)
        );
        assert_eq!(
            record(serde_json::json!({"unlicensed": inside.clone()}), None).refusal(),
            Some(&inside)
        );
        assert_eq!(record(mixed, None).refusal(), Some(&Unlicensed::Mixed));
        assert_eq!(record(serde_json::json!("reducing"), None).refusal(), None);
        // A first solve refused for a repeated name reads as that refusal, though its held re-solve lay inside its floor.
        let repeated = Unlicensed::Refused(DeltaRefusal::Repeated {
            symbol: symbol("AAA"),
        });
        assert_eq!(
            record(
                serde_json::json!({"unlicensed": inside.clone()}),
                Some(&repeated)
            )
            .refusal(),
            Some(&repeated)
        );
    }

    fn filled(order: &Order, ticks: i64) -> Fill {
        Fill::new(
            "2026-09-25T13:30:00Z".parse::<DateTime<Utc>>().unwrap(),
            order.symbol.clone(),
            order.side,
            order.shares,
            Price::from_ticks(ticks).unwrap(),
            DollarVolume::default(),
        )
        .unwrap()
    }

    fn arbitrary_long_holdings() -> impl prop::strategy::Strategy<Value = BTreeMap<Symbol, Shares>>
    {
        prop::collection::btree_map(
            prop::sample::select(vec!["AAPL", "MSFT", "SPY", "QQQ"]).prop_map(symbol),
            (0..1_000_000_000u64).prop_map(Shares::from_units),
            0..4,
        )
    }

    /// Longs of any millionths and shorts of whole shares, so a target can cross the book through zero.
    fn arbitrary_holdings() -> impl prop::strategy::Strategy<Value = BTreeMap<Symbol, Holding>> {
        prop::collection::btree_map(
            prop::sample::select(vec!["AAPL", "MSFT", "SPY", "QQQ"]).prop_map(symbol),
            prop_oneof![
                (0..1_000_000_000u64).prop_map(|units| Holding::from(Shares::from_units(units))),
                (0..1_000u64)
                    .prop_map(|count| Holding::short(Shares::whole(count).unwrap()).unwrap()),
            ],
            0..4,
        )
    }

    fn positions(target: &Target) -> BTreeMap<Symbol, Position> {
        target
            .holdings()
            .iter()
            .map(|(symbol, holding)| (symbol.clone(), holding.position()))
            .collect()
    }

    #[test]
    fn test_a_gap_past_one_order_is_split_into_orders_that_each_fit() {
        let symbol = Symbol::new("ABC").unwrap();
        let book = holding(&BTreeMap::from([(
            symbol.clone(),
            Holding::from(Shares::from_units(u64::MAX)),
        )]));
        let target = Target::new(BTreeMap::from([(
            symbol,
            Holding::short(Shares::whole(1).unwrap()).unwrap(),
        )]));
        let sold: Vec<(Side, u64)> = orders(&book, &target)
            .iter()
            .map(|order| (order.side(), order.shares().units()))
            .collect();
        assert_eq!(
            sold,
            [
                (Side::Sell, 18_446_744_073_709_551_615),
                (Side::Sell, 1_000_000)
            ]
        );
    }

    fn holding(holdings: &BTreeMap<Symbol, Holding>) -> Book {
        Book::reported(
            Cash::default(),
            holdings
                .iter()
                .map(|(symbol, holding)| (symbol.clone(), holding.position())),
        )
    }

    #[test]
    fn test_a_rebalance_sells_before_it_buys() {
        let book = holding(&BTreeMap::from([(
            symbol("MSFT"),
            Holding::from(Shares::whole(5).unwrap()),
        )]));
        let target = Target::new(BTreeMap::from([
            (symbol("AAPL"), Shares::whole(2).unwrap()),
            (symbol("SPY"), Shares::whole(0).unwrap()),
        ]));
        let orders = orders(&book, &target);
        let sides: Vec<_> = orders
            .iter()
            .map(|order| (order.symbol().as_str(), order.side(), order.shares()))
            .collect();
        assert_eq!(
            sides,
            [
                ("MSFT", Side::Sell, Shares::whole(5).unwrap()),
                ("AAPL", Side::Buy, Shares::whole(2).unwrap()),
            ]
        );
    }

    /// Thirty seconds of a two-minute window is a quarter; before it is none, at or past it all, and a zero window
    /// has already rolled.
    #[test]
    fn test_progress_is_the_share_of_the_window_elapsed() {
        let window = TimeDelta::minutes(2);
        assert_eq!(
            Progress::of(TimeDelta::seconds(30), window),
            Progress(250_000)
        );
        assert_eq!(Progress::of(TimeDelta::seconds(-1), window), Progress::NONE);
        assert_eq!(Progress::of(TimeDelta::zero(), window), Progress::NONE);
        assert_eq!(Progress::of(window, window), Progress(1_000_000));
        assert_eq!(Progress::of(TimeDelta::minutes(5), window), Progress::WHOLE);
        assert_eq!(
            Progress::of(TimeDelta::zero(), TimeDelta::zero()),
            Progress::WHOLE
        );
        assert_eq!(
            Progress::of(TimeDelta::microseconds(100), TimeDelta::microseconds(400)),
            Progress(250_000)
        );
    }

    #[test]
    fn test_progress_reads_back_and_refuses_parts_past_the_scale() {
        let half = Progress::of(TimeDelta::seconds(30), TimeDelta::minutes(1));
        assert_eq!(serde_json::to_string(&half).unwrap(), "500000");
        assert_eq!(
            serde_json::from_str::<Progress>("500000").unwrap(),
            Progress(500_000)
        );
        assert_eq!(
            serde_json::from_str::<Progress>("1000000").unwrap(),
            Progress::WHOLE
        );
        assert_eq!(
            Progress::new(1_000_001),
            Err(ProgressRefusal { parts: 1_000_001 })
        );
        assert!(serde_json::from_str::<Progress>("1000001").is_err());
    }

    /// A candidate to buy `AAA` that clears its floor alone, from the decision fixtures.
    fn priced_buy() -> Expected {
        use crate::common::decision::assessed;
        use crate::common::decision::fixtures::{cost, model, read};
        assessed(&model(), &cost(), &read("AAA", 1, 1.0), &mut Vec::new())
            .priced
            .unwrap()
    }

    /// A delta that only reduces needs no licence; one that adds exposure in a name its decision priced is admitted
    /// whole over the shares it adds, and its reductions ride along.
    #[test]
    fn test_a_delta_adding_priced_exposure_is_licensed_whole() {
        use super::{DeltaLicence, license};
        let book = Book::reported(
            Cash::default(),
            [
                (symbol("AAA"), Position::from_units(2_000_000)),
                (symbol("BBB"), Position::from_units(5_000_000)),
            ],
        );
        let reducing = Target::new(BTreeMap::from([(symbol("BBB"), Shares::whole(1).unwrap())]));
        let licensed = license(&book, &reducing, &Decided::flat(), Impact::default());
        assert_eq!(licensed.licence(), &Ok(DeltaLicence::Reducing));
        assert_eq!(licensed.target(), &reducing);
        let decided = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(9).unwrap(),
                priced_buy(),
            )
            .unwrap();
        let ground = Target::new(BTreeMap::from([
            (symbol("AAA"), Shares::whole(9).unwrap()),
            (symbol("BBB"), Shares::whole(1).unwrap()),
        ]));
        let licensed = license(&book, &ground, &decided, Impact::default());
        let Ok(DeltaLicence::Admitted(delta)) = licensed.licence() else {
            panic!("{licensed:?}");
        };
        assert_eq!(
            delta.legs(),
            &BTreeMap::from([(symbol("AAA"), (Side::Buy, Shares::whole(7).unwrap()))])
        );
        assert_eq!(licensed.target(), &ground);
    }

    /// `raw`'s field at an imbalance of 1.0, 200 basis points of a $10 mid, along a holding on `held`.
    fn forecast(raw: &str, held: Side) -> Result<HeldField, Unscored> {
        use crate::common::decision::fixtures::{cost, model, read};
        crate::common::decision::forecast_along(
            &model(),
            &cost(),
            &read(raw, 1, 1.0),
            held,
            &mut Vec::new(),
        )
        .map_err(Unscored::Declined)
    }

    /// A field of `forecast` millionths with an exit costing nothing.
    fn costless(forecast: i64) -> HeldField {
        use crate::common::cost::model::PricedCost;
        HeldField::new(
            per_share(forecast),
            PricedCost::of(PerShare::ZERO, PerShare::ZERO),
        )
        .unwrap()
    }

    /// The field of a live-scored keep.
    fn kept_field(want: &Want) -> HeldField {
        match want {
            Want::Keep(field) => *field,
            other @ (Want::Hold { .. } | Want::Enter { .. } | Want::Exercise { .. }) => {
                panic!("{other:?}")
            }
        }
    }

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    /// A ground state keeping more of a scored keep than it wants, up to what the book holds, only reduces, so it needs
    /// no licence, while one past the book adds exposure the keep cannot license.
    #[test]
    fn test_keeping_more_of_a_scored_keep_needs_no_licence() {
        use super::{DeltaLicence, Unlicensed, license};
        let book = Book::reported(
            Cash::default(),
            [(symbol("AAA"), Position::from_units(5_000_000))],
        );
        let decided = Decided::flat().rescored(&book, &symbol("AAA"), |held| forecast("AAA", held));
        let scored = kept_field(&decided.wants()[&symbol("AAA")]);
        assert_eq!(scored.forecast(), per_share(200_000));
        assert_eq!(scored.reduction(), per_share(10_214));
        let ground = |kept| {
            Target::new(BTreeMap::from([(
                symbol("AAA"),
                Shares::whole(kept).unwrap(),
            )]))
        };
        for kept in [3, 5] {
            let licensed = license(&book, &ground(kept), &decided, Impact::default());
            assert_eq!(licensed.licence(), &Ok(DeltaLicence::Reducing));
            assert_eq!(licensed.target(), &ground(kept));
        }
        assert_eq!(
            license(&book, &ground(6), &decided, Impact::default()).licence(),
            &Err(Unlicensed::Unwanted {
                symbol: symbol("AAA")
            })
        );
    }

    /// A roll takes a held name's field from the incoming decision's want before the outgoing one's, so an outgoing score
    /// never outlives an incoming refusal, and reads an entry's forecast for the share of it the book already holds.
    #[test]
    fn test_a_roll_takes_the_incoming_field_and_reads_an_entry_s() {
        let book = Book::reported(
            Cash::default(),
            [(symbol("AAA"), Position::from_units(5_000_000))],
        );
        let keeping = |rescore: Result<HeldField, Unscored>| {
            Decided::flat().rescored(&book, &symbol("AAA"), |_| rescore)
        };
        let rolled = |from: &Decided, to: &Decided| {
            roll_decided(from, to, &book, Progress(500_000), Clearing::Alone).wants()
                [&symbol("AAA")]
                .clone()
        };
        let five = Holding::Long(Shares::whole(5).unwrap());
        assert_eq!(
            rolled(
                &keeping(Ok(costless(190_000))),
                &keeping(Err(Unscored::Unoffered))
            ),
            Want::Hold {
                holding: five,
                cause: Unscored::Unoffered,
            }
        );
        assert_eq!(
            rolled(
                &keeping(Ok(costless(190_000))),
                &keeping(Ok(costless(-50_000)))
            ),
            Want::Keep(costless(-50_000))
        );
        let entry = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(9).unwrap(),
                priced_buy(),
            )
            .unwrap();
        assert_eq!(
            rolled(&Decided::flat(), &entry),
            Want::Keep(
                HeldField::new(
                    per_share(200_000),
                    crate::common::cost::model::PricedCost::of(per_share(10_000), per_share(214)),
                )
                .unwrap()
            )
        );
        // When both rolled targets are flat (`None`), an incoming flat hold or clearing keep still preserves its
        // rescore in `roll_decided` rather than dropping the symbol.
        let flat_hold = Decided::flat()
            .keep(&book, symbol("AAA"), Holding::Long(Shares::default()))
            .rescored(&book, &symbol("AAA"), |_| Err(Unscored::Unoffered));
        assert_eq!(
            rolled(&Decided::flat(), &flat_hold),
            Want::Hold {
                holding: Holding::Long(Shares::default()),
                cause: Unscored::Unoffered,
            }
        );
        let clearing_keep = keeping(Ok(costless(-50_000)));
        assert_eq!(
            rolled(&Decided::flat(), &clearing_keep),
            Want::Keep(costless(-50_000))
        );
    }

    /// Rolling a scored held position halfway into flat under declared couplings blends the target to half the book
    /// instead of holding the whole position until the roll ends.
    #[test]
    fn test_a_roll_into_flat_blends_a_scored_held_position() {
        use crate::common::cost::model::PricedCost;
        use crate::common::energy::{Couplings, Energy};
        use crate::common::market::Price;
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::time::calendar::SessionPhase;

        let dollar = 1_000_000_000_000_i128;
        let book = Book::reported(
            Cash::from_units(20_000 * dollar),
            [(symbol("AAA"), Position::from_units(100_000_000))],
        );
        let field = HeldField::new(
            PerShare::ZERO,
            PricedCost::of(per_share(10_000), per_share(214)),
        )
        .unwrap();
        let from = Decided::flat()
            .keep(
                &book,
                symbol("AAA"),
                Holding::Long(Shares::whole(100).unwrap()),
            )
            .rescored(&book, &symbol("AAA"), |_| Ok(field));
        let rolled = roll_decided(
            &from,
            &Decided::flat(),
            &book,
            Progress::new(500_000).unwrap(),
            Clearing::Alone,
        );
        let limits = Limits::new(
            Cash::from_units(100_000 * dollar),
            Cash::from_units(50_000 * dollar),
            Cash::from_units(1_000 * dollar),
            Cash::from_units(1_000 * dollar),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let price = |_: &Symbol| Some(Price::from_ticks(10_000_000).unwrap());
        let problem = formulate(
            &limits,
            SessionPhase::Open {
                until_close: TimeDelta::hours(2),
            },
            book.value(price).unwrap(),
            &book,
            Ok(&NameLosses::default()),
            price,
            Objective::Joint(Energy::of(&rolled, Couplings::Declared, Impact::default())),
            &Venue::Unrestricted,
        )
        .unwrap();
        let solution = Solver::Quadratic.solve(&problem);
        assert_eq!(
            solution.target().holdings().get(&symbol("AAA")),
            Some(&Holding::Long(Shares::whole(50).unwrap())),
            "{solution:?}"
        );
    }

    /// Rolling an outgoing admitted entry into an incoming exit-clearing keep preserves the incoming keep (wanting
    /// flat) rather than adding exposure; rolling an outgoing exit-clearing keep into flat exits immediately instead
    /// of holding half the book.
    #[test]
    fn test_a_roll_respects_exit_clearing_keeps_on_both_sides() {
        use crate::common::cost::model::PricedCost;
        use crate::common::energy::{Couplings, Energy, Placement};

        let book = Book::reported(
            Cash::default(),
            [(symbol("AAA"), Position::from_units(50_000_000))],
        );
        let clearing = HeldField::new(
            per_share(-20_000),
            PricedCost::of(per_share(10_000), per_share(214)),
        )
        .unwrap();
        let enter_100 = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(100).unwrap(),
                priced_buy(),
            )
            .unwrap();
        let keep_clearing = Decided::flat().rescored(&book, &symbol("AAA"), |_| Ok(clearing));
        let half = Progress::new(500_000).unwrap();

        let incoming_clearing =
            roll_decided(&enter_100, &keep_clearing, &book, half, Clearing::Alone);
        assert_eq!(
            incoming_clearing.wants()[&symbol("AAA")],
            Want::Keep(clearing),
            "{incoming_clearing:?}"
        );
        assert_eq!(
            Energy::of(&incoming_clearing, Couplings::Declared, Impact::default())
                .placement(&symbol("AAA")),
            Placement::Flat
        );

        let outgoing_clearing = roll_decided(
            &keep_clearing,
            &Decided::flat(),
            &book,
            half,
            Clearing::Alone,
        );
        assert!(
            !outgoing_clearing.wants().contains_key(&symbol("AAA")),
            "{outgoing_clearing:?}"
        );
    }

    /// `rescore_of_entry` refuses to fabricate a held field when the entry priced the opposite side or when the
    /// rebuilt field lies out of range.
    #[test]
    fn test_rescore_of_entry_refuses_opposing_side() {
        use crate::common::cost::PerShareRefusal;
        use crate::common::cost::admission::expect;
        use crate::common::cost::fees::{FeeRegime, RegulatoryFees};
        use crate::common::cost::model::{CostBasis, CostEstimate, CostModel};
        use crate::common::decision::fixtures::touch;
        use crate::common::market::quote_bars::Spread;
        use crate::common::market::{Dollars, MAXIMUM_PRICE_TICKS};
        use crate::common::monoid::Monoid;

        let entry = priced_buy();
        assert_eq!(
            rescore_of_entry(&entry, Side::Sell),
            Err(Unscored::OpposingSide {
                priced: Side::Buy,
                held: Side::Sell,
            })
        );
        // Build an entry whose exit point + floor overflows `PerShare` so `HeldField::new` refuses it:
        // 23 fills at MAXIMUM_PRICE_TICKS and 1 fill at 0 give mean 9_583_333_333_333 and floor > 860B.
        let estimate = (0..24)
            .map(|index| match index == 0 {
                true => CostEstimate::of(PerShare::ZERO),
                false => CostEstimate::of(per_share(MAXIMUM_PRICE_TICKS)),
            })
            .fold(CostEstimate::empty(), CostEstimate::combine);
        let extreme_cost = CostModel::new(
            CostBasis::ByName(BTreeMap::from([(symbol("AAA"), estimate)])),
            FeeRegime::CommissionFree {
                regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO)
                    .unwrap(),
            },
        );
        let extreme_entry = expect(
            &extreme_cost,
            &symbol("AAA"),
            &touch(),
            Spread::from_ticks(20_000),
            per_share(MAXIMUM_PRICE_TICKS),
        )
        .unwrap();
        assert_eq!(
            rescore_of_entry(&extreme_entry, Side::Buy),
            Err(Unscored::OutOfRange(PerShareRefusal {
                millionths: 10_009_257_083_335,
            }))
        );
    }

    /// `HeldReads::quote_ages` returns exact ages for quoted reads and aged refusals, omitting unquoted reads and
    /// refusals taken before reading a quote.
    #[test]
    fn test_held_reads_quote_ages_returns_exact_keys_and_values() {
        use super::HeldReads;
        use crate::common::decision::fixtures::{read, read_at};
        use crate::common::fold::ReadRefusal;
        use crate::common::order::{DecisionQuote, QuoteAbsence};

        let names = [
            symbol("AAA"),
            symbol("BBB"),
            symbol("CCC"),
            symbol("DDD"),
            symbol("EEE"),
        ];
        let held = HeldReads::new(&names, |name| match name.as_str() {
            "AAA" => Ok(read("AAA", 15, 0.0)),
            "BBB" => Err(Unscored::Aged {
                age: TimeDelta::seconds(61),
                horizon: TimeDelta::seconds(60),
            }),
            "CCC" => Ok(read_at(
                "CCC",
                15,
                0.0,
                DecisionQuote::Unquoted {
                    cause: QuoteAbsence::NoneFolded,
                },
            )),
            "DDD" => Err(Unscored::Stale {
                lag: TimeDelta::seconds(5),
                bound: TimeDelta::seconds(1),
            }),
            "EEE" => Err(Unscored::Unread(ReadRefusal::NoQuoteYet {
                symbol: symbol("EEE"),
            })),
            other => panic!("unexpected symbol {other}"),
        });
        let ages = held.quote_ages();
        assert_eq!(
            ages.keys().collect::<Vec<_>>(),
            [&symbol("AAA"), &symbol("BBB")]
        );
        assert_eq!(ages[&symbol("AAA")], TimeDelta::seconds(15));
        assert_eq!(ages[&symbol("BBB")], TimeDelta::seconds(61));
    }

    /// A held name is scored along the side the book holds it: a short against a buy forecast carries the forecast
    /// negated, an entry keeps its own licence, an unscored held name is kept at what the book holds (or at an
    /// existing hold's size) with its cause, and an unheld name is left absent.
    #[test]
    fn test_rescoring_scores_only_what_the_book_holds() {
        let book = Book::reported(
            Cash::default(),
            [
                (symbol("AAA"), Position::from_units(5_000_000)),
                (symbol("BBB"), Position::from_units(-3_000_000)),
                (symbol("CCC"), Position::from_units(1_000_000)),
                (symbol("EEE"), Position::from_units(4_000_000)),
                (symbol("FFF"), Position::from_units(2_000_000)),
            ],
        );
        let mut entered = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(2).unwrap(),
                priced_buy(),
            )
            .unwrap()
            .keep(
                &book,
                symbol("EEE"),
                Holding::Long(Shares::whole(1).unwrap()),
            );
        let exercised = Want::Exercise {
            holding: Holding::Long(Shares::whole(2).unwrap()),
            paper: Paper::attested(),
        };
        entered.wants.insert(symbol("FFF"), exercised.clone());
        let rescored = entered
            .clone()
            .rescored(&book, &symbol("AAA"), |held| forecast("AAA", held))
            .rescored(&book, &symbol("BBB"), |held| forecast("BBB", held))
            .rescored(&book, &symbol("CCC"), |_| Err(Unscored::Unoffered))
            .rescored(&book, &symbol("DDD"), |held| forecast("DDD", held))
            .rescored(&book, &symbol("EEE"), |_| Err(Unscored::Unoffered))
            .rescored(&book, &symbol("FFF"), |_| {
                panic!("exercised wants must not be rescored")
            });
        assert_eq!(
            rescored.wants().keys().collect::<Vec<_>>(),
            [
                &symbol("AAA"),
                &symbol("BBB"),
                &symbol("CCC"),
                &symbol("EEE"),
                &symbol("FFF"),
            ]
        );
        assert_eq!(
            rescored.wants()[&symbol("AAA")],
            entered.wants()[&symbol("AAA")]
        );
        assert_eq!(rescored.wants()[&symbol("FFF")], exercised);
        let rescored_bbb = kept_field(&rescored.wants()[&symbol("BBB")]);
        assert_eq!(rescored_bbb.forecast(), per_share(-200_000));
        assert_eq!(rescored_bbb.reduction(), per_share(10_214));
        assert_eq!(
            rescored.wants()[&symbol("CCC")],
            Want::Hold {
                holding: Holding::Long(Shares::whole(1).unwrap()),
                cause: Unscored::Unoffered,
            }
        );
        assert_eq!(
            rescored.wants()[&symbol("EEE")],
            Want::Hold {
                holding: Holding::Long(Shares::whole(1).unwrap()),
                cause: Unscored::Unoffered,
            }
        );
        assert_eq!(
            rescored.target(&book),
            Target::new(BTreeMap::from([
                (symbol("AAA"), Holding::Long(Shares::whole(2).unwrap())),
                (
                    symbol("BBB"),
                    Holding::short(Shares::whole(3).unwrap()).unwrap(),
                ),
                (symbol("CCC"), Holding::Long(Shares::whole(1).unwrap())),
                (symbol("EEE"), Holding::Long(Shares::whole(1).unwrap())),
                (symbol("FFF"), Holding::Long(Shares::whole(2).unwrap())),
            ]))
        );
        let fallback = rescored.rescored(&book, &symbol("BBB"), |_| Err(Unscored::Unoffered));
        assert_eq!(
            fallback.wants()[&symbol("BBB")],
            Want::Hold {
                holding: Holding::short(Shares::whole(3).unwrap()).unwrap(),
                cause: Unscored::Unoffered,
            }
        );
    }

    /// A leg adding exposure no want licenses refuses the whole delta's added exposure, every such leg returned to the
    /// book, while its reductions still go; priced and paper legs together share no licence.
    #[test]
    fn test_an_unlicensed_delta_keeps_only_its_reductions() {
        use super::{DeltaLicence, Unlicensed, license};
        let book = Book::reported(
            Cash::default(),
            [
                (symbol("AAA"), Position::from_units(2_000_000)),
                (symbol("BBB"), Position::from_units(5_000_000)),
            ],
        );
        let decided = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(9).unwrap(),
                priced_buy(),
            )
            .unwrap();
        let ground = Target::new(BTreeMap::from([
            (symbol("AAA"), Shares::whole(9).unwrap()),
            (symbol("BBB"), Shares::whole(1).unwrap()),
            (symbol("CCC"), Shares::whole(4).unwrap()),
        ]));
        let licensed = license(&book, &ground, &decided, Impact::default());
        assert_eq!(
            licensed.licence(),
            &Err(Unlicensed::Unwanted {
                symbol: symbol("CCC")
            })
        );
        assert_eq!(
            licensed.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), Shares::whole(2).unwrap()),
                (symbol("BBB"), Shares::whole(1).unwrap()),
            ]))
        );
        let paper = Paper::attested();
        let exercised = Decided::exercised(&ground, paper);
        assert_eq!(
            license(&book, &ground, &exercised, Impact::default()).licence(),
            &Ok(DeltaLicence::Paper(paper))
        );
        let mut mixed = decided.clone();
        mixed.wants.insert(
            symbol("CCC"),
            Want::Exercise {
                holding: Holding::from(Shares::whole(4).unwrap()),
                paper,
            },
        );
        assert_eq!(
            license(&book, &ground, &mixed, Impact::default()).licence(),
            &Err(Unlicensed::Mixed)
        );
    }

    /// A refused delta holds its exposure-adding legs and solves again, so a keep the gross limit cut only to make room
    /// for them is kept whole: $90 of AAA entered, $40 of CCC exercised and $50 of BBB kept under a $100 gross limit
    /// share no licence, and the book stands at its 2 AAA and 5 BBB rather than selling BBB down to 2.78 shares.
    #[test]
    fn test_a_refused_delta_is_solved_again_with_its_additions_held() {
        use super::{DeltaLicence, Unlicensed, solve_licensed};
        use crate::common::energy::{Couplings, Energy};
        use crate::common::market::Price;
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::time::calendar::SessionPhase;

        let dollars = |count: i128| Cash::from_units(count * 1_000_000_000_000);
        let book = Book::reported(
            dollars(1_000),
            [
                (symbol("AAA"), Position::from_units(2_000_000)),
                (symbol("BBB"), Position::from_units(5_000_000)),
            ],
        );
        let mut decided = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(9).unwrap(),
                priced_buy(),
            )
            .unwrap();
        decided.wants.insert(
            symbol("BBB"),
            Want::Hold {
                holding: Holding::from(Shares::whole(5).unwrap()),
                cause: Unscored::Unforecast,
            },
        );
        decided.wants.insert(
            symbol("CCC"),
            Want::Exercise {
                holding: Holding::from(Shares::whole(4).unwrap()),
                paper: Paper::attested(),
            },
        );
        let ten = |_: &Symbol| Price::from_ticks(10_000_000).ok();
        let limits = Limits::new(
            dollars(100),
            dollars(1_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let problem = formulate(
            &limits,
            SessionPhase::Open {
                until_close: TimeDelta::hours(2),
            },
            book.value(ten).unwrap(),
            &book,
            Ok(&NameLosses::default()),
            ten,
            Objective::Joint(Energy::of(&decided, Couplings::Declared, Impact::default())),
            &Venue::Unrestricted,
        )
        .unwrap();
        let (_, licensed) = solve_licensed(Solver::Quadratic, &problem, &book, &decided);
        assert_eq!(
            licensed.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), Shares::whole(2).unwrap()),
                (symbol("BBB"), Shares::whole(5).unwrap()),
            ]))
        );
        assert_eq!(licensed.licence(), &Ok(DeltaLicence::Reducing));
        assert_eq!(licensed.refused, Some(Unlicensed::Mixed));
    }

    /// Under declared couplings a candidate inside its floor is passed to the solve and fails its transition, so the
    /// ground state stays at the flat book and the delta needs no licence; one that clears it is entered and admitted.
    #[test]
    fn test_an_inside_floor_candidate_stays_put_under_declared_couplings() {
        use super::{DeltaLicence, solve_licensed};
        use crate::common::decision::assessed;
        use crate::common::decision::fixtures::{cost, model, read};
        use crate::common::energy::{Couplings, Energy};
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::time::calendar::SessionPhase;

        let dollars = |count: i128| Cash::from_units(count * 1_000_000_000_000);
        let book = Book::reported(dollars(1_000), []);
        let ten = |_: &Symbol| Price::from_ticks(10_000_000).ok();
        let limits = Limits::new(
            dollars(1_000),
            dollars(1_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let solved = |imbalance: f64, impact: Impact| {
            let expected = assessed(
                &model(),
                &cost(),
                &read("AAA", 1, imbalance),
                &mut Vec::new(),
            )
            .priced
            .unwrap();
            let decided = Decided::flat()
                .enter(&book, symbol("AAA"), Shares::whole(9).unwrap(), expected)
                .unwrap();
            // The strategy wants the entry either way, so a flat target is the solve's, never a missing want.
            assert!(
                matches!(decided.wants()[&symbol("AAA")], Want::Enter { .. }),
                "{decided:?}"
            );
            assert_eq!(
                Energy::of(&decided, Couplings::Declared, Impact::default())
                    .placement(&symbol("AAA")),
                match imbalance == 1.0 {
                    true => crate::common::energy::Placement::RoomEnd,
                    false => crate::common::energy::Placement::Book,
                }
            );
            let problem = formulate(
                &limits,
                SessionPhase::Open {
                    until_close: TimeDelta::hours(2),
                },
                book.value(ten).unwrap(),
                &book,
                Ok(&NameLosses::default()),
                ten,
                Objective::Joint(Energy::of(&decided, Couplings::Declared, impact)),
                &Venue::Unrestricted,
            )
            .unwrap();
            solve_licensed(Solver::Quadratic, &problem, &book, &decided).1
        };
        let inside = solved(0.1, Impact::default());
        assert_eq!(inside.target(), &Target::default());
        assert_eq!(inside.licence(), &Ok(DeltaLicence::Reducing));
        let cleared = solved(1.0, Impact::default());
        assert_eq!(
            cleared.target(),
            &Target::new(BTreeMap::from([(symbol("AAA"), Shares::whole(9).unwrap())]))
        );
        assert!(
            matches!(cleared.licence(), Ok(DeltaLicence::Admitted(_))),
            "{cleared:?}"
        );
        // The problem's fitted impact reaches the licence: a dollar per root share outweighs the entry's net, so the
        // delta is refused and the held book is licensed instead.
        let impacted = solved(
            1.0,
            Impact::Fitted {
                form: crate::common::cost::impact::ImpactForm::SquareRoot,
                point: crate::common::cost::impact::ImpactCoefficient::from_millionths(1_000_000)
                    .unwrap(),
                error: crate::common::cost::impact::ImpactError::from_millionths(1).unwrap(),
            },
        );
        assert_eq!(impacted.target(), &Target::default());
        assert!(
            matches!(
                impacted.refused,
                Some(super::Unlicensed::Refused(
                    super::DeltaRefusal::InsideFloor { .. }
                ))
            ),
            "{impacted:?}"
        );
    }

    /// An admitted entry in AAA beside a candidate in BBB inside its own floor: declared, BBB fails its transition and
    /// the book buys AAA alone; priced over the day with the two moving opposite at -0.99, BBB lowers the energy as a
    /// hedge, the solve buys 8.790160 of its 9 shares beside AAA's 9, and the whole delta is admitted. Over a two-minute
    /// horizon the pair's variance is 120 of the day's 23,400 seconds', too little for the hedge to pay.
    #[test]
    fn test_priced_couplings_admit_a_hedge_the_declared_reading_refuses() {
        use super::{DeltaLicence, solve_licensed};
        use crate::common::covariance::{Covariance, VarianceError};
        use crate::common::decision::assessed;
        use crate::common::decision::fixtures::{cost, model, read};
        use crate::common::energy::{
            Couplings, Energy, HorizonScale, NetBand, RiskPrice, SharpeHundredths,
        };
        use crate::common::problem::{Objective, Venue, formulate};
        use crate::common::risk::{DollarLimit, Limits, NameLosses};
        use crate::common::solver::Solver;
        use crate::common::time::calendar::SessionPhase;

        let dollars = |count: i128| Cash::from_units(count * 1_000_000_000_000);
        let book = Book::reported(dollars(1_000), []);
        let ten = |_: &Symbol| Price::from_ticks(10_000_000).ok();
        let limits = Limits::new(
            dollars(1_000),
            dollars(1_000),
            dollars(1_000),
            dollars(1_000),
            TimeDelta::minutes(15),
        )
        .unwrap();
        let expected = |name: &str, imbalance: f64| {
            assessed(
                &model(),
                &cost(),
                &read(name, 1, imbalance),
                &mut Vec::new(),
            )
            .priced
            .unwrap()
        };
        assert!(expected("BBB", 0.1).admit().is_err());
        let decided = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(9).unwrap(),
                expected("AAA", 1.0),
            )
            .unwrap()
            .enter(
                &book,
                symbol("BBB"),
                Shares::whole(9).unwrap(),
                expected("BBB", 0.1),
            )
            .unwrap();
        let priced = Couplings::Priced {
            covariance: Covariance::new(
                vec![symbol("AAA"), symbol("BBB")],
                vec![400_000_000, -396_000_000, -396_000_000, 400_000_000],
            )
            .unwrap(),
            risk_price: RiskPrice::derived(SharpeHundredths::new(100), dollars(1_000)).unwrap(),
            horizon: HorizonScale::day(),
            net: NetBand::derived(
                DollarLimit::new(dollars(100)).unwrap(),
                VarianceError::from_squared_millionths(1),
            )
            .unwrap(),
        };
        let solved = |couplings: Couplings| {
            let problem = formulate(
                &limits,
                SessionPhase::Open {
                    until_close: TimeDelta::hours(2),
                },
                book.value(ten).unwrap(),
                &book,
                Ok(&NameLosses::default()),
                ten,
                Objective::Joint(Energy::of(&decided, couplings, Impact::default())),
                &Venue::Unrestricted,
            )
            .unwrap();
            solve_licensed(Solver::Quadratic, &problem, &book, &decided).1
        };
        let declared = solved(Couplings::Declared);
        assert_eq!(
            declared.target(),
            &Target::new(BTreeMap::from([(symbol("AAA"), Shares::whole(9).unwrap())]))
        );
        let hedged = solved(priced.clone());
        assert_eq!(
            hedged.target(),
            &Target::new(BTreeMap::from([
                (symbol("AAA"), Shares::whole(9).unwrap()),
                (symbol("BBB"), Shares::from_units(8_790_160)),
            ]))
        );
        assert!(
            matches!(hedged.licence(), Ok(DeltaLicence::Admitted(_))),
            "{hedged:?}"
        );
        let Couplings::Priced {
            covariance,
            risk_price,
            net,
            ..
        } = priced
        else {
            panic!("priced couplings");
        };
        let two_minutes = solved(Couplings::Priced {
            covariance,
            risk_price,
            horizon: HorizonScale::try_from(120).unwrap(),
            net,
        });
        assert_eq!(
            two_minutes.target(),
            &Target::new(BTreeMap::from([(symbol("AAA"), Shares::whole(9).unwrap())]))
        );
    }

    /// Alone, a roll from an admitted entry into a candidate inside its floor blends the entry toward flat, 49.950050 of
    /// its 99.900099 shares at half progress, and a roll the other way blends flat toward the entry, 49.950049 shares;
    /// either way the admitted candidate licenses it. Jointly, both are offered whole, so the roll holds all 99.900099.
    #[test]
    fn test_a_roll_offers_an_inside_floor_candidate_only_jointly() {
        use crate::common::decision::assessed;
        use crate::common::decision::fixtures::{cost, model, read};
        let decided = |imbalance: f64| {
            let expected = assessed(
                &model(),
                &cost(),
                &read("AAA", 1, imbalance),
                &mut Vec::new(),
            )
            .priced
            .unwrap();
            Decided::flat()
                .enter(
                    &Book::default(),
                    symbol("AAA"),
                    Shares::from_units(99_900_099),
                    expected,
                )
                .unwrap()
        };
        let rolled = |from: f64, to: f64, clearing: Clearing| {
            let rolled = roll_decided(
                &decided(from),
                &decided(to),
                &Book::default(),
                Progress::new(500_000).unwrap(),
                clearing,
            );
            match rolled.wants()[&symbol("AAA")].clone() {
                Want::Enter { holding, expected } => (holding, expected),
                other @ (Want::Hold { .. } | Want::Keep(_) | Want::Exercise { .. }) => {
                    panic!("{other:?}")
                }
            }
        };
        let Want::Enter {
            expected: admitted, ..
        } = decided(1.0).wants()[&symbol("AAA")].clone()
        else {
            panic!("an entry");
        };
        assert_eq!(
            rolled(1.0, 0.1, Clearing::Alone),
            (
                Holding::Long(Shares::from_units(49_950_050)),
                admitted.clone()
            )
        );
        assert_eq!(
            rolled(0.1, 1.0, Clearing::Alone),
            (
                Holding::Long(Shares::from_units(49_950_049)),
                admitted.clone()
            )
        );
        // Jointly, the inside-floor candidate is offered whole: the roll holds the size both wanted, licensed by the
        // incoming decision's candidate whichever side of its floor it lies.
        let Want::Enter {
            expected: inside, ..
        } = decided(0.1).wants()[&symbol("AAA")].clone()
        else {
            panic!("an entry");
        };
        assert!(inside.clone().admit().is_err());
        assert_eq!(
            rolled(1.0, 0.1, Clearing::Jointly),
            (Holding::Long(Shares::from_units(99_900_099)), inside)
        );
        assert_eq!(
            rolled(0.1, 1.0, Clearing::Jointly),
            (Holding::Long(Shares::from_units(99_900_099)), admitted)
        );
    }

    /// A wanted holding is capped to the book on its own side, short as long, and flat against the other side, against
    /// a flat book, or when nothing is wanted.
    #[test]
    fn test_a_holding_is_capped_to_the_book_on_its_side() {
        let long = |whole| Holding::from(Shares::whole(whole).unwrap());
        let short = |whole| Holding::short(Shares::whole(whole).unwrap()).unwrap();
        let flat = Holding::from(Shares::default());
        let position = |units: i128| Position::from_units(units);
        assert_eq!(capped_to(position(-3_000_000), short(5)), short(3));
        assert_eq!(capped_to(position(-7_000_000), short(5)), short(5));
        assert_eq!(capped_to(position(3_000_000), long(5)), long(3));
        assert_eq!(capped_to(position(3_000_000), flat), flat);
        assert_eq!(capped_to(position(-3_000_000), flat), flat);
        assert_eq!(capped_to(position(0), long(5)), flat);
        assert_eq!(capped_to(position(0), short(5)), flat);
        assert_eq!(capped_to(position(3_000_000), short(5)), flat);
        assert_eq!(capped_to(position(-3_000_000), long(5)), flat);
    }

    /// A keep never exceeds the book on its side and is flat against the other; an entry against the holding is
    /// refused naming it, as the ledger refuses one.
    #[test]
    fn test_a_keep_never_raises_exposure_and_an_entry_obeys_the_booking_rule() {
        let long = holding(&BTreeMap::from([(
            symbol("AAA"),
            Holding::from(Shares::whole(3).unwrap()),
        )]));
        let short = holding(&BTreeMap::from([(
            symbol("AAA"),
            Holding::short(Shares::whole(3).unwrap()).unwrap(),
        )]));
        let kept = |book: &Book, wanted| {
            Decided::flat().keep(book, symbol("AAA"), wanted).wants()[&symbol("AAA")]
                .holding_for(book.position(&symbol("AAA")))
        };
        let five = Holding::from(Shares::whole(5).unwrap());
        assert_eq!(kept(&long, five), Holding::from(Shares::whole(3).unwrap()));
        assert_eq!(kept(&short, five), Holding::from(Shares::default()));
        assert_eq!(
            kept(
                &Book::default(),
                Holding::short(Shares::whole(1).unwrap()).unwrap()
            ),
            Holding::from(Shares::default())
        );
        assert_eq!(
            Decided::flat().enter(
                &short,
                symbol("AAA"),
                Shares::whole(2).unwrap(),
                priced_buy()
            ),
            Err(EntryRefusal::Opposes(OpposesHolding {
                held: Position::from_units(-3_000_000)
            }))
        );
        let entered = Decided::flat()
            .enter(
                &long,
                symbol("AAA"),
                Shares::whole(2).unwrap(),
                priced_buy(),
            )
            .unwrap();
        assert_eq!(entered.tally().admitted_count(), 1);
        assert_eq!(
            entered.target(&long),
            Target::new(BTreeMap::from([(symbol("AAA"), Shares::whole(2).unwrap())]))
        );
    }

    /// A candidate priced for one name enters no other, whether entered or held, and the refusal names both.
    #[test]
    fn test_a_candidate_enters_only_the_name_it_priced() {
        let refused = Err(EntryRefusal::OtherSymbol {
            entered: symbol("BBB"),
            priced: symbol("AAA"),
        });
        let shares = Shares::whole(2).unwrap();
        assert_eq!(
            Decided::flat().enter(&Book::default(), symbol("BBB"), shares, priced_buy()),
            refused
        );
        assert_eq!(
            Decided::flat().top_up(&Book::default(), symbol("BBB"), shares, priced_buy()),
            refused
        );
        assert_eq!(
            EntryRefusal::OtherSymbol {
                entered: symbol("BBB"),
                priced: symbol("AAA"),
            }
            .to_string(),
            "a candidate priced for AAA cannot enter BBB"
        );
    }

    /// Halfway from an entry of 4 to flat holds 2 under the entry's licence, more than the book's 1; halfway from flat
    /// to a keep of the book's 1 keeps a half; with no licence a rolled holding past the book is capped to it; halfway from
    /// a paper 4 to an entry of 1 holds 2.5 under the paper licence, since the admission sized only 1.
    #[test]
    fn test_a_rolled_decision_keeps_the_licence_of_what_it_rolls_toward_or_from() {
        let book = holding(&BTreeMap::from([(
            symbol("AAA"),
            Holding::from(Shares::whole(1).unwrap()),
        )]));
        let entry = Decided::flat()
            .enter(
                &book,
                symbol("AAA"),
                Shares::whole(4).unwrap(),
                priced_buy(),
            )
            .unwrap();
        let half = Progress(500_000);
        let rolled = roll_decided(&entry, &Decided::flat(), &book, half, Clearing::Alone);
        assert!(matches!(
            rolled.wants()[&symbol("AAA")],
            Want::Enter { holding, .. } if holding == Holding::from(Shares::whole(2).unwrap())
        ));
        let keep = Decided::flat().keep(
            &book,
            symbol("AAA"),
            Holding::from(Shares::whole(1).unwrap()),
        );
        assert_eq!(
            roll_decided(&Decided::flat(), &keep, &book, half, Clearing::Alone).wants()
                [&symbol("AAA")],
            Want::Hold {
                holding: Holding::from(Shares::from_units(500_000)),
                cause: Unscored::Unforecast,
            }
        );
        let paper = Decided::exercised(
            &Target::new(BTreeMap::from([(symbol("AAA"), Shares::whole(4).unwrap())])),
            Paper::attested(),
        );
        assert!(matches!(
            roll_decided(&Decided::flat(), &paper, &book, half, Clearing::Alone).wants()
                [&symbol("AAA")],
            Want::Exercise { .. }
        ));
        let small_entry = Decided::flat()
            .enter(
                &Book::default(),
                symbol("AAA"),
                Shares::whole(1).unwrap(),
                priced_buy(),
            )
            .unwrap();
        assert!(matches!(
            roll_decided(&paper, &small_entry, &Book::default(), half, Clearing::Alone).wants()[&symbol("AAA")],
            Want::Exercise { holding, .. } if holding == Holding::from(Shares::from_units(2_500_000))
        ));
    }

    proptest! {
        /// Every progress from none to whole is journaled as its parts and reads back as itself.
        #[test]
        fn property_progress_round_trips_through_its_journaled_parts(parts in 0..=1_000_000u32) {
            let progress = Progress::new(parts).unwrap();
            let written = serde_json::to_string(&progress).unwrap();
            prop_assert_eq!(&written, &parts.to_string());
            prop_assert_eq!(serde_json::from_str::<Progress>(&written).unwrap(), progress);
        }
    }

    /// A quarter of the way from 4 SPY to 0 SPY and 8 AAPL holds 3 SPY and 2 AAPL.
    #[test]
    fn test_a_roll_moves_each_holding_its_share_of_the_way() {
        let from = Target::new(BTreeMap::from([(symbol("SPY"), Shares::whole(4).unwrap())]));
        let to = Target::new(BTreeMap::from([(
            symbol("AAPL"),
            Shares::whole(8).unwrap(),
        )]));
        assert_eq!(
            roll(&from, &to, Progress(250_000)),
            Target::new(BTreeMap::from([
                (symbol("SPY"), Shares::whole(3).unwrap()),
                (symbol("AAPL"), Shares::whole(2).unwrap()),
            ]))
        );
    }

    /// A long reads back as the bare count journals wrote before targets were signed, a short as its negation, and a
    /// fractional short is refused naming its count.
    #[test]
    fn test_a_holding_is_journaled_as_signed_millionths() {
        let long = Holding::from(Shares::from_units(1_500_000));
        let short = Holding::short(Shares::whole(2).unwrap()).unwrap();
        assert_eq!(serde_json::to_string(&long).unwrap(), "1500000");
        assert_eq!(serde_json::to_string(&short).unwrap(), "-2000000");
        assert_eq!(serde_json::from_str::<Holding>("1500000").unwrap(), long);
        assert_eq!(serde_json::from_str::<Holding>("-2000000").unwrap(), short);
        assert_eq!(short.position(), Position::from_units(-2_000_000));
        assert_eq!(short.shares(), Shares::from_units(2_000_000));
        assert_eq!(
            Holding::short(Shares::from_units(1_500_000)),
            Err(HoldingRefusal::FractionalShort {
                position: Position::from_units(-1_500_000)
            })
        );
        assert!(serde_json::from_str::<Holding>("-1500000").is_err());
        assert_eq!(
            Holding::try_from(Position::from_units(-(1_i128 << 64))),
            Err(HoldingRefusal::BeyondRange {
                position: Position::from_units(-(1_i128 << 64))
            })
        );
        // `Holding::of_position` saturates beyond-range positions cleanly without constructing an unserializable short.
        let just_past_short =
            Holding::of_position(Position::from_units(-(i128::from(i64::MAX) + 1_000_000)));
        assert_eq!(
            serde_json::from_value::<Holding>(serde_json::to_value(just_past_short).unwrap())
                .unwrap(),
            just_past_short
        );
        assert_eq!(
            just_past_short.position().units(),
            -9_223_372_036_854_000_000
        );
        let far_past_short = Holding::of_position(Position::from_units(-(1_i128 << 65)));
        assert_eq!(far_past_short, just_past_short);
        let far_past_long = Holding::of_position(Position::from_units(1_i128 << 65));
        assert_eq!(
            serde_json::from_value::<Holding>(serde_json::to_value(far_past_long).unwrap())
                .unwrap(),
            far_past_long
        );
        assert_eq!(far_past_long, Holding::Long(Shares::from_units(u64::MAX)));
    }

    /// A short target sells the book through zero in two orders: 3 held and 2 short wanted sells the 3, then 2 short.
    #[test]
    fn test_a_short_target_sells_through_zero() {
        let book = holding(&BTreeMap::from([(
            symbol("SPY"),
            Holding::from(Shares::whole(3).unwrap()),
        )]));
        let target = Target::new(BTreeMap::from([(
            symbol("SPY"),
            Holding::short(Shares::whole(2).unwrap()).unwrap(),
        )]));
        let sides: Vec<_> = orders(&book, &target)
            .iter()
            .map(|order| (order.side(), order.shares(), order.leg(), order.borrows()))
            .collect();
        assert_eq!(
            sides,
            [
                (Side::Sell, Shares::whole(3).unwrap(), Leg::Reducing, false),
                (Side::Sell, Shares::whole(2).unwrap(), Leg::Increasing, true),
            ]
        );
        let back = orders(
            &holding(target.holdings()),
            &Target::new(BTreeMap::from([(symbol("SPY"), Shares::whole(1).unwrap())])),
        );
        let sides: Vec<_> = back
            .iter()
            .map(|order| (order.side(), order.shares(), order.leg(), order.borrows()))
            .collect();
        assert_eq!(
            sides,
            [
                (Side::Buy, Shares::whole(2).unwrap(), Leg::Reducing, false),
                (Side::Buy, Shares::whole(1).unwrap(), Leg::Increasing, false),
            ]
        );
    }

    /// Halfway from 1 short to 4 short is 2.5 short, truncated toward zero to 2; capping a 3-share short at 2.5 keeps 2.
    #[test]
    fn test_a_short_rolls_and_caps_to_whole_shares() {
        let short = |count| Holding::short(Shares::whole(count).unwrap()).unwrap();
        let from = Target::new(BTreeMap::from([(symbol("SPY"), short(1))]));
        let to = Target::new(BTreeMap::from([(symbol("SPY"), short(4))]));
        assert_eq!(
            roll(&from, &to, Progress(500_000)),
            Target::new(BTreeMap::from([(symbol("SPY"), short(2))]))
        );
        assert_eq!(short(3).capped(2_500_000), short(2));
        let flat = Holding::from(Shares::from_units(0));
        assert_eq!(short(1).capped(500_000), flat);
        assert_eq!(Holding::truncated(Position::from_units(-500_000)), flat);
        assert_eq!(
            Holding::from(Shares::whole(3).unwrap()).capped(2_500_000),
            Holding::from(Shares::from_units(2_500_000))
        );
    }

    proptest! {
        /// Every rolled want that holds more than the book on its side carries a licence: a keep never raises exposure.
        #[test]
        fn property_a_rolled_keep_never_exceeds_the_book(
            held in arbitrary_holdings(),
            from in arbitrary_holdings(),
            to in arbitrary_holdings(),
            parts in 0..=1_000_000u32,
        ) {
            let book = holding(&held);
            let decided = |wants: BTreeMap<Symbol, Holding>| {
                wants.into_iter().fold(Decided::flat(), |decided, (symbol, wanted)| decided.keep(&book, symbol, wanted))
            };
            let paper = Decided::exercised(&Target::new(to), Paper::attested());
            let rolled = roll_decided(&decided(from), &paper, &book, Progress(parts), Clearing::Alone);
            for (symbol, want) in rolled.wants() {
                match want {
                    Want::Hold { holding: kept, .. } => {
                        prop_assert_eq!(capped_to(book.position(symbol), *kept), *kept);
                    }
                    Want::Keep(_) | Want::Enter { .. } | Want::Exercise { .. } => {}
                }
            }
        }

        /// A roll starts at its outgoing target, ends at its incoming one, keeps every holding between the two, and
        /// rolling a target into itself changes nothing.
        #[test]
        fn property_a_roll_runs_between_its_targets(
            from in arbitrary_holdings(),
            to in arbitrary_holdings(),
            parts in 0..=1_000_000u32,
        ) {
            let (from, to) = (Target::new(from), Target::new(to));
            prop_assert_eq!(roll(&from, &to, Progress::NONE), from.clone());
            prop_assert_eq!(roll(&from, &to, Progress::WHOLE), to.clone());
            prop_assert_eq!(roll(&to, &to, Progress(parts)), to.clone());
            let rolled = roll(&from, &to, Progress(parts));
            for symbol in from.holdings().keys().chain(to.holdings().keys()) {
                let (start, end, now) = (from.wanted(symbol), to.wanted(symbol), rolled.wanted(symbol));
                prop_assert!(start.min(end) <= now && now <= start.max(end));
            }
        }

        /// Filling every order at any price leaves the book holding exactly the target, short or long.
        #[test]
        fn property_filled_orders_reach_the_target(
            held in arbitrary_holdings(),
            wanted in arbitrary_holdings(),
            ticks in 1..1_000_000_000i64,
        ) {
            let book = holding(&held);
            let target = Target::new(wanted);
            let after = book.clone().combine(concatenate(
                orders(&book, &target).iter().map(|order| Book::of(&filled(order, ticks))),
            ));
            let wanted = positions(&target);
            prop_assert_eq!(after.positions().keys().collect::<Vec<_>>(), wanted.keys().collect::<Vec<_>>());
            prop_assert_eq!(after.positions(), &wanted);
        }

        /// Filled one at a time, no order takes a holding across zero, each reduces or increases its size as its leg
        /// says, and an order borrows exactly when it leaves the holding further short.
        #[test]
        fn property_no_order_crosses_zero(held in arbitrary_holdings(), wanted in arbitrary_holdings()) {
            let book = holding(&held);
            let mut positions: BTreeMap<Symbol, i128> =
                book.positions().iter().map(|(symbol, position)| (symbol.clone(), position.units())).collect();
            for order in orders(&book, &Target::new(wanted)) {
                let before = positions.get(order.symbol()).copied().unwrap_or(0);
                let units = i128::from(order.shares().units());
                let after = match order.side() {
                    Side::Buy => before + units,
                    Side::Sell => before - units,
                };
                prop_assert!(before.signum() * after.signum() >= 0, "{before} to {after}");
                let reducing = after.unsigned_abs() < before.unsigned_abs();
                prop_assert_eq!(order.leg() == Leg::Reducing, reducing);
                prop_assert_eq!(order.borrows(), after < 0 && after < before);
                positions.insert(order.symbol().clone(), after);
            }
        }

        /// A long-only target orders exactly as it did when targets were long-only: each gap from the book, in shares.
        #[test]
        fn property_a_long_target_orders_its_unsigned_gap(
            held in arbitrary_long_holdings(),
            wanted in arbitrary_long_holdings(),
        ) {
            let held: BTreeMap<Symbol, Holding> =
                held.into_iter().map(|(symbol, shares)| (symbol, Holding::from(shares))).collect();
            let book = holding(&held);
            let target = Target::new(wanted.clone());
            let expected: BTreeMap<Symbol, (Side, Shares)> = held
                .keys()
                .chain(wanted.keys())
                .filter_map(|symbol| {
                    let before = held.get(symbol).map_or(0, |holding| holding.shares().units());
                    let after = wanted.get(symbol).map_or(0, |shares| shares.units());
                    let (side, gap) = match after.cmp(&before) {
                        std::cmp::Ordering::Equal => return None,
                        std::cmp::Ordering::Greater => (Side::Buy, after - before),
                        std::cmp::Ordering::Less => (Side::Sell, before - after),
                    };
                    Some((symbol.clone(), (side, Shares::from_units(gap))))
                })
                .collect();
            let ordered: BTreeMap<Symbol, (Side, Shares)> = orders(&book, &target)
                .iter()
                .map(|order| (order.symbol().clone(), (order.side(), order.shares())))
                .collect();
            prop_assert_eq!(ordered.keys().collect::<Vec<_>>(), expected.keys().collect::<Vec<_>>());
            prop_assert_eq!(ordered, expected);
        }

        /// A holding reads back from its journaled form, and its signed count converts back to it.
        #[test]
        fn property_a_holding_round_trips(held in arbitrary_holdings()) {
            for holding in held.values() {
                let written = serde_json::to_string(holding).unwrap();
                prop_assert_eq!(&serde_json::from_str::<Holding>(&written).unwrap(), holding);
                prop_assert_eq!(&Holding::try_from(holding.position()).unwrap(), holding);
            }
            let target = Target::new(held);
            let written = serde_json::to_string(&target).unwrap();
            prop_assert_eq!(serde_json::from_str::<Target>(&written).unwrap(), target);
        }

        /// A target equal to the book's holdings orders nothing: reconciling is the identity there.
        #[test]
        fn property_a_book_at_its_target_orders_nothing(held in arbitrary_holdings()) {
            prop_assert!(orders(&holding(&held), &Target::new(held)).is_empty());
        }
    }
}
