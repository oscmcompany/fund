//! The cost model refit from journaled fills: each exit fill of a run no stored version names, in any session since the
//! last an earlier refit ran in, costed against its order's decision quote at the spread its entry was admitted at,
//! folded into the prior's sums, and stored naming the prior and the runs it folded.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use std::num::NonZeroU32;

use super::impact::Impact;
use super::model::{CostKey, CostModel, CostPin, Folding, KeyedEstimate, Origin};
use super::{PerShare, PerShareRefusal};
use crate::common::book::Side;
use crate::common::journal::SinceSchema;
use crate::common::journal::{self, Observation, ReadLine, RunId, Unread};
use crate::common::learning::registry::ModelName;
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::{Price, Symbol};
use crate::common::monoid::{Monoid, Tally};
use crate::common::order::{
    ClientOrderId, EntrySpread, OrderFilled, OrderSubmitted, UncostedCause,
};
use crate::common::strategy::Leg;
use crate::common::time::SessionDate;

/// One exit fill's execution cost per share against its decision's mid, keyed by its name and by the trailing spread
/// the admission that entered its position priced the exit at, the spread admission reads the model at.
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
    /// No `order_submitted` in the sessions read names the fill's order.
    NoOrder,
    /// Its order was journaled before orders were priced, so whether it reduced a position is unknown.
    NoLegRecorded,
    /// An increasing leg's fill: admission costs an entry at its decision's touch, and reads the model for the exit
    /// alone, so only a reducing leg's fill is folded.
    Increasing,
    /// Its order was journaled before the decision's quote was.
    NoQuoteRecorded,
    /// The order's decision held no two-sided quote, so it has no mid to be costed against.
    NoDecisionQuote,
    /// No increasing order of its name before it in its session carried a spread its exit is keyed by, so it has no
    /// spread the model is read at.
    NoAdmittedSpread,
    /// Its name's latest entry was on the paper account's licence and its decision measured no trailing spread.
    UnmeasuredSpread,
    /// The cost lies past what an amount per share holds.
    OutOfRange,
    /// Journaled as `fill_uncosted`: its order is none a run acknowledged, as the backstop's close of every position
    /// is, so it has no decision to be costed against.
    Unacknowledged,
    /// A line of an unfolded run did not type as this build's observation, so whether it was a fill, or the order one
    /// was costed against, is unknown.
    Unreadable,
    /// A line that did not read at all, so it names no run and is counted by every refit that reads its session.
    Torn,
}

/// The journaled fills of every run no refit has folded, each costed or counted by why it was not, with those runs by
/// the session whose journal held them; built only by `costed`, so every fill is of a run it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Costed {
    runs: BTreeMap<SessionDate, BTreeSet<RunId>>,
    fills: Vec<CostedFill>,
    uncosted: Tally<Uncosted>,
}

impl Costed {
    pub fn runs(&self) -> &BTreeMap<SessionDate, BTreeSet<RunId>> {
        &self.runs
    }

    pub fn fills(&self) -> &[CostedFill] {
        &self.fills
    }

    pub fn uncosted(&self) -> &Tally<Uncosted> {
        &self.uncosted
    }

    /// What the version a refit in `session` writes from these fills into `prior` stores: every run folded, under the
    /// session it ran in.
    pub fn folding(&self, prior: CostPin, session: SessionDate) -> Folding {
        Folding {
            prior,
            session,
            runs: self.runs.clone(),
        }
    }
}

/// Every run that a stored version of `versions` names as folded, refused at the first version that does not read.
pub fn folded(versions: &[(CostKey, Vec<u8>)]) -> Result<BTreeSet<RunId>, RefitRefusal> {
    let mut runs = BTreeSet::new();
    for (key, bytes) in versions {
        match origin(key, bytes)? {
            Origin::Uploaded => {}
            Origin::Refitted(folding) => runs.extend(folding.folded()),
            Origin::Unlinked(folding) => runs.extend(folding.runs),
        }
    }
    Ok(runs)
}

/// Where stored version `key`, held in `bytes`, came from, refused when it does not read.
pub fn origin(key: &CostKey, bytes: &[u8]) -> Result<Origin, RefitRefusal> {
    CostModel::origin(bytes).map_err(|refusal| RefitRefusal::VersionUnreadable {
        version: key.version(),
        cause: refusal.to_string(),
    })
}

/// Where a refit's reading of the journals begins, and why, as its record names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "since", rename_all = "snake_case")]
pub enum Reach {
    /// At the session the newest version an earlier session's refit wrote was written in.
    Refitted { session: SessionDate },
    /// No earlier session's refit wrote a version, so at the first session a run followed an upload the walk passed.
    Followed {
        upload: CostPin,
        session: SessionDate,
    },
    /// No earlier session's refit wrote a version and no journal read names an upload the walk passed, so at the
    /// refit's own session.
    Unfollowed { session: SessionDate },
}

impl Reach {
    /// The first session whose journal the refit reads.
    pub fn since(&self) -> SessionDate {
        match self {
            Self::Refitted { session }
            | Self::Followed { session, .. }
            | Self::Unfollowed { session } => *session,
        }
    }
}

/// Costs every reducing leg's fill in `sessions`, each session's journal lines, of a run not in `folded` against its
/// order's decision quote, keyed by the spread the admission behind the latest increasing order of its name before it
/// in its session priced the exit at, in the order the fills were journaled, naming each run that journaled a fill under its session
/// so the version the refit writes names it. An order is read from any run's lines, since a later run journals a late
/// fill of an order a folded run sent.
pub fn costed(sessions: &[(SessionDate, Vec<ReadLine>)], folded: &BTreeSet<RunId>) -> Costed {
    let mut orders: BTreeMap<ClientOrderId, Submitted> = BTreeMap::new();
    let mut entered: BTreeMap<Symbol, Result<Spread, Uncosted>> = BTreeMap::new();
    let mut runs: BTreeMap<SessionDate, BTreeSet<RunId>> = BTreeMap::new();
    let mut fills = Vec::new();
    let mut uncosted = Tally::empty();
    let mut entering_session = None;
    for &(session, ref lines) in sessions {
        if lines.is_empty() {
            continue;
        }
        // The book is flat at every close, so no admission of an earlier session entered a position held in this one.
        if entering_session.replace(session) != Some(session) {
            entered.clear();
        }
        let unread_lines = journal::observations(lines, |line, observation| {
            let unfolded = !folded.contains(&line.run_id());
            match observation {
                Observation::OrderSubmitted(submitted) => {
                    let exit = match submitted.leg() {
                        Some(Leg::Increasing) => {
                            let keyed = match submitted.entry_spread() {
                                SinceSchema::Recorded(EntrySpread::Admitted(entry)) => {
                                    Ok(entry.spread())
                                }
                                SinceSchema::Recorded(EntrySpread::Exercised(spread)) => {
                                    Ok(*spread)
                                }
                                SinceSchema::Recorded(EntrySpread::Unmeasured) => {
                                    Err(Uncosted::UnmeasuredSpread)
                                }
                                SinceSchema::Recorded(
                                    EntrySpread::Unpriced | EntrySpread::Reducing,
                                )
                                | SinceSchema::Predated => Err(Uncosted::NoAdmittedSpread),
                            };
                            entered.insert(submitted.symbol().clone(), keyed);
                            Err(Uncosted::Increasing)
                        }
                        Some(Leg::Reducing) => entered
                            .get(submitted.symbol())
                            .copied()
                            .unwrap_or(Err(Uncosted::NoAdmittedSpread)),
                        None => Err(Uncosted::NoLegRecorded),
                    };
                    orders.insert(submitted.client_order_id(), Submitted { submitted, exit });
                }
                Observation::OrderFilled(_) | Observation::FillUncosted(_) if !unfolded => {}
                Observation::OrderFilled(filled) => {
                    runs.entry(session).or_default().insert(line.run_id());
                    match cost(&orders, &filled) {
                        Ok(costed) => fills.push(costed),
                        Err(cause) => uncosted.add(cause),
                    }
                }
                Observation::FillUncosted(fill) => {
                    runs.entry(session).or_default().insert(line.run_id());
                    uncosted.add(match fill.cause() {
                        UncostedCause::Unacknowledged => Uncosted::Unacknowledged,
                    });
                }
                Observation::ConfigurationResolved(_)
                | Observation::PartitionWritten(_)
                | Observation::PartitionFailed(_)
                | Observation::ConditionsWritten(_)
                | Observation::TicksCopied(_)
                | Observation::TicksFound(_)
                | Observation::TicksDeleted(_)
                | Observation::HealFinished(_)
                | Observation::ArchiveSurveyed(_)
                | Observation::ViewsChecked(_)
                | Observation::DatasetRead(_)
                | Observation::ExperimentRan(_)
                | Observation::QuestionDeclared(_)
                | Observation::VerdictReached(_)
                | Observation::OrderAcknowledged(_)
                | Observation::OrderClosed(_)
                | Observation::OrderFillsUnmatched(_)
                | Observation::OrderRefused(_)
                | Observation::OrderUnresolved(_)
                | Observation::OrderGuarded(_)
                | Observation::TradabilityRead(_)
                | Observation::TradabilityUnread(_)
                | Observation::BookReconciled(_)
                | Observation::TargetDecided(_)
                | Observation::DecisionSkipped(_)
                | Observation::SessionOpened(_)
                | Observation::NamesWatched(_)
                | Observation::StreamSubscribed(_)
                | Observation::StreamResubscribed(_)
                | Observation::ArrivalBoundsDerived(_)
                | Observation::ArrivalLagRead(_)
                | Observation::BarBuilt(_)
                | Observation::MinuteAbandoned(_)
                | Observation::PlaybookRead(_)
                | Observation::PlaybookUploaded(_)
                | Observation::ModelUploaded(_)
                | Observation::CostModelUploaded(_)
                | Observation::CostModelRefitted(_)
                | Observation::CostModelRefitRefused(_)
                | Observation::CostModelFollowed(_)
                | Observation::SessionHalted(_)
                | Observation::BookFlattened(_)
                | Observation::ViabilityRead(_)
                | Observation::ReadsTallied(_)
                | Observation::HorizonsHeld(_)
                | Observation::ViabilityTallied(_)
                | Observation::MarkoutRead(_)
                | Observation::DriftRead(_)
                | Observation::DriftFollowed(_)
                | Observation::EquityObserved(_)
                | Observation::CapitalFlowsRead(_)
                | Observation::LedgerFolded(_)
                | Observation::LedgerRefused(_)
                | Observation::IndexSharpeRead(_)
                | Observation::CouplingsFitted(_)
                | Observation::TradedSessionsCompared(_)
                | Observation::TradedSessionsUnlisted(_)
                | Observation::LossAttributed(_)
                | Observation::LiveRecordRead(_)
                | Observation::SessionClosed(_) => {}
            }
        });
        for unread in unread_lines {
            match unread {
                Unread::Torn { .. } => uncosted.add(Uncosted::Torn),
                Unread::Untyped { line } => {
                    if !folded.contains(&line.run_id()) {
                        uncosted.add(Uncosted::Unreadable);
                    }
                }
            }
        }
    }
    Costed {
        runs,
        fills,
        uncosted,
    }
}

/// A journaled order, with the spread its exit is keyed by when it reduced a position, or why it has none.
struct Submitted {
    submitted: OrderSubmitted,
    exit: Result<Spread, Uncosted>,
}

fn cost(
    orders: &BTreeMap<ClientOrderId, Submitted>,
    filled: &OrderFilled,
) -> Result<CostedFill, Uncosted> {
    let Submitted { submitted, exit } = orders
        .get(&filled.client_order_id())
        .ok_or(Uncosted::NoOrder)?;
    match submitted.leg().ok_or(Uncosted::NoLegRecorded)? {
        Leg::Reducing => {}
        Leg::Increasing => return Err(Uncosted::Increasing),
    }
    let decision = submitted
        .quote()
        .ok_or(Uncosted::NoQuoteRecorded)?
        .standing()
        .ok_or(Uncosted::NoDecisionQuote)?;
    let spread = (*exit)?;
    let cost =
        realized(submitted.side(), &decision, filled.price()).map_err(|_| Uncosted::OutOfRange)?;
    Ok(CostedFill::new(submitted.symbol().clone(), spread, cost))
}

/// Why a refit wrote no version, with the version or session that stopped it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(tag = "refusal", rename_all = "snake_case")]
pub enum RefitRefusal {
    #[error("the journal of {session} did not read: {cause}")]
    JournalUnread { session: SessionDate, cause: String },
    #[error("the shipped journals were not listed: {cause}")]
    JournalsUnlisted { cause: String },
    #[error("the stored versions were not listed: {cause}")]
    VersionsUnlisted { cause: String },
    #[error("version {version} was not read: {cause}")]
    VersionUnread { version: NonZeroU32, cause: String },
    #[error("version {version} was listed and is absent")]
    VersionAbsent { version: NonZeroU32 },
    /// A version that does not decode names runs no refit can know, so every refit under its name stops on it rather
    /// than skip it and risk folding a run twice.
    #[error("version {version} did not read: {cause}")]
    VersionUnreadable { version: NonZeroU32, cause: String },
    #[error("version {version}, the newest, did not open: {cause}")]
    NewestUnopened { version: NonZeroU32, cause: String },
    #[error("no version can follow {version}")]
    VersionsSpent { version: NonZeroU32 },
    /// The record was not journaled, so the version was not written: a stored refit no record vouches for is off
    /// every lineage.
    #[error("version {version} was not journaled: {cause}")]
    NotJournaled { version: NonZeroU32, cause: String },
    #[error("version {version} was not written: {cause}")]
    NotWritten { version: NonZeroU32, cause: String },
    /// No fill of the runs read was costed, each counted by why, so there was nothing to fold.
    #[error("no fill was costed: {uncosted:?}")]
    NothingCosted { uncosted: Tally<Uncosted> },
}

impl RefitRefusal {
    /// Whether the run that journals the refusal fails: every refusal does but a refit that costed no fill, which a
    /// session that reduced nothing, or reduced only what cannot be costed, reaches with nothing gone wrong.
    pub fn fails_run(&self) -> bool {
        match self {
            Self::NothingCosted { .. } => false,
            Self::JournalUnread { .. }
            | Self::JournalsUnlisted { .. }
            | Self::VersionsUnlisted { .. }
            | Self::VersionUnread { .. }
            | Self::VersionAbsent { .. }
            | Self::VersionUnreadable { .. }
            | Self::NewestUnopened { .. }
            | Self::VersionsSpent { .. }
            | Self::NotJournaled { .. }
            | Self::NotWritten { .. } => true,
        }
    }
}

/// A refit of the cost model named `name` that wrote no version, and why; the run that journals it fails when
/// `RefitRefusal::fails_run` says so.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostModelRefitRefused {
    name: ModelName,
    refusal: RefitRefusal,
}

impl CostModelRefitRefused {
    pub fn new(name: ModelName, refusal: RefitRefusal) -> Self {
        Self { name, refusal }
    }

    pub fn refusal(&self) -> &RefitRefusal {
        &self.refusal
    }
}

/// A cost model refit as a run stops: the stored version it folded into and the new version it wrote, the runs whose
/// fills it folded by the session they ran in, the fills folded and those that could not be, and every estimate of the
/// refit with its error, the floor it would set once pinned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostModelRefitted {
    prior: CostPin,
    refit: CostPin,
    /// Absent from a record journaled before records named their reach.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reach: Option<Reach>,
    /// The trading days in reach whose journal was neither on the host nor shipped, so held no runs to fold; absent
    /// from a record journaled before records named them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    absent: Option<BTreeSet<SessionDate>>,
    runs: BTreeMap<SessionDate, BTreeSet<RunId>>,
    costed: u64,
    uncosted: Tally<Uncosted>,
    estimates: Vec<KeyedEstimate>,
    /// The impact the refit model charges, `Predated` on a record journaled before impact was, which reads unfitted.
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    impact: SinceSchema<Impact>,
}

impl CostModelRefitted {
    /// The record of `model` stored as `refit`, folded from `prior` with `costed` read from the journals `reach` began
    /// at, skipping the trading days in `absent` that had none.
    pub fn new(
        prior: CostPin,
        refit: CostPin,
        reach: Reach,
        absent: BTreeSet<SessionDate>,
        model: &CostModel,
        costed: &Costed,
    ) -> Self {
        Self {
            prior,
            refit,
            reach: Some(reach),
            absent: Some(absent),
            runs: costed.runs.clone(),
            costed: costed.fills.len() as u64,
            uncosted: costed.uncosted.clone(),
            estimates: model.estimates(),
            impact: SinceSchema::Recorded(model.impact()),
        }
    }

    pub fn prior(&self) -> &CostPin {
        &self.prior
    }

    pub fn refit(&self) -> &CostPin {
        &self.refit
    }

    /// Where the refit's reading began, none for a record journaled before records named it.
    pub fn reach(&self) -> Option<&Reach> {
        self.reach.as_ref()
    }

    /// The trading days the refit skipped with no journal, none for a record journaled before records named them.
    pub fn absent(&self) -> Option<&BTreeSet<SessionDate>> {
        self.absent.as_ref()
    }

    pub fn estimates(&self) -> &[KeyedEstimate] {
        &self.estimates
    }

    /// The impact the refit model charges, unfitted for a record journaled before impact was.
    pub fn impact(&self) -> Impact {
        match self.impact {
            SinceSchema::Recorded(impact) => impact,
            SinceSchema::Predated => Impact::default(),
        }
    }
}

/// The version a refit writes next: its key and bytes, and the record journaled at `at`, the instant whose session the
/// bytes name, before they are written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NextVersion {
    pub key: CostKey,
    pub bytes: Vec<u8>,
    pub at: DateTime<Utc>,
    pub refitted: CostModelRefitted,
}

/// What a refit that no refusal stopped comes to: the version it writes, or none since no fill was costed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refitting {
    Next(Box<NextVersion>),
    NothingCosted { uncosted: Tally<Uncosted> },
}

/// Refits `model`, stored as `prior`, with the `costed` fills into version `key`, naming `prior`, the runs folded by
/// their sessions and the session of `at`, the instant its record is journaled at and so the session whose journal
/// files it, and journaling where `reach` began and the trading days `absent` skipped; the writer both cost rules share.
pub fn refit_into(
    prior: CostPin,
    model: &CostModel,
    key: CostKey,
    costed: &Costed,
    reach: Reach,
    absent: BTreeSet<SessionDate>,
    at: DateTime<Utc>,
) -> NextVersion {
    let refit = model.refit(&costed.fills);
    let bytes = refit.encode_folding(&costed.folding(prior.clone(), SessionDate::at(at)));
    let pin = CostPin::of(key.clone(), &bytes);
    let refitted = CostModelRefitted::new(prior, pin, reach, absent, &refit, costed);
    NextVersion {
        key,
        bytes,
        at,
        refitted,
    }
}

/// The newest of `versions` from the pinned one on, with the pin of its bytes; the pinned version opens only as the
/// bytes its pin names.
pub fn newest(
    versions: &[(CostKey, Vec<u8>)],
    pin: &CostPin,
) -> Result<(CostPin, CostModel), RefitRefusal> {
    let newest = versions
        .iter()
        .filter(|(key, _)| key.version() >= pin.key().version())
        .max_by_key(|(key, _)| key.version())
        .ok_or(RefitRefusal::VersionAbsent {
            version: pin.key().version(),
        })?;
    let read_pin = match newest.0.version() > pin.key().version() {
        // A later version is the refit's own, so its pin is of the bytes read.
        true => CostPin::of(newest.0.clone(), &newest.1),
        false => pin.clone(),
    };
    let model =
        CostModel::open(&read_pin, &newest.1).map_err(|refusal| RefitRefusal::NewestUnopened {
            version: newest.0.version(),
            cause: refusal.to_string(),
        })?;
    Ok((read_pin, model))
}

/// The version after `key`, refused when its versions are spent.
pub fn after(key: &CostKey) -> Result<CostKey, RefitRefusal> {
    key.next().ok_or(RefitRefusal::VersionsSpent {
        version: key.version(),
    })
}

/// The journals of `journals` from where `reach` began through `today`.
pub fn reached(
    journals: &[(SessionDate, Vec<ReadLine>)],
    reach: &Reach,
    today: SessionDate,
) -> Vec<(SessionDate, Vec<ReadLine>)> {
    journals
        .iter()
        .filter(|(session, _)| (reach.since()..=today).contains(session))
        .cloned()
        .collect()
}

/// Under the exact pin, refits the newest of `versions` from `pin`'s on with the fills `journals` hold from where
/// `reach` began through `today` of every run no version names, into the version after it, journaled at `at`;
/// `versions` are those a `Walk` for `today` read, and `absent` the trading days skipped with no journal.
pub fn next_version(
    pin: &CostPin,
    versions: &[(CostKey, Vec<u8>)],
    reach: Reach,
    absent: BTreeSet<SessionDate>,
    journals: &[(SessionDate, Vec<ReadLine>)],
    today: SessionDate,
    at: DateTime<Utc>,
) -> Result<Refitting, RefitRefusal> {
    let costed = costed(&reached(journals, &reach, today), &folded(versions)?);
    if costed.fills.is_empty() {
        return Ok(Refitting::NothingCosted {
            uncosted: costed.uncosted,
        });
    }
    let (prior, model) = newest(versions, pin)?;
    let key = after(prior.key())?;
    Ok(Refitting::Next(Box::new(refit_into(
        prior, &model, key, &costed, reach, absent, at,
    ))))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use chrono::{DateTime, Utc};
    use proptest::prelude::*;
    use uuid::Uuid;

    use super::*;
    use crate::common::book::Book;
    use crate::common::cost::fees::{FeeRegime, Liquidity, RegulatoryFees};
    use crate::common::cost::lineage::{Step, Walk};
    use crate::common::cost::model::{CostBasis, CostEstimate, SpreadBins};
    use crate::common::journal::{Record, read};
    use crate::common::market::state::LastQuote;
    use crate::common::market::{Dollars, Shares};
    use crate::common::monoid::concatenate;
    use crate::common::order::{DecisionQuote, FillId, OrderRequest, Pricing, QuoteAbsence};
    use crate::common::strategy::{Target, orders};
    use std::num::NonZeroU32;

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

    /// The spread the fixtures' admissions price an exit at.
    const ADMITTED: u64 = 20_000;

    /// An order buying one share of `raw` from flat, an increasing leg whose exit `spread` keys.
    fn entering(
        run: RunId,
        sequence: u32,
        raw: &str,
        decision: DecisionQuote,
        spread: EntrySpread,
    ) -> Observation {
        let target = Target::new(BTreeMap::from([(symbol(raw), Shares::whole(1).unwrap())]));
        let order = orders(&Book::default(), &target).remove(0);
        // An unquoted increase is held now, so its submission is one journaled before it was.
        let pricing = Pricing::of(&order, decision)
            .unwrap_or(Pricing::Market(crate::common::order::MarketCause::Unquoted));
        let request = OrderRequest::priced(order, ClientOrderId::new(run, sequence), pricing);
        Observation::OrderSubmitted(OrderSubmitted::of(&request, decision, spread))
    }

    /// The line of an entry into `raw` at the touch, admitted at `ADMITTED`, journaled by a run of its own.
    fn entry(raw: &str) -> String {
        let entering = entering(
            run(99),
            0,
            raw,
            touch(),
            EntrySpread::Admitted(crate::common::order::AdmittedEntry::new(
                Spread::from_ticks(ADMITTED),
                crate::common::drift::priced_fixture(20_000, 5_000, 1_000),
            )),
        );
        line(run(99), 1, entering)
    }

    /// An order selling the one share of `raw` held, a reducing leg.
    fn submitted(run: RunId, sequence: u32, raw: &str, decision: DecisionQuote) -> Observation {
        let bought = crate::common::book::Fill::new(
            at("13:59:00"),
            symbol(raw),
            Side::Buy,
            Shares::whole(1).unwrap(),
            price(50_000_000),
            crate::common::market::DollarVolume::default(),
        )
        .unwrap();
        let order = orders(
            &Book::of(&bought),
            &Target::new(BTreeMap::<Symbol, Shares>::new()),
        )
        .remove(0);
        let pricing = Pricing::of(&order, decision).unwrap();
        let request = OrderRequest::priced(order, ClientOrderId::new(run, sequence), pricing);
        Observation::OrderSubmitted(OrderSubmitted::of(
            &request,
            decision,
            EntrySpread::Reducing,
        ))
    }

    /// A fill of the exit `sequence` names, sold at the mirror of `ticks` about the fixtures' mid, so it costs what a
    /// buy at `ticks` would.
    fn filled(run: RunId, sequence: u32, fill: &str, ticks: i64) -> Observation {
        Observation::OrderFilled(OrderFilled::new(
            ClientOrderId::new(run, sequence),
            FillId::new(fill.to_string()),
            at("14:00:01"),
            Shares::whole(1).unwrap(),
            price(100_020_000 - ticks),
        ))
    }

    /// A fill of the backstop's close of every position, which no run acknowledged.
    fn closed_by_the_backstop() -> Observation {
        let fill = crate::common::book::Fill::new(
            at("15:59:00"),
            symbol("AAA"),
            Side::Sell,
            Shares::whole(1).unwrap(),
            price(50_000_000),
            crate::common::market::DollarVolume::default(),
        )
        .unwrap();
        let reported = crate::common::order::BrokerFill::new(
            FillId::new("closing".to_string()),
            crate::common::order::BrokerOrderId::new("broker-close".to_string()),
            fill,
        );
        Observation::FillUncosted(crate::common::order::FillUncosted::new(
            &reported,
            UncostedCause::Unacknowledged,
            Vec::new(),
        ))
    }

    fn run(id: u128) -> RunId {
        RunId::new(Uuid::from_u128(id))
    }

    fn touch() -> DecisionQuote {
        DecisionQuote::Quoted(LastQuote::of_standing(&quote(50_000_000, 50_020_000)))
    }

    /// Each fill is costed against its own order's decision quote; a fill whose order is not on record, or whose
    /// decision held no two-sided quote, is counted by why, and its run is named all the same.
    #[test]
    fn test_a_runs_journaled_fills_are_costed_against_their_orders() {
        let run = run(1);
        let touch = touch();
        let unquoted = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        let lines = [
            entry("AAA"),
            entry("BBB"),
            line(run, 1, submitted(run, 0, "AAA", touch)),
            line(run, 2, submitted(run, 1, "BBB", unquoted)),
            line(run, 3, filled(run, 0, "first", 50_020_000)),
            line(run, 4, filled(run, 0, "second", 50_016_000)),
            line(run, 5, filled(run, 1, "unquoted", 50_000_000)),
            line(run, 6, filled(run, 9, "orphan", 50_000_000)),
            line(run, 7, closed_by_the_backstop()),
        ]
        .join("\n");
        let costed = costed(&today(&lines), &BTreeSet::new());
        assert_eq!(
            costed.runs,
            BTreeMap::from([(day(6), BTreeSet::from([run]))])
        );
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
            [
                (Uncosted::NoOrder, 1),
                (Uncosted::NoDecisionQuote, 1),
                (Uncosted::Unacknowledged, 1)
            ]
        );
    }

    /// `observation`'s line with the payload's `field` removed, as a record journaled before the field existed reads.
    fn without(run: RunId, sequence: u64, observation: Observation, field: &str) -> String {
        let mut record: serde_json::Value =
            serde_json::from_str(&line(run, sequence, observation)).unwrap();
        let removed = record
            .as_object_mut()
            .and_then(|record| record.get_mut("payload"))
            .and_then(|payload| payload.as_object_mut())
            .and_then(|payload| payload.remove(field));
        assert!(removed.is_some());
        record.to_string()
    }

    /// An entry's own fill is counted, not folded, since admission reads the model for the exit alone; a torn line, an
    /// exit journaled before its decision's quote was, one whose name no decision priced, and one whose paper entry
    /// measured no spread are each counted by why.
    #[test]
    fn test_only_an_admitted_positions_exit_is_costed() {
        let (run, other) = (run(1), run(2));
        let unadmitted = entering(other, 0, "BBB", touch(), EntrySpread::Unpriced);
        let unmeasured = entering(other, 2, "CCC", touch(), EntrySpread::Unmeasured);
        let lines = [
            line(
                run,
                1,
                entering(
                    run,
                    0,
                    "AAA",
                    touch(),
                    EntrySpread::Admitted(crate::common::order::AdmittedEntry::new(
                        Spread::from_ticks(ADMITTED),
                        crate::common::drift::priced_fixture(20_000, 5_000, 1_000),
                    )),
                ),
            ),
            line(run, 2, filled(run, 0, "entered", 50_000_000)),
            "{torn".to_string(),
            without(run, 3, submitted(run, 1, "AAA", touch()), "quote"),
            line(run, 4, filled(run, 1, "unrecorded", 50_000_000)),
            line(run, 5, submitted(run, 2, "AAA", touch())),
            line(run, 6, filled(run, 2, "exited", 50_020_000)),
            line(other, 1, unadmitted),
            line(other, 2, submitted(other, 1, "BBB", touch())),
            line(other, 3, filled(other, 1, "unadmitted", 50_020_000)),
            line(other, 4, unmeasured),
            line(other, 5, submitted(other, 3, "CCC", touch())),
            line(other, 6, filled(other, 3, "unmeasured", 50_020_000)),
        ]
        .join("\n");
        let costed = costed(&today(&lines), &BTreeSet::new());
        assert_eq!(
            costed.fills(),
            [CostedFill::new(
                symbol("AAA"),
                Spread::from_ticks(ADMITTED),
                per_share(10_000)
            )]
        );
        let uncosted: Vec<(Uncosted, u64)> = costed
            .uncosted()
            .counts()
            .iter()
            .map(|(cause, count)| (*cause, count.get()))
            .collect();
        assert_eq!(
            uncosted,
            [
                (Uncosted::Increasing, 1),
                (Uncosted::NoQuoteRecorded, 1),
                (Uncosted::NoAdmittedSpread, 1),
                (Uncosted::UnmeasuredSpread, 1),
                (Uncosted::Torn, 1),
            ]
        );
    }

    /// An exit whose position an earlier session's admission entered is not keyed by that admission's spread, since
    /// the book is flat at every close and no entry of this session was admitted.
    #[test]
    fn test_an_earlier_sessions_admission_keys_no_exit() {
        let later = run(2);
        let sessions = vec![
            (day(5), read(&entry("AAA"))),
            (
                day(6),
                read(
                    &[
                        line(later, 1, submitted(later, 0, "AAA", touch())),
                        line(later, 2, filled(later, 0, "stale", 50_020_000)),
                    ]
                    .join("\n"),
                ),
            ),
        ];
        let costed = costed(&sessions, &BTreeSet::new());
        assert_eq!(costed.fills(), []);
        let uncosted: Vec<(Uncosted, u64)> = costed
            .uncosted()
            .counts()
            .iter()
            .map(|(cause, count)| (*cause, count.get()))
            .collect();
        assert_eq!(uncosted, [(Uncosted::NoAdmittedSpread, 1)]);
    }

    /// The seam to admission: an exit's fills fold into the bin of the spread its entry's admission priced the exit
    /// at, not its own touch's, so the model reads them back at that spread.
    #[test]
    fn test_an_exit_is_read_back_at_the_spread_its_admission_priced() {
        let narrow = DecisionQuote::Quoted(LastQuote::of_standing(&quote(50_000_000, 50_005_000)));
        let fills = (0..20u64).map(|index| {
            let ticks = 50_018_500 + 2_000 * (index % 2) as i64;
            line(
                run(1),
                index + 3,
                filled(run(1), 1, &format!("fill-{index}"), ticks),
            )
        });
        let lines: Vec<String> = [
            line(
                run(1),
                1,
                entering(
                    run(1),
                    0,
                    "AAA",
                    touch(),
                    EntrySpread::Admitted(crate::common::order::AdmittedEntry::new(
                        Spread::from_ticks(25_000),
                        crate::common::drift::priced_fixture(20_000, 5_000, 1_000),
                    )),
                ),
            ),
            line(run(1), 2, submitted(run(1), 1, "AAA", narrow)),
        ]
        .into_iter()
        .chain(fills)
        .collect();
        let costed = costed(&today(&lines.join("\n")), &BTreeSet::new());
        let refit = by_bin().refit(costed.fills());
        assert_eq!(
            refit
                .estimates()
                .iter()
                .map(KeyedEstimate::fills)
                .collect::<Vec<_>>(),
            [0, 0, 20]
        );
        let priced = refit
            .price(
                &symbol("AAA"),
                Spread::from_ticks(25_000),
                price(50_000_000),
                Side::Sell,
                Liquidity::Removing,
            )
            .unwrap();
        // Sold 1,000 and 3,000 under the narrow touch's mid, the exits cost 2,000 a share on average.
        assert_eq!(priced.point(), per_share(2_000));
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

    fn day(number: u32) -> SessionDate {
        SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, number).unwrap())
    }

    fn cost_key(number: u32) -> CostKey {
        CostKey::new(
            ModelName::new("by_name").unwrap(),
            NonZeroU32::new(number).unwrap(),
        )
    }

    /// Version `number` of `by_name` as an operator uploaded it.
    fn upload(number: u32) -> (CostKey, Vec<u8>) {
        (cost_key(number), by_name().encode())
    }

    /// Version `number` of `by_name` as stored by a refit in `session` that folded `runs` of that session into the
    /// version before it.
    fn version(number: u32, session: SessionDate, runs: &[RunId]) -> (CostKey, Vec<u8>) {
        let folding = Folding {
            prior: CostPin::of(cost_key(number.max(2) - 1), b"prior"),
            session,
            runs: BTreeMap::from([(session, runs.iter().copied().collect())]),
        };
        (cost_key(number), by_name().encode_folding(&folding))
    }

    /// The journal of the session `at` stamps, holding `lines`.
    fn today(lines: &str) -> Vec<(SessionDate, Vec<ReadLine>)> {
        vec![(day(6), read(lines))]
    }

    /// A run that crashed before its close journaled fills and no refit, so the closing run's refit folds both runs'
    /// fills and its stored version names both, and a refit after it folds neither again.
    #[test]
    fn test_a_crashed_run_is_refit_with_the_closing_run_once() {
        let (crashed, closing) = (run(1), run(2));
        let lines = [
            entry("AAA"),
            line(crashed, 1, submitted(crashed, 0, "AAA", touch())),
            line(crashed, 2, filled(crashed, 0, "crashed", 50_020_000)),
            line(closing, 1, submitted(closing, 0, "AAA", touch())),
            line(closing, 2, filled(closing, 0, "closing", 50_016_000)),
        ]
        .join("\n");
        let first = costed(&today(&lines), &folded(&[upload(1)]).unwrap());
        assert_eq!(
            first.runs,
            BTreeMap::from([(day(6), BTreeSet::from([crashed, closing]))])
        );
        let spread = Spread::from_ticks(20_000);
        assert_eq!(
            first.fills,
            [
                CostedFill::new(symbol("AAA"), spread, per_share(10_000)),
                CostedFill::new(symbol("AAA"), spread, per_share(6_000)),
            ]
        );
        let stored = [upload(1), version(2, day(6), &[crashed, closing])];
        let again = costed(&today(&lines), &folded(&stored).unwrap());
        assert_eq!(
            (again.runs, again.fills, again.uncosted),
            (BTreeMap::new(), Vec::new(), Tally::empty())
        );
    }

    /// A run whose version was written but whose `cost_model_refitted` append failed is named by the version alone,
    /// and is not folded again; a version that does not read refuses every refit, since the runs it folded are unknown.
    #[test]
    fn test_a_run_named_by_a_stored_version_is_not_folded_again_without_its_record() {
        let (halted, later) = (run(1), run(2));
        let lines = [
            entry("AAA"),
            line(halted, 1, submitted(halted, 0, "AAA", touch())),
            line(halted, 2, filled(halted, 0, "halted", 50_020_000)),
            line(later, 1, submitted(later, 0, "AAA", touch())),
            line(later, 2, filled(later, 0, "later", 50_016_000)),
        ]
        .join("\n");
        let mut stored = vec![upload(1), version(2, day(6), &[halted])];
        let later_only = costed(&today(&lines), &folded(&stored).unwrap());
        assert_eq!(
            later_only.runs,
            BTreeMap::from([(day(6), BTreeSet::from([later]))])
        );
        assert_eq!(
            later_only.fills,
            [CostedFill::new(
                symbol("AAA"),
                Spread::from_ticks(20_000),
                per_share(6_000)
            )]
        );
        let renamed = String::from_utf8(stored[1].1.clone())
            .unwrap()
            .replace("\"folding\"", "\"folded\"");
        stored[1].1 = renamed.into_bytes();
        let refused = folded(&stored).unwrap_err();
        assert!(matches!(
            refused,
            RefitRefusal::VersionUnreadable { version, .. } if version.get() == 2
        ));
    }

    /// A version that does not read stops the refit as a typed refusal naming the version, journaled under the
    /// model's name, rather than being skipped, which could fold a run it named a second time.
    #[test]
    fn test_an_unreadable_version_is_journaled_as_a_typed_refusal() {
        let stored = [upload(1), (cost_key(2), b"{}".to_vec())];
        let refused = folded(&stored).unwrap_err();
        let record = CostModelRefitRefused::new(ModelName::new("by_name").unwrap(), refused);
        let journaled =
            serde_json::to_value(Observation::CostModelRefitRefused(record.clone())).unwrap();
        assert_eq!(journaled["event_type"], "cost_model_refit_refused");
        let payload = &journaled["payload"];
        assert_eq!(
            (
                payload["name"].as_str(),
                payload["refusal"]["refusal"].as_str(),
                payload["refusal"]["version"].as_u64()
            ),
            (Some("by_name"), Some("version_unreadable"), Some(2))
        );
        assert_eq!(
            serde_json::from_value::<CostModelRefitRefused>(payload.clone()).unwrap(),
            record
        );
    }

    /// A late fill a later run journals under an order a folded run sent is costed against that order's decision and
    /// named under the later run, while the folded run's own fill is not folded again.
    #[test]
    fn test_a_late_fill_of_a_folded_runs_order_is_costed() {
        let (sent, later) = (run(1), run(2));
        let lines = [
            entry("AAA"),
            line(sent, 1, submitted(sent, 0, "AAA", touch())),
            line(sent, 2, filled(sent, 0, "followed", 50_020_000)),
            line(later, 1, filled(sent, 0, "late", 50_016_000)),
        ]
        .join("\n");
        let costed = costed(&today(&lines), &BTreeSet::from([sent]));
        assert_eq!(
            (costed.runs, costed.fills, costed.uncosted),
            (
                BTreeMap::from([(day(6), BTreeSet::from([later]))]),
                vec![CostedFill::new(
                    symbol("AAA"),
                    Spread::from_ticks(20_000),
                    per_share(6_000)
                )],
                Tally::empty()
            )
        );
    }

    /// An uploaded version reads as no refit's and is stored without the field, so its bytes, and its pin, are as
    /// they were.
    #[test]
    fn test_an_uploaded_version_names_no_run() {
        let fees = serde_json::to_string(&free()).unwrap();
        let older = format!(r#"{{"basis": {{"by_name": {{}}}}, "fees": {fees}}}"#);
        assert_eq!(CostModel::origin(older.as_bytes()), Ok(Origin::Uploaded));
        let unfolded = String::from_utf8(by_name().encode()).unwrap();
        assert!(!unfolded.contains("folding"));
        assert_eq!(folded(&[upload(1)]), Ok(BTreeSet::new()));
        assert_eq!(
            folded(&[version(1, day(5), &[run(1)]), version(2, day(6), &[run(2)])]),
            Ok(BTreeSet::from([run(1), run(2)]))
        );
    }

    /// A stored version whose basis this build no longer decodes still names the runs it folded, so it does not stop
    /// every refit under its name, while a field no cost model has still refuses.
    #[test]
    fn test_a_version_whose_basis_no_longer_decodes_still_names_its_runs() {
        let fees = serde_json::to_string(&free()).unwrap();
        let folding = r#""folding": {"session": "2026-10-05", "runs": ["00000000-0000-0000-0000-000000000001"]}"#;
        let retired =
            format!(r#"{{"basis": {{"by_retired_key": {{}}}}, "fees": {fees}, {folding}}}"#);
        let uploaded = format!(r#"{{"basis": {{"by_retired_key": {{}}}}, "fees": {fees}}}"#);
        assert_eq!(
            folded(&[
                (cost_key(2), retired.into_bytes()),
                (cost_key(1), uploaded.into_bytes())
            ]),
            Ok(BTreeSet::from([run(1)]))
        );
        let unknown = format!(r#"{{"basis": {{"by_name": {{}}}}, "fees": {fees}, "folded": []}}"#);
        assert!(matches!(
            folded(&[(cost_key(3), unknown.into_bytes())]),
            Err(RefitRefusal::VersionUnreadable { .. })
        ));
    }

    /// A walk over `versions`, newest first, for a refit in `today`, and how many versions it took.
    fn walk(today: SessionDate, versions: &[(CostKey, Vec<u8>)]) -> (Walk, usize) {
        let mut walk = Walk::new(today);
        let mut taken = 0;
        for (key, bytes) in versions {
            taken += 1;
            match walk.step(
                &CostPin::of(key.clone(), bytes),
                &origin(key, bytes).unwrap(),
            ) {
                Step::Continue => {}
                Step::End => break,
            }
        }
        (walk, taken)
    }

    /// The session a walk over `versions`, newest first, reads from in `today` with no earlier journal, and how many
    /// versions it took.
    fn walked(today: SessionDate, versions: &[(CostKey, Vec<u8>)]) -> (SessionDate, usize) {
        let (walk, taken) = walk(today, versions);
        (walk.reach(&[]).since(), taken)
    }

    /// Where a walk over `versions`, newest first, has a refit in `today` begin reading `journals`.
    fn reach(
        today: SessionDate,
        versions: &[(CostKey, Vec<u8>)],
        journals: &[(SessionDate, Vec<ReadLine>)],
    ) -> Reach {
        walk(today, versions).0.reach(journals)
    }

    /// A newest-first walk passes this session's refits and every upload, anchors at the newest version an earlier
    /// session's refit wrote, takes the rest of that session's, and ends at the first written before it; with no
    /// earlier session's version it reads only today.
    #[test]
    fn test_a_walk_reads_back_to_the_last_session_an_earlier_refit_ran_in() {
        let versions = [
            version(6, day(8), &[run(6)]),
            version(5, day(7), &[run(5)]),
            upload(4),
            version(3, day(7), &[run(4)]),
            version(2, day(6), &[run(3)]),
            version(1, day(5), &[run(1)]),
        ];
        assert_eq!(walked(day(8), &versions), (day(7), 5));
        assert_eq!(walked(day(9), &versions), (day(8), 2));
        assert_eq!(walked(day(8), &[upload(2), upload(1)]), (day(8), 2));
        assert_eq!(walked(day(8), &versions[..1]), (day(8), 1));
    }

    /// A session's last run that crashed after its session's refit leaves fills no version names; the next session's
    /// refit reads back to that session and folds them under it, once, and the refit after folds only its own.
    #[test]
    fn test_a_prior_sessions_unfolded_run_is_folded_by_the_next_session_once() {
        let (refitted, crashed, next, after) = (run(1), run(2), run(3), run(4));
        let journal = |id: RunId, fill: &str, ticks: i64| {
            [
                entry("AAA"),
                line(id, 1, submitted(id, 0, "AAA", touch())),
                line(id, 2, filled(id, 0, fill, ticks)),
            ]
            .join("\n")
        };
        let mut sessions = vec![
            (
                day(5),
                read(
                    &[
                        journal(refitted, "refitted", 50_020_000),
                        journal(crashed, "crashed", 50_016_000),
                    ]
                    .join("\n"),
                ),
            ),
            (day(6), read(&journal(next, "next", 50_012_000))),
        ];
        let mut stored = vec![version(2, day(5), &[refitted]), upload(1)];
        let (since, taken) = walked(day(6), &stored);
        assert_eq!(since, day(5));
        let first = costed(&sessions, &folded(&stored[..taken]).unwrap());
        assert_eq!(
            first.runs,
            BTreeMap::from([
                (day(5), BTreeSet::from([crashed])),
                (day(6), BTreeSet::from([next])),
            ])
        );
        assert_eq!(first.fills.len(), 2);
        let prior = CostPin::of(stored[0].0.clone(), &stored[0].1);
        let written = by_name().encode_folding(&first.folding(prior, day(6)));
        stored.insert(0, (cost_key(3), written));
        sessions.push((day(7), read(&journal(after, "after", 50_008_000))));
        let (since, taken) = walked(day(7), &stored);
        assert_eq!((since, taken), (day(6), 2));
        let reach: Vec<_> = sessions
            .iter()
            .filter(|(session, _)| *session >= since)
            .cloned()
            .collect();
        let second = costed(&reach, &folded(&stored[..taken]).unwrap());
        assert_eq!(
            second.runs,
            BTreeMap::from([(day(7), BTreeSet::from([after]))])
        );
    }

    /// The first refit after an upload was refused, so no version names session one's run: the refit on session two
    /// begins at the first session a run followed the upload in and folds session one's run with its own, once, and a
    /// later refit folds neither again; with no journal naming the upload it reads only its own session and its record
    /// says so.
    #[test]
    fn test_a_refused_first_refit_after_an_upload_is_folded_by_the_next_once() {
        let (refused, next, again) = (run(1), run(2), run(3));
        let root = upload(1);
        let pin = CostPin::of(root.0.clone(), &root.1);
        let followed = |id: RunId| {
            let record = crate::common::cost::lineage::CostModelFollowed::pinned(&pin);
            line(id, 1, Observation::CostModelFollowed(Box::new(record)))
        };
        let journal = |id: RunId, fill: &str, ticks: i64| {
            [
                followed(id),
                entry("AAA"),
                line(id, 2, submitted(id, 0, "AAA", touch())),
                line(id, 3, filled(id, 0, fill, ticks)),
            ]
            .join("\n")
        };
        let not_written = RefitRefusal::NotWritten {
            version: NonZeroU32::new(2).unwrap(),
            cause: "the bucket refused".to_string(),
        };
        let record = CostModelRefitRefused::new(ModelName::new("by_name").unwrap(), not_written);
        let session_one = [
            journal(refused, "refused", 50_020_000),
            line(refused, 4, Observation::CostModelRefitRefused(record)),
        ]
        .join("\n");
        let mut journals = vec![
            (day(5), read(&session_one)),
            (day(6), read(&journal(next, "next", 50_016_000))),
        ];
        let mut stored = vec![root.clone()];
        let refit = |stored: &[(CostKey, Vec<u8>)],
                     journals: &[(SessionDate, Vec<ReadLine>)],
                     today: SessionDate| {
            let reached = reach(today, stored, journals);
            match next_version(
                &pin,
                stored,
                reached,
                BTreeSet::new(),
                journals,
                today,
                today.midnight(),
            )
            .unwrap()
            {
                Refitting::Next(next) => *next,
                Refitting::NothingCosted { uncosted } => panic!("{uncosted:?}"),
            }
        };
        let first = refit(&stored, &journals, day(6));
        let folding = match CostModel::origin(&first.bytes).unwrap() {
            Origin::Refitted(folding) => folding,
            Origin::Uploaded | Origin::Unlinked(_) => panic!("a refit is stored as a linked refit"),
        };
        assert_eq!(
            folding.runs,
            BTreeMap::from([
                (day(5), BTreeSet::from([refused])),
                (day(6), BTreeSet::from([next])),
            ])
        );
        assert_eq!(
            first.refitted.reach(),
            Some(&Reach::Followed {
                upload: pin.clone(),
                session: day(5)
            })
        );
        stored.insert(0, (first.key.clone(), first.bytes.clone()));
        journals[1].1 = read(&format!(
            "{}\n{}",
            journal(next, "next", 50_016_000),
            journal(again, "again", 50_012_000)
        ));
        let second = refit(&stored, &journals, day(6));
        assert_eq!(
            second.refitted.reach(),
            Some(&Reach::Followed {
                upload: pin.clone(),
                session: day(5)
            })
        );
        let folding = match CostModel::origin(&second.bytes).unwrap() {
            Origin::Refitted(folding) => folding,
            Origin::Uploaded | Origin::Unlinked(_) => panic!("a refit is stored as a linked refit"),
        };
        assert_eq!(
            folding.runs,
            BTreeMap::from([(day(6), BTreeSet::from([again]))])
        );
        let unnamed = [(
            day(6),
            read(
                &[
                    entry("AAA"),
                    line(next, 2, submitted(next, 0, "AAA", touch())),
                    line(next, 3, filled(next, 0, "next", 50_016_000)),
                ]
                .join("\n"),
            ),
        )];
        let alone = refit(std::slice::from_ref(&root), &unnamed, day(6));
        assert_eq!(
            alone.refitted.reach(),
            Some(&Reach::Unfollowed { session: day(6) })
        );
        let journaled = serde_json::to_value(&alone.refitted).unwrap();
        assert_eq!(
            journaled["reach"],
            serde_json::json!({"since": "unfollowed", "session": "2026-10-06"})
        );
    }

    /// The next version folds the unfolded fills into the newest stored version and names that version as its prior,
    /// the session it was written in, and the runs folded by their sessions, and its record names the same pins; a
    /// refit with no costed fill writes none, and one whose pinned version is not read or not its pin's bytes is
    /// refused.
    #[test]
    fn test_the_next_version_names_its_prior_session_and_runs() {
        let (earlier, closing) = (run(1), run(2));
        let lines = [
            entry("AAA"),
            line(closing, 1, submitted(closing, 0, "AAA", touch())),
            line(closing, 2, filled(closing, 0, "closing", 50_016_000)),
        ]
        .join("\n");
        let root = upload(1);
        let pin = CostPin::of(root.0.clone(), &root.1);
        let earlier_version = version(2, day(5), &[earlier]);
        let newest_first = [earlier_version.clone(), root.clone()];
        let reached = reach(day(6), &newest_first, &today(&lines));
        assert_eq!(reached, Reach::Refitted { session: day(5) });
        let next = match next_version(
            &pin,
            &newest_first,
            reached.clone(),
            BTreeSet::new(),
            &today(&lines),
            day(6),
            day(6).midnight(),
        )
        .unwrap()
        {
            Refitting::Next(next) => next,
            Refitting::NothingCosted { uncosted } => panic!("{uncosted:?}"),
        };
        let prior = CostPin::of(earlier_version.0.clone(), &earlier_version.1);
        assert_eq!(next.key.version().get(), 3);
        let (model, origin) = CostModel::read(&next.bytes).unwrap();
        assert_eq!(
            origin,
            Origin::Refitted(Folding {
                prior: prior.clone(),
                session: day(6),
                runs: BTreeMap::from([(day(6), BTreeSet::from([closing]))]),
            })
        );
        let fill = CostedFill::new(symbol("AAA"), Spread::from_ticks(20_000), per_share(6_000));
        assert_eq!(model, by_name().refit(&[fill]));
        let journaled = serde_json::to_value(&next.refitted).unwrap();
        assert_eq!(
            (
                journaled["prior"].clone(),
                next.refitted.refit().clone(),
                journaled["costed"].clone()
            ),
            (
                serde_json::to_value(&prior).unwrap(),
                CostPin::of(next.key.clone(), &next.bytes),
                serde_json::json!(1)
            )
        );
        let unfilled = line(closing, 1, submitted(closing, 0, "AAA", touch()));
        assert_eq!(
            next_version(
                &pin,
                &newest_first,
                reached.clone(),
                BTreeSet::new(),
                &today(&unfilled),
                day(6),
                day(6).midnight()
            ),
            Ok(Refitting::NothingCosted {
                uncosted: Tally::empty()
            })
        );
        assert_eq!(
            next_version(
                &pin,
                &[],
                reached.clone(),
                BTreeSet::new(),
                &today(&lines),
                day(6),
                day(6).midnight()
            ),
            Err(RefitRefusal::VersionAbsent {
                version: NonZeroU32::MIN
            })
        );
        let other = CostPin::of(root.0.clone(), b"other");
        assert!(matches!(
            next_version(
                &other,
                std::slice::from_ref(&root),
                reached,
                BTreeSet::new(),
                &today(&lines),
                day(6),
                day(6).midnight()
            ),
            Err(RefitRefusal::NewestUnopened { version, .. }) if version.get() == 1
        ));
    }

    /// The refit builds on the newest version from the pinned one on: a later version opens as the bytes read, the
    /// pinned one only as the bytes its pin names, and an earlier one never.
    #[test]
    fn test_the_refit_builds_on_the_newest_version_from_the_pinned_one_on() {
        let closing = run(1);
        let lines = [
            entry("AAA"),
            line(closing, 1, submitted(closing, 0, "AAA", touch())),
            line(closing, 2, filled(closing, 0, "closing", 50_016_000)),
        ]
        .join("\n");
        let versions = [
            upload(1),
            version(2, day(5), &[run(7)]),
            version(3, day(5), &[run(8)]),
        ];
        let pin = CostPin::of(versions[1].0.clone(), &versions[1].1);
        let prior = |versions: &[(CostKey, Vec<u8>)]| {
            let reached = reach(day(6), versions, &today(&lines));
            next_version(
                &pin,
                versions,
                reached,
                BTreeSet::new(),
                &today(&lines),
                day(6),
                day(6).midnight(),
            )
            .map(|refitting| match refitting {
                Refitting::Next(next) => next.refitted.prior().clone(),
                Refitting::NothingCosted { uncosted } => panic!("{uncosted:?}"),
            })
        };
        assert_eq!(
            prior(&versions),
            Ok(CostPin::of(versions[2].0.clone(), &versions[2].1))
        );
        assert_eq!(prior(&versions[..2]), Ok(pin.clone()));
        let rewritten = [(versions[1].0.clone(), by_bin().encode())];
        assert!(matches!(
            prior(&rewritten),
            Err(RefitRefusal::NewestUnopened { version, .. }) if version.get() == 2
        ));
        assert_eq!(
            prior(&versions[..1]),
            Err(RefitRefusal::VersionAbsent {
                version: NonZeroU32::new(2).unwrap()
            })
        );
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

    /// One run's journal: an order for AAA at the touch and a fill at each of `prices`.
    fn run_lines(id: RunId, prices: &[i64]) -> Vec<String> {
        let fills = prices.iter().enumerate().map(|(index, ticks)| {
            line(
                id,
                index as u64 + 2,
                filled(id, 0, &format!("fill-{index}"), *ticks),
            )
        });
        [entry("AAA"), line(id, 1, submitted(id, 0, "AAA", touch()))]
            .into_iter()
            .chain(fills)
            .collect()
    }

    proptest! {
        /// Refitting after each run, with each refit journaling the runs it folded, lands on the model one refit of
        /// every run at once does: the batch law extended over runs, so no run is folded twice or skipped.
        #[test]
        fn property_refits_run_by_run_equal_one_refit_of_every_run(
            runs in prop::collection::vec(
                prop::collection::vec(49_990_000i64..50_030_000, 0..8),
                1..6,
            ),
        ) {
            let model = by_name();
            let mut lines = Vec::new();
            let mut stepped = model.clone();
            let mut stored = vec![upload(1)];
            for (index, prices) in runs.iter().enumerate() {
                let id = run(index as u128 + 1);
                lines.extend(run_lines(id, prices));
                let costed = costed(&today(&lines.join("\n")), &folded(&stored).unwrap());
                stepped = stepped.refit(&costed.fills);
                let named: Vec<RunId> = costed.runs.into_values().flatten().collect();
                stored.push(version(index as u32 + 2, day(6), &named));
            }
            let whole: Vec<String> = runs
                .iter()
                .enumerate()
                .flat_map(|(index, prices)| run_lines(run(index as u128 + 1), prices))
                .collect();
            let at_once = costed(&today(&whole.join("\n")), &BTreeSet::new());
            prop_assert_eq!(at_once.fills.len(), runs.iter().map(Vec::len).sum::<usize>());
            prop_assert_eq!(stepped, model.refit(&at_once.fills));
        }
    }

    /// The floor `model` prices for AAA at a 10,000-tick spread.
    fn floor(model: &CostModel) -> PerShare {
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
    }

    /// `copies` copies of `distribution`'s costs for AAA at a 10,000-tick spread.
    fn drawn(distribution: &[i64], copies: usize) -> Vec<CostedFill> {
        distribution
            .repeat(copies)
            .into_iter()
            .map(|cost| CostedFill::new(symbol("AAA"), Spread::from_ticks(10_000), per_share(cost)))
            .collect()
    }

    proptest! {
        /// More fills drawn from one fixed distribution never raise the floor: copies of a fixed set of costs hold its
        /// mean and spread fixed, so only the count moves the error, which falls with it.
        #[test]
        fn property_more_fills_from_one_distribution_never_raise_the_floor(
            distribution in prop::collection::vec(-20_000i64..20_000, 2..6)
                .prop_filter("costs that vary", |costs| costs.iter().any(|cost| *cost != costs[0])),
            fewer in 0usize..8,
            more in 0usize..8,
        ) {
            let (fewer, more) = (fewer.min(more), fewer.max(more));
            // Enough copies that the prior measures an error.
            let prior_copies = 20usize.div_ceil(distribution.len());
            let prior = CostModel::new(CostBasis::ByName(BTreeMap::new()), free())
                .refit(&drawn(&distribution, prior_copies));
            let with_fewer = prior.refit(&drawn(&distribution, fewer));
            let with_more = prior.refit(&drawn(&distribution, more));
            prop_assert!(floor(&with_more) <= floor(&with_fewer));
        }
    }

    /// The seam to the next session: a refit stored and pinned opens as itself and is journaled with each estimate's
    /// error beside it.
    #[test]
    fn test_a_pinned_refit_opens_as_itself_and_journals_its_estimates() {
        let prior = by_name();
        let fills = (0..40u64).map(|index| {
            let ticks = 50_011_000 + 2_000 * (index % 2) as i64;
            line(
                run(1),
                index + 2,
                filled(run(1), 0, &format!("fill-{index}"), ticks),
            )
        });
        let lines: Vec<String> = [
            entry("AAA"),
            line(run(1), 1, submitted(run(1), 0, "AAA", touch())),
        ]
        .into_iter()
        .chain(fills)
        .chain([line(run(1), 42, filled(run(1), 9, "orphan", 50_011_000))])
        .collect();
        let costed = costed(&today(&lines.join("\n")), &BTreeSet::new());
        let refit = prior.refit(costed.fills());
        let name = ModelName::new("by_name").unwrap();
        let bytes = refit.encode_folding(&Folding {
            prior: prior.pin(CostKey::new(name.clone(), NonZeroU32::MIN)),
            session: day(6),
            runs: BTreeMap::from([(day(6), BTreeSet::from([run(1)]))]),
        });
        let pin = CostPin::of(
            CostKey::new(name.clone(), NonZeroU32::new(2).unwrap()),
            &bytes,
        );
        let opened = CostModel::open(&pin, &bytes).unwrap();
        assert_eq!(opened, refit);
        // Student-t scaled standard error for 20 fills (df = 19) and 60 fills (df = 59), rounded up.
        assert_eq!(
            (floor(&prior).millionths(), floor(&opened).millionths()),
            (237, 133)
        );
        let prior_pin = prior.pin(CostKey::new(name, NonZeroU32::MIN));
        let reach = Reach::Refitted { session: day(5) };
        let refitted = CostModelRefitted::new(
            prior_pin,
            pin.clone(),
            reach,
            BTreeSet::from([day(2)]),
            &opened,
            &costed,
        );
        assert_eq!(refitted.refit(), &pin);
        let journaled = serde_json::to_value(&refitted).unwrap();
        assert_eq!(journaled["costed"], 40);
        assert_eq!(journaled["absent"], serde_json::json!(["2026-10-02"]));
        assert_eq!(
            journaled["reach"],
            serde_json::json!({"since": "refitted", "session": "2026-10-05"})
        );
        assert_eq!(
            journaled["runs"],
            serde_json::json!({"2026-10-06": ["00000000-0000-0000-0000-000000000001"]})
        );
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
                {"key": "name", "symbol": "AAA", "fills": 60, "read": "measured", "point": 2_000, "error": 133}
            ])
        );
        assert_eq!(
            journaled["impact"],
            serde_json::json!({"unfitted": {"cause": "no_live_fills"}})
        );
        assert_eq!(
            serde_json::from_value::<CostModelRefitted>(journaled.clone()).unwrap(),
            refitted
        );
        // A record journaled before impact was reads unfitted and writes no impact back.
        let mut predated = journaled;
        predated.as_object_mut().unwrap().remove("impact");
        let predated = serde_json::from_value::<CostModelRefitted>(predated).unwrap();
        assert_eq!(predated.impact(), Impact::default());
        assert!(
            serde_json::to_value(&predated)
                .unwrap()
                .get("impact")
                .is_none()
        );
    }

    /// An untyped line of an already-folded run is not counted unreadable while a torn line still is, and an empty
    /// intervening session slice leaves the current session's admitted entries intact.
    #[test]
    fn test_costed_ignores_folded_untyped_lines_and_preserves_entries_across_empty_slices() {
        let untyped = serde_json::json!({
            "schema_version": 1,
            "run_id": run(1),
            "sequence": 2,
            "timestamp": "2026-10-04T14:00:00Z",
            "event_type": "order_filled",
            "payload": {"unexpected": true},
        })
        .to_string();
        let first_slice = read(&[entry("AAA"), untyped, "not json".to_string()].join("\n"));
        let exit_slice = read(
            &[
                line(run(2), 1, submitted(run(2), 0, "AAA", touch())),
                line(run(2), 2, filled(run(2), 0, "fill-0", 50_011_000)),
            ]
            .join("\n"),
        );
        let sessions = [
            (day(4), first_slice),
            (day(5), Vec::new()),
            (day(4), exit_slice),
        ];

        let expected_fill = [CostedFill::new(
            symbol("AAA"),
            Spread::from_ticks(20_000),
            per_share(1_000),
        )];
        let folded_read = costed(&sessions, &BTreeSet::from([run(1)]));
        assert_eq!(folded_read.fills(), expected_fill);
        assert_eq!(
            folded_read
                .uncosted()
                .counts()
                .iter()
                .map(|(cause, count)| (*cause, count.get()))
                .collect::<Vec<_>>(),
            [(Uncosted::Torn, 1)]
        );

        let unfolded_read = costed(&sessions, &BTreeSet::new());
        assert_eq!(unfolded_read.fills(), expected_fill);
        assert_eq!(
            unfolded_read
                .uncosted()
                .counts()
                .iter()
                .map(|(cause, count)| (*cause, count.get()))
                .collect::<Vec<_>>(),
            [(Uncosted::Unreadable, 1), (Uncosted::Torn, 1)]
        );
    }
}
