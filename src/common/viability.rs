//! The trading half of the viability equation in one place, each term a type with its producer named: the floor the
//! cost model's error sets, the threshold admissions cleared, the admitted trades and the net per session against the
//! iso-line. The economics half's inputs (fees, hurdle, data costs, capital) live in the launch Doc, not here.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use strum::IntoEnumIterator;

use chrono::{DateTime, Utc};

use crate::common::book::{Cash, Fill, ValuationRefusal};
use crate::common::cost::PerShare;
use crate::common::cost::admission::DeltaRefusal;
use crate::common::cost::admission::{Admitted, Threshold};
use crate::common::cost::fees::{ChargeRefusal, ChargeRefusalKind, FeeRegime, Liquidity};
use crate::common::cost::impact::{Impact, ImpactTerm, leg_cost};
use crate::common::couplings::CouplingsReading;
use crate::common::journal::{Newest, Observation, ReadLine, observations};
use crate::common::laboratory::sharpe::DAILY_RETURN_TARGET_HUNDREDTHS;
use crate::common::market::{DollarVolume, Shares, Symbol};
use crate::common::monoid::{Monoid, Tally};
use crate::common::solver::Relaxation;
use crate::common::strategy::{LicensedRecord, Paper, Unlicensed};
use crate::common::time::SessionDate;

/// The least and greatest floor among the candidates a session priced; producer: `PricedCost::floor`, the cost model's
/// error per share. Impact's error is excluded, since it depends on a leg's size and a refused candidate is tallied
/// without one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FloorSpan {
    least: PerShare,
    most: PerShare,
    candidates: NonZeroU64,
}

impl FloorSpan {
    pub fn of(floor: PerShare) -> Self {
        Self {
            least: floor,
            most: floor,
            candidates: NonZeroU64::MIN,
        }
    }

    pub fn least(self) -> PerShare {
        self.least
    }

    pub fn most(self) -> PerShare {
        self.most
    }

    pub fn candidates(self) -> NonZeroU64 {
        self.candidates
    }

    fn widen(self, other: Self) -> Self {
        Self {
            least: self.least.min(other.least),
            most: self.most.max(other.most),
            candidates: self.candidates.saturating_add(other.candidates.get()),
        }
    }
}

/// `amount` a share on `shares` with no impact, exact in `Cash` units: the one leg sum, charged unfitted.
pub(crate) fn per_share_times(amount: PerShare, shares: Shares) -> Cash {
    leg_cost(amount, shares, Impact::default(), ImpactTerm::Point)
}

/// What a session's decisions priced and admitted, folded decision by decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViabilityTally {
    /// `None` until a candidate is priced.
    floor: Option<FloorSpan>,
    /// The loosest bar an admission cleared; producer: `Admitted::bar`. `None` until one is admitted.
    threshold: Option<Threshold>,
    /// Producer: each `Decided::enter` the live decide made; a held entry is not counted again.
    admitted: u64,
    /// The admitted entries' net per share on their shares less the impact their pricing model charges at that size.
    expected: Cash,
}

impl ViabilityTally {
    /// A candidate priced and refused at its floor.
    pub fn priced(floor: PerShare) -> Self {
        Self {
            floor: Some(FloorSpan::of(floor)),
            ..Self::default()
        }
    }

    /// A candidate admitted and entered at `shares`, its expected net charged the impact a licence charges its leg.
    pub fn admitted(admitted: &Admitted, shares: Shares) -> Self {
        let impact = admitted.expected().impact();
        // The leg's net is its edge less its cost, the negated cost of its negated net per share.
        let cost = leg_cost(admitted.net().negated(), shares, impact, ImpactTerm::Point);
        Self {
            floor: Some(FloorSpan::of(admitted.floor())),
            threshold: Some(admitted.bar()),
            admitted: 1,
            expected: Cash::from_units(-cost.units()),
        }
    }

    pub fn floor(&self) -> Option<FloorSpan> {
        self.floor
    }

    pub fn threshold(&self) -> Option<Threshold> {
        self.threshold
    }

    pub fn admitted_count(&self) -> u64 {
        self.admitted
    }

    pub fn expected(&self) -> Cash {
        self.expected
    }
}

impl Monoid for ViabilityTally {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        let floor = match (self.floor, other.floor) {
            (Some(left), Some(right)) => Some(left.widen(right)),
            (Some(span), None) | (None, Some(span)) => Some(span),
            (None, None) => None,
        };
        let threshold = match (self.threshold, other.threshold) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (Some(bar), None) | (None, Some(bar)) => Some(bar),
            (None, None) => None,
        };
        Self {
            floor,
            threshold,
            admitted: self.admitted.saturating_add(other.admitted),
            expected: Cash::from_units(self.expected.units() + other.expected.units()),
        }
    }
}

/// The fees a session's fills would have paid under the cost model's regime, priced per fill since the paper account
/// charges none, with the fills the regime refused to price counted by why.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModeledFees {
    total: Cash,
    unpriced: Tally<ChargeRefusalKind>,
}

impl ModeledFees {
    /// One fill of `shares` charged `fee` a share, or refused its price; a rebate is not credited.
    pub fn of(fee: Result<PerShare, ChargeRefusal>, shares: Shares) -> Self {
        match fee {
            Ok(fee) => Self {
                total: per_share_times(fee.max(PerShare::ZERO), shares),
                unpriced: Tally::default(),
            },
            Err(refusal) => Self {
                total: Cash::default(),
                unpriced: Tally::of(ChargeRefusalKind::from(refusal)),
            },
        }
    }

    /// Every fill of `fills` priced under `regime` as removing liquidity, which holds only while every live order
    /// crosses.
    pub fn of_fills(regime: &FeeRegime, fills: &[Fill]) -> Self {
        fills
            .iter()
            .map(|fill| {
                Self::of(
                    regime.per_share(Liquidity::Removing, fill.side(), fill.price()),
                    fill.shares(),
                )
            })
            .fold(Self::empty(), Self::combine)
    }

    pub fn total(&self) -> Cash {
        self.total
    }

    pub fn unpriced(&self) -> &Tally<ChargeRefusalKind> {
        &self.unpriced
    }
}

impl Monoid for ModeledFees {
    fn empty() -> Self {
        Self::default()
    }

    fn combine(self, other: Self) -> Self {
        Self {
            total: Cash::from_units(self.total.units() + other.total.units()),
            unpriced: self.unpriced.combine(other.unpriced),
        }
    }
}

/// Where a session's fees came from: modeled on the paper account, which charges none, or unmeasured on a live
/// account until its charges are read off it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fees {
    Modeled(ModeledFees),
    Unmeasured(FeesUnmeasured),
}

/// Why a session's fees were not measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "cause", rename_all = "snake_case")]
pub enum FeesUnmeasured {
    /// The live account charges fees, and the trader does not yet read them off its activities.
    LiveChargesUnread,
}

impl Fees {
    /// The fees of `fills` on the account `paper` attests, or a live account's when it attests none: the cost model's
    /// `regime` modeled on paper, unmeasured on a live account.
    pub fn of_account(paper: Option<Paper>, regime: &FeeRegime, fills: &[Fill]) -> Self {
        match paper {
            Some(_) => Self::Modeled(ModeledFees::of_fills(regime, fills)),
            None => Self::Unmeasured(FeesUnmeasured::LiveChargesUnread),
        }
    }

    /// The fees' total, `None` when they were not measured.
    fn total(&self) -> Option<Cash> {
        match self {
            Self::Modeled(modeled) => Some(modeled.total),
            Self::Unmeasured(_) => None,
        }
    }
}

/// The line of equal net per session: trades a session times net per trade equals the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct IsoLine {
    target: Cash,
    trade_size: DollarVolume,
}

/// Why an iso-line was refused, with the input that refused it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IsoLineRefusal {
    #[error("a target of {} units is not positive", .target.units())]
    NoTarget { target: Cash },
    #[error("a trade size of nothing earns nothing")]
    NoTradeSize,
}

/// How many trades at a session's net per trade reach the target, or why none do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reach {
    Trades(u64),
    Never { net_per_trade: Cash },
}

impl IsoLine {
    pub fn new(target: Cash, trade_size: DollarVolume) -> Result<Self, IsoLineRefusal> {
        if target.units() <= 0 {
            return Err(IsoLineRefusal::NoTarget { target });
        }
        if trade_size.units() == 0 {
            return Err(IsoLineRefusal::NoTradeSize);
        }
        Ok(Self { target, trade_size })
    }

    /// The line whose target is `DAILY_RETURN_TARGET_HUNDREDTHS` of `capital`, rounded up.
    pub fn of_capital(capital: Cash, trade_size: DollarVolume) -> Result<Self, IsoLineRefusal> {
        let scaled = capital.units() * i128::from(DAILY_RETURN_TARGET_HUNDREDTHS);
        Self::new(
            Cash::from_units(-(-scaled).div_euclid(1_000_000)),
            trade_size,
        )
    }

    pub fn target(&self) -> Cash {
        self.target
    }

    pub fn trade_size(&self) -> DollarVolume {
        self.trade_size
    }

    /// What each of `trades` must net, in hundredths of a basis point of the trade size, rounded up and saturating.
    pub fn required(&self, trades: NonZeroU64) -> u64 {
        let target = u128::try_from(self.target.units()).expect("a target is positive");
        let over = self
            .trade_size
            .units()
            .saturating_mul(u128::from(trades.get()));
        u64::try_from(target.saturating_mul(1_000_000).div_ceil(over)).unwrap_or(u64::MAX)
    }

    /// The trades at `net_per_trade` that reach the target, rounded up and saturating; never at a net of nothing.
    pub fn reach(&self, net_per_trade: Cash) -> Reach {
        match u128::try_from(net_per_trade.units()) {
            Ok(net) if net > 0 => {
                let target = u128::try_from(self.target.units()).expect("a target is positive");
                Reach::Trades(u64::try_from(target.div_ceil(net)).unwrap_or(u64::MAX))
            }
            Ok(_) | Err(_) => Reach::Never { net_per_trade },
        }
    }
}

/// A participation cap in parts per million of a name's volume, from one part to all of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32")]
pub struct Participation(u32);

impl TryFrom<u32> for Participation {
    type Error = ParticipationRefusal;

    fn try_from(parts: u32) -> Result<Self, Self::Error> {
        Self::new(parts)
    }
}

/// A participation past the whole volume, with the parts offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{parts} parts per million is not between one and a million")]
pub struct ParticipationRefusal {
    parts: u32,
}

impl Participation {
    pub fn new(parts: u32) -> Result<Self, ParticipationRefusal> {
        match (1..=1_000_000).contains(&parts) {
            true => Ok(Self(parts)),
            false => Err(ParticipationRefusal { parts }),
        }
    }
}

/// What a session could have traded per name under a participation cap; a typed input a later slice measures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capacity {
    participation: Participation,
    per_name: BTreeMap<Symbol, DollarVolume>,
}

impl Capacity {
    pub fn new(participation: Participation, per_name: BTreeMap<Symbol, DollarVolume>) -> Self {
        Self {
            participation,
            per_name,
        }
    }
}

/// The book's worth at the end of a session less at the open, or why the book could not be valued then.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Gross {
    Valued(Cash),
    Unvalued(ValuationRefusal),
}

/// How much of a session a reading's tally covers; its gross and fees always cover the whole session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Coverage {
    Session,
    /// The run resumed at this instant, so admissions before it are not in the tally.
    ResumedAt(DateTime<Utc>),
}

/// Where a run read its coverage: the day's journal, this host's journal alone when the shipped copies were not
/// listed, or the broker's fills when no journal read, each with why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverageSource {
    Journal,
    LocalOnly { listing_unread: String },
    Fills { journal_unread: String },
}

/// A run's coverage and where it was read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoverageRead {
    coverage: Coverage,
    source: CoverageSource,
}

impl CoverageRead {
    pub fn new(coverage: Coverage, source: CoverageSource) -> Self {
        Self { coverage, source }
    }
}

/// One session's viability reading, journaled at its close or its halt; its net and reach are written for a reader
/// and derived again when read back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "ViabilityWritten")]
pub struct ViabilityRead {
    session: SessionDate,
    tally: ViabilityTally,
    coverage: CoverageRead,
    gross: Gross,
    fees: Fees,
    iso_line: IsoLine,
    /// `None` until capacity is measured.
    capacity: Option<Capacity>,
}

/// A reading as journaled, with the net and reach it derives.
#[derive(Serialize)]
struct ViabilityWritten {
    session: SessionDate,
    tally: ViabilityTally,
    coverage: CoverageRead,
    gross: Gross,
    fees: Fees,
    net: Option<Cash>,
    iso_line: IsoLine,
    reach: Option<Reach>,
    capacity: Option<Capacity>,
}

impl From<ViabilityRead> for ViabilityWritten {
    fn from(reading: ViabilityRead) -> Self {
        let (net, reach) = (reading.net(), reading.reach());
        Self {
            session: reading.session,
            tally: reading.tally,
            coverage: reading.coverage,
            gross: reading.gross,
            fees: reading.fees,
            net,
            iso_line: reading.iso_line,
            reach,
            capacity: reading.capacity,
        }
    }
}

impl ViabilityRead {
    pub fn new(
        session: SessionDate,
        tally: ViabilityTally,
        coverage: CoverageRead,
        gross: Gross,
        fees: Fees,
        iso_line: IsoLine,
        capacity: Option<Capacity>,
    ) -> Self {
        Self {
            session,
            tally,
            coverage,
            gross,
            fees,
            iso_line,
            capacity,
        }
    }

    pub fn tally(&self) -> &ViabilityTally {
        &self.tally
    }

    /// Trading gross: the opening book with every fill since the open, valued at the end less at the open, so cash
    /// that moves without a fill (a transfer, a broker-billed fee, a borrow charge) is not in it.
    pub fn gross(&self) -> &Gross {
        &self.gross
    }

    pub fn coverage(&self) -> Coverage {
        self.coverage.coverage
    }

    /// The gross less the fees, the net per session the target is read against; `None` when the gross is unvalued or
    /// the fees unmeasured.
    pub fn net(&self) -> Option<Cash> {
        match &self.gross {
            Gross::Valued(gross) => self
                .fees
                .total()
                .map(|fees| Cash::from_units(gross.units() - fees.units())),
            Gross::Unvalued(_) => None,
        }
    }

    /// The trades at the session's net per admitted trade that reach the target; `None` when nothing was admitted, the
    /// net is unvalued, or the tally covers only a resumed run.
    pub fn reach(&self) -> Option<Reach> {
        let admitted = match self.coverage.coverage {
            Coverage::Session => self.tally.admitted,
            Coverage::ResumedAt(_) => return None,
        };
        self.net().filter(|_| admitted > 0).map(|net| {
            self.iso_line.reach(Cash::from_units(
                net.units().div_euclid(i128::from(admitted)),
            ))
        })
    }
}

/// A mechanism a losing session can name as what it missed, counted from the session's journal.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum LossCause {
    /// A decision whose couplings fell back to declared, so its risk was not priced.
    CouplingsFallback,
    /// A solve whose relaxation hit its sweep cap short of a fixed point.
    RelaxationCapped,
    /// A fill no run followed from a decision, which carries no cost, counted by the session its fill is in; a fill first
    /// sorted uncosted by a later session's refit is counted by no session's record.
    FillUncosted,
    /// A decision whose first solve's delta, the one it wanted, had a summed net inside its legs' floors in quadrature;
    /// a decision refused otherwise first and inside its floor only on the held re-solve is not counted.
    RefusedInsideFloor,
}

/// Why a session's loss was or was not attributed, derived from its net and its causes' counts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, strum::EnumDiscriminants)]
#[serde(rename_all = "snake_case", tag = "kind")]
#[strum_discriminants(
    name(LossAttributionKind),
    vis(pub),
    derive(
        strum::Display,
        strum::EnumString,
        strum::IntoStaticStr,
        strum::EnumIter
    ),
    strum(serialize_all = "snake_case")
)]
pub enum LossAttribution {
    /// The session netted zero or more, so nothing is attributed.
    Won,
    /// No viability reading valued the session, so whether it lost is unknown.
    Unvalued,
    /// The session lost with every mechanism nominal, the reading that says the forecast or the market lost it.
    Nominal,
    /// The session lost with no cause counted, but `lines` of its journal did not read, any of which may have held one.
    Unread { lines: u64 },
    /// The session lost with each of `causes` counted at least once.
    Lost { causes: Vec<LossCause> },
}

/// What a session's journal counts of each cause a loss can name, beside its net; every cause is counted every
/// session, so the record's keys never change, and the attribution is derived from them rather than stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "LossWritten")]
pub struct LossAttributed {
    session: SessionDate,
    /// The net of the session's newest viability reading, `None` when none valued it.
    net: Option<Cash>,
    counts: BTreeMap<LossCause, u64>,
    /// The session's lines that did not read, any of which may have held a cause.
    unread: u64,
}

/// A loss record as journaled, with the attribution it derives.
#[derive(Serialize)]
struct LossWritten {
    session: SessionDate,
    net: Option<Cash>,
    counts: BTreeMap<LossCause, u64>,
    unread: u64,
    attribution: LossAttribution,
}

impl From<LossAttributed> for LossWritten {
    fn from(record: LossAttributed) -> Self {
        let attribution = record.attribution();
        Self {
            session: record.session,
            net: record.net,
            counts: record.counts,
            unread: record.unread,
            attribution,
        }
    }
}

impl LossAttributed {
    /// `session`'s causes counted from its journal `lines`: each journaled decision whose couplings fell back, whose
    /// relaxation capped or whose delta was refused inside its floor, and each uncosted fill filled in the session,
    /// beside the net of the viability reading newest by `Line::recency`, as the `losses` view orders. Counts what was
    /// journaled, so a decision journaled once and repeated unjournaled counts once.
    pub fn of(session: SessionDate, lines: &[ReadLine]) -> Self {
        let mut counts: BTreeMap<LossCause, u64> =
            LossCause::iter().map(|cause| (cause, 0)).collect();
        let mut count = |cause: LossCause| {
            *counts.entry(cause).or_default() += 1;
        };
        let mut viability: Newest<Box<ViabilityRead>> = Newest::default();
        let unread = observations(lines, |line, observation| match observation {
            Observation::TargetDecided(decided) => {
                match decided.couplings() {
                    Some(CouplingsReading::Fallback { .. }) => count(LossCause::CouplingsFallback),
                    Some(CouplingsReading::Declared | CouplingsReading::Priced { .. }) | None => {}
                }
                match decided.relaxation() {
                    Some(Relaxation::Capped { .. }) => count(LossCause::RelaxationCapped),
                    Some(Relaxation::Skipped | Relaxation::Converged { .. }) | None => {}
                }
                match decided.licensed_record().and_then(LicensedRecord::refusal) {
                    Some(Unlicensed::Refused(DeltaRefusal::InsideFloor { .. })) => {
                        count(LossCause::RefusedInsideFloor)
                    }
                    Some(
                        Unlicensed::Refused(
                            DeltaRefusal::Repeated { .. } | DeltaRefusal::BeyondRange,
                        )
                        | Unlicensed::Unwanted { .. }
                        | Unlicensed::Mixed,
                    )
                    | None => {}
                }
            }
            // A fill recovered from an earlier session is journaled today but cost nothing today.
            Observation::FillUncosted(uncosted)
                if SessionDate::at(uncosted.filled_at()) == session =>
            {
                count(LossCause::FillUncosted)
            }
            Observation::FillUncosted(_) => {}
            Observation::ViabilityRead(reading) => viability.offer(line, reading),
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
            | Observation::DecisionSkipped(_)
            | Observation::SessionOpened(_)
            | Observation::NamesWatched(_)
            | Observation::StreamSubscribed(_)
            | Observation::StreamResubscribed(_)
            | Observation::ArrivalBoundsDerived(_)
            | Observation::ArrivalLagRead(_)
            | Observation::BarBuilt(_)
            | Observation::MinuteAbandoned(_)
            | Observation::PlaybookUploaded(_)
            | Observation::ModelUploaded(_)
            | Observation::CostModelUploaded(_)
            | Observation::CostModelRefitted(_)
            | Observation::CostModelFollowed(_)
            | Observation::CostModelRefitRefused(_)
            | Observation::SessionHalted(_)
            | Observation::BookFlattened(_)
            | Observation::ReadsTallied(_)
            | Observation::HorizonsHeld(_)
            | Observation::ViabilityTallied(_)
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
            | Observation::LiveRecordRead(_)
            | Observation::SessionClosed(_)
            | Observation::PlaybookRead(_)
            | Observation::OrderSubmitted(_)
            | Observation::OrderFilled(_)
            | Observation::MarkoutRead(_)
            | Observation::LossAttributed(_) => {}
        });
        Self {
            session,
            net: viability.into_value().and_then(|reading| reading.net()),
            counts,
            unread: unread.len() as u64,
        }
    }

    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn net(&self) -> Option<Cash> {
        self.net
    }

    pub fn counts(&self) -> &BTreeMap<LossCause, u64> {
        &self.counts
    }

    pub fn unread(&self) -> u64 {
        self.unread
    }

    /// Nothing for a session that netted zero or more, the causes counted for one that lost, `Nominal` when it lost
    /// with none and every line read, `Unread` when it lost with none and some did not, and `Unvalued` without a net.
    pub fn attribution(&self) -> LossAttribution {
        match self.net {
            None => LossAttribution::Unvalued,
            Some(net) if net >= Cash::default() => LossAttribution::Won,
            Some(_) => {
                let causes: Vec<LossCause> = self
                    .counts
                    .iter()
                    .filter(|(_, count)| **count > 0)
                    .map(|(cause, _)| *cause)
                    .collect();
                match (causes.is_empty(), self.unread) {
                    (true, 0) => LossAttribution::Nominal,
                    (true, lines) => LossAttribution::Unread { lines },
                    (false, _) => LossAttribution::Lost { causes },
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::common::monoid::laws;

    fn cash(units: i128) -> Cash {
        Cash::from_units(units)
    }

    fn per_share(millionths: i64) -> PerShare {
        PerShare::from_millionths(millionths).unwrap()
    }

    /// Built field by field rather than through `combine`, so the law test does not lean on what it checks.
    fn any_tally() -> impl Strategy<Value = ViabilityTally> {
        (
            prop::option::of((0i64..10_000, 0i64..10_000, 1u64..100)),
            prop::option::of(-1_000i32..5_000),
            0u64..100,
            -1_000_000i128..1_000_000,
        )
            .prop_map(|(floor, threshold, admitted, expected)| ViabilityTally {
                floor: floor.map(|(low, high, candidates)| FloorSpan {
                    least: per_share(low.min(high)),
                    most: per_share(low.max(high)),
                    candidates: NonZeroU64::new(candidates).unwrap(),
                }),
                threshold: threshold.map(Threshold::from_hundredths),
                admitted,
                expected: cash(expected),
            })
    }

    proptest! {
        #[test]
        fn property_a_tally_is_a_commutative_monoid(
            first in any_tally(),
            second in any_tally(),
            third in any_tally(),
        ) {
            laws::check(first, second, third)?;
        }

        #[test]
        fn property_modeled_fees_are_a_commutative_monoid(
            fees in prop::collection::vec((prop::option::of(-100i64..10_000), 0u64..1_000_000_000), 3),
        ) {
            let [first, second, third] = [0, 1, 2].map(|index| {
                let (fee, shares) = fees[index];
                ModeledFees::of(
                    fee.map(per_share).ok_or(ChargeRefusal::CapBelowDollar { price: crate::common::market::Price::from_ticks(1).unwrap() }),
                    Shares::from_units(shares),
                )
            });
            laws::check(first, second, third)?;
        }
    }

    /// Each attribution's kind is spelled as its serde tag, which the `losses` view reads, and parses back.
    #[test]
    fn test_a_loss_attribution_kind_round_trips_as_its_serde_tag() {
        let kinds: Vec<&str> = LossAttributionKind::iter().map(Into::into).collect();
        assert_eq!(kinds, ["won", "unvalued", "nominal", "unread", "lost"]);
        let attributions = [
            LossAttribution::Won,
            LossAttribution::Unvalued,
            LossAttribution::Nominal,
            LossAttribution::Unread { lines: 3 },
            LossAttribution::Lost {
                causes: vec![LossCause::FillUncosted],
            },
        ];
        for attribution in attributions {
            let kind = LossAttributionKind::from(&attribution);
            assert_eq!(
                serde_json::to_value(&attribution).unwrap()["kind"],
                kind.to_string()
            );
            assert_eq!(kind.to_string().parse::<LossAttributionKind>(), Ok(kind));
        }
    }

    /// Two refusals at floors of 300 and 500 and an admission at 400 span 300 to 500 over three candidates, the threshold
    /// is the admission's bar, and nothing refused counts as admitted.
    #[test]
    fn test_a_tally_reads_the_floor_span_and_the_loosest_bar() {
        let tally = [
            ViabilityTally::priced(per_share(300)),
            ViabilityTally::priced(per_share(500)),
            ViabilityTally {
                floor: Some(FloorSpan::of(per_share(400))),
                threshold: Some(Threshold::from_hundredths(60)),
                admitted: 1,
                expected: cash(3_000_000),
            },
            ViabilityTally {
                floor: Some(FloorSpan::of(per_share(400))),
                threshold: Some(Threshold::from_hundredths(20)),
                admitted: 1,
                expected: cash(1_000_000),
            },
        ]
        .into_iter()
        .fold(ViabilityTally::empty(), Monoid::combine);
        let floor = tally.floor().unwrap();
        assert_eq!(
            (floor.least(), floor.most(), floor.candidates().get()),
            (per_share(300), per_share(500), 4)
        );
        assert_eq!(tally.threshold(), Some(Threshold::from_hundredths(20)));
        assert_eq!(
            (tally.admitted_count(), tally.expected()),
            (2, cash(4_000_000))
        );
    }

    /// Eight hundredths of a basis point of $20,000 is $16; at $500 a trade that is 320 basis points across the trades,
    /// so two trades need 160 each, and a net of $5 a trade takes four trades to pass $16.
    #[test]
    fn test_the_iso_line_reads_the_target_as_trades_or_net_per_trade() {
        let dollars = |whole: i128| whole * 1_000_000_000_000;
        let line = IsoLine::of_capital(
            cash(dollars(20_000)),
            DollarVolume::from_units(500 * 1_000_000_000_000),
        )
        .unwrap();
        assert_eq!(line.target(), cash(dollars(16)));
        assert_eq!(line.trade_size().units(), 500 * 1_000_000_000_000);
        assert_eq!(line.required(NonZeroU64::new(2).unwrap()), 16_000);
        assert_eq!(line.required(NonZeroU64::new(3).unwrap()), 10_667);
        assert_eq!(line.reach(cash(dollars(5))), Reach::Trades(4));
        assert_eq!(line.reach(cash(dollars(16))), Reach::Trades(1));
        assert_eq!(
            line.reach(cash(0)),
            Reach::Never {
                net_per_trade: cash(0)
            }
        );
        assert_eq!(
            IsoLine::new(cash(0), DollarVolume::from_units(1)),
            Err(IsoLineRefusal::NoTarget { target: cash(0) })
        );
        assert_eq!(
            IsoLine::new(cash(1), DollarVolume::from_units(0)),
            Err(IsoLineRefusal::NoTradeSize)
        );
    }

    /// A gross of 30 less modeled fees of 6 nets 24, which over two admitted trades is 12 a trade, two trades to a
    /// target of 20; with nothing admitted the reach is unmeasured.
    #[test]
    fn test_a_reading_nets_the_modeled_fees_and_reads_the_reach() {
        let line = IsoLine::new(cash(20), DollarVolume::from_units(100)).unwrap();
        let fees = Fees::Modeled(ModeledFees::of(Ok(per_share(3)), Shares::from_units(2)));
        let two = ViabilityTally {
            admitted: 2,
            ..ViabilityTally::default()
        };
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let reading = ViabilityRead::new(
            session,
            two,
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
            Gross::Valued(cash(30)),
            fees.clone(),
            line,
            None,
        );
        assert_eq!(
            (reading.net(), reading.reach()),
            (Some(cash(24)), Some(Reach::Trades(2)))
        );
        let none = ViabilityRead::new(
            session,
            ViabilityTally::default(),
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
            Gross::Valued(cash(30)),
            fees,
            line,
            None,
        );
        assert_eq!(none.reach(), None);
        let written = serde_json::to_string(&reading).unwrap();
        assert!(written.contains("\"modeled\""), "{written}");
        assert_eq!(
            serde_json::from_str::<ViabilityRead>(&written).unwrap(),
            reading
        );
    }

    /// A halted session whose book cannot be valued still journals what it admitted and the fees it paid, with no net
    /// and no reach, the unvalued name kept as the cause.
    #[test]
    fn test_an_unvalued_reading_keeps_its_tally_and_names_why() {
        let line = IsoLine::new(cash(20), DollarVolume::from_units(100)).unwrap();
        let one = ViabilityTally {
            admitted: 1,
            ..ViabilityTally::default()
        };
        let refusal = ValuationRefusal::Unpriced {
            symbol: Symbol::new("AAA").unwrap(),
        };
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let reading = ViabilityRead::new(
            session,
            one,
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
            Gross::Unvalued(refusal.clone()),
            Fees::Modeled(ModeledFees::of(Ok(per_share(3)), Shares::from_units(2))),
            line,
            None,
        );
        assert_eq!(
            (reading.gross(), reading.net(), reading.reach()),
            (&Gross::Unvalued(refusal), None, None)
        );
        assert_eq!(reading.tally().admitted_count(), 1);
        let written = serde_json::to_string(&reading).unwrap();
        assert!(written.contains("\"unvalued\""), "{written}");
        assert_eq!(
            serde_json::from_str::<ViabilityRead>(&written).unwrap(),
            reading
        );
    }

    /// A fill the regime refused counts under why it was refused, beside any priced fill's total.
    #[test]
    fn test_unpriced_fills_are_counted_by_refusal_kind() {
        let below = ChargeRefusal::CapBelowDollar {
            price: crate::common::market::Price::from_ticks(500_000).unwrap(),
        };
        let fees = [
            ModeledFees::of(Err(below), Shares::from_units(1)),
            ModeledFees::of(Err(below), Shares::from_units(1)),
            ModeledFees::of(Ok(per_share(3)), Shares::from_units(2)),
        ]
        .into_iter()
        .fold(ModeledFees::empty(), Monoid::combine);
        assert_eq!(fees.total(), cash(6));
        assert_eq!(
            fees.unpriced().counts(),
            &BTreeMap::from([(
                ChargeRefusalKind::CapBelowDollar,
                NonZeroU64::new(2).unwrap()
            )])
        );
        let written = serde_json::to_string(&fees).unwrap();
        assert!(written.contains("\"cap_below_dollar\":2"), "{written}");
    }

    /// A participation reads back only between one part and the whole volume, as `Participation::new` admits it.
    #[test]
    fn test_a_participation_reads_back_only_in_range() {
        assert_eq!(
            serde_json::from_str::<Participation>("250000").unwrap(),
            Participation::new(250_000).unwrap()
        );
        assert!(serde_json::from_str::<Participation>("0").is_err());
        assert!(serde_json::from_str::<Participation>("1000001").is_err());
    }

    /// A reading's net and reach are written for a reader but derived on reading back, so a written net that disagrees
    /// with its gross and fees is ignored.
    #[test]
    fn test_a_reading_derives_its_net_and_reach_from_what_it_stores() {
        let line = IsoLine::new(cash(20), DollarVolume::from_units(100)).unwrap();
        let two = ViabilityTally {
            admitted: 2,
            ..ViabilityTally::default()
        };
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let reading = ViabilityRead::new(
            session,
            two,
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
            Gross::Valued(cash(30)),
            Fees::Modeled(ModeledFees::of(Ok(per_share(3)), Shares::from_units(2))),
            line,
            None,
        );
        let mut written: serde_json::Value = serde_json::to_value(&reading).unwrap();
        assert_eq!(written["net"], serde_json::json!("24"));
        written["net"] = serde_json::json!("999");
        written["reach"] = serde_json::json!({"trades": 1});
        let read: ViabilityRead = serde_json::from_value(written).unwrap();
        assert_eq!(
            (read.net(), read.reach()),
            (Some(cash(24)), Some(Reach::Trades(2)))
        );
    }

    /// A resumed run's tally misses the admissions before it, so its reading has a net but no reach.
    #[test]
    fn test_a_resumed_reading_has_no_reach() {
        let line = IsoLine::new(cash(20), DollarVolume::from_units(100)).unwrap();
        let two = ViabilityTally {
            admitted: 2,
            ..ViabilityTally::default()
        };
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let reading = ViabilityRead::new(
            session,
            two,
            CoverageRead::new(
                Coverage::ResumedAt("2026-03-02T16:00:00Z".parse().unwrap()),
                CoverageSource::Journal,
            ),
            Gross::Valued(cash(30)),
            Fees::Modeled(ModeledFees::default()),
            line,
            None,
        );
        assert_eq!((reading.net(), reading.reach()), (Some(cash(30)), None));
    }

    /// Two shares bought and two sold at $10 under a levy of three millionths a share sold charge only the sell.
    #[test]
    fn test_modeled_fees_price_every_fill() {
        use crate::common::market::Price;
        let regime = FeeRegime::CommissionFree {
            regulatory: crate::common::cost::fees::RegulatoryFees::new(
                crate::common::market::Dollars::from_millionths(0),
                per_share(3),
            )
            .unwrap(),
        };
        let fill = |side, ticks| {
            Fill::new(
                "2026-03-02T15:00:00Z".parse().unwrap(),
                Symbol::new("AAA").unwrap(),
                side,
                Shares::whole(2).unwrap(),
                Price::from_ticks(ticks).unwrap(),
                DollarVolume::default(),
            )
            .unwrap()
        };
        let fees = ModeledFees::of_fills(
            &regime,
            &[
                fill(crate::common::book::Side::Buy, 10_000_000),
                fill(crate::common::book::Side::Sell, 10_000_000),
            ],
        );
        assert_eq!(fees.total(), cash(6_000_000));
    }

    /// The paper account's fees are the regime's model of its fills, and a live account's are unmeasured by cause.
    #[test]
    fn test_the_account_states_whether_fees_are_modeled() {
        use crate::common::market::Price;
        let regime = FeeRegime::CommissionFree {
            regulatory: crate::common::cost::fees::RegulatoryFees::new(
                crate::common::market::Dollars::from_millionths(0),
                per_share(3),
            )
            .unwrap(),
        };
        let sold = Fill::new(
            "2026-03-02T15:00:00Z".parse().unwrap(),
            Symbol::new("AAA").unwrap(),
            crate::common::book::Side::Sell,
            Shares::whole(2).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
            DollarVolume::default(),
        )
        .unwrap();
        assert_eq!(
            Fees::of_account(
                Some(Paper::attested()),
                &regime,
                std::slice::from_ref(&sold)
            )
            .total(),
            Some(cash(6_000_000))
        );
        assert_eq!(
            Fees::of_account(None, &regime, &[sold]),
            Fees::Unmeasured(FeesUnmeasured::LiveChargesUnread)
        );
    }

    /// A live account's reading keeps its gross and tally but has no net and so no reach, and journals the cause.
    #[test]
    fn test_unmeasured_fees_leave_the_net_unmeasured() {
        let line = IsoLine::new(cash(20), DollarVolume::from_units(100)).unwrap();
        let two = ViabilityTally {
            admitted: 2,
            ..ViabilityTally::default()
        };
        let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let reading = ViabilityRead::new(
            session,
            two,
            CoverageRead::new(Coverage::Session, CoverageSource::Journal),
            Gross::Valued(cash(30)),
            Fees::Unmeasured(FeesUnmeasured::LiveChargesUnread),
            line,
            None,
        );
        assert_eq!(
            (reading.gross(), reading.net(), reading.reach()),
            (&Gross::Valued(cash(30)), None, None)
        );
        let written = serde_json::to_value(&reading).unwrap();
        assert_eq!(
            (&written["fees"], &written["net"]),
            (
                &serde_json::json!({"unmeasured": {"cause": "live_charges_unread"}}),
                &serde_json::Value::Null
            )
        );
        assert_eq!(
            serde_json::from_value::<ViabilityRead>(written).unwrap(),
            reading
        );
    }

    /// A reading journaled before fees could be unmeasured still decodes, its modeled fees netted as before.
    #[test]
    fn test_a_reading_journaled_with_modeled_fees_still_decodes() {
        let journaled = r#"{"session":"2026-03-02","tally":{"floor":null,"threshold":null,"admitted":2,"expected":"0"},"coverage":{"coverage":"session","source":"journal"},"gross":{"valued":"30"},"fees":{"modeled":{"total":"6","unpriced":{}}},"net":"24","iso_line":{"target":"20","trade_size":"100"},"reach":{"trades":2},"capacity":null}"#;
        let reading: ViabilityRead = serde_json::from_str(journaled).unwrap();
        assert_eq!(
            (reading.net(), reading.reach()),
            (Some(cash(24)), Some(Reach::Trades(2)))
        );
    }
}
