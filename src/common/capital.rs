//! The account's capital: the flows Alpaca reports, the founders' attribution of each, and the unit ledger folded from
//! them and the equity observed at each close. Trading moves the price per unit; flows move the count.
//! The attribution file's format lives here and its contents never in git.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::common::book::Cash;
use crate::common::journal::{Observation, ReadLine};
use crate::common::market::{PRICE_SCALE, SHARE_SCALE};
use crate::common::time::calendar::TradingCalendar;
use crate::common::time::{SessionDate, SessionRange};

/// Millionths of a unit in a `Units`, so issuance rounds to a millionth of a unit and every sum of units is exact.
pub const UNIT_SCALE: i128 = 1_000_000;

/// Dollars a unit is worth at inception; a convention, since only ratios of the price per unit carry meaning.
pub const BASE_NAV_DOLLARS: i128 = 100;

/// `Cash` units in a dollar.
const CASH_PER_DOLLAR: i128 = PRICE_SCALE as i128 * SHARE_SCALE as i128;

/// The id Alpaca gives an account activity, which names a flow in the attribution file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct FlowId(String);

/// Why a flow id was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum FlowIdRefusal {
    #[error("a flow id is empty")]
    Empty,
}

/// The kind of an external flow, as Alpaca's activity type names it.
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
pub enum FlowKind {
    /// A cash deposit from a bank, `CSD`.
    #[serde(rename = "CSD")]
    #[strum(serialize = "CSD")]
    Deposit,
    /// A cash withdrawal to a bank, `CSW`.
    #[serde(rename = "CSW")]
    #[strum(serialize = "CSW")]
    Withdrawal,
    /// Cash journaled between accounts on Alpaca's books, either way, `JNLC`.
    #[serde(rename = "JNLC")]
    #[strum(serialize = "JNLC")]
    Journal,
}

/// One external flow of cash into or out of the account, signed: positive in, negative out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "CapitalFlowFields")]
pub struct CapitalFlow {
    id: FlowId,
    kind: FlowKind,
    /// The day Alpaca dates the flow, which need not trade.
    date: SessionDate,
    amount: Cash,
}

#[derive(Deserialize)]
struct CapitalFlowFields {
    id: FlowId,
    kind: FlowKind,
    date: SessionDate,
    amount: Cash,
}

/// Why a flow was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum FlowRefusal {
    /// An amount whose sign the kind forbids, or zero, which moves nothing.
    #[error("a {kind} of {amount:?} has the wrong sign")]
    Sign { kind: FlowKind, amount: Cash },
}

/// One founder, as the attribution file names them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Founder(String);

/// Why a founder's name was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum FounderRefusal {
    /// Empty, longer than 64 bytes, or holding anything but lowercase letters, digits, `.`, `-` and `_`.
    #[error("`{raw}` is not a founder's name")]
    Malformed { raw: String },
}

/// The session the founders recorded as inception, or that they have recorded none yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Inception {
    Unset,
    Set(SessionDate),
}

/// The founders' attribution file: who each flow belongs to, and inception once it is recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attribution {
    inception: Inception,
    founders: BTreeMap<FlowId, Founder>,
}

/// Why the attribution file was refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum AttributionRefusal {
    #[error("the attribution file does not read: {reason}")]
    Unreadable { reason: String },
    #[error("inception `{raw}` is not a bare date")]
    InceptionNotADate { raw: String },
    #[error("{0}")]
    FlowId(FlowIdRefusal),
    #[error("{0}")]
    Founder(FounderRefusal),
    #[error("flow {id:?} is attributed twice")]
    AttributedTwice { id: FlowId },
}

/// A flow with the founder it belongs to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributedFlow {
    flow: CapitalFlow,
    founder: Founder,
}

/// The flows and attributions that did not match: both lists, so one refusal names every mismatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{} flows unattributed and {} attributions naming no flow", .unattributed.len(), .unknown.len())]
pub struct Unmatched {
    /// Flows Alpaca reports that the file attributes to no one.
    unattributed: Vec<FlowId>,
    /// Ids the file attributes that Alpaca reports no flow under.
    unknown: Vec<FlowId>,
}

/// A count of units, in millionths of a unit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Units(i128);

/// One session of the unit ledger. The price per unit is `equity / units`, derived rather than stored, so the two can
/// never disagree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NavRow {
    session: SessionDate,
    /// The account's equity at the session's close, flows included.
    equity: Cash,
    /// The flows that landed on the session, net; at inception, the flows that landed on inception itself.
    net_flow: Cash,
    /// Units outstanding at the close, after the session's flows were issued or redeemed.
    units: Units,
}

/// The ledger: before inception only the flows, after it every session's row and each founder's units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ledger {
    Listed { flows: Vec<AttributedFlow> },
    Folded(Folded),
}

/// The unit ledger from inception through the session it was folded to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Folded {
    inception: SessionDate,
    rows: Vec<NavRow>,
    holdings: BTreeMap<Founder, Units>,
}

/// Why the unit ledger could not be folded; each names the session and the numbers that refused it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum LedgerRefusal {
    /// The calendar does not reach every day the fold reads, so a missing session could pass for a holiday.
    #[error("the calendar does not cover {first} through {last}")]
    CalendarShort {
        first: SessionDate,
        last: SessionDate,
    },
    #[error("inception {inception} is not a trading day")]
    InceptionNotATradingDay { inception: SessionDate },
    /// A trading day from inception on with no equity observed, which the fold will not chain across.
    #[error("no equity was observed for {session}")]
    EquityMissing { session: SessionDate },
    #[error("equity at inception {session} is {equity:?}, not positive")]
    EquityNotPositive { session: SessionDate, equity: Cash },
    #[error("{founder:?} withdrew {net:?} more than they deposited before inception")]
    NegativeContribution { founder: Founder, net: Cash },
    #[error("the flows before inception net to {total:?}, not positive")]
    NoContributions { total: Cash },
    /// A flow when nothing is left of the equity once the session's flows are taken out, so no price per unit exists.
    #[error("{session}'s equity {equity:?} less its flows {net_flow:?} is not positive")]
    NoEquityBeforeFlow {
        session: SessionDate,
        equity: Cash,
        net_flow: Cash,
    },
    #[error("a flow on {session} found no units outstanding to price it against")]
    NoUnitsOutstanding { session: SessionDate },
    #[error("{founder:?} redeemed past their units on {session}, leaving {units:?}")]
    Overdrawn {
        founder: Founder,
        session: SessionDate,
        units: Units,
    },
}

/// Why a session's books were not kept, as journaled; a run that journals one fails, which raises the host's alarm.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum BooksRefusal {
    #[error("the account's equity was not read: {cause}")]
    EquityUnread { cause: String },
    #[error("the account's flows were not read: {cause}")]
    FlowsUnread { cause: String },
    #[error("the attribution file was not read: {cause}")]
    AttributionUnread { cause: String },
    #[error("{0}")]
    Attribution(AttributionRefusal),
    #[error("{0}")]
    Unmatched(Unmatched),
    #[error("the journal of {session} did not read: {cause}")]
    JournalUnread { session: SessionDate, cause: String },
    #[error("{0}")]
    Ledger(LedgerRefusal),
}

/// The account's equity observed at a session's close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EquityObserved {
    session: SessionDate,
    equity: Cash,
}

/// Every external flow Alpaca reported for the account when read, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapitalFlowsRead {
    flows: Vec<CapitalFlow>,
}

/// The unit ledger's row for the session it was folded through, and each founder's units then.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerFolded {
    inception: SessionDate,
    row: NavRow,
    holdings: BTreeMap<Founder, Units>,
}

/// A session whose books were not kept, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRefused {
    session: SessionDate,
    cause: BooksRefusal,
}

impl FlowId {
    pub fn new(raw: String) -> Result<Self, FlowIdRefusal> {
        todo!()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for FlowId {
    type Error = FlowIdRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(raw)
    }
}

impl From<FlowId> for String {
    fn from(id: FlowId) -> Self {
        id.0
    }
}

impl CapitalFlow {
    pub fn new(
        id: FlowId,
        kind: FlowKind,
        date: SessionDate,
        amount: Cash,
    ) -> Result<Self, FlowRefusal> {
        todo!()
    }

    pub fn id(&self) -> &FlowId {
        &self.id
    }

    pub fn kind(&self) -> FlowKind {
        self.kind
    }

    pub fn date(&self) -> SessionDate {
        self.date
    }

    pub fn amount(&self) -> Cash {
        self.amount
    }
}

impl TryFrom<CapitalFlowFields> for CapitalFlow {
    type Error = FlowRefusal;

    fn try_from(fields: CapitalFlowFields) -> Result<Self, Self::Error> {
        Self::new(fields.id, fields.kind, fields.date, fields.amount)
    }
}

impl Founder {
    pub fn new(raw: String) -> Result<Self, FounderRefusal> {
        todo!()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Founder {
    type Error = FounderRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::new(raw)
    }
}

impl From<Founder> for String {
    fn from(founder: Founder) -> Self {
        founder.0
    }
}

impl Attribution {
    /// Reads the attribution file's TOML: an optional bare-date `inception` and one `[[flow]]` per attributed flow,
    /// each naming its `id` and `founder`; any other key is refused.
    pub fn parse(text: &str) -> Result<Self, AttributionRefusal> {
        todo!()
    }

    pub fn inception(&self) -> Inception {
        self.inception
    }

    /// Matches every flow to its founder, refused with every mismatch when a flow is unattributed or an attribution
    /// names no flow.
    pub fn attribute(&self, flows: &[CapitalFlow]) -> Result<Vec<AttributedFlow>, Unmatched> {
        todo!()
    }
}

impl AttributedFlow {
    pub fn flow(&self) -> &CapitalFlow {
        &self.flow
    }

    pub fn founder(&self) -> &Founder {
        &self.founder
    }
}

impl Unmatched {
    pub fn unattributed(&self) -> &[FlowId] {
        &self.unattributed
    }

    pub fn unknown(&self) -> &[FlowId] {
        &self.unknown
    }
}

impl Units {
    pub fn from_millionths(millionths: i128) -> Self {
        Self(millionths)
    }

    pub fn millionths(self) -> i128 {
        self.0
    }
}

impl TryFrom<String> for Units {
    type Error = std::num::ParseIntError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        raw.parse().map(Self)
    }
}

impl From<Units> for String {
    fn from(units: Units) -> Self {
        units.0.to_string()
    }
}

impl NavRow {
    pub fn session(&self) -> SessionDate {
        self.session
    }

    pub fn equity(&self) -> Cash {
        self.equity
    }

    pub fn net_flow(&self) -> Cash {
        self.net_flow
    }

    pub fn units(&self) -> Units {
        self.units
    }

    /// The price per unit in dollars, for presentation only; `None` once every unit is redeemed.
    pub fn nav_per_unit(&self) -> Option<f64> {
        todo!()
    }
}

impl Folded {
    pub fn inception(&self) -> SessionDate {
        self.inception
    }

    /// Every session from inception, oldest first, inception's row first.
    pub fn rows(&self) -> &[NavRow] {
        &self.rows
    }

    pub fn holdings(&self) -> &BTreeMap<Founder, Units> {
        &self.holdings
    }
}

/// The unit ledger of `flows` through `through`, recomputed whole from inception so a corrected equity heals every
/// session after it. A flow dated on a day that does not trade lands on the next that does; flows landing on or before
/// inception open the ledger pro rata to each founder's net deposits, and each later flow issues or redeems units at its
/// session's price per unit before the flows.
pub fn fold(
    flows: &[AttributedFlow],
    inception: Inception,
    equity: &BTreeMap<SessionDate, Cash>,
    calendar: &TradingCalendar,
    through: SessionDate,
) -> Result<Ledger, LedgerRefusal> {
    todo!()
}

/// The equity the last `equity_observed` line of a session's journal holds, which a later run of the session replaces.
pub fn observed_equity(lines: &[ReadLine]) -> Option<Cash> {
    todo!()
}

impl EquityObserved {
    pub fn new(session: SessionDate, equity: Cash) -> Self {
        Self { session, equity }
    }

    pub fn equity(&self) -> Cash {
        self.equity
    }
}

impl CapitalFlowsRead {
    pub fn new(flows: Vec<CapitalFlow>) -> Self {
        Self { flows }
    }
}

impl LedgerFolded {
    /// The last row of `folded` and its holdings.
    pub fn of(folded: &Folded) -> Self {
        todo!()
    }
}

impl LedgerRefused {
    pub fn new(session: SessionDate, cause: BooksRefusal) -> Self {
        Self { session, cause }
    }
}
