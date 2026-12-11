//! The account's capital: the flows Alpaca reports, the founders' attribution of each, and the unit ledger folded from
//! them and the equity observed at each close. Trading moves the price per unit; flows move the count.
//! The attribution file's format lives here and its contents never in git.

use std::collections::{BTreeMap, BTreeSet};

use chrono::NaiveDate;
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

/// The attribution file as written.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttributionFile {
    inception: Option<toml::value::Datetime>,
    #[serde(default)]
    flow: Vec<AttributionEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttributionEntry {
    id: String,
    founder: String,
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
    /// The flows that landed on the session, net; zero at inception, whose units open from its equity.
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
    /// Two flows under one id, which the fold could neither sum nor choose between.
    #[error("flow {id:?} was reported twice")]
    ReportedTwice { id: FlowId },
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
    #[error("the calendar from inception was not read: {cause}")]
    CalendarUnread { cause: String },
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
        match raw.is_empty() {
            true => Err(FlowIdRefusal::Empty),
            false => Ok(Self(raw)),
        }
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
        let admitted = match kind {
            FlowKind::Deposit => amount.units() > 0,
            FlowKind::Withdrawal => amount.units() < 0,
            FlowKind::Journal => amount.units() != 0,
        };
        match admitted {
            true => Ok(Self {
                id,
                kind,
                date,
                amount,
            }),
            false => Err(FlowRefusal::Sign { kind, amount }),
        }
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
        let allowed =
            |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || b".-_".contains(&byte);
        match (1..=64).contains(&raw.len()) && raw.bytes().all(allowed) {
            true => Ok(Self(raw)),
            false => Err(FounderRefusal::Malformed { raw }),
        }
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
        let file: AttributionFile =
            toml::from_str(text).map_err(|error| AttributionRefusal::Unreadable {
                reason: error.to_string(),
            })?;
        let inception = match file.inception {
            None => Inception::Unset,
            Some(written) => {
                let refused = || AttributionRefusal::InceptionNotADate {
                    raw: written.to_string(),
                };
                match (written.date, written.time, written.offset) {
                    (Some(date), None, None) => NaiveDate::from_ymd_opt(
                        i32::from(date.year),
                        u32::from(date.month),
                        u32::from(date.day),
                    )
                    .map(|date| Inception::Set(SessionDate::from_date(date)))
                    .ok_or_else(refused)?,
                    (Some(_) | None, _, _) => return Err(refused()),
                }
            }
        };
        let mut founders = BTreeMap::new();
        for entry in file.flow {
            let id = FlowId::new(entry.id).map_err(AttributionRefusal::FlowId)?;
            let founder = Founder::new(entry.founder).map_err(AttributionRefusal::Founder)?;
            if founders.insert(id.clone(), founder).is_some() {
                return Err(AttributionRefusal::AttributedTwice { id });
            }
        }
        Ok(Self {
            inception,
            founders,
        })
    }

    pub fn inception(&self) -> Inception {
        self.inception
    }

    /// Matches every flow to its founder, refused with every mismatch when a flow is unattributed or an attribution
    /// names no flow.
    pub fn attribute(&self, flows: &[CapitalFlow]) -> Result<Vec<AttributedFlow>, Unmatched> {
        let reported: BTreeSet<&FlowId> = flows.iter().map(CapitalFlow::id).collect();
        let unknown: Vec<FlowId> = self
            .founders
            .keys()
            .filter(|id| !reported.contains(id))
            .cloned()
            .collect();
        let mut unattributed = Vec::new();
        let mut attributed = Vec::new();
        for flow in flows {
            match self.founders.get(flow.id()) {
                Some(founder) => attributed.push(AttributedFlow {
                    flow: flow.clone(),
                    founder: founder.clone(),
                }),
                None => unattributed.push(flow.id().clone()),
            }
        }
        match unattributed.is_empty() && unknown.is_empty() {
            true => Ok(attributed),
            false => Err(Unmatched {
                unattributed,
                unknown,
            }),
        }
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
    /// A row no fold produced, for tests of what reads rows.
    #[cfg(test)]
    pub(crate) fn new(session: SessionDate, equity: Cash, net_flow: Cash, units: Units) -> Self {
        Self {
            session,
            equity,
            net_flow,
            units,
        }
    }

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
        (self.units.0 != 0)
            .then(|| self.equity.dollars() / (self.units.0 as f64 / UNIT_SCALE as f64))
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
/// inception open the ledger pro rata to each founder's net deposits, each later flow issues or redeems units at its
/// session's price per unit before the flows, and a flow dated after `through` waits for a later fold.
pub fn fold(
    flows: &[AttributedFlow],
    inception: Inception,
    equity: &BTreeMap<SessionDate, Cash>,
    calendar: &TradingCalendar,
    through: SessionDate,
) -> Result<Ledger, LedgerRefusal> {
    let inception = match inception {
        Inception::Set(inception) if inception <= through => inception,
        Inception::Set(_) | Inception::Unset => {
            return Ok(Ledger::Listed {
                flows: flows.to_vec(),
            });
        }
    };
    let range = SessionRange::new(inception, through).expect("inception is on or before through");
    if !calendar.covers(range) {
        return Err(LedgerRefusal::CalendarShort {
            first: inception,
            last: through,
        });
    }
    if !calendar.is_trading_day(inception) {
        return Err(LedgerRefusal::InceptionNotATradingDay { inception });
    }
    // Keyed on session, then id, so no reordering of the input can change a sum, a rounding or the refusal named.
    let mut landed: BTreeMap<SessionDate, BTreeMap<&FlowId, &AttributedFlow>> = BTreeMap::new();
    let mut reported = BTreeSet::new();
    if let Some(flow) = flows.iter().find(|flow| !reported.insert(flow.flow.id())) {
        return Err(LedgerRefusal::ReportedTwice {
            id: flow.flow.id().clone(),
        });
    }
    for flow in flows.iter().filter(|flow| flow.flow.date <= through) {
        let date = flow.flow.date;
        let session = match (calendar.is_trading_day(date), date < inception) {
            (true, true | false) => date,
            (false, true) => inception,
            (false, false) => {
                calendar
                    .next_trading_day(date)
                    .ok_or(LedgerRefusal::CalendarShort {
                        first: inception,
                        last: date,
                    })?
            }
        };
        landed
            .entry(session)
            .or_default()
            .insert(flow.flow.id(), flow);
    }
    let observed = |session: SessionDate| {
        equity
            .get(&session)
            .copied()
            .ok_or(LedgerRefusal::EquityMissing { session })
    };
    let opening = observed(inception)?;
    if opening.units() <= 0 {
        return Err(LedgerRefusal::EquityNotPositive {
            session: inception,
            equity: opening,
        });
    }
    let mut deposits: BTreeMap<&Founder, i128> = BTreeMap::new();
    for flow in landed
        .range(..=inception)
        .flat_map(|(_, flows)| flows.values())
    {
        *deposits.entry(&flow.founder).or_default() += flow.flow.amount.units();
    }
    if let Some((founder, net)) = deposits.iter().find(|(_, net)| **net < 0) {
        return Err(LedgerRefusal::NegativeContribution {
            founder: (*founder).clone(),
            net: Cash::from_units(*net),
        });
    }
    let total: i128 = deposits.values().sum();
    if total <= 0 {
        return Err(LedgerRefusal::NoContributions {
            total: Cash::from_units(total),
        });
    }
    let units = rounded_quotient(
        opening.units() * UNIT_SCALE,
        BASE_NAV_DOLLARS * CASH_PER_DOLLAR,
    );
    let mut holdings = apportioned(units, &deposits);
    let mut rows = vec![NavRow {
        session: inception,
        equity: opening,
        net_flow: Cash::default(),
        units: Units(units),
    }];
    for session in calendar.trading_days_in_range(range).into_iter().skip(1) {
        let equity = observed(session)?;
        let outstanding = rows.last().expect("inception's row is first").units.0;
        let flows: Vec<&AttributedFlow> = landed
            .get(&session)
            .map(|flows| flows.values().copied().collect())
            .unwrap_or_default();
        let net_flow: i128 = flows.iter().map(|flow| flow.flow.amount.units()).sum();
        let issued = match flows.is_empty() {
            true => 0,
            false => issue(
                &flows,
                &mut holdings,
                session,
                equity,
                net_flow,
                outstanding,
            )?,
        };
        rows.push(NavRow {
            session,
            equity,
            net_flow: Cash::from_units(net_flow),
            units: Units(outstanding + issued),
        });
    }
    Ok(Ledger::Folded(Folded {
        inception,
        rows,
        holdings,
    }))
}

/// Issues or redeems units for each of a session's `flows` into `holdings` at the price per unit before them, each
/// rounded on its own, and returns the units issued, net.
fn issue(
    flows: &[&AttributedFlow],
    holdings: &mut BTreeMap<Founder, Units>,
    session: SessionDate,
    equity: Cash,
    net_flow: i128,
    outstanding: i128,
) -> Result<i128, LedgerRefusal> {
    if outstanding == 0 {
        return Err(LedgerRefusal::NoUnitsOutstanding { session });
    }
    let before = equity.units() - net_flow;
    if before <= 0 {
        return Err(LedgerRefusal::NoEquityBeforeFlow {
            session,
            equity,
            net_flow: Cash::from_units(net_flow),
        });
    }
    let mut issued = 0;
    for flow in flows {
        let product = flow
            .flow
            .amount
            .units()
            .checked_mul(outstanding)
            .expect("a flow times the units outstanding fits i128");
        let units = rounded_quotient(product, before);
        holdings.entry(flow.founder.clone()).or_default().0 += units;
        issued += units;
    }
    match holdings.iter().find(|(_, units)| units.0 < 0) {
        Some((founder, units)) => Err(LedgerRefusal::Overdrawn {
            founder: founder.clone(),
            session,
            units: *units,
        }),
        None => Ok(issued),
    }
}

/// `numerator / denominator` rounded half away from zero, for a positive `denominator`.
fn rounded_quotient(numerator: i128, denominator: i128) -> i128 {
    let (quotient, remainder) = (numerator / denominator, numerator % denominator);
    match (remainder.abs() * 2 >= denominator, numerator < 0) {
        (false, true | false) => quotient,
        (true, false) => quotient + 1,
        (true, true) => quotient - 1,
    }
}

/// `units` split across `deposits` in proportion by largest remainder, so the parts sum to `units` exactly; a tie
/// goes to the founder named first.
fn apportioned(units: i128, deposits: &BTreeMap<&Founder, i128>) -> BTreeMap<Founder, Units> {
    let total: i128 = deposits.values().sum();
    let mut parts: Vec<(&Founder, i128, i128)> = deposits
        .iter()
        .map(|(founder, deposit)| {
            let share = units
                .checked_mul(*deposit)
                .expect("units times a deposit fits i128");
            (*founder, share / total, share % total)
        })
        .collect();
    let left = units - parts.iter().map(|(_, part, _)| part).sum::<i128>();
    let mut order: Vec<usize> = (0..parts.len()).collect();
    order.sort_by_key(|index| std::cmp::Reverse(parts[*index].2));
    for index in order
        .into_iter()
        .take(usize::try_from(left).expect("fewer units are left than founders"))
    {
        parts[index].1 += 1;
    }
    parts
        .into_iter()
        .map(|(founder, part, _)| (founder.clone(), Units(part)))
        .collect()
}

/// The equity the last `equity_observed` line of a session's journal holds, which a later run of the session replaces.
pub fn observed_equity(lines: &[ReadLine]) -> Option<Cash> {
    lines.iter().rev().find_map(|line| match line {
        ReadLine::Read(line) => match line.typed() {
            Ok(Observation::EquityObserved(observed)) => Some(observed.equity),
            Ok(_) | Err(_) => None,
        },
        ReadLine::Unreadable { .. } => None,
    })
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
        Self {
            inception: folded.inception,
            row: folded
                .rows
                .last()
                .expect("a folded ledger holds inception's row")
                .clone(),
            holdings: folded.holdings.clone(),
        }
    }
}

impl LedgerRefused {
    pub fn new(session: SessionDate, cause: BooksRefusal) -> Self {
        Self { session, cause }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, NaiveTime};
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::time::calendar::TradingSession;

    /// January 2027, whose 1st is a Friday; weekends and the 1st do not trade.
    fn day(of: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, of).unwrap())
    }

    fn calendar() -> TradingCalendar {
        let (open, close) = (
            NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        let sessions = (2..=31)
            .map(day)
            .filter(|session| !session.is_weekend())
            .map(|session| TradingSession::new(session, open, close).unwrap())
            .collect();
        TradingCalendar::new(sessions, SessionRange::new(day(1), day(31)).unwrap()).unwrap()
    }

    /// The trading days from the 4th, inception in every scenario.
    fn sessions() -> Vec<SessionDate> {
        calendar().trading_days_in_range(SessionRange::new(day(4), day(31)).unwrap())
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * CASH_PER_DOLLAR)
    }

    fn founder(name: &str) -> Founder {
        Founder::new(name.to_string()).unwrap()
    }

    fn id(raw: &str) -> FlowId {
        FlowId::new(raw.to_string()).unwrap()
    }

    fn flow(raw: &str, kind: FlowKind, date: SessionDate, amount: i128) -> CapitalFlow {
        CapitalFlow::new(id(raw), kind, date, dollars(amount)).unwrap()
    }

    fn attributed(raw: &str, date: SessionDate, amount: i128, name: &str) -> AttributedFlow {
        let kind = if amount < 0 {
            FlowKind::Withdrawal
        } else {
            FlowKind::Deposit
        };
        AttributedFlow {
            flow: flow(raw, kind, date, amount),
            founder: founder(name),
        }
    }

    fn equity(observed: &[(u32, i128)]) -> BTreeMap<SessionDate, Cash> {
        observed
            .iter()
            .map(|(of, amount)| (day(*of), dollars(*amount)))
            .collect()
    }

    fn folded(ledger: Ledger) -> Folded {
        match ledger {
            Ledger::Folded(folded) => folded,
            Ledger::Listed { .. } => panic!("the ledger was only listed"),
        }
    }

    fn holdings(folded: &Folded) -> Vec<(&str, i128)> {
        folded
            .holdings()
            .iter()
            .map(|(founder, units)| (founder.as_str(), units.millionths()))
            .collect()
    }

    /// $600 and $400 deposited before inception on the 4th, the first on the 1st, a holiday.
    fn opening() -> Vec<AttributedFlow> {
        vec![
            attributed("a-1", day(1), 600, "founder-a"),
            attributed("b-1", day(2), 400, "founder-b"),
        ]
    }

    #[test]
    fn test_a_flow_kind_reads_as_alpaca_names_it() {
        for kind in FlowKind::iter() {
            let named: &'static str = kind.into();
            assert_eq!(
                serde_json::to_string(&kind).unwrap(),
                format!("\"{named}\"")
            );
            assert_eq!(named.parse::<FlowKind>().unwrap(), kind);
        }
        let names: Vec<&str> = FlowKind::iter().map(Into::into).collect();
        assert_eq!(names, ["CSD", "CSW", "JNLC"]);
    }

    #[test]
    fn test_a_flow_refuses_a_sign_its_kind_forbids() {
        let read = |kind, amount| CapitalFlow::new(id("x"), kind, day(4), dollars(amount));
        assert!(read(FlowKind::Deposit, 5).is_ok());
        assert!(read(FlowKind::Withdrawal, -5).is_ok());
        assert!(read(FlowKind::Journal, 5).is_ok());
        assert!(read(FlowKind::Journal, -5).is_ok());
        for (kind, amount) in [
            (FlowKind::Deposit, -5),
            (FlowKind::Withdrawal, 5),
            (FlowKind::Deposit, 0),
            (FlowKind::Withdrawal, 0),
            (FlowKind::Journal, 0),
        ] {
            assert_eq!(
                read(kind, amount),
                Err(FlowRefusal::Sign {
                    kind,
                    amount: dollars(amount)
                })
            );
        }
        assert_eq!(FlowId::new(String::new()), Err(FlowIdRefusal::Empty));
    }

    #[test]
    fn test_the_attribution_file_reads_inception_and_each_flow() {
        let read = Attribution::parse(
            "inception = 2027-01-04\n\n[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\n\
             [[flow]]\nid = \"b-1\"\nfounder = \"founder-b\"\n",
        )
        .unwrap();
        assert_eq!(read.inception(), Inception::Set(day(4)));
        assert_eq!(
            read.founders,
            BTreeMap::from([
                (id("a-1"), founder("founder-a")),
                (id("b-1"), founder("founder-b"))
            ])
        );
        let unset =
            Attribution::parse("[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n").unwrap();
        assert_eq!(unset.inception(), Inception::Unset);
        assert_eq!(
            Attribution::parse("").unwrap(),
            Attribution {
                inception: Inception::Unset,
                founders: BTreeMap::new()
            }
        );
    }

    #[test]
    fn test_the_attribution_file_refuses_what_it_cannot_trust() {
        let twice = "[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\
                     [[flow]]\nid = \"a-1\"\nfounder = \"founder-b\"\n";
        assert_eq!(
            Attribution::parse(twice),
            Err(AttributionRefusal::AttributedTwice { id: id("a-1") })
        );
        assert_eq!(
            Attribution::parse("inception = 2027-01-04T16:00:00Z\n"),
            Err(AttributionRefusal::InceptionNotADate {
                raw: "2027-01-04T16:00:00Z".to_string()
            })
        );
        assert_eq!(
            Attribution::parse("[[flow]]\nid = \"a-1\"\nfounder = \"Founder A\"\n"),
            Err(AttributionRefusal::Founder(FounderRefusal::Malformed {
                raw: "Founder A".to_string()
            }))
        );
        assert_eq!(
            Attribution::parse("[[flow]]\nid = \"\"\nfounder = \"founder-a\"\n"),
            Err(AttributionRefusal::FlowId(FlowIdRefusal::Empty))
        );
        for unreadable in [
            "inception = \"2027-01-04\"\n",
            "[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\namount = \"5\"\n",
            "[[flow]]\nid = \"a-1\"\n",
            "equity = \"5\"\n",
        ] {
            assert!(
                matches!(
                    Attribution::parse(unreadable),
                    Err(AttributionRefusal::Unreadable { .. })
                ),
                "{unreadable}"
            );
        }
        assert!(Founder::new("a".repeat(64)).is_ok());
        assert!(Founder::new("a".repeat(65)).is_err());
        assert!(Founder::new(String::new()).is_err());
        assert!(Founder::new("founder.a_1-b".to_string()).is_ok());
    }

    #[test]
    fn test_attribution_refuses_with_every_mismatch_on_both_sides() {
        let attribution = Attribution::parse(
            "[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n\
             [[flow]]\nid = \"ghost\"\nfounder = \"founder-b\"\n",
        )
        .unwrap();
        let flows = [
            flow("a-1", FlowKind::Deposit, day(4), 600),
            flow("b-1", FlowKind::Journal, day(5), 400),
            flow("b-2", FlowKind::Journal, day(6), 50),
        ];
        assert_eq!(
            attribution.attribute(&flows),
            Err(Unmatched {
                unattributed: vec![id("b-1"), id("b-2")],
                unknown: vec![id("ghost")],
            })
        );
        let unmatched = attribution.attribute(&flows).unwrap_err();
        assert_eq!(unmatched.unattributed(), [id("b-1"), id("b-2")]);
        assert_eq!(unmatched.unknown(), [id("ghost")]);
        assert_eq!(
            serde_json::to_string(&unmatched).unwrap(),
            r#"{"unattributed":["b-1","b-2"],"unknown":["ghost"]}"#
        );
        assert_eq!(
            serde_json::to_string(&founder("founder-a")).unwrap(),
            r#""founder-a""#
        );
        assert_eq!(
            attribution.attribute(&flows[..1]),
            Err(Unmatched {
                unattributed: Vec::new(),
                unknown: vec![id("ghost")],
            })
        );
        let exact =
            Attribution::parse("[[flow]]\nid = \"a-1\"\nfounder = \"founder-a\"\n").unwrap();
        assert_eq!(
            exact.attribute(&flows[..1]).unwrap(),
            vec![AttributedFlow {
                flow: flows[0].clone(),
                founder: founder("founder-a")
            }]
        );
    }

    #[test]
    fn test_before_inception_the_ledger_only_lists_its_flows() {
        let flows = opening();
        for inception in [Inception::Unset, Inception::Set(day(5))] {
            assert_eq!(
                fold(&flows, inception, &equity(&[]), &calendar(), day(4)).unwrap(),
                Ledger::Listed {
                    flows: flows.clone()
                }
            );
        }
    }

    /// $600 and $400 deposited and the account worth $1,050 at inception: 10.5 units at $100, split 60/40, so the $50
    /// earned before inception splits pro rata to deposits too.
    #[test]
    fn test_inception_opens_units_pro_rata_to_deposits() {
        let ledger = folded(
            fold(
                &opening(),
                Inception::Set(day(4)),
                &equity(&[(4, 1050)]),
                &calendar(),
                day(4),
            )
            .unwrap(),
        );
        assert_eq!(ledger.inception(), day(4));
        assert_eq!(
            holdings(&ledger),
            [("founder-a", 6_300_000), ("founder-b", 4_200_000)]
        );
        assert_eq!(
            ledger.rows(),
            [NavRow {
                session: day(4),
                equity: dollars(1050),
                net_flow: Cash::default(),
                units: Units(10_500_000),
            }]
        );
        assert_eq!(ledger.rows()[0].nav_per_unit(), Some(100.0));
    }

    /// The account earns 10% on the 5th, so a unit is worth $110 there, and the $110 founder-b deposits on the 6th,
    /// when the account is worth $1,265 with it, buys exactly one unit.
    #[test]
    fn test_a_later_deposit_buys_units_at_its_sessions_price() {
        let mut flows = opening();
        flows.push(attributed("b-2", day(6), 110, "founder-b"));
        let ledger = folded(
            fold(
                &flows,
                Inception::Set(day(4)),
                &equity(&[(4, 1050), (5, 1155), (6, 1265)]),
                &calendar(),
                day(6),
            )
            .unwrap(),
        );
        assert_eq!(
            holdings(&ledger),
            [("founder-a", 6_300_000), ("founder-b", 5_200_000)]
        );
        let units: Vec<i128> = ledger
            .rows()
            .iter()
            .map(|row| row.units().millionths())
            .collect();
        assert_eq!(units, [10_500_000, 10_500_000, 11_500_000]);
        assert_eq!(ledger.rows()[2].net_flow(), dollars(110));
        assert_eq!(ledger.rows()[2].nav_per_unit(), Some(110.0));
    }

    /// A deposit dated Saturday the 9th lands on Monday the 11th.
    #[test]
    fn test_a_flow_on_a_day_that_does_not_trade_lands_on_the_next_that_does() {
        let mut flows = opening();
        flows.push(attributed("a-2", day(9), 105, "founder-a"));
        let observed = equity(&[
            (4, 1050),
            (5, 1050),
            (6, 1050),
            (7, 1050),
            (8, 1050),
            (11, 1155),
        ]);
        let ledger = folded(
            fold(
                &flows,
                Inception::Set(day(4)),
                &observed,
                &calendar(),
                day(11),
            )
            .unwrap(),
        );
        let sessions: Vec<SessionDate> = ledger.rows().iter().map(NavRow::session).collect();
        assert_eq!(sessions, [day(4), day(5), day(6), day(7), day(8), day(11)]);
        assert_eq!(ledger.rows()[5].net_flow(), dollars(105));
        assert_eq!(
            holdings(&ledger),
            [("founder-a", 7_350_000), ("founder-b", 4_200_000)]
        );
        // Saturday the 30th is past the calendar's last session, so only a fold through it may land it.
        let mut later = opening();
        later.push(attributed("a-3", day(30), 105, "founder-a"));
        let early = folded(
            fold(
                &later,
                Inception::Set(day(4)),
                &observed,
                &calendar(),
                day(4),
            )
            .unwrap(),
        );
        assert_eq!(
            holdings(&early),
            [("founder-a", 6_300_000), ("founder-b", 4_200_000)]
        );
    }

    #[test]
    fn test_the_fold_refuses_a_gap_rather_than_chain_across_it() {
        let read = |observed: &[(u32, i128)], through| {
            fold(
                &opening(),
                Inception::Set(day(4)),
                &equity(observed),
                &calendar(),
                through,
            )
        };
        assert_eq!(
            read(&[(4, 1050), (6, 1050)], day(6)),
            Err(LedgerRefusal::EquityMissing { session: day(5) })
        );
        assert_eq!(
            read(&[(5, 1050)], day(5)),
            Err(LedgerRefusal::EquityMissing { session: day(4) })
        );
        assert_eq!(
            read(&[(4, 1050)], day(31).plus_calendar_days(3)),
            Err(LedgerRefusal::CalendarShort {
                first: day(4),
                last: day(31).plus_calendar_days(3)
            })
        );
        let mut twice = opening();
        twice.push(attributed("a-1", day(5), 600, "founder-a"));
        assert_eq!(
            fold(
                &twice,
                Inception::Set(day(4)),
                &equity(&[(4, 1050), (5, 1650)]),
                &calendar(),
                day(5)
            ),
            Err(LedgerRefusal::ReportedTwice { id: id("a-1") })
        );
        assert_eq!(
            fold(
                &opening(),
                Inception::Set(day(2)),
                &equity(&[(2, 1050)]),
                &calendar(),
                day(4)
            ),
            Err(LedgerRefusal::InceptionNotATradingDay { inception: day(2) })
        );
    }

    #[test]
    fn test_the_fold_refuses_an_opening_it_cannot_split() {
        let mut flows = opening();
        flows.push(attributed("b-2", day(3), -500, "founder-b"));
        assert_eq!(
            fold(
                &flows,
                Inception::Set(day(4)),
                &equity(&[(4, 1050)]),
                &calendar(),
                day(4)
            ),
            Err(LedgerRefusal::NegativeContribution {
                founder: founder("founder-b"),
                net: dollars(-100)
            })
        );
        assert_eq!(
            fold(
                &[],
                Inception::Set(day(4)),
                &equity(&[(4, 1050)]),
                &calendar(),
                day(4)
            ),
            Err(LedgerRefusal::NoContributions {
                total: Cash::default()
            })
        );
        assert_eq!(
            fold(
                &opening(),
                Inception::Set(day(4)),
                &equity(&[(4, 0)]),
                &calendar(),
                day(4)
            ),
            Err(LedgerRefusal::EquityNotPositive {
                session: day(4),
                equity: Cash::default()
            })
        );
    }

    #[test]
    fn test_a_withdrawal_redeems_units_and_refuses_past_what_a_founder_holds() {
        let mut flows = opening();
        flows.push(attributed("b-2", day(5), -420, "founder-b"));
        let ledger = folded(
            fold(
                &flows,
                Inception::Set(day(4)),
                &equity(&[(4, 1050), (5, 630)]),
                &calendar(),
                day(5),
            )
            .unwrap(),
        );
        assert_eq!(
            holdings(&ledger),
            [("founder-a", 6_300_000), ("founder-b", 0)]
        );
        flows.push(attributed("b-3", day(5), -1, "founder-b"));
        assert_eq!(
            fold(
                &flows,
                Inception::Set(day(4)),
                &equity(&[(4, 1050), (5, 629)]),
                &calendar(),
                day(5)
            ),
            Err(LedgerRefusal::Overdrawn {
                founder: founder("founder-b"),
                session: day(5),
                units: Units(-10_000)
            })
        );
        let emptied = vec![
            attributed("a-1", day(1), 600, "founder-a"),
            attributed("a-2", day(5), -600, "founder-a"),
            attributed("a-3", day(6), 100, "founder-a"),
        ];
        assert_eq!(
            fold(
                &emptied,
                Inception::Set(day(4)),
                &equity(&[(4, 600), (5, 0), (6, 100)]),
                &calendar(),
                day(6)
            ),
            Err(LedgerRefusal::NoUnitsOutstanding { session: day(6) })
        );
    }

    #[test]
    fn test_a_corrected_equity_reprices_every_session_after_it() {
        let mut flows = opening();
        flows.push(attributed("b-2", day(6), 110, "founder-b"));
        let read = |fifth| {
            folded(
                fold(
                    &flows,
                    Inception::Set(day(4)),
                    &equity(&[(4, 1050), (5, fifth), (6, fifth + 110)]),
                    &calendar(),
                    day(6),
                )
                .unwrap(),
            )
        };
        assert_eq!(
            holdings(&read(1155)),
            [("founder-a", 6_300_000), ("founder-b", 5_200_000)]
        );
        assert_eq!(
            holdings(&read(1050)),
            [("founder-a", 6_300_000), ("founder-b", 5_300_000)]
        );
    }

    #[test]
    fn test_the_equity_is_the_sessions_last_observation() {
        let line = |sequence: u64, equity: i128| {
            let record = crate::common::journal::Record::new(
                crate::common::journal::RunId::new(uuid::Uuid::nil()),
                std::num::NonZeroU64::new(sequence).unwrap(),
                day(4).regular_close(),
                None,
                Observation::EquityObserved(EquityObserved::new(day(4), dollars(equity))),
            );
            crate::common::journal::read_one(1, &record.encode())
        };
        assert_eq!(observed_equity(&[]), None);
        assert_eq!(
            observed_equity(&[line(1, 1000), line(2, 1050)]),
            Some(dollars(1050))
        );
    }

    /// A seed deposit before inception and up to a dozen flows of whole cents on the first twenty sessions, only
    /// founder-a, who holds the seed, withdrawing; each session's equity drifts up to 3% from the last plus its flows.
    fn scenario() -> impl Strategy<Value = (Vec<AttributedFlow>, BTreeMap<SessionDate, Cash>)> {
        let flows = prop::collection::vec((0..3_usize, 0..20_usize, 1..5_000_000_i128), 1..12);
        let drifts = prop::collection::vec(-300..300_i128, 20);
        (flows, drifts).prop_map(|(raw, drifts)| {
            let names = ["founder-a", "founder-b", "founder-c"];
            let sessions = sessions();
            let mut flows: Vec<AttributedFlow> = raw
                .iter()
                .enumerate()
                .map(|(index, (who, offset, cents))| {
                    let withdrawing = *who == 0 && *offset > 0 && cents % 3 == 0;
                    let (kind, cents) = match withdrawing {
                        true => (FlowKind::Withdrawal, -cents / 50),
                        false => (FlowKind::Deposit, *cents),
                    };
                    AttributedFlow {
                        flow: CapitalFlow::new(
                            id(&format!("flow-{index}")),
                            kind,
                            sessions[*offset],
                            Cash::from_units(cents * CASH_PER_DOLLAR / 100),
                        )
                        .unwrap(),
                        founder: founder(names[*who]),
                    }
                })
                .collect();
            flows.push(attributed("seed", day(1), 100_000, "founder-a"));
            let mut observed = BTreeMap::new();
            let mut equity = 0_i128;
            for (index, session) in sessions.iter().take(20).enumerate() {
                let landed: i128 = flows
                    .iter()
                    .filter(|flow| {
                        flow.flow.date == *session || (index == 0 && flow.flow.date < *session)
                    })
                    .map(|flow| flow.flow.amount.units())
                    .sum();
                equity += landed + equity * drifts[index] / 10_000;
                observed.insert(*session, Cash::from_units(equity));
            }
            (flows, observed)
        })
    }

    proptest! {
        /// Flows in any order fold to the same ledger.
        #[test]
        fn test_flows_in_any_order_land_in_the_same_units(
            (flows, observed) in scenario(),
            seed in any::<u64>(),
        ) {
            let mut shuffled = flows.clone();
            let mut state = seed;
            for index in (1..shuffled.len()).rev() {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                shuffled.swap(index, (state >> 33) as usize % (index + 1));
            }
            let through = sessions()[19];
            let read = fold(&flows, Inception::Set(day(4)), &observed, &calendar(), through);
            let reordered = fold(&shuffled, Inception::Set(day(4)), &observed, &calendar(), through);
            prop_assert!(matches!(read, Ok(Ledger::Folded(_))), "{read:?}");
            prop_assert_eq!(read, reordered);
        }

        /// Issuing or redeeming units leaves the price per unit where the session's trading put it, within the one
        /// rounding each flow makes, and the founders' units always sum to those outstanding.
        #[test]
        fn test_unit_issuance_conserves_the_price_per_unit((flows, observed) in scenario()) {
            let ledger = folded(
                fold(&flows, Inception::Set(day(4)), &observed, &calendar(), sessions()[19]).unwrap(),
            );
            let total: i128 = ledger.holdings().values().map(|units| units.millionths()).sum();
            prop_assert_eq!(total, ledger.rows().last().unwrap().units().millionths());
            prop_assert_eq!(ledger.rows().len(), 20);
            for pair in ledger.rows().windows(2) {
                let (previous, row) = (&pair[0], &pair[1]);
                let before = row.equity().units() - row.net_flow().units();
                let landed = flows.iter().filter(|flow| flow.flow.date == row.session()).count() as i128;
                // E_T × U_{T-1} against P × U_T, P = E_T − F_T: the price after the flows against before, cross-multiplied.
                let drift = (row.equity().units() * previous.units().millionths()
                    - before * row.units().millionths())
                .abs();
                prop_assert!(drift * 2 <= before * landed, "{drift} on {}", row.session());
            }
        }
    }
}
