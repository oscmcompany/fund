//! An order's life at the broker: the identifier it is sent under, the reports read back about it, and the state
//! those reports fold into, which ends at most once and yields the fill the book takes.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::common::book::{Fill, Side};
use crate::common::cost::admission::Admitted;
use crate::common::drift::Priced;
use crate::common::journal::{Observation, ReadLine, RunId};
use crate::common::market::quote_bars::{Spread, StandingQuote};
use crate::common::market::state::{LastQuote, MarketState};
use crate::common::market::{DollarVolume, Price, Shares, Symbol, SymbolRefusal};
use crate::common::risk::SinceSchema;
use crate::common::standing::SessionEnding;
use crate::common::strategy::{Leg, Order};

/// Alpaca's limit, measured against the paper account on 2026-09-25: 128 characters accepted, 129 refused.
const CLIENT_ORDER_ID_MAXIMUM_LENGTH: usize = 128;

const CLIENT_ORDER_ID_PREFIX: &str = "fund";

/// The identifier an order is sent under: the run that sent it and its place in that run, so the broker's order
/// history names the journal that explains each order and a resubmission is refused as a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ClientOrderId {
    run: RunId,
    sequence: u32,
}

/// The longest identifier the format writes, a hyphenated UUID and a ten-digit sequence, fits the broker's limit.
const _: () = assert!(
    CLIENT_ORDER_ID_PREFIX.len() + ":".len() + 36 + ":".len() + 10
        <= CLIENT_ORDER_ID_MAXIMUM_LENGTH
);

impl ClientOrderId {
    pub fn new(run: RunId, sequence: u32) -> Self {
        Self { run, sequence }
    }
}

/// A run's next place in its order sequence, so no id drawn from it repeats an earlier draw.
#[derive(Debug, Default)]
pub struct OrderSequence(u32);

impl OrderSequence {
    pub fn draw(&mut self, run: RunId) -> ClientOrderId {
        let sequence = self.0;
        self.0 = sequence
            .checked_add(1)
            .expect("a run sends fewer than u32::MAX orders");
        ClientOrderId::new(run, sequence)
    }
}

/// Why a string is not a client order id this system writes, by the part that failed, with the string refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientOrderIdRefusal {
    /// Not three colon-separated fields under the `fund` prefix.
    #[error(
        "`{raw}` is not a client order id this system writes: not `{CLIENT_ORDER_ID_PREFIX}:<run>:<sequence>`"
    )]
    Shape { raw: String },
    /// The run field is not a UUID.
    #[error("`{raw}` is not a client order id this system writes: the run is not a UUID")]
    Run { raw: String },
    /// The sequence field is not a `u32`.
    #[error("`{raw}` is not a client order id this system writes: the sequence is not a u32")]
    Sequence { raw: String },
    /// Every field reads, but not in the spelling `Display` writes.
    #[error("`{raw}` is not a client order id this system writes: not the spelling written")]
    Spelling { raw: String },
}

/// Reads an identifier back, refusing any string other than exactly what `Display` writes, so another spelling of
/// one of ours is not ours.
impl std::str::FromStr for ClientOrderId {
    type Err = ClientOrderIdRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let mut fields = raw.split(':');
        let (Some(CLIENT_ORDER_ID_PREFIX), Some(run), Some(sequence), None) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return Err(ClientOrderIdRefusal::Shape {
                raw: raw.to_string(),
            });
        };
        let run = Uuid::parse_str(run).map_err(|_| ClientOrderIdRefusal::Run {
            raw: raw.to_string(),
        })?;
        let sequence = sequence
            .parse()
            .map_err(|_| ClientOrderIdRefusal::Sequence {
                raw: raw.to_string(),
            })?;
        let parsed = Self {
            run: RunId::new(run),
            sequence,
        };
        match parsed.to_string() == raw {
            true => Ok(parsed),
            false => Err(ClientOrderIdRefusal::Spelling {
                raw: raw.to_string(),
            }),
        }
    }
}

impl TryFrom<String> for ClientOrderId {
    type Error = ClientOrderIdRefusal;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        raw.parse()
    }
}

impl From<ClientOrderId> for String {
    fn from(id: ClientOrderId) -> Self {
        id.to_string()
    }
}

impl std::fmt::Display for ClientOrderId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{CLIENT_ORDER_ID_PREFIX}:{}:{}",
            self.run, self.sequence
        )
    }
}

/// Where the broker says an order stands, collapsed to what a caller acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    /// Accepted, queued or partly filled: the broker still has it.
    Open,
    Closed(OrderEnding),
}

/// How a closed order ended.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum OrderEnding {
    Filled,
    Canceled,
    /// Ended by its time in force, or done for the day.
    Expired,
    Rejected,
}

/// What has executed: the shares and the broker's average price over them, never zero shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "OrderExecutionFields")]
pub struct OrderExecution {
    shares: Shares,
    average_price: Price,
}

#[derive(Deserialize)]
struct OrderExecutionFields {
    shares: Shares,
    average_price: Price,
}

impl TryFrom<OrderExecutionFields> for OrderExecution {
    type Error = &'static str;

    fn try_from(fields: OrderExecutionFields) -> Result<Self, Self::Error> {
        Self::new(fields.shares, fields.average_price).ok_or("an execution of no shares")
    }
}

impl OrderExecution {
    /// `None` for zero shares, which is no execution rather than one of nothing.
    pub fn new(shares: Shares, average_price: Price) -> Option<Self> {
        (!shares.is_zero()).then_some(Self {
            shares,
            average_price,
        })
    }

    pub fn shares(self) -> Shares {
        self.shares
    }
}

/// One reading of an order at the broker; `executed` is `None` while nothing has filled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderReport {
    status: OrderStatus,
    executed: Option<OrderExecution>,
    at: DateTime<Utc>,
}

impl OrderReport {
    pub fn new(status: OrderStatus, executed: Option<OrderExecution>, at: DateTime<Utc>) -> Self {
        Self {
            status,
            executed,
            at,
        }
    }

    pub fn status(self) -> OrderStatus {
        self.status
    }

    pub fn executed(self) -> Option<OrderExecution> {
        self.executed
    }

    /// When the broker last changed the order, as it stamps it.
    pub fn at(self) -> DateTime<Utc> {
        self.at
    }
}

/// Where an order stands, folded from its reports in the order they were read; only `submitted` and `observe` make
/// one, so a filled order holds every share of the order it observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderState(Stage);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Working {
        executed: Option<OrderExecution>,
    },
    /// Closed at `at`; a canceled, expired or rejected order may still have executed part of itself.
    Closed {
        ending: OrderEnding,
        executed: Option<OrderExecution>,
        at: DateTime<Utc>,
    },
}

/// Why a report could not follow the state before it, with the readings that disagreed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderRefusal {
    /// The broker reported fewer shares executed than an earlier reading had.
    ExecutionShrank { held: Shares, reported: Shares },
    /// The broker reported more shares executed than were ordered.
    Overfilled { ordered: Shares, reported: Shares },
    /// The broker reported the order filled short of what was ordered.
    FilledShort { ordered: Shares, reported: Shares },
    /// A closed order was reported differently afterwards: how it closed, beside the report that disagreed.
    ChangedAfterClosing {
        ending: OrderEnding,
        executed: Option<OrderExecution>,
        report: OrderReport,
    },
}

impl OrderState {
    /// A submitted order before any report.
    pub fn submitted() -> Self {
        Self(Stage::Working { executed: None })
    }

    pub fn executed(self) -> Option<OrderExecution> {
        match self.0 {
            Stage::Working { executed } | Stage::Closed { executed, .. } => executed,
        }
    }

    /// How and when the order closed, `None` while it is working.
    pub fn closed(self) -> Option<(OrderEnding, DateTime<Utc>)> {
        match self.0 {
            Stage::Working { .. } => None,
            Stage::Closed { ending, at, .. } => Some((ending, at)),
        }
    }

    /// The state after `report` on `order`; a repeated report of a closed order changes nothing, its time included.
    pub fn observe(self, order: &Order, report: OrderReport) -> Result<Self, OrderRefusal> {
        let ordered = order.shares();
        let held = self
            .executed()
            .map_or(Shares::default(), OrderExecution::shares);
        let reported = report
            .executed
            .map_or(Shares::default(), OrderExecution::shares);
        if reported > ordered {
            return Err(OrderRefusal::Overfilled { ordered, reported });
        }
        let ending = match report.status {
            OrderStatus::Open => None,
            OrderStatus::Closed(OrderEnding::Filled) if reported != ordered => {
                return Err(OrderRefusal::FilledShort { ordered, reported });
            }
            OrderStatus::Closed(ending) => Some(ending),
        };
        match (self.0, ending) {
            (
                Stage::Closed {
                    ending: closed,
                    executed,
                    ..
                },
                Some(ending),
            ) if ending == closed && report.executed == executed => Ok(self),
            (
                Stage::Closed {
                    ending: closed,
                    executed,
                    ..
                },
                Some(_) | None,
            ) => Err(OrderRefusal::ChangedAfterClosing {
                ending: closed,
                executed,
                report,
            }),
            (Stage::Working { .. }, Some(_) | None) if reported < held => {
                Err(OrderRefusal::ExecutionShrank { held, reported })
            }
            (Stage::Working { .. }, None) => Ok(Self(Stage::Working {
                executed: report.executed,
            })),
            (Stage::Working { .. }, Some(ending)) => Ok(Self(Stage::Closed {
                ending,
                executed: report.executed,
                at: report.at,
            })),
        }
    }

    /// The fill a closed order hands the book: its executed shares at the broker's average with no separate cost, as
    /// the spread is in the price; the regulatory fees on a sale are not modeled and reach only the broker's cash.
    /// `None` while working or when nothing executed.
    pub fn fill(self, order: &Order) -> Option<Fill> {
        match self.0 {
            Stage::Working { .. } | Stage::Closed { executed: None, .. } => None,
            Stage::Closed {
                executed: Some(execution),
                at,
                ..
            } => Some(
                Fill::new(
                    at,
                    order.symbol().clone(),
                    order.side(),
                    execution.shares,
                    execution.average_price,
                    DollarVolume::default(),
                )
                .expect("a fill charged nothing costs at most its notional"),
            ),
        }
    }
}

/// An order about to be sent to the broker under `client_order_id`, journaled before the send so a crash between the
/// two leaves the order on record; the record's timestamp marks the intent to submit, taken before the append and the
/// send, so a record can name an order that was never sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderSubmitted {
    client_order_id: ClientOrderId,
    symbol: Symbol,
    side: Side,
    shares: Shares,
    /// `None` on a record journaled before the decision's quote was.
    #[serde(default)]
    quote: Option<DecisionQuote>,
    /// The order's limit, or why it went at the market; absent on a record journaled before orders were priced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pricing: Option<Pricing>,
    /// The spread the order's exit is keyed by, or why it has none.
    #[serde(default, skip_serializing_if = "SinceSchema::predates")]
    entry_spread: SinceSchema<EntrySpread>,
}

/// The trailing spread an increasing leg's exit is keyed by when the cost model is refit, or why it has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntrySpread {
    /// The spread the admission licensing the entry priced its exit at, and that admission's priced terms.
    Admitted(AdmittedEntry),
    /// The spread measured at the decision of an entry on the paper account's licence, which no admission priced.
    Exercised(Spread),
    /// An entry on the paper account's licence whose decision measured no trailing spread.
    Unmeasured,
    /// An entry no decision's want named, as an execution outside a live decision sends.
    Unpriced,
    /// A reducing leg, keyed by the entry of its position rather than a spread of its own.
    Reducing,
}

impl EntrySpread {
    /// The entry `admitted` licenses, keyed by the trailing spread it priced the exit at.
    pub fn admitted(admitted: &Admitted) -> Self {
        Self::Admitted(AdmittedEntry::new(
            admitted.expected().trailing(),
            Priced::of(admitted.expected()),
        ))
    }
}

/// An admitted entry's trailing spread, which keys its exit, and its admission's priced terms, which drift reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "AdmittedWritten")]
pub struct AdmittedEntry {
    spread: Spread,
    #[serde(skip_serializing_if = "SinceSchema::predates")]
    priced: SinceSchema<Priced>,
}

/// An admitted entry as journaled: its spread alone before the priced terms were, or both.
#[derive(Deserialize)]
#[serde(untagged)]
enum AdmittedWritten {
    Spread(Spread),
    Entry {
        spread: Spread,
        #[serde(default)]
        priced: SinceSchema<Priced>,
    },
}

impl From<AdmittedWritten> for AdmittedEntry {
    fn from(written: AdmittedWritten) -> Self {
        match written {
            AdmittedWritten::Spread(spread) => Self {
                spread,
                priced: SinceSchema::Predated,
            },
            AdmittedWritten::Entry { spread, priced } => Self { spread, priced },
        }
    }
}

impl AdmittedEntry {
    pub fn new(spread: Spread, priced: Priced) -> Self {
        Self {
            spread,
            priced: SinceSchema::Recorded(priced),
        }
    }

    pub fn spread(&self) -> Spread {
        self.spread
    }

    pub fn priced(&self) -> SinceSchema<Priced> {
        self.priced
    }
}

impl OrderSubmitted {
    /// `quote` is the decision's top of book for the order's symbol, or why it held none, and `entry_spread` the spread
    /// its exit is keyed by, journaled as `Reducing` for a reducing leg whatever is passed.
    pub fn of(request: &OrderRequest, quote: DecisionQuote, entry_spread: EntrySpread) -> Self {
        let entry_spread = match request.order.leg() {
            Leg::Increasing => entry_spread,
            Leg::Reducing => EntrySpread::Reducing,
        };
        Self {
            client_order_id: request.client_order_id,
            symbol: request.order.symbol().clone(),
            side: request.order.side(),
            shares: request.order.shares(),
            quote: Some(quote),
            pricing: Some(request.pricing),
            entry_spread: SinceSchema::Recorded(entry_spread),
        }
    }

    pub fn client_order_id(&self) -> ClientOrderId {
        self.client_order_id
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn side(&self) -> Side {
        self.side
    }

    /// The decision's quote, `None` on a record journaled before it was.
    pub fn quote(&self) -> Option<DecisionQuote> {
        self.quote
    }

    /// Whether the order reduced a position, read from how it was priced; `None` on a record journaled before orders
    /// were priced.
    pub fn leg(&self) -> Option<Leg> {
        self.pricing.map(|pricing| match pricing {
            Pricing::Market(MarketCause::Reducing) => Leg::Reducing,
            Pricing::Market(MarketCause::Unquoted) | Pricing::Limit(_) => Leg::Increasing,
        })
    }

    /// The spread the order's exit is keyed by, or why it has none; `Predated` on a record journaled before it was.
    pub fn entry_spread(&self) -> &SinceSchema<EntrySpread> {
        &self.entry_spread
    }
}

/// The quote the decision behind an order held for its symbol, or why it held none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionQuote {
    Quoted(LastQuote),
    /// The symbol's latest quote, at `quoted_at`, was missing a side, so any two-sided quote before it is outdated.
    OneSided {
        quoted_at: DateTime<Utc>,
    },
    /// The symbol's latest quote, at `quoted_at`, had its bid above its ask, so any two-sided quote before it is
    /// outdated.
    Crossed {
        quoted_at: DateTime<Utc>,
        bid: Price,
        ask: Price,
    },
    Unquoted {
        cause: QuoteAbsence,
    },
}

impl DecisionQuote {
    /// The standing quote in force, or `None` when one-sided, crossed or unquoted.
    pub fn standing(self) -> Option<StandingQuote> {
        match self {
            Self::Quoted(last) => Some(last.standing()),
            Self::OneSided { .. } | Self::Crossed { .. } | Self::Unquoted { .. } => None,
        }
    }
}

/// Where a decision's orders read the quote they decided on, and the spread an entry's exit is keyed by.
pub trait DecisionQuotes {
    fn decision_quote(&self, symbol: &Symbol) -> DecisionQuote;

    /// The spread an entry into `symbol` keys its exit by, or why it has none.
    fn entry_spread(&self, symbol: &Symbol) -> EntrySpread;
}

impl DecisionQuotes for MarketState {
    fn decision_quote(&self, symbol: &Symbol) -> DecisionQuote {
        MarketState::decision_quote(self, symbol)
    }

    /// A state holds quotes alone, so no decision priced an entry.
    fn entry_spread(&self, _: &Symbol) -> EntrySpread {
        EntrySpread::Unpriced
    }
}

/// The triggering read's touch for its own name, and `others`' quote for every other name.
#[derive(Debug, Clone, Copy)]
pub struct ReadQuotes<'a, Q> {
    others: Q,
    symbol: &'a Symbol,
    touch: DecisionQuote,
}

impl<'a, Q: DecisionQuotes> ReadQuotes<'a, Q> {
    pub fn new(others: Q, symbol: &'a Symbol, touch: DecisionQuote) -> Self {
        Self {
            others,
            symbol,
            touch,
        }
    }
}

impl<Q: DecisionQuotes> DecisionQuotes for ReadQuotes<'_, Q> {
    fn decision_quote(&self, symbol: &Symbol) -> DecisionQuote {
        match symbol == self.symbol {
            true => self.touch,
            false => self.others.decision_quote(symbol),
        }
    }

    fn entry_spread(&self, symbol: &Symbol) -> EntrySpread {
        self.others.entry_spread(symbol)
    }
}

/// Why a decision held no quote for a symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuoteAbsence {
    /// No quote for the symbol had been folded into the market state.
    NoneFolded,
    /// The quote stream was lost at `since`, and no quote for the symbol stamped after it had been folded.
    StreamLost { since: DateTime<Utc> },
}

/// The broker's own id for an order, which a cancel names and each of its fills carries.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BrokerOrderId(String);

impl BrokerOrderId {
    pub fn new(raw: String) -> Self {
        Self(raw)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The broker's id for one fill, unique across the account's fills.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FillId(String);

impl FillId {
    pub fn new(raw: String) -> Self {
        Self(raw)
    }
}

/// One fill as the broker reports it: its id, the order it filled, and the fill the book takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerFill {
    id: FillId,
    order: BrokerOrderId,
    fill: Fill,
}

impl BrokerFill {
    pub fn new(id: FillId, order: BrokerOrderId, fill: Fill) -> Self {
        Self { id, order, fill }
    }

    pub fn id(&self) -> &FillId {
        &self.id
    }

    pub fn order(&self) -> &BrokerOrderId {
        &self.order
    }

    pub fn fill(&self) -> &Fill {
        &self.fill
    }
}

/// How the broker's answer to a submission was had.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Acknowledgement {
    /// The submission was answered.
    Answered,
    /// The submission's answer was lost, and the order was read back by its client id.
    ReadBack,
}

/// An order the broker took under `broker_order_id`, sent at `sent_at` on this host's wall clock, and answered
/// `round_trip_microseconds` after the send on its monotonic clock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderAcknowledged {
    client_order_id: ClientOrderId,
    broker_order_id: BrokerOrderId,
    sent_at: DateTime<Utc>,
    round_trip_microseconds: u64,
    acknowledgement: Acknowledgement,
}

impl OrderAcknowledged {
    /// `round_trip_microseconds` is elapsed on the monotonic clock.
    pub fn new(
        client_order_id: ClientOrderId,
        broker_order_id: BrokerOrderId,
        sent_at: DateTime<Utc>,
        round_trip_microseconds: u64,
        acknowledgement: Acknowledgement,
    ) -> Self {
        Self {
            client_order_id,
            broker_order_id,
            sent_at,
            round_trip_microseconds,
            acknowledgement,
        }
    }
}

impl OrderAcknowledged {
    pub fn client_order_id(&self) -> ClientOrderId {
        self.client_order_id
    }

    pub fn broker_order_id(&self) -> &BrokerOrderId {
        &self.broker_order_id
    }
}

/// Why a fill the account reports is journaled without a cost.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum UncostedCause {
    /// Its order is none a run of the sessions read acknowledged, as the backstop's close of every position is, so no
    /// decision quote prices it.
    Unacknowledged,
}

/// A fill no run followed from a decision, as the account reported it, and why it carries no cost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillUncosted {
    fill_id: FillId,
    broker_order_id: BrokerOrderId,
    symbol: Symbol,
    side: Side,
    filled_at: DateTime<Utc>,
    shares: Shares,
    price: Price,
    cause: UncostedCause,
    /// The session's lines that did not read when it was sorted, any of which may have been its order's
    /// acknowledgement.
    unread: Vec<LinesUnread>,
}

/// How many of a session's journal lines naming `event_type` did not read, `None` for lines that name none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinesUnread {
    event_type: Option<String>,
    lines: u64,
}

impl FillUncosted {
    pub fn new(fill: &BrokerFill, cause: UncostedCause, unread: Vec<LinesUnread>) -> Self {
        Self {
            fill_id: fill.id().clone(),
            broker_order_id: fill.order().clone(),
            symbol: fill.fill().symbol().clone(),
            side: fill.fill().side(),
            filled_at: fill.fill().filled_against(),
            shares: fill.fill().shares(),
            price: fill.fill().price(),
            cause,
            unread,
        }
    }

    pub fn cause(&self) -> UncostedCause {
        self.cause
    }
}

/// What the journal `lines` of the sessions read, from every run, leave out of the account's `fills`: a fill of an
/// order a run acknowledged, read after its order's fill reads, as `order_filled` under that order's client id, so the
/// refit costs it against its decision, and any other as `fill_uncosted` beside the count of lines that did not read,
/// by event type; a fill already journaled either way is left out.
pub fn unfollowed(lines: &[ReadLine], fills: &[BrokerFill]) -> Vec<Observation> {
    let mut journaled: BTreeSet<FillId> = BTreeSet::new();
    let mut acknowledged: BTreeMap<BrokerOrderId, ClientOrderId> = BTreeMap::new();
    let mut unread: BTreeMap<Option<String>, u64> = BTreeMap::new();
    for line in lines {
        let observation = line
            .observation()
            .map(|(_, observation)| observation)
            .map_err(|unread| unread.event_type().map(str::to_string));
        match observation {
            Ok(Observation::OrderAcknowledged(order)) => {
                acknowledged.insert(order.broker_order_id().clone(), order.client_order_id());
            }
            Ok(Observation::OrderFilled(filled)) => {
                journaled.insert(filled.fill_id().clone());
            }
            Ok(Observation::FillUncosted(uncosted)) => {
                journaled.insert(uncosted.fill_id);
            }
            Ok(Observation::ConfigurationResolved(_))
            | Ok(Observation::PartitionWritten(_))
            | Ok(Observation::PartitionFailed(_))
            | Ok(Observation::ConditionsWritten(_))
            | Ok(Observation::TicksCopied(_))
            | Ok(Observation::TicksFound(_))
            | Ok(Observation::TicksDeleted(_))
            | Ok(Observation::HealFinished(_))
            | Ok(Observation::ArchiveSurveyed(_))
            | Ok(Observation::ViewsChecked(_))
            | Ok(Observation::DatasetRead(_))
            | Ok(Observation::ExperimentRan(_))
            | Ok(Observation::QuestionDeclared(_))
            | Ok(Observation::VerdictReached(_))
            | Ok(Observation::OrderSubmitted(_))
            | Ok(Observation::OrderClosed(_))
            | Ok(Observation::OrderFillsUnmatched(_))
            | Ok(Observation::OrderRefused(_))
            | Ok(Observation::OrderUnresolved(_))
            | Ok(Observation::OrderGuarded(_))
            | Ok(Observation::TradabilityRead(_))
            | Ok(Observation::TradabilityUnread(_))
            | Ok(Observation::BookReconciled(_))
            | Ok(Observation::TargetDecided(_))
            | Ok(Observation::DecisionSkipped(_))
            | Ok(Observation::SessionOpened(_))
            | Ok(Observation::NamesWatched(_))
            | Ok(Observation::BarBuilt(_))
            | Ok(Observation::MinuteAbandoned(_))
            | Ok(Observation::PlaybookRead(_))
            | Ok(Observation::PlaybookUploaded(_))
            | Ok(Observation::ModelUploaded(_))
            | Ok(Observation::CostModelUploaded(_))
            | Ok(Observation::CostModelRefitted(_))
            | Ok(Observation::CostModelRefitRefused(_))
            | Ok(Observation::CostModelFollowed(_))
            | Ok(Observation::SessionHalted(_))
            | Ok(Observation::BookFlattened(_))
            | Ok(Observation::ViabilityRead(_))
            | Ok(Observation::ReadsTallied(_))
            | Ok(Observation::MarkoutRead(_))
            | Ok(Observation::DriftRead(_))
            | Ok(Observation::EquityObserved(_))
            | Ok(Observation::CapitalFlowsRead(_))
            | Ok(Observation::LedgerFolded(_))
            | Ok(Observation::LedgerRefused(_))
            | Ok(Observation::SessionClosed(_)) => {}
            Err(event_type) => *unread.entry(event_type).or_default() += 1,
        }
    }
    let unread: Vec<LinesUnread> = unread
        .into_iter()
        .map(|(event_type, lines)| LinesUnread { event_type, lines })
        .collect();
    fills
        .iter()
        .filter(|fill| !journaled.contains(fill.id()))
        .map(|fill| match acknowledged.get(fill.order()) {
            Some(client_order_id) => Observation::OrderFilled(OrderFilled::new(
                *client_order_id,
                fill.id().clone(),
                fill.fill().filled_against(),
                fill.fill().shares(),
                fill.fill().price(),
            )),
            None => Observation::FillUncosted(FillUncosted::new(
                fill,
                UncostedCause::Unacknowledged,
                unread.clone(),
            )),
        })
        .collect()
}

/// One fill of an order as the broker stamped it; the order's `order_submitted` record holds its symbol, side and
/// decision quote.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderFilled {
    client_order_id: ClientOrderId,
    fill_id: FillId,
    filled_at: DateTime<Utc>,
    shares: Shares,
    price: Price,
}

impl OrderFilled {
    pub fn new(
        client_order_id: ClientOrderId,
        fill_id: FillId,
        filled_at: DateTime<Utc>,
        shares: Shares,
        price: Price,
    ) -> Self {
        Self {
            client_order_id,
            fill_id,
            filled_at,
            shares,
            price,
        }
    }

    pub fn client_order_id(&self) -> ClientOrderId {
        self.client_order_id
    }

    pub fn fill_id(&self) -> &FillId {
        &self.fill_id
    }

    pub fn filled_at(&self) -> DateTime<Utc> {
        self.filled_at
    }

    pub fn shares(&self) -> Shares {
        self.shares
    }

    pub fn price(&self) -> Price {
        self.price
    }
}

/// How long after a fill its markout reads the touch, in whole seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MarkoutHorizon(u32);

impl MarkoutHorizon {
    pub const fn from_seconds(seconds: u32) -> Self {
        Self(seconds)
    }

    /// The instant this horizon after `filled_at`.
    pub fn after(self, filled_at: DateTime<Utc>) -> DateTime<Utc> {
        filled_at + chrono::TimeDelta::seconds(i64::from(self.0))
    }
}

/// The touch a horizon after a fill, or why it was not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "marked", rename_all = "snake_case")]
pub enum Marked {
    /// The quote in force at the instant, as a decision would have held it, so a markout's mid is the decision's mid.
    Read { quote: DecisionQuote },
    /// The fill was learned after the session's fold had passed the instant, at `folded_through`.
    Missed { folded_through: DateTime<Utc> },
    /// The run stopped folding at `ended_at`, before the instant, ending its session as `ending`.
    Ended {
        ended_at: DateTime<Utc>,
        ending: SessionEnding,
    },
}

/// One fill's markout: the touch `horizon` after it was filled, keyed to its order and fill.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkoutRead {
    client_order_id: ClientOrderId,
    fill_id: FillId,
    filled_at: DateTime<Utc>,
    horizon: MarkoutHorizon,
    #[serde(flatten)]
    marked: Marked,
}

impl MarkoutRead {
    pub fn new(filled: &OrderFilled, horizon: MarkoutHorizon, marked: Marked) -> Self {
        Self {
            client_order_id: filled.client_order_id,
            fill_id: filled.fill_id.clone(),
            filled_at: filled.filled_at,
            horizon,
            marked,
        }
    }

    pub fn marked(&self) -> Marked {
        self.marked
    }

    pub fn horizon(&self) -> MarkoutHorizon {
        self.horizon
    }

    pub fn fill_id(&self) -> &FillId {
        &self.fill_id
    }
}

/// An order that executed `executed` whose fills could not all be read, with why; the fills that were read are
/// journaled beside it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderFillsUnmatched {
    client_order_id: ClientOrderId,
    executed: Shares,
    cause: FillsUnmatchedCause,
}

impl OrderFillsUnmatched {
    pub fn new(
        client_order_id: ClientOrderId,
        executed: Shares,
        cause: FillsUnmatchedCause,
    ) -> Self {
        Self {
            client_order_id,
            executed,
            cause,
        }
    }
}

/// Why an order's fills did not account for its execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FillsUnmatchedCause {
    /// The fills read sum to `read` shares, fewer than those executed, after every read allowed.
    Short { read: Shares, reads: u32 },
    /// The fills read sum to `read` shares, more than those executed: the book took the execution, while the refit
    /// costs every fill read.
    Over { read: Shares, reads: u32 },
    /// The `fills` read sum past what a share count holds, so the broker reported more than any order executes.
    Overflowed { fills: u64 },
    /// The last read allowed failed; the fills earlier reads found are journaled all the same.
    Unread(BrokerFailure),
}

/// An order closed at the broker at `closed_at`, having executed `executed`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderClosed {
    client_order_id: ClientOrderId,
    ending: OrderEnding,
    executed: Option<OrderExecution>,
    closed_at: DateTime<Utc>,
}

impl OrderClosed {
    /// `None` for a state still working.
    pub fn of(client_order_id: ClientOrderId, state: OrderState) -> Option<Self> {
        let (ending, closed_at) = state.closed()?;
        Some(Self {
            client_order_id,
            ending,
            executed: state.executed(),
            closed_at,
        })
    }
}

/// An order the broker refused outright, with its status and the body it sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRefused {
    client_order_id: ClientOrderId,
    status: u16,
    body: String,
}

impl OrderRefused {
    pub fn new(client_order_id: ClientOrderId, status: u16, body: String) -> Self {
        Self {
            client_order_id,
            status,
            body,
        }
    }
}

/// An order whose end could not be established, with why and the last execution read; it may still be working at
/// the broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderUnresolved {
    client_order_id: ClientOrderId,
    cause: UnresolvedCause,
    executed: Option<OrderExecution>,
}

impl OrderUnresolved {
    pub fn new(
        client_order_id: ClientOrderId,
        cause: UnresolvedCause,
        executed: Option<OrderExecution>,
    ) -> Self {
        Self {
            client_order_id,
            cause,
            executed,
        }
    }
}

/// Why an order's end could not be established.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnresolvedCause {
    /// The submission's answer was lost and the order could not be read back by its id.
    SubmittedThenUnreadable { failure: BrokerFailure },
    /// Still open `reads` reads after its cancel, with the last trouble met while it was followed.
    OpenPastCancel {
        reads: u32,
        last: Option<OrderTrouble>,
    },
}

/// Trouble met while following an order: a report its state refused, a failed cancel, or a failed read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderTrouble {
    ReportRefused(OrderRefusal),
    CancelFailed(BrokerFailure),
    Unreadable(BrokerFailure),
}

/// A broker client error as journaled, since the error itself does not serialize; the broker module builds one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerFailure {
    /// Journaled before the stated account picked the trading API, when live keys were refused; kept so those read.
    NotPaper,
    Unanswered {
        cause: String,
    },
    Refused {
        status: u16,
        body: String,
    },
    Exhausted {
        attempts: u32,
        last: String,
    },
    /// A body that did not parse as the documented payload.
    Unparsed {
        reason: String,
    },
    Malformed {
        field: String,
        raw: String,
    },
    Symbol(SymbolRefusal),
    /// A status the broker documents that this client does not map.
    UnmappedStatus {
        status: String,
    },
}

/// An order as sent: what to trade and the identifier it goes under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderRequest {
    order: Order,
    client_order_id: ClientOrderId,
    pricing: Pricing,
}

impl OrderRequest {
    pub fn priced(order: Order, client_order_id: ClientOrderId, pricing: Pricing) -> Self {
        Self {
            order,
            client_order_id,
            pricing,
        }
    }

    pub fn order(&self) -> &Order {
        &self.order
    }

    pub fn client_order_id(&self) -> ClientOrderId {
        self.client_order_id
    }

    pub fn pricing(&self) -> Pricing {
        self.pricing
    }
}

/// How an order is priced: at the market and why, or no worse than a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pricing {
    Market(MarketCause),
    Limit(LimitPrice),
}

/// Why an order goes at the market rather than under a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketCause {
    /// A reducing leg, never held for want of a fill at its price.
    Reducing,
    /// An increasing leg whose decision held no standing quote, the submission's `quote` saying why; read from records
    /// written before such a leg was held as `GuardCause::Unquoted`, and never priced now.
    Unquoted,
}

/// Why a leg adding exposure has no price to go out under: its `touch` rounds to no limit on the broker's increment,
/// or its decision's `quote` stood no two-sided touch to limit it to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unpriced {
    RoundsToNothing { touch: Price },
    Unquoted { quote: DecisionQuote },
}

impl Pricing {
    /// How `order` goes out given the decision's `quote` for its symbol: a leg adding exposure is limited to the far
    /// side of a standing quote, rounded onto the broker's increment on the side that keeps it no worse than the touch
    /// it was decided on, and is held when its touch rounds to nothing or none stands; a reducing leg always goes at the
    /// market, so a position is never left held for want of a fill at its price.
    pub fn of(order: &Order, quote: DecisionQuote) -> Result<Self, Unpriced> {
        let (touch, limit) = match (order.leg(), quote.standing()) {
            (Leg::Increasing, Some(standing)) => match order.side() {
                Side::Buy => (standing.ask(), LimitPrice::at_or_below(standing.ask())),
                Side::Sell => (standing.bid(), LimitPrice::at_or_above(standing.bid())),
            },
            (Leg::Increasing, None) => return Err(Unpriced::Unquoted { quote }),
            (Leg::Reducing, Some(_) | None) => return Ok(Self::Market(MarketCause::Reducing)),
        };
        // Only an ask under the smallest increment rounds to nothing, and no exchange quotes one.
        limit
            .map(Self::Limit)
            .ok_or(Unpriced::RoundsToNothing { touch })
    }
}

/// A limit's increment at or above a dollar, a cent; Alpaca refuses a finer one.
const CENT_TICKS: i64 = 10_000;
/// A limit's increment under a dollar, a hundredth of a cent.
const HUNDREDTH_OF_A_CENT_TICKS: i64 = 100;
/// The price from which a limit takes whole cents.
const DOLLAR_TICKS: i64 = 1_000_000;

/// A price an order may be limited to, on the broker's increment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Price", into = "Price")]
pub struct LimitPrice(Price);

impl From<LimitPrice> for Price {
    fn from(limit: LimitPrice) -> Self {
        limit.0
    }
}

/// Why a price cannot be a limit, naming it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LimitPriceRefusal {
    #[error("{price} is finer than the {increment_ticks}-tick increment a limit at it takes")]
    OffIncrement { price: Price, increment_ticks: i64 },
}

impl TryFrom<Price> for LimitPrice {
    type Error = LimitPriceRefusal;

    fn try_from(price: Price) -> Result<Self, Self::Error> {
        let increment_ticks = increment_ticks(price.ticks());
        match price.ticks() % increment_ticks == 0 {
            true => Ok(Self(price)),
            false => Err(LimitPriceRefusal::OffIncrement {
                price,
                increment_ticks,
            }),
        }
    }
}

impl LimitPrice {
    pub fn price(self) -> Price {
        self.0
    }

    /// The highest limit at or below `price`, none when that is zero.
    pub fn at_or_below(price: Price) -> Option<Self> {
        let ticks = price.ticks();
        let floored = ticks - ticks % increment_ticks(ticks);
        Price::from_ticks(floored).ok().map(Self)
    }

    /// The lowest limit at or above `price`; rounding up under a dollar reaches at most the dollar, a whole cent.
    pub fn at_or_above(price: Price) -> Option<Self> {
        let ticks = price.ticks();
        let increment = increment_ticks(ticks);
        let ceiled = ticks + (increment - ticks % increment) % increment;
        Price::from_ticks(ceiled).ok().map(Self)
    }
}

/// The increment a limit at `ticks` takes.
fn increment_ticks(ticks: i64) -> i64 {
    match ticks >= DOLLAR_TICKS {
        true => CENT_TICKS,
        false => HUNDREDTH_OF_A_CENT_TICKS,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::*;
    use crate::common::book::{Book, Cash, Position, Side};
    use crate::common::market::Symbol;
    use crate::common::monoid::Monoid;
    use crate::common::strategy::{Target, orders};

    /// An order's life after its submission is written in these shapes, each keyed to the order, and reads back whole.
    #[test]
    fn test_an_orders_life_records_keep_their_wire_shape() {
        use crate::common::journal::{Observation, RunId};
        let id = ClientOrderId::new(RunId::new(uuid::Uuid::from_u128(2)), 7);
        let at = |text: &str| -> DateTime<Utc> { format!("2026-10-06T{text}Z").parse().unwrap() };
        let filled = OrderFilled::new(
            id,
            FillId::new("fill-1".to_string()),
            at("14:00:01"),
            Shares::whole(2).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
        );
        let observations = [
            Observation::OrderAcknowledged(OrderAcknowledged::new(
                id,
                BrokerOrderId::new("broker-1".to_string()),
                at("14:00:00"),
                250_000,
                Acknowledgement::ReadBack,
            )),
            Observation::OrderFilled(filled.clone()),
            Observation::OrderFillsUnmatched(OrderFillsUnmatched::new(
                id,
                Shares::whole(3).unwrap(),
                FillsUnmatchedCause::Short {
                    read: Shares::whole(2).unwrap(),
                    reads: 3,
                },
            )),
            Observation::OrderFillsUnmatched(OrderFillsUnmatched::new(
                id,
                Shares::whole(1).unwrap(),
                FillsUnmatchedCause::Over {
                    read: Shares::whole(2).unwrap(),
                    reads: 1,
                },
            )),
            Observation::MarkoutRead(MarkoutRead::new(
                &filled,
                MarkoutHorizon::from_seconds(60),
                Marked::Read {
                    quote: DecisionQuote::Quoted(
                        crate::common::market::state::LastQuote::of_standing(
                            &StandingQuote::new(
                                at("14:00:59"),
                                Price::from_ticks(9_990_000).unwrap(),
                                Price::from_ticks(10_010_000).unwrap(),
                                Shares::whole(1).unwrap(),
                                Shares::whole(3).unwrap(),
                            )
                            .unwrap(),
                        ),
                    ),
                },
            )),
            Observation::MarkoutRead(MarkoutRead::new(
                &filled,
                MarkoutHorizon::from_seconds(60),
                Marked::Read {
                    quote: DecisionQuote::Unquoted {
                        cause: QuoteAbsence::StreamLost {
                            since: at("14:00:30"),
                        },
                    },
                },
            )),
            Observation::MarkoutRead(MarkoutRead::new(
                &filled,
                MarkoutHorizon::from_seconds(60),
                Marked::Missed {
                    folded_through: at("14:02:00"),
                },
            )),
            Observation::MarkoutRead(MarkoutRead::new(
                &filled,
                MarkoutHorizon::from_seconds(60),
                Marked::Ended {
                    ended_at: at("14:00:30"),
                    ending: SessionEnding::StoppedTrading,
                },
            )),
        ];
        let id = r#""client_order_id":"fund:00000000-0000-0000-0000-000000000002:7""#;
        let fill = r#""fill_id":"fill-1","filled_at":"2026-10-06T14:00:01Z""#;
        let payloads: Vec<String> = observations
            .iter()
            .map(|observation| serde_json::to_string(observation).unwrap())
            .collect();
        assert_eq!(
            payloads,
            [
                format!(
                    r#"{{"event_type":"order_acknowledged","payload":{{{id},"broker_order_id":"broker-1","sent_at":"2026-10-06T14:00:00Z","round_trip_microseconds":250000,"acknowledgement":"read_back"}}}}"#
                ),
                format!(
                    r#"{{"event_type":"order_filled","payload":{{{id},{fill},"shares":2000000,"price":10000000}}}}"#
                ),
                format!(
                    r#"{{"event_type":"order_fills_unmatched","payload":{{{id},"executed":3000000,"cause":{{"short":{{"read":2000000,"reads":3}}}}}}}}"#
                ),
                format!(
                    r#"{{"event_type":"order_fills_unmatched","payload":{{{id},"executed":1000000,"cause":{{"over":{{"read":2000000,"reads":1}}}}}}}}"#
                ),
                format!(
                    r#"{{"event_type":"markout_read","payload":{{{id},{fill},"horizon":60,"marked":"read","quote":{{"quoted":{{"quoted_at":"2026-10-06T14:00:59Z","bid":9990000,"ask":10010000,"bid_size":1000000,"ask_size":3000000}}}}}}}}"#
                ),
                format!(
                    r#"{{"event_type":"markout_read","payload":{{{id},{fill},"horizon":60,"marked":"read","quote":{{"unquoted":{{"cause":{{"stream_lost":{{"since":"2026-10-06T14:00:30Z"}}}}}}}}}}}}"#
                ),
                format!(
                    r#"{{"event_type":"markout_read","payload":{{{id},{fill},"horizon":60,"marked":"missed","folded_through":"2026-10-06T14:02:00Z"}}}}"#
                ),
                format!(
                    r#"{{"event_type":"markout_read","payload":{{{id},{fill},"horizon":60,"marked":"ended","ended_at":"2026-10-06T14:00:30Z","ending":"stopped_trading"}}}}"#
                ),
            ]
        );
        for (observation, payload) in observations.iter().zip(&payloads) {
            assert_eq!(
                &serde_json::from_str::<Observation>(payload).unwrap(),
                observation
            );
        }
    }

    /// A fill the account reports and no run journaled is journaled once: as `order_filled` under its order's client id
    /// when a run acknowledged the order, so a fill read after its order's reads is costed, and otherwise, as the
    /// backstop's close of every position, as `fill_uncosted` with why.
    #[test]
    fn test_a_fill_no_run_journaled_is_journaled_once_by_its_order() {
        use crate::common::journal::{Record, read};
        use std::num::NonZeroU64;
        let run = RunId::new(uuid::Uuid::from_u128(2));
        let id = ClientOrderId::new(run, 7);
        let at = |text: &str| -> DateTime<Utc> { format!("2026-10-06T{text}Z").parse().unwrap() };
        let fill = |fill: &str, order: &str, side: Side| {
            BrokerFill::new(
                FillId::new(fill.to_string()),
                BrokerOrderId::new(order.to_string()),
                Fill::new(
                    at("14:00:01"),
                    Symbol::new("AAA").unwrap(),
                    side,
                    Shares::whole(1).unwrap(),
                    Price::from_ticks(10_000_000).unwrap(),
                    DollarVolume::default(),
                )
                .unwrap(),
            )
        };
        let followed = fill("followed", "broker-1", Side::Buy);
        let late = fill("late", "broker-1", Side::Buy);
        let closing = fill("closing", "broker-close", Side::Sell);
        let observations = [
            Observation::OrderAcknowledged(OrderAcknowledged::new(
                id,
                BrokerOrderId::new("broker-1".to_string()),
                at("14:00:00"),
                250_000,
                Acknowledgement::Answered,
            )),
            Observation::OrderFilled(OrderFilled::new(
                id,
                FillId::new("followed".to_string()),
                at("14:00:01"),
                Shares::whole(1).unwrap(),
                Price::from_ticks(10_000_000).unwrap(),
            )),
        ];
        let mut lines: Vec<String> = observations
            .into_iter()
            .enumerate()
            .map(|(index, observation)| {
                let sequence = NonZeroU64::new(index as u64 + 1).unwrap();
                Record::new(run, sequence, at("14:00:02"), None, observation).encode()
            })
            .collect();
        let fills = [followed, late, closing.clone()];
        let journaled = unfollowed(&read(&lines.join("\n")), &fills);
        assert_eq!(
            journaled,
            [
                Observation::OrderFilled(OrderFilled::new(
                    id,
                    FillId::new("late".to_string()),
                    at("14:00:01"),
                    Shares::whole(1).unwrap(),
                    Price::from_ticks(10_000_000).unwrap(),
                )),
                Observation::FillUncosted(FillUncosted::new(
                    &closing,
                    UncostedCause::Unacknowledged,
                    Vec::new()
                )),
            ]
        );
        let payload = serde_json::to_value(&journaled[1]).unwrap()["payload"].clone();
        assert_eq!(
            (
                payload["broker_order_id"].as_str(),
                payload["side"].as_str(),
                payload["cause"].as_str()
            ),
            (Some("broker-close"), Some("sell"), Some("unacknowledged"))
        );
        for (index, observation) in journaled.into_iter().enumerate() {
            let sequence = NonZeroU64::new(index as u64 + 10).unwrap();
            lines.push(Record::new(run, sequence, at("16:01:00"), None, observation).encode());
        }
        assert_eq!(unfollowed(&read(&lines.join("\n")), &fills), []);
    }

    /// An uncosted fill journals beside it how many of the session's lines did not read, by the event type each names,
    /// so an acknowledgement in a schema this build does not read is visible rather than silently uncosted.
    #[test]
    fn test_an_uncosted_fill_counts_the_lines_that_did_not_read() {
        use crate::common::journal::read;
        let at = |text: &str| -> DateTime<Utc> { format!("2026-10-06T{text}Z").parse().unwrap() };
        let fill = BrokerFill::new(
            FillId::new("late".to_string()),
            BrokerOrderId::new("broker-1".to_string()),
            Fill::new(
                at("14:00:01"),
                Symbol::new("AAA").unwrap(),
                Side::Buy,
                Shares::whole(1).unwrap(),
                Price::from_ticks(10_000_000).unwrap(),
                DollarVolume::default(),
            )
            .unwrap(),
        );
        let older = |sequence: u64| {
            serde_json::json!({
                "schema_version": 1,
                "run_id": RunId::new(uuid::Uuid::from_u128(2)),
                "sequence": sequence,
                "timestamp": "2026-10-06T14:00:00Z",
                "event_type": "order_acknowledged",
                "payload": {"broker_order_id": "broker-1"},
            })
            .to_string()
        };
        let lines = [older(1), older(2), "not json".to_string()].join("\n");
        let journaled = unfollowed(&read(&lines), &[fill]);
        assert_eq!(journaled.len(), 1);
        let payload = serde_json::to_value(&journaled[0]).unwrap()["payload"].clone();
        assert_eq!(payload["cause"].as_str(), Some("unacknowledged"));
        assert_eq!(
            payload["unread"],
            serde_json::json!([
                {"event_type": null, "lines": 1},
                {"event_type": "order_acknowledged", "lines": 2},
            ])
        );
    }

    /// Each uncosted cause's name is the one serde journals.
    #[test]
    fn test_uncosted_cause_names_agree_with_their_journaled_form() {
        use strum::IntoEnumIterator;
        for cause in UncostedCause::iter() {
            let journaled = serde_json::to_value(cause).unwrap();
            assert_eq!(journaled.as_str(), Some(cause.to_string().as_str()));
            assert_eq!(cause.to_string().parse::<UncostedCause>(), Ok(cause));
        }
    }

    /// Each acknowledgement's name is the one serde journals.
    #[test]
    fn test_acknowledgement_names_agree_with_their_journaled_form() {
        use strum::IntoEnumIterator;
        let names: Vec<(String, String)> = Acknowledgement::iter()
            .map(|acknowledgement| {
                let journaled = serde_json::to_value(acknowledgement).unwrap();
                (
                    acknowledgement.to_string(),
                    journaled.as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert_eq!(
            names,
            [
                ("answered".to_string(), "answered".to_string()),
                ("read_back".to_string(), "read_back".to_string())
            ]
        );
        assert_eq!("read_back".parse(), Ok(Acknowledgement::ReadBack));
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn instant(minute: i64) -> DateTime<Utc> {
        "2026-10-05T14:00:00Z".parse::<DateTime<Utc>>().unwrap()
            + chrono::TimeDelta::minutes(minute)
    }

    fn whole(count: u64) -> Shares {
        Shares::whole(count).unwrap()
    }

    /// A limit takes whole cents from a dollar up and hundredths of a cent below it: $45.12 and $0.4512 are limits,
    /// $45.125 and $0.45125 are refused naming the increment, and $1.0001 is refused where $0.9999 is not.
    #[test]
    fn test_a_limit_price_off_the_brokers_increment_is_refused() {
        let limit = |ticks| LimitPrice::try_from(Price::from_ticks(ticks).unwrap());
        let off = |ticks, increment_ticks| {
            Err(LimitPriceRefusal::OffIncrement {
                price: Price::from_ticks(ticks).unwrap(),
                increment_ticks,
            })
        };
        assert_eq!(
            limit(45_120_000).map(LimitPrice::price),
            Ok(Price::from_ticks(45_120_000).unwrap())
        );
        assert_eq!(
            limit(451_200).map(LimitPrice::price),
            Ok(Price::from_ticks(451_200).unwrap())
        );
        assert_eq!(
            limit(1_000_000).map(LimitPrice::price),
            Ok(Price::from_ticks(1_000_000).unwrap())
        );
        assert_eq!(
            limit(999_900).map(LimitPrice::price),
            Ok(Price::from_ticks(999_900).unwrap())
        );
        assert_eq!(limit(45_125_000), off(45_125_000, 10_000));
        assert_eq!(limit(451_250), off(451_250, 100));
        assert_eq!(limit(1_000_100), off(1_000_100, 10_000));
        assert_eq!(limit(999_999), off(999_999, 100));
    }

    fn executed(count: u64, ticks: i64) -> Option<OrderExecution> {
        OrderExecution::new(whole(count), Price::from_ticks(ticks).unwrap())
    }

    fn report(status: OrderStatus, execution: Option<OrderExecution>, minute: i64) -> OrderReport {
        OrderReport::new(status, execution, instant(minute))
    }

    /// A buy of `count` AAPL shares from an empty book.
    fn buy(count: u64) -> Order {
        orders(
            &Book::empty(),
            &Target::new(BTreeMap::from([(symbol("AAPL"), whole(count))])),
        )
        .remove(0)
    }

    fn observe_all(order: &Order, reports: &[OrderReport]) -> Result<OrderState, OrderRefusal> {
        reports
            .iter()
            .try_fold(OrderState::submitted(), |state, report| {
                state.observe(order, *report)
            })
    }

    /// Names agree between strum and serde, and a zero execution or a foreign client order id does not deserialize.
    #[test]
    fn test_the_journaled_order_values_read_back_as_written() {
        use strum::IntoEnumIterator;

        let endings: Vec<&str> = OrderEnding::iter().map(Into::into).collect();
        assert_eq!(endings, ["filled", "canceled", "expired", "rejected"]);
        let sides: Vec<&str> = Side::iter().map(Into::into).collect();
        assert_eq!(sides, ["buy", "sell"]);
        for ending in OrderEnding::iter() {
            assert_eq!(
                serde_json::to_string(&ending).unwrap(),
                format!("\"{ending}\"")
            );
            assert_eq!(ending.to_string().parse(), Ok(ending));
        }
        for side in Side::iter() {
            assert_eq!(serde_json::to_string(&side).unwrap(), format!("\"{side}\""));
            assert_eq!(side.to_string().parse(), Ok(side));
        }
        assert!(
            serde_json::from_str::<OrderExecution>(r#"{"shares":0,"average_price":1}"#).is_err()
        );
        assert!(
            serde_json::from_str::<OrderExecution>(r#"{"shares":1,"average_price":0}"#).is_err()
        );
        assert!(serde_json::from_str::<ClientOrderId>(r#""c_7885f50f""#).is_err());
    }

    #[test]
    fn test_a_sequence_draws_each_place_once_under_its_run() {
        let run = RunId::new(Uuid::from_u128(3));
        let mut sequence = OrderSequence::default();
        let drawn: Vec<ClientOrderId> = (0..3).map(|_| sequence.draw(run)).collect();
        assert_eq!(
            drawn,
            [
                ClientOrderId::new(run, 0),
                ClientOrderId::new(run, 1),
                ClientOrderId::new(run, 2),
            ]
        );
    }

    /// A leg adding exposure is limited to the far side of the touch it was decided on, rounded inside it when the
    /// touch is off the broker's increment, and a reducing leg goes at the market; a leg adding exposure with no standing
    /// touch, the stream lost or the quote one-sided or crossed, is held with the quote that left it unpriced.
    #[test]
    fn test_an_increasing_leg_is_limited_to_its_decision_touch() {
        use crate::common::market::state::LastQuote;
        use crate::common::strategy::{Holding, Target, orders};

        let quoted = |bid: i64, ask: i64| {
            DecisionQuote::Quoted(LastQuote::of_standing(
                &crate::common::market::quote_bars::StandingQuote::new(
                    "2026-10-05T14:00:00Z".parse().unwrap(),
                    Price::from_ticks(bid).unwrap(),
                    Price::from_ticks(ask).unwrap(),
                    whole(1),
                    whole(1),
                )
                .unwrap(),
            ))
        };
        let book = crate::common::book::Book::reported(
            crate::common::book::Cash::from_units(0),
            [(
                symbol("AAA"),
                crate::common::book::Position::from_units(2_000_000),
            )],
        );
        let target = |holding: Holding| Target::new(BTreeMap::from([(symbol("AAA"), holding)]));
        let buy = orders(&book, &target(Holding::from(whole(3)))).remove(0);
        let sell_through = orders(&book, &target(Holding::short(whole(1)).unwrap()));
        let (reduce, short) = (&sell_through[0], &sell_through[1]);
        let limit = |ticks: i64| {
            Ok(Pricing::Limit(
                LimitPrice::try_from(Price::from_ticks(ticks).unwrap()).unwrap(),
            ))
        };
        assert_eq!(
            Pricing::of(&buy, quoted(10_000_000, 10_010_000)),
            limit(10_010_000)
        );
        assert_eq!(
            Pricing::of(short, quoted(10_000_000, 10_010_000)),
            limit(10_000_000)
        );
        assert_eq!(
            Pricing::of(reduce, quoted(10_000_000, 10_010_000)),
            Ok(Pricing::Market(MarketCause::Reducing))
        );
        let unstanding = [
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::StreamLost { since: instant(0) },
            },
            DecisionQuote::OneSided {
                quoted_at: instant(0),
            },
            DecisionQuote::Crossed {
                quoted_at: instant(0),
                bid: Price::from_ticks(10_010_000).unwrap(),
                ask: Price::from_ticks(10_000_000).unwrap(),
            },
        ];
        for quote in unstanding {
            assert_eq!(
                (Pricing::of(&buy, quote), Pricing::of(short, quote)),
                (
                    Err(Unpriced::Unquoted { quote }),
                    Err(Unpriced::Unquoted { quote })
                )
            );
            assert_eq!(
                Pricing::of(reduce, quote),
                Ok(Pricing::Market(MarketCause::Reducing))
            );
        }
        assert_eq!(
            Pricing::of(&buy, quoted(10, 50)),
            Err(Unpriced::RoundsToNothing {
                touch: Price::from_ticks(50).unwrap()
            })
        );
        assert_eq!(
            Pricing::of(&buy, quoted(10_000_000, 10_005_000)),
            limit(10_000_000)
        );
        assert_eq!(
            Pricing::of(short, quoted(10_005_000, 10_020_000)),
            limit(10_010_000)
        );
        assert_eq!(
            Pricing::of(&buy, quoted(990_000, 1_000_050)),
            limit(1_000_000)
        );
        assert_eq!(
            Pricing::of(short, quoted(999_950, 1_010_000)),
            limit(1_000_000)
        );
        assert_eq!(
            Pricing::of(reduce, quoted(10_005_000, 10_020_000)),
            Ok(Pricing::Market(MarketCause::Reducing))
        );
    }

    /// A submission journaled before the decision's quote was reads it back as unmeasured.
    #[test]
    fn test_a_submission_without_its_quote_reads_it_as_unmeasured() {
        let old = r#"{"client_order_id":"fund:67e55044-10b1-426f-9247-bb680e5fe0c8:42","symbol":"SPY","side":"buy","shares":5000000}"#;
        let read: OrderSubmitted = serde_json::from_str(old).unwrap();
        assert_eq!(
            read,
            OrderSubmitted {
                client_order_id: ClientOrderId::new(
                    RunId::new(Uuid::parse_str("67e55044-10b1-426f-9247-bb680e5fe0c8").unwrap()),
                    42
                ),
                symbol: symbol("SPY"),
                side: Side::Buy,
                shares: whole(5),
                quote: None,
                pricing: None,
                entry_spread: SinceSchema::Predated,
            }
        );
    }

    /// A submission carries the decision's quote, or the cause of its absence, and reads back; a crossed quote does not.
    #[test]
    fn test_a_submission_journals_the_decision_quote() {
        let request = OrderRequest::priced(
            orders(
                &Book::default(),
                &Target::new(BTreeMap::from([(symbol("SPY"), whole(5))])),
            )[0]
            .clone(),
            ClientOrderId::new(
                RunId::new(Uuid::parse_str("67e55044-10b1-426f-9247-bb680e5fe0c8").unwrap()),
                42,
            ),
            Pricing::Market(MarketCause::Unquoted),
        );
        let quote = crate::common::market::record::Quote::new(
            symbol("SPY"),
            instant(0),
            Price::from_ticks(670_000_000).unwrap(),
            Price::from_ticks(670_010_000).unwrap(),
            whole(1),
            whole(2),
        )
        .unwrap();
        let prefix = r#"{"client_order_id":"fund:67e55044-10b1-426f-9247-bb680e5fe0c8:42","symbol":"SPY","side":"buy","shares":5000000"#;
        for (quote, written) in [
            (
                DecisionQuote::Quoted(LastQuote::of(&quote)),
                format!(
                    r#"{prefix},"quote":{{"quoted":{{"quoted_at":"2026-10-05T14:00:00Z","bid":670000000,"ask":670010000,"bid_size":1000000,"ask_size":2000000}}}},"pricing":{{"market":"unquoted"}},"entry_spread":"unpriced"}}"#
                ),
            ),
            (
                DecisionQuote::OneSided {
                    quoted_at: instant(0),
                },
                format!(
                    r#"{prefix},"quote":{{"one_sided":{{"quoted_at":"2026-10-05T14:00:00Z"}}}},"pricing":{{"market":"unquoted"}},"entry_spread":"unpriced"}}"#
                ),
            ),
            (
                DecisionQuote::Crossed {
                    quoted_at: instant(0),
                    bid: Price::from_ticks(670_010_001).unwrap(),
                    ask: Price::from_ticks(670_010_000).unwrap(),
                },
                format!(
                    r#"{prefix},"quote":{{"crossed":{{"quoted_at":"2026-10-05T14:00:00Z","bid":670010001,"ask":670010000}}}},"pricing":{{"market":"unquoted"}},"entry_spread":"unpriced"}}"#
                ),
            ),
            (
                DecisionQuote::Unquoted {
                    cause: QuoteAbsence::NoneFolded,
                },
                format!(
                    r#"{prefix},"quote":{{"unquoted":{{"cause":"none_folded"}}}},"pricing":{{"market":"unquoted"}},"entry_spread":"unpriced"}}"#
                ),
            ),
            (
                DecisionQuote::Unquoted {
                    cause: QuoteAbsence::StreamLost { since: instant(0) },
                },
                format!(
                    r#"{prefix},"quote":{{"unquoted":{{"cause":{{"stream_lost":{{"since":"2026-10-05T14:00:00Z"}}}}}}}},"pricing":{{"market":"unquoted"}},"entry_spread":"unpriced"}}"#
                ),
            ),
        ] {
            let submitted = OrderSubmitted::of(&request, quote, EntrySpread::Unpriced);
            assert_eq!(serde_json::to_string(&submitted).unwrap(), written);
            assert_eq!(
                serde_json::from_str::<OrderSubmitted>(&written).unwrap(),
                submitted
            );
        }
        for (entry_spread, journaled) in [
            (
                EntrySpread::Admitted(AdmittedEntry::new(
                    Spread::from_ticks(20_000),
                    crate::common::drift::priced_fixture(15_000, 5_000, 2_000),
                )),
                r#"{"admitted":{"spread":20000,"priced":{"edge":15000,"point":5000,"floor":2000}}}"#,
            ),
            (
                EntrySpread::Exercised(Spread::from_ticks(30_000)),
                r#"{"exercised":30000}"#,
            ),
            (EntrySpread::Unmeasured, r#""unmeasured""#),
        ] {
            let submitted = OrderSubmitted::of(
                &request,
                DecisionQuote::Quoted(LastQuote::of(&quote)),
                entry_spread,
            );
            let written = format!(
                r#"{prefix},"quote":{{"quoted":{{"quoted_at":"2026-10-05T14:00:00Z","bid":670000000,"ask":670010000,"bid_size":1000000,"ask_size":2000000}}}},"pricing":{{"market":"unquoted"}},"entry_spread":{journaled}}}"#
            );
            assert_eq!(serde_json::to_string(&submitted).unwrap(), written);
            assert_eq!(
                serde_json::from_str::<OrderSubmitted>(&written).unwrap(),
                submitted
            );
        }
        // An admitted entry journaled before its priced terms were, as its spread alone, still reads, without them.
        let legacy = EntrySpread::Admitted(AdmittedEntry {
            spread: Spread::from_ticks(20_000),
            priced: SinceSchema::Predated,
        });
        for written in [r#"{"admitted":20000}"#, r#"{"admitted":{"spread":20000}}"#] {
            assert_eq!(
                serde_json::from_str::<EntrySpread>(written).unwrap(),
                legacy
            );
        }
        assert_eq!(
            serde_json::to_string(&legacy).unwrap(),
            r#"{"admitted":{"spread":20000}}"#
        );
        let crossed = format!(
            r#"{prefix},"quote":{{"quoted":{{"quoted_at":"2026-10-05T14:00:00Z","bid":670010001,"ask":670010000,"bid_size":1000000,"ask_size":2000000}}}}}}"#
        );
        assert!(serde_json::from_str::<OrderSubmitted>(&crossed).is_err());
    }

    /// A submission journals how it went out: its limit, or why it went at the market; a limit off the broker's
    /// increment does not read back.
    #[test]
    fn test_a_submission_journals_its_limit_or_why_it_has_none() {
        let order = orders(
            &Book::default(),
            &Target::new(BTreeMap::from([(symbol("SPY"), whole(5))])),
        )[0]
        .clone();
        let id = ClientOrderId::new(
            RunId::new(Uuid::parse_str("67e55044-10b1-426f-9247-bb680e5fe0c8").unwrap()),
            42,
        );
        let quote = DecisionQuote::Unquoted {
            cause: QuoteAbsence::NoneFolded,
        };
        let prefix = r#"{"client_order_id":"fund:67e55044-10b1-426f-9247-bb680e5fe0c8:42","symbol":"SPY","side":"buy","shares":5000000,"quote":{"unquoted":{"cause":"none_folded"}},"pricing":"#;
        for (pricing, written) in [
            (
                Pricing::Limit(
                    LimitPrice::try_from(Price::from_ticks(670_010_000).unwrap()).unwrap(),
                ),
                r#"{"limit":670010000}"#,
            ),
            (
                Pricing::Market(MarketCause::Reducing),
                r#"{"market":"reducing"}"#,
            ),
            (
                Pricing::Market(MarketCause::Unquoted),
                r#"{"market":"unquoted"}"#,
            ),
        ] {
            let submitted = OrderSubmitted::of(
                &OrderRequest::priced(order.clone(), id, pricing),
                quote,
                EntrySpread::Unpriced,
            );
            let written = format!(r#"{prefix}{written},"entry_spread":"unpriced"}}"#);
            assert_eq!(serde_json::to_string(&submitted).unwrap(), written);
            assert_eq!(
                serde_json::from_str::<OrderSubmitted>(&written).unwrap(),
                submitted
            );
        }
        assert!(
            serde_json::from_str::<OrderSubmitted>(&format!(r#"{prefix}{{"limit":670010001}}}}"#))
                .is_err()
        );
    }

    #[test]
    fn test_a_client_order_id_is_read_back_only_in_the_spelling_written() {
        let run = RunId::new(Uuid::parse_str("67e55044-10b1-426f-9247-bb680e5fe0c8").unwrap());
        let id = ClientOrderId::new(run, 42);
        assert_eq!(
            id.to_string(),
            "fund:67e55044-10b1-426f-9247-bb680e5fe0c8:42"
        );
        assert_eq!(id.to_string().parse::<ClientOrderId>(), Ok(id));
        let shape = |raw: &str| ClientOrderIdRefusal::Shape {
            raw: raw.to_string(),
        };
        let spelling = |raw: &str| ClientOrderIdRefusal::Spelling {
            raw: raw.to_string(),
        };
        for (foreign, refusal) in [
            (
                "fund:67E55044-10B1-426F-9247-BB680E5FE0C8:42",
                spelling as fn(&str) -> ClientOrderIdRefusal,
            ),
            ("fund:67e55044-10b1-426f-9247-bb680e5fe0c8:042", spelling),
            ("fund:67e55044-10b1-426f-9247-bb680e5fe0c8:42:extra", shape),
            ("pair:67e55044-10b1-426f-9247-bb680e5fe0c8:42", shape),
            ("67e55044-10b1-426f-9247-bb680e5fe0c8", shape),
            ("", shape),
            ("fund:67e55044:42", |raw| ClientOrderIdRefusal::Run {
                raw: raw.to_string(),
            }),
            ("fund:67e55044-10b1-426f-9247-bb680e5fe0c8:-1", |raw| {
                ClientOrderIdRefusal::Sequence {
                    raw: raw.to_string(),
                }
            }),
        ] {
            assert_eq!(
                foreign.parse::<ClientOrderId>(),
                Err(refusal(foreign)),
                "{foreign}"
            );
        }
        assert_eq!(
            serde_json::from_str::<ClientOrderId>(r#""fund:x:1""#)
                .unwrap_err()
                .to_string(),
            "`fund:x:1` is not a client order id this system writes: the run is not a UUID"
        );
        let longest = ClientOrderId::new(run, u32::MAX).to_string();
        assert_eq!(CLIENT_ORDER_ID_MAXIMUM_LENGTH, 128);
        assert_eq!(longest.len(), 52);
    }

    /// Partly filled, then filled: the fill takes every share at the broker's average, at the closing report's time.
    #[test]
    fn test_an_order_fills_through_its_reports() {
        let order = buy(10);
        let state = observe_all(
            &order,
            &[
                report(OrderStatus::Open, None, 0),
                report(OrderStatus::Open, executed(4, 2_000_000), 1),
                report(
                    OrderStatus::Closed(OrderEnding::Filled),
                    executed(10, 2_100_000),
                    2,
                ),
            ],
        )
        .unwrap();
        assert_eq!(state.closed(), Some((OrderEnding::Filled, instant(2))));
        assert_eq!(OrderState::submitted().closed(), None);
        let fill = state.fill(&order).unwrap();
        assert_eq!(
            (
                fill.filled_against(),
                fill.side(),
                fill.shares(),
                fill.price().ticks(),
                fill.cost()
            ),
            (
                instant(2),
                Side::Buy,
                whole(10),
                2_100_000,
                DollarVolume::default()
            )
        );
        assert_eq!(OrderState::submitted().fill(&order), None);
    }

    /// A canceled order that executed part of itself hands the book that part; one that executed nothing, nothing.
    #[test]
    fn test_a_canceled_order_hands_over_only_what_executed() {
        let order = buy(10);
        let partial = observe_all(
            &order,
            &[report(
                OrderStatus::Closed(OrderEnding::Canceled),
                executed(3, 2_000_000),
                5,
            )],
        )
        .unwrap();
        assert_eq!(
            partial.fill(&order).map(|fill| fill.shares()),
            Some(whole(3))
        );
        let none = observe_all(
            &order,
            &[report(OrderStatus::Closed(OrderEnding::Rejected), None, 5)],
        )
        .unwrap();
        assert_eq!(none.fill(&order), None);
        let reread = partial
            .observe(
                &order,
                report(
                    OrderStatus::Closed(OrderEnding::Canceled),
                    executed(3, 2_000_000),
                    9,
                ),
            )
            .unwrap();
        assert_eq!(
            reread.fill(&order).map(|fill| fill.filled_against()),
            Some(instant(5))
        );
    }

    #[test]
    fn test_an_impossible_report_is_refused_with_its_readings() {
        let order = buy(10);
        let ordered = whole(10);
        assert_eq!(
            observe_all(&order, &[report(OrderStatus::Open, executed(11, 1), 0)]),
            Err(OrderRefusal::Overfilled {
                ordered,
                reported: whole(11)
            })
        );
        assert_eq!(
            observe_all(
                &order,
                &[report(
                    OrderStatus::Closed(OrderEnding::Filled),
                    executed(9, 1),
                    0
                )]
            ),
            Err(OrderRefusal::FilledShort {
                ordered,
                reported: whole(9)
            })
        );
        assert_eq!(
            observe_all(
                &order,
                &[
                    report(OrderStatus::Open, executed(5, 1), 0),
                    report(OrderStatus::Open, executed(4, 1), 1)
                ]
            ),
            Err(OrderRefusal::ExecutionShrank {
                held: whole(5),
                reported: whole(4)
            })
        );
        assert_eq!(
            observe_all(
                &order,
                &[
                    report(
                        OrderStatus::Closed(OrderEnding::Canceled),
                        executed(2, 1),
                        0
                    ),
                    report(OrderStatus::Open, None, 1)
                ]
            ),
            Err(OrderRefusal::ChangedAfterClosing {
                ending: OrderEnding::Canceled,
                executed: executed(2, 1),
                report: report(OrderStatus::Open, None, 1)
            })
        );
        assert_eq!(
            observe_all(
                &order,
                &[
                    report(OrderStatus::Closed(OrderEnding::Canceled), None, 0),
                    report(
                        OrderStatus::Closed(OrderEnding::Canceled),
                        executed(1, 1),
                        1
                    )
                ]
            ),
            Err(OrderRefusal::ChangedAfterClosing {
                ending: OrderEnding::Canceled,
                executed: None,
                report: report(
                    OrderStatus::Closed(OrderEnding::Canceled),
                    executed(1, 1),
                    1
                )
            })
        );
    }

    /// The fills of a broker's closed orders fold into the book the broker reports, the seam reconciliation reads.
    #[test]
    fn test_closed_orders_fold_into_the_reported_book() {
        let order = buy(10);
        let filled = observe_all(
            &order,
            &[report(
                OrderStatus::Closed(OrderEnding::Filled),
                executed(10, 3_000_000),
                0,
            )],
        )
        .unwrap();
        let opening = Cash::from_units(100 * 1_000_000_000_000);
        let folded = Book::funded(opening).combine(Book::of(&filled.fill(&order).unwrap()));
        let reported = Book::reported(
            Cash::from_units(70 * 1_000_000_000_000),
            [
                (symbol("AAPL"), Position::from_units(10_000_000)),
                (symbol("MSFT"), Position::from_units(0)),
            ],
        );
        assert_eq!(folded, reported);
    }

    /// Open reports whose executions never shrink, closed by any ending, as the broker could send them.
    fn arbitrary_reports() -> impl Strategy<Value = (Order, Vec<OrderReport>)> {
        (
            1..1_000u64,
            prop::collection::vec(0..=100u64, 0..6),
            prop::sample::select(vec![
                OrderEnding::Filled,
                OrderEnding::Canceled,
                OrderEnding::Expired,
                OrderEnding::Rejected,
            ]),
            0..=100u64,
            1..1_000_000_000i64,
        )
            .prop_map(|(ordered, mut percents, closing, closing_percent, ticks)| {
                percents.sort_unstable();
                let at = |percent: u64| {
                    OrderExecution::new(
                        whole(ordered * percent / 100),
                        Price::from_ticks(ticks).unwrap(),
                    )
                };
                let last = percents.last().copied().unwrap_or(0);
                let closing_percent = match closing {
                    OrderEnding::Filled => 100,
                    OrderEnding::Canceled | OrderEnding::Expired | OrderEnding::Rejected => {
                        closing_percent.max(last)
                    }
                };
                let mut reports: Vec<OrderReport> = percents
                    .iter()
                    .enumerate()
                    .map(|(minute, percent)| report(OrderStatus::Open, at(*percent), minute as i64))
                    .collect();
                reports.push(report(
                    OrderStatus::Closed(closing),
                    at(closing_percent),
                    10,
                ));
                (buy(ordered), reports)
            })
    }

    proptest! {
        /// Any lawful sequence closes on its last report, and at every point reading the latest report again changes
        /// nothing, so a poll that reads one state twice is harmless.
        #[test]
        fn property_reports_close_once_and_repeat_harmlessly((order, reports) in arbitrary_reports()) {
            let closed = observe_all(&order, &reports).unwrap();
            let last = *reports.last().unwrap();
            prop_assert_eq!(closed.closed().map(|(_, at)| at), Some(last.at));
            prop_assert_eq!(closed.executed(), last.executed);
            prop_assert_eq!(closed.observe(&order, last), Ok(closed));
            for (index, latest) in reports.iter().enumerate() {
                let state = observe_all(&order, &reports[..=index]).unwrap();
                prop_assert_eq!(state.observe(&order, *latest), Ok(state));
            }
        }

        /// A limit rounded from any price is on the increment, on its own side of the price and within one increment
        /// of it, and a price already on the increment is its own limit either way.
        #[test]
        fn property_a_rounded_limit_is_on_the_increment_and_bounds_its_price(ticks in 100_i64..=100_000_000_000) {
            let price = Price::from_ticks(ticks).unwrap();
            let below = LimitPrice::at_or_below(price).unwrap().price();
            let above = LimitPrice::at_or_above(price).unwrap().price();
            prop_assert!(LimitPrice::try_from(below).is_ok());
            prop_assert!(LimitPrice::try_from(above).is_ok());
            prop_assert!(below <= price && ticks - below.ticks() < 10_000);
            prop_assert!(above >= price && above.ticks() - ticks < 10_000);
            match LimitPrice::try_from(price) {
                Ok(exact) => prop_assert!(exact.price() == below && exact.price() == above),
                Err(_) => prop_assert!(below < price && above > price),
            }
        }

        #[test]
        fn property_a_client_order_id_round_trips(bytes in any::<[u8; 16]>(), sequence in any::<u32>()) {
            let id = ClientOrderId::new(RunId::new(Uuid::from_bytes(bytes)), sequence);
            prop_assert_eq!(id.to_string().parse::<ClientOrderId>(), Ok(id));
        }
    }
}
