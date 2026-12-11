//! Broker clients: where an order leaves the process and a broker's account comes back, mapped into `common` types.
//! Alpaca is the one broker: the account the caller states picks the trading API, so no default reaches money.

use crate::common::strategy::Paper;
use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use reqwest::Method;
use serde::{Deserialize, Serialize};

use crate::common::book::{Book, Cash, Fill, Position, Side};
use crate::common::capital::{CapitalFlow, FlowId, FlowKind, UnmodelledCapital, UnmodelledKind};
use crate::common::guard::{Shortability, Tradability, TradabilityRead};
use crate::common::market::DollarVolume;
use crate::common::market::{PRICE_SCALE, Price, SHARE_SCALE, Shares, Symbol, SymbolRefusal};
use crate::common::monoid::Monoid;
use crate::common::order::{
    BrokerFailure, ClientOrderId, FillId, OrderEnding, OrderExecution, OrderReport, OrderRequest,
    OrderStatus, Pricing,
};
use crate::common::time::SessionDate;
use crate::ingest::FetchError;
use crate::ingest::alpaca::{Account, Alpaca};
use crate::ingest::retry::{Outcome, send, with_retries};

/// What execution asks of a broker, so the order loop runs alike against the paper account and a scripted one.
pub trait Broker {
    /// Sends `request` once at its pricing, never retried; an answer that may have been lost is
    /// `BrokerError::Unanswered`.
    fn submit(
        &self,
        request: &OrderRequest,
    ) -> impl Future<Output = Result<BrokerOrder, BrokerError>> + Send;

    /// The order sent under `id`.
    fn order(
        &self,
        id: ClientOrderId,
    ) -> impl Future<Output = Result<BrokerOrder, BrokerError>> + Send;

    /// Asks the broker to cancel `id`; a 422, an order past canceling, is `Ok` too, so neither answer proves the order
    /// has closed.
    fn cancel(&self, id: &BrokerOrderId) -> impl Future<Output = Result<(), BrokerError>> + Send;

    /// What the broker reports of each symbol's trading and short sale, read before orders in them go out.
    fn tradability(
        &self,
        symbols: &[Symbol],
    ) -> impl Future<Output = Result<TradabilityRead, BrokerError>> + Send;

    /// The account's cash and positions as a book, the authority a journal's fills are reconciled against.
    fn book(&self) -> impl Future<Output = Result<Book, BrokerError>> + Send;

    /// Asks the broker to cancel every open order and close every position at the market, as orders the journal does
    /// not record; `Ok` proves only that the request was taken, so the book is read back to see it flat.
    fn close_all(&self) -> impl Future<Output = Result<(), BrokerError>> + Send;

    /// Whether the account has any order open, which a further close request would cancel and could close against.
    fn any_order_open(&self) -> impl Future<Output = Result<bool, BrokerError>> + Send;

    /// Every fill the account reports after `after`, oldest first, each with the order it filled.
    fn fills_after(
        &self,
        after: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<BrokerFill>, BrokerError>> + Send;
}

/// A borrowed broker asks the broker it borrows, so a wrapper such as a cache may hold either.
impl<B: Broker + Sync> Broker for &B {
    fn submit(
        &self,
        request: &OrderRequest,
    ) -> impl Future<Output = Result<BrokerOrder, BrokerError>> + Send {
        (**self).submit(request)
    }

    fn order(
        &self,
        id: ClientOrderId,
    ) -> impl Future<Output = Result<BrokerOrder, BrokerError>> + Send {
        (**self).order(id)
    }

    fn cancel(&self, id: &BrokerOrderId) -> impl Future<Output = Result<(), BrokerError>> + Send {
        (**self).cancel(id)
    }

    fn tradability(
        &self,
        symbols: &[Symbol],
    ) -> impl Future<Output = Result<TradabilityRead, BrokerError>> + Send {
        (**self).tradability(symbols)
    }

    fn book(&self) -> impl Future<Output = Result<Book, BrokerError>> + Send {
        (**self).book()
    }

    fn close_all(&self) -> impl Future<Output = Result<(), BrokerError>> + Send {
        (**self).close_all()
    }

    fn any_order_open(&self) -> impl Future<Output = Result<bool, BrokerError>> + Send {
        (**self).any_order_open()
    }

    fn fills_after(
        &self,
        after: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<BrokerFill>, BrokerError>> + Send {
        (**self).fills_after(after)
    }
}

/// Digits after the point in a `Cash` unit: ticks times millionths of a share.
const CASH_DIGITS: u32 = 12;
const SHARE_DIGITS: u32 = 6;
const PRICE_DIGITS: u32 = 6;

const _: () = assert!(10_i64.pow(PRICE_DIGITS) == PRICE_SCALE);
const _: () = assert!(10_u64.pow(SHARE_DIGITS) == SHARE_SCALE);

/// The Alpaca account its client was built for, whose trading API its keys are sent to; Alpaca refuses keys of the
/// other account there.
pub struct AlpacaAccount {
    alpaca: Alpaca,
}

pub use crate::common::order::{BrokerFill, BrokerOrderId};

/// An order as Alpaca reports it: its id there and where it stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerOrder {
    id: BrokerOrderId,
    report: OrderReport,
}

#[cfg(test)]
impl BrokerOrder {
    pub fn new(id: BrokerOrderId, report: OrderReport) -> Self {
        Self { id, report }
    }
}

impl BrokerOrder {
    pub fn id(&self) -> &BrokerOrderId {
        &self.id
    }

    pub fn report(&self) -> OrderReport {
        self.report
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    /// A submission whose answer was lost or unreadable, so the order may or may not exist; read it back by its
    /// client order id.
    #[error("the order submission got no answer: {cause}")]
    Unanswered { cause: String },
    #[error("{0}")]
    Fetch(FetchError),
    /// A field that did not read as the documented payload, named with its raw value.
    #[error("{field} read `{raw}`")]
    Malformed { field: &'static str, raw: String },
    #[error("{0}")]
    Symbol(SymbolRefusal),
    /// A status Alpaca documents that this client does not map, which a caller should treat as unknown rather than
    /// guess.
    #[error("unmapped order status `{status}`")]
    UnmappedStatus { status: AlpacaOrderStatus },
}

impl From<&BrokerError> for BrokerFailure {
    fn from(error: &BrokerError) -> Self {
        match error {
            BrokerError::Unanswered { cause } => Self::Unanswered {
                cause: cause.clone(),
            },
            BrokerError::Fetch(FetchError::Refused { status, body }) => Self::Refused {
                status: *status,
                body: body.clone(),
            },
            BrokerError::Fetch(FetchError::Exhausted { attempts, last }) => Self::Exhausted {
                attempts: *attempts,
                last: last.clone(),
            },
            BrokerError::Fetch(FetchError::Malformed { reason }) => Self::Unparsed {
                reason: reason.clone(),
            },
            BrokerError::Malformed { field, raw } => Self::Malformed {
                field: (*field).to_string(),
                raw: raw.clone(),
            },
            BrokerError::Symbol(refusal) => Self::Symbol(refusal.clone()),
            BrokerError::UnmappedStatus { status } => Self::UnmappedStatus {
                status: status.to_string(),
            },
        }
    }
}

impl From<FetchError> for BrokerError {
    fn from(error: FetchError) -> Self {
        Self::Fetch(error)
    }
}

#[derive(Deserialize)]
struct AccountPayload {
    cash: String,
}

#[derive(Deserialize)]
struct PositionPayload {
    symbol: String,
    /// Negative for a short position.
    qty: String,
    side: AlpacaPositionSide,
}

/// A position's side as Alpaca documents it, read so a quantity whose sign disagrees is refused rather than trusted.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
enum AlpacaPositionSide {
    Long,
    Short,
}

/// An asset's status as Alpaca documents it; any other string fails to parse.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
enum AlpacaAssetStatus {
    Active,
    Inactive,
}

/// An order's status as Alpaca documents it; any other string fails to parse.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum AlpacaOrderStatus {
    New,
    PartiallyFilled,
    Filled,
    DoneForDay,
    Canceled,
    Expired,
    Replaced,
    PendingCancel,
    PendingReplace,
    Accepted,
    PendingNew,
    AcceptedForBidding,
    Stopped,
    Rejected,
    Suspended,
    Calculated,
    Held,
}

/// One execution as Alpaca's account activities report it.
#[derive(Deserialize)]
struct FillActivityPayload {
    id: String,
    order_id: BrokerOrderId,
    transaction_time: DateTime<Utc>,
    price: String,
    qty: String,
    side: AlpacaFillSide,
    symbol: String,
}

/// A fill's side as Alpaca documents it; any other string fails to parse.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
enum AlpacaFillSide {
    Buy,
    Sell,
    SellShort,
}

/// The most activities Alpaca returns on one page.
const ACTIVITY_PAGE: usize = 100;

#[derive(Deserialize)]
struct AssetPayload {
    status: AlpacaAssetStatus,
    tradable: bool,
    fractionable: bool,
    shortable: bool,
    easy_to_borrow: bool,
}

#[derive(Deserialize)]
struct OrderPayload {
    id: BrokerOrderId,
    status: AlpacaOrderStatus,
    filled_qty: String,
    filled_avg_price: Option<String>,
    updated_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct OrderBody<'a> {
    symbol: &'a str,
    qty: String,
    side: &'static str,
    #[serde(rename = "type")]
    order_type: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_price: Option<String>,
    time_in_force: &'static str,
    client_order_id: String,
}

/// The JSON body that sends `request` for the day, priced by `pricing`.
fn order_body(request: &OrderRequest, pricing: Pricing) -> Vec<u8> {
    let order = request.order();
    let (order_type, limit_price) = match pricing {
        Pricing::Market(_) => ("market", None),
        Pricing::Limit(limit) => (
            "limit",
            Some(units_to_decimal(
                u128::from(limit.price().ticks_unsigned()),
                PRICE_DIGITS,
            )),
        ),
    };
    let body = OrderBody {
        symbol: order.symbol().as_str(),
        qty: units_to_decimal(u128::from(order.shares().units()), SHARE_DIGITS),
        side: order.side().into(),
        order_type,
        limit_price,
        time_in_force: "day",
        client_order_id: request.client_order_id().to_string(),
    };
    serde_json::to_vec(&body).expect("an order body serializes")
}

impl AlpacaAccount {
    /// The account `alpaca` was built for, which the trader builds from the account it states.
    pub fn new(alpaca: Alpaca) -> Self {
        Self { alpaca }
    }

    /// The attestation that orders go to the paper account, which alone licenses holdings no cost priced; none live.
    pub fn paper(&self) -> Option<Paper> {
        match self.alpaca.account() {
            Account::Paper => Some(Paper::attested()),
            Account::Live => None,
        }
    }

    async fn send_order(
        &self,
        request: &OrderRequest,
        pricing: Pricing,
    ) -> Result<BrokerOrder, BrokerError> {
        submitted(
            send(
                self.alpaca
                    .trading(Method::POST, "/v2/orders")
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(order_body(request, pricing)),
            )
            .await,
        )
    }

    async fn get(&self, path: &str) -> Result<Vec<u8>, BrokerError> {
        Ok(with_retries(|| send(self.alpaca.trading(Method::GET, path))).await?)
    }

    /// Every fill the account reports after `after`, oldest first, as the book takes them.
    pub async fn fills(&self, after: DateTime<Utc>) -> Result<Vec<Fill>, BrokerError> {
        let fills = self.fills_after(after).await?;
        Ok(fills.iter().map(|fill| fill.fill().clone()).collect())
    }

    /// Every fill the account reports after `after`, oldest first, read a page at a time.
    async fn activities(&self, after: DateTime<Utc>) -> Result<Vec<BrokerFill>, BrokerError> {
        let after = after.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let size = ACTIVITY_PAGE.to_string();
        let (mut fills, mut token) = (Vec::new(), None::<String>);
        loop {
            let body = with_retries(|| {
                let mut query = vec![
                    ("after", after.as_str()),
                    ("direction", "asc"),
                    ("page_size", size.as_str()),
                ];
                if let Some(token) = &token {
                    query.push(("page_token", token.as_str()));
                }
                send(
                    self.alpaca
                        .trading(Method::GET, "/v2/account/activities/FILL")
                        .query(&query),
                )
            })
            .await?;
            let (page, last) = fill_activities(&body)?;
            let full = page.len() == ACTIVITY_PAGE;
            fills.extend(page);
            match (full, last) {
                (true, Some(last)) => token = Some(last),
                (true, None) | (false, Some(_) | None) => return Ok(fills),
            }
        }
    }
}

/// One page of fill activities with the id of its last, from which the next page is asked.
fn fill_activities(body: &[u8]) -> Result<(Vec<BrokerFill>, Option<String>), BrokerError> {
    let payloads: Vec<FillActivityPayload> = parse(body)?;
    let last = payloads.last().map(|payload| payload.id.clone());
    let fills = payloads
        .into_iter()
        .map(|payload| {
            let units = decimal(&payload.qty, SHARE_DIGITS, Rounding::Exact, "qty")?;
            let shares = u64::try_from(units)
                .ok()
                .filter(|units| *units > 0)
                .map(Shares::from_units)
                .ok_or_else(|| BrokerError::Malformed {
                    field: "qty",
                    raw: payload.qty.clone(),
                })?;
            let ticks = decimal(&payload.price, PRICE_DIGITS, Rounding::Exact, "price")?;
            let price = i64::try_from(ticks)
                .ok()
                .and_then(|ticks| Price::from_ticks(ticks).ok())
                .ok_or_else(|| BrokerError::Malformed {
                    field: "price",
                    raw: payload.price.clone(),
                })?;
            let side = match payload.side {
                AlpacaFillSide::Buy => Side::Buy,
                AlpacaFillSide::Sell | AlpacaFillSide::SellShort => Side::Sell,
            };
            let symbol = Symbol::new(&payload.symbol).map_err(BrokerError::Symbol)?;
            let fill = Fill::new(
                payload.transaction_time,
                symbol,
                side,
                shares,
                price,
                DollarVolume::default(),
            )
            .map_err(|_| BrokerError::Malformed {
                field: "price",
                raw: payload.price,
            })?;
            Ok(BrokerFill::new(
                FillId::new(payload.id),
                payload.order_id,
                fill,
            ))
        })
        .collect::<Result<_, BrokerError>>()?;
    Ok((fills, last))
}

impl AlpacaAccount {
    /// The account's equity as Alpaca reports it now, cash and positions marked together.
    pub async fn equity(&self) -> Result<Cash, BrokerError> {
        account_equity(&self.get("/v2/account").await?)
    }

    /// Every executed or corrected activity moving capital in or out of the account, oldest first, read a page at a
    /// time from the account's start, since the ledger opens on every deposit ever made.
    pub async fn capital_activities(&self) -> Result<CapitalActivities, BrokerError> {
        let (size, types) = (ACTIVITY_PAGE.to_string(), capital_activity_types());
        let (mut activities, mut token) = (CapitalActivities::default(), None::<String>);
        loop {
            let body = with_retries(|| {
                let mut query = vec![
                    ("activity_types", types.as_str()),
                    ("direction", "asc"),
                    ("page_size", size.as_str()),
                ];
                if let Some(token) = &token {
                    query.push(("page_token", token.as_str()));
                }
                send(
                    self.alpaca
                        .trading(Method::GET, "/v2/account/activities")
                        .query(&query),
                )
            })
            .await?;
            let (page, read, last) = capital_page(&body)?;
            activities.flows.extend(page.flows);
            activities.unmodelled.extend(page.unmodelled);
            match (read == ACTIVITY_PAGE, last) {
                (true, Some(last)) => token = Some(last),
                (true, None) | (false, Some(_) | None) => return Ok(activities),
            }
        }
    }
}

/// The account's capital activities: the flows the ledger models, and those moving capital it does not.
#[derive(Debug, Default, PartialEq)]
pub struct CapitalActivities {
    flows: Vec<CapitalFlow>,
    unmodelled: Vec<UnmodelledCapital>,
}

impl CapitalActivities {
    pub fn into_parts(self) -> (Vec<CapitalFlow>, Vec<UnmodelledCapital>) {
        (self.flows, self.unmodelled)
    }
}

/// An activity type Alpaca reports capital moving in or out under, as `activity_types` names it; dividends, interest
/// and fees are return and are not asked for.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "UPPERCASE")]
#[strum(serialize_all = "UPPERCASE")]
enum AlpacaCapitalActivity {
    Csd,
    Csw,
    Jnlc,
    Acatc,
    Acats,
    Csr,
    Jnl,
    Jnls,
    Trans,
}

impl AlpacaCapitalActivity {
    /// The flow the ledger models this as, or the kind it does not model.
    fn kind(self) -> Result<FlowKind, UnmodelledKind> {
        match self {
            Self::Csd => Ok(FlowKind::Deposit),
            Self::Csw => Ok(FlowKind::Withdrawal),
            Self::Jnlc => Ok(FlowKind::Journal),
            Self::Acatc => Err(UnmodelledKind::AccountTransferCash),
            Self::Acats => Err(UnmodelledKind::AccountTransferSecurities),
            Self::Csr => Err(UnmodelledKind::CashReceipt),
            Self::Jnl => Err(UnmodelledKind::JournalEntry),
            Self::Jnls => Err(UnmodelledKind::JournalSecurities),
            Self::Trans => Err(UnmodelledKind::CashTransaction),
        }
    }
}

/// The `activity_types` query naming every type of `AlpacaCapitalActivity`.
fn capital_activity_types() -> String {
    use strum::IntoEnumIterator;
    AlpacaCapitalActivity::iter()
        .map(<&str>::from)
        .collect::<Vec<_>>()
        .join(",")
}

/// The account's `equity`, refused when it does not read as a decimal.
fn account_equity(body: &[u8]) -> Result<Cash, BrokerError> {
    let payload: AccountEquityPayload = parse(body)?;
    Ok(Cash::from_units(decimal(
        &payload.equity,
        CASH_DIGITS,
        Rounding::Exact,
        "equity",
    )?))
}

#[derive(Deserialize)]
struct AccountEquityPayload {
    equity: String,
}

/// A non-trade activity's status as Alpaca documents it; any other string fails to parse.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
enum AlpacaActivityStatus {
    Executed,
    /// A corrected activity, whose amount is what moved.
    Correct,
    Canceled,
}

/// One capital activity as the account's activities report it, dated, with the instant it was posted when reported.
#[derive(Deserialize)]
struct CapitalActivityPayload {
    id: String,
    activity_type: AlpacaCapitalActivity,
    date: NaiveDate,
    #[serde(default)]
    created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    net_amount: Option<String>,
    status: AlpacaActivityStatus,
}

/// One page of capital activities: those that moved capital, how many activities the page held, and the id of its
/// last, from which the next page is asked. A canceled activity moved nothing and is left out.
fn capital_page(body: &[u8]) -> Result<(CapitalActivities, usize, Option<String>), BrokerError> {
    let payloads: Vec<CapitalActivityPayload> = parse(body)?;
    let (read, last) = (
        payloads.len(),
        payloads.last().map(|payload| payload.id.clone()),
    );
    let mut page = CapitalActivities::default();
    for payload in payloads {
        match payload.status {
            AlpacaActivityStatus::Canceled => continue,
            AlpacaActivityStatus::Executed | AlpacaActivityStatus::Correct => {}
        }
        let id = FlowId::new(payload.id.clone()).map_err(|_| BrokerError::Malformed {
            field: "id",
            raw: payload.id.clone(),
        })?;
        // A date-only activity is the Eastern calendar date it names, never midnight UTC, which is the session before.
        let date = SessionDate::from_date(payload.date);
        let kind = match payload.activity_type.kind() {
            Ok(kind) => kind,
            Err(unmodelled) => {
                page.unmodelled
                    .push(UnmodelledCapital::new(id, unmodelled, date));
                continue;
            }
        };
        let raw = payload.net_amount.ok_or_else(|| BrokerError::Malformed {
            field: "net_amount",
            raw: String::new(),
        })?;
        let amount = Cash::from_units(decimal(&raw, CASH_DIGITS, Rounding::Exact, "net_amount")?);
        let flow = CapitalFlow::new(id, kind, date, payload.created_at, amount).map_err(|_| {
            BrokerError::Malformed {
                field: "net_amount",
                raw,
            }
        })?;
        page.flows.push(flow);
    }
    Ok((page, read, last))
}

impl Broker for AlpacaAccount {
    /// The account's cash and positions as a book.
    async fn book(&self) -> Result<Book, BrokerError> {
        book(
            &self.get("/v2/account").await?,
            &self.get("/v2/positions").await?,
        )
    }

    /// Sends `request` once for the day at its pricing, at the market or under its limit. Never retried: a lost
    /// response is answered by reading the order back by its client order id, and a resend under the same id is
    /// refused by Alpaca as a duplicate.
    async fn submit(&self, request: &OrderRequest) -> Result<BrokerOrder, BrokerError> {
        self.send_order(request, request.pricing()).await
    }

    /// The order sent under `id`, read through transient failures.
    async fn order(&self, id: ClientOrderId) -> Result<BrokerOrder, BrokerError> {
        let raw = id.to_string();
        let body = with_retries(|| {
            send(
                self.alpaca
                    .trading(Method::GET, "/v2/orders:by_client_order_id")
                    .query(&[("client_order_id", raw.as_str())]),
            )
        })
        .await?;
        broker_order(&body)
    }

    /// Asks Alpaca to cancel `id`; a 422 means the order is past canceling, which is not proof it has closed.
    async fn cancel(&self, id: &BrokerOrderId) -> Result<(), BrokerError> {
        let path = order_path(id);
        canceled(with_retries(|| send(self.alpaca.trading(Method::DELETE, &path))).await)
    }

    /// Asks Alpaca once to cancel open orders and then close every position. Never retried here, since a resend while
    /// the first request's closes are open cancels them and sizes new ones from a position they may be filling against.
    async fn close_all(&self) -> Result<(), BrokerError> {
        let request = self
            .alpaca
            .trading(Method::DELETE, "/v2/positions")
            .query(&[("cancel_orders", "true")]);
        match send(request).await {
            Outcome::Body(_) => Ok(()),
            Outcome::Transient(cause) => Err(BrokerError::Unanswered { cause }),
            Outcome::Refused { status, body } => Err(FetchError::Refused { status, body }.into()),
        }
    }

    async fn fills_after(&self, after: DateTime<Utc>) -> Result<Vec<BrokerFill>, BrokerError> {
        self.activities(after).await
    }

    /// Whether Alpaca lists any open order, read through transient failures.
    async fn any_order_open(&self) -> Result<bool, BrokerError> {
        let body = with_retries(|| {
            send(
                self.alpaca
                    .trading(Method::GET, "/v2/orders")
                    .query(&[("status", "open"), ("limit", "1")]),
            )
        })
        .await?;
        let orders: Vec<serde::de::IgnoredAny> =
            serde_json::from_slice(&body).map_err(|_| BrokerError::Malformed {
                field: "orders",
                raw: String::from_utf8_lossy(&body).into_owned(),
            })?;
        Ok(!orders.is_empty())
    }

    /// What Alpaca reports of each symbol's trading and short sale, one asset read apiece, each stamped when it was read.
    async fn tradability(&self, symbols: &[Symbol]) -> Result<TradabilityRead, BrokerError> {
        let mut read = TradabilityRead::empty();
        for symbol in symbols {
            let path = format!("/v2/assets/{}", symbol.as_str());
            let outcome = with_retries(|| send(self.alpaca.trading(Method::GET, &path))).await;
            let (tradability, borrow) = asset(outcome)?;
            let shortability = borrow.map(|borrow| (symbol.clone(), borrow));
            let one = TradabilityRead::new(
                BTreeMap::from([(symbol.clone(), tradability)]),
                shortability.into_iter().collect(),
            );
            read = read.combine(one.stamped(Utc::now()));
        }
        Ok(read)
    }
}

/// A submission's one attempt as an order, or as `Unanswered` when it may have landed unseen, which includes an
/// accepted order whose body does not read.
fn submitted(outcome: Outcome) -> Result<BrokerOrder, BrokerError> {
    match outcome {
        Outcome::Body(body) => broker_order(&body).map_err(|error| BrokerError::Unanswered {
            cause: format!("accepted, then unreadable: {error}"),
        }),
        Outcome::Transient(cause) => Err(BrokerError::Unanswered { cause }),
        Outcome::Refused { status, body } => Err(FetchError::Refused { status, body }.into()),
    }
}

/// The trading path that names the order Alpaca knows as `id`.
fn order_path(id: &BrokerOrderId) -> String {
    format!("/v2/orders/{}", id.as_str())
}

/// A cancel's answer, a 422 being Alpaca's refusal of an order past canceling.
fn canceled(outcome: Result<Vec<u8>, FetchError>) -> Result<(), BrokerError> {
    match outcome {
        Ok(_) | Err(FetchError::Refused { status: 422, .. }) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// An asset read as its tradability and shortability; a 404 is Alpaca's answer for a symbol it does not list, which
/// has no shortability.
fn asset(
    outcome: Result<Vec<u8>, FetchError>,
) -> Result<(Tradability, Option<Shortability>), BrokerError> {
    let body = match outcome {
        Ok(body) => body,
        Err(FetchError::Refused { status: 404, .. }) => return Ok((Tradability::Unlisted, None)),
        Err(error) => return Err(error.into()),
    };
    let payload: AssetPayload = parse(&body)?;
    let tradability = match (payload.status, payload.tradable, payload.fractionable) {
        (AlpacaAssetStatus::Active, true, true) => Tradability::Fractionable,
        (AlpacaAssetStatus::Active, true, false) => Tradability::WholeSharesOnly,
        (AlpacaAssetStatus::Active, false, true | false)
        | (AlpacaAssetStatus::Inactive, true | false, true | false) => Tradability::Untradable,
    };
    let shortability = match (payload.shortable, payload.easy_to_borrow) {
        (true, true) => Shortability::EasyToBorrow,
        (true, false) => Shortability::HardToBorrow,
        (false, true | false) => Shortability::Unshortable,
    };
    Ok((tradability, Some(shortability)))
}

fn parse<Payload: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<Payload, BrokerError> {
    serde_json::from_slice(body).map_err(|error| {
        BrokerError::Fetch(FetchError::Malformed {
            reason: error.to_string(),
        })
    })
}

fn book(account: &[u8], positions: &[u8]) -> Result<Book, BrokerError> {
    let account: AccountPayload = parse(account)?;
    let positions: Vec<PositionPayload> = parse(positions)?;
    let cash = Cash::from_units(decimal(
        &account.cash,
        CASH_DIGITS,
        Rounding::Exact,
        "cash",
    )?);
    let positions = positions
        .into_iter()
        .map(|position| {
            let symbol = Symbol::new(&position.symbol).map_err(BrokerError::Symbol)?;
            let units = decimal(&position.qty, SHARE_DIGITS, Rounding::Exact, "qty")?;
            match (position.side, units < 0) {
                (AlpacaPositionSide::Long, false) | (AlpacaPositionSide::Short, true) => {}
                (AlpacaPositionSide::Long, true) | (AlpacaPositionSide::Short, false) => {
                    return Err(BrokerError::Malformed {
                        field: "qty",
                        raw: position.qty,
                    });
                }
            }
            Ok((symbol, Position::from_units(units)))
        })
        .collect::<Result<Vec<_>, BrokerError>>()?;
    Ok(Book::reported(cash, positions))
}

fn broker_order(body: &[u8]) -> Result<BrokerOrder, BrokerError> {
    let payload: OrderPayload = parse(body)?;
    let status = order_status(payload.status)?;
    let filled = decimal(
        &payload.filled_qty,
        SHARE_DIGITS,
        Rounding::Exact,
        "filled_qty",
    )?;
    let filled = u64::try_from(filled).map_err(|_| BrokerError::Malformed {
        field: "filled_qty",
        raw: payload.filled_qty.clone(),
    })?;
    let executed = match (filled, &payload.filled_avg_price) {
        (0, _) => None,
        (_, None) => {
            return Err(BrokerError::Malformed {
                field: "filled_avg_price",
                raw: String::new(),
            });
        }
        (_, Some(raw)) => {
            let ticks = decimal(
                raw,
                PRICE_DIGITS,
                Rounding::HalfAwayFromZero,
                "filled_avg_price",
            )?;
            let price = i64::try_from(ticks)
                .ok()
                .and_then(|ticks| Price::from_ticks(ticks).ok())
                .ok_or_else(|| BrokerError::Malformed {
                    field: "filled_avg_price",
                    raw: raw.clone(),
                })?;
            OrderExecution::new(Shares::from_units(filled), price)
        }
    };
    Ok(BrokerOrder {
        id: payload.id,
        report: OrderReport::new(status, executed, payload.updated_at),
    })
}

/// Alpaca's statuses, collapsed; `replaced` is refused, since this client never replaces.
fn order_status(status: AlpacaOrderStatus) -> Result<OrderStatus, BrokerError> {
    match status {
        AlpacaOrderStatus::New
        | AlpacaOrderStatus::Accepted
        | AlpacaOrderStatus::PendingNew
        | AlpacaOrderStatus::AcceptedForBidding
        | AlpacaOrderStatus::PartiallyFilled
        | AlpacaOrderStatus::PendingCancel
        | AlpacaOrderStatus::PendingReplace
        | AlpacaOrderStatus::Calculated
        | AlpacaOrderStatus::Stopped
        | AlpacaOrderStatus::Suspended
        | AlpacaOrderStatus::Held
        | AlpacaOrderStatus::DoneForDay => Ok(OrderStatus::Open),
        AlpacaOrderStatus::Filled => Ok(OrderStatus::Closed(OrderEnding::Filled)),
        AlpacaOrderStatus::Canceled => Ok(OrderStatus::Closed(OrderEnding::Canceled)),
        AlpacaOrderStatus::Expired => Ok(OrderStatus::Closed(OrderEnding::Expired)),
        AlpacaOrderStatus::Rejected => Ok(OrderStatus::Closed(OrderEnding::Rejected)),
        AlpacaOrderStatus::Replaced => Err(BrokerError::UnmappedStatus { status }),
    }
}

/// How a decimal with more digits than kept is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rounding {
    /// Refused unless every digit past those kept is zero.
    Exact,
    /// Rounded half away from zero, for an average that need not sit on the grid.
    HalfAwayFromZero,
}

/// A signed decimal string as a whole number of `10^-digits`, refused as `field` when it does not read under `rounding`.
fn decimal(
    raw: &str,
    digits: u32,
    rounding: Rounding,
    field: &'static str,
) -> Result<i128, BrokerError> {
    scaled(raw, digits, rounding).ok_or_else(|| BrokerError::Malformed {
        field,
        raw: raw.to_string(),
    })
}

fn scaled(raw: &str, digits: u32, rounding: Rounding) -> Option<i128> {
    let (negative, unsigned) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw),
    };
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let is_digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    if whole.is_empty() || !is_digits(whole) || !is_digits(fraction) {
        return None;
    }
    let width = usize::try_from(digits).ok()?;
    let (kept, dropped) = fraction.split_at(fraction.len().min(width));
    let mut units = whole.parse::<i128>().ok()?;
    for byte in kept
        .bytes()
        .chain(std::iter::repeat_n(b'0', width - kept.len()))
    {
        units = units
            .checked_mul(10)?
            .checked_add(i128::from(byte - b'0'))?;
    }
    let carry = match rounding {
        Rounding::Exact if dropped.bytes().any(|byte| byte != b'0') => return None,
        Rounding::Exact => 0,
        Rounding::HalfAwayFromZero => {
            i128::from(dropped.bytes().next().is_some_and(|byte| byte >= b'5'))
        }
    };
    units = units.checked_add(carry)?;
    Some(if negative { -units } else { units })
}

/// Whole `10^-digits` units as the shortest decimal string Alpaca reads.
fn units_to_decimal(units: u128, digits: u32) -> String {
    let scale = 10_u128.pow(digits);
    let (whole, fraction) = (units / scale, units % scale);
    match fraction {
        0 => whole.to_string(),
        fraction => {
            let width = usize::try_from(digits).expect("a digit count fits usize");
            let padded = format!("{fraction:0width$}");
            format!("{whole}.{}", padded.trim_end_matches('0'))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use proptest::prelude::*;
    use uuid::Uuid;

    use super::*;
    use crate::common::capital::ReportedSign;
    use crate::common::journal::RunId;
    use crate::common::market::Shares;
    use crate::common::monoid::Monoid;
    use crate::common::order::{MarketCause, OrderState};
    use crate::common::strategy::{Target, orders};

    /// A buy from an empty book at the market, with no quote to limit it.
    const MARKET: Pricing = Pricing::Market(MarketCause::Unquoted);

    /// A canceled order as the paper account returned it on 2026-10-05, trimmed to the fields read and one beside.
    const CANCELED: &str = r#"{"id":"cfdd3ad8-5f57-44fe-9066-4adbf6bcd221","client_order_id":"c_7885f50f-a68f-4b06-a359-fec24d64b30a","updated_at":"2026-09-25T14:59:42.110148Z","symbol":"SPY","qty":"1","filled_qty":"0","filled_avg_price":null,"side":"buy","status":"canceled"}"#;

    /// A filled order as the paper account returned it on 2026-10-05, trimmed likewise.
    const FILLED: &str = r#"{"id":"a9df02ed-b9da-4955-9b7f-ecd1a427e9cf","updated_at":"2026-08-21T19:45:07.724724Z","qty":"26","filled_qty":"26","filled_avg_price":"37.89","side":"buy","type":"market","status":"filled"}"#;

    /// Two fills as the paper account's activities returned them on 2026-11-06, trimmed to the fields read and one
    /// beside, the second relabeled a short sale.
    const ACTIVITIES: &str = r#"[{"id":"20261106154532057::06947db3-04d5-4ba3-b04a-25d223116a13","activity_type":"FILL","transaction_time":"2026-11-06T20:45:32.057791Z","type":"fill","price":"657.95","qty":"1","side":"buy","symbol":"QQQ","leaves_qty":"0","order_id":"0e5c8a8e-1111-4c1e-9a55-000000000001","cum_qty":"1","order_status":"filled"},{"id":"20261106154538959::aa313a4e-df4f-4b6a-96c4-c9d69d7c5135","activity_type":"FILL","transaction_time":"2026-11-06T20:45:38.959531Z","type":"partial_fill","price":"737.29","qty":"0.5","side":"sell_short","symbol":"SPY","leaves_qty":"0.5","order_id":"0e5c8a8e-1111-4c1e-9a55-000000000002","cum_qty":"0.5","order_status":"partially_filled"}]"#;

    /// A journal of cash in the fields the paper account's one flow carried on 2026-12-11, with a synthetic id and
    /// amount, beside a deposit, a withdrawal reported each way, a corrected deposit, an account transfer of cash and a
    /// canceled journal; only the journal's shape was seen live.
    const FLOWS: &str = r#"[{"id":"20260515000000000::00000000-0000-4000-8000-000000000001","activity_type":"JNLC","date":"2026-05-15","created_at":"2026-05-16T08:23:21Z","net_amount":"1234.56","description":"","status":"executed","currency":"USD"},{"id":"20260601000000000::00000000-0000-4000-8000-000000000002","activity_type":"CSD","date":"2026-06-01","net_amount":"50","status":"executed"},{"id":"20260602000000000::00000000-0000-4000-8000-000000000003","activity_type":"CSW","date":"2026-06-02","net_amount":"-0.01","status":"executed"},{"id":"20260602000000000::00000000-0000-4000-8000-000000000005","activity_type":"CSW","date":"2026-06-02","net_amount":"0.02","status":"executed"},{"id":"20260602000000000::00000000-0000-4000-8000-000000000006","activity_type":"CSD","date":"2026-06-02","net_amount":"3","status":"correct"},{"id":"20260602000000000::00000000-0000-4000-8000-000000000007","activity_type":"ACATC","date":"2026-06-02","net_amount":"100","status":"executed"},{"id":"20260603000000000::00000000-0000-4000-8000-000000000004","activity_type":"JNLC","date":"2026-06-03","net_amount":"7","status":"canceled"}]"#;

    /// One query asks for every type capital moves under, and the ledger models only deposits, withdrawals and cash
    /// journals.
    #[test]
    fn test_the_query_asks_for_every_type_capital_moves_under() {
        assert_eq!(
            capital_activity_types(),
            "CSD,CSW,JNLC,ACATC,ACATS,CSR,JNL,JNLS,TRANS"
        );
        use strum::IntoEnumIterator;
        let modelled: Vec<&str> = AlpacaCapitalActivity::iter()
            .filter(|activity| activity.kind().is_ok())
            .map(<&str>::from)
            .collect();
        assert_eq!(modelled, ["CSD", "CSW", "JNLC"]);
    }

    #[test]
    fn test_capital_activities_read_as_dated_signed_flows_and_unmodelled_capital() {
        let (page, read, last) = capital_page(FLOWS.as_bytes()).unwrap();
        assert_eq!(read, 7);
        assert_eq!(
            last.as_deref(),
            Some("20260603000000000::00000000-0000-4000-8000-000000000004")
        );
        let (flows, unmodelled) = page.into_parts();
        let read: Vec<(FlowKind, String, i128, ReportedSign)> = flows
            .iter()
            .map(|flow| {
                (
                    flow.kind(),
                    flow.date().to_string(),
                    flow.amount().units(),
                    flow.reported_sign(),
                )
            })
            .collect();
        assert_eq!(
            read,
            [
                (
                    FlowKind::Journal,
                    "2026-05-15".to_string(),
                    1_234_560_000_000_000,
                    ReportedSign::Positive
                ),
                (
                    FlowKind::Deposit,
                    "2026-06-01".to_string(),
                    50_000_000_000_000,
                    ReportedSign::Positive
                ),
                (
                    FlowKind::Withdrawal,
                    "2026-06-02".to_string(),
                    -10_000_000_000,
                    ReportedSign::Negative
                ),
                (
                    FlowKind::Withdrawal,
                    "2026-06-02".to_string(),
                    -20_000_000_000,
                    ReportedSign::Positive
                ),
                (
                    FlowKind::Deposit,
                    "2026-06-02".to_string(),
                    3_000_000_000_000,
                    ReportedSign::Positive
                ),
            ]
        );
        assert_eq!(
            flows[0].known_at(),
            Some("2026-05-16T08:23:21Z".parse().unwrap())
        );
        assert_eq!(flows[1].known_at(), None);
        assert_eq!(
            flows[0].id().as_str(),
            "20260515000000000::00000000-0000-4000-8000-000000000001"
        );
        let unmodelled: Vec<(&str, UnmodelledKind)> = unmodelled
            .iter()
            .map(|activity| (activity.id().as_str(), activity.kind()))
            .collect();
        assert_eq!(
            unmodelled,
            [(
                "20260602000000000::00000000-0000-4000-8000-000000000007",
                UnmodelledKind::AccountTransferCash
            )]
        );
        for refused in [
            FLOWS.replace("\"50\"", "\"-50\""),
            FLOWS.replace("\"canceled\"", "\"pending\""),
            FLOWS.replace("\"ACATC\"", "\"DIV\""),
            FLOWS.replace("\"1234.56\"", "\"1234.5x\""),
        ] {
            assert!(capital_page(refused.as_bytes()).is_err(), "{refused}");
        }
        assert_eq!(
            capital_page(b"[]").unwrap(),
            (CapitalActivities::default(), 0, None)
        );
    }

    #[test]
    fn test_account_equity_reads_to_the_cent_and_past_it() {
        assert_eq!(
            account_equity(br#"{"cash":"1","equity":"1234.56","last_equity":"1"}"#).unwrap(),
            Cash::from_units(1_234_560_000_000_000)
        );
        assert!(account_equity(br#"{"equity":"12x"}"#).is_err());
        assert!(account_equity(br#"{"cash":"1"}"#).is_err());
    }

    /// The activities keep the shape the paper account sent on 2026-12-10, `order_id` and the cumulative fields included.
    #[test]
    fn test_fill_activities_read_as_the_paper_account_sends_them() {
        let fill = |id: &str, order: &str, time: &str, raw: &str, side, units, ticks| {
            BrokerFill::new(
                FillId::new(id.to_string()),
                BrokerOrderId::new(order.to_string()),
                Fill::new(
                    time.parse().unwrap(),
                    Symbol::new(raw).unwrap(),
                    side,
                    Shares::from_units(units),
                    Price::from_ticks(ticks).unwrap(),
                    DollarVolume::default(),
                )
                .unwrap(),
            )
        };
        assert_eq!(
            fill_activities(ACTIVITIES.as_bytes()).unwrap(),
            (
                vec![
                    fill(
                        "20261106154532057::06947db3-04d5-4ba3-b04a-25d223116a13",
                        "0e5c8a8e-1111-4c1e-9a55-000000000001",
                        "2026-11-06T20:45:32.057791Z",
                        "QQQ",
                        Side::Buy,
                        1_000_000,
                        657_950_000
                    ),
                    fill(
                        "20261106154538959::aa313a4e-df4f-4b6a-96c4-c9d69d7c5135",
                        "0e5c8a8e-1111-4c1e-9a55-000000000002",
                        "2026-11-06T20:45:38.959531Z",
                        "SPY",
                        Side::Sell,
                        500_000,
                        737_290_000
                    ),
                ],
                Some("20261106154538959::aa313a4e-df4f-4b6a-96c4-c9d69d7c5135".to_string())
            )
        );
        assert_eq!(fill_activities(b"[]").unwrap(), (Vec::new(), None));
        assert!(matches!(
            fill_activities(
                ACTIVITIES
                    .replace(r#""qty":"1""#, r#""qty":"0""#)
                    .as_bytes()
            ),
            Err(BrokerError::Malformed { field: "qty", .. })
        ));
        assert!(fill_activities(ACTIVITIES.replace("sell_short", "short").as_bytes()).is_err());
        // A fill that names no order cannot be keyed to one, so it does not read.
        assert!(fill_activities(ACTIVITIES.replace("order_id", "order").as_bytes()).is_err());
        use strum::IntoEnumIterator;
        let sides: Vec<&str> = AlpacaFillSide::iter().map(Into::into).collect();
        assert_eq!(sides, ["buy", "sell", "sell_short"]);
        for side in AlpacaFillSide::iter() {
            assert_eq!(side.to_string().parse::<AlpacaFillSide>(), Ok(side));
            let named = format!("\"{side}\"");
            assert_eq!(
                serde_json::from_str::<AlpacaFillSide>(&named).unwrap(),
                side
            );
        }
    }

    #[test]
    fn test_an_order_body_carries_a_limit_only_when_priced_by_one() {
        let order = orders(
            &Book::empty(),
            &Target::new(BTreeMap::from([(
                Symbol::new("ABC").unwrap(),
                Shares::whole(2).unwrap(),
            )])),
        )
        .remove(0);
        let request = OrderRequest::priced(
            order,
            ClientOrderId::new(RunId::new(Uuid::from_u128(7)), 3),
            MARKET,
        );
        let read = |pricing| -> serde_json::Value {
            serde_json::from_slice(&order_body(&request, pricing)).unwrap()
        };
        let market = read(MARKET);
        assert_eq!(market["type"], "market");
        assert_eq!(market["qty"], "2");
        assert_eq!(market["side"], "buy");
        assert_eq!(market["time_in_force"], "day");
        assert!(market.get("limit_price").is_none());
        let limit = read(Pricing::Limit(
            crate::common::order::LimitPrice::try_from(Price::from_ticks(45_120_000).unwrap())
                .unwrap(),
        ));
        assert_eq!(limit["type"], "limit");
        assert_eq!(limit["limit_price"], "45.12");
        assert_eq!(limit["symbol"], "ABC");
        assert_eq!(limit["qty"], "2");
        for body in [&market, &limit] {
            assert_eq!(
                body["client_order_id"],
                "fund:00000000-0000-0000-0000-000000000007:3"
            );
        }
    }

    /// The stated account alone sets where orders go, and only the paper account attests paper.
    #[test]
    fn test_the_stated_account_alone_sets_where_orders_go() {
        let opened = [Account::Paper, Account::Live].map(|stated| {
            let account = AlpacaAccount::new(Alpaca::unkeyed(stated));
            let request = account.alpaca.trading(Method::POST, "/v2/orders").build();
            (request.unwrap().url().to_string(), account.paper())
        });
        assert_eq!(
            opened,
            [
                (
                    "https://paper-api.alpaca.markets/v2/orders".to_string(),
                    Some(Paper::attested())
                ),
                ("https://api.alpaca.markets/v2/orders".to_string(), None),
            ]
        );
    }

    /// The seam between the account and the playbook: noise holds names no cost priced, so the live account, which
    /// attests no paper, refuses to play it while the paper account plays it.
    #[test]
    fn test_a_live_account_refuses_a_noise_playbook() {
        use crate::common::playbook::{PlayRefusal, Playbook};
        let noise = "roll_off_minutes = 10\n\n[[entries]]\nfrom = \"09:30\"\nuntil = \"16:00\"\n\
                     strategy = { kind = \"noise\", shares = 2, seed = 7 }\nnote = \"n\"\n\n[cost]\n\
                     name = \"spread_deciles\"\nversion = 1\nsha256 = \"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"\n";
        let playbook = Playbook::parse(noise).unwrap();
        let universe = BTreeSet::from([Symbol::new("SPY").unwrap()]);
        let played = [Account::Live, Account::Paper].map(|stated| {
            let account = AlpacaAccount::new(Alpaca::unkeyed(stated));
            playbook
                .play(&universe, &BTreeMap::new(), account.paper())
                .map(|_| ())
        });
        assert_eq!(
            played,
            [
                Err(PlayRefusal::ExerciseOffPaper {
                    from: chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap()
                }),
                Ok(()),
            ]
        );
    }

    #[test]
    fn test_orders_read_as_the_paper_account_sends_them() {
        let canceled = broker_order(CANCELED.as_bytes()).unwrap();
        assert_eq!(
            canceled.id(),
            &BrokerOrderId::new("cfdd3ad8-5f57-44fe-9066-4adbf6bcd221".to_string())
        );
        assert_eq!(
            canceled.report(),
            OrderReport::new(
                OrderStatus::Closed(OrderEnding::Canceled),
                None,
                "2026-09-25T14:59:42.110148Z".parse().unwrap()
            )
        );
        let filled = broker_order(FILLED.as_bytes()).unwrap();
        assert_eq!(
            filled.report(),
            OrderReport::new(
                OrderStatus::Closed(OrderEnding::Filled),
                OrderExecution::new(
                    Shares::whole(26).unwrap(),
                    Price::from_ticks(37_890_000).unwrap()
                ),
                "2026-08-21T19:45:07.724724Z".parse().unwrap()
            )
        );
        let unpriced = FILLED.replace(
            r#""filled_avg_price":"37.89""#,
            r#""filled_avg_price":null"#,
        );
        assert!(matches!(
            broker_order(unpriced.as_bytes()),
            Err(BrokerError::Malformed {
                field: "filled_avg_price",
                ..
            })
        ));
    }

    /// Long whole, long fractional and short positions as the paper account returned them on 2026-10-06, trimmed to
    /// the fields read and two beside.
    const POSITIONS: &str = r#"[{"symbol":"AAPL","qty":"1","side":"long","asset_class":"us_equity"},{"symbol":"F","qty":"-1","side":"short","asset_class":"us_equity"},{"symbol":"SPY","qty":"0.5","side":"long","asset_class":"us_equity"}]"#;

    /// The account and its positions as the paper account returned them, empty on 2026-10-05 and held on 2026-10-06.
    #[test]
    fn test_the_book_reads_as_the_paper_account_sends_it() {
        let account = br#"{"status":"ACTIVE","cash":"19752.73","currency":"USD","equity":"19752.73","buying_power":"79010.92"}"#;
        assert_eq!(
            book(account, b"[]").unwrap(),
            Book::reported(Cash::from_units(19_752_730_000_000_000), [])
        );
        let held = br#"{"status":"ACTIVE","cash":"19041.14","currency":"USD"}"#;
        let book_held = book(held, POSITIONS.as_bytes()).unwrap();
        assert_eq!(
            book_held
                .positions()
                .keys()
                .map(Symbol::as_str)
                .collect::<Vec<_>>(),
            ["AAPL", "F", "SPY"]
        );
        assert_eq!(
            book_held,
            Book::reported(
                Cash::from_units(19_041_140_000_000_000),
                [
                    (
                        Symbol::new("AAPL").unwrap(),
                        Position::from_units(1_000_000)
                    ),
                    (Symbol::new("F").unwrap(), Position::from_units(-1_000_000)),
                    (Symbol::new("SPY").unwrap(), Position::from_units(500_000)),
                ]
            )
        );
        assert!(book(b"", b"[]").is_err());
        assert!(book(account, b"").is_err());
        assert!(matches!(
            book(account, br#"[{"symbol":"spy","qty":"1","side":"long"}]"#),
            Err(BrokerError::Symbol(SymbolRefusal::Malformed { raw })) if raw == "spy"
        ));
        for disagreeing in [
            br#"[{"symbol":"F","qty":"1","side":"short"}]"#.as_slice(),
            br#"[{"symbol":"F","qty":"-1","side":"long"}]"#.as_slice(),
        ] {
            assert!(matches!(
                book(account, disagreeing),
                Err(BrokerError::Malformed { field: "qty", .. })
            ));
        }
    }

    /// Alpaca's documented names read alike through serde and strum, and nothing else reads.
    #[test]
    fn test_the_vendor_statuses_read_by_their_documented_names() {
        use strum::IntoEnumIterator;

        let orders: Vec<&str> = AlpacaOrderStatus::iter().map(Into::into).collect();
        assert_eq!(
            orders,
            [
                "new",
                "partially_filled",
                "filled",
                "done_for_day",
                "canceled",
                "expired",
                "replaced",
                "pending_cancel",
                "pending_replace",
                "accepted",
                "pending_new",
                "accepted_for_bidding",
                "stopped",
                "rejected",
                "suspended",
                "calculated",
                "held",
            ]
        );
        let assets: Vec<&str> = AlpacaAssetStatus::iter().map(Into::into).collect();
        assert_eq!(assets, ["active", "inactive"]);
        for status in AlpacaOrderStatus::iter() {
            let named = format!("\"{status}\"");
            assert_eq!(
                serde_json::from_str::<AlpacaOrderStatus>(&named).unwrap(),
                status
            );
            assert_eq!(status.to_string().parse(), Ok(status));
        }
        for status in AlpacaAssetStatus::iter() {
            let named = format!("\"{status}\"");
            assert_eq!(
                serde_json::from_str::<AlpacaAssetStatus>(&named).unwrap(),
                status
            );
            assert_eq!(status.to_string().parse(), Ok(status));
        }
        assert!(serde_json::from_str::<AlpacaOrderStatus>(r#""Filled""#).is_err());
        assert!(serde_json::from_str::<AlpacaAssetStatus>(r#""delisted""#).is_err());
        let sides: Vec<&str> = AlpacaPositionSide::iter().map(Into::into).collect();
        assert_eq!(sides, ["long", "short"]);
        for side in AlpacaPositionSide::iter() {
            let named = format!("\"{side}\"");
            assert_eq!(
                serde_json::from_str::<AlpacaPositionSide>(&named).unwrap(),
                side
            );
            assert_eq!(side.to_string().parse(), Ok(side));
        }
        assert!(serde_json::from_str::<AlpacaPositionSide>(r#""Long""#).is_err());
    }

    #[test]
    fn test_every_status_maps_or_is_refused() {
        use strum::IntoEnumIterator;

        let closed: Vec<(&str, OrderStatus)> = AlpacaOrderStatus::iter()
            .filter_map(|status| {
                order_status(status)
                    .ok()
                    .map(|mapped| (status.into(), mapped))
            })
            .filter(|(_, mapped)| *mapped != OrderStatus::Open)
            .collect();
        assert_eq!(
            closed,
            [
                ("filled", OrderStatus::Closed(OrderEnding::Filled)),
                ("canceled", OrderStatus::Closed(OrderEnding::Canceled)),
                ("expired", OrderStatus::Closed(OrderEnding::Expired)),
                ("rejected", OrderStatus::Closed(OrderEnding::Rejected)),
            ]
        );
        let refused: Vec<&str> = AlpacaOrderStatus::iter()
            .filter(|status| order_status(*status).is_err())
            .map(Into::into)
            .collect();
        assert_eq!(refused, ["replaced"]);
        assert!(matches!(
            order_status(AlpacaOrderStatus::Replaced),
            Err(BrokerError::UnmappedStatus {
                status: AlpacaOrderStatus::Replaced
            })
        ));
        let unknown = CANCELED.replace(r#""status":"canceled""#, r#""status":"unheard_of""#);
        assert!(matches!(
            broker_order(unknown.as_bytes()),
            Err(BrokerError::Fetch(FetchError::Malformed { reason })) if reason.contains("unheard_of")
        ));
    }

    /// Assets as the paper account returned them on 2026-11-08, trimmed to the fields read and one beside, a synthetic
    /// shortable name that is hard to borrow, and its 404 for a symbol it does not list.
    #[test]
    fn test_assets_read_as_the_paper_account_sends_them() {
        let read = |body: &str| asset(Ok(body.as_bytes().to_vec())).unwrap();
        let readings = [
            r#"{"symbol":"SPY","status":"active","tradable":true,"fractionable":true,"shortable":true,"easy_to_borrow":true}"#,
            r#"{"symbol":"VWDRY","status":"active","tradable":true,"fractionable":false,"shortable":true,"easy_to_borrow":true}"#,
            r#"{"symbol":"SSUNF","status":"active","tradable":false,"fractionable":false,"shortable":false,"easy_to_borrow":false}"#,
            r#"{"symbol":"DDG","status":"inactive","tradable":false,"fractionable":true,"shortable":false,"easy_to_borrow":false}"#,
            r#"{"symbol":"HTB","status":"active","tradable":true,"fractionable":true,"shortable":true,"easy_to_borrow":false}"#,
        ]
        .map(read);
        assert_eq!(
            readings,
            [
                (Tradability::Fractionable, Some(Shortability::EasyToBorrow)),
                (
                    Tradability::WholeSharesOnly,
                    Some(Shortability::EasyToBorrow)
                ),
                (Tradability::Untradable, Some(Shortability::Unshortable)),
                (Tradability::Untradable, Some(Shortability::Unshortable)),
                (Tradability::Fractionable, Some(Shortability::HardToBorrow)),
            ]
        );
        let refused = |status| {
            asset(Err(FetchError::Refused {
                status,
                body: r#"{"code":40410000,"message":"asset not found for NOSUCHSYM"}"#.to_string(),
            }))
        };
        assert_eq!(refused(404).unwrap(), (Tradability::Unlisted, None));
        assert!(matches!(
            refused(403),
            Err(BrokerError::Fetch(FetchError::Refused { status: 403, .. }))
        ));
        assert!(matches!(
            asset(Ok(br#"{"status":"delisted","tradable":false,"fractionable":false,"shortable":false,"easy_to_borrow":false}"#.to_vec())),
            Err(BrokerError::Fetch(FetchError::Malformed { reason })) if reason.contains("delisted")
        ));
    }

    #[test]
    fn test_decimals_read_exactly_or_are_refused() {
        let exact = |raw, digits| decimal(raw, digits, Rounding::Exact, "qty");
        let rounded = |raw, digits| decimal(raw, digits, Rounding::HalfAwayFromZero, "price");
        assert_eq!(
            exact("19752.73", CASH_DIGITS).unwrap(),
            19_752_730_000_000_000
        );
        assert_eq!(exact("-5", SHARE_DIGITS).unwrap(), -5_000_000);
        assert_eq!(exact("0.500000000", SHARE_DIGITS).unwrap(), 500_000);
        assert_eq!(rounded("37.8912345", PRICE_DIGITS).unwrap(), 37_891_235);
        assert_eq!(rounded("37.8912344", PRICE_DIGITS).unwrap(), 37_891_234);
        assert_eq!(rounded("0.1234567", SHARE_DIGITS).unwrap(), 123_457);
        assert_eq!(rounded("-0.0000005", PRICE_DIGITS).unwrap(), -1);
        assert_eq!(rounded("9.9999995", PRICE_DIGITS).unwrap(), 10_000_000);
        assert_eq!(rounded("-0.5", 0).unwrap(), -1);
        for raw in ["0.1234567", "", ".5", "1e3", "--1", "1,000", " 1"] {
            assert!(
                matches!(exact(raw, SHARE_DIGITS), Err(BrokerError::Malformed { field: "qty", raw: refused }) if refused == raw),
                "{raw}"
            );
        }
        assert_eq!(units_to_decimal(1_500_000, SHARE_DIGITS), "1.5");
        assert_eq!(units_to_decimal(3_000_000, SHARE_DIGITS), "3");
        assert_eq!(units_to_decimal(1, SHARE_DIGITS), "0.000001");
    }

    #[test]
    fn test_an_unanswered_submission_is_told_apart_from_a_refused_one() {
        assert!(matches!(
            submitted(Outcome::Transient("status 503".to_string())),
            Err(BrokerError::Unanswered { cause }) if cause == "status 503"
        ));
        assert!(matches!(
            submitted(Outcome::Refused {
                status: 422,
                body: "duplicate".to_string()
            }),
            Err(BrokerError::Fetch(FetchError::Refused { status: 422, .. }))
        ));
        assert_eq!(
            submitted(Outcome::Body(CANCELED.as_bytes().to_vec()))
                .unwrap()
                .id(),
            &BrokerOrderId::new("cfdd3ad8-5f57-44fe-9066-4adbf6bcd221".to_string())
        );
        for unreadable in [
            &b""[..],
            &CANCELED.replace("canceled", "replaced").into_bytes(),
        ] {
            assert!(matches!(
                submitted(Outcome::Body(unreadable.to_vec())),
                Err(BrokerError::Unanswered { cause }) if cause.starts_with("accepted, then unreadable")
            ));
        }
    }

    #[test]
    fn test_a_cancel_names_the_order_by_the_brokers_id() {
        assert_eq!(
            order_path(&BrokerOrderId::new("61e69015-8549".to_string())),
            "/v2/orders/61e69015-8549"
        );
    }

    #[test]
    fn test_a_cancel_past_canceling_is_told_apart_from_a_failure() {
        let refused = |status| {
            canceled(Err(FetchError::Refused {
                status,
                body: String::new(),
            }))
        };
        assert!(canceled(Ok(Vec::new())).is_ok());
        assert!(refused(422).is_ok());
        assert!(matches!(
            refused(404),
            Err(BrokerError::Fetch(FetchError::Refused { status: 404, .. }))
        ));
    }

    proptest! {
        #[test]
        fn property_a_quantity_written_reads_back(units in any::<u64>()) {
            let written = units_to_decimal(u128::from(units), SHARE_DIGITS);
            prop_assert_eq!(decimal(&written, SHARE_DIGITS, Rounding::Exact, "qty").unwrap(), i128::from(units));
        }
    }

    /// Reads the paper account's fills since 2026-11-06 and keeps that session's, which span two pages: 174 counted by
    /// hand from the activities endpoint on 2026-11-08.
    #[tokio::test]
    #[ignore = "reads the Alpaca paper account; run deliberately under a development secretspec profile"]
    async fn live_a_sessions_fills_read_across_pages() {
        let account = AlpacaAccount::new(
            Alpaca::for_account(reqwest::Client::new(), Account::Paper).unwrap(),
        );
        let session = crate::common::time::SessionDate::from_date(
            chrono::NaiveDate::from_ymd_opt(2026, 11, 6).unwrap(),
        );
        let (start, end) = session.bounds();
        let fills = account.fills(start).await.unwrap();
        let within = fills
            .iter()
            .filter(|fill| fill.filled_against() < end)
            .count();
        assert_eq!(within, 174);
        assert!(
            fills
                .windows(2)
                .all(|pair| pair[0].filled_against() <= pair[1].filled_against())
        );
    }

    /// Submits one SPY share on the paper account while the market is closed, reads it back by its client order id,
    /// cancels it, and folds every report through the order state; the account ends where it began.
    #[tokio::test]
    #[ignore = "trades on the Alpaca paper account; run deliberately under a development secretspec profile"]
    async fn live_a_paper_order_is_submitted_read_back_and_canceled() {
        let alpaca = Alpaca::for_account(reqwest::Client::new(), Account::Paper).unwrap();
        let clock: serde_json::Value = parse(
            &with_retries(|| send(alpaca.trading(Method::GET, "/v2/clock")))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            clock["is_open"], false,
            "run while the market is closed, so the order cannot fill"
        );
        let account = AlpacaAccount::new(alpaca);
        let before = account.book().await.unwrap();
        let spy = Symbol::new("SPY").unwrap();
        let order = orders(
            &Book::empty(),
            &Target::new(BTreeMap::from([(spy.clone(), Shares::whole(1).unwrap())])),
        )
        .remove(0);
        let id = ClientOrderId::new(RunId::new(Uuid::new_v4()), 0);
        let submitted = account
            .submit(&OrderRequest::priced(order.clone(), id, MARKET))
            .await
            .unwrap();
        let read = account.order(id).await.unwrap();
        assert_eq!(read.id(), submitted.id());
        account.cancel(read.id()).await.unwrap();
        let mut last = account.order(id).await.unwrap();
        for _ in 0..20 {
            match last.report().status() {
                OrderStatus::Open => {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    last = account.order(id).await.unwrap();
                }
                OrderStatus::Closed(_) => break,
            }
        }
        let state = [submitted.report(), read.report(), last.report()]
            .into_iter()
            .try_fold(OrderState::submitted(), |state, report| {
                state.observe(&order, report)
            })
            .unwrap();
        println!("closed as {state:?}");
        match (state.closed(), state.executed()) {
            (Some(_), None) => {}
            (Some(_), Some(_)) | (None, _) => {
                panic!(
                    "the order did not close unfilled: {state:?}; flatten SPY on the paper account by hand"
                )
            }
        }
        assert_eq!(account.book().await.unwrap(), before);
    }

    /// On a flat paper account while the market is closed, places one SPY order, reads it as open, asks for every
    /// position closed, and reads no order open after; refuses a held book rather than close it.
    #[tokio::test]
    #[ignore = "trades on the Alpaca paper account; run deliberately under a development secretspec profile"]
    async fn live_close_all_cancels_open_orders_on_a_flat_paper_account() {
        let alpaca = Alpaca::for_account(reqwest::Client::new(), Account::Paper).unwrap();
        let clock: serde_json::Value = parse(
            &with_retries(|| send(alpaca.trading(Method::GET, "/v2/clock")))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            clock["is_open"], false,
            "run while the market is closed, so the order cannot fill"
        );
        let account = AlpacaAccount::new(alpaca);
        let before = account.book().await.unwrap();
        assert!(
            before.positions().is_empty(),
            "the paper book holds positions; this test only closes orders"
        );
        assert!(
            !account.any_order_open().await.unwrap(),
            "an order is already open"
        );
        let spy = Symbol::new("SPY").unwrap();
        let order = orders(
            &Book::empty(),
            &Target::new(BTreeMap::from([(spy, Shares::whole(1).unwrap())])),
        )
        .remove(0);
        let id = ClientOrderId::new(RunId::new(Uuid::new_v4()), 0);
        account
            .submit(&OrderRequest::priced(order, id, MARKET))
            .await
            .unwrap();
        assert!(account.any_order_open().await.unwrap());
        account.close_all().await.unwrap();
        let mut open = true;
        for _ in 0..20 {
            open = account.any_order_open().await.unwrap();
            match open {
                true => tokio::time::sleep(std::time::Duration::from_millis(500)).await,
                false => break,
            }
        }
        assert!(
            !open,
            "close_all left the order open; cancel it on the paper account by hand"
        );
        assert_eq!(account.book().await.unwrap(), before);
    }
}
