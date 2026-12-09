//! Massive's grouped daily bars, which are also a session's symbol list, and its reference data: trade conditions,
//! splits, each symbol's details as of a date, and the 3-month Treasury yield.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, NaiveDate};
use serde::Deserialize;

use super::retry::{FetchError, send, with_retries};
use super::{
    Accepted, Fetched, RefusedRow, RowRefusal, Secret, SessionBars, VariableRefusal, variable,
};
use crate::common::laboratory::risk_free::AnnualYield;
use crate::common::market::corporate_actions::{ActionId, Split, SplitRatio};
use crate::common::market::quote_conditions::{
    ListedKind, ListedName, ListedQuoteCondition, QuoteConditionTable,
};
use crate::common::market::record::{Bar, BarInterval, BarPrices};
use crate::common::market::security_details::{
    CentralIndexKey, IndustryCode, MarketIdentifierCode, SecurityDetails, SecurityType,
};
use crate::common::market::trade_bars::{
    Condition, ConditionCode, ConditionLetter, ConditionStatus, TradeConditions, UpdateRules,
};
use crate::common::market::{
    DollarVolume, Dollars, DollarsRefusal, Price, Shares, Symbol, SymbolRefusal, TradeCount,
};
use crate::common::monoid::{Monoid, Tally};
use crate::common::time::SessionDate;

/// Exchange test tickers, which print in the grouped daily but are not securities. An exact list rather than a pattern,
/// because ZTS, ZBRA and CBOE are real.
const EXCHANGE_TEST_TICKERS: [&str; 34] = [
    "ATEST", "CBOA", "CBOJ", "CBOL", "CBOO", "CBOT", "CBOX", "CBOY", "CBXA", "CBXJ", "CBXL",
    "CBXO", "CBXY", "IBOT", "MTEST", "MTEST.A", "NTEST", "NTEST.H", "NTEST.I", "ZBZX", "ZEXIT",
    "ZIEXT", "ZJZZT", "ZTEST", "ZTST", "ZVZZT", "ZWZZT", "ZXIET", "ZXZZT", "ZZZTA", "ZZZTE",
    "ZZZTS", "ZZZTT", "ZZZTX",
];

/// Whether `ticker` is an exchange test ticker.
fn is_exchange_test_ticker(ticker: &str) -> bool {
    EXCHANGE_TEST_TICKERS.contains(&ticker)
}

pub struct Massive {
    http_client: reqwest::Client,
    base_url: String,
    api_key: Secret,
}

/// The most days one Treasury request asks for, past the whole series since 1962, so it always answers in one page.
const TREASURY_DAYS_AT_MOST: &str = "50000";

/// The first day the 3-month yield was published, as the live series shows; earlier days carry none.
const THREE_MONTH_SERIES_BEGAN: NaiveDate = match NaiveDate::from_ymd_opt(1981, 9, 1) {
    Some(date) => date,
    None => panic!("the series began on a real date"),
};

#[derive(Deserialize)]
struct TreasuryResponse {
    #[serde(default)]
    results: Vec<TreasuryRow>,
    next_url: Option<String>,
}

#[derive(Deserialize)]
struct TreasuryRow {
    date: NaiveDate,
    /// Absent before the series began in 1981.
    yield_3_month: Option<f64>,
}

#[derive(Deserialize)]
struct GroupedResponse {
    /// Absent on a session with no trading.
    #[serde(default)]
    results: Vec<GroupedRow>,
}

#[derive(Deserialize)]
struct GroupedRow {
    #[serde(rename = "T")]
    ticker: String,
    #[serde(rename = "o")]
    open: f64,
    #[serde(rename = "h")]
    high: f64,
    #[serde(rename = "l")]
    low: f64,
    #[serde(rename = "c")]
    close: f64,
    #[serde(rename = "v")]
    volume: f64,
    #[serde(rename = "vw")]
    volume_weighted_average_price: Option<f64>,
    #[serde(rename = "n")]
    trade_count: Option<u64>,
    /// Milliseconds since the epoch at the session's Eastern midnight.
    #[serde(rename = "t")]
    timestamp: i64,
}

impl Massive {
    /// Reads `MASSIVE_BASE_URL` and `MASSIVE_API_KEY`.
    pub fn from_environment(http_client: reqwest::Client) -> Result<Self, VariableRefusal> {
        Ok(Self {
            http_client,
            base_url: variable("MASSIVE_BASE_URL")?,
            api_key: Secret::new(variable("MASSIVE_API_KEY")?),
        })
    }

    /// The 3-month Treasury yield for each day on or after `since` that has one, from one response.
    pub async fn treasury_yields(
        &self,
        since: NaiveDate,
    ) -> Fetched<BTreeMap<NaiveDate, AnnualYield>> {
        let url = format!("{}/fed/v1/treasury-yields", self.base_url);
        let since = since.to_string();
        let body = with_retries(|| {
            send(
                self.http_client
                    .get(&url)
                    .bearer_auth(self.api_key.expose())
                    .query(&[
                        ("date.gte", since.as_str()),
                        ("limit", TREASURY_DAYS_AT_MOST),
                        ("sort", "date.asc"),
                    ]),
            )
        })
        .await;
        match body {
            Ok(body) => Fetched::new(parse_treasury_yields(&body), vec![body]),
            Err(error) => Fetched::new(Err(error), Vec::new()),
        }
    }

    /// The sale conditions a stock print can carry, with the consolidated tape's update rules for each, and the bbo
    /// quote conditions, both parsed from the one listing.
    pub async fn conditions(&self) -> Fetched<ListedConditions> {
        let url = format!("{}/v3/reference/conditions", self.base_url);
        let body = with_retries(|| {
            send(
                self.http_client
                    .get(&url)
                    .bearer_auth(self.api_key.expose())
                    .query(&[("asset_class", "stocks"), ("limit", "1000")]),
            )
        })
        .await;
        match body {
            Ok(body) => Fetched::new(parse_conditions(&body), vec![body]),
            Err(error) => Fetched::new(Err(error), Vec::new()),
        }
    }

    /// Unadjusted daily bars for every exchange-listed ticker that traded on `session`.
    pub async fn grouped_daily(&self, session: SessionDate) -> Fetched<SessionBars> {
        let url = format!(
            "{}/v2/aggs/grouped/locale/us/market/stocks/{session}",
            self.base_url
        );
        let body = with_retries(|| {
            send(
                self.http_client
                    .get(&url)
                    .bearer_auth(self.api_key.expose())
                    .query(&[("adjusted", "false"), ("include_otc", "false")]),
            )
        })
        .await;
        match body {
            Ok(body) => Fetched::new(parse_grouped_daily(&body, session), vec![body]),
            Err(error) => Fetched::new(Err(error), Vec::new()),
        }
    }

    /// Every split Massive has published, past and announced, as one table.
    pub async fn splits(&self) -> Fetched<SplitTable> {
        let url = format!("{}/v3/reference/splits", self.base_url);
        let mut read = SplitPages::empty();
        let mut bodies = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = BTreeSet::new();
        for _ in 0..SPLITS_PAGES_AT_MOST {
            let body = with_retries(|| {
                let mut query = vec![("limit", SPLITS_PAGE_LIMIT)];
                if let Some(cursor) = cursor.as_deref() {
                    query.push(("cursor", cursor));
                }
                send(
                    self.http_client
                        .get(&url)
                        .bearer_auth(self.api_key.expose())
                        .query(&query),
                )
            })
            .await;
            let body = match body {
                Ok(body) => body,
                Err(error) => return Fetched::new(Err(error), bodies),
            };
            let parsed = parse_splits_page(&body);
            bodies.push(body);
            let (page, next) = match parsed {
                Ok(parsed) => parsed,
                Err(error) => return Fetched::new(Err(error), bodies),
            };
            read = read.combine(page);
            match next {
                None => return Fetched::new(Ok(read.unique()), bodies),
                Some(next) if !seen.insert(next.clone()) => {
                    let reason = format!("splits cursor {next} repeated");
                    return Fetched::new(Err(FetchError::Malformed { reason }), bodies);
                }
                Some(next) => cursor = Some(next),
            }
        }
        let reason = format!("splits did not end within {SPLITS_PAGES_AT_MOST} pages");
        Fetched::new(Err(FetchError::Malformed { reason }), bodies)
    }

    /// `symbol`'s details as Massive held them on `as_of`; a symbol not listed that day is `Missing`, not an error.
    pub async fn security_details(
        &self,
        symbol: &Symbol,
        as_of: SessionDate,
    ) -> Fetched<DetailsAnswer> {
        let ticker = massive_ticker(symbol);
        let url = format!("{}/v3/reference/tickers/{ticker}", self.base_url);
        let date = as_of.to_string();
        let answer = with_retries(|| {
            send(
                self.http_client
                    .get(&url)
                    .bearer_auth(self.api_key.expose())
                    .query(&[("date", date.as_str())]),
            )
        })
        .await;
        match answer {
            Ok(body) => Fetched::new(parse_security_details(&body, symbol, &ticker), vec![body]),
            // The refusal keeps the body as text, which for Massive's short JSON answer is the bytes it sent.
            Err(FetchError::Refused { status: 404, body }) => {
                Fetched::new(Ok(DetailsAnswer::Missing), vec![body.into_bytes()])
            }
            Err(error) => Fetched::new(Err(error), Vec::new()),
        }
    }
}

const SPLITS_PAGE_LIMIT: &str = "1000";
/// Far past the table's 29 pages, so a cursor that never ends is caught.
const SPLITS_PAGES_AT_MOST: usize = 200;

/// Massive's split table, one copy of each action, with every row that did not become a split.
#[derive(Debug, Clone, PartialEq)]
pub struct SplitTable {
    splits: Vec<Split>,
    refused: Vec<RefusedRow>,
}

impl SplitTable {
    pub fn splits(&self) -> &[Split] {
        &self.splits
    }

    pub fn refused(&self) -> &[RefusedRow] {
        &self.refused
    }
}

/// Split pages as read, an action Massive lists twice still listed twice.
#[derive(Debug, Clone, PartialEq)]
struct SplitPages {
    splits: Vec<Split>,
    refused: Vec<RefusedRow>,
    /// How often each identifier was listed, refused rows included.
    listed: Tally<String>,
}

/// Pages concatenate in the order they were read.
impl Monoid for SplitPages {
    fn empty() -> Self {
        Self {
            splits: Vec::new(),
            refused: Vec::new(),
            listed: Tally::empty(),
        }
    }

    fn combine(mut self, other: Self) -> Self {
        self.splits.extend(other.splits);
        self.refused.extend(other.refused);
        self.listed = self.listed.combine(other.listed);
        self
    }
}

impl SplitPages {
    /// The table with one copy of an action Massive lists more than once identically; copies that disagree, or a copy
    /// beside one refused, refuse every copy, since nothing says which is true.
    fn unique(self) -> SplitTable {
        let mut copies: BTreeMap<ActionId, Vec<Split>> = BTreeMap::new();
        for split in self.splits {
            copies.entry(split.id().clone()).or_default().push(split);
        }
        let mut splits = Vec::new();
        let mut refused = self.refused;
        for (id, mut copies) in copies {
            let listed = self
                .listed
                .counts()
                .get(id.as_str())
                .map(|count| count.get());
            let whole = listed == Some(copies.len() as u64);
            if whole && copies.windows(2).all(|pair| pair[0] == pair[1]) {
                copies.truncate(1);
                splits.extend(copies);
            } else {
                refused.extend(copies.into_iter().map(|split| RefusedRow {
                    ticker: split.symbol().as_str().to_string(),
                    cause: RowRefusal::Duplicate,
                }));
            }
        }
        SplitTable { splits, refused }
    }
}

#[derive(Deserialize)]
struct SplitsPage {
    #[serde(default)]
    results: Vec<SplitRow>,
    next_url: Option<String>,
}

#[derive(Deserialize)]
struct SplitRow {
    id: String,
    ticker: String,
    execution_date: NaiveDate,
    split_from: f64,
    split_to: f64,
}

/// One page's splits and the cursor for the next page. Only the cursor is taken from `next_url`, so the key is never
/// sent to a host the response named.
fn parse_splits_page(body: &[u8]) -> Result<(SplitPages, Option<String>), FetchError> {
    let page: SplitsPage = serde_json::from_slice(body).map_err(|error| FetchError::Malformed {
        reason: error.to_string(),
    })?;
    let mut splits = SplitPages::empty();
    for row in page.results {
        splits.listed.add(row.id.clone());
        let split = ActionId::new(&row.id)
            .map_err(RowRefusal::ActionId)
            .and_then(|id| {
                let symbol = alpaca_symbol(&row.ticker).map_err(RowRefusal::Symbol)?;
                let ratio = SplitRatio::from_floats(row.split_from, row.split_to)
                    .map_err(RowRefusal::SplitRatio)?;
                Ok(Split::new(
                    id,
                    symbol,
                    SessionDate::from_date(row.execution_date),
                    ratio,
                ))
            });
        match split {
            Ok(split) => splits.splits.push(split),
            Err(cause) => splits.refused.push(RefusedRow {
                ticker: row.ticker,
                cause,
            }),
        }
    }
    let next = page
        .next_url
        .map(|next| {
            reqwest::Url::parse(&next)
                .ok()
                .and_then(|url| {
                    url.query_pairs()
                        .find(|(name, _)| name == "cursor")
                        .map(|(_, cursor)| cursor.into_owned())
                })
                .ok_or(FetchError::Malformed {
                    reason: format!("next_url without a cursor: {next}"),
                })
        })
        .transpose()?;
    Ok((splits, next))
}

/// What Massive answered about one symbol's details.
#[derive(Debug, Clone, PartialEq)]
pub enum DetailsAnswer {
    Details(SecurityDetails),
    /// Not listed on the date asked.
    Missing,
    Refused(RefusedRow),
}

#[derive(Deserialize)]
struct DetailsResponse {
    results: Option<DetailsRow>,
}

#[derive(Deserialize)]
struct DetailsRow {
    ticker: String,
    #[serde(rename = "type")]
    security_type: Option<String>,
    sic_code: Option<String>,
    sic_description: Option<String>,
    share_class_shares_outstanding: Option<f64>,
    market_cap: Option<f64>,
    primary_exchange: Option<String>,
    cik: Option<String>,
}

fn parse_security_details(
    body: &[u8],
    symbol: &Symbol,
    ticker: &str,
) -> Result<DetailsAnswer, FetchError> {
    let response: DetailsResponse =
        serde_json::from_slice(body).map_err(|error| FetchError::Malformed {
            reason: error.to_string(),
        })?;
    let Some(row) = response.results else {
        return Ok(DetailsAnswer::Missing);
    };
    let refused = |cause| {
        Ok(DetailsAnswer::Refused(RefusedRow {
            ticker: ticker.to_string(),
            cause,
        }))
    };
    if row.ticker != ticker {
        return refused(RowRefusal::Unrequested);
    }
    let details = (|| {
        Ok::<_, RowRefusal>(SecurityDetails::new(
            symbol.clone(),
            row.security_type.map(security_type).transpose()?,
            row.sic_code
                .as_deref()
                .map(IndustryCode::new)
                .transpose()
                .map_err(RowRefusal::IndustryCode)?,
            row.sic_description,
            row.share_class_shares_outstanding
                .map(Shares::from_float)
                .transpose()
                .map_err(RowRefusal::Shares)?,
            row.market_cap
                .map(capitalization_to_the_cent)
                .transpose()
                .map_err(RowRefusal::Dollars)?,
            row.primary_exchange
                .as_deref()
                .map(MarketIdentifierCode::new)
                .transpose()
                .map_err(RowRefusal::Exchange)?,
            row.cik
                .map(|raw| {
                    raw.parse::<u64>()
                        .ok()
                        .and_then(|value| CentralIndexKey::new(value).ok())
                        .ok_or(RowRefusal::CentralIndexKey { raw })
                })
                .transpose()?,
        ))
    })();
    match details {
        Ok(details) => Ok(DetailsAnswer::Details(details)),
        Err(cause) => refused(cause),
    }
}

/// Massive's capitalization, its own float product a few hundred-millionths off the cent, rounded to the cent.
pub(crate) fn capitalization_to_the_cent(dollars: f64) -> Result<Dollars, DollarsRefusal> {
    Dollars::from_float((dollars * 100.0).round() / 100.0)
}

pub(crate) fn parse_grouped_daily(
    body: &[u8],
    session: SessionDate,
) -> Result<SessionBars, FetchError> {
    let response: GroupedResponse =
        serde_json::from_slice(body).map_err(|error| FetchError::Malformed {
            reason: error.to_string(),
        })?;
    let mut test_tickers = Vec::new();
    // Keyed by symbol, so two tickers the notation map sends to one symbol (`ABCw` and `ABC.WS`) keep neither.
    let mut accepted = Accepted::new();
    for row in response.results {
        if is_exchange_test_ticker(&row.ticker) {
            test_tickers.push(row.ticker);
            continue;
        }
        match daily_bar(&row, session) {
            Ok(bar) => accepted.offer(bar.symbol().clone(), row.ticker, bar),
            Err(cause) => accepted.refuse(row.ticker, cause),
        }
    }
    Ok(SessionBars::new(accepted, test_tickers))
}

fn daily_bar(row: &GroupedRow, session: SessionDate) -> Result<Bar, RowRefusal> {
    let symbol = alpaca_symbol(&row.ticker).map_err(RowRefusal::Symbol)?;
    let stamped = DateTime::from_timestamp_millis(row.timestamp)
        .filter(|instant| SessionDate::at(*instant) == session);
    if stamped.is_none() {
        return Err(RowRefusal::Session {
            timestamp: row.timestamp.to_string(),
        });
    }
    let price = |dollars: f64| Price::from_dollars(dollars).map_err(RowRefusal::Price);
    let prices = BarPrices::new(
        price(row.open)?,
        price(row.high)?,
        price(row.low)?,
        price(row.close)?,
    )
    .map_err(RowRefusal::Prices)?;
    let volume = Shares::from_float(row.volume).map_err(RowRefusal::Shares)?;
    let dollar_volume = row
        .volume_weighted_average_price
        .map(|average| DollarVolume::from_average(average, volume))
        .transpose()
        .map_err(RowRefusal::DollarVolume)?;
    Bar::new(
        symbol,
        BarInterval::OneDay,
        session.regular_close(),
        prices,
        volume,
        row.trade_count.map(TradeCount::new),
        dollar_volume,
    )
    .map_err(RowRefusal::Bar)
}

#[derive(Deserialize)]
struct ConditionsResponse {
    results: Vec<ConditionRow>,
    /// Present only when the listing continues past this page.
    next_url: Option<String>,
}

/// The two tables the vendor's condition listing holds: the sale conditions a print carries and the bbo conditions a
/// quote carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedConditions {
    trades: TradeConditions,
    quotes: QuoteConditionTable,
}

impl ListedConditions {
    pub fn new(trades: TradeConditions, quotes: QuoteConditionTable) -> Self {
        Self { trades, quotes }
    }

    pub fn trades(&self) -> &TradeConditions {
        &self.trades
    }

    pub fn quotes(&self) -> &QuoteConditionTable {
        &self.quotes
    }

    pub fn into_trades(self) -> TradeConditions {
        self.trades
    }
}

/// Both tables of one listing, each refused whole as its own parse refuses it.
fn parse_conditions(body: &[u8]) -> Result<ListedConditions, FetchError> {
    Ok(ListedConditions::new(
        parse_trade_conditions(body)?,
        parse_quote_conditions(body)?,
    ))
}

/// The rows of the listing whose data types include `bbo` or `nbbo`, each kind a quote's conditions can hold; a code
/// `QuoteCondition` does not name is kept, so the load check rather than the fetch reports it.
fn parse_quote_conditions(body: &[u8]) -> Result<QuoteConditionTable, FetchError> {
    let malformed = |reason: String| FetchError::Malformed { reason };
    let response: ConditionsResponse =
        serde_json::from_slice(body).map_err(|error| malformed(error.to_string()))?;
    if let Some(next) = response.next_url {
        return Err(malformed(format!("the listing continues at {next}")));
    }
    let mut rows = Vec::new();
    for row in response.results {
        if !row
            .data_types
            .iter()
            .any(|kind| kind == "bbo" || kind == "nbbo")
        {
            continue;
        }
        let kind = row
            .kind
            .parse::<ListedKind>()
            .map_err(|_| malformed(format!("bbo condition {} is of kind {}", row.id, row.kind)))?;
        let letter = |plan: &str| -> Result<Option<ConditionLetter>, FetchError> {
            row.sip_mapping
                .get(plan)
                .map(|spelled| ConditionLetter::new(spelled))
                .transpose()
                .map_err(|refusal| {
                    malformed(format!("bbo condition {} spells {plan}: {refusal}", row.id))
                })
        };
        rows.push(ListedQuoteCondition::new(
            row.id,
            row.legacy,
            kind,
            ListedName::new(row.name.clone()),
            letter("CTA")?,
            letter("UTP")?,
        ));
    }
    QuoteConditionTable::new(rows).map_err(|duplicate| {
        malformed(format!(
            "bbo condition {} is listed twice as current",
            duplicate.code
        ))
    })
}

#[derive(Deserialize)]
struct ConditionRow {
    id: u16,
    #[serde(rename = "type")]
    kind: String,
    /// The vendor's display name.
    #[serde(default)]
    name: String,
    /// Which feeds the condition appears on: `trade`, `bbo` or `nbbo`.
    #[serde(default)]
    data_types: Vec<String>,
    update_rules: Option<ConditionUpdateRules>,
    /// The letter each tape spells the condition with, keyed by the vendor's name for the plan.
    #[serde(default)]
    sip_mapping: BTreeMap<String, String>,
    /// Kept for history and no longer printed.
    #[serde(default)]
    legacy: bool,
}

#[derive(Deserialize)]
struct ConditionUpdateRules {
    consolidated: ConditionRules,
}

#[derive(Deserialize)]
struct ConditionRules {
    updates_volume: bool,
    updates_high_low: bool,
    updates_open_close: bool,
}

/// The sale and trade-through-exempt conditions, the two kinds a print's `conditions` holds; a sale condition
/// without rules, or a listing that continues, refuses the whole table, since a missing code would read as unknown.
fn parse_trade_conditions(body: &[u8]) -> Result<TradeConditions, FetchError> {
    let malformed = |reason: String| FetchError::Malformed { reason };
    let response: ConditionsResponse =
        serde_json::from_slice(body).map_err(|error| malformed(error.to_string()))?;
    if let Some(next) = response.next_url {
        return Err(malformed(format!("the listing continues at {next}")));
    }
    let mut rules = BTreeMap::new();
    for row in response.results {
        match row.kind.as_str() {
            "sale_condition" | "trade_thru_exempt" => {
                let consolidated = row
                    .update_rules
                    .ok_or_else(|| malformed(format!("condition {} has no update rules", row.id)))?
                    .consolidated;
                let rule = UpdateRules {
                    volume: consolidated.updates_volume,
                    high_low: consolidated.updates_high_low,
                    open_close: consolidated.updates_open_close,
                };
                let letter = |plan: &str| -> Result<Option<ConditionLetter>, FetchError> {
                    row.sip_mapping
                        .get(plan)
                        .map(|spelled| ConditionLetter::new(spelled))
                        .transpose()
                        .map_err(|refusal| {
                            malformed(format!("condition {} spells {plan}: {refusal}", row.id))
                        })
                };
                let status = match row.legacy {
                    false => ConditionStatus::Current,
                    true => ConditionStatus::Retired,
                };
                let condition = Condition::new(rule, letter("CTA")?, letter("UTP")?, status);
                if rules
                    .insert(ConditionCode::new(row.id), condition)
                    .is_some()
                {
                    return Err(malformed(format!("condition {} is listed twice", row.id)));
                }
            }
            _ => {}
        }
    }
    Ok(TradeConditions::new(rules))
}

/// Massive's security type codes, each spelled as Massive spells it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "UPPERCASE")]
enum MassiveTypeCode {
    #[strum(serialize = "CS")]
    CommonStock,
    #[strum(serialize = "ETF")]
    ExchangeTradedFund,
    Warrant,
    #[strum(serialize = "ADRC")]
    DepositaryReceipt,
    Fund,
    Unit,
    #[strum(serialize = "SP")]
    StructuredProduct,
    #[strum(serialize = "PFD")]
    PreferredStock,
    #[strum(serialize = "ETS")]
    ExchangeTradedSecurity,
    #[strum(serialize = "ETN")]
    ExchangeTradedNote,
    #[strum(serialize = "ETV")]
    ExchangeTradedVehicle,
    Right,
    Index,
}

impl From<MassiveTypeCode> for SecurityType {
    fn from(code: MassiveTypeCode) -> Self {
        match code {
            MassiveTypeCode::CommonStock => Self::CommonStock,
            MassiveTypeCode::ExchangeTradedFund => Self::ExchangeTradedFund,
            MassiveTypeCode::Warrant => Self::Warrant,
            MassiveTypeCode::DepositaryReceipt => Self::DepositaryReceipt,
            MassiveTypeCode::Fund => Self::Fund,
            MassiveTypeCode::Unit => Self::Unit,
            MassiveTypeCode::StructuredProduct => Self::StructuredProduct,
            MassiveTypeCode::PreferredStock => Self::PreferredStock,
            MassiveTypeCode::ExchangeTradedSecurity => Self::ExchangeTradedSecurity,
            MassiveTypeCode::ExchangeTradedNote => Self::ExchangeTradedNote,
            MassiveTypeCode::ExchangeTradedVehicle => Self::ExchangeTradedVehicle,
            MassiveTypeCode::Right => Self::Right,
            MassiveTypeCode::Index => Self::Index,
        }
    }
}

/// Massive's security type `code` in our terms, refused with itself when no variant names it.
fn security_type(code: String) -> Result<SecurityType, RowRefusal> {
    match code.parse::<MassiveTypeCode>() {
        Ok(known) => Ok(known.into()),
        Err(strum::ParseError::VariantNotFound) => Err(RowRefusal::SecurityType { raw: code }),
    }
}

/// Massive's ticker in Alpaca's notation, which `Symbol` holds: preferred `BCpC` is `BC.PRC`, warrant `ABCw` is
/// `ABC.WS` and right `ABCr` is `ABC.RT`. Anything else goes to `Symbol::new` as written, so a lowercase form no rule
/// covers is refused rather than uppercased into another security (`BCpC` is not the common `BCPC`).
fn alpaca_symbol(ticker: &str) -> Result<Symbol, SymbolRefusal> {
    let suffixed = |root: &str, suffix: &str| format!("{root}.{suffix}");
    let translated = match ticker.char_indices().rev().nth(1) {
        Some((index, 'p'))
            if ticker[index + 1..]
                .bytes()
                .all(|byte| byte.is_ascii_uppercase()) =>
        {
            suffixed(&ticker[..index], &format!("PR{}", &ticker[index + 1..]))
        }
        _ => match ticker.strip_suffix('w') {
            Some(root) => suffixed(root, "WS"),
            None => match ticker.strip_suffix('r') {
                Some(root) => suffixed(root, "RT"),
                None => ticker.to_string(),
            },
        },
    };
    Symbol::new(&translated).map_err(|_| SymbolRefusal::Malformed {
        raw: ticker.to_string(),
    })
}

/// `symbol` in Massive's notation, the inverse of `alpaca_symbol`: `BC.PRC` is `BCpC`, `ABC.WS` is `ABCw` and `ABC.RT`
/// is `ABCr`, and any other suffix is written as Massive writes it, `BRK.B`.
pub fn massive_ticker(symbol: &Symbol) -> String {
    match symbol.as_str().split_once('.') {
        Some((root, "WS")) => format!("{root}w"),
        Some((root, "RT")) => format!("{root}r"),
        Some((root, suffix)) => match suffix.strip_prefix("PR") {
            Some(series) if !series.is_empty() => format!("{root}p{series}"),
            Some(_) | None => symbol.as_str().to_string(),
        },
        None => symbol.as_str().to_string(),
    }
}

/// The days with a 3-month yield; a further page, a day repeated, a yield out of range or one missing on or after
/// `THREE_MONTH_SERIES_BEGAN` refuses the whole response, since a dropped day would silently lend its neighbour's rate.
fn parse_treasury_yields(body: &[u8]) -> Result<BTreeMap<NaiveDate, AnnualYield>, FetchError> {
    let malformed = |reason: String| FetchError::Malformed { reason };
    let response: TreasuryResponse =
        serde_json::from_slice(body).map_err(|error| malformed(error.to_string()))?;
    if let Some(next) = response.next_url {
        return Err(malformed(format!(
            "the yields continue past one page: {next}"
        )));
    }
    let mut rows = response.results;
    rows.sort_by_key(|row| row.date);
    let mut yields = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for row in rows {
        let date = row.date;
        if !seen.insert(date) {
            return Err(malformed(format!("{date}: read twice")));
        }
        match (row.yield_3_month, date < THREE_MONTH_SERIES_BEGAN) {
            (None, true) => {}
            (None, false) => return Err(malformed(format!("{date}: no 3-month yield"))),
            (Some(percent), _) => {
                let annual = AnnualYield::new(percent)
                    .map_err(|refusal| malformed(format!("{date}: {refusal}")))?;
                yields.insert(date, annual);
            }
        }
    }
    Ok(yields)
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use strum::IntoEnumIterator;

    use super::*;

    fn session() -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 9, 25).unwrap())
    }

    /// A grouped daily for 2026-09-25 with invented values in Massive's shape: every notation the mapper meets,
    /// fractional volumes, rows without `vw` or `n`, and two exchange test tickers.
    const FIXTURE: &str = r#"{"results":[
        {"T":"ABE","v":52000,"vw":0.6125,"o":0.59,"c":0.635,"h":0.655,"l":0.59,"t":1790366400000,"n":200},
        {"T":"ABFpF","v":16900.5,"vw":19.625,"o":19.75,"c":19.6,"h":19.75,"l":19.5,"t":1790366400000,"n":175},
        {"T":"ABG","v":2577.75,"vw":21.75,"o":21.8,"c":21.775,"h":21.8,"l":21.7301,"t":1790366400000,"n":50},
        {"T":"ABD","v":210482.125375,"vw":74.5,"o":73.75,"c":74.25,"h":75,"l":73.5,"t":1790366400000,"n":7500},
        {"T":"ABHp","v":16950.25,"vw":28.125,"o":28.5,"c":28.05,"h":28.5,"l":27.8101,"t":1790366400000,"n":110},
        {"T":"ABC.B","v":3000000.125,"vw":500.25,"o":500.5,"c":501,"h":502,"l":499.5,"t":1790366400000,"n":90000},
        {"T":"ABIpC","v":3300,"vw":23.5,"o":23.45,"c":23.9,"h":23.9,"l":23.4001,"t":1790366400000,"n":40},
        {"T":"ABC","v":30000000.25,"vw":340.5,"o":336,"c":341,"h":342,"l":335,"t":1790366400000,"n":600000},
        {"T":"ABJ.WS.A","v":400,"vw":21.25,"o":21.25,"c":21.25,"h":21.25,"l":21.25,"t":1790366400000,"n":6},
        {"T":"ABK.U","v":2100,"vw":11.25,"o":11.1,"c":11.5,"h":11.5,"l":11.1,"t":1790366400000,"n":16},
        {"T":"ABLrw","v":1870.5,"vw":0.01825,"o":0.02,"c":0.0158,"h":0.02,"l":0.0157,"t":1790366400000,"n":140},
        {"T":"ABMr","v":750,"vw":0.155,"o":0.155,"c":0.155,"h":0.155,"l":0.155,"t":1790366400000,"n":6},
        {"T":"ZBZX","v":0,"o":25,"c":25,"h":25,"l":25,"t":1790366400000},
        {"T":"ZTST","v":0,"o":12345,"c":12345,"h":12345,"l":12345,"t":1790366400000}
    ],"queryCount":14,"resultsCount":14,"adjusted":false,"status":"OK","request_id":"00000000000000000000000000000001","count":14}"#;

    fn fixture() -> SessionBars {
        parse_grouped_daily(FIXTURE.as_bytes(), session()).unwrap()
    }

    #[test]
    fn test_massive_notation_maps_to_alpaca() {
        let cases = [
            ("BCpC", "BC.PRC"),
            ("PEBpF", "PEB.PRF"),
            ("AIIAr", "AIIA.RT"),
            ("ABCw", "ABC.WS"),
            ("BRK.B", "BRK.B"),
            ("SBXD.U", "SBXD.U"),
            ("AAPL", "AAPL"),
        ];
        for (massive, alpaca) in cases {
            assert_eq!(
                alpaca_symbol(massive).map(|symbol| symbol.to_string()),
                Ok(alpaca.to_string()),
                "{massive}"
            );
        }
        for ticker in ["PHXEp", "BCATrw", "NE.WS.A", "BCPc"] {
            assert_eq!(
                alpaca_symbol(ticker),
                Err(SymbolRefusal::Malformed {
                    raw: ticker.to_string()
                }),
                "{ticker}"
            );
        }
    }

    #[test]
    fn test_every_grouped_row_is_a_bar_a_test_ticker_or_a_refusal() {
        let daily = fixture();
        let bars: Vec<String> = daily
            .bars
            .iter()
            .map(|bar| bar.symbol().to_string())
            .collect();
        assert_eq!(
            bars,
            [
                "ABC", "ABC.B", "ABD", "ABE", "ABF.PRF", "ABG", "ABI.PRC", "ABK.U", "ABM.RT"
            ]
        );
        assert_eq!(daily.test_tickers, ["ZBZX", "ZTST"]);
        let refused: Vec<(&str, &RowRefusal)> = daily
            .refused
            .iter()
            .map(|row| (row.ticker.as_str(), &row.cause))
            .collect();
        assert_eq!(refused.len(), 3);
        for (ticker, cause) in refused {
            assert_eq!(
                cause,
                &RowRefusal::Symbol(SymbolRefusal::Malformed {
                    raw: ticker.to_string()
                })
            );
        }
    }

    /// Each of the fixture's 14 rows is exactly one of a bar, a test ticker or a refusal.
    #[test]
    fn test_every_grouped_row_is_accounted_for_once() {
        let daily = fixture();
        assert_eq!(
            (
                daily.bars().len(),
                daily.test_tickers().len(),
                daily.refused().len()
            ),
            (9, 2, 3)
        );
    }

    #[test]
    fn test_two_tickers_naming_one_symbol_keep_neither() {
        let body = br#"{"results":[
            {"T":"ABCw","o":1,"h":1,"l":1,"c":1,"v":1,"t":1790366400000},
            {"T":"ABC.WS","o":2,"h":2,"l":2,"c":2,"v":1,"t":1790366400000}
        ]}"#;
        let daily = parse_grouped_daily(body, session()).unwrap();
        assert!(daily.bars().is_empty());
        assert_eq!(
            daily.refused(),
            [
                RefusedRow {
                    ticker: "ABCw".to_string(),
                    cause: RowRefusal::Duplicate
                },
                RefusedRow {
                    ticker: "ABC.WS".to_string(),
                    cause: RowRefusal::Duplicate
                }
            ]
        );
    }

    #[test]
    fn test_a_grouped_row_becomes_a_daily_bar_at_the_close() {
        let daily = fixture();
        let abd = daily
            .bars
            .iter()
            .find(|bar| bar.symbol().as_str() == "ABD")
            .unwrap();
        assert_eq!(abd.timestamp().to_rfc3339(), "2026-09-25T20:00:00+00:00");
        assert_eq!(abd.volume().to_string(), "210482.125375");
        assert_eq!(abd.trade_count(), Some(TradeCount::new(7500)));
        // A 74.50 average over the volume, to the float product's precision.
        assert_eq!(
            abd.dollar_volume(),
            Some(DollarVolume::from_units(15_680_918_340_437_499_904))
        );
        assert_eq!(abd.prices().open().to_string(), "73.75");
    }

    #[test]
    fn test_a_row_stamped_for_another_session_is_refused() {
        let body = br#"{"results":[{"T":"AAPL","o":1,"h":1,"l":1,"c":1,"v":1,"t":1790280000000}]}"#;
        let daily = parse_grouped_daily(body, session()).unwrap();
        assert_eq!(
            daily.refused,
            [RefusedRow {
                ticker: "AAPL".to_string(),
                cause: RowRefusal::Session {
                    timestamp: "1790280000000".to_string()
                }
            }]
        );
    }

    #[test]
    fn test_a_session_without_results_is_empty_and_a_bad_body_is_malformed() {
        let empty = parse_grouped_daily(br#"{"status":"OK","resultsCount":0}"#, session()).unwrap();
        assert!(empty.bars.is_empty() && empty.refused.is_empty());
        assert!(matches!(
            parse_grouped_daily(b"<html>", session()),
            Err(FetchError::Malformed { .. })
        ));
    }

    proptest::proptest! {
        /// The rules never send two Massive forms to one symbol; the one collision they cannot see, a warrant written
        /// both `ABCw` and `ABC.WS`, is refused at runtime as a duplicate.
        #[test]
        fn property_the_notation_map_is_injective_across_forms(first in "[A-Z]{1,4}", second in "[A-Z]{1,4}") {
            let tickers: std::collections::BTreeSet<String> = [&first, &second]
                .iter()
                .flat_map(|root| [root.to_string(), format!("{root}pA"), format!("{root}w"), format!("{root}r")])
                .collect();
            let symbols: std::collections::BTreeSet<Symbol> =
                tickers.iter().map(|ticker| alpaca_symbol(ticker).unwrap()).collect();
            proptest::prop_assert_eq!(symbols.len(), tickers.len());
        }
    }

    #[test]
    fn test_the_test_ticker_list_is_sorted_and_unique() {
        assert!(
            EXCHANGE_TEST_TICKERS
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        );
    }

    #[tokio::test]
    #[ignore = "reads the live Massive API; run under secretspec with --ignored"]
    async fn live_treasury_yields_cover_the_archive_without_a_gap() {
        let massive = Massive::from_environment(reqwest::Client::new()).unwrap();
        let since = NaiveDate::from_ymd_opt(2020, 8, 1).unwrap();
        let (yields, bodies) = massive.treasury_yields(since).await.into_parts();
        let yields = yields.unwrap();
        assert_eq!(bodies.len(), 1);
        // 1,566 days from 2020-08-03 to 2026-11-05 when probed on 2026-11-07; no business day goes without a yield.
        assert!(yields.len() >= 1_566, "{}", yields.len());
        let dates: Vec<NaiveDate> = yields.keys().copied().collect();
        let widest = dates
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).num_days())
            .max()
            .unwrap();
        assert!(widest <= 5, "{widest} days between yields");
    }

    #[tokio::test]
    #[ignore = "reads the live Massive API; run under secretspec with --ignored"]
    async fn live_grouped_daily_refuses_only_unmapped_notation() {
        let massive = Massive::from_environment(reqwest::Client::new()).unwrap();
        let daily = massive
            .grouped_daily(session())
            .await
            .into_parts()
            .0
            .unwrap();
        let total = daily.bars.len() + daily.test_tickers.len() + daily.refused.len();
        println!(
            "rows {total}, bars {}, test tickers {}, refused {}",
            daily.bars.len(),
            daily.test_tickers.len(),
            daily.refused.len()
        );
        assert!(daily.bars.len() > 12_000, "{}", daily.bars.len());
        // Only notation no rule covers may be refused; any other cause is a mapping bug.
        for row in &daily.refused {
            assert!(
                matches!(row.cause, RowRefusal::Symbol(_)),
                "{} {:?}",
                row.ticker,
                row.cause
            );
        }
    }

    /// Rows trimmed from the live conditions listing of 2026-10-05: the retired CAP election, two sale conditions, the
    /// trade-through exempt flag, a settlement condition, and two quote conditions, one listed under `nbbo` alone.
    const CONDITIONS: &str = r#"{"results": [{"id": 6, "type": "sale_condition", "name": "CAP Election", "asset_class": "stocks", "sip_mapping": {"CTA": "I"}, "update_rules": {"consolidated": {"updates_high_low": true, "updates_open_close": true, "updates_volume": true}, "market_center": {"updates_high_low": true, "updates_open_close": true, "updates_volume": true}}, "data_types": ["trade"], "legacy": true}, {"id": 10, "type": "sale_condition", "name": "Derivatively Priced", "asset_class": "stocks", "sip_mapping": {"CTA": "4", "UTP": "4"}, "update_rules": {"consolidated": {"updates_high_low": true, "updates_open_close": false, "updates_volume": true}, "market_center": {"updates_high_low": true, "updates_open_close": false, "updates_volume": true}}, "data_types": ["trade"]}, {"id": 37, "type": "sale_condition", "name": "Odd Lot Trade", "asset_class": "stocks", "sip_mapping": {"CTA": "I", "UTP": "I", "FINRA_TDDS": "I"}, "update_rules": {"consolidated": {"updates_high_low": false, "updates_open_close": false, "updates_volume": true}, "market_center": {"updates_high_low": false, "updates_open_close": false, "updates_volume": true}}, "data_types": ["trade"]}, {"id": 41, "type": "trade_thru_exempt", "name": "Trade Thru Exempt", "asset_class": "stocks", "sip_mapping": {"CTA": "1", "UTP": "X"}, "update_rules": {"consolidated": {"updates_high_low": true, "updates_open_close": true, "updates_volume": true}, "market_center": {"updates_high_low": true, "updates_open_close": true, "updates_volume": true}}, "data_types": ["trade"]}, {"id": 41, "type": "settlement_condition", "name": "Cash Only Settlement", "asset_class": "stocks", "sip_mapping": {"CTA": "A"}, "data_types": ["bbo", "nbbo"]}, {"id": 1, "type": "quote_condition", "name": "Regular Two-Sided Open", "asset_class": "stocks", "sip_mapping": {"CTA": "R", "UTP": "R"}, "data_types": ["bbo", "nbbo"]}, {"id": 2, "type": "quote_condition", "name": "Regular One-Sided Open", "asset_class": "stocks", "sip_mapping": {"UTP": "Y"}, "data_types": ["nbbo"]}], "status": "OK", "request_id": "x", "count": 6}"#;

    #[test]
    fn test_conditions_keep_the_trade_kinds_with_their_consolidated_rules() {
        let conditions = parse_trade_conditions(CONDITIONS.as_bytes()).unwrap();
        let codes: Vec<u16> = conditions
            .conditions()
            .keys()
            .map(|code| code.get())
            .collect();
        assert_eq!(codes, [6, 10, 37, 41]);
        let condition = |code: u16| conditions.conditions()[&ConditionCode::new(code)];
        let rules = |condition: Condition| {
            let rules = condition.rules();
            (rules.volume, rules.high_low, rules.open_close)
        };
        assert_eq!(rules(condition(10)), (true, true, false));
        assert_eq!(rules(condition(37)), (true, false, false));
        assert_eq!(rules(condition(41)), (true, true, true));
        assert_eq!(
            (
                condition(41).consolidated_tape().map(ConditionLetter::get),
                condition(41).unlisted_trading().map(ConditionLetter::get)
            ),
            (Some('1'), Some('X'))
        );
        assert_eq!(condition(37).status(), ConditionStatus::Current);
        assert_eq!(condition(6).status(), ConditionStatus::Retired);
    }

    #[test]
    fn test_quote_conditions_keep_every_bbo_row_and_no_trade_row() {
        let table = parse_quote_conditions(CONDITIONS.as_bytes()).unwrap();
        type Listed<'a> = (u16, ListedKind, &'a str, Option<char>, Option<char>);
        let rows: Vec<Listed> = table
            .rows()
            .iter()
            .map(|row| {
                (
                    row.code(),
                    row.kind(),
                    row.name().as_str(),
                    row.consolidated_tape_letter().map(ConditionLetter::get),
                    row.unlisted_trading_letter().map(ConditionLetter::get),
                )
            })
            .collect();
        assert_eq!(
            rows,
            [
                (
                    1,
                    ListedKind::QuoteCondition,
                    "Regular Two-Sided Open",
                    Some('R'),
                    Some('R')
                ),
                (
                    2,
                    ListedKind::QuoteCondition,
                    "Regular One-Sided Open",
                    None,
                    Some('Y')
                ),
                (
                    41,
                    ListedKind::SettlementCondition,
                    "Cash Only Settlement",
                    Some('A'),
                    None
                ),
            ]
        );
        let both = parse_conditions(CONDITIONS.as_bytes()).unwrap();
        assert_eq!(both.quotes(), &table);
        assert_eq!(both.trades().conditions().len(), 4);
    }

    /// Two current bbo rows under one code, as a retired row would be if its flag were lost, refuse the table.
    #[test]
    fn test_a_bbo_code_listed_twice_as_current_refuses_the_table() {
        let twice = CONDITIONS.replacen(
            r#"{"id": 41, "type": "settlement_condition""#,
            r#"{"id": 1, "type": "settlement_condition""#,
            1,
        );
        assert_eq!(
            parse_quote_conditions(twice.as_bytes()),
            Err(FetchError::Malformed {
                reason: "bbo condition 1 is listed twice as current".to_string()
            })
        );
    }

    #[test]
    fn test_a_condition_spelled_with_two_letters_refuses_the_table() {
        let spelled_twice = CONDITIONS.replacen(
            r#"{"CTA": "4", "UTP": "4"}"#,
            r#"{"CTA": "4", "UTP": "44"}"#,
            1,
        );
        assert_eq!(
            parse_trade_conditions(spelled_twice.as_bytes()),
            Err(FetchError::Malformed {
                reason: "condition 10 spells UTP: `44` is not one condition letter".to_string()
            })
        );
    }

    #[test]
    fn test_every_security_type_code_seen_maps_to_one_of_ours() {
        // The thirteen codes Massive's security details named, 2021-08-23 to 2026-10-01.
        let codes = [
            "CS", "ETF", "WARRANT", "ADRC", "FUND", "UNIT", "SP", "PFD", "ETS", "ETN", "ETV",
            "RIGHT", "INDEX",
        ];
        let mapped: Vec<SecurityType> = codes
            .iter()
            .map(|code| security_type(code.to_string()).unwrap())
            .collect();
        assert_eq!(
            mapped,
            [
                SecurityType::CommonStock,
                SecurityType::ExchangeTradedFund,
                SecurityType::Warrant,
                SecurityType::DepositaryReceipt,
                SecurityType::Fund,
                SecurityType::Unit,
                SecurityType::StructuredProduct,
                SecurityType::PreferredStock,
                SecurityType::ExchangeTradedSecurity,
                SecurityType::ExchangeTradedNote,
                SecurityType::ExchangeTradedVehicle,
                SecurityType::Right,
                SecurityType::Index,
            ]
        );
        assert_eq!(
            security_type("OS".to_string()),
            Err(RowRefusal::SecurityType {
                raw: "OS".to_string()
            })
        );
        let spelled: Vec<&'static str> =
            MassiveTypeCode::iter().map(<&'static str>::from).collect();
        assert_eq!(spelled, codes);
        for code in MassiveTypeCode::iter() {
            assert_eq!(code.to_string().parse::<MassiveTypeCode>(), Ok(code));
        }
    }

    #[test]
    fn test_treasury_yields_keep_the_days_with_a_three_month_yield() {
        // Shaped as the live response (probed 2026-11-07), with synthetic yields.
        let row = |date: &str, three_month: &str| {
            format!(
                r#"{{"date":"{date}","yield_1_month":4.0,"yield_3_month":{three_month},"yield_1_year":4.2,"yield_2_year":4.4,"yield_5_year":4.5,"yield_10_year":4.8,"yield_30_year":5.2}}"#
            )
        };
        let body = |rows: &[String], next: &str| {
            format!(
                r#"{{"results":[{}],"status":"OK","request_id":"r","next_url":{next}}}"#,
                rows.join(",")
            )
        };
        let read = parse_treasury_yields(
            body(
                &[
                    row("1981-08-31", "null"),
                    row("1981-09-01", "17.01"),
                    row("2026-11-05", "4.17"),
                ],
                "null",
            )
            .as_bytes(),
        )
        .unwrap();
        let days: Vec<(String, f64)> = read
            .iter()
            .map(|(date, annual)| (date.to_string(), annual.percent()))
            .collect();
        assert_eq!(
            days,
            [
                ("1981-09-01".to_string(), 17.01),
                ("2026-11-05".to_string(), 4.17)
            ]
        );
        let paged = body(
            &[row("2026-11-05", "4.17")],
            r#""https://api.massive.com/fed/v1/treasury-yields?cursor=x""#,
        );
        assert!(matches!(
            parse_treasury_yields(paged.as_bytes()),
            Err(FetchError::Malformed { .. })
        ));
        let refused = [
            body(&[row("2026-11-05", "417")], "null"),
            body(
                &[row("2026-11-04", "4.16"), row("2026-11-05", "null")],
                "null",
            ),
            body(
                &[row("2026-11-05", "4.17"), row("2026-11-05", "4.18")],
                "null",
            ),
            // A day listed twice is refused even before the series began, when neither carries a yield.
            body(
                &[row("1981-08-31", "null"), row("1981-08-31", "null")],
                "null",
            ),
            // A day missing its yield is refused even when it opens the response, once the series has begun.
            body(
                &[row("2026-11-04", "null"), row("2026-11-05", "4.17")],
                "null",
            ),
            body(
                &[row("1981-09-01", "null"), row("1981-09-02", "16.95")],
                "null",
            ),
        ];
        for response in refused {
            assert!(
                matches!(
                    parse_treasury_yields(response.as_bytes()),
                    Err(FetchError::Malformed { .. })
                ),
                "{response}"
            );
        }
    }

    /// A splits page with invented values in Massive's shape: a reverse split, a fractional ratio, a zero side and a cursor.
    const SPLITS_PAGE: &str = r#"{"results":[{"execution_date":"2026-12-17","id":"E0000000000000000000000000000000000000000000000000000000000000001","split_from":50,"split_to":1,"ticker":"ABC"},{"execution_date":"2026-10-23","id":"E0000000000000000000000000000000000000000000000000000000000000002","split_from":1,"split_to":0.625,"ticker":"ABD"},{"execution_date":"2026-11-02","id":"Eabc","split_from":1,"split_to":0,"ticker":"ZERO"}],"status":"OK","request_id":"00000000000000000000000000000002","next_url":"https://api.massive.com/v3/reference/splits?cursor=YXA9MiZhcz0mbGltaXQ9MyZvcmRlcj1kZXNjJnNvcnQ9ZXhlY3V0aW9uX2RhdGU"}"#;

    #[test]
    fn test_a_splits_page_keeps_fractional_ratios_and_answers_only_its_cursor() {
        let (splits, cursor) = parse_splits_page(SPLITS_PAGE.as_bytes()).unwrap();
        assert_eq!(
            cursor.as_deref(),
            Some("YXA9MiZhcz0mbGltaXQ9MyZvcmRlcj1kZXNjJnNvcnQ9ZXhlY3V0aW9uX2RhdGU")
        );
        let read: Vec<(String, String, u64, u64)> = splits
            .splits
            .iter()
            .map(|split| {
                (
                    split.symbol().as_str().to_string(),
                    split.executed_on().to_string(),
                    split.ratio().from().units(),
                    split.ratio().to().units(),
                )
            })
            .collect();
        assert_eq!(
            read,
            [
                (
                    "ABC".to_string(),
                    "2026-12-17".to_string(),
                    50_000_000,
                    1_000_000
                ),
                (
                    "ABD".to_string(),
                    "2026-10-23".to_string(),
                    1_000_000,
                    625_000
                ),
            ]
        );
        assert_eq!(splits.refused.len(), 1);
        assert_eq!(
            <&str>::from(splits.refused[0].cause().kind()),
            "split_ratio"
        );
        let last = SPLITS_PAGE.replace(
            r#""next_url":"https://api.massive.com/v3/reference/splits?cursor=YXA9MiZhcz0mbGltaXQ9MyZvcmRlcj1kZXNjJnNvcnQ9ZXhlY3V0aW9uX2RhdGU""#,
            r#""next_url":null"#,
        );
        assert_eq!(
            parse_splits_page(last.as_bytes()).map(|(_, cursor)| cursor),
            Ok(None)
        );
        // The same page read twice, as Massive lists CTPVF's 2024-04-29 split twice: identical copies are one action.
        let unique = splits.clone().combine(splits).unique();
        let mut kept: Vec<&str> = unique
            .splits()
            .iter()
            .map(|split| split.symbol().as_str())
            .collect();
        kept.sort_unstable();
        assert_eq!(kept, ["ABC", "ABD"]);
        assert!(
            unique
                .refused()
                .iter()
                .all(|row| row.cause() != &RowRefusal::Duplicate)
        );
        // Two copies that disagree on the ratio: nothing says which is true, so neither is kept.
        let conflicting = r#"{"results":[{"execution_date":"2026-12-17","id":"E1","split_from":50,"split_to":1,"ticker":"ABC"},{"execution_date":"2026-12-17","id":"E1","split_from":40,"split_to":1,"ticker":"ABC"}],"next_url":null}"#;
        let unique = parse_splits_page(conflicting.as_bytes())
            .unwrap()
            .0
            .unique();
        assert!(unique.splits().is_empty());
        let causes: Vec<&str> = unique
            .refused()
            .iter()
            .map(|row| row.cause().kind().into())
            .collect();
        assert_eq!(causes, ["duplicate", "duplicate"]);
    }

    /// Pages cut from one read page's rows and listings, so the law test does not lean on `combine`.
    fn any_pages() -> impl proptest::strategy::Strategy<Value = SplitPages> {
        use proptest::prelude::*;
        let (read, _) = parse_splits_page(SPLITS_PAGE.as_bytes()).unwrap();
        (
            prop::sample::subsequence(read.splits, 0..=2),
            prop::sample::subsequence(read.refused, 0..=1),
            prop::collection::vec(prop::sample::select(vec!["E1", "E2", "E3"]), 0..5),
        )
            .prop_map(|(splits, refused, ids)| {
                let mut listed = Tally::default();
                for id in ids {
                    listed.add(id.to_string());
                }
                SplitPages {
                    splits,
                    refused,
                    listed,
                }
            })
    }

    proptest::proptest! {
        #[test]
        fn property_split_pages_concatenate_as_a_monoid(
            first in any_pages(),
            second in any_pages(),
            third in any_pages(),
        ) {
            crate::common::monoid::laws::check_ordered(first, second, third)?;
        }
    }

    #[test]
    fn test_an_action_repeated_beside_a_refused_copy_is_refused_too() {
        // ABC's action filed again under a ticker no symbol holds: the valid copy cannot be trusted either.
        let page = r#"{"results":[{"execution_date":"2026-12-17","id":"E1","split_from":50,"split_to":1,"ticker":"ABC"},{"execution_date":"2026-12-17","id":"E1","split_from":50,"split_to":1,"ticker":"ABC.WARRANTS"}],"next_url":null}"#;
        let unique = parse_splits_page(page.as_bytes()).unwrap().0.unique();
        assert!(unique.splits().is_empty());
        let causes: Vec<&str> = unique
            .refused()
            .iter()
            .map(|row| row.cause().kind().into())
            .collect();
        assert_eq!(causes, ["symbol", "duplicate"]);
    }

    #[test]
    fn test_details_read_every_field_and_refuse_an_answer_about_another_ticker() {
        // Invented values in Massive's shape: a common stock whose capitalization nears the millionths width, and a
        // preferred share in Massive's `p` notation without one.
        let common = r#"{"results":{"ticker":"ABC","type":"CS","sic_code":"3571","sic_description":"ELECTRONIC COMPUTERS","share_class_shares_outstanding":15000000000,"market_cap":5100000000000.0,"primary_exchange":"XNAS","cik":"0000012345"},"status":"OK"}"#;
        let preferred = r#"{"results":{"ticker":"ABDpL","type":"PFD","sic_code":"6021","sic_description":"NATIONAL COMMERCIAL BANKS","share_class_shares_outstanding":3000000,"primary_exchange":"XNYS","cik":"0000054321"},"status":"OK"}"#;
        let abc = Symbol::new("ABC").unwrap();
        let DetailsAnswer::Details(details) =
            parse_security_details(common.as_bytes(), &abc, "ABC").unwrap()
        else {
            panic!("ABC did not read");
        };
        assert_eq!(details.security_type(), Some(SecurityType::CommonStock));
        assert_eq!(details.industry_code().map(IndustryCode::code), Some(3571));
        assert_eq!(
            details.shares_outstanding().map(Shares::units),
            Some(15_000_000_000_000_000)
        );
        assert_eq!(
            details.market_capitalization().map(Dollars::millionths),
            Some(5_100_000_000_000_000_000)
        );
        assert_eq!(
            details.central_index_key().map(CentralIndexKey::value),
            Some(12_345)
        );
        let abd = Symbol::new("ABD.PRL").unwrap();
        assert_eq!(massive_ticker(&abd), "ABDpL");
        let DetailsAnswer::Details(details) =
            parse_security_details(preferred.as_bytes(), &abd, "ABDpL").unwrap()
        else {
            panic!("ABDpL did not read");
        };
        assert_eq!(details.symbol(), &abd);
        assert_eq!(details.market_capitalization(), None);
        assert!(matches!(
            parse_security_details(common.as_bytes(), &abd, "ABDpL"),
            Ok(DetailsAnswer::Refused(row)) if row.cause() == &RowRefusal::Unrequested
        ));
        assert_eq!(
            parse_security_details(br#"{"status":"OK"}"#, &abc, "ABC"),
            Ok(DetailsAnswer::Missing)
        );
    }

    proptest::proptest! {
        /// Every Massive ticker the mapping translates comes back through `massive_ticker` as written.
        #[test]
        fn property_massive_notation_round_trips(
            root in "[A-Z]{1,4}",
            suffix in proptest::sample::select(vec!["", "pA", "pB", "w", "r", ".A", ".B", ".U"]),
        ) {
            let ticker = format!("{root}{suffix}");
            let symbol = alpaca_symbol(&ticker).unwrap();
            proptest::prop_assert_eq!(massive_ticker(&symbol), ticker);
        }
    }

    #[test]
    fn test_a_capitalization_off_the_cent_rounds_onto_it() {
        assert!(Dollars::from_float(1_234.567_891_2).is_err());
        assert_eq!(
            capitalization_to_the_cent(1_234.567_891_2).map(Dollars::millionths),
            Ok(1_234_570_000)
        );
        assert!(capitalization_to_the_cent(-1.0).is_err());
    }
}
