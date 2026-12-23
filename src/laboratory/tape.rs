//! One session's quotes and prints from the archive's ticks family read as the fold's events: the provider's spelling, condition
//! codes included, decoded here, the members' rows inside the session kept, and each instant's events in one fixed
//! order: quotes by bid, ask and sizes, and prints after a name's quotes.

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, Int64Array, ListArray, RecordBatch, StringArray, TimestampNanosecondArray,
};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

use super::depth::Refusals;
use crate::common::fold::event::{EventRefusal, HaltUpdate, PrintUpdate, PrintVenue, QuoteUpdate};
use crate::common::fold::lettered::{self, LetteredQuote, SizeColumn, TickRefusal, Unlettered};
use crate::common::fold::order::TapeKey;
use crate::common::fold::read::FeatureSet;
use crate::common::fold::{FoldEvent, Members};
use crate::common::market::Symbol;
use crate::common::market::order_book::DepthStateRefusal;
use crate::common::market::quote_conditions::{QuoteClass, QuoteCondition, QuoteLetters, classify};
use crate::common::market::trade_bars::{ConditionCode, Eligibility, TradeConditions};
use crate::common::storage::{ObjectKey, TickKind, TickProvider, TicksKey};
use crate::common::time::calendar::TradingSession;
use crate::laboratory::column::{self, ColumnRefusal};
use crate::storage::parquet::LAYOUT_VERSION_KEY;
use crate::storage::ticks::{LAYOUT_VERSION, fetch};
use crate::storage::{Bucket, BucketError};

pub mod depth;
pub mod stream;

/// Massive's code for an intermarket sweep.
const MASSIVE_SWEEP: ConditionCode = ConditionCode::new(14);

/// The exchange Massive reports an off-exchange print on (the trade reporting facilities), read as Alpaca's is.
const MASSIVE_OFF_EXCHANGE: &str = "4";

/// The quote columns every provider spells alike, in the order an instant's updates are put in.
const SIDES: [&str; 4] = ["bid_price", "ask_price", "bid_size", "ask_size"];

/// The columns a provider's cleaned ticks stamp each row in: the SIP's, and the participant's where it is kept.
fn stamps(provider: TickProvider) -> (&'static str, Option<&'static str>) {
    match provider {
        TickProvider::Massive => ("sip_timestamp", Some("participant_timestamp")),
        TickProvider::Alpaca => ("timestamp", None),
    }
}

/// Why a session's tape was not read, with the column or row at fault.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TapeRefusal {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("no cleaned ticks are stored at {path}")]
    Absent { path: String },
    #[error("the file is not readable Parquet: {reason}")]
    Parquet { reason: String },
    #[error("the column `{name}` is absent or holds {found}, not {expected}")]
    Column {
        name: String,
        expected: &'static str,
        found: String,
    },
    /// A file written under another layout than the family's, such as a scratch file in DuckDB's spelling.
    #[error("the file is written under layout {found:?}, not the family's")]
    Layout { found: Option<String> },
    /// A stamp before the one read ahead of it, which a reader that takes files as time-sorted cannot place.
    #[error("the {kind} stamp {at} follows {after}")]
    Unsorted {
        kind: TickKind,
        after: DateTime<Utc>,
        at: DateTime<Utc>,
    },
}

fn parquet(error: impl std::fmt::Display) -> TapeRefusal {
    TapeRefusal::Parquet {
        reason: error.to_string(),
    }
}

/// Why a member's row was not read as an event, with the row's values at fault.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, strum::EnumDiscriminants)]
#[strum_discriminants(
    name(RowRefusalKind),
    vis(pub),
    derive(PartialOrd, Ord, Hash, strum::Display, strum::IntoStaticStr),
    strum(serialize_all = "snake_case")
)]
pub enum RowRefusal {
    #[error("a row of {symbol} has no SIP stamp")]
    NoSipStamp { symbol: Symbol },
    #[error("a row of {symbol} known at {known_at} has no size in `{column}`")]
    NoSize {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        column: SizeColumn,
    },
    #[error("a print of {symbol} known at {known_at} has no positive price")]
    NoPrice {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    #[error("a print of {symbol} known at {known_at} is of no shares")]
    NoShares {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    /// A condition spelled as neither one code nor one letter, absent where the list holds a null.
    #[error("a print of {symbol} known at {known_at} carries the condition {spelled:?}")]
    Condition {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        spelled: Option<String>,
    },
    /// A quote with no condition at all, which neither vendor was seen to send on a regular quote.
    #[error("a quote of {symbol} known at {known_at} carries no condition")]
    NoQuoteCondition {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    /// A quote condition spelled as no code `QuoteCondition` names, or a letter the listing does not spell on its
    /// tape, the spelling kept.
    #[error("a quote of {symbol} known at {known_at} carries the condition {spelled:?}")]
    QuoteCondition {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        spelled: String,
    },
    /// A tape other than A, B or C, which decides how the letters read.
    #[error("a print of {symbol} known at {known_at} is on the tape {spelled:?}")]
    Tape {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        spelled: Option<String>,
    },
    #[error("a book of {symbol} known at {known_at} holds a level at {ticks} ticks")]
    DepthPrice {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        ticks: i64,
    },
    #[error(
        "a book of {symbol} known at {known_at} holds {prices} prices against {shares} share counts"
    )]
    DepthLevels {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        prices: usize,
        shares: usize,
    },
    #[error("a book of {symbol} known at {known_at} is not one a book reads: {refusal}")]
    DepthState {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        refusal: DepthStateRefusal,
    },
}

/// A participant stamp the tape could not take as the venue's, so the SIP's stamp stands in for it, with the stamp as
/// read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StampRepaired {
    Absent {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    Zero {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    AfterSip {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        participant: DateTime<Utc>,
    },
}

/// The repaired stamps, counted per cause with the first of each.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StampRepairs {
    absent: Refusals<StampRepaired>,
    zero: Refusals<StampRepaired>,
    after_sip: Refusals<StampRepaired>,
}

impl StampRepairs {
    fn note(&mut self, repaired: StampRepaired) {
        match repaired {
            StampRepaired::Absent { .. } => self.absent.note(repaired),
            StampRepaired::Zero { .. } => self.zero.note(repaired),
            StampRepaired::AfterSip { .. } => self.after_sip.note(repaired),
        }
    }

    /// These repairs and then `later`'s, as if each of `later`'s had been noted after these.
    fn then(self, later: Self) -> Self {
        Self {
            absent: self.absent.then(later.absent),
            zero: self.zero.then(later.zero),
            after_sip: self.after_sip.then(later.after_sip),
        }
    }

    pub fn absent(&self) -> &Refusals<StampRepaired> {
        &self.absent
    }

    pub fn zero(&self) -> &Refusals<StampRepaired> {
        &self.zero
    }

    pub fn after_sip(&self) -> &Refusals<StampRepaired> {
        &self.after_sip
    }
}

/// Why a quote read was not taken as its name's touch though its row was read: a condition withdrew it, or no
/// condition made it firm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Withdrawn {
    NotFirm(QuoteCondition),
    Unqualified,
}

impl RowRefusal {
    /// The name the refused row was of.
    pub fn symbol(&self) -> &Symbol {
        match self {
            Self::NoSipStamp { symbol }
            | Self::NoSize { symbol, .. }
            | Self::NoPrice { symbol, .. }
            | Self::NoShares { symbol, .. }
            | Self::Condition { symbol, .. }
            | Self::NoQuoteCondition { symbol, .. }
            | Self::QuoteCondition { symbol, .. }
            | Self::Tape { symbol, .. }
            | Self::DepthPrice { symbol, .. }
            | Self::DepthLevels { symbol, .. }
            | Self::DepthState { symbol, .. } => symbol,
        }
    }
}

/// What reading one kind of tick noted: rows refused for want of a SIP stamp, rows refused once stamped, and the
/// stamps repaired; a tape tallies the quotes' before the trades', each with its unstamped rows first.
#[derive(Debug, Clone, PartialEq, Default)]
struct Noted {
    unstamped: Refusals<RowRefusal>,
    refused: Refusals<RowRefusal>,
    repaired: StampRepairs,
    /// Per name and cause, the rows refused once stamped.
    refused_by: BTreeMap<(Symbol, RowRefusalKind), u64>,
    /// Per name and cause, the quotes read and not taken as its touch.
    withdrawn: BTreeMap<(Symbol, Withdrawn), u64>,
}

impl Noted {
    /// Notes a row refused once stamped, counted under its name and cause beside the first refusal kept.
    fn refuse(&mut self, refusal: RowRefusal) {
        *self
            .refused_by
            .entry((refusal.symbol().clone(), RowRefusalKind::from(&refusal)))
            .or_insert(0) += 1;
        self.refused.note(refusal);
    }
}

/// Two tallies keyed alike, summed.
fn summed<K: Ord + Clone>(left: &BTreeMap<K, u64>, right: &BTreeMap<K, u64>) -> BTreeMap<K, u64> {
    let mut sum = left.clone();
    for (key, count) in right {
        *sum.entry(key.clone()).or_insert(0) += count;
    }
    sum
}

/// The refusals and repairs of `quotes` then `trades`.
fn tallied(quotes: Noted, trades: Noted) -> (Refusals<RowRefusal>, StampRepairs) {
    let refused = quotes
        .unstamped
        .then(quotes.refused)
        .then(trades.unstamped)
        .then(trades.refused);
    (refused, quotes.repaired.then(trades.repaired))
}

/// Whether a session tape carries only quotes or prints too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TapeContents {
    QuotesOnly,
    Complete,
}

/// Why a list of events is not a tape, with the instants at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EventsRefusal {
    #[error("an event at {at} follows one at {after}")]
    OutOfOrder {
        after: DateTime<Utc>,
        at: DateTime<Utc>,
    },
    #[error("the last of {events} events is not a clock")]
    Unclosed { events: usize },
}

/// The instant an event may first be read: its SIP stamp, or a clock's own instant.
pub(crate) fn instant(event: &FoldEvent) -> DateTime<Utc> {
    match event {
        FoldEvent::Quote(update) => update.known_at(),
        FoldEvent::Print(print) => print.known_at(),
        FoldEvent::Depth(update) => update.known_at(),
        FoldEvent::Halt(update) => update.known_at(),
        FoldEvent::Clock(at) => *at,
    }
}

/// A session's events in fold order, ending with a `Clock`, and the rows refused as events.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionTape {
    events: Vec<FoldEvent>,
    refused: Refusals<RowRefusal>,
    repaired: StampRepairs,
    /// With depth once a depth stream is merged in or a book is among the events, so no tape holds a book without it.
    features: FeatureSet,
    refused_by: BTreeMap<(Symbol, RowRefusalKind), u64>,
    withdrawn: BTreeMap<(Symbol, Withdrawn), u64>,
}

impl SessionTape {
    /// A tape of `events` as given, refused unless each is at or after the one before and the last is a `Clock`.
    pub fn from_events(events: Vec<FoldEvent>) -> Result<Self, EventsRefusal> {
        if let Some((after, at)) = events
            .windows(2)
            .map(|pair| (instant(&pair[0]), instant(&pair[1])))
            .find(|(after, at)| at < after)
        {
            return Err(EventsRefusal::OutOfOrder { after, at });
        }
        let booked = events.iter().any(|event| match event {
            FoldEvent::Depth(_) => true,
            FoldEvent::Quote(_)
            | FoldEvent::Print(_)
            | FoldEvent::Halt(_)
            | FoldEvent::Clock(_) => false,
        });
        let features = match booked {
            true => FeatureSet::WithDepth,
            false => FeatureSet::WithoutDepth,
        };
        match events.last() {
            Some(FoldEvent::Clock(_)) => Ok(Self {
                events,
                refused: Refusals::default(),
                repaired: StampRepairs::default(),
                features,
                refused_by: BTreeMap::new(),
                withdrawn: BTreeMap::new(),
            }),
            Some(
                FoldEvent::Quote(_)
                | FoldEvent::Print(_)
                | FoldEvent::Depth(_)
                | FoldEvent::Halt(_),
            )
            | None => Err(EventsRefusal::Unclosed {
                events: events.len(),
            }),
        }
    }

    /// `Complete` where any print is among the events, else `QuotesOnly`.
    pub fn contents(&self) -> TapeContents {
        let printed = self.events.iter().any(|event| match event {
            FoldEvent::Print(_) => true,
            FoldEvent::Quote(_)
            | FoldEvent::Depth(_)
            | FoldEvent::Halt(_)
            | FoldEvent::Clock(_) => false,
        });
        match printed {
            true => TapeContents::Complete,
            false => TapeContents::QuotesOnly,
        }
    }

    pub fn events(&self) -> &[FoldEvent] {
        &self.events
    }

    /// The features a walk of the tape reads, with depth where a depth stream was merged in or a book is an event.
    pub fn features(&self) -> FeatureSet {
        self.features
    }

    pub fn refused(&self) -> &Refusals<RowRefusal> {
        &self.refused
    }

    pub fn repaired(&self) -> &StampRepairs {
        &self.repaired
    }

    /// Per name and cause, the rows of quotes and prints refused once stamped; depth rows are not tallied here.
    pub fn refused_by_cause(&self) -> &BTreeMap<(Symbol, RowRefusalKind), u64> {
        &self.refused_by
    }

    /// Per name and cause, the quotes whose conditions withdrew them as its touch, which updated nothing.
    pub fn withdrawn(&self) -> &BTreeMap<(Symbol, Withdrawn), u64> {
        &self.withdrawn
    }

    fn tallied(events: Vec<FoldEvent>, quotes: Noted, trades: Noted) -> Self {
        let refused_by = summed(&quotes.refused_by, &trades.refused_by);
        let withdrawn = quotes.withdrawn.clone();
        let (refused, repaired) = tallied(quotes, trades);
        Self {
            events,
            refused,
            repaired,
            features: FeatureSet::WithoutDepth,
            refused_by,
            withdrawn,
        }
    }
}

/// `provider`'s quotes and trades of `members` over `session`, read whole from the archive's ticks family, with the
/// conditions table that places each print's codes or letters and pre-open pauses kept from `pause_window_start`.
pub async fn session_tape(
    archive: &Bucket,
    provider: TickProvider,
    session: &TradingSession,
    pause_window_start: DateTime<Utc>,
    members: &Members,
    conditions: &TapeConditions,
) -> Result<SessionTape, TapeRefusal> {
    SessionFiles::fetch(archive, provider, session).await?.tape(
        members,
        conditions,
        pause_window_start,
    )
}

/// One session's quotes and trades files in a provider's spelling, read whole from the archive's ticks family once and
/// held, so each shard of members builds its tape from them without the bytes being bought again.
#[derive(Debug, Clone)]
pub struct SessionFiles {
    provider: TickProvider,
    session: TradingSession,
    quotes: Bytes,
    trades: Bytes,
}

impl SessionFiles {
    /// Reads both of `session`'s files, refusing the session when either is absent.
    pub async fn fetch(
        archive: &Bucket,
        provider: TickProvider,
        session: &TradingSession,
    ) -> Result<Self, TapeRefusal> {
        let read = async |kind| {
            let key = TicksKey::new(kind, provider, session.date());
            fetch(archive, &key)
                .await?
                .ok_or_else(|| TapeRefusal::Absent { path: key.path() })
        };
        let quotes = read(TickKind::Quotes).await?;
        let trades = read(TickKind::Trades).await?;
        Ok(Self {
            provider,
            session: *session,
            quotes,
            trades,
        })
    }

    /// The tape of `members` alone from the held files, as `merged_tape` builds it, keeping pre-open pauses from
    /// `pause_window_start`: `journal::pause_window_start` over a run the trader journaled, so the replay folds the
    /// pauses that run's live fold kept, or `TradingSession::unjournaled_pause_window_start` where no run exists.
    pub fn tape(
        &self,
        members: &Members,
        conditions: &TapeConditions,
        pause_window_start: DateTime<Utc>,
    ) -> Result<SessionTape, TapeRefusal> {
        merged_tape(
            self.quotes.clone(),
            self.trades.clone(),
            self.provider,
            &self.session,
            pause_window_start,
            members,
            conditions,
        )
    }
}

/// A column of `batch` downcast to `T`, refused by name when absent or of another type.
fn typed<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    expected: &'static str,
) -> Result<&'a T, TapeRefusal> {
    column::typed(batch, name, expected).map_err(|refusal| match refusal {
        ColumnRefusal::Missing { name } => TapeRefusal::Column {
            name,
            expected,
            found: "nothing".into(),
        },
        ColumnRefusal::Mistyped {
            name,
            expected,
            found,
        } => TapeRefusal::Column {
            name,
            expected,
            found: found.to_string(),
        },
    })
}

/// A column counted in millionths.
fn millionths<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array, TapeRefusal> {
    typed::<Int64Array>(batch, name, "integer millionths")
}

/// A count of millionths at `row`, absent where the row holds none.
fn millionths_at(array: &Int64Array, row: usize) -> Option<i128> {
    array.is_valid(row).then(|| i128::from(array.value(row)))
}

/// Refuses a file unless the family's writer wrote it under the layout this build reads.
fn layout(metadata: &ParquetMetaData) -> Result<(), TapeRefusal> {
    let found = metadata
        .file_metadata()
        .key_value_metadata()
        .and_then(|entries| entries.iter().find(|entry| entry.key == LAYOUT_VERSION_KEY))
        .and_then(|entry| entry.value.clone());
    match found.as_deref() == Some(LAYOUT_VERSION) {
        true => Ok(()),
        false => Err(TapeRefusal::Layout { found }),
    }
}

/// A session's hours, open to close.
type Hours = (DateTime<Utc>, DateTime<Utc>);

/// Whether ticker statistics may hold one of `names`: only an exact max and a min can bound a group out.
fn may_hold(statistics: Option<&Statistics>, names: &BTreeSet<Symbol>) -> bool {
    let bounds = statistics
        .filter(|each| each.max_is_exact())
        .and_then(|each| each.min_bytes_opt().zip(each.max_bytes_opt()));
    match bounds {
        Some((least, most)) => names
            .iter()
            .any(|name| (least..=most).contains(&name.as_str().as_bytes())),
        None => true,
    }
}

/// The row groups whose ticker statistics may hold a member.
fn holding(metadata: &ParquetMetaData, names: &BTreeSet<Symbol>) -> Vec<usize> {
    let ticker = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|column| column.path().string() == "ticker");
    (0..metadata.num_row_groups())
        .filter(|group| {
            let statistics =
                ticker.and_then(|column| metadata.row_group(*group).column(column).statistics());
            may_hold(statistics, names)
        })
        .collect()
}

/// `columns` of the row groups of a ticks file that may hold one of `names`, refused unless the family wrote it.
fn tick_batches<'a>(
    file: Bytes,
    names: &BTreeSet<Symbol>,
    columns: impl IntoIterator<Item = &'a str>,
) -> Result<ParquetRecordBatchReader, TapeRefusal> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(parquet)?;
    layout(builder.metadata())?;
    selected(builder, names, columns)
}

/// `columns` of the row groups of `file` that may hold one of `names`.
fn batches<'a>(
    file: Bytes,
    names: &BTreeSet<Symbol>,
    columns: impl IntoIterator<Item = &'a str>,
) -> Result<ParquetRecordBatchReader, TapeRefusal> {
    selected(
        ParquetRecordBatchReaderBuilder::try_new(file).map_err(parquet)?,
        names,
        columns,
    )
}

/// `columns` of the row groups `builder` reads that may hold one of `names`.
fn selected<'a>(
    builder: ParquetRecordBatchReaderBuilder<Bytes>,
    names: &BTreeSet<Symbol>,
    columns: impl IntoIterator<Item = &'a str>,
) -> Result<ParquetRecordBatchReader, TapeRefusal> {
    let groups = holding(builder.metadata(), names);
    let mask = ProjectionMask::columns(builder.parquet_schema(), columns);
    builder
        .with_row_groups(groups)
        .with_projection(mask)
        .build()
        .map_err(parquet)
}

/// The participant's stamp as a row holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ParticipantStamp {
    /// The provider keeps none, so the SIP's stamp is the venue's.
    NotKept,
    Read(Option<DateTime<Utc>>),
}

/// The venue's stamp: the participant's where it is usable, else the SIP's, with the repair made.
fn venue_time(
    symbol: &Symbol,
    known_at: DateTime<Utc>,
    participant: ParticipantStamp,
) -> (DateTime<Utc>, Option<StampRepaired>) {
    match participant {
        ParticipantStamp::NotKept => (known_at, None),
        ParticipantStamp::Read(None) => (
            known_at,
            Some(StampRepaired::Absent {
                symbol: symbol.clone(),
                known_at,
            }),
        ),
        ParticipantStamp::Read(Some(participant)) if participant == DateTime::UNIX_EPOCH => (
            known_at,
            Some(StampRepaired::Zero {
                symbol: symbol.clone(),
                known_at,
            }),
        ),
        ParticipantStamp::Read(Some(participant)) if participant > known_at => (
            known_at,
            Some(StampRepaired::AfterSip {
                symbol: symbol.clone(),
                known_at,
                participant,
            }),
        ),
        ParticipantStamp::Read(Some(participant)) => (participant, None),
    }
}

/// A member's row inside the session: its name, SIP stamp and participant stamp as read.
struct Stamped<'a> {
    symbol: &'a Symbol,
    known_at: DateTime<Utc>,
    participant: ParticipantStamp,
}

/// Reads each member's row of a batch stamped inside `hours`, refusing one with no SIP stamp into `unstamped`.
fn stamped_rows<'a>(
    batch: &RecordBatch,
    provider: TickProvider,
    hours: Hours,
    names: &'a BTreeSet<Symbol>,
    unstamped: &mut Refusals<RowRefusal>,
) -> Result<Vec<(usize, Stamped<'a>)>, TapeRefusal> {
    let (known_at_column, participant) = stamps(provider);
    let tickers = typed::<StringArray>(batch, "ticker", "a string")?;
    let known = typed::<TimestampNanosecondArray>(batch, known_at_column, "a timestamp")?;
    let venue = participant
        .map(|name| typed::<TimestampNanosecondArray>(batch, name, "a timestamp"))
        .transpose()?;
    let at = |array: &TimestampNanosecondArray, row: usize| {
        array
            .is_valid(row)
            .then(|| DateTime::from_timestamp_nanos(array.value(row)))
    };
    let (open, close) = hours;
    let mut rows = Vec::new();
    for row in 0..batch.num_rows() {
        let member = tickers
            .is_valid(row)
            .then(|| tickers.value(row))
            .and_then(|ticker| names.get(ticker));
        let Some(symbol) = member else {
            continue;
        };
        let Some(known_at) = at(known, row) else {
            unstamped.note(RowRefusal::NoSipStamp {
                symbol: symbol.clone(),
            });
            continue;
        };
        if known_at < open || known_at >= close {
            continue;
        }
        let participant = venue.map_or(ParticipantStamp::NotKept, |venue| {
            ParticipantStamp::Read(at(venue, row))
        });
        rows.push((
            row,
            Stamped {
                symbol,
                known_at,
                participant,
            },
        ));
    }
    Ok(rows)
}

/// A member's quote as read, each side's raw millionths kept to order an instant's updates.
#[derive(Debug, Clone, PartialEq, Eq)]
struct QuoteRow {
    known_at: DateTime<Utc>,
    symbol: Symbol,
    sides: [Option<i128>; 4],
    participant: ParticipantStamp,
    /// What the row's conditions make it; a provider whose quotes carry no codes reads every row as a touch.
    class: QuoteClass,
}

impl QuoteRow {
    /// The row's place in the tape's order, as the live stream places the same quote.
    fn key(&self) -> TapeKey {
        TapeKey::quote(self.known_at, self.symbol.clone(), self.sides, self.class)
    }

    /// The row as the fold takes it, its sides classified as live classifies them, with any repair of its venue stamp.
    fn event(self) -> Result<(LetteredQuote, Option<StampRepaired>), RowRefusal> {
        let (venue_time, repaired) = venue_time(&self.symbol, self.known_at, self.participant);
        let (symbol, known_at) = (self.symbol.clone(), self.known_at);
        let event = lettered::quote_of(self.symbol, known_at, venue_time, self.sides, self.class)
            .map_err(|refusal| match refusal {
            TickRefusal::NoSize { column } => RowRefusal::NoSize {
                symbol,
                known_at,
                column,
            },
            TickRefusal::NoSipStamp
            | TickRefusal::Letters(_)
            | TickRefusal::NoPrice
            | TickRefusal::NoShares => {
                unreachable!("a stamped, classified quote is refused only for a size")
            }
        })?;
        Ok((event, repaired))
    }
}

/// The columns a provider's cleaned quotes are read from, Massive's conditions among them.
fn quote_columns(provider: TickProvider) -> impl Iterator<Item = &'static str> {
    let (known_at_column, participant) = stamps(provider);
    let conditions: &[&'static str] = match provider {
        TickProvider::Massive => &["conditions"],
        TickProvider::Alpaca => &["conditions", "tape"],
    };
    ["ticker", known_at_column]
        .into_iter()
        .chain(participant)
        .chain(SIDES)
        .chain(conditions.iter().copied())
}

/// Why a quote's conditions were not read, the spelling at fault kept.
enum UnreadQuote {
    /// No condition at all: null, or an empty list or string, which no sampled session of either vendor carried on
    /// a regular quote, so it is refused rather than guessed a touch or not.
    Absent,
    Code(String),
    Letter(String),
    Tape(Option<String>),
}

/// The class of a quote whose conditions Massive spells as comma-separated codes; the spelling of a code no
/// `QuoteCondition` names is returned to refuse the row with.
fn quote_class(spelled: Option<&str>) -> Result<QuoteClass, UnreadQuote> {
    let Some(spelled) = spelled.filter(|spelled| !spelled.is_empty()) else {
        return Err(UnreadQuote::Absent);
    };
    let conditions = spelled
        .split(',')
        .map(|code| {
            code.trim()
                .parse::<u16>()
                .ok()
                .and_then(QuoteCondition::from_code)
                .ok_or_else(|| UnreadQuote::Code(code.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(classify(&conditions))
}

/// The class of an Alpaca quote whose conditions are letters read on its tape through the listing's `letters`.
fn lettered_class(
    letters: &ListArray,
    tapes: &StringArray,
    row: usize,
    listing: &QuoteLetters,
) -> Result<QuoteClass, UnreadQuote> {
    let tape = tapes.is_valid(row).then(|| tapes.value(row));
    let listed = letters.is_valid(row).then(|| letters.value(row));
    let listed = match &listed {
        Some(listed) => Some(
            listed
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or(UnreadQuote::Absent)?,
        ),
        None => None,
    };
    let spelled = listed.map(|listed| {
        (0..listed.len()).map(|index| listed.is_valid(index).then(|| listed.value(index)))
    });
    lettered::quote_class(tape, spelled, listing).map_err(|unread| match unread {
        Unlettered::Absent => UnreadQuote::Absent,
        Unlettered::Letter(spelled) => UnreadQuote::Letter(spelled.unwrap_or_default()),
        Unlettered::Tape(spelled) => UnreadQuote::Tape(spelled),
    })
}

/// The members' quotes of one batch stamped inside `hours`, and their pauses and resumptions stamped from
/// `pause_window_start` onward, in the batch's order.
fn quote_rows(
    batch: &RecordBatch,
    provider: TickProvider,
    hours: Hours,
    pause_window_start: DateTime<Utc>,
    names: &BTreeSet<Symbol>,
    listing: &QuoteLetters,
    noted: &mut Noted,
) -> Result<Vec<QuoteRow>, TapeRefusal> {
    let sides = [
        millionths(batch, SIDES[0])?,
        millionths(batch, SIDES[1])?,
        millionths(batch, SIDES[2])?,
        millionths(batch, SIDES[3])?,
    ];
    let (open, close) = hours;
    let stamped = stamped_rows(
        batch,
        provider,
        (pause_window_start.min(open), close),
        names,
        &mut noted.unstamped,
    )?;
    let conditions = match provider {
        TickProvider::Massive => {
            QuoteConditions::Codes(typed::<StringArray>(batch, "conditions", "a string")?)
        }
        TickProvider::Alpaca => QuoteConditions::Letters {
            letters: typed::<ListArray>(batch, "conditions", "a list of strings")?,
            tapes: typed::<StringArray>(batch, "tape", "a string")?,
        },
    };
    let mut rows = Vec::with_capacity(stamped.len());
    for (row, stamped) in stamped {
        let class = match conditions {
            QuoteConditions::Codes(codes) => {
                quote_class(codes.is_valid(row).then(|| codes.value(row)))
            }
            QuoteConditions::Letters { letters, tapes } => {
                lettered_class(letters, tapes, row, listing)
            }
        };
        // Before the open only a pause or resumption at or after `pause_window_start` is kept, the halt state a name
        // opens in, as the fold keeps it; an unread condition, which may have been one, is refused there as in session.
        let class = match (class, stamped.known_at < open) {
            (Ok(class @ QuoteClass::Halt(_)), true) if stamped.known_at >= pause_window_start => {
                class
            }
            (Ok(class), false) => class,
            (
                Ok(
                    QuoteClass::Halt(_)
                    | QuoteClass::Touch
                    | QuoteClass::NotFirm(_)
                    | QuoteClass::Unqualified,
                ),
                true,
            ) => {
                continue;
            }
            (Err(unread), true | false) => {
                let (symbol, known_at) = (stamped.symbol.clone(), stamped.known_at);
                noted.refuse(match unread {
                    UnreadQuote::Absent => RowRefusal::NoQuoteCondition { symbol, known_at },
                    UnreadQuote::Code(spelled) | UnreadQuote::Letter(spelled) => {
                        RowRefusal::QuoteCondition {
                            symbol,
                            known_at,
                            spelled,
                        }
                    }
                    UnreadQuote::Tape(spelled) => RowRefusal::Tape {
                        symbol,
                        known_at,
                        spelled,
                    },
                });
                continue;
            }
        };
        rows.push(QuoteRow {
            known_at: stamped.known_at,
            symbol: stamped.symbol.clone(),
            sides: sides.map(|array| millionths_at(array, row)),
            participant: stamped.participant,
            class,
        });
    }
    Ok(rows)
}

/// How a provider spells a quote's conditions: Massive's comma-separated codes, or Alpaca's letters read by tape.
enum QuoteConditions<'a> {
    Codes(&'a StringArray),
    Letters {
        letters: &'a ListArray,
        tapes: &'a StringArray,
    },
}

/// A quote row as the fold takes it: a touch, or a halt that carries none.
#[derive(Debug, Clone, PartialEq)]
enum QuoteEvent {
    Touch(QuoteUpdate),
    Halt(HaltUpdate),
}

impl QuoteEvent {
    fn key(&self) -> (DateTime<Utc>, &Symbol) {
        match self {
            Self::Touch(update) => (update.known_at(), update.symbol()),
            Self::Halt(update) => (update.known_at(), update.symbol()),
        }
    }

    fn event(self) -> FoldEvent {
        match self {
            Self::Touch(update) => FoldEvent::Quote(update),
            Self::Halt(update) => FoldEvent::Halt(update),
        }
    }
}

/// `rows` as events in the tape's order (bid, ask, bid size, ask size at an instant): a touch as an update,
/// the unreadable refused, a pause or resumption as a halt, and a withdrawn quote counted against its name.
fn quote_events(mut rows: Vec<QuoteRow>, noted: &mut Noted) -> Vec<QuoteEvent> {
    // Stable, so rows of one place keep the file's order as the stream's keep their arrival's.
    rows.sort_by_cached_key(QuoteRow::key);
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let symbol = row.symbol.clone();
        let withdrawn = match row.event() {
            Ok((LetteredQuote::Event(FoldEvent::Quote(update)), repaired)) => {
                events.push(QuoteEvent::Touch(update));
                if let Some(repaired) = repaired {
                    noted.repaired.note(repaired);
                }
                continue;
            }
            Ok((LetteredQuote::Event(FoldEvent::Halt(update)), _)) => {
                events.push(QuoteEvent::Halt(update));
                continue;
            }
            Ok((
                LetteredQuote::Event(
                    FoldEvent::Print(_) | FoldEvent::Depth(_) | FoldEvent::Clock(_),
                ),
                _,
            )) => unreachable!("a quote is read only into a quote or a halt"),
            Ok((LetteredQuote::Withdrawn(QuoteClass::NotFirm(condition)), _)) => {
                Withdrawn::NotFirm(condition)
            }
            Ok((LetteredQuote::Withdrawn(QuoteClass::Unqualified), _)) => Withdrawn::Unqualified,
            Ok((LetteredQuote::Withdrawn(QuoteClass::Touch | QuoteClass::Halt(_)), _)) => {
                unreachable!("a touch or halt is never withdrawn")
            }
            Err(refusal) => {
                noted.refuse(refusal);
                continue;
            }
        };
        *noted.withdrawn.entry((symbol, withdrawn)).or_insert(0) += 1;
    }
    events
}

/// How a provider spells a print's conditions: Massive's comma-separated codes, or Alpaca's letters read by tape.
enum Conditions<'a> {
    Codes(&'a StringArray),
    Letters {
        letters: &'a ListArray,
        tapes: &'a StringArray,
    },
}

/// Why a print's conditions were not read, before the row's values are attached.
enum Unreadable {
    Condition(Option<String>),
    Tape(Option<String>),
}

impl Conditions<'_> {
    /// Whether the print at `row` was a sweep, and what its conditions let it update under `table`.
    fn read(&self, row: usize, table: &TradeConditions) -> Result<(bool, Eligibility), Unreadable> {
        match self {
            Self::Codes(codes) => {
                let spelled = match codes.is_valid(row) {
                    true => codes.value(row),
                    false => "",
                };
                let codes = spelled
                    .split(',')
                    .filter(|code| !code.is_empty())
                    .map(|code| {
                        code.parse()
                            .map(ConditionCode::new)
                            .map_err(|_| Unreadable::Condition(Some(code.into())))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((codes.contains(&MASSIVE_SWEEP), table.eligibility(&codes)))
            }
            Self::Letters { letters, tapes } => {
                let tape = tapes.is_valid(row).then(|| tapes.value(row));
                let listed = letters.is_valid(row).then(|| letters.value(row));
                let listed = match &listed {
                    Some(listed) => Some(
                        listed
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or(Unreadable::Condition(None))?,
                    ),
                    None => None,
                };
                let spelled = listed.map(|listed| {
                    (0..listed.len())
                        .map(|index| listed.is_valid(index).then(|| listed.value(index)))
                });
                lettered::print_conditions(tape, spelled, table).map_err(|unread| match unread {
                    Unlettered::Letter(spelled) => Unreadable::Condition(spelled),
                    Unlettered::Tape(spelled) => Unreadable::Tape(spelled),
                    Unlettered::Absent => unreachable!("a print with no letters is a regular sale"),
                })
            }
        }
    }
}

/// The columns a provider's cleaned trades are read from.
fn print_columns(provider: TickProvider) -> impl Iterator<Item = &'static str> {
    let (known_at_column, participant) = stamps(provider);
    let condition_columns: &[&str] = match provider {
        TickProvider::Massive => &["conditions"],
        TickProvider::Alpaca => &["conditions", "tape"],
    };
    ["ticker", known_at_column, "price", "size", "exchange"]
        .into_iter()
        .chain(participant)
        .chain(condition_columns.iter().copied())
}

/// The members' prints of one batch stamped inside `hours`, each classified by `table`, in the batch's order; no
/// correction or update label is read, so a print later withdrawn (or labelled `incorrect`) is kept as live sees it.
fn print_rows(
    batch: &RecordBatch,
    provider: TickProvider,
    hours: Hours,
    names: &BTreeSet<Symbol>,
    table: &TradeConditions,
    noted: &mut Noted,
) -> Result<Vec<PrintUpdate>, TapeRefusal> {
    let off_exchange = match provider {
        TickProvider::Massive => MASSIVE_OFF_EXCHANGE,
        TickProvider::Alpaca => lettered::ALPACA_OFF_EXCHANGE,
    };
    let mut prints = Vec::new();
    let (prices, sizes) = (millionths(batch, "price")?, millionths(batch, "size")?);
    let exchanges = typed::<StringArray>(batch, "exchange", "a string")?;
    let conditions = match provider {
        TickProvider::Massive => {
            Conditions::Codes(typed::<StringArray>(batch, "conditions", "a string")?)
        }
        TickProvider::Alpaca => Conditions::Letters {
            letters: typed::<ListArray>(batch, "conditions", "a list of strings")?,
            tapes: typed::<StringArray>(batch, "tape", "a string")?,
        },
    };
    for (row, stamped) in stamped_rows(batch, provider, hours, names, &mut noted.unstamped)? {
        let Stamped {
            symbol,
            known_at,
            participant,
        } = stamped;
        let refused = match (
            lettered::price(millionths_at(prices, row)),
            lettered::size(millionths_at(sizes, row)),
        ) {
            (None, _) => Err(RowRefusal::NoPrice {
                symbol: symbol.clone(),
                known_at,
            }),
            (Some(_), None) => Err(RowRefusal::NoSize {
                symbol: symbol.clone(),
                known_at,
                column: SizeColumn::Size,
            }),
            (Some(price), Some(shares)) => Ok((price, shares)),
        };
        let read = refused.and_then(|(price, shares)| {
            let (sweep, eligibility) =
                conditions.read(row, table).map_err(|cause| match cause {
                    Unreadable::Condition(spelled) => RowRefusal::Condition {
                        symbol: symbol.clone(),
                        known_at,
                        spelled,
                    },
                    Unreadable::Tape(spelled) => RowRefusal::Tape {
                        symbol: symbol.clone(),
                        known_at,
                        spelled,
                    },
                })?;
            let venue = match exchanges.is_valid(row) && exchanges.value(row) == off_exchange {
                true => PrintVenue::OffExchange,
                false => PrintVenue::Exchange,
            };
            let (venue_time, repaired) = venue_time(symbol, known_at, participant);
            let print = PrintUpdate::new(
                symbol.clone(),
                known_at,
                venue_time,
                price,
                shares,
                sweep,
                venue,
                eligibility,
            )
            .map_err(|refusal| match refusal {
                EventRefusal::NoShares { .. } => RowRefusal::NoShares {
                    symbol: symbol.clone(),
                    known_at,
                },
                EventRefusal::ReceivedBeforeVenue { .. } => {
                    unreachable!("a venue stamp after the SIP's is repaired to it")
                }
            })?;
            Ok((print, repaired))
        });
        match read {
            Ok((print, repaired)) => {
                prints.push(print);
                if let Some(repaired) = repaired {
                    noted.repaired.note(repaired);
                }
            }
            Err(refusal) => noted.refuse(refusal),
        }
    }
    Ok(prints)
}

/// The members' names, looked up by a file's spelling.
fn spelled(members: &Members) -> BTreeSet<Symbol> {
    members.names().cloned().collect()
}

/// `updates` in the tape's order with `prints` merged in by their `TapeKey`: at one instant names in symbol order,
/// and a name's quotes before its prints, which the fold signs alike in either order.
fn merged(updates: Vec<QuoteEvent>, mut prints: Vec<PrintUpdate>) -> Vec<FoldEvent> {
    prints.sort_by_cached_key(TapeKey::print);
    let mut events = Vec::with_capacity(updates.len() + prints.len() + 1);
    let mut prints = prints.into_iter().peekable();
    for update in updates {
        let key = update.key();
        while let Some(print) = prints.next_if(|print| (print.known_at(), print.symbol()) < key) {
            events.push(FoldEvent::Print(print));
        }
        events.push(update.event());
    }
    events.extend(prints.map(FoldEvent::Print));
    events
}

/// The conditions a tape reads its rows by: the sale conditions that place a print, and the quote conditions an
/// Alpaca quote's letters spell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TapeConditions {
    trades: TradeConditions,
    quotes: QuoteLetters,
}

impl TapeConditions {
    pub fn new(trades: TradeConditions, quotes: QuoteLetters) -> Self {
        Self { trades, quotes }
    }

    pub fn trades(&self) -> &TradeConditions {
        &self.trades
    }

    pub fn quotes(&self) -> &QuoteLetters {
        &self.quotes
    }
}

/// The quotes of `file`, as `quote_rows` reads them, in the tape's order.
fn whole_quotes(
    file: Bytes,
    provider: TickProvider,
    session: &TradingSession,
    pause_window_start: DateTime<Utc>,
    names: &BTreeSet<Symbol>,
    listing: &QuoteLetters,
    noted: &mut Noted,
) -> Result<Vec<QuoteEvent>, TapeRefusal> {
    let mut rows = Vec::new();
    for batch in tick_batches(file, names, quote_columns(provider))? {
        let batch = batch.map_err(parquet)?;
        rows.extend(quote_rows(
            &batch,
            provider,
            session.hours(),
            pause_window_start,
            names,
            listing,
            noted,
        )?);
    }
    Ok(quote_events(rows, noted))
}

/// The quotes of `members` stamped inside `session`'s hours, and their pauses and resumptions from
/// `pause_window_start` onward (as `SessionFiles::tape` chooses it), from a cleaned quotes file in `provider`'s
/// spelling, each known at the SIP's stamp and stamped by the venue at the participant's where one is kept and usable
/// (else the SIP's), an instant's updates in the tape's order (bid, ask, bid size, ask size), closed by a `Clock` at
/// the close.
pub fn quote_tape(
    file: Bytes,
    provider: TickProvider,
    session: &TradingSession,
    pause_window_start: DateTime<Utc>,
    members: &Members,
    listing: &QuoteLetters,
) -> Result<SessionTape, TapeRefusal> {
    let mut quoted = Noted::default();
    let mut events: Vec<FoldEvent> = whole_quotes(
        file,
        provider,
        session,
        pause_window_start,
        &spelled(members),
        listing,
        &mut quoted,
    )?
    .into_iter()
    .map(QuoteEvent::event)
    .collect();
    events.push(FoldEvent::Clock(session.hours().1));
    Ok(SessionTape::tallied(events, quoted, Noted::default()))
}

/// `quote_tape` with the members' prints from a cleaned trades file merged in, stamped as quotes are and classified by
/// `conditions`, in `merged`'s order.
pub fn merged_tape(
    quotes: Bytes,
    trades: Bytes,
    provider: TickProvider,
    session: &TradingSession,
    pause_window_start: DateTime<Utc>,
    members: &Members,
    conditions: &TapeConditions,
) -> Result<SessionTape, TapeRefusal> {
    let names = spelled(members);
    let (mut quoted, mut printed) = (Noted::default(), Noted::default());
    let updates = whole_quotes(
        quotes,
        provider,
        session,
        pause_window_start,
        &names,
        conditions.quotes(),
        &mut quoted,
    )?;
    let mut prints = Vec::new();
    for batch in tick_batches(trades, &names, print_columns(provider))? {
        let batch = batch.map_err(parquet)?;
        let hours = session.hours();
        prints.extend(print_rows(
            &batch,
            provider,
            hours,
            &names,
            conditions.trades(),
            &mut printed,
        )?);
    }
    let mut events = merged(updates, prints);
    events.push(FoldEvent::Clock(session.hours().1));
    Ok(SessionTape::tallied(events, quoted, printed))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroU16;
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use chrono::{NaiveDate, NaiveTime, TimeDelta, TimeZone};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;

    use super::*;
    use crate::common::fold::event::QuoteSides;
    use crate::common::market::trade_bars::{ConditionLetter, Tape};
    use crate::common::market::{Price, Shares};

    use parquet::data_type::ByteArray;
    use parquet::file::statistics::ValueStatistics;

    use crate::common::fold::EventFold;
    use crate::common::fold::context::{SessionContext, weekdays_before};
    use crate::common::fold::market::market_set;
    use crate::common::fold::timing::{EntryWindow, KnownAtSource, PointInTime, ReadDelay};
    use crate::common::laboratory::forward::Horizon;
    use crate::common::market::industry::Industry;
    use crate::common::market::trade_bars::{Condition, ConditionStatus, Unplaced, UpdateRules};
    use crate::common::order::DecisionQuote;
    use crate::common::time::SessionDate;
    use arrow_array::builder::{ListBuilder, StringBuilder};

    /// Halts read by quote conditions alone, a pause no resumption code closes ending a minute in.
    fn halts() -> crate::common::fold::halt::HaltRule {
        crate::common::fold::halt::HaltRule::Conditions {
            unresumed_pause: crate::common::fold::halt::HaltSpan::new(TimeDelta::seconds(60))
                .unwrap(),
        }
    }

    /// 2026-03-02, 09:30 to 16:00 Eastern, which is 14:30 to 21:00 UTC.
    pub(super) fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(16, 0)).unwrap()
    }

    pub(super) fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// AAA and BBB traded, ranked in order with no daily closes, and the market set.
    pub(super) fn members() -> Members {
        let contexts = (1..).zip(["AAA", "BBB"]).map(|(rank, raw)| {
            SessionContext::new(
                &weekdays_before(session().date()),
                &symbol(raw),
                NonZeroU16::new(rank).unwrap(),
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap()
        });
        Members::new(contexts, market_set(&["AAA", "BBB"]))
    }

    /// A cleaned quote row: ticker, SIP and participant milliseconds after the open, and bid, ask and sizes in cents
    /// and whole shares, scaled to millionths as the file stores them.
    pub(crate) type Row = (&'static str, Option<i64>, Option<i64>, [Option<i64>; 4]);

    /// The milliseconds after the open a stored stamp of zero nanoseconds lies at, 2026-03-02 14:30 UTC before 1970.
    pub(super) const ZERO_STAMP: i64 = -1_772_461_800_000;

    /// `rows` in `provider`'s spelling as the family stores them, zstd-compressed in row groups of two.
    pub(crate) fn file(provider: TickProvider, rows: &[Row]) -> Bytes {
        grouped_file(provider, rows, 2)
    }

    /// `file` in row groups of `group_rows`, each Massive quote spelled firm as most live quotes are (`1,81`).
    pub(super) fn grouped_file(provider: TickProvider, rows: &[Row], group_rows: usize) -> Bytes {
        let spelled = match provider {
            TickProvider::Massive => "1,81",
            TickProvider::Alpaca => "A:R",
        };
        conditioned_file(provider, rows, group_rows, &vec![Some(spelled); rows.len()])
    }

    /// `grouped_file` with each row's conditions spelled as `conditions` gives, a null where it gives none.
    pub(super) fn conditioned_file(
        provider: TickProvider,
        rows: &[Row],
        group_rows: usize,
        conditions: &[Option<&str>],
    ) -> Bytes {
        spelled_file(provider, rows, group_rows, conditions, Spelling::Family)
    }

    /// Who wrote a fixture: the family's writer, or the DuckDB clean that wrote scratch.
    #[derive(Clone, Copy)]
    pub(super) enum Spelling {
        Family,
        Scratch,
    }

    /// `conditioned_file` as `spelling` stores it: the family's millionths, UTC stamps and layout, or scratch's
    /// decimals and zone-less stamps with no layout.
    pub(super) fn spelled_file(
        provider: TickProvider,
        rows: &[Row],
        group_rows: usize,
        conditions: &[Option<&str>],
        spelling: Spelling,
    ) -> Bytes {
        let (known_at_column, participant) = match provider {
            TickProvider::Massive => ("sip_timestamp", Some("participant_timestamp")),
            TickProvider::Alpaca => ("timestamp", None),
        };
        let zone = match spelling {
            Spelling::Family => Some("UTC".into()),
            Spelling::Scratch => None,
        };
        let stamp_type = DataType::Timestamp(TimeUnit::Nanosecond, zone.clone());
        let nanoseconds = |milliseconds: i64| instant(milliseconds).timestamp_nanos_opt().unwrap();
        let timestamps = |values: Vec<Option<i64>>| -> ArrayRef {
            Arc::new(TimestampNanosecondArray::from(values).with_timezone_opt(zone.clone()))
        };
        let mut fields = vec![
            Field::new("ticker", DataType::Utf8, true),
            Field::new(known_at_column, stamp_type.clone(), true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            timestamps(rows.iter().map(|row| row.1.map(nanoseconds)).collect()),
        ];
        // Massive spells codes in one string; Alpaca spells `tape:letters`, written as its tape and letter list.
        match provider {
            TickProvider::Massive => {
                fields.push(Field::new("conditions", DataType::Utf8, true));
                columns.push(Arc::new(StringArray::from(conditions.to_vec())));
            }
            TickProvider::Alpaca => {
                let mut letters = ListBuilder::new(StringBuilder::new());
                let mut tapes = Vec::new();
                for spelled in conditions {
                    match spelled.map(|spelled| spelled.split_once(':').unwrap()) {
                        Some((tape, listed)) => {
                            for letter in listed.split(',').filter(|letter| !letter.is_empty()) {
                                letters.values().append_value(letter);
                            }
                            letters.append(true);
                            tapes.push(Some(tape));
                        }
                        None => {
                            letters.append(false);
                            tapes.push(Some("A"));
                        }
                    }
                }
                let letters = letters.finish();
                fields.push(Field::new("conditions", letters.data_type().clone(), true));
                columns.push(Arc::new(letters));
                fields.push(Field::new("tape", DataType::Utf8, true));
                columns.push(Arc::new(StringArray::from(tapes)));
            }
        }
        if let Some(participant) = participant {
            fields.push(Field::new(participant, stamp_type, true));
            columns.push(timestamps(
                rows.iter().map(|row| row.2.map(nanoseconds)).collect(),
            ));
        }
        for (index, (name, precision, per_unit)) in [
            ("bid_price", 18, 10_000),
            ("ask_price", 18, 10_000),
            ("bid_size", 20, 1_000_000),
            ("ask_size", 20, 1_000_000),
        ]
        .into_iter()
        .enumerate()
        {
            let scaled: Vec<Option<i64>> = rows
                .iter()
                .map(|row| row.3[index].map(|value| value * per_unit))
                .collect();
            let (data_type, column): (DataType, ArrayRef) = match spelling {
                Spelling::Family => (DataType::Int64, Arc::new(Int64Array::from(scaled))),
                Spelling::Scratch => (
                    DataType::Decimal128(precision, 6),
                    Arc::new(
                        arrow_array::Decimal128Array::from(
                            scaled
                                .into_iter()
                                .map(|value| value.map(i128::from))
                                .collect::<Vec<_>>(),
                        )
                        .with_precision_and_scale(precision, 6)
                        .unwrap(),
                    ),
                ),
            };
            fields.push(Field::new(name, data_type, true));
            columns.push(column);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        written(&batch, group_rows, spelling)
    }

    /// `batch` zstd-compressed in row groups of `group_rows`, stamped with the family's layout when it wrote it.
    pub(super) fn written(batch: &RecordBatch, group_rows: usize, spelling: Spelling) -> Bytes {
        let layout = match spelling {
            Spelling::Family => Some(vec![parquet::file::metadata::KeyValue::new(
                LAYOUT_VERSION_KEY.to_string(),
                LAYOUT_VERSION.to_string(),
            )]),
            Spelling::Scratch => None,
        };
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_max_row_group_row_count(Some(group_rows))
            .set_key_value_metadata(layout)
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(batch).unwrap();
        Bytes::from(writer.into_inner().unwrap())
    }

    /// Tape C's Y is a firm one-sided open: the tape takes it as an update, and with one side empty the fold reads it
    /// as one-sided rather than as a touch.
    #[test]
    fn test_a_one_sided_open_on_tape_c_is_firm_and_reads_one_sided() {
        let rows: [Row; 2] = [
            ("AAA", Some(0), None, [None, Some(1001), Some(0), Some(100)]),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
        ];
        let tape = quote_tape(
            conditioned_file(TickProvider::Alpaca, &rows, 2, &[Some("C:Y"), Some("C:R")]),
            TickProvider::Alpaca,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        assert_eq!(tape.refused().count(), 0);
        let sides: Vec<&str> = tape
            .events()
            .iter()
            .filter_map(|event| match event {
                FoldEvent::Quote(update) => Some(match update.sides() {
                    QuoteSides::OneSided => "one_sided",
                    QuoteSides::TwoSided(_) => "two_sided",
                    QuoteSides::Crossed(_) => "crossed",
                }),
                FoldEvent::Halt(_)
                | FoldEvent::Print(_)
                | FoldEvent::Depth(_)
                | FoldEvent::Clock(_) => None,
            })
            .collect();
        assert_eq!(sides, ["one_sided", "two_sided"]);
        assert_eq!(
            quote_letters().condition(Tape::UnlistedTrading, ConditionLetter::of('Y')),
            Some(QuoteCondition::RegularOneSidedOpen)
        );
    }

    /// An Alpaca quote's letters are read on its tape through the listing: a regular letter is a touch, a pause letter
    /// a halt, a letter the listing does not spell on the tape refuses the row with it, and so do an unknown tape and
    /// an empty list.
    #[test]
    fn test_alpaca_quote_letters_are_classified_through_the_listing() {
        let row = |raw: &'static str, milliseconds: i64| -> Row {
            (
                raw,
                Some(milliseconds),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows = [
            row("AAA", 0),
            row("AAA", 1_000),
            row("AAA", 2_000),
            row("BBB", 3_000),
            row("BBB", 4_000),
            row("BBB", 5_000),
            row("BBB", 6_000),
        ];
        let conditions = [
            Some("A:R"),
            Some("B:M"),
            Some("C:R,C"),
            Some("C:Z"),
            Some("A:C"),
            Some("D:R"),
            Some("A:"),
        ];
        let tape = quote_tape(
            conditioned_file(TickProvider::Alpaca, &rows, 2, &conditions),
            TickProvider::Alpaca,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        let shape: Vec<(&str, i64)> = tape
            .events()
            .iter()
            .map(|event| match event {
                FoldEvent::Quote(update) => {
                    ("quote", (update.known_at() - instant(0)).num_milliseconds())
                }
                FoldEvent::Halt(update) => (
                    <&str>::from(update.halt()),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Print(_) | FoldEvent::Depth(_) => ("other", 0),
                FoldEvent::Clock(_) => ("clock", 0),
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("quote", 0),
                ("paused", 1_000),
                ("quote", 2_000),
                ("clock", 0)
            ]
        );
        // Z spells nothing on tape C, C nothing on tape A, D is no tape, and an empty list is no condition.
        assert_eq!(tape.refused().count(), 4);
        assert_eq!(
            tape.refused_by_cause(),
            &BTreeMap::from([
                ((symbol("BBB"), RowRefusalKind::NoQuoteCondition), 1),
                ((symbol("BBB"), RowRefusalKind::QuoteCondition), 2),
                ((symbol("BBB"), RowRefusalKind::Tape), 1),
            ])
        );
        assert_eq!(
            tape.refused().first(),
            Some(&RowRefusal::QuoteCondition {
                symbol: symbol("BBB"),
                known_at: instant(3_000),
                spelled: "Z".to_string(),
            })
        );
    }

    /// Before the open only a pause or resumption from session midnight onward is read, the halt state a name opens
    /// in: one before midnight and a firm quote before the open are left out, and an unreadable one, which may have
    /// been a pause, is refused and counted as it is in session.
    #[test]
    fn test_only_halts_are_read_before_the_open() {
        let row = |raw: &'static str, milliseconds: i64| -> Row {
            (
                raw,
                Some(milliseconds),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows = [
            row("BBB", -34_200_001),
            row("BBB", -34_200_000),
            row("BBB", -3_600_001),
            row("AAA", -60_000),
            row("AAA", -30_000),
            row("BBB", -20_000),
            row("BBB", -10_000),
            row("AAA", 1_000),
        ];
        let conditions = [
            Some("43"),
            Some("16"),
            Some("43"),
            Some("43"),
            Some("1"),
            Some("999"),
            Some("16"),
            Some("1"),
        ];
        let tape = quote_tape(
            conditioned_file(TickProvider::Massive, &rows, 2, &conditions),
            TickProvider::Massive,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        let shape: Vec<(&str, &str, i64)> = tape
            .events()
            .iter()
            .map(|event| match event {
                FoldEvent::Quote(update) => (
                    "quote",
                    update.symbol().as_str(),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Halt(update) => (
                    <&str>::from(update.halt()),
                    update.symbol().as_str(),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Print(_) | FoldEvent::Depth(_) => ("other", "", 0),
                FoldEvent::Clock(_) => ("clock", "", 0),
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("resumed", "BBB", -34_200_000),
                ("paused", "BBB", -3_600_001),
                ("paused", "AAA", -60_000),
                ("resumed", "BBB", -10_000),
                ("quote", "AAA", 1_000),
                ("clock", "", 0),
            ]
        );
        assert_eq!(
            tape.refused().first(),
            Some(&RowRefusal::QuoteCondition {
                symbol: symbol("BBB"),
                known_at: instant(-20_000),
                spelled: "999".to_string(),
            })
        );
        assert_eq!(tape.refused().count(), 1);
    }

    /// Replay starting from a live subscription instant excludes pre-open pauses before that instant and keeps those
    /// at or after it.
    #[test]
    fn test_merged_tape_respects_pause_window_start() {
        let row = |raw: &'static str, milliseconds: i64| -> Row {
            (
                raw,
                Some(milliseconds),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows = [
            row("BBB", -120_000),
            row("AAA", -60_000),
            row("BBB", -10_000),
            row("AAA", 1_000),
        ];
        let quote_conditions = [Some("43"), Some("43"), Some("16"), Some("1")];
        let quotes = conditioned_file(TickProvider::Massive, &rows, 2, &quote_conditions);
        let tape = merged_tape(
            quotes,
            trades_file(TickProvider::Massive, &[]),
            TickProvider::Massive,
            &session(),
            instant(-60_000),
            &members(),
            &conditions(),
        )
        .unwrap();
        let shape: Vec<(&str, &str, i64)> = tape
            .events()
            .iter()
            .map(|event| match event {
                FoldEvent::Quote(update) => (
                    "quote",
                    update.symbol().as_str(),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Halt(update) => (
                    <&str>::from(update.halt()),
                    update.symbol().as_str(),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Print(_) | FoldEvent::Depth(_) => ("other", "", 0),
                FoldEvent::Clock(_) => ("clock", "", 0),
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("paused", "AAA", -60_000),
                ("resumed", "BBB", -10_000),
                ("quote", "AAA", 1_000),
                ("clock", "", 0),
            ]
        );
    }

    /// A replay of a run reads the pause window that run journaled: a pause before its `stream_subscribed` is not
    /// folded, so the name opens unhalted as it did live, while the same tape with no record keeps the predated hour
    /// before the open and opens the name halted.
    #[test]
    fn test_a_replay_opens_a_name_as_the_runs_subscription_left_it() {
        use crate::common::fold::halt::{HaltSignal, HaltState};
        use crate::common::journal::{Observation, Subscription, pause_window_start};
        let row = |milliseconds: i64| -> Row {
            (
                "AAA",
                Some(milliseconds),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows = [row(-30_000), row(0)];
        let files = SessionFiles {
            provider: TickProvider::Massive,
            session: session(),
            quotes: conditioned_file(TickProvider::Massive, &rows, 2, &[Some("43"), Some("1")]),
            trades: trades_file(TickProvider::Massive, &[]),
        };
        let first_read = |run: &[Observation]| {
            let opens = pause_window_start(run, instant(0));
            let tape = files.tape(&members(), &conditions(), opens).unwrap();
            let point_in_time = PointInTime::new(
                ReadDelay::from_milliseconds(500),
                EntryWindow::new(0, 389),
                Horizon::Close,
                KnownAtSource::SipStamp,
            );
            let mut fold =
                EventFold::open_from(&session(), point_in_time, members(), halts(), opens).unwrap();
            let mut reads = Vec::new();
            for event in tape.events() {
                fold.apply(event, |read| reads.push(read)).unwrap();
            }
            reads
                .first()
                .map(|read| (read.at(), read.halted()))
                .unwrap()
        };
        let run = [Observation::StreamSubscribed(Subscription::new(instant(
            -20_000,
        )))];
        assert_eq!(first_read(&run), (instant(500), HaltState::Trading));
        assert_eq!(
            first_read(&[]),
            (instant(500), HaltState::Halted(HaltSignal::Condition))
        );
    }

    /// A subscription after the open keeps every quote from the open on, refusing only the pause before it.
    #[test]
    fn test_a_subscription_after_the_open_keeps_the_sessions_quotes() {
        let row = |milliseconds: i64| -> Row {
            (
                "AAA",
                Some(milliseconds),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows = [row(-60_000), row(1_000), row(130_000)];
        let quote_conditions = [Some("43"), Some("1"), Some("1")];
        let tape = merged_tape(
            conditioned_file(TickProvider::Massive, &rows, 2, &quote_conditions),
            trades_file(TickProvider::Massive, &[]),
            TickProvider::Massive,
            &session(),
            instant(120_000),
            &members(),
            &conditions(),
        )
        .unwrap();
        let shape: Vec<(&str, i64)> = tape
            .events()
            .iter()
            .map(|event| match event {
                FoldEvent::Quote(update) => {
                    ("quote", (update.known_at() - instant(0)).num_milliseconds())
                }
                FoldEvent::Halt(update) => (
                    <&str>::from(update.halt()),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Print(_) | FoldEvent::Depth(_) => ("other", 0),
                FoldEvent::Clock(_) => ("clock", 0),
            })
            .collect();
        assert_eq!(shape, [("quote", 1_000), ("quote", 130_000), ("clock", 0)]);
    }

    /// Rows of one instant and name with equal sides order by class, as the stream's events do, never by the
    /// participant's stamp, which the stream does not key on: a touch before a pause whatever their venue stamps.
    #[test]
    fn test_an_instants_quotes_order_by_class_not_participant() {
        let row = |participant: i64, class: QuoteClass| QuoteRow {
            known_at: instant(0),
            symbol: symbol("AAA"),
            sides: [
                Some(10_000_000),
                Some(10_010_000),
                Some(100_000_000),
                Some(100_000_000),
            ],
            participant: ParticipantStamp::Read(Some(instant(participant))),
            class,
        };
        let events = quote_events(
            vec![
                row(-1, QuoteClass::Touch),
                row(
                    -2,
                    QuoteClass::Halt(crate::common::market::quote_conditions::Halt::Paused),
                ),
            ],
            &mut Noted::default(),
        );
        let kinds: Vec<&str> = events
            .iter()
            .map(|event| match event {
                QuoteEvent::Touch(_) => "touch",
                QuoteEvent::Halt(_) => "halt",
            })
            .collect();
        assert_eq!(kinds, ["touch", "halt"]);
    }

    /// A Massive quote is a touch only when firm: a withdrawn or unqualified one updates nothing and is counted
    /// against its name, a pause and a resumption become halts, and a code no condition names refuses the row.
    #[test]
    fn test_massive_quotes_are_touches_only_when_firm_and_halts_carry_none() {
        let row = |raw: &'static str, milliseconds: i64| -> Row {
            (
                raw,
                Some(milliseconds),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows = [
            row("AAA", 0),
            row("AAA", 1_000),
            row("AAA", 2_000),
            row("AAA", 3_000),
            row("BBB", 3_000),
            row("AAA", 4_000),
            row("AAA", 5_000),
            row("BBB", 6_000),
            row("AAA", 7_000),
        ];
        let conditions = [
            Some("1,81"),
            Some("20"),
            Some("43"),
            Some("16"),
            Some("81"),
            Some("1"),
            Some("1,999"),
            None,
            Some("18,1"),
        ];
        let tape = quote_tape(
            conditioned_file(TickProvider::Massive, &rows, 2, &conditions),
            TickProvider::Massive,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        let shape: Vec<(&str, &str, i64)> = tape
            .events()
            .iter()
            .map(|event| match event {
                FoldEvent::Quote(update) => (
                    "quote",
                    update.symbol().as_str(),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Halt(update) => (
                    <&str>::from(update.halt()),
                    update.symbol().as_str(),
                    (update.known_at() - instant(0)).num_milliseconds(),
                ),
                FoldEvent::Print(_) | FoldEvent::Depth(_) => ("other", "", 0),
                FoldEvent::Clock(_) => ("clock", "", 0),
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("quote", "AAA", 0),
                ("paused", "AAA", 2_000),
                ("resumed", "AAA", 3_000),
                ("quote", "AAA", 4_000),
                ("clock", "", 0),
            ]
        );
        assert_eq!(
            tape.withdrawn(),
            &BTreeMap::from([
                (
                    (
                        symbol("AAA"),
                        Withdrawn::NotFirm(QuoteCondition::TradingRangeIndication)
                    ),
                    1
                ),
                (
                    (symbol("AAA"), Withdrawn::NotFirm(QuoteCondition::NonFirm)),
                    1
                ),
                ((symbol("BBB"), Withdrawn::Unqualified), 1),
            ])
        );
        assert_eq!(
            tape.refused_by_cause(),
            &BTreeMap::from([
                ((symbol("AAA"), RowRefusalKind::QuoteCondition), 1),
                ((symbol("BBB"), RowRefusalKind::NoQuoteCondition), 1),
            ])
        );
        // The unknown code and the null conditions are refused, a null guessed neither touch nor withdrawn.
        assert_eq!(tape.refused().count(), 2);
        assert_eq!(
            tape.refused().first(),
            Some(&RowRefusal::QuoteCondition {
                symbol: symbol("AAA"),
                known_at: instant(5_000),
                spelled: "999".to_string(),
            })
        );
    }

    fn quote(raw: &str, known_at: i64, venue_time: i64, sides: QuoteSides) -> FoldEvent {
        FoldEvent::Quote(
            QuoteUpdate::new(symbol(raw), instant(known_at), instant(venue_time), sides).unwrap(),
        )
    }

    fn cents(cents: i64) -> Price {
        Price::from_ticks(cents * 10_000).unwrap()
    }

    fn two_sided(bid: i64, ask: i64, bid_size: u64, ask_size: u64) -> QuoteSides {
        let sides = QuoteSides::of(
            Some(cents(bid)),
            Some(cents(ask)),
            Shares::from_units(bid_size * 1_000_000),
            Shares::from_units(ask_size * 1_000_000),
        );
        assert!(matches!(sides, QuoteSides::TwoSided(_)), "{sides:?}");
        sides
    }

    fn crossed(bid: i64, ask: i64, bid_size: u64, ask_size: u64) -> QuoteSides {
        let sides = QuoteSides::of(
            Some(cents(bid)),
            Some(cents(ask)),
            Shares::from_units(bid_size * 1_000_000),
            Shares::from_units(ask_size * 1_000_000),
        );
        assert!(matches!(sides, QuoteSides::Crossed(_)), "{sides:?}");
        sides
    }

    #[test]
    fn test_massive_quotes_become_the_members_events_in_the_tapes_order() {
        let rows: [Row; 17] = [
            // At the open, so inside the session.
            (
                "AAA",
                Some(0),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // An instant's three updates, stored out of order: the tape numbers them by bid, then ask.
            (
                "AAA",
                Some(1_000),
                Some(999),
                [Some(1001), Some(1003), Some(100), Some(200)],
            ),
            (
                "AAA",
                Some(1_000),
                Some(999),
                [Some(1000), Some(1003), Some(100), Some(200)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(300), Some(200)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(100), Some(200)],
            ),
            (
                "BBB",
                Some(500),
                Some(400),
                [Some(2000), Some(2000), Some(100), Some(100)],
            ),
            (
                "BBB",
                Some(2_000),
                None,
                [Some(0), Some(2001), Some(100), Some(100)],
            ),
            (
                "BBB",
                Some(2_000),
                None,
                [Some(2000), Some(2001), Some(100), Some(0)],
            ),
            // Crossed with a zero size, which stays crossed.
            (
                "BBB",
                Some(3_000),
                None,
                [Some(2005), Some(2004), Some(0), Some(100)],
            ),
            (
                "SPY",
                Some(1_000),
                None,
                [Some(50_000), None, Some(100), Some(100)],
            ),
            (
                "ZZZ",
                Some(1_000),
                None,
                [Some(100), Some(101), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(-1),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(23_400_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // Stamped by the participant after the SIP, so the SIP's stamp stands for the venue's.
            (
                "AAA",
                Some(4_000),
                Some(4_001),
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // No ask size, so refused.
            (
                "AAA",
                Some(5_000),
                None,
                [Some(1000), Some(1001), Some(100), None],
            ),
            // A participant stamp of zero, which the SIP's stamp also replaces.
            (
                "AAA",
                Some(6_000),
                Some(ZERO_STAMP),
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // No SIP stamp, so refused.
            (
                "BBB",
                None,
                Some(6_000),
                [Some(2000), Some(2001), Some(100), Some(100)],
            ),
        ];
        let tape = quote_tape(
            file(TickProvider::Massive, &rows),
            TickProvider::Massive,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        assert_eq!(
            tape.events(),
            [
                quote("AAA", 0, 0, two_sided(1000, 1001, 100, 100)),
                quote("BBB", 500, 400, two_sided(2000, 2000, 100, 100)),
                quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 100, 200)),
                quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 300, 200)),
                quote("AAA", 1_000, 999, two_sided(1000, 1003, 100, 200)),
                quote("AAA", 1_000, 999, two_sided(1001, 1003, 100, 200)),
                quote("SPY", 1_000, 1_000, QuoteSides::OneSided),
                quote("BBB", 2_000, 2_000, QuoteSides::OneSided),
                quote("BBB", 2_000, 2_000, two_sided(2000, 2001, 100, 0)),
                quote("BBB", 3_000, 3_000, crossed(2005, 2004, 0, 100)),
                quote("AAA", 4_000, 4_000, two_sided(1000, 1001, 100, 100)),
                quote("AAA", 6_000, 6_000, two_sided(1000, 1001, 100, 100)),
                FoldEvent::Clock(instant(23_400_000)),
            ]
        );
        assert_eq!(tape.refused().count(), 2);
        assert_eq!(
            tape.refused().first(),
            Some(&RowRefusal::NoSipStamp {
                symbol: symbol("BBB")
            })
        );
        // The seven kept Massive rows with no participant stamp, the stamp after the SIP's and the zero one.
        let repaired = tape.repaired();
        assert_eq!(
            [repaired.absent(), repaired.zero(), repaired.after_sip()].map(Refusals::count),
            [7, 1, 1]
        );
        assert_eq!(
            repaired.absent().first(),
            Some(&StampRepaired::Absent {
                symbol: symbol("AAA"),
                known_at: instant(0)
            })
        );
    }

    #[test]
    fn test_alpaca_quotes_are_known_and_stamped_at_the_sip() {
        let rows: [Row; 2] = [
            (
                "BBB",
                Some(2_000),
                None,
                [Some(2000), Some(2001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(2_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
        ];
        let tape = quote_tape(
            file(TickProvider::Alpaca, &rows),
            TickProvider::Alpaca,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        assert_eq!(
            tape.events(),
            [
                quote("AAA", 2_000, 2_000, two_sided(1000, 1001, 100, 100)),
                quote("BBB", 2_000, 2_000, two_sided(2000, 2001, 100, 100)),
                FoldEvent::Clock(instant(23_400_000)),
            ]
        );
        assert_eq!(tape.refused().count(), 0);
        let repaired = tape.repaired();
        assert_eq!(
            [repaired.absent(), repaired.zero(), repaired.after_sip()].map(Refusals::count),
            [0, 0, 0]
        );
    }

    #[test]
    fn test_each_unusable_participant_stamp_is_tallied_by_its_cause() {
        let tally = |participant, sizes: [Option<i64>; 2]| {
            let row: Row = (
                "AAA",
                Some(2_000),
                participant,
                [Some(1000), Some(1001), sizes[0], sizes[1]],
            );
            quote_tape(
                file(TickProvider::Massive, &[row]),
                TickProvider::Massive,
                &session(),
                session().unjournaled_pause_window_start(),
                &members(),
                &quote_letters(),
            )
            .unwrap()
        };
        let usable = [Some(100), Some(200)];
        // The first repair under each cause: absent, zero, after the SIP's.
        let kept = |tape: &SessionTape| {
            let repaired = tape.repaired();
            [repaired.absent(), repaired.zero(), repaired.after_sip()]
                .map(|tally| tally.first().cloned())
        };
        assert_eq!(kept(&tally(Some(1_999), usable)), [None, None, None]);
        assert_eq!(
            kept(&tally(None, usable)),
            [
                Some(StampRepaired::Absent {
                    symbol: symbol("AAA"),
                    known_at: instant(2_000)
                }),
                None,
                None
            ]
        );
        assert_eq!(
            kept(&tally(Some(ZERO_STAMP), usable)),
            [
                None,
                Some(StampRepaired::Zero {
                    symbol: symbol("AAA"),
                    known_at: instant(2_000)
                }),
                None
            ]
        );
        assert_eq!(
            kept(&tally(Some(2_001), usable)),
            [
                None,
                None,
                Some(StampRepaired::AfterSip {
                    symbol: symbol("AAA"),
                    known_at: instant(2_000),
                    participant: instant(2_001)
                })
            ]
        );
        let negative = tally(Some(1_999), [Some(100), Some(-200)]);
        assert_eq!(negative.events(), [FoldEvent::Clock(instant(23_400_000))]);
        assert_eq!(
            negative.refused().first(),
            Some(&RowRefusal::NoSize {
                symbol: symbol("AAA"),
                known_at: instant(2_000),
                column: SizeColumn::AskSize
            })
        );
    }

    #[test]
    fn test_a_scratch_file_or_another_providers_spelling_is_refused() {
        let rows: [Row; 1] = [(
            "AAA",
            Some(2_000),
            None,
            [Some(1000), Some(1001), Some(100), Some(100)],
        )];
        assert_eq!(
            quote_tape(
                spelled_file(
                    TickProvider::Massive,
                    &rows,
                    2,
                    &[Some("1,81")],
                    Spelling::Scratch
                ),
                TickProvider::Massive,
                &session(),
                session().unjournaled_pause_window_start(),
                &members(),
                &quote_letters()
            ),
            Err(TapeRefusal::Layout { found: None })
        );
        assert_eq!(
            quote_tape(
                file(TickProvider::Alpaca, &rows),
                TickProvider::Massive,
                &session(),
                session().unjournaled_pause_window_start(),
                &members(),
                &quote_letters()
            ),
            Err(TapeRefusal::Column {
                name: "sip_timestamp".into(),
                expected: "a timestamp",
                found: "nothing".into()
            })
        );
    }

    #[test]
    fn test_only_row_groups_whose_tickers_may_hold_a_member_are_read() {
        let row = |ticker| {
            (
                ticker,
                Some(2_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows: [Row; 6] = [
            row("AAA"),
            row("AAB"),
            row("ABC"),
            row("ABD"),
            row("BBB"),
            row("QQQ"),
        ];
        let bytes = file(TickProvider::Massive, &rows);
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let members = members();
        let names: BTreeSet<Symbol> = members.names().cloned().collect();
        assert_eq!(holding(builder.metadata(), &names), vec![0, 2]);
    }

    /// The fold holds a locked or crossed quote, so where one sorts last at its instant it is the touch the read takes
    /// and its number keys the read.
    #[test]
    fn test_an_instants_last_update_may_be_locked_or_crossed() {
        let rows: [Row; 5] = [
            (
                "AAA",
                Some(0),
                None,
                [Some(1000), Some(1002), Some(100), Some(200)],
            ),
            // The locked bid is above the other, so it sorts last and is the touch.
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1001), Some(1001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(100), Some(200)],
            ),
            // The crossed bid sorts last, so the read touches it crossed.
            (
                "AAA",
                Some(2_000),
                None,
                [Some(1004), Some(1003), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(2_000),
                None,
                [Some(1000), Some(1003), Some(100), Some(200)],
            ),
        ];
        let tape = quote_tape(
            file(TickProvider::Massive, &rows),
            TickProvider::Massive,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &quote_letters(),
        )
        .unwrap();
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(500),
            EntryWindow::new(0, 389),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let mut fold = EventFold::open(&session(), point_in_time, members(), halts()).unwrap();
        let mut reads = Vec::new();
        for event in tape.events() {
            fold.apply(event, |read| reads.push(read)).unwrap();
        }
        fold.close(|read| reads.push(read));
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.quote().get()))
                .collect::<Vec<_>>(),
            [(instant(500), 1), (instant(1_500), 3), (instant(2_500), 4)]
        );
        let touches = reads
            .iter()
            .map(|read| match read.touch() {
                DecisionQuote::Quoted(last) => Some((last.bid(), last.ask())),
                DecisionQuote::Crossed { bid, ask, .. } => Some((bid, ask)),
                DecisionQuote::OneSided { .. } | DecisionQuote::Unquoted { .. } => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            touches,
            [
                Some((cents(1000), cents(1002))),
                Some((cents(1001), cents(1001))),
                Some((cents(1004), cents(1003))),
            ]
        );
        assert!(matches!(reads[2].touch(), DecisionQuote::Crossed { .. }));
    }

    #[test]
    fn test_a_group_is_bounded_out_only_by_an_exact_max() {
        let members = members();
        let names: BTreeSet<Symbol> = members.names().cloned().collect();
        // A writer that truncates a max without raising it can store `AB` for a group holding `ABZ`.
        let bounded = |max_is_exact| {
            Statistics::ByteArray(
                ValueStatistics::new(
                    Some(ByteArray::from("AAB")),
                    Some(ByteArray::from("AB")),
                    None,
                    Some(0),
                    false,
                )
                .with_max_is_exact(max_is_exact),
            )
        };
        assert!(!may_hold(Some(&bounded(true)), &names));
        assert!(may_hold(Some(&bounded(false)), &names));
        assert!(may_hold(None, &names));
    }

    /// A cleaned trade row: ticker, SIP and participant milliseconds after the open, price in cents, whole shares,
    /// conditions comma-separated (absent for none), exchange and tape.
    pub(super) type PrintRow = (
        &'static str,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<&'static str>,
        &'static str,
        &'static str,
    );

    /// `rows` in `provider`'s spelling of cleaned trades: Massive's codes as one string, Alpaca's letters as a list.
    fn trades_file(provider: TickProvider, rows: &[PrintRow]) -> Bytes {
        grouped_trades_file(provider, rows, 2)
    }

    /// `trades_file` in row groups of `group_rows`.
    pub(super) fn grouped_trades_file(
        provider: TickProvider,
        rows: &[PrintRow],
        group_rows: usize,
    ) -> Bytes {
        let (known_at_column, participant) = stamps(provider);
        let nanoseconds = |milliseconds: i64| instant(milliseconds).timestamp_nanos_opt().unwrap();
        let timestamp = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
        let millionths =
            |values: Vec<Option<i64>>| -> ArrayRef { Arc::new(Int64Array::from(values)) };
        let strings =
            |values: Vec<Option<&str>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
        let mut fields = vec![
            Field::new("ticker", DataType::Utf8, true),
            Field::new(known_at_column, timestamp.clone(), true),
            Field::new("price", DataType::Int64, true),
            Field::new("size", DataType::Int64, true),
            Field::new("exchange", DataType::Utf8, true),
            Field::new("tape", DataType::Utf8, true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            strings(rows.iter().map(|row| Some(row.0)).collect()),
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter()
                        .map(|row| row.1.map(nanoseconds))
                        .collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            millionths(
                rows.iter()
                    .map(|row| row.3.map(|cents| cents * 10_000))
                    .collect(),
            ),
            millionths(
                rows.iter()
                    .map(|row| row.4.map(|shares| shares * 1_000_000))
                    .collect(),
            ),
            strings(rows.iter().map(|row| Some(row.6)).collect()),
            strings(rows.iter().map(|row| Some(row.7)).collect()),
        ];
        if let Some(participant) = participant {
            fields.push(Field::new(participant, timestamp, true));
            columns.push(Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter()
                        .map(|row| row.2.map(nanoseconds))
                        .collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ));
        }
        let conditions: ArrayRef = match provider {
            TickProvider::Massive => strings(rows.iter().map(|row| row.5).collect()),
            TickProvider::Alpaca => {
                let mut builder = ListBuilder::new(StringBuilder::new());
                for row in rows {
                    let letters = row
                        .5
                        .map(|spelled| spelled.split(',').map(Some).collect::<Vec<_>>());
                    builder.append_option(letters);
                }
                Arc::new(builder.finish())
            }
        };
        fields.push(Field::new(
            "conditions",
            conditions.data_type().clone(),
            true,
        ));
        columns.push(conditions);
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        written(&batch, group_rows, Spelling::Family)
    }

    /// The listing's letters the fixtures spell: R a regular two-sided quote and O an opening one on every tape, M a
    /// pause, and on tape C a corrected price C that rides on a regular quote and a one-sided open Y.
    pub(crate) fn quote_letters() -> QuoteLetters {
        use crate::common::market::quote_conditions::{
            ListedKind, ListedName, ListedQuoteCondition, QuoteConditionTable,
        };
        let row = |code, cta: Option<char>, utp: Option<char>| {
            ListedQuoteCondition::new(
                code,
                false,
                ListedKind::QuoteCondition,
                ListedName::new(format!("condition {code}")),
                cta.map(ConditionLetter::of),
                utp.map(ConditionLetter::of),
            )
        };
        QuoteLetters::of(
            &QuoteConditionTable::new(vec![
                row(1, Some('R'), Some('R')),
                row(13, Some('O'), Some('O')),
                row(43, Some('M'), Some('M')),
                row(81, None, Some('C')),
                row(2, None, Some('Y')),
            ])
            .unwrap(),
        )
        .unwrap()
    }

    pub(super) fn conditions() -> TapeConditions {
        TapeConditions::new(trade_conditions(), quote_letters())
    }

    /// Code 14 (`F`) sets everything, a sweep; code 37 (`I`) counts volume only.
    pub(super) fn trade_conditions() -> TradeConditions {
        let letter = |spelled| Some(ConditionLetter::new(spelled).unwrap());
        let current = |rules, spelled| {
            Condition::new(
                rules,
                letter(spelled),
                letter(spelled),
                ConditionStatus::Current,
            )
        };
        TradeConditions::new(BTreeMap::from([
            (
                ConditionCode::new(14),
                current(UpdateRules::EVERYTHING, "F"),
            ),
            (
                ConditionCode::new(37),
                current(UpdateRules::VOLUME_ONLY, "I"),
            ),
        ]))
    }

    #[allow(clippy::too_many_arguments)]
    fn printed(
        raw: &str,
        known_at: i64,
        venue_time: i64,
        cents_price: i64,
        shares: u64,
        sweep: bool,
        venue: PrintVenue,
        eligibility: Eligibility,
    ) -> FoldEvent {
        FoldEvent::Print(
            PrintUpdate::new(
                symbol(raw),
                instant(known_at),
                instant(venue_time),
                cents(cents_price),
                Shares::whole(shares).unwrap(),
                sweep,
                venue,
                eligibility,
            )
            .unwrap(),
        )
    }

    fn tape_of(provider: TickProvider, quotes: &[Row], prints: &[PrintRow]) -> SessionTape {
        merged_tape(
            file(provider, quotes),
            trades_file(provider, prints),
            provider,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &conditions(),
        )
        .unwrap()
    }

    const SHARDED: [&str; 3] = ["AAA", "BBB", "CCC"];

    /// `names` traded, ranked in order, and the market set.
    fn shard(names: &[&str]) -> Members {
        let contexts = (1..).zip(names).map(|(rank, raw)| {
            SessionContext::new(
                &weekdays_before(session().date()),
                &symbol(raw),
                NonZeroU16::new(rank).unwrap(),
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap()
        });
        Members::new(contexts, market_set(names))
    }

    /// A quote and a print of each of `SHARDED` at its own instants, one print refused for its unreadable codes.
    fn sharded_rows() -> (Vec<Row>, Vec<PrintRow>) {
        let quotes = (0..)
            .zip(SHARDED)
            .map(|(offset, raw)| {
                (
                    raw,
                    Some(1_000 + offset),
                    None,
                    [Some(1000), Some(1002), Some(100), Some(100)],
                )
            })
            .collect();
        let prints = (0..)
            .zip(SHARDED)
            .map(|(offset, raw)| {
                let spelled = if raw == "BBB" { "x" } else { "14" };
                (
                    raw,
                    Some(2_000 + offset),
                    Some(1_900 + offset),
                    Some(1001),
                    Some(100),
                    Some(spelled),
                    "11",
                    "1",
                )
            })
            .collect();
        (quotes, prints)
    }

    proptest::proptest! {
        /// Each of two disjoint shards' tapes built from one held pair of files is the tape `merged_tape` builds for
        /// that shard from its own copy of the files, which is what `session_tape` read for it before.
        #[test]
        fn test_shards_built_from_held_files_are_each_shards_own_tape(
            names in proptest::sample::subsequence(SHARDED.to_vec(), 1..3),
        ) {
            let provider = TickProvider::Massive;
            let (quotes, prints) = sharded_rows();
            let held = SessionFiles {
                provider,
                session: session(),
                quotes: file(provider, &quotes),
                trades: trades_file(provider, &prints),
            };
            let rest: Vec<&str> = SHARDED.into_iter().filter(|raw| !names.contains(raw)).collect();
            for members in [shard(&names), shard(&rest)] {
                let built = held.tape(&members, &conditions(), session().unjournaled_pause_window_start()).unwrap();
                let own = merged_tape(
                    file(provider, &quotes),
                    trades_file(provider, &prints),
                    provider,
                    &session(),
                    session().unjournaled_pause_window_start(),
                    &members,
                    &conditions(),
                )
                .unwrap();
                // Each shard holds a quote of every name besides the `Clock`, so an empty tape cannot pass.
                proptest::prop_assert!(built.events().len() > 1);
                proptest::prop_assert_eq!(&built, &own);
            }
        }
    }

    #[test]
    fn test_massive_prints_merge_after_their_instants_quotes_classified_by_their_codes() {
        use PrintVenue::{Exchange, OffExchange};
        let quotes: [Row; 2] = [
            (
                "BBB",
                Some(1_000),
                None,
                [Some(2000), Some(2001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(100), Some(100)],
            ),
        ];
        let prints: [PrintRow; 7] = [
            // Stored before a cheaper print at its instant, which the tape orders first.
            (
                "AAA",
                Some(1_000),
                Some(900),
                Some(1001),
                Some(100),
                Some("14"),
                "11",
                "1",
            ),
            (
                "AAA",
                Some(1_000),
                Some(900),
                Some(1000),
                Some(100),
                Some("37"),
                "4",
                "1",
            ),
            (
                "AAA",
                Some(500),
                Some(400),
                Some(1001),
                Some(50),
                None,
                "11",
                "1",
            ),
            (
                "AAA",
                Some(2_000),
                Some(2_001),
                Some(1002),
                Some(100),
                Some("14,99"),
                "11",
                "1",
            ),
            (
                "AAA",
                Some(-1),
                Some(-1),
                Some(1002),
                Some(100),
                None,
                "11",
                "1",
            ),
            (
                "ZZZ",
                Some(2_000),
                Some(2_000),
                Some(1002),
                Some(100),
                None,
                "11",
                "1",
            ),
            (
                "BBB",
                Some(2_000),
                None,
                Some(2001),
                Some(100),
                None,
                "4",
                "1",
            ),
        ];
        let tape = tape_of(TickProvider::Massive, &quotes, &prints);
        let everything = Eligibility::Resolved(UpdateRules::EVERYTHING);
        let volume_only = Eligibility::Resolved(UpdateRules::VOLUME_ONLY);
        let unknown = Eligibility::Unresolved(Unplaced::UnknownCode {
            code: ConditionCode::new(99),
        });
        assert_eq!(
            tape.events(),
            [
                printed("AAA", 500, 400, 1001, 50, false, Exchange, everything),
                quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 100, 100)),
                printed(
                    "AAA",
                    1_000,
                    900,
                    1000,
                    100,
                    false,
                    OffExchange,
                    volume_only
                ),
                printed("AAA", 1_000, 900, 1001, 100, true, Exchange, everything),
                quote("BBB", 1_000, 1_000, two_sided(2000, 2001, 100, 100)),
                printed("AAA", 2_000, 2_000, 1002, 100, true, Exchange, unknown),
                printed(
                    "BBB",
                    2_000,
                    2_000,
                    2001,
                    100,
                    false,
                    OffExchange,
                    everything
                ),
                FoldEvent::Clock(instant(23_400_000)),
            ]
        );
        assert_eq!(tape.contents(), TapeContents::Complete);
        assert_eq!(tape.refused().count(), 0);
        // The two quotes and BBB's print hold no participant stamp, and AAA's print at 2 s one after the SIP's.
        let repaired = tape.repaired();
        assert_eq!(
            [repaired.absent(), repaired.zero(), repaired.after_sip()].map(Refusals::count),
            [3, 0, 1]
        );
    }

    #[test]
    fn test_alpaca_prints_read_their_letters_by_tape() {
        use PrintVenue::{Exchange, OffExchange};
        let quotes: [Row; 1] = [(
            "AAA",
            Some(1_000),
            None,
            [Some(1000), Some(1002), Some(100), Some(100)],
        )];
        let prints: [PrintRow; 3] = [
            (
                "AAA",
                Some(2_000),
                None,
                Some(1002),
                Some(100),
                Some(" ,Q"),
                "N",
                "B",
            ),
            (
                "AAA",
                Some(1_000),
                None,
                Some(1001),
                Some(100),
                Some(" ,I"),
                "N",
                "A",
            ),
            (
                "AAA",
                Some(1_000),
                None,
                Some(1000),
                Some(100),
                Some("@,F"),
                "D",
                "C",
            ),
        ];
        let tape = tape_of(TickProvider::Alpaca, &quotes, &prints);
        let unknown = Eligibility::Unresolved(Unplaced::UnknownLetter {
            tape: Tape::ConsolidatedTape,
            letter: ConditionLetter::new("Q").unwrap(),
        });
        assert_eq!(
            tape.events(),
            [
                quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 100, 100)),
                printed(
                    "AAA",
                    1_000,
                    1_000,
                    1000,
                    100,
                    true,
                    OffExchange,
                    Eligibility::Resolved(UpdateRules::EVERYTHING)
                ),
                printed(
                    "AAA",
                    1_000,
                    1_000,
                    1001,
                    100,
                    false,
                    Exchange,
                    Eligibility::Resolved(UpdateRules::VOLUME_ONLY)
                ),
                printed("AAA", 2_000, 2_000, 1002, 100, false, Exchange, unknown),
                FoldEvent::Clock(instant(23_400_000)),
            ]
        );
        assert_eq!(tape.refused().count(), 0);
    }

    /// A quote refused once stamped is tallied before a later file's unstamped print, though the print comes first in
    /// time, so a tape read whole and one read in chunks name the same first refusal.
    #[test]
    fn test_the_quotes_refusals_are_tallied_before_the_trades() {
        let quotes: [Row; 1] = [(
            "AAA",
            Some(5_000),
            None,
            [Some(1000), Some(1001), None, Some(100)],
        )];
        let prints: [PrintRow; 1] = [("BBB", None, None, Some(1000), Some(100), None, "11", "1")];
        let tape = tape_of(TickProvider::Massive, &quotes, &prints);
        assert_eq!(tape.refused().count(), 2);
        assert_eq!(
            tape.refused().first(),
            Some(&RowRefusal::NoSize {
                symbol: symbol("AAA"),
                known_at: instant(5_000),
                column: SizeColumn::BidSize,
            })
        );
    }

    /// A later batch's unstamped print is tallied before an earlier batch's refused one, so a trades file read in
    /// row groups and one read whole name the same first refusal.
    #[test]
    fn test_the_trades_unstamped_rows_are_tallied_before_their_other_refusals() {
        let prints: [PrintRow; 2] = [
            ("BBB", Some(2_000), None, None, Some(100), None, "11", "1"),
            ("AAA", None, None, Some(1000), Some(100), None, "11", "1"),
        ];
        for group_rows in [1, 2] {
            let tape = merged_tape(
                file(TickProvider::Massive, &[]),
                grouped_trades_file(TickProvider::Massive, &prints, group_rows),
                TickProvider::Massive,
                &session(),
                session().unjournaled_pause_window_start(),
                &members(),
                &conditions(),
            )
            .unwrap();
            assert_eq!(tape.refused().count(), 2);
            assert_eq!(
                tape.refused().first(),
                Some(&RowRefusal::NoSipStamp {
                    symbol: symbol("AAA")
                })
            );
        }
    }

    #[test]
    fn test_each_unreadable_print_is_refused_by_its_cause() {
        let refusal = |provider, row: PrintRow| {
            let tape = tape_of(provider, &[], &[row]);
            assert_eq!(tape.events(), [FoldEvent::Clock(instant(23_400_000))]);
            (tape.refused().count(), tape.refused().first().cloned())
        };
        let (aaa, known_at) = (symbol("AAA"), instant(2_000));
        let massive = |price, shares, conditions| {
            refusal(
                TickProvider::Massive,
                (
                    "AAA",
                    Some(2_000),
                    Some(2_000),
                    price,
                    shares,
                    conditions,
                    "11",
                    "1",
                ),
            )
        };
        let no_price = RowRefusal::NoPrice {
            symbol: aaa.clone(),
            known_at,
        };
        assert_eq!(massive(None, Some(100), None), (1, Some(no_price.clone())));
        assert_eq!(massive(Some(0), Some(100), None), (1, Some(no_price)));
        assert_eq!(
            massive(Some(1000), Some(-100), None),
            (
                1,
                Some(RowRefusal::NoSize {
                    symbol: aaa.clone(),
                    known_at,
                    column: SizeColumn::Size
                })
            )
        );
        assert_eq!(
            massive(Some(1000), Some(0), None),
            (
                1,
                Some(RowRefusal::NoShares {
                    symbol: aaa.clone(),
                    known_at
                })
            )
        );
        assert_eq!(
            massive(Some(1000), Some(100), Some("14,x")),
            (
                1,
                Some(RowRefusal::Condition {
                    symbol: aaa.clone(),
                    known_at,
                    spelled: Some("x".into())
                })
            )
        );
        assert_eq!(
            refusal(
                TickProvider::Massive,
                (
                    "AAA",
                    None,
                    Some(2_000),
                    Some(1000),
                    Some(100),
                    None,
                    "11",
                    "1"
                )
            ),
            (
                1,
                Some(RowRefusal::NoSipStamp {
                    symbol: aaa.clone()
                })
            )
        );
        let alpaca = |conditions, tape| {
            refusal(
                TickProvider::Alpaca,
                (
                    "AAA",
                    Some(2_000),
                    None,
                    Some(1000),
                    Some(100),
                    conditions,
                    "N",
                    tape,
                ),
            )
        };
        assert_eq!(
            alpaca(Some(" "), "E"),
            (
                1,
                Some(RowRefusal::Tape {
                    symbol: aaa.clone(),
                    known_at,
                    spelled: Some("E".into())
                })
            )
        );
        assert_eq!(
            alpaca(Some(" ,FI"), "A"),
            (
                1,
                Some(RowRefusal::Condition {
                    symbol: aaa,
                    known_at,
                    spelled: Some("FI".into())
                })
            )
        );
    }

    #[test]
    fn test_a_tape_from_events_is_refused_out_of_order_or_unclosed_and_says_what_it_holds() {
        let first = quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 100, 100));
        let print = printed(
            "AAA",
            1_000,
            1_000,
            1001,
            100,
            false,
            PrintVenue::Exchange,
            Eligibility::Resolved(UpdateRules::EVERYTHING),
        );
        let close = FoldEvent::Clock(instant(23_400_000));
        let quoted = SessionTape::from_events(vec![first.clone(), close.clone()]).unwrap();
        assert_eq!(quoted.contents(), TapeContents::QuotesOnly);
        let complete =
            SessionTape::from_events(vec![first.clone(), print.clone(), close.clone()]).unwrap();
        assert_eq!(complete.contents(), TapeContents::Complete);
        let early = quote("AAA", 999, 999, two_sided(1000, 1002, 100, 100));
        assert_eq!(
            SessionTape::from_events(vec![print.clone(), early, close.clone()]),
            Err(EventsRefusal::OutOfOrder {
                after: instant(1_000),
                at: instant(999)
            })
        );
        assert_eq!(
            SessionTape::from_events(vec![FoldEvent::Clock(instant(2_000)), first.clone(), close]),
            Err(EventsRefusal::OutOfOrder {
                after: instant(2_000),
                at: instant(1_000)
            })
        );
        assert_eq!(
            SessionTape::from_events(vec![first, print]),
            Err(EventsRefusal::Unclosed { events: 2 })
        );
        assert_eq!(
            SessionTape::from_events(vec![]),
            Err(EventsRefusal::Unclosed { events: 0 })
        );
    }
}
