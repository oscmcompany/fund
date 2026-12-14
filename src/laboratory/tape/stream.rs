//! A session's tape read from the archive's ticks family one row group at a time, so a session too large to hold folds
//! as it streams: each chunk holds whole instants in `merged_tape`'s order, each group's rows sorted by their SIP
//! stamps as they are read, since the family sorts a minute's rows by name.

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{RecordBatch, TimestampNanosecondArray};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use parquet::basic::{LogicalType, TimeUnit, TimestampType};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataPushDecoder};
use parquet::file::statistics::Statistics;

use super::{
    Hours, Noted, QuoteRow, RowRefusal, StampRepairs, TapeConditions, TapeContents, TapeRefusal,
    holding, layout, merged, parquet, print_columns, print_rows, quote_columns, quote_events,
    quote_rows, spelled, stamps, tallied, typed,
};
use crate::common::fold::event::PrintUpdate;
use crate::common::fold::{FoldEvent, Members};
use crate::common::market::Symbol;
use crate::common::storage::{EntityTag, ObjectKey, TickKind, TickProvider, TicksKey};
use crate::common::time::calendar::TradingSession;
use crate::laboratory::depth::Refusals;
use crate::storage::Bucket;

/// Where a cursor reads its file: the version of an object in the archive measured when found, or bytes held.
enum TickFile {
    Stored {
        archive: Bucket,
        key: TicksKey,
        tag: EntityTag,
        length: u64,
    },
    #[cfg(test)]
    Held(Bytes),
    /// Bytes held whose next read fails once `armed` is set, which that read clears.
    #[cfg(test)]
    Failing {
        file: Bytes,
        armed: Arc<std::sync::atomic::AtomicBool>,
    },
}

/// A byte position as an index into bytes held in memory.
fn offset(position: u64) -> usize {
    usize::try_from(position).expect("a file in memory is addressable")
}

impl TickFile {
    /// The version under `key` in `archive` now, which every later read is refused unless it still finds.
    async fn stored(archive: &Bucket, key: TicksKey) -> Result<Self, TapeRefusal> {
        let (length, tag) = archive
            .extent(&key)
            .await?
            .ok_or_else(|| TapeRefusal::Absent { path: key.path() })?;
        Ok(Self::Stored {
            archive: archive.clone(),
            key,
            tag,
            length,
        })
    }

    fn length(&self) -> u64 {
        match self {
            Self::Stored { length, .. } => *length,
            #[cfg(test)]
            Self::Held(file) | Self::Failing { file, .. } => file.len() as u64,
        }
    }

    /// The bytes of `ranges`, fetched as the one range spanning them.
    async fn read(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>, TapeRefusal> {
        let start = ranges.iter().map(|range| range.start).min().unwrap_or(0);
        let end = ranges.iter().map(|range| range.end).max().unwrap_or(start);
        let span = match self {
            Self::Stored {
                archive, key, tag, ..
            } => archive.get_range_billed(key, tag, start..end).await?,
            #[cfg(test)]
            Self::Held(file) => file.slice(offset(start)..offset(end)),
            #[cfg(test)]
            Self::Failing { file, armed } => {
                match armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    true => return Err(parquet("an injected read failure")),
                    false => file.slice(offset(start)..offset(end)),
                }
            }
        };
        Ok(ranges
            .iter()
            .map(|range| span.slice(offset(range.start - start)..offset(range.end - start)))
            .collect())
    }
}

/// A row a cursor reads from one kind of tick file.
trait TickRow: Sized {
    const KIND: TickKind;

    fn columns(provider: TickProvider) -> Vec<&'static str>;

    fn known_at(&self) -> DateTime<Utc>;

    fn read(
        batch: &RecordBatch,
        provider: TickProvider,
        hours: Hours,
        pause_window_start: DateTime<Utc>,
        names: &BTreeSet<Symbol>,
        conditions: &TapeConditions,
        noted: &mut Noted,
    ) -> Result<Vec<Self>, TapeRefusal>;
}

impl TickRow for QuoteRow {
    const KIND: TickKind = TickKind::Quotes;

    fn columns(provider: TickProvider) -> Vec<&'static str> {
        quote_columns(provider).collect()
    }

    fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    fn read(
        batch: &RecordBatch,
        provider: TickProvider,
        hours: Hours,
        pause_window_start: DateTime<Utc>,
        names: &BTreeSet<Symbol>,
        conditions: &TapeConditions,
        noted: &mut Noted,
    ) -> Result<Vec<Self>, TapeRefusal> {
        quote_rows(
            batch,
            provider,
            hours,
            pause_window_start,
            names,
            conditions.quotes(),
            noted,
        )
    }
}

impl TickRow for PrintUpdate {
    const KIND: TickKind = TickKind::Trades;

    fn columns(provider: TickProvider) -> Vec<&'static str> {
        print_columns(provider).collect()
    }

    fn known_at(&self) -> DateTime<Utc> {
        PrintUpdate::known_at(self)
    }

    fn read(
        batch: &RecordBatch,
        provider: TickProvider,
        hours: Hours,
        _pause_window_start: DateTime<Utc>,
        names: &BTreeSet<Symbol>,
        conditions: &TapeConditions,
        noted: &mut Noted,
    ) -> Result<Vec<Self>, TapeRefusal> {
        print_rows(batch, provider, hours, names, conditions.trades(), noted)
    }
}

/// How far a cursor has read: nothing yet, every stamp through an instant, or every group it will read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Frontier {
    Unread,
    Through(DateTime<Utc>),
    Exhausted,
}

/// The least and greatest stamps a row group's statistics bound exactly, absent where a row is unstamped, since the
/// group must then be read to refuse it.
fn stamp_bounds(statistics: &Statistics) -> Option<(i64, i64)> {
    match statistics {
        Statistics::Int64(values)
            if values.min_is_exact()
                && values.max_is_exact()
                && values.null_count_opt() == Some(0) =>
        {
            values.min_opt().copied().zip(values.max_opt().copied())
        }
        Statistics::Int64(_)
        | Statistics::Boolean(_)
        | Statistics::Int32(_)
        | Statistics::Int96(_)
        | Statistics::Float(_)
        | Statistics::Double(_)
        | Statistics::ByteArray(_)
        | Statistics::FixedLenByteArray(_) => None,
    }
}

/// The bounds of each of a file's row groups' SIP stamps in nanoseconds, absent for a group whose statistics do not
/// bound them, or for every group where the column is not stored as nanoseconds, so a read refuses it instead.
fn group_stamp_bounds(
    metadata: &ParquetMetaData,
    provider: TickProvider,
) -> Vec<Option<(i64, i64)>> {
    let stamp = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|column| {
            column.path().string() == stamps(provider).0
                && matches!(
                    column.logical_type_ref(),
                    Some(LogicalType::Timestamp(TimestampType {
                        unit: TimeUnit::NANOS,
                        ..
                    }))
                )
        });
    (0..metadata.num_row_groups())
        .map(|group| {
            stamp
                .and_then(|column| metadata.row_group(group).column(column).statistics())
                .and_then(stamp_bounds)
        })
        .collect()
}

/// The groups `holding` keeps whose stamps may fall inside `hours`: none wholly before the open, and from the first
/// starting at or after the close only those that may hold an unstamped row, which a sort putting nulls last leaves.
fn session_groups(
    metadata: &ParquetMetaData,
    provider: TickProvider,
    hours: Hours,
    names: &BTreeSet<Symbol>,
) -> (Vec<usize>, Vec<Option<(i64, i64)>>) {
    let nanoseconds = |at: DateTime<Utc>| {
        at.timestamp_nanos_opt()
            .expect("a session's hours lie within nanosecond range")
    };
    let (open, close) = (nanoseconds(hours.0), nanoseconds(hours.1));
    let bounds = group_stamp_bounds(metadata, provider);
    let mut closed = false;
    let mut groups = Vec::new();
    for group in holding(metadata, names) {
        match (closed, bounds[group]) {
            (false, Some((least, _))) if least >= close => closed = true,
            (false, Some((_, most))) if most < open => {}
            (true, Some(_)) => {}
            (false, Some(_)) | (false | true, None) => groups.push(group),
        }
    }
    (groups, bounds)
}

/// Refuses a file whose row groups' stamp bounds run backwards, a group's least before an earlier group's greatest,
/// as a file sorted by anything but its stamps leaves them; a group without bounds is read and checked instead.
fn ordered(bounds: &[Option<(i64, i64)>], kind: TickKind) -> Result<(), TapeRefusal> {
    let mut greatest = None;
    for &(least, most) in bounds.iter().flatten() {
        match greatest {
            Some(after) if least < after => {
                return Err(TapeRefusal::Unsorted {
                    kind,
                    after: DateTime::from_timestamp_nanos(after),
                    at: DateTime::from_timestamp_nanos(least),
                });
            }
            Some(_) | None => greatest = Some(most),
        }
    }
    Ok(())
}

/// A row group's decoded batches and its place among the groups a cursor reads.
struct FetchedGroup {
    place: usize,
    batches: Vec<RecordBatch>,
}

/// Why a stream returned no chunk: a row group was not fetched and the stream is unchanged, so the call may be
/// repeated, or a refusal met taking a group's rows ended the stream.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChunkRefusal {
    #[error("a row group was not fetched: {0}")]
    Unfetched(TapeRefusal),
    #[error("the stream ended: {0}")]
    Ended(TapeRefusal),
}

/// Whether a stream may still be read: chunks remain, the last has been returned, or a refusal ended it.
enum Progress {
    Streaming,
    Closed,
    Failed(TapeRefusal),
}

/// One tick file read a row group at a time, its rows held until every row of their instant has been read.
struct TickCursor<R> {
    file: TickFile,
    metadata: Arc<ParquetMetaData>,
    groups: Vec<usize>,
    bounds: Vec<Option<(i64, i64)>>,
    next_group: usize,
    through: Option<DateTime<Utc>>,
    pending: Vec<R>,
    noted: Noted,
}

impl<R: TickRow> TickCursor<R> {
    async fn open(
        file: TickFile,
        provider: TickProvider,
        hours: Hours,
        names: &BTreeSet<Symbol>,
    ) -> Result<Self, TapeRefusal> {
        let mut decoder = ParquetMetaDataPushDecoder::try_new(file.length())
            .map_err(parquet)?
            .with_page_index_policy(PageIndexPolicy::Skip);
        let metadata = loop {
            match decoder.try_decode().map_err(parquet)? {
                DecodeResult::NeedsData(ranges) => {
                    let data = file.read(&ranges).await?;
                    decoder.push_ranges(ranges, data).map_err(parquet)?;
                }
                DecodeResult::Data(metadata) => break Arc::new(metadata),
                DecodeResult::Finished => {
                    return Err(parquet("the file ended before its metadata"));
                }
            }
        };
        layout(&metadata)?;
        let (groups, bounds) = session_groups(&metadata, provider, hours, names);
        ordered(&bounds, R::KIND)?;
        Ok(Self {
            groups,
            bounds,
            file,
            metadata,
            next_group: 0,
            through: None,
            pending: Vec::new(),
            noted: Noted::default(),
        })
    }

    fn frontier(&self) -> Frontier {
        match (self.next_group < self.groups.len(), self.through) {
            (false, _) => Frontier::Exhausted,
            (true, None) => Frontier::Unread,
            (true, Some(through)) => Frontier::Through(through),
        }
    }

    /// The next row group's batches, fetched without changing the cursor, so a failed or abandoned fetch leaves the
    /// group to be fetched again; `None` once every group is read.
    async fn fetch(&self, provider: TickProvider) -> Result<Option<FetchedGroup>, TapeRefusal> {
        let Some(&group) = self.groups.get(self.next_group) else {
            return Ok(None);
        };
        let schema = self.metadata.file_metadata().schema_descr();
        let mask = ProjectionMask::columns(schema, R::columns(provider));
        let mut decoder = ParquetPushDecoderBuilder::try_new_decoder(Arc::clone(&self.metadata))
            .map_err(parquet)?
            .with_row_groups(vec![group])
            .with_projection(mask)
            .build()
            .map_err(parquet)?;
        let mut batches = Vec::new();
        loop {
            match decoder.try_decode().map_err(parquet)? {
                DecodeResult::NeedsData(ranges) => {
                    let data = self.file.read(&ranges).await?;
                    decoder.push_ranges(ranges, data).map_err(parquet)?;
                }
                DecodeResult::Data(batch) => batches.push(batch),
                DecodeResult::Finished => {
                    return Ok(Some(FetchedGroup {
                        place: self.next_group,
                        batches,
                    }));
                }
            }
        }
    }

    /// Takes a fetched group's rows sorted by stamp, refusing a stamp before one already read; a refusal leaves the
    /// cursor part-way through the group.
    fn take(
        &mut self,
        fetched: FetchedGroup,
        provider: TickProvider,
        hours: Hours,
        pause_window_start: DateTime<Utc>,
        names: &BTreeSet<Symbol>,
        conditions: &TapeConditions,
    ) -> Result<(), TapeRefusal> {
        self.next_group = fetched.place + 1;
        let mut rows = Vec::new();
        let mut greatest = None;
        for batch in &fetched.batches {
            let known =
                typed::<TimestampNanosecondArray>(batch, stamps(provider).0, "a timestamp")?;
            greatest = known.iter().flatten().chain(greatest).max();
            rows.extend(R::read(
                batch,
                provider,
                hours,
                pause_window_start,
                names,
                conditions,
                &mut self.noted,
            )?);
        }
        rows.sort_by_key(R::known_at);
        self.check_sorted(&rows, greatest.map(DateTime::from_timestamp_nanos))?;
        self.pending.extend(rows);
        Ok(())
    }

    /// Fetches and takes the next row group, telling a fetch that failed with the cursor unchanged from a refusal
    /// that left it part-way through the group.
    async fn advance(
        &mut self,
        provider: TickProvider,
        hours: Hours,
        pause_window_start: DateTime<Utc>,
        names: &BTreeSet<Symbol>,
        conditions: &TapeConditions,
    ) -> Result<(), ChunkRefusal> {
        match self
            .fetch(provider)
            .await
            .map_err(ChunkRefusal::Unfetched)?
        {
            Some(fetched) => self
                .take(
                    fetched,
                    provider,
                    hours,
                    pause_window_start,
                    names,
                    conditions,
                )
                .map_err(ChunkRefusal::Ended),
            None => Ok(()),
        }
    }

    /// Refuses a group's sorted rows when the first lies before a stamp already read, then advances `through` to the
    /// group's greatest stamp, refusing a next bounded group whose least lies before it, which a group without bounds
    /// can carry past; `ordered` orders the rest.
    fn check_sorted(
        &mut self,
        rows: &[R],
        greatest: Option<DateTime<Utc>>,
    ) -> Result<(), TapeRefusal> {
        if let (Some(after), Some(first)) = (self.through, rows.first()) {
            let at = first.known_at();
            if at < after {
                return Err(TapeRefusal::Unsorted {
                    kind: R::KIND,
                    after,
                    at,
                });
            }
        }
        self.through = self.through.max(greatest);
        let next = self.groups[self.next_group..]
            .iter()
            .find_map(|group| self.bounds[*group])
            .map(|(least, _)| DateTime::from_timestamp_nanos(least));
        match (self.through, next) {
            (Some(after), Some(at)) if at < after => Err(TapeRefusal::Unsorted {
                kind: R::KIND,
                after,
                at,
            }),
            (Some(_) | None, Some(_) | None) => Ok(()),
        }
    }

    /// The pending rows stamped before `bound`, or all of them where there is none.
    fn before(&mut self, bound: Option<DateTime<Utc>>) -> Vec<R> {
        let split = bound.map_or(self.pending.len(), |bound| {
            self.pending.partition_point(|row| row.known_at() < bound)
        });
        self.pending.drain(..split).collect()
    }
}

/// A run of a tape's events holding every event of each instant it reaches; only the last ends with the `Clock`.
#[derive(Debug, Clone, PartialEq)]
pub struct TapeChunk {
    events: Vec<FoldEvent>,
}

impl TapeChunk {
    pub fn events(&self) -> &[FoldEvent] {
        &self.events
    }

    pub fn into_events(self) -> Vec<FoldEvent> {
        self.events
    }
}

/// `merged_tape` read in chunks, fetching one row group at a time from whichever file has been read least far.
pub struct TapeStream {
    quotes: TickCursor<QuoteRow>,
    trades: Option<TickCursor<PrintUpdate>>,
    provider: TickProvider,
    hours: Hours,
    pause_window_start: DateTime<Utc>,
    names: BTreeSet<Symbol>,
    conditions: TapeConditions,
    progress: Progress,
    contents: TapeContents,
}

impl TapeStream {
    /// `provider`'s ticks of `members` over `session` in the archive, the trades read only for a `Complete` tape, with
    /// pre-open pauses kept from `pause_window_start` as `SessionFiles::tape` takes it.
    pub async fn open(
        archive: &Bucket,
        provider: TickProvider,
        session: &TradingSession,
        pause_window_start: DateTime<Utc>,
        members: &Members,
        conditions: &TapeConditions,
        contents: TapeContents,
    ) -> Result<Self, TapeRefusal> {
        let file = |kind| TickFile::stored(archive, TicksKey::new(kind, provider, session.date()));
        let quotes = file(TickKind::Quotes).await?;
        let trades = match contents {
            TapeContents::Complete => Some(file(TickKind::Trades).await?),
            TapeContents::QuotesOnly => None,
        };
        let names = spelled(members);
        Self::of(
            quotes,
            trades,
            provider,
            session,
            pause_window_start,
            names,
            conditions,
        )
        .await
    }

    async fn of(
        quotes: TickFile,
        trades: Option<TickFile>,
        provider: TickProvider,
        session: &TradingSession,
        pause_window_start: DateTime<Utc>,
        names: BTreeSet<Symbol>,
        conditions: &TapeConditions,
    ) -> Result<Self, TapeRefusal> {
        let hours = session.hours();
        // Quote groups from the pause window onward are read for the pre-open pauses `quote_rows` keeps from them.
        let quoted = (pause_window_start.min(hours.0), hours.1);
        let quotes = TickCursor::open(quotes, provider, quoted, &names).await?;
        let trades = match trades {
            Some(trades) => Some(TickCursor::open(trades, provider, hours, &names).await?),
            None => None,
        };
        Ok(Self {
            quotes,
            trades,
            provider,
            hours,
            pause_window_start,
            names,
            conditions: conditions.clone(),
            progress: Progress::Streaming,
            contents: TapeContents::QuotesOnly,
        })
    }

    /// `Complete` once a returned chunk has held a print, as `SessionTape::contents` reads its events, else
    /// `QuotesOnly`.
    pub fn contents(&self) -> TapeContents {
        self.contents
    }

    /// `events` as a chunk, noting whether it holds a print.
    fn chunk(&mut self, events: Vec<FoldEvent>) -> TapeChunk {
        let printed = events.iter().any(|event| match event {
            FoldEvent::Print(_) => true,
            FoldEvent::Quote(_)
            | FoldEvent::Depth(_)
            | FoldEvent::Halt(_)
            | FoldEvent::Clock(_) => false,
        });
        if printed {
            self.contents = TapeContents::Complete;
        }
        TapeChunk { events }
    }

    /// The rows refused so far, every one of the session's once the last chunk is read.
    pub fn refused(&self) -> Refusals<RowRefusal> {
        self.tally().0
    }

    /// The stamps repaired so far, every one of the session's once the last chunk is read.
    pub fn repaired(&self) -> StampRepairs {
        self.tally().1
    }

    /// Per name and cause, the quotes so far whose conditions withdrew them as its touch.
    pub fn withdrawn(&self) -> &std::collections::BTreeMap<(Symbol, super::Withdrawn), u64> {
        &self.quotes.noted.withdrawn
    }

    /// Per name and cause, the rows of quotes and prints refused so far once stamped.
    pub fn refused_by_cause(
        &self,
    ) -> std::collections::BTreeMap<(Symbol, super::RowRefusalKind), u64> {
        let trades = self
            .trades
            .as_ref()
            .map_or_else(std::collections::BTreeMap::new, |trades| {
                trades.noted.refused_by.clone()
            });
        super::summed(&self.quotes.noted.refused_by, &trades)
    }

    fn tally(&self) -> (Refusals<RowRefusal>, StampRepairs) {
        let trades = self
            .trades
            .as_ref()
            .map_or_else(Noted::default, |trades| trades.noted.clone());
        tallied(self.quotes.noted.clone(), trades)
    }

    fn trades_frontier(&self) -> Frontier {
        self.trades
            .as_ref()
            .map_or(Frontier::Exhausted, TickCursor::frontier)
    }

    /// The next instants' events, the last chunk closed by the `Clock`, and `None` after it; an `Ended` refusal is
    /// returned by this and every later call.
    pub async fn next_chunk(&mut self) -> Result<Option<TapeChunk>, ChunkRefusal> {
        match &self.progress {
            Progress::Streaming => {}
            Progress::Closed => return Ok(None),
            Progress::Failed(cause) => return Err(ChunkRefusal::Ended(cause.clone())),
        }
        loop {
            let (quoted, printed) = (self.quotes.frontier(), self.trades_frontier());
            let advanced = match (quoted.min(printed), &mut self.trades) {
                (Frontier::Exhausted, _) => {
                    let mut events = release(&mut self.quotes, self.trades.as_mut(), None);
                    events.push(FoldEvent::Clock(self.hours.1));
                    self.progress = Progress::Closed;
                    return Ok(Some(self.chunk(events)));
                }
                (Frontier::Unread | Frontier::Through(_), Some(trades)) if printed < quoted => {
                    trades
                        .advance(
                            self.provider,
                            self.hours,
                            self.pause_window_start,
                            &self.names,
                            &self.conditions,
                        )
                        .await
                }
                (Frontier::Unread | Frontier::Through(_), Some(_) | None) => {
                    self.quotes
                        .advance(
                            self.provider,
                            self.hours,
                            self.pause_window_start,
                            &self.names,
                            &self.conditions,
                        )
                        .await
                }
            };
            match advanced {
                Ok(()) => {}
                Err(refusal @ ChunkRefusal::Unfetched(_)) => return Err(refusal),
                Err(ChunkRefusal::Ended(cause)) => {
                    self.progress = Progress::Failed(cause.clone());
                    return Err(ChunkRefusal::Ended(cause));
                }
            }
            match self.quotes.frontier().min(self.trades_frontier()) {
                Frontier::Through(bound) => {
                    let events = release(&mut self.quotes, self.trades.as_mut(), Some(bound));
                    if !events.is_empty() {
                        return Ok(Some(self.chunk(events)));
                    }
                }
                Frontier::Unread | Frontier::Exhausted => {}
            }
        }
    }
}

/// The pending events stamped before `bound`, or all of them where there is none, in `merged`'s order.
fn release(
    quotes: &mut TickCursor<QuoteRow>,
    trades: Option<&mut TickCursor<PrintUpdate>>,
    bound: Option<DateTime<Utc>>,
) -> Vec<FoldEvent> {
    let rows = quotes.before(bound);
    let updates = quote_events(rows, &mut quotes.noted);
    let prints = trades.map_or_else(Vec::new, |trades| trades.before(bound));
    merged(updates, prints)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::laboratory::tape::tests::{
        PrintRow, Row, ZERO_STAMP, conditions, grouped_file, grouped_trades_file, instant, members,
        session,
    };
    use crate::laboratory::tape::{SessionTape, merged_tape, quote_tape};

    type Streamed = (
        Vec<TapeChunk>,
        Refusals<RowRefusal>,
        StampRepairs,
        TapeContents,
    );

    fn run<T>(future: impl Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn names() -> BTreeSet<Symbol> {
        spelled(&members())
    }

    /// Every chunk of a stream over `quotes` and, where given, `trades`, with what it refused and repaired.
    fn streamed(
        provider: TickProvider,
        quotes: Bytes,
        trades: Option<Bytes>,
    ) -> Result<Streamed, TapeRefusal> {
        run(async {
            let trades = trades.map(TickFile::Held);
            let mut stream = TapeStream::of(
                TickFile::Held(quotes),
                trades,
                provider,
                &session(),
                session().unjournaled_pause_window_start(),
                names(),
                &conditions(),
            )
            .await?;
            let mut chunks = Vec::new();
            let cause = |refusal| match refusal {
                ChunkRefusal::Unfetched(cause) | ChunkRefusal::Ended(cause) => cause,
            };
            while let Some(chunk) = stream.next_chunk().await.map_err(cause)? {
                chunks.push(chunk);
            }
            assert_eq!(stream.next_chunk().await, Ok(None));
            Ok((
                chunks,
                stream.refused(),
                stream.repaired(),
                stream.contents(),
            ))
        })
    }

    const TICKERS: [&str; 4] = ["AAA", "BBB", "SPY", "ZZZ"];

    /// Milliseconds after the open: before it, inside the session, and at or after the close.
    const STAMPS: [i64; 9] = [-1_000, -1, 0, 1, 2, 7, 23_399_999, 23_400_000, 23_400_005];

    const PRICES: [Option<i64>; 4] = [None, Some(0), Some(1000), Some(1001)];

    const SIZES: [Option<i64>; 3] = [None, Some(0), Some(100)];

    /// A row's place in a time-sorted file and its stamp, an unstamped row placed anywhere, the close's far side
    /// included, as a sort putting nulls last leaves them.
    fn placed(stamp: usize, stamped: bool) -> (i64, Option<i64>) {
        (STAMPS[stamp], stamped.then_some(STAMPS[stamp]))
    }

    /// No participant stamp, one before the SIP's, one after it, or zero.
    fn participant(kind: usize, known_at: Option<i64>) -> Option<i64> {
        known_at.and_then(|known_at| {
            [
                None,
                Some(known_at - 1),
                Some(known_at + 1),
                Some(ZERO_STAMP),
            ][kind]
        })
    }

    /// `rows` in the order of their places, as a time-sorted file holds them.
    fn sorted<T>(mut rows: Vec<(i64, T)>) -> Vec<T> {
        rows.sort_by_key(|(place, _)| *place);
        rows.into_iter().map(|(_, row)| row).collect()
    }

    fn quote_rows() -> impl Strategy<Value = Vec<Row>> {
        let row = (
            0..TICKERS.len(),
            0..STAMPS.len(),
            prop::bool::weighted(0.9),
            0..4usize,
            [0..4usize, 0..4, 0..3, 0..3],
        );
        prop::collection::vec(row, 0..24).prop_map(|rows| {
            sorted(
                rows.into_iter()
                    .map(
                        |(ticker, stamp, stamped, kind, [bid, ask, bid_size, ask_size])| {
                            let (place, known_at) = placed(stamp, stamped);
                            let sides =
                                [PRICES[bid], PRICES[ask], SIZES[bid_size], SIZES[ask_size]];
                            let row = (
                                TICKERS[ticker],
                                known_at,
                                participant(kind, known_at),
                                sides,
                            );
                            (place, row)
                        },
                    )
                    .collect(),
            )
        })
    }

    /// Trade rows in `provider`'s spelling: conditions read, unreadable or absent, on and off the exchange and tapes.
    fn print_rows(provider: TickProvider) -> impl Strategy<Value = Vec<PrintRow>> {
        let spellings: [Option<&'static str>; 5] = match provider {
            TickProvider::Massive => [None, Some("14"), Some("37"), Some("14,37"), Some("x")],
            TickProvider::Alpaca => [None, Some("F"), Some("I"), Some("F,I"), Some("??")],
        };
        let row = (
            (
                0..TICKERS.len(),
                0..STAMPS.len(),
                prop::bool::weighted(0.9),
                0..4usize,
            ),
            (0..4usize, 0..3usize, 0..5usize, 0..3usize, 0..3usize),
        );
        prop::collection::vec(row, 0..24).prop_map(move |rows| {
            sorted(
                rows.into_iter()
                    .map(
                        |(
                            (ticker, stamp, stamped, kind),
                            (price, shares, spelled, exchange, tape),
                        )| {
                            let (place, known_at) = placed(stamp, stamped);
                            let row = (
                                TICKERS[ticker],
                                known_at,
                                participant(kind, known_at),
                                PRICES[price],
                                SIZES[shares],
                                spellings[spelled],
                                ["1", "4", "D"][exchange],
                                ["A", "C", "Z"][tape],
                            );
                            (place, row)
                        },
                    )
                    .collect(),
            )
        })
    }

    fn tape_and_rows() -> impl Strategy<Value = (TickProvider, Vec<Row>, Vec<PrintRow>)> {
        prop_oneof![Just(TickProvider::Massive), Just(TickProvider::Alpaca)]
            .prop_flat_map(|provider| (Just(provider), quote_rows(), print_rows(provider)))
    }

    /// Every chunk holds events, whole instants only, and the `Clock` ends the last and nothing else.
    fn assert_chunked(chunks: &[TapeChunk]) -> Result<(), TestCaseError> {
        prop_assert!(chunks.iter().all(|chunk| !chunk.events().is_empty()));
        for pair in chunks.windows(2) {
            let last = pair[0].events().last().map(super::super::instant);
            let first = pair[1].events().first().map(super::super::instant);
            prop_assert!(last < first, "{last:?} then {first:?}");
        }
        let clocks = chunks
            .iter()
            .flat_map(TapeChunk::events)
            .filter(|event| matches!(event, FoldEvent::Clock(_)))
            .count();
        prop_assert_eq!(clocks, 1);
        let closing = chunks.last().and_then(|chunk| chunk.events().last());
        prop_assert!(matches!(closing, Some(FoldEvent::Clock(_))));
        Ok(())
    }

    fn assert_same(streamed: Streamed, whole: &SessionTape) -> Result<(), TestCaseError> {
        let (chunks, refused, repaired, contents) = streamed;
        assert_chunked(&chunks)?;
        let events: Vec<FoldEvent> = chunks
            .into_iter()
            .flat_map(TapeChunk::into_events)
            .collect();
        prop_assert_eq!(events.as_slice(), whole.events());
        prop_assert_eq!(&refused, whole.refused());
        prop_assert_eq!(&repaired, whole.repaired());
        prop_assert_eq!(contents, whole.contents());
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        /// For time-sorted files at any row-group size, the chunks laid end to end, the refusals and the repairs are
        /// `merged_tape`'s, or `quote_tape`'s when the trades are not read.
        #[test]
        fn test_a_streamed_tape_is_the_whole_tape_at_any_row_group_size(
            (provider, quotes, prints) in tape_and_rows(),
            quote_groups in 1..6usize,
            print_groups in 1..6usize,
        ) {
            let whole = merged_tape(
                grouped_file(provider, &quotes, 2),
                grouped_trades_file(provider, &prints, 2),
                provider,
                &session(),
                session().unjournaled_pause_window_start(),
                &members(),
                &conditions(),
            )
            .unwrap();
            let read = streamed(
                provider,
                grouped_file(provider, &quotes, quote_groups),
                Some(grouped_trades_file(provider, &prints, print_groups)),
            )
            .unwrap();
            assert_same(read, &whole)?;
            let quoted = quote_tape(grouped_file(provider, &quotes, 2), provider, &session(), session().unjournaled_pause_window_start(), &members(), &crate::laboratory::tape::tests::quote_letters())
                .unwrap();
            let read = streamed(provider, grouped_file(provider, &quotes, quote_groups), None).unwrap();
            assert_same(read, &quoted)?;
        }
    }

    fn quote(raw: &'static str, known_at: Option<i64>) -> Row {
        (
            raw,
            known_at,
            None,
            [Some(1000), Some(1001), Some(100), Some(100)],
        )
    }

    /// A pause stamped before the open in a row group of its own reaches the streamed tape as it reaches the whole
    /// tape, so a name paused into the session reads halted on either path.
    #[test]
    fn test_a_pause_before_the_open_streams_as_the_whole_tape_reads_it() {
        let provider = TickProvider::Massive;
        let rows = [
            quote("AAA", Some(-60_000)),
            quote("BBB", Some(-30_000)),
            quote("AAA", Some(1_000)),
        ];
        let conditions = [Some("43"), Some("1"), Some("1")];
        let whole = quote_tape(
            crate::laboratory::tape::tests::conditioned_file(provider, &rows, 1, &conditions),
            provider,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &crate::laboratory::tape::tests::quote_letters(),
        )
        .unwrap();
        let (chunks, ..) = streamed(
            provider,
            crate::laboratory::tape::tests::conditioned_file(provider, &rows, 1, &conditions),
            None,
        )
        .unwrap();
        let read: Vec<FoldEvent> = chunks
            .into_iter()
            .flat_map(TapeChunk::into_events)
            .collect();
        assert_eq!(read.as_slice(), whole.events());
        assert_eq!(
            read.iter().map(super::super::instant).collect::<Vec<_>>(),
            [-60_000, 1_000, 23_400_000].map(instant)
        );
    }

    /// A group's rows are taken in stamp order whatever order the group holds them in, as the family sorts a minute's
    /// rows by name.
    #[test]
    fn test_a_groups_rows_are_taken_in_stamp_order() {
        let provider = TickProvider::Alpaca;
        // The first group's greatest stamp is AAA's 950, so taken unsorted it would release AAA's 100 before BBB's 50.
        let by_name = [
            quote("AAA", Some(100)),
            quote("AAA", Some(950)),
            quote("BBB", Some(50)),
            quote("AAA", Some(1_000)),
        ];
        let whole = quote_tape(
            grouped_file(provider, &by_name, 3),
            provider,
            &session(),
            session().unjournaled_pause_window_start(),
            &members(),
            &crate::laboratory::tape::tests::quote_letters(),
        )
        .unwrap();
        let (chunks, ..) = streamed(provider, grouped_file(provider, &by_name, 3), None).unwrap();
        let read: Vec<FoldEvent> = chunks
            .into_iter()
            .flat_map(TapeChunk::into_events)
            .collect();
        assert_eq!(read.as_slice(), whole.events());
        assert_eq!(
            read.iter().map(super::super::instant).collect::<Vec<_>>(),
            [50, 100, 950, 1_000, 23_400_000].map(instant)
        );
    }

    /// A stamp before one already read in an earlier group is refused with both, whether the row that set the earlier
    /// stamp is a member's or not, quote or print; the later group holds an unstamped row, so no bound refuses it at
    /// open.
    #[test]
    fn test_a_backwards_stamp_is_refused_with_the_stamp_it_follows() {
        let provider = TickProvider::Alpaca;
        let backwards = [
            quote("AAA", Some(1_000)),
            quote("ZZZ", Some(1_500)),
            quote("AAA", Some(500)),
            quote("AAA", None),
        ];
        assert_eq!(
            streamed(provider, grouped_file(provider, &backwards, 2), None).map(|_| ()),
            Err(TapeRefusal::Unsorted {
                kind: TickKind::Quotes,
                after: instant(1_500),
                at: instant(500),
            })
        );
        let print = |known_at| {
            let row: PrintRow = ("AAA", known_at, None, Some(1000), Some(100), None, "1", "A");
            row
        };
        let sorted = [quote("AAA", Some(0))];
        let trades = grouped_trades_file(
            provider,
            &[
                print(Some(2_000)),
                print(Some(2_001)),
                print(Some(1_999)),
                print(None),
            ],
            2,
        );
        assert_eq!(
            streamed(provider, grouped_file(provider, &sorted, 1), Some(trades)).map(|_| ()),
            Err(TapeRefusal::Unsorted {
                kind: TickKind::Trades,
                after: instant(2_001),
                at: instant(1_999),
            })
        );
    }

    /// Groups wholly before the open are skipped unless one of their rows is unstamped, and no stamped group is read
    /// from the first starting at or after the close.
    #[test]
    fn test_only_groups_whose_stamps_may_reach_the_session_are_read() {
        let provider = TickProvider::Massive;
        let rows = [
            quote("AAA", Some(-2)),
            quote("AAA", Some(-1)),
            quote("AAA", None),
            quote("AAA", Some(0)),
            quote("AAA", Some(23_400_000)),
            quote("AAA", Some(23_400_005)),
        ];
        let groups = run(async {
            let names = names();
            let file = TickFile::Held(grouped_file(provider, &rows, 1));
            let cursor =
                TickCursor::<QuoteRow>::open(file, provider, session().hours(), &names).await;
            cursor.map(|cursor| cursor.groups)
        });
        assert_eq!(groups, Ok(vec![2, 3]));
    }

    /// Stamps stored in a unit other than nanoseconds are refused by their column rather than skipped by statistics
    /// read as nanoseconds, which would leave an empty tape.
    #[test]
    fn test_stamps_not_in_nanoseconds_are_refused() {
        use arrow_array::{StringArray, TimestampMicrosecondArray};
        use arrow_schema::{DataType, Field, Schema, TimeUnit};

        let micro = DataType::Timestamp(TimeUnit::Microsecond, None);
        let schema = Schema::new(vec![
            Field::new("ticker", DataType::Utf8, false),
            Field::new("timestamp", micro, true),
        ]);
        let stamp = instant(1_000).timestamp_micros();
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["AAA"])),
                Arc::new(TimestampMicrosecondArray::from(vec![stamp])),
            ],
        )
        .unwrap();
        let file = crate::laboratory::tape::tests::written(
            &batch,
            1,
            crate::laboratory::tape::tests::Spelling::Family,
        );
        assert_eq!(
            streamed(TickProvider::Alpaca, file, None).map(|_| ()),
            Err(TapeRefusal::Column {
                name: "timestamp".to_string(),
                expected: "a timestamp",
                found: "Timestamp(µs)".to_string(),
            })
        );
    }

    /// A file whose groups' stamp bounds run backwards, as one sorted by ticker leaves them, is refused before any group
    /// is read, though the group reaching the close would otherwise end the read before the backwards one.
    #[test]
    fn test_groups_whose_stamps_run_backwards_are_refused_at_open() {
        let provider = TickProvider::Alpaca;
        let rows = [
            quote("AAA", Some(0)),
            quote("AAA", Some(23_400_000)),
            quote("AAA", Some(10)),
            quote("AAA", Some(20)),
        ];
        let opened = run(async {
            let file = TickFile::Held(grouped_file(provider, &rows, 2));
            TapeStream::of(
                file,
                None,
                provider,
                &session(),
                session().unjournaled_pause_window_start(),
                names(),
                &conditions(),
            )
            .await
            .map(|_| ())
        });
        assert_eq!(
            opened,
            Err(TapeRefusal::Unsorted {
                kind: TickKind::Quotes,
                after: instant(23_400_000),
                at: instant(10),
            })
        );
    }

    /// A group without bounds that carries the stamps past the next group's least is refused once read, rather than
    /// the next group being dropped and the stream ending short.
    #[test]
    fn test_a_group_before_one_already_read_past_is_refused_not_dropped() {
        let provider = TickProvider::Alpaca;
        let rows = [
            quote("AAA", Some(0)),
            quote("AAA", Some(1)),
            quote("AAA", Some(23_400_000)),
            quote("AAA", None),
            quote("AAA", Some(10)),
            quote("AAA", Some(20)),
        ];
        assert_eq!(
            streamed(provider, grouped_file(provider, &rows, 2), None).map(|_| ()),
            Err(TapeRefusal::Unsorted {
                kind: TickKind::Quotes,
                after: instant(23_400_000),
                at: instant(10),
            })
        );
    }

    /// An instant split across groups is sorted, whether the group before it has bounds or not.
    #[test]
    fn test_groups_sharing_a_stamp_at_their_seam_are_read() {
        let provider = TickProvider::Alpaca;
        let rows = [
            quote("AAA", Some(0)),
            quote("AAA", Some(10)),
            quote("AAA", Some(10)),
            quote("AAA", None),
            quote("AAA", Some(10)),
            quote("AAA", Some(20)),
        ];
        let (chunks, refused, _, _) =
            streamed(provider, grouped_file(provider, &rows, 2), None).unwrap();
        let events: Vec<FoldEvent> = chunks
            .into_iter()
            .flat_map(TapeChunk::into_events)
            .collect();
        assert_eq!(events.len(), 6);
        assert_eq!(refused.count(), 1);
    }

    /// In a time-sorted file the groups a sort putting nulls last leaves after the close are still read, so their
    /// unstamped rows are refused.
    #[test]
    fn test_unstamped_groups_after_the_close_are_still_read() {
        let provider = TickProvider::Alpaca;
        let rows = [
            quote("AAA", Some(0)),
            quote("AAA", Some(10)),
            quote("AAA", Some(20)),
            quote("AAA", Some(23_400_000)),
            quote("AAA", None),
            quote("AAA", None),
        ];
        let (chunks, refused, _, _) =
            streamed(provider, grouped_file(provider, &rows, 2), None).unwrap();
        let events: Vec<FoldEvent> = chunks
            .into_iter()
            .flat_map(TapeChunk::into_events)
            .collect();
        assert_eq!(events.len(), 4);
        assert_eq!(events[3], FoldEvent::Clock(instant(23_400_000)));
        assert_eq!(refused.count(), 2);
    }

    /// A failed read of a group is retried by the next call, so the chunks after the failure are still the whole tape,
    /// whether the group is one of several or the file's only one.
    #[test]
    fn test_a_failed_group_read_is_retried_rather_than_skipped() {
        let provider = TickProvider::Alpaca;
        let rows = [
            quote("AAA", Some(0)),
            quote("AAA", Some(10)),
            quote("AAA", Some(20)),
            quote("AAA", Some(30)),
        ];
        for group_rows in [1, 4] {
            let whole = quote_tape(
                grouped_file(provider, &rows, group_rows),
                provider,
                &session(),
                session().unjournaled_pause_window_start(),
                &members(),
                &crate::laboratory::tape::tests::quote_letters(),
            )
            .unwrap();
            let events = run(async {
                let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let file = TickFile::Failing {
                    file: grouped_file(provider, &rows, group_rows),
                    armed: Arc::clone(&armed),
                };
                let mut stream = TapeStream::of(
                    file,
                    None,
                    provider,
                    &session(),
                    session().unjournaled_pause_window_start(),
                    names(),
                    &conditions(),
                )
                .await
                .unwrap();
                armed.store(true, std::sync::atomic::Ordering::SeqCst);
                assert_eq!(
                    stream.next_chunk().await,
                    Err(ChunkRefusal::Unfetched(TapeRefusal::Parquet {
                        reason: "an injected read failure".to_string()
                    }))
                );
                let mut events = Vec::new();
                while let Some(chunk) = stream.next_chunk().await.unwrap() {
                    events.extend(chunk.into_events());
                }
                events
            });
            assert_eq!(events.len(), 5);
            assert_eq!(events.as_slice(), whole.events());
        }
    }

    /// A refusal met while a group's rows are being taken ends the stream: every later call returns it again rather
    /// than reading on from a cursor left part-way through the group.
    #[test]
    fn test_a_refusal_inside_a_group_refuses_every_later_chunk() {
        let provider = TickProvider::Alpaca;
        let backwards = [
            quote("AAA", Some(1_000)),
            quote("ZZZ", Some(1_500)),
            quote("AAA", Some(500)),
            quote("AAA", None),
        ];
        let unsorted = TapeRefusal::Unsorted {
            kind: TickKind::Quotes,
            after: instant(1_500),
            at: instant(500),
        };
        let (first, second) = run(async {
            let file = TickFile::Held(grouped_file(provider, &backwards, 2));
            let mut stream = TapeStream::of(
                file,
                None,
                provider,
                &session(),
                session().unjournaled_pause_window_start(),
                names(),
                &conditions(),
            )
            .await
            .unwrap();
            // The first group reads whole; the refusal is met taking the second.
            let read = stream.next_chunk().await;
            assert!(matches!(read, Ok(Some(_))), "{read:?}");
            (stream.next_chunk().await, stream.next_chunk().await)
        });
        assert_eq!(first, Err(ChunkRefusal::Ended(unsorted.clone())));
        assert_eq!(second, Err(ChunkRefusal::Ended(unsorted)));
    }
}
