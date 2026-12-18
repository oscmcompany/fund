//! A venue's stored `mbo` session sampled into the scratch depth table: every order event rebuilds its instrument's
//! book, and the universe's names, found through the session day's definitions, are kept on a grid of instants.

pub mod decode;
pub mod instruments;
pub mod write;

use std::collections::{BTreeMap, BTreeSet};

use chrono::Datelike;
use dbn::decode::AsyncDbnDecoder;
use dbn::record::MboMsg;
use tokio::io::{AsyncBufRead, AsyncReadExt};

use self::decode::{ChannelGap, RecordRefusal, channel_gap, event_end, order_event};
use self::instruments::Instruments;
use self::write::DepthWriter;
use crate::common::market::Symbol;
use crate::common::market::order_book::{
    BookRefusal, DepthGrid, DepthLevels, InstrumentId, VenueBooks,
};
use crate::common::market::ranking::Ranking;
use crate::common::storage::{Dataset, DepthKey, ObjectKey, SeriesPrefix, StorageClass};
use crate::common::time::SessionDate;
use crate::storage::{Bucket, BucketError, interrupted};

/// The suffix Databento gives a definitions file, by which a listing finds the month's one.
const DEFINITIONS_SUFFIX: &str = ".definition.dbn.zst";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DepthRefusal {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("no `mbo` file is stored at {path}")]
    OrderBookAbsent { path: String },
    /// The month's prefix held other than one definitions file, listed here.
    #[error("the definitions for the month are not one file: {found:?}")]
    Definitions { found: Vec<String> },
    #[error(transparent)]
    ChannelGap(#[from] ChannelGap),
    #[error("the stored file's stream failed in transfer: {reason}")]
    Interrupted { reason: String },
    #[error("the stored file did not decode: {reason}")]
    Decoding { reason: String },
    #[error("the depth table did not encode: {reason}")]
    Writing { reason: String },
}

impl DepthRefusal {
    fn decoding(error: impl std::fmt::Display) -> Self {
        Self::Decoding {
            reason: error.to_string(),
        }
    }

    /// A failure reading a streamed file, told apart by whether the connection broke or the bytes did not decode.
    fn reading(error: dbn::Error) -> Self {
        match interrupted(&error) {
            true => Self::Interrupted {
                reason: error.to_string(),
            },
            false => Self::decoding(error),
        }
    }

    fn writing(error: impl std::fmt::Display) -> Self {
        Self::Writing {
            reason: error.to_string(),
        }
    }
}

/// How many of a kind of refusal a session met, and the first, which names its values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusals<R> {
    count: u64,
    first: Option<R>,
}

impl<R> Default for Refusals<R> {
    fn default() -> Self {
        Self {
            count: 0,
            first: None,
        }
    }
}

impl<R> Refusals<R> {
    pub(crate) fn note(&mut self, refusal: R) {
        self.count += 1;
        self.first.get_or_insert(refusal);
    }

    /// These refusals and then `later`'s, as if each of `later`'s had been noted after these.
    pub(crate) fn then(self, later: Self) -> Self {
        Self {
            count: self.count + later.count,
            first: self.first.or(later.first),
        }
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn first(&self) -> Option<&R> {
        self.first.as_ref()
    }
}

/// What sampling one venue's session read and wrote; a refused record or event is skipped, its event's end still
/// read, and the book read on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sampled {
    pub rows: u64,
    pub records: u64,
    pub record_refusals: Refusals<RecordRefusal>,
    pub book_refusals: Refusals<BookRefusal>,
}

/// What sampling a venue's session for a universe wrote, and the members the venue defined no instrument for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthWritten {
    pub sampled: Sampled,
    pub absent: BTreeSet<Symbol>,
    pub unspelled: usize,
    pub conflicted: usize,
}

/// A file as Databento delivered it into scratch, declared in Glacier Instant Retrieval, a class a lifecycle rule may move
/// it into, so a general read refuses it and only the billed path reads it.
struct Delivered(String);

impl Delivered {
    fn order_book(dataset: &Dataset, session: SessionDate) -> Self {
        let date = session.date();
        Self(format!(
            "scratch/databento/dataset={}/schema=mbo/year={}/month={:02}/day={:02}/{}-{}.mbo.dbn.zst",
            dataset.as_str(),
            date.year(),
            date.month(),
            date.day(),
            dataset.as_str().to_lowercase().replace('.', "-"),
            date.format("%Y%m%d"),
        ))
    }
}

impl ObjectKey for Delivered {
    fn path(&self) -> String {
        self.0.clone()
    }

    fn storage_class(&self) -> StorageClass {
        StorageClass::GlacierInstantRetrieval
    }
}

/// Samples `dataset`'s stored session of `universe` and writes it under its `DepthKey`, streaming the session file;
/// both stored files are read through the billed path.
pub async fn write_depth(
    bucket: &Bucket,
    dataset: &Dataset,
    universe: &Ranking,
    grid: DepthGrid,
    levels: DepthLevels,
) -> Result<DepthWritten, DepthRefusal> {
    let session = universe.session();
    let listed = bucket
        .list(&SeriesPrefix::delivered_definitions(dataset, session))
        .await?;
    let found: Vec<String> = listed
        .into_iter()
        .filter(|path| path.ends_with(DEFINITIONS_SUFFIX))
        .collect();
    let definitions = match found.as_slice() {
        [path] => Delivered(path.clone()),
        [] | [_, _, ..] => return Err(DepthRefusal::Definitions { found }),
    };
    let mut stored = Vec::new();
    bucket
        .stream_billed(&definitions)
        .await?
        .ok_or(DepthRefusal::Definitions { found })?
        .read_to_end(&mut stored)
        .await
        .map_err(|error| DepthRefusal::Interrupted {
            reason: error.to_string(),
        })?;
    let instruments = Instruments::decode(&stored, session).await?;
    let members: BTreeSet<Symbol> = universe
        .members()
        .iter()
        .map(|member| member.symbol().clone())
        .collect();
    let named = instruments.named(&members);
    let order_book = Delivered::order_book(dataset, session);
    let stream =
        bucket
            .stream_billed(&order_book)
            .await?
            .ok_or_else(|| DepthRefusal::OrderBookAbsent {
                path: order_book.path(),
            })?;
    let (bytes, sampled) = sample(stream, &named.instruments, grid, levels).await?;
    bucket
        .put(&DepthKey::new(dataset.clone(), session), bytes)
        .await?;
    Ok(DepthWritten {
        sampled,
        absent: named.absent,
        unspelled: instruments.unspelled().len(),
        conflicted: instruments.conflicted().len(),
    })
}

/// Rebuilds the `named` instruments' books from `stored`, a zstd `mbo` file, and encodes their sampled states.
/// A record of any instrument, named or not, flagged as following a channel gap refuses the whole file.
pub async fn sample(
    stored: impl AsyncBufRead + Unpin,
    named: &BTreeMap<InstrumentId, Symbol>,
    grid: DepthGrid,
    levels: DepthLevels,
) -> Result<(Vec<u8>, Sampled), DepthRefusal> {
    let mut decoder = AsyncDbnDecoder::with_zstd(stored)
        .await
        .map_err(DepthRefusal::reading)?;
    let mut books = VenueBooks::new(grid, levels);
    let mut writer = DepthWriter::new()?;
    let (mut records, mut record_refusals, mut book_refusals) =
        (0, Refusals::default(), Refusals::default());
    while let Some(record) = decoder
        .decode_record_ref()
        .await
        .map_err(DepthRefusal::reading)?
    {
        let Some(message) = record.get::<MboMsg>() else {
            continue;
        };
        records += 1;
        if let Some(gap) = channel_gap(message) {
            return Err(DepthRefusal::ChannelGap(gap));
        }
        let Some(symbol) = named.get(&InstrumentId::new(message.hd.instrument_id)) else {
            continue;
        };
        let event = match order_event(message) {
            Ok(event) => event,
            Err(refusal) => {
                record_refusals.note(refusal);
                match event_end(message) {
                    Some(end) => end,
                    None => continue,
                }
            }
        };
        let read = match books.apply(&event) {
            Ok(read) => read,
            Err(refusal) => {
                book_refusals.note(refusal);
                // An end refused for the same cause as its event is already counted.
                event.end().and_then(|end| books.apply(&end).ok().flatten())
            }
        };
        if let Some(state) = read {
            writer.push(symbol.clone(), state)?;
        }
    }
    for (instrument, state) in books.finish() {
        let symbol = named
            .get(&instrument)
            .expect("only named instruments reach the books")
            .clone();
        writer.push(symbol, state)?;
    }
    let (bytes, rows) = writer.finish()?;
    Ok((
        bytes,
        Sampled {
            rows,
            records,
            record_refusals,
            book_refusals,
        },
    ))
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU8, NonZeroU32};

    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int64Type, UInt64Type};
    use dbn::encode::EncodeRecord;
    use dbn::encode::dbn::Encoder;
    use dbn::enums::{SType, Schema};
    use dbn::{Metadata, flags};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::decode::tests::record;
    use super::*;
    use aws_sdk_s3::primitives::ByteStreamError;

    use crate::common::market::order_book::{OrderId, VenueSequence};

    fn stored(records: &[MboMsg]) -> Vec<u8> {
        let metadata = Metadata::builder()
            .dataset("TEST.ITCH")
            .schema(Some(Schema::Mbo))
            .start(0)
            .stype_in(Some(SType::RawSymbol))
            .stype_out(SType::InstrumentId)
            .build();
        let mut bytes = Vec::new();
        {
            let mut encoder = Encoder::with_zstd(&mut bytes, &metadata).unwrap();
            for message in records {
                encoder.encode_record(message).unwrap();
            }
        }
        bytes
    }

    const SECOND: u64 = 1_000_000_000;

    /// Two named instruments and one that is not; the first adds, then trades and cancels in one event a second on.
    #[tokio::test]
    async fn test_a_stored_session_samples_its_named_books_at_the_ends_of_events() {
        let last = flags::LAST;
        let records = [
            record(1, b'R', b'N', 0, dbn::UNDEF_PRICE, 0, SECOND, 0, last),
            record(1, b'A', b'B', 10, 10_000_000_000, 300, 2 * SECOND, 1, last),
            record(1, b'A', b'A', 11, 10_010_000_000, 200, 2 * SECOND, 2, last),
            record(2, b'A', b'B', 20, 5_000_000_000, 100, 2 * SECOND, 3, last),
            record(3, b'A', b'B', 30, 7_000_000_000, 100, 2 * SECOND, 4, last),
            record(1, b'T', b'A', 0, 10_000_000_000, 100, 3 * SECOND, 5, 0),
            record(1, b'F', b'B', 10, 10_000_000_000, 100, 3 * SECOND, 5, 0),
            record(1, b'C', b'B', 10, 10_000_000_000, 100, 3 * SECOND, 5, last),
            record(1, b'A', b'X', 12, 10_000_000_000, 100, 3 * SECOND, 6, last),
        ];
        let named = BTreeMap::from([
            (InstrumentId::new(1), Symbol::new("ABC").unwrap()),
            (InstrumentId::new(2), Symbol::new("DEF").unwrap()),
        ]);
        let grid = DepthGrid::from_milliseconds(NonZeroU32::new(100).unwrap());
        let levels = DepthLevels::new(NonZeroU8::new(2).unwrap());
        let (bytes, sampled) = sample(&stored(&records)[..], &named, grid, levels)
            .await
            .unwrap();
        assert_eq!(
            (
                sampled.records,
                sampled.rows,
                sampled.record_refusals.count()
            ),
            (9, 4, 1)
        );
        assert_eq!(
            sampled.record_refusals.first(),
            Some(&RecordRefusal::Side { side: 'X' })
        );
        assert_eq!(sampled.book_refusals.count(), 0);
        let batch = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let tickers: Vec<&str> = batch
            .column_by_name("ticker")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .map(Option::unwrap)
            .collect();
        // ABC at 1s and 2s close as ABC's 3s event lands; the 3s state and DEF's only state are flushed at the end.
        assert_eq!(tickers, ["ABC", "ABC", "ABC", "DEF"]);
        let column = |name: &str| -> Vec<u64> {
            batch
                .column_by_name(name)
                .unwrap()
                .as_primitive::<UInt64Type>()
                .values()
                .to_vec()
        };
        assert_eq!(column("executed_bid_share_units"), [0, 0, 100_000_000, 0]);
        assert_eq!(column("cancelled_bid_share_units"), [0, 0, 0, 0]);
        assert_eq!(column("added_bid_orders"), [0, 1, 1, 1]);
        let bids = batch
            .column_by_name("bid_price_ticks")
            .unwrap()
            .as_list::<i32>();
        let bid_prices = |row: usize| -> Vec<i64> {
            bids.value(row)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        };
        assert_eq!(
            (0..4).map(bid_prices).collect::<Vec<_>>(),
            [vec![], vec![10_000_000], vec![10_000_000], vec![5_000_000]]
        );
        let shares = batch
            .column_by_name("bid_share_units")
            .unwrap()
            .as_list::<i32>();
        assert_eq!(
            shares
                .value(2)
                .as_primitive::<UInt64Type>()
                .values()
                .to_vec(),
            [200_000_000]
        );
    }

    fn named_one() -> BTreeMap<InstrumentId, Symbol> {
        BTreeMap::from([(InstrumentId::new(1), Symbol::new("ABC").unwrap())])
    }

    fn grid_and_levels() -> (DepthGrid, DepthLevels) {
        (
            DepthGrid::from_milliseconds(NonZeroU32::new(100).unwrap()),
            DepthLevels::new(NonZeroU8::new(2).unwrap()),
        )
    }

    #[tokio::test]
    async fn test_a_flag_only_record_ending_an_event_reads_the_book() {
        let records = [
            record(1, b'A', b'B', 10, 10_000_000_000, 300, SECOND, 1, 0),
            record(
                1,
                b'N',
                b'N',
                0,
                dbn::UNDEF_PRICE,
                0,
                SECOND,
                2,
                flags::LAST,
            ),
        ];
        let (grid, levels) = grid_and_levels();
        let (_, sampled) = sample(&stored(&records)[..], &named_one(), grid, levels)
            .await
            .unwrap();
        assert_eq!((sampled.records, sampled.rows), (2, 1));
    }

    #[tokio::test]
    async fn test_a_gap_in_the_channel_refuses_the_session_with_the_record_that_flagged_it() {
        let records = [
            record(
                1,
                b'A',
                b'B',
                10,
                10_000_000_000,
                300,
                SECOND,
                1,
                flags::LAST,
            ),
            record(
                9,
                b'A',
                b'B',
                11,
                10_000_000_000,
                100,
                SECOND,
                2,
                flags::LAST | flags::MAYBE_BAD_BOOK,
            ),
        ];
        let (grid, levels) = grid_and_levels();
        assert_eq!(
            sample(&stored(&records)[..], &named_one(), grid, levels)
                .await
                .unwrap_err(),
            DepthRefusal::ChannelGap(ChannelGap {
                instrument: InstrumentId::new(9),
                sequence: VenueSequence::new(2),
            })
        );
    }

    #[tokio::test]
    async fn test_an_event_end_numbered_out_of_order_still_reads_the_book() {
        let records = [
            record(1, b'A', b'B', 10, 10_000_000_000, 300, SECOND, 10, 0),
            record(
                1,
                b'A',
                b'B',
                11,
                10_000_000_000,
                100,
                SECOND,
                9,
                flags::LAST,
            ),
        ];
        let (grid, levels) = grid_and_levels();
        let (_, sampled) = sample(&stored(&records)[..], &named_one(), grid, levels)
            .await
            .unwrap();
        assert_eq!(
            (sampled.rows, sampled.book_refusals.first()),
            (
                1,
                Some(&BookRefusal::SequenceOutOfOrder {
                    previous: VenueSequence::new(10),
                    sequence: VenueSequence::new(9),
                })
            )
        );
    }

    #[tokio::test]
    async fn test_a_refused_record_ending_an_event_still_reads_the_book() {
        let records = [
            record(1, b'A', b'B', 10, 10_000_000_000, 300, SECOND, 1, 0),
            record(
                1,
                b'A',
                b'X',
                11,
                10_000_000_000,
                100,
                SECOND,
                2,
                flags::LAST,
            ),
            record(1, b'A', b'B', 12, 10_000_000_000, 100, 2 * SECOND, 3, 0),
            record(
                1,
                b'C',
                b'B',
                99,
                10_000_000_000,
                100,
                2 * SECOND,
                3,
                flags::LAST,
            ),
        ];
        let (grid, levels) = grid_and_levels();
        let (_, sampled) = sample(&stored(&records)[..], &named_one(), grid, levels)
            .await
            .unwrap();
        assert_eq!(
            (
                sampled.rows,
                sampled.record_refusals.first(),
                sampled.book_refusals.first()
            ),
            (
                2,
                Some(&RecordRefusal::Side { side: 'X' }),
                Some(&BookRefusal::UnknownOrder {
                    order: OrderId::new(99)
                })
            )
        );
    }

    /// Reads `bytes`, then fails as an S3 body does when its connection breaks.
    struct Broken<'a>(&'a [u8]);

    impl tokio::io::AsyncRead for Broken<'_> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let count = buffer.remaining().min(self.0.len());
            let result = match count {
                0 => Err(std::io::Error::other(ByteStreamError::from(
                    std::io::Error::other("connection reset"),
                ))),
                _ => {
                    buffer.put_slice(&self.0[..count]);
                    self.0 = &self.0[count..];
                    Ok(())
                }
            };
            std::task::Poll::Ready(result)
        }
    }

    #[tokio::test]
    async fn test_a_broken_stream_is_interrupted_and_cut_bytes_do_not_decode() {
        let records: Vec<MboMsg> = (0..200)
            .map(|order| record(1, b'A', b'B', order, 10_000_000_000, 100, SECOND, 1, 0))
            .collect();
        let bytes = stored(&records);
        let half = &bytes[..bytes.len() / 2];
        let (grid, levels) = grid_and_levels();
        let broken = sample(
            tokio::io::BufReader::new(Broken(half)),
            &named_one(),
            grid,
            levels,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(broken, DepthRefusal::Interrupted { .. }),
            "{broken:?}"
        );
        let cut = sample(half, &named_one(), grid, levels).await.unwrap_err();
        assert!(matches!(cut, DepthRefusal::Decoding { .. }), "{cut:?}");
    }

    #[test]
    fn test_a_stored_session_is_found_by_the_name_databento_gave_it() {
        let session =
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 14).unwrap());
        assert_eq!(
            Delivered::order_book(&Dataset::new("XNAS.ITCH").unwrap(), session).path(),
            "scratch/databento/dataset=XNAS.ITCH/schema=mbo/year=2026/month=10/day=14/xnas-itch-20261014.mbo.dbn.zst"
        );
    }

    /// A delivered file is refused by every general read before any request is sent, so `write_depth` reads it only
    /// through the billed path.
    #[tokio::test]
    async fn test_a_delivered_file_is_refused_by_every_general_read() {
        let (bucket, sent) = crate::storage::tests::local_bucket(|request| {
            panic!("{} {} was sent", request.method, request.target)
        });
        let session =
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 14).unwrap());
        let order_book = Delivered::order_book(&Dataset::new("XNAS.ITCH").unwrap(), session);
        let refused = BucketError::BilledOnRead {
            path: "scratch/databento/dataset=XNAS.ITCH/schema=mbo/year=2026/month=10/day=14/xnas-itch-20261014.mbo.dbn.zst"
                .to_string(),
        };
        assert_eq!(bucket.get(&order_book).await, Err(refused.clone()));
        match bucket.stream(&order_book).await {
            Err(error) => assert_eq!(error, refused),
            Ok(_) => panic!("the order book was streamed"),
        }
        assert_eq!(sent.lock().unwrap().len(), 0);
    }

    fn noted(refusals: &[u8]) -> Refusals<u8> {
        let mut noted = Refusals::default();
        refusals.iter().for_each(|refusal| noted.note(*refusal));
        noted
    }

    proptest::proptest! {
        /// Noting two runs of refusals one after the other is noting the first, then the second.
        #[test]
        fn test_refusals_noted_in_two_runs_are_the_refusals_noted_in_one(
            earlier in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..4),
            later in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..4),
        ) {
            let together = noted(&[earlier.as_slice(), later.as_slice()].concat());
            proptest::prop_assert_eq!(noted(&earlier).then(noted(&later)), together);
        }
    }
}
