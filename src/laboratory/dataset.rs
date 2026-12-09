//! Loads archive series for studies, each with the fingerprint of exactly what was read, and builds a synthetic one
//! from the specification that generates it.

use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;

use crate::common::journal::RunId;
use crate::common::laboratory::dataset::{
    Contamination, Fingerprint, FingerprintRefusal, Leg, MinuteBars, PartitionRead, Symbols,
};
use crate::common::laboratory::synthetic::Specification;
use crate::common::laboratory::synthetic::generate::{GenerationRefusal, Market, Planted};
use crate::common::market::Symbol;
use crate::common::market::record::{BarInterval, Partition, PartitionRefusal};
use crate::common::market::trade_bars::TradeBar;
use crate::common::storage::{Key, Provider, TradesKey};
use crate::common::time::calendar::{TradingCalendar, TradingSession};
use crate::common::time::{SessionDate, SessionRange};
use crate::laboratory::Study;
use crate::storage::provenance::Provenance;
use crate::storage::{Bucket, BucketError, parquet, trade_bars};

/// Trade bars of leg `L` by session and the lineage of the partitions they came from.
#[derive(Debug)]
pub struct Dataset<L: Leg> {
    bars: BTreeMap<SessionDate, Partition<TradeBar>>,
    lineage: Lineage,
    leg: PhantomData<L>,
}

/// Where a dataset came from and the run that holds it.
#[derive(Debug)]
pub struct Lineage {
    origin: Origin,
    run: RunId,
}

/// The archive partitions a dataset read, or the specification, universe and sessions that generated it.
#[derive(Debug, Clone, PartialEq)]
pub enum Origin {
    Archive(Fingerprint),
    /// Nothing is stored, since these and the commit rebuild it.
    Synthetic {
        specification: Specification,
        universe: BTreeSet<Symbol>,
        sessions: Vec<TradingSession>,
    },
}

impl Lineage {
    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    /// The partitions read, `None` for a synthetic dataset, which read none.
    pub fn fingerprint(&self) -> Option<&Fingerprint> {
        match &self.origin {
            Origin::Archive(fingerprint) => Some(fingerprint),
            Origin::Synthetic { .. } => None,
        }
    }

    pub fn run(&self) -> RunId {
        self.run
    }
}

impl<L: Leg> Dataset<L> {
    pub fn bars(&self) -> &BTreeMap<SessionDate, Partition<TradeBar>> {
        &self.bars
    }

    pub fn lineage(&self) -> &Lineage {
        &self.lineage
    }

    pub fn fingerprint(&self) -> Option<&Fingerprint> {
        self.lineage.fingerprint()
    }
}

/// The one-minute trade bars `specification` generates for `universe` over `sessions`, held by `study`'s run, with
/// what it planted returned apart so a model reading the dataset cannot see it.
pub fn synthetic(
    study: &Study,
    specification: &Specification,
    universe: &BTreeSet<Symbol>,
    sessions: &[TradingSession],
) -> Result<(Dataset<MinuteBars>, Vec<Planted>), GenerationRefusal> {
    let (mut bars, mut planted) = (BTreeMap::new(), Vec::new());
    for session in Market::new(specification, universe, sessions)? {
        planted.extend_from_slice(session.planted());
        // A session that printed nothing has no partition, as an archive session with no rows has none.
        match Partition::try_from(session.trade_bars()) {
            Ok(partition) => {
                bars.insert(session.date(), partition);
            }
            Err(PartitionRefusal::Empty) => {}
        }
    }
    let dataset = Dataset {
        bars,
        lineage: Lineage {
            origin: Origin::Synthetic {
                specification: specification.clone(),
                universe: universe.clone(),
                sessions: sessions.to_vec(),
            },
            run: study.run_id(),
        },
        leg: PhantomData,
    };
    Ok((dataset, planted))
}

#[derive(Debug, thiserror::Error)]
pub enum DatasetError {
    #[error("{0}")]
    Window(FingerprintRefusal),
    /// The read could not be journaled, so it is not returned: a study holds only cataloged data.
    #[error("the read could not be journaled: {0}")]
    Journal(std::io::Error),
    #[error("{0}")]
    Bucket(BucketError),
    #[error("the partition for {session} did not decode: {refusal:?}")]
    Decode {
        session: SessionDate,
        refusal: parquet::DecodeRefusal,
    },
}

/// Trade bars of `symbols` on leg `L` for every trading session in `range`, each session from Massive where it holds
/// one and Alpaca otherwise, journaled to `study` before it is returned with the provider of each session and the
/// symbols kept in its fingerprint.
pub async fn trade_bars<L: Leg>(
    archive: &Bucket,
    calendar: &TradingCalendar,
    range: SessionRange,
    symbols: Symbols,
    study: &mut Study,
) -> Result<Dataset<L>, DatasetError> {
    let interval = L::LEG.interval();
    load(calendar, range, symbols.clone(), study, async |session| {
        let found = preferred(trade_keys(interval, session), async |provider, key| {
            read(archive, provider, key, session, trade_bars::decode).await
        })
        .await?;
        // Kept as each session decodes, so a subset never holds more than one whole session at once.
        Ok(found.map(|(partition, read)| (kept(partition, &symbols), read)))
    })
    .await
}

/// The rows of `partition` whose symbol `symbols` keeps, `None` when it keeps none of them.
fn kept(partition: Partition<TradeBar>, symbols: &Symbols) -> Option<Partition<TradeBar>> {
    match symbols {
        Symbols::Every => Some(partition),
        Symbols::Only(_) => Partition::try_from(
            partition
                .rows()
                .iter()
                .filter(|bar| symbols.keeps(bar.symbol()))
                .cloned()
                .collect::<Vec<_>>(),
        )
        .ok(),
    }
}

/// What `held` finds for the first of `candidates` it finds anything for, consulting none after that one; `None`
/// when it finds nothing for any.
async fn preferred<K, Found, Error>(
    candidates: impl IntoIterator<Item = (Provider, K)>,
    held: impl AsyncFn(Provider, K) -> Result<Option<Found>, Error>,
) -> Result<Option<Found>, Error> {
    for (provider, key) in candidates {
        if let Some(found) = held(provider, key).await? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// Each provider's trade-bar key at `interval` for `session`, in the order a session is preferred from; Massive's
/// sessions have had no writer since 2026-10-26, so a later session falls through to Alpaca.
fn trade_keys(interval: BarInterval, session: SessionDate) -> [(Provider, TradesKey); 2] {
    [Provider::Massive, Provider::Alpaca]
        .map(|provider| (provider, TradesKey::new(provider, interval, session)))
}

/// Leg `L`'s bars for every trading session in `range`, each read by `partition`, journaled to `study` before it is
/// returned.
async fn load<L: Leg>(
    calendar: &TradingCalendar,
    range: SessionRange,
    symbols: Symbols,
    study: &mut Study,
    partition: impl AsyncFn(
        SessionDate,
    ) -> Result<
        Option<(Option<Partition<TradeBar>>, PartitionRead)>,
        DatasetError,
    >,
) -> Result<Dataset<L>, DatasetError> {
    // Taken empty first, so the window is checked before any read and its missing sessions are the ones to read.
    let owed =
        Fingerprint::new(L::LEG, range, calendar, BTreeMap::new()).map_err(DatasetError::Window)?;
    let (mut bars, mut reads) = (BTreeMap::new(), BTreeMap::new());
    for session in owed.missing() {
        let Some((rows, read)) = partition(*session).await? else {
            continue;
        };
        if let Some(rows) = rows {
            bars.insert(*session, rows);
        }
        reads.insert(*session, read);
    }
    let fingerprint = Fingerprint::new(L::LEG, range, calendar, reads)
        .map_err(DatasetError::Window)?
        .keeping(symbols);
    study.read(&fingerprint).map_err(DatasetError::Journal)?;
    Ok(Dataset {
        bars,
        lineage: Lineage {
            origin: Origin::Archive(fingerprint),
            run: study.run_id(),
        },
        leg: PhantomData,
    })
}

/// `provider`'s partition under `key` with the version read, or `None` when it has none.
async fn read<K: Copy + Into<Key>, B>(
    archive: &Bucket,
    provider: Provider,
    key: K,
    session: SessionDate,
    decode: impl FnOnce(&K, Vec<u8>) -> Result<(Partition<B>, Provenance), parquet::DecodeRefusal>,
) -> Result<Option<(Partition<B>, PartitionRead)>, DatasetError> {
    let Some((body, tag)) = archive
        .get_tagged(&key.into())
        .await
        .map_err(DatasetError::Bucket)?
    else {
        return Ok(None);
    };
    let (rows, _) =
        decode(&key, body).map_err(|refusal| DatasetError::Decode { session, refusal })?;
    Ok(Some((rows, PartitionRead::new(provider, tag))))
}

/// Every session `fingerprint` read that now reads as another provider or version, or not at all, each looked up as
/// its loader would read it now.
pub async fn lineage(
    archive: &Bucket,
    fingerprint: &Fingerprint,
) -> Result<Vec<Contamination>, BucketError> {
    let mut current = BTreeMap::new();
    for session in fingerprint.partitions().keys() {
        let candidates: Vec<(Provider, Key)> = trade_keys(fingerprint.leg().interval(), *session)
            .map(|(provider, key)| (provider, key.into()))
            .into();
        let found = preferred(candidates, async |provider, key| {
            Ok::<_, BucketError>(
                archive
                    .tag(&key)
                    .await?
                    .map(|tag| PartitionRead::new(provider, tag)),
            )
        })
        .await?;
        if let Some(partition_read) = found {
            current.insert(*session, partition_read);
        }
    }
    Ok(fingerprint.contaminated(&current))
}

#[cfg(test)]
pub(crate) mod tests {
    use chrono::{DateTime, NaiveDate, Utc};

    use super::*;
    use crate::common::journal::{Observation, ReadLine, read};
    use crate::common::laboratory::dataset::{DailyBars, DatasetLeg};
    use crate::common::laboratory::estimate::{Estimate, summarize};
    use crate::common::laboratory::experiment::{Label, Outputs, Parameters};
    use crate::common::laboratory::series::Series;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::record::BarInterval;
    use crate::common::market::trade_bars::{HighLow, OpenClose, TradeBar, TradeSums};
    use crate::common::market::{DollarVolume, Price, Shares, StampedPrice, Symbol, TradeCount};
    use crate::common::storage::{EntityTag, Host, JournalKey};
    use crate::common::time::calendar::TradingSession;
    use crate::ingest::alpaca::Alpaca;
    use crate::laboratory::source::Source;

    pub(crate) fn session(day: i64) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap()).plus_calendar_days(day)
    }

    /// Sessions 0 to 3, each trading 09:30 to 16:00 Eastern.
    pub(crate) fn calendar() -> TradingCalendar {
        let (open, close) = (
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        TradingCalendar::new(
            (0..4)
                .map(|day| TradingSession::new(session(day), open, close).unwrap())
                .collect(),
            SessionRange::new(session(0), session(3)).unwrap(),
        )
        .unwrap()
    }

    /// AAPL's trade bar at `timestamp`, opening at its start and closing a second before its end, over 100 shares.
    fn trade_bar(interval: BarInterval, timestamp: DateTime<Utc>, prices: [f64; 4]) -> TradeBar {
        symbol_bar("AAPL", interval, timestamp, prices)
    }

    /// `symbol`'s trade bar at `timestamp`, as `trade_bar` builds AAPL's.
    fn symbol_bar(
        symbol: &str,
        interval: BarInterval,
        timestamp: DateTime<Utc>,
        [open, high, low, close]: [f64; 4],
    ) -> TradeBar {
        let price = |dollars: f64| Price::from_dollars(dollars).unwrap();
        let ends = interval.ends(timestamp);
        let opened = match interval {
            BarInterval::OneMinute | BarInterval::FiveMinute => timestamp,
            BarInterval::OneDay => ends - chrono::TimeDelta::minutes(390),
        };
        let shares = Shares::from_float(100.0).unwrap();
        TradeBar::new(
            Symbol::new(symbol).unwrap(),
            interval,
            timestamp,
            TradeSums::new(
                TradeTotals::new(
                    TradeCount::new(1),
                    shares,
                    DollarVolume::of(price(close), shares),
                ),
                Some(
                    OpenClose::new(
                        StampedPrice::new(opened, price(open)),
                        StampedPrice::new(ends - chrono::TimeDelta::seconds(1), price(close)),
                    )
                    .unwrap(),
                ),
                Some(HighLow::new(price(high), price(low)).unwrap()),
            ),
        )
        .unwrap()
    }

    /// `dataset`'s sessions read as minute bars, each session two AAPL bars an hour before the close, opening at $10.
    pub(crate) fn minute_dataset(run: RunId) -> Dataset<MinuteBars> {
        let mut dataset = dataset_of::<MinuteBars>(run);
        dataset.bars = dataset
            .bars
            .into_keys()
            .map(|day| {
                let minutes = [60, 59].map(|before| {
                    trade_bar(
                        BarInterval::OneMinute,
                        day.regular_close() - chrono::TimeDelta::minutes(before),
                        [10.0; 4],
                    )
                });
                (day, Partition::try_from(minutes.to_vec()).unwrap())
            })
            .collect();
        dataset
    }

    /// Sessions 0, 1 and 3 read by `run` with one, two and three daily bars, and session 2 missing.
    pub(crate) fn dataset(run: RunId) -> Dataset<DailyBars> {
        dataset_of(run)
    }

    /// `dataset`'s bars and reads, fingerprinted as leg `L`.
    fn dataset_of<L: Leg>(run: RunId) -> Dataset<L> {
        let calendar = calendar();
        let bars = |day: i64, count: usize| {
            let bar = trade_bar(
                BarInterval::OneDay,
                session(day).regular_close(),
                [10.0, 12.0, 9.5, 11.0],
            );
            (session(day), Partition::try_from(vec![bar; count]).unwrap())
        };
        let read = [0, 1, 3]
            .map(|day| {
                (
                    session(day),
                    PartitionRead::new(
                        Provider::Massive,
                        EntityTag::new(&format!("\"tag-{day}\"")),
                    ),
                )
            })
            .into();
        Dataset {
            bars: [bars(0, 1), bars(1, 2), bars(3, 3)].into(),
            lineage: Lineage {
                origin: Origin::Archive(
                    Fingerprint::new(
                        L::LEG,
                        SessionRange::new(session(0), session(3)).unwrap(),
                        &calendar,
                        read,
                    )
                    .unwrap(),
                ),
                run,
            },
            leg: PhantomData,
        }
    }

    /// Sessions `first` to `last` on consecutive days, each trading 09:30 to 16:00 Eastern.
    pub(crate) fn calendar_between(first: i64, last: i64) -> TradingCalendar {
        let (open, close) = (
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        );
        TradingCalendar::new(
            (first..=last)
                .map(|day| TradingSession::new(session(day), open, close).unwrap())
                .collect(),
            SessionRange::new(session(first), session(last)).unwrap(),
        )
        .unwrap()
    }

    /// Daily bars from session `first` on, read by `run`, one per symbol and session, each bar's open, high, low and
    /// close all at that session's entry of the symbol's closes.
    pub(crate) fn daily_dataset(
        run: RunId,
        first: i64,
        closes: &[(&str, Vec<f64>)],
    ) -> Dataset<DailyBars> {
        let sessions = closes[0].1.len() as i64;
        let last = first + sessions - 1;
        let bars = (first..=last)
            .map(|day| {
                let rows: Vec<TradeBar> = closes
                    .iter()
                    .map(|(symbol, closes)| {
                        let close = closes[(day - first) as usize];
                        symbol_bar(
                            symbol,
                            BarInterval::OneDay,
                            session(day).regular_close(),
                            [close; 4],
                        )
                    })
                    .collect();
                (session(day), Partition::try_from(rows).unwrap())
            })
            .collect();
        let read = (first..=last)
            .map(|day| {
                (
                    session(day),
                    PartitionRead::new(
                        Provider::Massive,
                        EntityTag::new(&format!("\"tag-{day}\"")),
                    ),
                )
            })
            .collect();
        Dataset {
            bars,
            lineage: Lineage {
                origin: Origin::Archive(
                    Fingerprint::new(
                        DatasetLeg::DailyTradeBars,
                        SessionRange::new(session(first), session(last)).unwrap(),
                        &calendar_between(first, last),
                        read,
                    )
                    .unwrap(),
                ),
                run,
            },
            leg: PhantomData,
        }
    }

    /// A session reads from Massive when both hold it, falls back to Alpaca when only Alpaca does, and is missing when
    /// neither does; no provider after the one found is consulted.
    #[tokio::test]
    async fn test_a_session_reads_from_the_first_provider_holding_it() {
        let candidates = [(Provider::Massive, "massive"), (Provider::Alpaca, "alpaca")];
        for (held, expected, consulted) in [
            (
                &["massive", "alpaca"][..],
                Some((Provider::Massive, "massive")),
                &["massive"][..],
            ),
            (
                &["alpaca"][..],
                Some((Provider::Alpaca, "alpaca")),
                &["massive", "alpaca"][..],
            ),
            (&[][..], None, &["massive", "alpaca"][..]),
        ] {
            let asked = std::sync::Mutex::new(Vec::new());
            let found = preferred(candidates, async |provider, key| {
                asked.lock().unwrap().push(key);
                Ok::<_, ()>(held.contains(&key).then_some((provider, key)))
            })
            .await
            .unwrap();
            assert_eq!(found, expected, "{held:?}");
            assert_eq!(*asked.lock().unwrap(), consulted, "{held:?}");
        }
    }

    /// A subset keeps only its symbols' rows, and a partition holding none of them keeps nothing.
    #[test]
    fn test_a_partition_keeps_only_the_symbols_named() {
        let at = session(0).regular_close();
        let partition = Partition::try_from(
            ["AAPL", "MSFT", "AAPL"]
                .map(|symbol| symbol_bar(symbol, BarInterval::OneDay, at, [10.0; 4]))
                .to_vec(),
        )
        .unwrap();
        let only = |symbols: &[&str]| {
            Symbols::only(
                symbols
                    .iter()
                    .map(|symbol| Symbol::new(symbol).unwrap())
                    .collect(),
            )
            .unwrap()
        };
        let symbols_of = |kept: Option<Partition<TradeBar>>| -> Option<Vec<String>> {
            kept.map(|partition| {
                partition
                    .rows()
                    .iter()
                    .map(|bar| bar.symbol().to_string())
                    .collect()
            })
        };
        assert_eq!(
            symbols_of(kept(partition.clone(), &Symbols::Every)),
            Some(vec!["AAPL".into(), "MSFT".into(), "AAPL".into()])
        );
        assert_eq!(
            symbols_of(kept(partition.clone(), &only(&["MSFT"]))),
            Some(vec!["MSFT".into()])
        );
        assert_eq!(symbols_of(kept(partition, &only(&["IBM"]))), None);
    }

    /// A session whose partition kept no symbol is still read, so it is neither missing nor given bars, and the
    /// fingerprint journaled names the symbols kept.
    #[tokio::test]
    async fn test_a_session_keeping_no_symbol_is_read_without_bars() {
        let directory = std::env::temp_dir().join(format!("fund-study-{}", uuid::Uuid::new_v4()));
        let mut study = Study::open(
            Label::new("subset").unwrap(),
            &directory,
            Source::new("test.rs", ""),
        )
        .unwrap();
        let symbols = Symbols::only([Symbol::new("AAPL").unwrap()].into()).unwrap();
        let dataset = load::<DailyBars>(
            &calendar(),
            SessionRange::new(session(0), session(2)).unwrap(),
            symbols.clone(),
            &mut study,
            async |day| {
                let read = PartitionRead::new(Provider::Massive, EntityTag::new("\"tag\""));
                let bar = trade_bar(BarInterval::OneDay, day.regular_close(), [10.0; 4]);
                Ok(match day == session(0) {
                    true => Some((Some(Partition::try_from(vec![bar]).unwrap()), read)),
                    false if day == session(1) => Some((None, read)),
                    false => None,
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(
            dataset.bars().keys().copied().collect::<Vec<_>>(),
            [session(0)]
        );
        assert_eq!(
            dataset
                .fingerprint()
                .unwrap()
                .partitions()
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [session(0), session(1)]
        );
        assert_eq!(dataset.fingerprint().unwrap().missing(), [session(2)]);
        assert_eq!(dataset.fingerprint().unwrap().symbols(), &symbols);
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A study's reads and experiments land in its journal in order, name exactly the data read, and survive the
    /// parquet encoding the profile bucket stores.
    #[test]
    fn test_a_study_catalogs_what_it_read_and_ran() {
        let directory = std::env::temp_dir().join(format!("fund-study-{}", uuid::Uuid::new_v4()));
        let mut study = Study::open(
            Label::new("bar counts").unwrap(),
            &directory,
            Source::new("test.rs", ""),
        )
        .unwrap();
        let dataset = dataset(study.run_id());
        study.read(dataset.fingerprint().unwrap()).unwrap();
        let series = Series::new([
            (session(0), Some(1.0)),
            (session(1), Some(2.0)),
            (session(3), Some(3.0)),
        ])
        .unwrap();
        let estimate = Estimate::from_summary(summarize(&series)).unwrap();
        for variant in ["all", "none"] {
            study
                .experiment(
                    Parameters::new([("variant", variant)]).unwrap(),
                    &[dataset.lineage()],
                    Outputs::default()
                        .estimate("bars per session", estimate)
                        .unwrap()
                        .metric("sessions", 3.0)
                        .unwrap(),
                )
                .unwrap();
        }
        let file = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "jsonl")
            })
            .unwrap();
        let lines = read(&std::fs::read_to_string(&file).unwrap());
        let observations: Vec<Observation> = lines
            .iter()
            .map(|line| match line {
                ReadLine::Read(read) => read.record().observation().clone(),
                ReadLine::Unreadable { line, cause, .. } => panic!("line {line}: {cause:?}"),
            })
            .collect();
        assert_eq!(
            observations
                .iter()
                .map(Observation::event_type)
                .collect::<Vec<_>>(),
            ["dataset_read", "experiment_ran", "experiment_ran"]
        );
        let (first, second) = match (&observations[1], &observations[2]) {
            (Observation::ExperimentRan(first), Observation::ExperimentRan(second)) => {
                (first, second)
            }
            other => panic!("{other:?}"),
        };
        assert_eq!(
            first.fingerprints(),
            [dataset.fingerprint().unwrap().clone()]
        );
        assert_eq!(first.parameters().settings()["variant"], "all");
        assert_eq!(first.estimates()["bars per session"], estimate);
        assert!(!first.machine().hostname().is_empty());
        assert_eq!(
            (
                first.machine().architecture(),
                first.machine().operating_system()
            ),
            (std::env::consts::ARCH, std::env::consts::OS)
        );
        assert!(first.since_opened() <= second.since_opened());
        let session = match &lines[0] {
            ReadLine::Read(read) => read.session(),
            ReadLine::Unreadable { .. } => {
                unreachable!("every line read above")
            }
        };
        let key = JournalKey::new(Host::Researcher, session);
        let encoded = crate::storage::journal::encode(&key, &lines).unwrap();
        assert_eq!(
            crate::storage::journal::decode(&key, encoded).unwrap(),
            lines
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A dataset another run read carries no `dataset_read` in this run's journal, so it is refused rather than
    /// recorded as this run's input.
    #[test]
    fn test_an_experiment_refuses_a_dataset_another_run_read() {
        let directory = std::env::temp_dir().join(format!("fund-study-{}", uuid::Uuid::new_v4()));
        let mut study = Study::open(
            Label::new("bar counts").unwrap(),
            &directory,
            Source::new("test.rs", ""),
        )
        .unwrap();
        let elsewhere = RunId::new(uuid::Uuid::new_v4());
        assert!(matches!(
            study.experiment(Parameters::default(), &[dataset(elsewhere).lineage()], Outputs::default()),
            Err(crate::laboratory::StudyError::ReadByAnotherRun { run }) if run == elsewhere
        ));
        assert!(!directory.read_dir().unwrap().any(|entry| {
            entry
                .unwrap()
                .path()
                .extension()
                .is_some_and(|extension| extension == "jsonl")
        }));
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// Read-only: minute trade bars over 2026-10-05 to 10-13 from the production archive, under secretspec. Each session
    /// read comes from Massive exactly when Massive holds it, and every other trading session is named missing.
    #[tokio::test]
    #[ignore = "reads the live archive and the Alpaca calendar; run deliberately under secretspec"]
    async fn live_trade_bars_read_each_session_from_its_preferred_provider() {
        let configuration = aws_config::load_from_env().await;
        let archive = Bucket::archive(&configuration).unwrap();
        let alpaca = Alpaca::from_environment(reqwest::Client::new()).unwrap();
        let session =
            |month, day| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, month, day).unwrap());
        let range = SessionRange::new(session(10, 5), session(10, 13)).unwrap();
        let calendar = alpaca.calendar(range).await.unwrap();
        let directory = std::env::temp_dir().join(format!("fund-study-{}", uuid::Uuid::new_v4()));
        let mut study = Study::open(
            Label::new("live trade bar check").unwrap(),
            &directory,
            Source::new("test.rs", ""),
        )
        .unwrap();
        let dataset =
            trade_bars::<MinuteBars>(&archive, &calendar, range, Symbols::Every, &mut study)
                .await
                .unwrap();
        let fingerprint = dataset.fingerprint().unwrap();
        assert!(!fingerprint.partitions().is_empty(), "{fingerprint:?}");
        let mut sessions: Vec<SessionDate> = fingerprint.partitions().keys().copied().collect();
        sessions.extend(fingerprint.missing());
        sessions.sort();
        assert_eq!(sessions, calendar.trading_days_in_range(range));
        for (session, read) in fingerprint.partitions() {
            let [(_, massive), (_, alpaca)] = trade_keys(BarInterval::OneMinute, *session);
            let held = archive.tag(&Key::from(massive)).await.unwrap().is_some();
            let expected = if held {
                Provider::Massive
            } else {
                Provider::Alpaca
            };
            assert_eq!(read.provider(), expected, "{session}");
            if !held {
                assert!(
                    archive.tag(&Key::from(alpaca)).await.unwrap().is_some(),
                    "{session}"
                );
            }
            let rows = dataset.bars()[session].rows().len();
            assert!(rows > 100_000, "{session}: {rows} minute trade bars");
            eprintln!("{session} {} {rows}", read.provider());
        }
        for session in fingerprint.missing() {
            for (provider, key) in trade_keys(BarInterval::OneMinute, *session) {
                let tag = archive.tag(&Key::from(key)).await.unwrap();
                assert_eq!(tag, None, "{session} is missing but {provider} holds it");
            }
        }
        eprintln!("missing {:?}", fingerprint.missing());
        assert_eq!(lineage(&archive, fingerprint).await.unwrap(), []);
        std::fs::remove_dir_all(&directory).unwrap();
    }
}
