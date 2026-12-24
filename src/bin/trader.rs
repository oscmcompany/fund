//! Trades one session on the Alpaca account its parameters state: streams the SIP into a fold opened on the archive's
//! bars and decides on its reads and each built decision bar until the close. Exits 0 at the close or with no session,
//! every record shipped; 1 when it halted, stopped or did not ship; 2 unstarted.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::MissedTickBehavior;
use tracing::Instrument;

use fund::broker::{AlpacaAccount, Broker, BrokerError};
use fund::common::book::{Book, Fill, ValuationRefusal};
use fund::common::capital::{
    Attribution, BooksRefusal, CapitalFlowsRead, EquityObserved, Inception, JournaledBooks, Ledger,
    LedgerFolded, LedgerRefused, LedgerRow,
};
use fund::common::cost::lineage::{Chain, CostRule};
use fund::common::cost::model::CostOpenRefusal;
use fund::common::cost::refit::RefitRefusal;
use fund::common::couplings::{CouplingsFit, CouplingsRule, CouplingsSource};
use fund::common::drift::{DriftFollowReading, DriftFollowed, DriftFollower, DriftModel, drift};
use fund::common::energy::IndexSharpe;
use fund::common::fold::arrival::{
    ArrivalBounds, ArrivalLag, fold_prior_arrival_lag, prior_sessions, session_arrival_lag,
};
use fund::common::fold::context::{ContextRefusal, DailyLookback, SessionContext};
use fund::common::fold::market::MarketSet;
use fund::common::fold::timing::PointInTime;
use fund::common::fold::{EventFold, Members, OpenRefusal};
use fund::common::journal::{NamesWatched, Observation, ReadLine, SessionLines, SessionOpened};
use fund::common::laboratory::experiment::SourceDigest;
use fund::common::laboratory::risk_free::{AnnualYield, MAXIMUM_YIELD_AGE_DAYS, daily_rates};
use fund::common::laboratory::series::Series;
use fund::common::laboratory::sharpe::{
    INDEX, INDEX_PROVIDERS, IndexReadRefusal, index_bars, index_files, index_sessions,
};
use fund::common::learning::boosting::ensemble::Booster;
use fund::common::learning::registry::{Model, ModelRefusal};
use fund::common::learning::ridge::Ridge;
use fund::common::market::quote_conditions::{LettersRefusal, QuoteLetters};
use fund::common::market::ranking::{Admission, RankingRefusal, rank_session};
use fund::common::market::record::BarInterval;
use fund::common::market::state::MarketState;
use fund::common::market::ticks::RefusedCasts;
use fund::common::market::trade_bars::TradeBar;
use fund::common::market::{DollarVolume, Price, Symbol};
use fund::common::monoid::Tally;
use fund::common::order::MarkoutRead;
use fund::common::performance::{
    IndexSharpeRead, IndexSharpeReading, IndexUnread, LedgerAccount, LiveRecordRead,
    LiveRecordReading, LiveRecordUnread, RiskFreeRefusal, TradedListingUnread,
    TradedSessionsCompared, index_returns_over, index_sharpe, index_window, recorded,
    traded_sessions,
};
use fund::common::playbook::{
    ForecastFold, OpenedModel, PlayRefusal, Playbook, PlaybookRead, PlaybookRefusal, Played,
    ScorerKind,
};
use fund::common::standing::{HaltCause, SessionClosed, SessionEnding};
use fund::common::storage::{
    ConfigurationKey, Host, JournalKey, Key, ModelFile, ObjectKey, Provider, ReferenceKey,
    ReferenceTable, SeriesPrefix, Service, TradesKey,
};
use fund::common::strategy::{Decide, Paper};
use fund::common::time::calendar::TradingCalendar;
use fund::common::time::{SessionDate, SessionRange};
use fund::common::viability::{CoverageRead, CoverageSource, LossAttributed};
use fund::execution::CachedTradability;
use fund::ingest::alpaca::Alpaca;
use fund::ingest::massive::Massive;
use fund::ingest::{FetchError, Fetched, VariableRefusal};
use fund::journal::Journal;
use fund::laboratory::risk_free::keep_response;
use fund::records::{
    RefusedToStart, SessionJournalRefusal, operator_sessions, resolved, session_journal,
    ship_logged, shipped_journal, shipped_sessions, start,
};
use fund::storage::reference::{
    ReferenceRefusal, SnapshotError, decode_details_snapshot, latest_conditions,
    latest_quote_conditions, latest_snapshot,
};
use fund::storage::{Bucket, BucketError, parquet, trade_bars};
use fund::trader::cost::{
    CostChosen, CostFollowRefusal, follow_derived, follow_lineage, journal_refused, refit_and_write,
};
use fund::trader::couplings::{
    calendar_reach, fit_at_boot, index_file, journaled_fit, listed_bar_sessions,
};
use fund::trader::live::{
    Decoder, GapFilled, LiveFold, Streamed, StreamedTape, Undecoded, crosses_warning, mounting,
    send_events,
};
use fund::trader::parameters::Parameters;
use fund::trader::{
    Carried, DecisionInterval, Session, SessionError, Standing, carried, coverage_from_fills,
    last_closes, resumed, warm,
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

const SERVICE: &str = "trader";
/// Calendar days read back for the daily lookback's sessions and the previous session, past holidays and weekends.
const CALENDAR_DAYS_BACK: i64 = 120;
/// Most recent prior sessions whose journaled arrival lag derives today's reorder window and stale bound.
const ARRIVAL_LAG_LOOKBACK_SESSIONS: usize = 20;
/// Most recent prior sessions scanned at boot for cross-session drift; covers 24 five-session weeks past `QUOTED_BLOCKS`.
const DRIFT_LOOKBACK_SESSIONS: usize = 120;
/// Monotonic startup time budget for boot drift journal reads so historical I/O never stalls opening the quote stream.
const DRIFT_BOOT_BUDGET: Duration = Duration::from_secs(10);
/// How long past the close a run waits for the last minutes to be built before it reads the book regardless.
const CLOSE_GRACE: TimeDelta = TimeDelta::minutes(5);
const TICK: Duration = Duration::from_secs(1);
/// How long after the quote stream stops or refuses it is opened again.
const RECONNECT_WAIT: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> ExitCode {
    let today = SessionDate::at(Utc::now());
    let service = Service::new(SERVICE).expect("the service name is one path segment");
    let parameters = Parameters::from_environment();
    let started = start(service.clone(), today);
    let span = started.span();
    async move {
        let (parameters, configuration) = match resolved(parameters) {
            Ok(resolved) => resolved,
            Err(refused) => return refused.into(),
        };
        // Held until the process exits, so two traders never send orders against one account.
        let (mut journal, _lock) = match started.open(parameters.journal_directory(), configuration)
        {
            Ok(opened) => opened,
            Err(refused) => return refused.into(),
        };
        // From here every exit runs through the closing step below, so the journal always holds the session's end.
        let sdk_configuration = aws_config::load_from_env().await;
        let profile = Bucket::profile(&sdk_configuration);
        let archive = Bucket::archive(&sdk_configuration);
        let mut refit_refused = None;
        let mut books_refused = None;
        let traded = match (&profile, &archive) {
            (Ok(profile), Ok(archive)) => {
                trade(
                    &parameters,
                    profile,
                    archive,
                    &mut journal,
                    today,
                    &mut refit_refused,
                    &mut books_refused,
                )
                .await
            }
            (Err(refusal), _) | (_, Err(refusal)) => Err(Stopped::BeforeTheOpen(
                StartRefusal::Bucket(refusal.clone()),
            )),
        };
        let closed = SessionClosed::new(today, ending(&traded));
        let journaled = journal.append(Utc::now(), Observation::SessionClosed(closed));
        let outcome = match traded {
            Ok(Ran::NoSession) => {
                tracing::info!(%today, "No session today");
                ExitCode::SUCCESS
            }
            Ok(Ran::ToTheClose) => {
                tracing::info!("Session ran to the close");
                ExitCode::SUCCESS
            }
            Ok(Ran::Halted(cause)) => {
                tracing::error!(?cause, "Session halted");
                ExitCode::FAILURE
            }
            Ok(Ran::HeldAtTheClose { positions }) => {
                tracing::error!(positions, "Positions held at the close");
                ExitCode::FAILURE
            }
            Err(Stopped::BeforeTheOpen(refusal)) => {
                tracing::error!(%refusal, "Session did not start");
                RefusedToStart.into()
            }
            Err(Stopped::Trading(refusal)) => {
                tracing::error!(%refusal, "Session stopped");
                ExitCode::FAILURE
            }
        };
        // A refused refit or unkept books were journaled and logged when they happened, and fail a run that otherwise
        // succeeded, which raises the host's alarm.
        let refused = refit_refused.is_some() || books_refused.is_some();
        let outcome = match (refused, outcome == ExitCode::SUCCESS) {
            (true, true) => ExitCode::FAILURE,
            (true, false) | (false, true | false) => outcome,
        };
        let outcome = match journaled {
            Ok(()) => outcome,
            Err(error) => {
                tracing::error!(%error, "Session close was not journaled");
                if outcome == ExitCode::SUCCESS {
                    ExitCode::FAILURE
                } else {
                    outcome
                }
            }
        };
        let profile = match profile {
            Ok(profile) => profile,
            // The refusal was logged as the reason the session did not start.
            Err(_) => return outcome,
        };
        let all_shipped = ship_logged(
            &profile,
            Host::Trader,
            &service,
            parameters.journal_directory(),
            parameters.log_directory(),
        )
        .await;
        match (outcome == ExitCode::SUCCESS, all_shipped) {
            (true, false) => ExitCode::FAILURE,
            (true, true) | (false, true | false) => outcome,
        }
    }
    .instrument(span)
    .await
}

/// How a session ended without error.
enum Ran {
    NoSession,
    /// Ran to the close and the account held nothing there.
    ToTheClose,
    Halted(HaltCause),
    /// Ran to the close but the account still held positions, as when unread minutes kept the session from going flat.
    HeldAtTheClose {
        positions: usize,
    },
}

/// Why a session stopped, before any order could be sent or after.
enum Stopped {
    BeforeTheOpen(StartRefusal),
    Trading(TradingStop),
}

/// Why a session did not start, kept as the refused step's own cause.
#[derive(Debug, thiserror::Error)]
enum StartRefusal {
    #[error("the archive client refused: {0}")]
    Bucket(VariableRefusal),
    #[error("the Alpaca client refused: {0}")]
    Alpaca(VariableRefusal),
    #[error("the playbook was not read: {0}")]
    PlaybookUnread(BucketError),
    #[error("no playbook is uploaded at {}", .key.path())]
    PlaybookAbsent { key: ConfigurationKey },
    #[error("the playbook is not UTF-8 text: {0}")]
    PlaybookNotText(std::string::FromUtf8Error),
    #[error("the playbook was refused: {0}")]
    Playbook(PlaybookRefusal),
    #[error("the model {} was not read: {error}", .key.path())]
    ModelUnread {
        key: ConfigurationKey,
        error: BucketError,
    },
    #[error("no model is uploaded at {}", .key.path())]
    ModelAbsent { key: ConfigurationKey },
    #[error("the model was refused: {0}")]
    Model(ModelRefusal),
    #[error("the playbook could not be played: {0}")]
    Play(PlayRefusal),
    #[error("the cost model was not read: {0}")]
    CostUnread(BucketError),
    #[error("no cost model is uploaded at {}", .key.path())]
    CostAbsent { key: ConfigurationKey },
    #[error("the cost model was refused: {0}")]
    Cost(CostOpenRefusal),
    #[error(transparent)]
    CostFollow(#[from] CostFollowRefusal),
    #[error("the calendar was not read: {0}")]
    Calendar(FetchError),
    #[error("the session closed at {close}")]
    AfterClose { close: DateTime<Utc> },
    #[error("the conditions were not read: {0}")]
    Conditions(SnapshotError),
    #[error("the quote conditions were not read: {0}")]
    QuoteConditions(SnapshotError),
    #[error("the quote conditions do not place every letter: {0}")]
    QuoteLetters(LettersRefusal),
    #[error("{0}")]
    Daily(DailyRefusal),
    #[error("the fold was not opened: {0}")]
    Fold(OpenRefusal),
    #[error("the book was not read: {0}")]
    Book(BrokerError),
    #[error("the session's fills were not read: {0}")]
    Fills(BrokerError),
    #[error("the session's fills moved from {before} to {after} while the book was read")]
    FillsMoved { before: usize, after: usize },
    #[error("{0}")]
    PreviousSession(PreviousRefusal),
    #[error("the opening was not valued: {0}")]
    Opening(ValuationRefusal),
    #[error("the journal refused a write: {0}")]
    Journal(io::Error),
}

/// Why the previous session's bars did not warm the state.
#[derive(Debug, thiserror::Error)]
enum PreviousRefusal {
    #[error("no trading day in the {CALENDAR_DAYS_BACK} days before {today}")]
    NoTradingDay { today: SessionDate },
    #[error("the previous session was not read: {0}")]
    Bucket(BucketError),
    #[error("{} is not archived", Key::from(*.key).path())]
    NotArchived { key: TradesKey },
    #[error("{} not decoded: {refusal}", Key::from(*.key).path())]
    Decode {
        key: TradesKey,
        refusal: parquet::DecodeRefusal,
    },
}

/// Why the archive's daily bars did not open the session's fold.
#[derive(Debug, thiserror::Error)]
enum DailyRefusal {
    #[error("a daily file was not read: {0}")]
    Bucket(BucketError),
    #[error("{} not decoded: {refusal}", Key::from(*.key).path())]
    Decode {
        key: TradesKey,
        refusal: parquet::DecodeRefusal,
    },
    #[error("no security details snapshot before {today}")]
    NoDetails { today: SessionDate },
    #[error("{} vanished", Key::from(*.key).path())]
    DetailsVanished { key: ReferenceKey },
    #[error("the security details did not read: {0:?}")]
    Details(ReferenceRefusal),
    #[error("the ranking was refused: {0}")]
    Ranking(RankingRefusal),
    #[error("a context was refused: {0}")]
    Context(ContextRefusal),
}

/// Why a session that had opened stopped trading.
#[derive(Debug, thiserror::Error)]
enum TradingStop {
    #[error("{0}")]
    Session(SessionError),
    #[error("the book was not read at the close: {0}")]
    Book(BrokerError),
    #[error("the host sent the run its terminate signal")]
    Terminated,
}

/// How a session ended, as journaled; a halt's cause is journaled when it happens, and a stop's reason is logged.
fn ending(traded: &Result<Ran, Stopped>) -> SessionEnding {
    match traded {
        Ok(Ran::NoSession) => SessionEnding::NoSession,
        Ok(Ran::ToTheClose) => SessionEnding::ToTheClose,
        Ok(Ran::Halted(_)) => SessionEnding::Halted,
        Ok(Ran::HeldAtTheClose { positions }) => SessionEnding::HeldAtTheClose {
            positions: *positions,
        },
        Err(Stopped::BeforeTheOpen(_)) => SessionEnding::StoppedBeforeTheOpen,
        Err(Stopped::Trading(_)) => SessionEnding::StoppedTrading,
    }
}

/// Reads the profile's uploaded playbook and the cost model its rule chooses, and journals both, so the session's
/// records name the playbook it traded under and a replay opens the same cost model version.
async fn read_playbook(
    profile: &Bucket,
    journal: &mut Journal,
) -> Result<(Playbook, CostChosen), StartRefusal> {
    let key = ConfigurationKey::Playbook;
    let bytes = match profile.get(&key).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Err(StartRefusal::PlaybookAbsent { key }),
        Err(error) => return Err(StartRefusal::PlaybookUnread(error)),
    };
    let contents = String::from_utf8(bytes).map_err(StartRefusal::PlaybookNotText)?;
    let playbook = Playbook::parse(&contents).map_err(StartRefusal::Playbook)?;
    let chosen = match playbook.cost() {
        CostRule::Pinned(pin) => {
            let key = ConfigurationKey::CostModel(pin.key().clone());
            let bytes = match profile.get(&key).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => return Err(StartRefusal::CostAbsent { key }),
                Err(error) => return Err(StartRefusal::CostUnread(error)),
            };
            CostChosen::open_pinned(pin.clone(), &bytes).map_err(StartRefusal::Cost)?
        }
        CostRule::Lineage { root } => {
            CostChosen::lineage(follow_lineage(profile, journal, root).await?)
        }
        CostRule::Derived { name } => {
            CostChosen::lineage(follow_derived(profile, journal, name).await?)
        }
    };
    let followed = chosen.record();
    let version = followed.chosen().key().version().get();
    let length = followed.length().get();
    match followed.chain() {
        Chain::Pinned => tracing::info!(version, length, "Cost model pinned"),
        Chain::Lineage {
            refusals,
            unreached,
        } => match refusals.as_slice() {
            [] => tracing::info!(version, length, unreached, "Cost model followed"),
            [..] => tracing::warn!(
                version,
                length,
                ?refusals,
                unreached,
                "Cost model followed past refused versions"
            ),
        },
    }
    journal
        .append(
            Utc::now(),
            Observation::PlaybookRead(PlaybookRead::new(contents)),
        )
        .map_err(StartRefusal::Journal)?;
    journal
        .append(
            Utc::now(),
            Observation::CostModelFollowed(Box::new(followed)),
        )
        .map_err(StartRefusal::Journal)?;
    Ok((playbook, chosen))
}

/// Reads and opens each model the playbook pins and an entry reads, by the family the entry names.
async fn read_models(
    profile: &Bucket,
    playbook: &Playbook,
) -> Result<BTreeMap<fund::common::learning::registry::ModelName, OpenedModel>, StartRefusal> {
    let scorers = playbook.scorers();
    let mut opened = BTreeMap::new();
    for pin in playbook.models() {
        let Some(scorer) = scorers.get(pin.key().name()) else {
            continue;
        };
        let read = async |file| {
            let key = ConfigurationKey::Model {
                key: pin.key().clone(),
                file,
            };
            match profile.get(&key).await {
                Ok(Some(bytes)) => Ok(bytes),
                Ok(None) => Err(StartRefusal::ModelAbsent { key }),
                Err(error) => Err(StartRefusal::ModelUnread { key, error }),
            }
        };
        let manifest = read(ModelFile::Manifest).await?;
        let weights = read(ModelFile::Weights).await?;
        let model = match scorer {
            ScorerKind::Ridge => {
                Model::<Ridge>::open_as_stored(pin, &manifest, &weights).map(OpenedModel::Ridge)
            }
            ScorerKind::Booster => {
                Model::<Booster>::open_as_stored(pin, &manifest, &weights).map(OpenedModel::Booster)
            }
        }
        .map_err(StartRefusal::Model)?;
        opened.insert(pin.key().name().clone(), model);
    }
    Ok(opened)
}

/// The session's fold at `point_in_time` under `settings`: its traded names those of the `configured` universe the
/// archive's daily bars rank, each with its context, the market set the same ranking selects, and every other name of
/// `symbols` watched for its quote, so a name held or filled outside the universe is priced for its exit, never read.
async fn open_fold(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    configured: &BTreeSet<Symbol>,
    symbols: &BTreeSet<Symbol>,
    point_in_time: PointInTime,
    forecast_fold: ForecastFold,
) -> Result<EventFold, StartRefusal> {
    let daily = StartRefusal::Daily;
    let lookback = DailyLookback::before(calendar, today);
    let mut bars: Vec<TradeBar> = Vec::new();
    let mut absent = 0_usize;
    for day in lookback.days() {
        let key = TradesKey::new(Provider::Alpaca, BarInterval::OneDay, *day);
        match archive
            .get(&Key::from(key))
            .await
            .map_err(|error| daily(DailyRefusal::Bucket(error)))?
        {
            Some(bytes) => match trade_bars::decode(&key, bytes) {
                Ok((decoded, _)) => bars.extend(decoded.into_rows()),
                Err(refusal) => return Err(daily(DailyRefusal::Decode { key, refusal })),
            },
            None => absent += 1,
        }
    }
    if absent > 0 {
        tracing::warn!(absent, "Daily bars absent from the lookback");
    }
    let details_key = latest_snapshot(
        archive,
        Provider::Massive,
        ReferenceTable::SecurityDetails,
        Some(today),
    )
    .await
    .map_err(|error| daily(DailyRefusal::Bucket(error)))?
    .ok_or(daily(DailyRefusal::NoDetails { today }))?;
    let details_bytes = archive
        .get(&Key::from(details_key))
        .await
        .map_err(|error| daily(DailyRefusal::Bucket(error)))?
        .ok_or(daily(DailyRefusal::DetailsVanished { key: details_key }))?;
    let (details, _) = decode_details_snapshot(&details_key, details_bytes)
        .map_err(|refusal| daily(DailyRefusal::Details(refusal)))?;
    // Ranked by prior-month dollar volume, so market flow sums the same set live as in a study.
    let ranked = rank_session(today, bars.iter(), &details, Admission::CommonStocks)
        .map_err(|refusal| daily(DailyRefusal::Ranking(refusal)))?;
    let market = match forecast_fold.market() {
        Some(size) => MarketSet::of(&ranked, size),
        None => MarketSet::empty(today),
    };
    let mut closes: BTreeMap<Symbol, BTreeMap<SessionDate, Price>> = BTreeMap::new();
    for bar in &bars {
        if let Some(open_close) = bar.sums().open_close() {
            closes
                .entry(bar.symbol().clone())
                .or_default()
                .insert(SessionDate::at(bar.timestamp()), open_close.close().price());
        }
    }
    let empty = BTreeMap::new();
    let index = closes.get(&INDEX.symbol()).unwrap_or(&empty);
    let read = traded(
        configured,
        ranked.members().iter().map(|member| member.symbol()),
    );
    let contexts = ranked
        .members()
        .iter()
        .filter(|member| read.contains(member.symbol()))
        .map(|member| {
            SessionContext::new(
                &lookback,
                member.symbol(),
                member.rank(),
                member.industry(),
                closes.get(member.symbol()).unwrap_or(&empty),
                index,
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|refusal| daily(DailyRefusal::Context(refusal)))?;
    let watched = unranked(
        symbols,
        contexts.iter().map(SessionContext::symbol).collect(),
    );
    if !watched.is_empty() {
        tracing::warn!(
            ?watched,
            "Names unranked, watched for quotes and never read"
        );
    }
    let session = calendar
        .session(today)
        .expect("the fold opens only on a published session");
    let members = Members::new(contexts, market).watching(watched);
    EventFold::open(session, point_in_time, members, forecast_fold.halts())
        .map_err(StartRefusal::Fold)
}

/// Those of the `universe` among the `ranked` names, the only names the fold reads; a name held or filled outside the
/// universe is ranked too, but only watched.
fn traded<'a>(
    universe: &BTreeSet<Symbol>,
    ranked: impl IntoIterator<Item = &'a Symbol>,
) -> BTreeSet<&'a Symbol> {
    ranked
        .into_iter()
        .filter(|symbol| universe.contains(*symbol))
        .collect()
}

/// Those of `symbols` the ranking gave no context, which the fold watches for their quotes alone.
fn unranked(symbols: &BTreeSet<Symbol>, traded: BTreeSet<&Symbol>) -> BTreeSet<Symbol> {
    symbols
        .iter()
        .filter(|symbol| !traded.contains(symbol))
        .cloned()
        .collect()
}

async fn trade(
    parameters: &Parameters,
    profile: &Bucket,
    archive: &Bucket,
    journal: &mut Journal,
    today: SessionDate,
    refit_refused: &mut Option<RefitRefusal>,
    books_refused: &mut Option<BooksRefusal>,
) -> Result<Ran, Stopped> {
    let refused = Stopped::BeforeTheOpen;
    let (playbook, chosen) = read_playbook(profile, journal).await.map_err(refused)?;
    let http_client = reqwest::Client::new();
    // The stated account alone picks the trading API, so `ALPACA_IS_PAPER` is never read on this path.
    let stated = parameters.account();
    let (rest, account, streaming) = match (
        Alpaca::for_account(http_client.clone(), stated),
        Alpaca::for_account(http_client.clone(), stated),
        Alpaca::for_account(http_client, stated),
    ) {
        (Ok(rest), Ok(account), Ok(streaming)) => (rest, account, streaming),
        (Err(refusal), _, _) | (_, Err(refusal), _) | (_, _, Err(refusal)) => {
            return Err(refused(StartRefusal::Alpaca(refusal)));
        }
    };
    let broker = AlpacaAccount::new(account);
    let opened = read_models(profile, &playbook).await.map_err(refused)?;
    let strategy: Played = playbook
        .play(parameters.universe().symbols(), &opened, broker.paper())
        .map_err(|refusal| refused(StartRefusal::Play(refusal)))?;
    let reach = CALENDAR_DAYS_BACK.max(calendar_reach(playbook.couplings()));
    let calendar = rest
        .calendar(SessionRange::single(today).reaching_back_to(today.plus_calendar_days(-reach)))
        .await
        .map_err(|error| refused(StartRefusal::Calendar(error)))?;
    let Some((open, close)) = calendar.session(today).map(|session| session.hours()) else {
        return Ok(Ran::NoSession);
    };
    if Utc::now() >= close {
        return Err(refused(StartRefusal::AfterClose { close }));
    }
    let (_, conditions) = latest_conditions(archive)
        .await
        .map_err(|error| refused(StartRefusal::Conditions(error)))?;
    let (_, quote_conditions) = latest_quote_conditions(archive)
        .await
        .map_err(|error| refused(StartRefusal::QuoteConditions(error)))?;
    let letters = QuoteLetters::of(&quote_conditions)
        .map_err(|refusal| refused(StartRefusal::QuoteLetters(refusal)))?;
    // A run restarted within the session unwinds the fills an earlier run made, so its losses run from the open; read
    // on both sides of the book, so an order left open that fills between them refuses the start.
    let read_fills = || async {
        broker
            .fills(today.midnight())
            .await
            .map_err(|error| refused(StartRefusal::Fills(error)))
    };
    let fills = read_fills().await?;
    let book = broker
        .book()
        .await
        .map_err(|error| refused(StartRefusal::Book(error)))?;
    let after = read_fills().await?;
    if after != fills {
        return Err(refused(StartRefusal::FillsMoved {
            before: fills.len(),
            after: after.len(),
        }));
    }
    // Names held outside the universe, or traded earlier in the session, are watched too, since the book cannot be
    // valued without their prices.
    let symbols: BTreeSet<Symbol> = parameters
        .universe()
        .symbols()
        .iter()
        .chain(book.positions().keys())
        .chain(fills.iter().map(Fill::symbol))
        .cloned()
        .collect();
    let decision = parameters.settings().decision();
    let (previous, closes) = previous_bars(archive, &calendar, today, &symbols, decision)
        .await
        .map_err(|refusal| refused(StartRefusal::PreviousSession(refusal)))?;
    let (opened, opening, losses) = resumed(&book, &fills, |symbol| closes.get(symbol).copied())
        .map_err(|refusal| refused(StartRefusal::Opening(refusal)))?;
    let forecast_fold = playbook.forecast_fold();
    let fold = open_fold(
        archive,
        &calendar,
        today,
        parameters.universe().symbols(),
        &symbols,
        parameters.point_in_time(forecast_fold.timing()),
        forecast_fold,
    )
    .await
    .map_err(refused)?;
    let decoder = Decoder::new(
        fold.names().cloned().collect(),
        symbols.clone(),
        letters,
        conditions.clone(),
        open,
    );
    let started = Utc::now();
    journal
        .append(
            started,
            Observation::SessionOpened(SessionOpened::new(today, &opened, opening)),
        )
        .map_err(|error| refused(StartRefusal::Journal(error)))?;
    let watched = fold.members().watched().clone();
    journal
        .append(
            started,
            Observation::NamesWatched(NamesWatched::new(watched)),
        )
        .map_err(|error| refused(StartRefusal::Journal(error)))?;
    tracing::info!(
        %open,
        %close,
        cash = book.cash().dollars(),
        positions = book.positions().len(),
        fills = fills.len(),
        opening = opening.dollars(),
        "Session opened"
    );
    // A run after another run's opening or decision resumes the session from the records the earlier runs journaled,
    // read beside any copy a replaced host shipped.
    let shipped = shipped_sessions(profile, Host::Trader).await;
    let (carried, coverage, today_lines) = carry(
        journal,
        shipped.clone(),
        today,
        started,
        close,
        &fills,
        async |journal, shipped, session| {
            session_journal(profile, Host::Trader, journal, shipped, session).await
        },
    )
    .await;
    let listed_sessions = traded_listing(&shipped, profile, today).await;
    journal_traded_listing(&listed_sessions, journal);
    let held: BTreeSet<Symbol> = book.positions().keys().cloned().collect();
    let couplings_fit = journal_couplings_fit(
        archive,
        &calendar,
        today,
        &held,
        parameters.universe().symbols(),
        playbook.couplings(),
        journal,
    )
    .await;
    let index_sharpe = journal_index_sharpe(&couplings_fit, &calendar, archive, journal).await;
    journal_drift_followed(
        today,
        Utc::now,
        DriftModel::of_playbook(&playbook),
        &shipped,
        today_lines.as_deref(),
        journal,
        async |journal, shipped, session| {
            session_journal(profile, Host::Trader, journal, shipped, session).await
        },
    )
    .await;
    // The stream opens before the open so a pause a name carries into the session reaches the fold, and from the open
    // the tape counts it down until it first subscribes, so a run started late reads back what it missed.
    let tape = Arc::new(StreamedTape::new(open));
    let (sender, mut receiver) = unbounded_channel();
    let streaming = tokio::spawn(stream_ticks(streaming, decoder, Arc::clone(&tape), sender));
    sleep_until(open).await;
    let broker = CachedTradability::new(broker);
    // Each traded name's tradability and borrow are read once, before the first decision needs them.
    let traded: Vec<Symbol> = parameters.universe().symbols().iter().cloned().collect();
    if let Err(error) = fund::broker::Broker::tradability(&broker, &traded).await {
        tracing::warn!(%error, "Tradability not read ahead, read at the first decision");
    }
    let (prior_lag, lag_sessions) = prior_arrival_lag(profile, journal, today).await;
    let arrival_bounds =
        ArrivalBounds::derive(fold.point_in_time().read_delay(), &prior_lag, lag_sessions);
    journal
        .append(
            Utc::now(),
            Observation::ArrivalBoundsDerived(arrival_bounds),
        )
        .map_err(|error| refused(StartRefusal::Journal(error)))?;
    let forecasts = playbook.forecasts();
    let mut session = Session::new(
        strategy,
        chosen.model().clone(),
        parameters.settings(),
        calendar.clone(),
        today,
        conditions,
        symbols.into_iter().collect(),
        previous,
        LiveFold::with_bounds(fold, arrival_bounds),
        book,
        opening,
        losses,
        open,
    )
    .with_couplings(CouplingsSource::new(couplings_fit, index_sharpe));
    session.resume(carried);
    // This run's empty tally, so a run stopped before its first decision still leaves the tally a later run carries.
    if let Err(error) = session.journal_viability_tallied(Utc::now(), journal) {
        tracing::error!(%error, "Viability tally was not journaled");
    }
    let minutes = GapFilled::new(tape.as_ref(), &rest);
    let mut ticks = tokio::time::interval(TICK);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // The stream is stopped on every way out of the session, so it never outlives the trading it feeds, a stop by the
    // host's terminate signal included.
    let trading = async {
        let mut streaming_ended = false;
        loop {
            let wake = session.next_wake();
            let reads = tokio::select! {
                biased;
                _ = ticks.tick() => {
                    let now = Utc::now();
                    let remaining = grace_remaining(now, close);
                    // What the stream queued while minutes were built is taken before the bar's decision reads quotes.
                    let intake = || queued(&mut receiver);
                    // Nothing is decided once the clock is past the close, so bounding a later advance cuts off only
                    // its reads.
                    let advanced = match (remaining, now >= close) {
                        (None, _) => None,
                        (Some(_), false) => Some(
                            session
                                .advance(&Utc::now, &minutes, &broker, journal, intake)
                                .await,
                        ),
                        (Some(remaining), true) => tokio::time::timeout(
                            remaining,
                            session.advance(&Utc::now, &minutes, &broker, journal, intake),
                        )
                        .await
                        .ok(),
                    };
                    let Some(advanced) = advanced else {
                        tracing::warn!(%close, "Last minutes not built by the close grace");
                        break;
                    };
                    let reads = match advanced {
                        Ok(reads) => reads,
                        Err(error) => return Err(Stopped::Trading(TradingStop::Session(error))),
                    };
                    match session.standing() {
                        Standing::Trading => {}
                        Standing::Halted(cause) => {
                            let cause = cause.clone();
                            let trade_size = playbook.trade_size();
                            journal_viability(
                                &mut session, &broker, &opened, today, trade_size, coverage, journal,
                            )
                            .await;
                            return Ok(Ran::Halted(cause));
                        }
                    }
                    if session.built_through_close() {
                        break;
                    }
                    tape.release_before(session.retain_from(), Utc::now());
                    reads
                }
                () = sleep_until_wake(wake) => session.receive(Utc::now(), queued(&mut receiver)),
                received = receiver.recv(), if !streaming_ended => match received {
                    Some(streamed) => session.receive(
                        Utc::now(),
                        std::iter::once(streamed).chain(queued(&mut receiver)),
                    ),
                    None => {
                        tracing::error!("Stream task ended");
                        streaming_ended = true;
                        Vec::new()
                    }
                },
            };
            journal_subscriptions(session.take_subscriptions(), journal);
            // Only a forecast reads the fold's reads; a bar strategy decides at its bars alone.
            if forecasts {
                for read in reads {
                    if let Err(error) = session.on_read(&Utc::now, &read, &broker, journal).await {
                        return Err(Stopped::Trading(TradingStop::Session(error)));
                    }
                }
            }
            if let Err(error) = session.read_due_fills(&Utc::now, &broker, journal).await {
                return Err(Stopped::Trading(TradingStop::Session(error)));
            }
            journal_markouts(session.markouts(), journal);
        }
        journal_viability(
            &mut session,
            &broker,
            &opened,
            today,
            playbook.trade_size(),
            coverage,
            journal,
        )
        .await;
        match broker.book().await {
            Ok(held) if held.positions().is_empty() => Ok(Ran::ToTheClose),
            Ok(held) => Ok(Ran::HeldAtTheClose {
                positions: held.positions().len(),
            }),
            Err(error) => Err(Stopped::Trading(TradingStop::Book(error))),
        }
    };
    let ran = until_terminated(trading, terminated()).await;
    // Every way out of a session that opened, an error's and a terminate signal's included, ends its markouts and
    // refits, so no stop leaves a fill of this run out of the loop; a refit refused here is the next run's to fold.
    journal_subscriptions(session.take_subscriptions(), journal);
    if let Err(error) = session.journal_arrival_lag(Utc::now(), journal) {
        tracing::error!(%error, "Arrival lag was not journaled");
    }
    if let Err(error) = session.journal_viability_tallied(Utc::now(), journal) {
        tracing::error!(%error, "Viability tally was not journaled");
    }
    session.flush_pending_fills(&broker, journal).await;
    journal_markouts(session.end_markouts(Utc::now(), ending(&ran)), journal);
    journal_drift(
        today,
        Utc::now,
        journal,
        shipped_sessions(profile, Host::Trader).await,
        async |journal, shipped, session| {
            session_journal(profile, Host::Trader, journal, shipped, session).await
        },
    )
    .await;
    *refit_refused = refit_cost(&broker, profile, &chosen, &calendar, today, journal)
        .await
        .err();
    journal_loss(
        today,
        Utc::now,
        journal,
        shipped_sessions(profile, Host::Trader).await,
        async |journal, shipped, session| {
            session_journal(profile, Host::Trader, journal, shipped, session).await
        },
    )
    .await;
    *books_refused = keep_books(
        broker.inner(),
        profile,
        archive,
        &rest,
        today,
        ending(&ran),
        listed_sessions.as_ref().ok(),
        journal,
    )
    .await
    .err();
    tracing::info!(
        late = ?session.live().late(),
        unmatched = ?tape.unmatched(),
        refused = tape.refused(),
        "Stream folded"
    );
    streaming.abort();
    ran
}

/// `trading`'s ending, or a stop when `terminated` resolves first, so a run the host stops still runs its tail.
async fn until_terminated(
    trading: impl Future<Output = Result<Ran, Stopped>>,
    terminated: impl Future<Output = ()>,
) -> Result<Ran, Stopped> {
    tokio::select! {
        ran = trading => ran,
        () = terminated => Err(Stopped::Trading(TradingStop::Terminated)),
    }
}

/// Resolves when the process is sent SIGTERM, as the host's stop sends it; never, when the signal cannot be caught.
async fn terminated() {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(mut signal) => {
            signal.recv().await;
            tracing::warn!("Terminate signal received, ending the session");
        }
        Err(error) => {
            tracing::error!(%error, "Terminate signal not caught");
            std::future::pending::<()>().await;
        }
    }
}

/// How long `now` leaves of the `CLOSE_GRACE` after `close`, and none once it has run out.
fn grace_remaining(now: DateTime<Utc>, close: DateTime<Utc>) -> Option<Duration> {
    (close + CLOSE_GRACE - now)
        .to_std()
        .ok()
        .filter(|remaining| !remaining.is_zero())
}

/// Journals the session's tallied reads and its viability reading from the `opened` book and every fill since the open,
/// its fees as the account `broker` trades states them, at a halt or the close; a failed read or a refused write is
/// logged, which the alarms read, and the run's ending stands.
async fn journal_viability<D: Decide>(
    session: &mut Session<D>,
    broker: &CachedTradability<AlpacaAccount>,
    opened: &Book,
    today: SessionDate,
    trade_size: Option<DollarVolume>,
    coverage: CoverageRead,
    journal: &mut Journal,
) {
    if let Err(error) = session.journal_reads_tallied(Utc::now(), journal) {
        tracing::error!(%error, "Tallied reads were not journaled");
    }
    let fills = match broker.inner().fills(today.midnight()).await {
        Ok(fills) => fills,
        Err(error) => {
            tracing::warn!(%error, "Viability not read");
            return;
        }
    };
    match session.viability(
        Utc::now(),
        trade_size,
        opened,
        &fills,
        coverage,
        broker.inner().paper(),
    ) {
        Ok(reading) => {
            if let Err(error) =
                journal.append(Utc::now(), Observation::ViabilityRead(Box::new(reading)))
            {
                tracing::error!(%error, "Viability reading was not journaled");
            }
        }
        Err(cause) => tracing::warn!(%cause, "Viability not read"),
    }
}

/// What this run, started at `started`, carries into `today`, closing at `close`, from its earlier runs' records, as
/// `read` merges this host's journal with the copies `shipped` lists, and where its coverage was read, together with
/// `today`'s merged lines when they read cleanly; a listing that failed reads this host's journal alone, and only a
/// journal that did not read carries nothing and reads the coverage from `fills`.
async fn carry(
    journal: &Journal,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    today: SessionDate,
    started: DateTime<Utc>,
    close: DateTime<Utc>,
    fills: &[Fill],
    read: impl AsyncFn(
        &Journal,
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
) -> (Carried, CoverageRead, Option<Vec<ReadLine>>) {
    let (lines, source) = match shipped {
        Ok(shipped) => (
            read(journal, &shipped, today).await,
            CoverageSource::Journal,
        ),
        Err(error) => {
            tracing::warn!(%error, "Shipped journals not listed, this host's journal read alone");
            let source = CoverageSource::LocalOnly {
                listing_unread: error.to_string(),
            };
            (read(journal, &BTreeSet::new(), today).await, source)
        }
    };
    match lines.map_err(|refusal| refusal.to_string()) {
        Ok(lines) => {
            let today_lines = lines.lines();
            let carried = carried(&today_lines, journal.run_id(), started, close);
            let coverage = CoverageRead::new(carried.coverage(), source);
            (carried, coverage, Some(today_lines))
        }
        Err(journal_unread) => {
            tracing::warn!(%journal_unread, "Journal unread, nothing carried and coverage read from the fills");
            let coverage = coverage_from_fills(fills, started);
            (
                Carried::unread(coverage),
                CoverageRead::new(coverage, CoverageSource::Fills { journal_unread }),
                None,
            )
        }
    }
}

/// Folds up to `DRIFT_LOOKBACK_SESSIONS` prior sessions' `drift_read` records for the playbook's forecast
/// specification at boot within `DRIFT_BOOT_BUDGET` and journals the result as `drift_followed`; an unkeyed playbook,
/// failed listing, unread prior journal, budget expiry, or refused write is logged and never fails the run.
async fn journal_drift_followed(
    today: SessionDate,
    now: impl FnOnce() -> DateTime<Utc>,
    model: DriftModel,
    shipped: &Result<BTreeSet<SessionDate>, BucketError>,
    today_lines: Option<&[ReadLine]>,
    journal: &mut Journal,
    read: impl AsyncFn(
        &Journal,
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
) {
    let followed = read_drift_followed(
        today,
        model,
        shipped,
        today_lines,
        DRIFT_BOOT_BUDGET,
        DRIFT_LOOKBACK_SESSIONS,
        journal,
        read,
    )
    .await;
    match followed.reading() {
        DriftFollowReading::Followed {
            key,
            sessions,
            unscanned_sessions,
            ..
        } => {
            let ratio = followed.reading().ratio();
            tracing::info!(
                model = %key.model().name(),
                version = key.model().version().get(),
                horizon_seconds = key.horizon_seconds().get(),
                calibration_slope = key.calibration_slope().get(),
                sessions = sessions.len(),
                unscanned_sessions,
                ?ratio,
                "Drift followed"
            );
        }
        DriftFollowReading::Unkeyed { unkeyed } => {
            tracing::info!(
                ?unkeyed,
                "Drift not followed: playbook has no single forecast specification"
            );
        }
        DriftFollowReading::ShippedJournalsUnlisted { key, reason } => {
            tracing::warn!(
                model = %key.model().name(),
                version = key.model().version().get(),
                %reason,
                "Drift not followed: shipped journals were not listed"
            );
        }
        DriftFollowReading::LocalJournalsUnlisted { key, reason } => {
            tracing::warn!(
                model = %key.model().name(),
                version = key.model().version().get(),
                %reason,
                "Drift not followed: local journals were not listed"
            );
        }
        DriftFollowReading::JournalUnread {
            key,
            unread_session,
            reason,
        } => {
            tracing::warn!(
                model = %key.model().name(),
                version = key.model().version().get(),
                %unread_session,
                %reason,
                "Drift not followed: a prior session journal did not read"
            );
        }
        DriftFollowReading::BudgetExhausted {
            key,
            read_sessions,
            candidate_sessions,
            budget_milliseconds,
        } => {
            tracing::warn!(
                model = %key.model().name(),
                version = key.model().version().get(),
                read_sessions,
                candidate_sessions,
                budget_milliseconds,
                "Drift not followed: boot startup budget expired"
            );
        }
    }
    if let Err(error) = journal.append(now(), Observation::DriftFollowed(Box::new(followed))) {
        tracing::error!(%error, "Followed drift was not journaled");
    }
}

/// Reads up to `lookback` newest prior session journals (reusing `today_lines` from `carry` for any post-midnight
/// close written under `today`) within monotonic `budget` and folds `drift_read` tallies for `model`.
#[expect(
    clippy::too_many_arguments,
    reason = "budget and lookback are passed explicitly so tests exercise both bounds deterministically"
)]
async fn read_drift_followed(
    today: SessionDate,
    model: DriftModel,
    shipped: &Result<BTreeSet<SessionDate>, BucketError>,
    today_lines: Option<&[ReadLine]>,
    budget: Duration,
    lookback: usize,
    journal: &Journal,
    read: impl AsyncFn(
        &Journal,
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
) -> DriftFollowed {
    let key = match model {
        DriftModel::Keyed { key } => key,
        DriftModel::Unkeyed { unkeyed } => {
            return DriftFollowed::unkeyed(today, unkeyed);
        }
    };
    let shipped = match shipped {
        Ok(shipped) => shipped,
        Err(error) => {
            return DriftFollowed::shipped_journals_unlisted(today, key, error.to_string());
        }
    };
    let local = match journal.sessions() {
        Ok(local) => local,
        Err(error) => {
            return DriftFollowed::local_journals_unlisted(today, key, error.to_string());
        }
    };
    let all_sessions: BTreeSet<SessionDate> =
        local.into_iter().chain(shipped.iter().copied()).collect();
    let prior_candidates: Vec<SessionDate> = all_sessions
        .iter()
        .copied()
        .filter(|session| *session < today)
        .collect();
    let unscanned_sessions = prior_candidates.len().saturating_sub(lookback) as u64;
    let mut to_scan = Vec::with_capacity(lookback.min(prior_candidates.len()) + 1);
    let mut follower = DriftFollower::new(today, key.clone());
    match today_lines {
        Some(lines) => follower.read_lines(lines),
        // Retry `today` first when `carry` could not read it, keeping newest-first order and failing fast on outage.
        None if all_sessions.contains(&today) => to_scan.push(today),
        None => {}
    }
    to_scan.extend(prior_candidates.into_iter().rev().take(lookback));
    let deadline = tokio::time::Instant::now() + budget;
    let budget_milliseconds = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX);
    let candidate_sessions = to_scan.len() as u64;
    for (read_sessions, session) in to_scan.into_iter().enumerate() {
        let read_sessions = read_sessions as u64;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return DriftFollowed::budget_exhausted(
                today,
                key,
                read_sessions,
                candidate_sessions,
                budget_milliseconds,
            );
        }
        let result = match tokio::time::timeout(remaining, read(journal, shipped, session)).await {
            Ok(result) => result,
            Err(_) => {
                return DriftFollowed::budget_exhausted(
                    today,
                    key,
                    read_sessions,
                    candidate_sessions,
                    budget_milliseconds,
                );
            }
        };
        let lines = match result {
            Ok(lines) => lines,
            Err(error) => {
                return DriftFollowed::journal_unread(today, key, session, error.to_string());
            }
        };
        follower.read_lines(&lines.lines());
    }
    follower.finish(unscanned_sessions)
}

/// Journals the session's drift read once every markout is in, from its journal as `read` merges this host's with the
/// copies `shipped` lists, so a replaced host reads the earlier runs' entries too; a listing that failed, an unread
/// journal or a refused write is logged, and the next run's end reads the session again.
async fn journal_drift(
    today: SessionDate,
    now: impl FnOnce() -> DateTime<Utc>,
    journal: &mut Journal,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(
        &Journal,
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
) {
    let shipped = match shipped {
        Ok(shipped) => shipped,
        Err(error) => {
            tracing::error!(%error, "Drift not read: the shipped journals were not listed");
            return;
        }
    };
    let lines = match read(journal, &shipped, today).await {
        Ok(lines) => lines.lines(),
        Err(error) => {
            tracing::error!(%error, "Drift not read: the journal did not read");
            return;
        }
    };
    let read = drift(today, &lines);
    if let Err(error) = journal.append(now(), Observation::DriftRead(read)) {
        tracing::error!(%error, "Drift read was not journaled");
    }
}

/// Journals what `today`'s journal counts of each cause a loss can name, read once the cost refit has journaled the
/// session's uncosted fills; an unlisted or unread journal is logged and nothing is journaled.
async fn journal_loss(
    today: SessionDate,
    now: impl FnOnce() -> DateTime<Utc>,
    journal: &mut Journal,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(
        &Journal,
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
) {
    let shipped = match shipped {
        Ok(shipped) => shipped,
        Err(error) => {
            tracing::error!(%error, "Loss not attributed: the shipped journals were not listed");
            return;
        }
    };
    let lines = match read(journal, &shipped, today).await {
        Ok(lines) => lines.lines(),
        Err(error) => {
            tracing::error!(%error, "Loss not attributed: the journal did not read");
            return;
        }
    };
    let attributed = LossAttributed::of(today, &lines);
    if let Err(error) = journal.append(now(), Observation::LossAttributed(Box::new(attributed))) {
        tracing::error!(%error, "Loss attribution was not journaled");
    }
}

/// Journals each stream subscription at its instant; a refused write is logged and the session goes on.
fn journal_subscriptions(subscriptions: Vec<(DateTime<Utc>, Observation)>, journal: &mut Journal) {
    for (at, subscription) in subscriptions {
        if let Err(error) = journal.append(at, subscription) {
            tracing::error!(%error, "Stream subscription was not journaled");
        }
    }
}

/// Folds `ArrivalLagRead` records from up to `ARRIVAL_LAG_LOOKBACK_SESSIONS` prior sessions' journals (shipped and
/// local) so today's reorder window and stale bound derive from observed arrival lag.
async fn prior_arrival_lag(
    profile: &Bucket,
    journal: &Journal,
    today: SessionDate,
) -> (ArrivalLag, u32) {
    // An unread source narrows the lookback, which the journaled session count shows, rather than stopping the run.
    let local = journal.sessions().unwrap_or_else(|error| {
        tracing::warn!(%error, "Local journal sessions were not listed for arrival lag");
        Vec::new()
    });
    let shipped = shipped_sessions(profile, Host::Trader)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "Shipped journal sessions were not listed for arrival lag");
            BTreeSet::new()
        });
    let recent = prior_sessions(
        today,
        local.into_iter().chain(shipped.iter().copied()),
        ARRIVAL_LAG_LOOKBACK_SESSIONS,
    );
    let mut lags = Vec::with_capacity(recent.len());
    for session in recent {
        let lines = match session_journal(profile, Host::Trader, journal, &shipped, session).await {
            Ok(lines) => lines,
            Err(error) => {
                tracing::warn!(%error, %session, "Journal was not read for arrival lag");
                continue;
            }
        };
        lags.push(session_arrival_lag(&lines.lines()));
    }
    fold_prior_arrival_lag(lags)
}

/// Journals each fill's markout; a refused write is logged, which the alarms read, and the session goes on.
fn journal_markouts(markouts: Vec<MarkoutRead>, journal: &mut Journal) {
    for markout in markouts {
        if let Err(error) = journal.append(Utc::now(), Observation::MarkoutRead(markout)) {
            tracing::error!(%error, "Markout was not journaled");
        }
    }
}

/// Refits the cost model from the fills of every run no stored version names, in every session from the last an
/// earlier session's refit ran in through `today`, this run included: under the exact pin into the newest stored
/// version, and under the lineage into the version the run chose, never one above a refused link, each time into the
/// version after the newest. The record is journaled before the version is written once, so every stored refit has the
/// record that vouches for its bytes; a refusal is journaled and logged and fails the run unless no fill was costed,
/// and the runs it left are folded by the next refit.
async fn refit_cost(
    broker: &impl Broker,
    profile: &Bucket,
    chosen: &CostChosen,
    calendar: &TradingCalendar,
    today: SessionDate,
    journal: &mut Journal,
) -> Result<(), RefitRefusal> {
    let refused = match refit_and_write(broker, profile, chosen, calendar, today, journal).await {
        Ok(()) => return Ok(()),
        Err(refusal) => refusal,
    };
    journal_refused(chosen.name(), refused, journal)
}

/// Keeps the session's books once its run ends: journals the account's equity, as `ending` left the run, and every flow
/// it reports, matches the flows to the founders' attribution file and, from the inception it records, folds the unit
/// ledger through `today` from the journaled records and journals the session's row and the live record. A refusal is
/// journaled and logged and fails the run; an absent attribution file only lists the flows, so an account no founder
/// attributes needs none.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one independent input the books are kept from"
)]
async fn keep_books(
    broker: &AlpacaAccount,
    profile: &Bucket,
    archive: &Bucket,
    rest: &Alpaca,
    today: SessionDate,
    ending: SessionEnding,
    traded: Option<&BTreeSet<SessionDate>>,
    journal: &mut Journal,
) -> Result<(), BooksRefusal> {
    let refused = match fold_books(
        broker, profile, archive, rest, today, ending, traded, journal,
    )
    .await
    {
        Ok(()) => return Ok(()),
        Err(refusal) => refusal,
    };
    tracing::error!(%refused, "Books not kept");
    let record = LedgerRefused::new(today, refused.clone());
    if let Err(error) = journal.append(Utc::now(), Observation::LedgerRefused(record)) {
        tracing::error!(%error, "Unkept books were not journaled");
    }
    Err(refused)
}

/// The books `keep_books` keeps, or why they were not kept: the ledger folds the flows the broker reports now, its whole
/// history, priced by every session's equity read from the journals, today's among them.
#[expect(
    clippy::too_many_arguments,
    reason = "each is one independent input the books are kept from"
)]
async fn fold_books(
    broker: &AlpacaAccount,
    profile: &Bucket,
    archive: &Bucket,
    rest: &Alpaca,
    today: SessionDate,
    ending: SessionEnding,
    traded: Option<&BTreeSet<SessionDate>>,
    journal: &mut Journal,
) -> Result<(), BooksRefusal> {
    let equity = broker
        .equity()
        .await
        .map_err(|error| BooksRefusal::EquityUnread {
            cause: error.to_string(),
        })?;
    let observed = EquityObserved::new(today, equity, Utc::now(), ending);
    append_books(journal, Observation::EquityObserved(observed))?;
    let (flows, unmodelled) = broker
        .capital_activities()
        .await
        .map_err(|error| BooksRefusal::FlowsUnread {
            cause: error.to_string(),
        })?
        .into_parts();
    append_books(
        journal,
        Observation::CapitalFlowsRead(CapitalFlowsRead::new(flows.clone())),
    )?;
    if !unmodelled.is_empty() {
        return Err(BooksRefusal::CapitalUnmodelled { unmodelled });
    }
    let Some(attribution) = read_attribution(profile).await? else {
        tracing::warn!(
            flows = flows.len(),
            "No attribution file, so the flows are only listed"
        );
        return Ok(());
    };
    let inception = attribution.inception();
    let Some(range) = inception.range_through(today) else {
        let attributed = attribution
            .attribute(&flows)
            .map_err(BooksRefusal::Unmatched)?;
        tracing::info!(
            flows = attributed.len(),
            ?inception,
            "Capital flows attributed"
        );
        return Ok(());
    };
    let reader: &Journal = journal;
    let books = journaled_through(
        range,
        shipped_sessions(profile, Host::Trader).await,
        operator_sessions(profile).await,
        async |shipped, session| {
            session_journal(profile, Host::Trader, reader, shipped, session).await
        },
        async |session| shipped_journal(profile, JournalKey::operator(session)).await,
    )
    .await?;
    let calendar = rest
        .calendar(range)
        .await
        .map_err(|error| BooksRefusal::CalendarUnread {
            cause: error.to_string(),
        })?;
    match books.fold(&attribution, &flows, &calendar, today)? {
        Ledger::Folded(folded) => {
            tracing::info!(flows = flows.len(), ?inception, "Capital flows attributed");
            if !folded.priced_before_close().is_empty() {
                tracing::warn!(
                    sessions = ?folded.priced_before_close(),
                    "Flows priced against equity observed before the close"
                );
            }
            let ignored = books.ignored_backfills(&calendar);
            if !ignored.is_empty() {
                tracing::warn!(sessions = ?ignored, "Backfills the ledger did not read");
            }
            append_books(
                journal,
                Observation::LedgerFolded(Box::new(LedgerFolded::of(&folded, ignored))),
            )?;
            journal_live_record(archive, folded.rows(), &calendar, broker.paper(), journal).await;
            // The boot listing of sessions shipped since inception, checked against the ledger the live record reads; an
            // unlisted boot journaled its refusal.
            if let Some(traded) = traded {
                journal_traded_compared(traded, folded.rows(), today, journal);
            }
        }
        Ledger::Listed { .. } => {}
    }
    Ok(())
}

/// Journals the boot listing `traded` against the sessions of the ledger's `rows` before `today`, warning when they
/// differ; an unwritten record is logged rather than failing the books, since the comparison gates nothing.
fn journal_traded_compared(
    traded: &BTreeSet<SessionDate>,
    rows: &[LedgerRow],
    today: SessionDate,
    journal: &mut Journal,
) {
    let compared = TradedSessionsCompared::of(traded, rows, today);
    if !compared.agrees() {
        tracing::warn!(?compared, "Traded sessions differ from the ledger's");
    }
    if let Err(error) = journal.append(Utc::now(), Observation::TradedSessionsCompared(compared)) {
        tracing::error!(%error, "Traded sessions comparison was not journaled");
    }
}

/// Journals the live record of the ledger's `rows`, kept on the account `paper` attests, beside the index's archived
/// daily bars and the 3-month Treasury rate; an unread record is journaled and warned of but never fails the run, since
/// the record gates nothing.
async fn journal_live_record(
    archive: &Bucket,
    rows: &[LedgerRow],
    calendar: &TradingCalendar,
    paper: Option<Paper>,
    journal: &mut Journal,
) {
    let (reading, yields) = read_live_record(archive, rows, calendar, journal.directory()).await;
    let record = LiveRecordRead::new(Utc::now(), LedgerAccount::of(paper), yields, reading);
    append_live_record(journal, record);
}

/// Journals why the traded sessions were not listed, so a reader tells a listing that failed from books never kept; a
/// listing that read journals nothing here, since the books journal its comparison.
fn journal_traded_listing(
    listed: &Result<BTreeSet<SessionDate>, TradedListingUnread>,
    journal: &mut Journal,
) {
    match listed {
        Ok(_) => {}
        Err(unread) => {
            tracing::warn!(
                ?unread,
                "Traded sessions not listed, so the ledger goes uncompared"
            );
            let unlisted = Observation::TradedSessionsUnlisted(unread.clone());
            if let Err(error) = journal.append(Utc::now(), unlisted) {
                tracing::error!(%error, "Traded sessions refusal was not journaled");
            }
        }
    }
}

/// The sessions the trader traded before `today`, every shipped one on or after the inception the attribution file
/// records, read once at boot for the live record's check against the ledger, or why not.
async fn traded_listing(
    shipped: &Result<BTreeSet<SessionDate>, BucketError>,
    profile: &Bucket,
    today: SessionDate,
) -> Result<BTreeSet<SessionDate>, TradedListingUnread> {
    traded_listing_of(shipped, read_attribution(profile).await, today)
}

/// The sessions `shipped` lists on or after the inception `attribution` sets and before `today`, or why none.
fn traded_listing_of(
    shipped: &Result<BTreeSet<SessionDate>, BucketError>,
    attribution: Result<Option<Attribution>, BooksRefusal>,
    today: SessionDate,
) -> Result<BTreeSet<SessionDate>, TradedListingUnread> {
    let shipped = shipped
        .as_ref()
        .map_err(|error| TradedListingUnread::SessionsUnlisted {
            cause: error.to_string(),
        })?;
    let inception = match attribution {
        Ok(Some(attribution)) => match attribution.inception() {
            Inception::Set(inception) => inception,
            Inception::Unset => return Err(TradedListingUnread::InceptionUnknown),
        },
        Ok(None) => return Err(TradedListingUnread::InceptionUnknown),
        Err(refusal) => {
            return Err(TradedListingUnread::AttributionUnread {
                cause: refusal.to_string(),
            });
        }
    };
    Ok(traded_sessions(shipped, inception, today))
}

/// Fits the couplings the playbook asks for over the session's largest names, those `held` and the `universe`'s, and
/// journals the fit, its null and its duration; a refusal is journaled and warned of but never fails the run, which
/// then prices its couplings declared, as it does when the fit's record goes unjournaled.
async fn journal_couplings_fit(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    held: &BTreeSet<Symbol>,
    universe: &BTreeSet<Symbol>,
    rule: CouplingsRule,
    journal: &mut Journal,
) -> CouplingsFit {
    let started = tokio::time::Instant::now();
    let fit = fit_at_boot(archive, calendar, today, held, universe, rule, Utc::now()).await;
    let duration = started.elapsed();
    let elapsed = TimeDelta::from_std(duration).unwrap_or(TimeDelta::MAX);
    match &fit {
        CouplingsFit::Declared => tracing::info!("Couplings declared"),
        CouplingsFit::Priced { model, null, .. } => {
            tracing::info!(
                names = model.measured().count(),
                unmeasured = model.unmeasured().len(),
                periods = model.periods(),
                explained = %null.explained(),
                seconds = duration.as_secs_f64(),
                "Couplings fitted"
            );
            for symbol in universe {
                if let Err(cause) = model.priceable(symbol) {
                    tracing::warn!(%symbol, %cause, "Universe name unpriced, its decisions run declared");
                }
            }
        }
        CouplingsFit::Refused { cause, .. } => {
            tracing::warn!(%cause, seconds = duration.as_secs_f64(), "Couplings not fitted, run declared")
        }
    }
    journaled_fit(fit, elapsed, journal)
}

/// Reads the index's Sharpe over the window `fit`'s covariance was fitted over and journals it, so the
/// risk price it derives reads the same market as the risk it prices; an unread Sharpe is journaled and warned of but
/// never fails the run, which then prices its couplings declared.
async fn journal_index_sharpe(
    fit: &CouplingsFit,
    calendar: &TradingCalendar,
    archive: &Bucket,
    journal: &mut Journal,
) -> Option<IndexSharpe> {
    let (reading, yields) = read_index_sharpe(fit, calendar, archive, journal.directory()).await;
    let read = match &reading {
        IndexSharpeReading::Read(read) => Some(*read),
        IndexSharpeReading::CouplingsDeclared
        | IndexSharpeReading::FitRefused { .. }
        | IndexSharpeReading::SessionsUnlisted { .. }
        | IndexSharpeReading::NoSessions
        | IndexSharpeReading::InceptionUnknown
        | IndexSharpeReading::AttributionUnread { .. }
        | IndexSharpeReading::CalendarUnread { .. }
        | IndexSharpeReading::IndexUnread { .. }
        | IndexSharpeReading::RiskFreeUnread { .. }
        | IndexSharpeReading::Refused { .. } => None,
    };
    match &reading {
        IndexSharpeReading::Read(read) => {
            tracing::info!(
                hundredths = read.hundredths().hundredths(),
                "Index Sharpe read"
            );
        }
        IndexSharpeReading::CouplingsDeclared => {
            tracing::info!("Index Sharpe not read under declared couplings");
        }
        IndexSharpeReading::FitRefused { .. }
        | IndexSharpeReading::SessionsUnlisted { .. }
        | IndexSharpeReading::NoSessions
        | IndexSharpeReading::InceptionUnknown
        | IndexSharpeReading::AttributionUnread { .. }
        | IndexSharpeReading::CalendarUnread { .. }
        | IndexSharpeReading::IndexUnread { .. }
        | IndexSharpeReading::RiskFreeUnread { .. }
        | IndexSharpeReading::Refused { .. } => {
            tracing::warn!(?reading, "Index Sharpe not read");
        }
    }
    let known_at = Utc::now();
    let record = IndexSharpeRead::new(known_at, yields, reading);
    if let Err(error) = journal.append(known_at, Observation::IndexSharpeRead(Box::new(record))) {
        tracing::error!(%error, "Index Sharpe was not journaled");
    }
    read
}

/// The index's Sharpe over the window `fit` was fitted over, read through its last session, with the digest of the
/// yields response kept in `records`; a fit that was declared or refused reads none.
async fn read_index_sharpe(
    fit: &CouplingsFit,
    calendar: &TradingCalendar,
    archive: &Bucket,
    records: &std::path::Path,
) -> (IndexSharpeReading, Option<SourceDigest>) {
    let window = match index_window(fit) {
        Ok(window) => window,
        Err(reading) => return (reading, None),
    };
    let index = match index_series(archive, window.sessions(), calendar).await {
        Ok(index) => index,
        Err(cause) => return (IndexSharpeReading::IndexUnread { cause }, None),
    };
    let (rates, yields) = risk_free_rates(window.sessions(), records).await;
    let reading = match rates {
        Ok(rates) => index_sharpe(&index, &rates, window.through()),
        Err(cause) => IndexSharpeReading::RiskFreeUnread { cause },
    };
    (reading, yields)
}

/// Logs `record` and journals it, logging rather than failing when the journal refuses it.
fn append_live_record(journal: &mut Journal, record: LiveRecordRead) {
    match record.reading() {
        LiveRecordReading::Read(read) => tracing::info!(
            through = %read.through(),
            sessions = read.sessions(),
            interval = ?read.interval(),
            account = %record.account(),
            fees = %record.account().fees(),
            "Live record read"
        ),
        LiveRecordReading::Unread { .. }
        | LiveRecordReading::IndexUnread { .. }
        | LiveRecordReading::RiskFreeUnread { .. } => {
            tracing::warn!(reading = ?record.reading(), "Live record not read");
        }
    }
    if let Err(error) = journal.append(Utc::now(), Observation::LiveRecordRead(Box::new(record))) {
        tracing::error!(%error, "Live record was not journaled");
    }
}

/// The live record of `rows` through the index's newest archived session, with the digest of the yields response kept
/// in `records`.
async fn read_live_record(
    archive: &Bucket,
    rows: &[LedgerRow],
    calendar: &TradingCalendar,
    records: &std::path::Path,
) -> (LiveRecordReading, Option<SourceDigest>) {
    let sessions: Vec<SessionDate> = rows.iter().map(LedgerRow::session).collect();
    let index = match index_series(archive, &sessions, calendar).await {
        Ok(index) => index,
        Err(IndexUnread::Bars(cause)) => return (LiveRecordReading::IndexUnread { cause }, None),
        Err(IndexUnread::Series(refusal)) => {
            let cause = LiveRecordUnread::Series(refusal);
            return (LiveRecordReading::Unread { cause }, None);
        }
    };
    let (rates, yields) = risk_free_rates(&sessions, records).await;
    let reading = match rates {
        Ok(rates) => match recorded(rows, &index, &rates) {
            Ok(record) => LiveRecordReading::Read(Box::new(record)),
            Err(cause) => LiveRecordReading::Unread { cause },
        },
        Err(cause) => LiveRecordReading::RiskFreeUnread { cause },
    };
    (reading, yields)
}

/// The index's returns over `sessions` from the archive's daily bars: each provider's sessions listed once, since the
/// trader's grant answers a read of a missing key refused rather than absent, and only listed files read; a session
/// whose previous trading day `calendar` does not hold stays unmeasured.
async fn index_series(
    archive: &Bucket,
    sessions: &[SessionDate],
    calendar: &TradingCalendar,
) -> Result<Series, IndexUnread> {
    let unread = IndexUnread::Bars;
    let mut listed = Vec::new();
    for provider in INDEX_PROVIDERS {
        let series = Key::from(TradesKey::new(
            provider,
            BarInterval::OneDay,
            calendar.range().first(),
        ))
        .series();
        let paths = archive.list(&series).await.map_err(|error| {
            tracing::warn!(%error, %provider, "Daily bars not listed");
            unread(IndexReadRefusal::Unlisted { provider })
        })?;
        listed.push((provider, listed_bar_sessions(&paths)));
    }
    let symbol = INDEX.symbol();
    let mut bars = BTreeMap::new();
    let fetched = index_sessions(sessions, calendar);
    for (session, providers) in index_files(&fetched, &listed) {
        // One file at a time, so a later provider's file is fetched only when the earlier lacks the bar.
        for provider in providers {
            let file = index_file(archive, session, provider).await;
            let found =
                index_bars(&symbol, BTreeMap::from([(session, vec![file])])).map_err(unread)?;
            let held = !found.is_empty();
            bars.extend(found);
            if held {
                break;
            }
        }
    }
    index_returns_over(&bars, sessions, calendar).map_err(IndexUnread::Series)
}

/// Each of `sessions`' daily risk-free rate from the yields Massive published since the oldest a session reads, with
/// the digest of the response kept in `records`.
async fn risk_free_rates(
    sessions: &[SessionDate],
    records: &std::path::Path,
) -> (Result<Series, RiskFreeRefusal>, Option<SourceDigest>) {
    let Some(first) = sessions.first() else {
        return (Err(RiskFreeRefusal::NoSessions), None);
    };
    let massive = match Massive::from_environment(reqwest::Client::new()) {
        Ok(massive) => massive,
        Err(refusal) => {
            let variable = match refusal {
                VariableRefusal::Missing { name }
                | VariableRefusal::Malformed { name, .. }
                | VariableRefusal::NotUnicode { name, .. } => name.to_string(),
            };
            return (Err(RiskFreeRefusal::Unconfigured { variable }), None);
        }
    };
    let since = first.plus_calendar_days(-MAXIMUM_YIELD_AGE_DAYS).date();
    rates_kept(records, massive.treasury_yields(since).await, sessions)
}

/// Keeps every body `fetched` received in `records` under its digest, even when reading it failed, then reads each
/// session's rate; the digest is `None` when no body came or it could not be kept.
fn rates_kept(
    records: &std::path::Path,
    fetched: Fetched<BTreeMap<chrono::NaiveDate, AnnualYield>>,
    sessions: &[SessionDate],
) -> (Result<Series, RiskFreeRefusal>, Option<SourceDigest>) {
    let (yields, bodies) = fetched.into_parts();
    let body = bodies.concat();
    let digest = match body.is_empty() {
        true => None,
        false => match keep_response(records, &body) {
            Ok(digest) => Some(digest),
            Err(error) => {
                tracing::error!(%error, "Yields response was not kept");
                None
            }
        },
    };
    let rates = yields.map_err(RiskFreeRefusal::Fetch).and_then(|yields| {
        daily_rates(&yields, sessions.iter().copied()).map_err(RiskFreeRefusal::Rates)
    });
    (rates, digest)
}

/// The founders' attribution file, `None` when the profile bucket holds none; listed before it is read, since the
/// trader's grant answers a read of a missing key refused rather than absent.
async fn read_attribution(profile: &Bucket) -> Result<Option<Attribution>, BooksRefusal> {
    let unread = |cause: String| BooksRefusal::AttributionUnread { cause };
    let key = ConfigurationKey::CapitalFlows;
    let listed = profile
        .list(&SeriesPrefix::capital_flows())
        .await
        .map_err(|error| unread(error.to_string()))?;
    if !listed.contains(&ObjectKey::path(&key)) {
        return Ok(None);
    }
    let bytes = profile
        .get(&key)
        .await
        .map_err(|error| unread(error.to_string()))?
        .ok_or_else(|| unread("the attribution file was listed but is gone".to_string()))?;
    let text = String::from_utf8(bytes).map_err(|error| unread(error.to_string()))?;
    Attribution::parse(&text)
        .map(Some)
        .map_err(BooksRefusal::Attribution)
}

/// The books' records over `range` and the day after it: each day's trader journal, read by `read_trader` beside the
/// sessions `shipped` lists so a replaced host still finds what another run journaled, and each operator journal
/// `backfills` lists in `range`, read by `read_operator`. A failed listing refuses the books, since the journals read
/// without it could fold silently short.
async fn journaled_through(
    range: SessionRange,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    backfills: Result<BTreeSet<SessionDate>, BucketError>,
    read_trader: impl AsyncFn(
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
    read_operator: impl AsyncFn(SessionDate) -> Result<Vec<ReadLine>, SessionJournalRefusal>,
) -> Result<JournaledBooks, BooksRefusal> {
    let unlisted = |error: BucketError| BooksRefusal::JournalsUnlisted {
        cause: error.to_string(),
    };
    let unread = |session: SessionDate| {
        move |cause: SessionJournalRefusal| BooksRefusal::JournalUnread {
            session,
            cause: cause.to_string(),
        }
    };
    let (shipped, backfills) = (shipped.map_err(unlisted)?, backfills.map_err(unlisted)?);
    let mut books = JournaledBooks::default();
    let mut session = range.first();
    // The day after the range holds the last session's equity when its close was kept past Eastern midnight.
    while session <= range.last().plus_calendar_days(1) {
        let lines = read_trader(&shipped, session)
            .await
            .map_err(unread(session))?;
        books.read_trader(&lines.lines());
        session = session.plus_calendar_days(1);
    }
    for session in backfills.range(range.first()..=range.last()) {
        let lines = read_operator(*session).await.map_err(unread(*session))?;
        books.read_operator(&lines);
    }
    Ok(books)
}

/// Journals one of the books' records, refused as `JournalUnwritten` so a lost record fails the run like any refusal.
fn append_books(journal: &mut Journal, observation: Observation) -> Result<(), BooksRefusal> {
    let event_type = observation.event_type();
    journal
        .append(Utc::now(), observation)
        .map_err(|error| BooksRefusal::JournalUnwritten {
            event_type: event_type.to_string(),
            cause: error.to_string(),
        })
}

/// The previous session's one-minute trade bars of `symbols` as the archive derived them, folded into a state beside
/// their `decision` bars, with each symbol's last close among them.
async fn previous_bars(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    symbols: &BTreeSet<Symbol>,
    decision: DecisionInterval,
) -> Result<(MarketState, BTreeMap<Symbol, Price>), PreviousRefusal> {
    let previous = calendar
        .previous_trading_day(today)
        .ok_or(PreviousRefusal::NoTradingDay { today })?;
    let key = TradesKey::new(Provider::Alpaca, BarInterval::OneMinute, previous);
    let bytes = match archive
        .get(&Key::from(key))
        .await
        .map_err(PreviousRefusal::Bucket)?
    {
        Some(bytes) => bytes,
        None => return Err(PreviousRefusal::NotArchived { key }),
    };
    let (bars, _) = match trade_bars::decode(&key, bytes) {
        Ok(decoded) => decoded,
        Err(refusal) => return Err(PreviousRefusal::Decode { key, refusal }),
    };
    let bars: Vec<_> = bars
        .into_rows()
        .into_iter()
        .filter(|bar| symbols.contains(bar.symbol()))
        .collect();
    let closes = last_closes(&bars);
    Ok((warm(bars, symbols, decision), closes))
}

/// Streams the quotes and trades of the decoder's names, sending each frame's events to the session and keeping its
/// trades in `tape`, connecting again `RECONNECT_WAIT` after the stream stops or refuses, for as long as the run lasts.
/// A stop sends the stream's loss, stamped with the latest event sent so far, or the host's clock before any, and opens
/// the tape's down span, which the next subscription closes. Undecoded messages are warned of as they mount.
async fn stream_ticks(
    alpaca: Alpaca,
    decoder: Decoder,
    tape: Arc<StreamedTape>,
    sender: UnboundedSender<Streamed>,
) {
    let symbols = decoder.subscribed();
    let mut latest: Option<DateTime<Utc>> = None;
    let mut undecoded: Tally<Undecoded> = Tally::default();
    let mut casts = RefusedCasts::default();
    let mut first = true;
    loop {
        match alpaca.stream(&symbols, &symbols).await {
            Ok(mut stream) => {
                let subscribed = Utc::now();
                let is_first = std::mem::take(&mut first);
                tape.subscribed(subscribed);
                tracing::info!(
                    symbols = symbols.len(),
                    %subscribed,
                    first = is_first,
                    "Stream subscribed"
                );
                let sent = match is_first {
                    true => Streamed::Subscribed { at: subscribed },
                    false => Streamed::Resubscribed { at: subscribed },
                };
                if sender.send(sent).is_err() {
                    return;
                }
                loop {
                    match stream.next().await {
                        Ok(messages) => {
                            let arrived = Utc::now();
                            let before = mounting(&undecoded);
                            let uncast = casts.is_empty();
                            let events: Vec<_> = decoder
                                .frame(messages, &tape, &mut undecoded, &mut casts)
                                .into_iter()
                                .map(|keyed| keyed.with_arrived(arrived))
                                .collect();
                            if crosses_warning(before, mounting(&undecoded)) {
                                tracing::warn!(?undecoded, "Undecoded messages mounting");
                            }
                            if uncast && !casts.is_empty() {
                                tracing::warn!(?casts, "Streamed value did not cast");
                            }
                            latest = latest.max(events.iter().map(|keyed| keyed.known_at()).max());
                            if send_events(&sender, events).is_err() {
                                return;
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, ?undecoded, ?casts, "Stream stopped");
                            tape.lost(Utc::now());
                            let at = latest.unwrap_or_else(Utc::now);
                            if sender.send(Streamed::Lost { at }).is_err() {
                                return;
                            }
                            break;
                        }
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "Stream not opened"),
        }
        tokio::time::sleep(RECONNECT_WAIT).await;
    }
}

/// Everything the stream has sent and the session not yet taken, so a backlog behind a long decision folds as one.
fn queued(receiver: &mut UnboundedReceiver<Streamed>) -> Vec<Streamed> {
    std::iter::from_fn(|| receiver.try_recv().ok()).collect()
}

/// Waits for `wake`, at once when it has passed, and forever when there is none.
async fn sleep_until_wake(wake: Option<DateTime<Utc>>) {
    match wake {
        Some(wake) => sleep_until(wake).await,
        None => std::future::pending().await,
    }
}

/// Waits for `instant`, returning at once when it has passed.
async fn sleep_until(instant: DateTime<Utc>) {
    if let Ok(wait) = (instant - Utc::now()).to_std() {
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use fund::common::book::Cash;
    use fund::common::capital::{CapitalFlow, FlowId, FlowKind};
    use fund::common::cost::PerShare;
    use fund::common::viability::{Coverage, ViabilityTally};
    use fund::execution::{JournalFailure, ReconcileFailure};

    /// Read-only, under secretspec: the archive's SPY daily bars and Massive's yields over 2026-08-03 to 2026-12-11
    /// beside a synthetic book alternating +20bp and 0, so the record's index and rate seam is read on real data.
    #[tokio::test]
    #[ignore = "reads the live archive, Massive and the Alpaca calendar; run deliberately under secretspec"]
    async fn live_the_record_reads_the_archived_index_and_the_published_rate() {
        let archive = Bucket::archive(&aws_config::load_from_env().await).unwrap();
        let alpaca = Alpaca::from_environment(reqwest::Client::new()).unwrap();
        let session =
            |month, day| SessionDate::from_date(NaiveDate::from_ymd_opt(2026, month, day).unwrap());
        let range = SessionRange::new(session(8, 3), session(12, 11)).unwrap();
        let calendar = alpaca.calendar(range).await.unwrap();
        let sessions = calendar.trading_days_in_range(range);
        let index = index_series(&archive, &sessions, &calendar).await.unwrap();
        let records =
            std::env::temp_dir().join(format!("fund-live-record-{}", uuid::Uuid::new_v4()));
        let (rates, yields) = risk_free_rates(&sessions, &records).await;
        let rates = rates.unwrap();
        assert!(yields.is_some());
        std::fs::remove_dir_all(&records).unwrap();
        let measured: Vec<SessionDate> = index
            .readings()
            .iter()
            .filter_map(|(session, reading)| reading.map(|_| *session))
            .collect();
        assert_eq!(measured, sessions[1..]);
        // A 3-month yield between 1% and 8% a year is between 0.4bp and 3.2bp a session.
        assert!(
            rates
                .readings()
                .values()
                .all(|rate| rate.is_some_and(|rate| (0.00004..0.00032).contains(&rate))),
            "{rates:?}"
        );
        let returns = Series::new(sessions[1..].iter().enumerate().map(|(position, session)| {
            (*session, Some(if position % 2 == 0 { 0.002 } else { 0.0 }))
        }))
        .unwrap();
        let record = fund::common::performance::live_record(&returns, &index, &rates).unwrap();
        let interval = record.interval().unwrap();
        println!("{:?} {interval:?}", record.index());
        assert!(interval.lower() < interval.margin() && interval.margin() < interval.upper());
    }

    /// A broker error for tests that need one, whose display reads `timed out`.
    fn unanswered() -> BrokerError {
        BrokerError::Unanswered {
            cause: "timed out".to_string(),
        }
    }

    fn disk_full() -> io::Error {
        io::Error::other("disk full")
    }

    fn previous_key() -> TradesKey {
        TradesKey::new(
            Provider::Alpaca,
            BarInterval::OneMinute,
            SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap()),
        )
    }

    const PREVIOUS_PATH: &str = "data/equity/stage=parsed/trades/provider=alpaca/interval=one_minute/year=2026/month=10/day=07/data.parquet";

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// Only the universe's ranked names are read: a name held or filled outside it is ranked but watched, and a
    /// universe name the ranking missed is watched too.
    #[test]
    fn test_only_the_universes_ranked_names_are_read() {
        let universe = BTreeSet::from([symbol("AAPL"), symbol("MSFT")]);
        let symbols = BTreeSet::from([
            symbol("AAPL"),
            symbol("MSFT"),
            symbol("SPY"),
            symbol("TSLA"),
        ]);
        let ranked = [symbol("AAPL"), symbol("SPY"), symbol("TSLA")];
        let read = traded(&universe, &ranked);
        assert_eq!(read, BTreeSet::from([&symbol("AAPL")]));
        assert_eq!(
            unranked(&symbols, read),
            BTreeSet::from([symbol("MSFT"), symbol("SPY"), symbol("TSLA")])
        );
    }

    #[test]
    fn test_unranked_names_are_those_without_a_context() {
        let symbols = BTreeSet::from([symbol("AAPL"), symbol("MSFT"), symbol("SPY")]);
        let aapl = symbol("AAPL");
        let spy = symbol("SPY");
        assert_eq!(
            unranked(&symbols, BTreeSet::from([&aapl, &spy])),
            BTreeSet::from([symbol("MSFT")])
        );
    }

    #[test]
    fn test_the_grace_runs_five_minutes_past_the_close() {
        let close: DateTime<Utc> = "2026-10-08T20:00:00Z".parse().unwrap();
        let remaining = ["19:59:00", "20:00:00", "20:04:59", "20:05:00", "20:06:00"]
            .map(|time| grace_remaining(format!("2026-10-08T{time}Z").parse().unwrap(), close));
        assert_eq!(
            remaining,
            [
                Some(Duration::from_secs(360)),
                Some(Duration::from_secs(300)),
                Some(Duration::from_secs(1)),
                None,
                None,
            ]
        );
    }

    #[test]
    fn test_queued_takes_everything_sent_in_order() {
        let (sender, mut receiver) = unbounded_channel();
        let first: DateTime<Utc> = "2026-10-08T14:00:00Z".parse().unwrap();
        let second: DateTime<Utc> = "2026-10-08T14:00:01Z".parse().unwrap();
        sender.send(Streamed::Lost { at: first }).unwrap();
        sender.send(Streamed::Lost { at: second }).unwrap();
        assert_eq!(
            queued(&mut receiver),
            vec![Streamed::Lost { at: first }, Streamed::Lost { at: second }]
        );
        assert_eq!(queued(&mut receiver), Vec::new());
    }

    #[tokio::test(start_paused = true)]
    async fn test_no_wake_waits_forever() {
        let waited = tokio::time::timeout(Duration::from_secs(3_600), sleep_until_wake(None)).await;
        assert!(waited.is_err());
    }

    #[test]
    fn test_each_start_refusal_displays_its_cause() {
        let close: DateTime<Utc> = "2026-10-08T20:00:00Z".parse().unwrap();
        let displayed = [
            StartRefusal::Bucket(VariableRefusal::Missing { name: "BUCKET" }),
            StartRefusal::Alpaca(VariableRefusal::Missing { name: "KEY" }),
            StartRefusal::PlaybookUnread(BucketError::Get {
                path: "configuration/playbook.toml".to_string(),
                reason: "throttled".to_string(),
            }),
            StartRefusal::PlaybookAbsent {
                key: ConfigurationKey::Playbook,
            },
            StartRefusal::PlaybookNotText(String::from_utf8(vec![0xff]).unwrap_err()),
            StartRefusal::Playbook(PlaybookRefusal::Empty),
            StartRefusal::Calendar(FetchError::Refused {
                status: 503,
                body: "busy".to_string(),
            }),
            StartRefusal::AfterClose { close },
            StartRefusal::Conditions(SnapshotError::Absent),
            StartRefusal::QuoteConditions(SnapshotError::Absent),
            StartRefusal::Daily(DailyRefusal::NoDetails {
                today: SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 8).unwrap()),
            }),
            StartRefusal::ModelAbsent {
                key: ConfigurationKey::Playbook,
            },
            StartRefusal::Book(unanswered()),
            StartRefusal::Fills(unanswered()),
            StartRefusal::FillsMoved {
                before: 3,
                after: 4,
            },
            StartRefusal::PreviousSession(PreviousRefusal::NotArchived {
                key: previous_key(),
            }),
            StartRefusal::Opening(ValuationRefusal::Unpriced {
                symbol: Symbol::new("AAPL").unwrap(),
            }),
            StartRefusal::Journal(disk_full()),
        ]
        .map(|refusal| refusal.to_string());
        assert_eq!(
            displayed,
            [
                "the archive client refused: BUCKET is not set",
                "the Alpaca client refused: KEY is not set",
                "the playbook was not read: reading configuration/playbook.toml failed: throttled",
                "no playbook is uploaded at configuration/playbook.toml",
                "the playbook is not UTF-8 text: invalid utf-8 sequence of 1 bytes from index 0",
                "the playbook was refused: the playbook has no entries",
                "the calendar was not read: refused with 503: busy",
                "the session closed at 2026-10-08 20:00:00 UTC",
                "the conditions were not read: no conditions table in the archive",
                "the quote conditions were not read: no conditions table in the archive",
                "no security details snapshot before 2026-10-08",
                "no model is uploaded at configuration/playbook.toml",
                "the book was not read: the order submission got no answer: timed out",
                "the session's fills were not read: the order submission got no answer: timed out",
                "the session's fills moved from 3 to 4 while the book was read",
                &format!("{PREVIOUS_PATH} is not archived"),
                "the opening was not valued: the book holds AAPL with no price",
                "the journal refused a write: disk full",
            ]
        );
    }

    #[test]
    fn test_each_previous_refusal_displays_its_cause() {
        let displayed = [
            PreviousRefusal::NoTradingDay {
                today: SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 8).unwrap()),
            },
            PreviousRefusal::Bucket(BucketError::Get {
                path: "a/b".to_string(),
                reason: "timed out".to_string(),
            }),
            PreviousRefusal::NotArchived {
                key: previous_key(),
            },
            PreviousRefusal::Decode {
                key: previous_key(),
                refusal: parquet::DecodeRefusal::File(parquet::ReadRefusal::Layout {
                    version: "9".to_string(),
                }),
            },
        ]
        .map(|refusal| refusal.to_string());
        assert_eq!(
            displayed,
            [
                "no trading day in the 120 days before 2026-10-08",
                "the previous session was not read: reading a/b failed: timed out",
                &format!("{PREVIOUS_PATH} is not archived"),
                &format!("{PREVIOUS_PATH} not decoded: the file is written under layout 9"),
            ]
        );
    }

    #[test]
    fn test_each_trading_stop_displays_its_cause() {
        let displayed = [
            TradingStop::Session(SessionError::Journal(JournalFailure::before_any_order(
                disk_full(),
            ))),
            TradingStop::Session(SessionError::Reconcile(ReconcileFailure::Journal(
                JournalFailure::before_any_order(disk_full()),
            ))),
            TradingStop::Session(SessionError::Reconcile(ReconcileFailure::Unread(
                unanswered(),
            ))),
            TradingStop::Book(unanswered()),
            TradingStop::Terminated,
        ]
        .map(|stop| stop.to_string());
        assert_eq!(
            displayed,
            [
                "the journal refused a write after 0 orders: disk full",
                "the journal refused a write after 0 orders: disk full",
                "the broker's book was not read to reconcile: the order submission got no answer: timed out",
                "the book was not read at the close: the order submission got no answer: timed out",
                "the host sent the run its terminate signal",
            ]
        );
    }

    /// A terminate signal while trading ends it as a stop, which the tail after it reads as any other, and trading that
    /// ends first is left as it ended.
    #[tokio::test(start_paused = true)]
    async fn test_a_terminate_signal_ends_trading_into_the_tail() {
        let stopped = until_terminated(std::future::pending(), async {}).await;
        assert!(matches!(
            stopped,
            Err(Stopped::Trading(TradingStop::Terminated))
        ));
        assert_eq!(ending(&stopped), SessionEnding::StoppedTrading);
        let ran = until_terminated(async { Ok(Ran::ToTheClose) }, std::future::pending()).await;
        assert_eq!(ending(&ran), SessionEnding::ToTheClose);
    }

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
    }

    fn lines(text: &str) -> Vec<ReadLine> {
        fund::common::journal::read(text)
    }

    /// The line `observation` makes as the first record of a run on `day`.
    fn record_line(day: SessionDate, observation: Observation) -> ReadLine {
        let record = fund::common::journal::Record::new(
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(1)),
            std::num::NonZeroU64::new(1).unwrap(),
            day.regular_close(),
            None,
            observation,
        );
        lines(&record.encode()).remove(0)
    }

    /// The equity a run of `day` observed, as its journal line reads back.
    fn equity_line(day: SessionDate, dollars: i128) -> ReadLine {
        record_line(
            day,
            Observation::EquityObserved(EquityObserved::new(
                day,
                Cash::from_units(dollars * Cash::PER_DOLLAR),
                day.regular_close(),
                SessionEnding::ToTheClose,
            )),
        )
    }

    /// An operator's backfill of `day`, journaled on `written`.
    fn backfill_line(written: SessionDate, day: SessionDate, dollars: i128) -> ReadLine {
        record_line(
            written,
            Observation::EquityObserved(
                EquityObserved::backfilled(
                    day,
                    Cash::from_units(dollars * Cash::PER_DOLLAR),
                    written.regular_close(),
                )
                .unwrap(),
            ),
        )
    }

    /// The flows a run of `day` read, each a deposit of `dollars` dated `day` under its id.
    fn flows_line(day: SessionDate, flows: &[(&str, i128)]) -> ReadLine {
        let flows = flows
            .iter()
            .map(|(id, dollars)| {
                CapitalFlow::new(
                    FlowId::new(id.to_string()).unwrap(),
                    FlowKind::Deposit,
                    day,
                    None,
                    Cash::from_units(dollars * Cash::PER_DOLLAR),
                )
                .unwrap()
            })
            .collect();
        record_line(
            day,
            Observation::CapitalFlowsRead(CapitalFlowsRead::new(flows)),
        )
    }

    fn equity_of(books: &JournaledBooks) -> Vec<(SessionDate, i128)> {
        books
            .equity()
            .iter()
            .map(|(day, observed)| (*day, observed.equity().units() / Cash::PER_DOLLAR))
            .collect()
    }

    /// A session this host holds no journal of is observed from the copy another host shipped, and a journal that
    /// does not read refuses the books under its session.
    #[tokio::test]
    async fn test_the_books_observe_equity_only_a_shipped_journal_holds() {
        let listed = BTreeSet::from([session(6)]);
        let range = SessionRange::new(session(5), session(7)).unwrap();
        let none = async |_| -> Result<Vec<ReadLine>, SessionJournalRefusal> { Ok(Vec::new()) };
        let books = journaled_through(
            range,
            Ok(listed),
            Ok(BTreeSet::new()),
            async |listed, day| {
                let local = match day == session(7) {
                    true => vec![equity_line(day, 1_200)],
                    false => Vec::new(),
                };
                let shipped = match listed.contains(&day) {
                    true => Some(vec![equity_line(day, 1_100)]),
                    false => None,
                };
                Ok(SessionLines::of(local, shipped))
            },
            none,
        )
        .await
        .unwrap();
        assert_eq!(
            equity_of(&books),
            [(session(6), 1_100), (session(7), 1_200)]
        );
        assert_eq!(
            journaled_through(
                range,
                Ok(BTreeSet::new()),
                Ok(BTreeSet::new()),
                async |_, day| Err(SessionJournalRefusal::ListedButGone { session: day }),
                none,
            )
            .await,
            Err(BooksRefusal::JournalUnread {
                session: session(5),
                cause: "the journal of 2026-10-05 was listed but is gone".to_string()
            })
        );
    }

    /// A last session whose close was kept past Eastern midnight is read from the next day's journal, under itself.
    #[tokio::test]
    async fn test_the_books_read_a_close_kept_past_midnight() {
        let range = SessionRange::new(session(5), session(6)).unwrap();
        let kept = Observation::EquityObserved(EquityObserved::new(
            session(6),
            Cash::from_units(1_100 * Cash::PER_DOLLAR),
            session(7).midnight(),
            SessionEnding::ToTheClose,
        ));
        let journaled = BTreeMap::from([
            (session(5), vec![equity_line(session(5), 1_000)]),
            (session(7), vec![record_line(session(7), kept)]),
        ]);
        let books = journaled_through(
            range,
            Ok(BTreeSet::new()),
            Ok(BTreeSet::new()),
            async |_, day| {
                let local = journaled.get(&day).cloned().unwrap_or_default();
                Ok(SessionLines::of(local, None))
            },
            async |_| -> Result<Vec<ReadLine>, SessionJournalRefusal> { Ok(Vec::new()) },
        )
        .await
        .unwrap();
        assert_eq!(
            equity_of(&books),
            [(session(5), 1_000), (session(6), 1_100)]
        );
    }

    /// The books read history from the journals alone: the 6th's equity, which no run observed and an operator
    /// backfilled on the 8th, comes from records; an operator journal outside the range is never read, and one listed
    /// but gone refuses the books under its session.
    #[tokio::test]
    async fn test_the_books_fold_history_from_records_and_backfills() {
        let range = SessionRange::new(session(5), session(8)).unwrap();
        let journaled = BTreeMap::from([
            (
                session(5),
                vec![
                    flows_line(session(5), &[("a-1", 600)]),
                    equity_line(session(5), 600),
                ],
            ),
            (session(7), vec![equity_line(session(7), 1_000)]),
            (
                session(8),
                vec![
                    flows_line(session(8), &[("b-1", 400)]),
                    equity_line(session(8), 1_050),
                ],
            ),
        ]);
        let read_trader = async |_: &BTreeSet<SessionDate>, day: SessionDate| {
            let local = journaled.get(&day).cloned().unwrap_or_default();
            Ok(SessionLines::of(local, None))
        };
        let read_operator = async |day: SessionDate| match day == session(8) {
            true => Ok(vec![backfill_line(day, session(6), 610)]),
            false => panic!("the operator journal of {day} was read"),
        };
        let books = journaled_through(
            range,
            Ok(BTreeSet::new()),
            Ok(BTreeSet::from([session(2), session(8), session(9)])),
            read_trader,
            read_operator,
        )
        .await
        .unwrap();
        assert_eq!(
            equity_of(&books),
            [
                (session(5), 600),
                (session(6), 610),
                (session(7), 1_000),
                (session(8), 1_050)
            ]
        );
        assert_eq!(
            journaled_through(
                range,
                Ok(BTreeSet::new()),
                Ok(BTreeSet::from([session(8)])),
                read_trader,
                async |day| Err(SessionJournalRefusal::ListedButGone { session: day }),
            )
            .await,
            Err(BooksRefusal::JournalUnread {
                session: session(8),
                cause: "the journal of 2026-10-08 was listed but is gone".to_string()
            })
        );
    }

    /// A shipped listing that failed refuses the books rather than fold this host's journals alone, which could hold
    /// an earlier run's equity in place of the one another host shipped, and so does a failed listing of backfills.
    #[tokio::test]
    async fn test_the_books_refuse_when_the_shipped_journals_were_not_listed() {
        let range = SessionRange::new(session(5), session(7)).unwrap();
        let failed = |series| BucketError::List {
            series,
            reason: "listing the journals failed".to_string(),
        };
        for (shipped, backfills) in [
            (
                Err(failed(SeriesPrefix::journals(Host::Trader))),
                Ok(BTreeSet::new()),
            ),
            (
                Ok(BTreeSet::new()),
                Err(failed(SeriesPrefix::operator_journals())),
            ),
        ] {
            let refused = journaled_through(
                range,
                shipped,
                backfills,
                async |_, day| Ok(SessionLines::of(vec![equity_line(day, 1_000)], None)),
                async |_| Ok(Vec::new()),
            )
            .await;
            match refused {
                Err(BooksRefusal::JournalsUnlisted { cause }) => {
                    assert!(cause.contains("listing the journals failed"), "{cause}");
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// A books record the journal refuses refuses the books, so the run fails and the alarm fires.
    #[test]
    fn test_an_unwritten_books_record_refuses_the_books() {
        let directory = std::env::temp_dir().join(format!("fund-books-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::new_v4()),
        )
        .unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
        let refused = append_books(
            &mut journal,
            Observation::EquityObserved(EquityObserved::new(
                session(5),
                Cash::default(),
                session(5).regular_close(),
                SessionEnding::Halted,
            )),
        );
        match refused {
            Err(BooksRefusal::JournalUnwritten { event_type, .. }) => {
                assert_eq!(event_type, "equity_observed");
            }
            other => panic!("{other:?}"),
        }
    }

    /// The boot listing is journaled against a ledger without rows before today as every listed session unledgered, and
    /// a journal that refuses the comparison leaves the books kept, since the comparison gates nothing.
    #[test]
    fn test_the_traded_listing_is_journaled_against_the_ledger() {
        let directory =
            std::env::temp_dir().join(format!("fund-compared-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::new_v4()),
        )
        .unwrap();
        let listed = BTreeSet::from([session(5), session(6)]);
        journal_traded_compared(&listed, &[], session(7), &mut journal);
        let text: String = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
            .collect();
        let read = lines(&text);
        let mut compared = Vec::new();
        let unread = fund::common::journal::observations(&read, |_, observation| {
            if observation.event_type() == "traded_sessions_compared" {
                compared.push(serde_json::to_value(&observation).unwrap()["payload"].clone());
            }
        });
        assert!(unread.is_empty());
        assert_eq!(
            compared,
            [serde_json::json!({
                "listed": 2,
                "unledgered": ["2026-10-05", "2026-10-06"],
                "unlisted": []
            })]
        );
        std::fs::remove_dir_all(&directory).unwrap();
        journal_traded_compared(&listed, &[], session(7), &mut journal);
    }

    /// The listing is every shipped session from the inception to yesterday, and each way it is not read carries its own
    /// unread cause: no listing, no attribution file, one without an inception, and one that was not read.
    #[test]
    fn test_each_unread_traded_listing_carries_its_cause() {
        let shipped: Result<BTreeSet<SessionDate>, BucketError> = Ok(BTreeSet::from([
            session(1),
            session(5),
            session(6),
            session(8),
        ]));
        let set = || {
            Attribution::parse("inception = 2026-10-05\n")
                .map(Some)
                .map_err(BooksRefusal::Attribution)
        };
        assert_eq!(
            traded_listing_of(&shipped, set(), session(8)),
            Ok(BTreeSet::from([session(5), session(6)]))
        );
        let unlisted = Err(BucketError::List {
            series: SeriesPrefix::journals(Host::Trader),
            reason: "listing failed".to_string(),
        });
        match traded_listing_of(&unlisted, set(), session(8)) {
            Err(TradedListingUnread::SessionsUnlisted { cause }) => {
                assert!(cause.contains("listing failed"), "{cause}");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            traded_listing_of(&shipped, Ok(None), session(8)),
            Err(TradedListingUnread::InceptionUnknown)
        );
        assert_eq!(
            traded_listing_of(
                &shipped,
                Ok(Some(Attribution::parse("").unwrap())),
                session(8)
            ),
            Err(TradedListingUnread::InceptionUnknown)
        );
        assert_eq!(
            traded_listing_of(
                &shipped,
                Err(BooksRefusal::AttributionUnread {
                    cause: "the attribution file was listed but is gone".to_string()
                }),
                session(8)
            ),
            Err(TradedListingUnread::AttributionUnread {
                cause:
                    "the attribution file was not read: the attribution file was listed but is gone"
                        .to_string()
            })
        );
    }

    #[test]
    fn test_ending_journals_each_way_a_session_ends() {
        let close: DateTime<Utc> = "2026-10-08T20:00:00Z".parse().unwrap();
        let journaled = [
            Ok(Ran::NoSession),
            Ok(Ran::ToTheClose),
            Ok(Ran::Halted(HaltCause::Diverged)),
            Ok(Ran::HeldAtTheClose { positions: 3 }),
            Err(Stopped::BeforeTheOpen(StartRefusal::AfterClose { close })),
            Err(Stopped::Trading(TradingStop::Book(unanswered()))),
        ]
        .map(|traded| serde_json::to_string(&ending(&traded)).unwrap());
        assert_eq!(
            journaled,
            [
                r#""no_session""#,
                r#""to_the_close""#,
                r#""halted""#,
                r#"{"held_at_the_close":{"positions":3}}"#,
                r#""stopped_before_the_open""#,
                r#""stopped_trading""#,
            ]
        );
    }

    /// Only a daily bar key names a session to read; a minute bar, a quote and a stray path do not.
    #[test]
    fn test_only_listed_daily_bars_name_a_session() {
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 12, 11).unwrap());
        let path = |interval| Key::from(TradesKey::new(Provider::Alpaca, interval, session)).path();
        assert_eq!(
            listed_bar_sessions(&[
                path(BarInterval::OneDay),
                path(BarInterval::OneMinute),
                "data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/stray"
                    .to_string(),
            ]),
            BTreeSet::from([session])
        );
    }

    /// The yields response is kept under its digest whether or not it reads, and the digest names exactly those bytes.
    #[test]
    fn test_the_yields_response_is_kept_under_the_digest_journaled() {
        let records =
            std::env::temp_dir().join(format!("fund-trader-yields-{}", uuid::Uuid::new_v4()));
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 11, 6).unwrap());
        let body = b"{\"results\":[]}".to_vec();
        let yields = BTreeMap::from([(
            NaiveDate::from_ymd_opt(2026, 11, 5).unwrap(),
            AnnualYield::new(5.04).unwrap(),
        )]);
        let (rates, digest) = rates_kept(
            &records,
            Fetched::new(Ok(yields), vec![body.clone()]),
            &[session],
        );
        assert!((rates.unwrap().readings()[&session].unwrap() - 0.0002).abs() < 1e-15);
        let digest = digest.unwrap();
        assert_eq!(
            std::fs::read(records.join(format!("risk_free_rate_{}.json", digest.as_str())))
                .unwrap(),
            body
        );
        let refused = FetchError::Malformed {
            reason: "unreadable".to_string(),
        };
        let (rates, unread) = rates_kept(
            &records,
            Fetched::new(Err(refused.clone()), vec![b"not the yields".to_vec()]),
            &[session],
        );
        assert_eq!(rates, Err(RiskFreeRefusal::Fetch(refused.clone())));
        assert!(
            records
                .join(format!("risk_free_rate_{}.json", unread.unwrap().as_str()))
                .exists()
        );
        assert_eq!(
            rates_kept(&records, Fetched::new(Err(refused), Vec::new()), &[session]).1,
            None
        );
        std::fs::remove_dir_all(&records).unwrap();
    }

    /// An unread record is journaled with its typed cause, its account and its digest, and reads back as written.
    #[test]
    fn test_an_unread_live_record_is_journaled_with_its_cause() {
        use fund::common::journal::RunId;
        let directory =
            std::env::temp_dir().join(format!("fund-trader-record-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(uuid::Uuid::from_u128(3))).unwrap();
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 12, 11).unwrap());
        let record = LiveRecordRead::new(
            "2026-12-11T21:10:00Z".parse().unwrap(),
            LedgerAccount::Paper,
            None,
            LiveRecordReading::IndexUnread {
                cause: IndexReadRefusal::Undecoded {
                    session,
                    provider: Provider::Alpaca,
                },
            },
        );
        append_live_record(&mut journal, record.clone());
        let mut journaled = Vec::new();
        for entry in std::fs::read_dir(&directory).unwrap() {
            let lines = fund::common::journal::read(
                &std::fs::read_to_string(entry.unwrap().path()).unwrap(),
            );
            let unread = fund::common::journal::observations(&lines, |_, observation| {
                journaled.push(observation)
            });
            assert!(unread.is_empty());
        }
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(journaled, [Observation::LiveRecordRead(Box::new(record))]);
    }

    /// A listing refused at boot journals its refusal under its stored name, and one that read journals nothing.
    #[test]
    fn test_a_refused_traded_listing_is_journaled_under_its_name() {
        use fund::common::journal::RunId;
        let directory =
            std::env::temp_dir().join(format!("fund-trader-listing-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(&directory, RunId::new(uuid::Uuid::from_u128(4))).unwrap();
        journal_traded_listing(&Ok(BTreeSet::new()), &mut journal);
        journal_traded_listing(&Err(TradedListingUnread::InceptionUnknown), &mut journal);
        let mut texts = Vec::new();
        for entry in std::fs::read_dir(&directory).unwrap() {
            texts.push(std::fs::read_to_string(entry.unwrap().path()).unwrap());
        }
        std::fs::remove_dir_all(&directory).unwrap();
        let lines: Vec<&str> = texts.iter().flat_map(|text| text.lines()).collect();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].contains(
                r#""event_type":"traded_sessions_unlisted","payload":"inception_unknown""#
            ),
            "{}",
            lines[0]
        );
        let mut journaled = Vec::new();
        let read = fund::common::journal::read(&texts.concat());
        let unread = fund::common::journal::observations(&read, |_, observation| {
            journaled.push(observation)
        });
        assert!(unread.is_empty(), "{unread:?}");
        assert_eq!(
            journaled,
            [Observation::TradedSessionsUnlisted(
                TradedListingUnread::InceptionUnknown
            )]
        );
    }

    /// Every markout handed over is journaled, one record each.
    #[test]
    fn test_each_markout_is_journaled() {
        use fund::common::journal::RunId;
        use fund::common::order::{ClientOrderId, FillId, Marked, MarkoutHorizon, OrderFilled};
        let ended = Marked::Ended {
            ended_at: "2026-10-06T14:05:00Z".parse().unwrap(),
            ending: SessionEnding::StoppedTrading,
        };
        let directory =
            std::env::temp_dir().join(format!("fund-trader-markouts-{}", uuid::Uuid::new_v4()));
        let run = RunId::new(uuid::Uuid::from_u128(2));
        let mut journal = Journal::open(&directory, run).unwrap();
        let filled = |fill: &str| {
            OrderFilled::new(
                ClientOrderId::new(run, 7),
                FillId::new(fill.to_string()),
                "2026-10-06T14:00:01Z".parse().unwrap(),
                fund::common::market::Shares::whole(2).unwrap(),
                Price::from_ticks(10_000_000).unwrap(),
            )
        };
        journal_markouts(
            vec![
                MarkoutRead::new(&filled("fill-1"), MarkoutHorizon::from_seconds(60), ended),
                MarkoutRead::new(&filled("fill-2"), MarkoutHorizon::from_seconds(60), ended),
            ],
            &mut journal,
        );
        let mut journaled = Vec::new();
        for entry in std::fs::read_dir(&directory).unwrap() {
            let contents = std::fs::read_to_string(entry.unwrap().path()).unwrap();
            journaled.extend(
                contents
                    .lines()
                    .filter(|line| line.contains("\"markout_read\""))
                    .map(|line| ["fill-1", "fill-2"].map(|fill| line.contains(fill))),
            );
        }
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(journaled, [[true, false], [false, true]]);
    }

    /// The line `observation` makes as run `run`'s record at `sequence`, journaled at `at`.
    fn run_line(run: u128, sequence: u64, at: &str, observation: Observation) -> ReadLine {
        let record = fund::common::journal::Record::new(
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(run)),
            std::num::NonZeroU64::new(sequence).unwrap(),
            at.parse().unwrap(),
            None,
            observation,
        );
        lines(&record.encode()).remove(0)
    }

    /// Today's journal as this host's own lines and the copy `shipped` holds, when `listed` lists today.
    async fn merged(
        journal: &Journal,
        listed: &BTreeSet<SessionDate>,
        today: SessionDate,
        shipped: &[ReadLine],
    ) -> Result<SessionLines, SessionJournalRefusal> {
        let local = journal
            .session_lines(today)
            .map_err(SessionJournalRefusal::Local)?;
        Ok(SessionLines::of(
            local,
            listed.contains(&today).then(|| shipped.to_vec()),
        ))
    }

    /// A host replacing one that stopped mid-session reads the earlier run's opening from its shipped copy, so it
    /// resumes rather than reading its run as the whole session; it carries the earlier run's tally only once that run
    /// journaled one, a listing that failed reads this host's journal alone, and a journal that did not read either
    /// reads the coverage from the fills.
    #[tokio::test]
    async fn test_a_replaced_host_resumes_the_session_its_shipped_copy_opened() {
        let directory =
            std::env::temp_dir().join(format!("fund-trader-carry-{}", uuid::Uuid::new_v4()));
        let journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(9)),
        )
        .unwrap();
        let today = session(6);
        let started: DateTime<Utc> = "2026-10-06T14:25:00Z".parse().unwrap();
        let opened = run_line(
            1,
            1,
            "2026-10-06T13:25:00Z",
            Observation::SessionOpened(SessionOpened::new(
                today,
                &Book::default(),
                Cash::default(),
            )),
        );
        let tally = ViabilityTally::priced(PerShare::from_millionths(300).unwrap());
        let tallied = run_line(
            1,
            2,
            "2026-10-06T14:17:00Z",
            Observation::ViabilityTallied(tally),
        );
        let carry_with = async |listed: Result<BTreeSet<SessionDate>, BucketError>,
                                shipped: Vec<ReadLine>| {
            let (carried, coverage, _) = carry(
                &journal,
                listed,
                today,
                started,
                "2026-10-06T20:00:00Z".parse().unwrap(),
                &[],
                async |journal, listed, today| merged(journal, listed, today, &shipped).await,
            )
            .await;
            (carried.coverage(), carried.into_parts().0, coverage)
        };
        let listed = || Ok(BTreeSet::from([today]));
        assert_eq!(
            carry_with(listed(), vec![opened.clone()]).await,
            (
                Coverage::ResumedAt(started),
                ViabilityTally::default(),
                CoverageRead::new(Coverage::ResumedAt(started), CoverageSource::Journal)
            )
        );
        assert_eq!(
            carry_with(listed(), vec![opened.clone(), tallied]).await,
            (
                Coverage::Session,
                tally,
                CoverageRead::new(Coverage::Session, CoverageSource::Journal)
            )
        );
        let unlisted = || {
            Err(BucketError::List {
                series: fund::common::storage::SeriesPrefix::journals(Host::Trader),
                reason: "throttled".to_string(),
            })
        };
        assert_eq!(
            carry_with(unlisted(), vec![opened]).await.2,
            CoverageRead::new(
                Coverage::Session,
                CoverageSource::LocalOnly {
                    listing_unread: "listing records/journal/producer=trader/ failed: throttled"
                        .to_string()
                }
            )
        );
        let (_, unread, today_lines) = carry(
            &journal,
            unlisted(),
            today,
            started,
            "2026-10-06T20:00:00Z".parse().unwrap(),
            &[],
            async |_, _, _| {
                Err(SessionJournalRefusal::Local(std::io::Error::other(
                    "disk unreadable",
                )))
            },
        )
        .await;
        assert!(today_lines.is_none());
        assert_eq!(
            unread,
            CoverageRead::new(
                Coverage::Session,
                CoverageSource::Fills {
                    journal_unread: "disk unreadable".to_string()
                }
            )
        );
        std::fs::remove_dir_all(&directory).ok();
    }

    /// A same-host restart whose shipped-journal listing failed still reads its own journal, so it carries the
    /// earlier run's tally rather than leaving it behind.
    #[tokio::test]
    async fn test_a_failed_listing_still_carries_the_local_tally() {
        let directory =
            std::env::temp_dir().join(format!("fund-trader-local-{}", uuid::Uuid::new_v4()));
        let today = session(6);
        let tally = ViabilityTally::priced(PerShare::from_millionths(300).unwrap());
        let mut stopped = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(1)),
        )
        .unwrap();
        for observation in [
            Observation::SessionOpened(SessionOpened::new(
                today,
                &Book::default(),
                Cash::default(),
            )),
            Observation::ViabilityTallied(tally),
        ] {
            stopped
                .append("2026-10-06T14:10:00Z".parse().unwrap(), observation)
                .unwrap();
        }
        drop(stopped);
        let journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(9)),
        )
        .unwrap();
        let started: DateTime<Utc> = "2026-10-06T14:25:00Z".parse().unwrap();
        let unlisted = Err(BucketError::List {
            series: fund::common::storage::SeriesPrefix::journals(Host::Trader),
            reason: "throttled".to_string(),
        });
        let (carried, coverage, today_lines) = carry(
            &journal,
            unlisted,
            today,
            started,
            "2026-10-06T20:00:00Z".parse().unwrap(),
            &[],
            async |journal, listed, today| merged(journal, listed, today, &[]).await,
        )
        .await;
        assert!(today_lines.is_some());
        std::fs::remove_dir_all(&directory).ok();
        assert_eq!(carried.into_parts().0, tally);
        assert_eq!(
            coverage,
            CoverageRead::new(
                Coverage::Session,
                CoverageSource::LocalOnly {
                    listing_unread: "listing records/journal/producer=trader/ failed: throttled"
                        .to_string()
                }
            )
        );
    }

    /// A host replacing one that stopped mid-session reads the session's drift from the earlier run's shipped lines
    /// beside its own, so a line only the shipped copy holds is in the read.
    #[tokio::test]
    async fn test_a_replaced_host_reads_drift_over_the_shipped_copy() {
        let directory =
            std::env::temp_dir().join(format!("fund-trader-drift-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(9)),
        )
        .unwrap();
        let today = session(6);
        let shipped = lines(
            r#"{"schema_version":1,"run_id":"00000000-0000-0000-0000-000000000001","sequence":1,"timestamp":"2026-10-06T14:00:00Z","event_type":"order_filled","payload":{}}"#,
        );
        journal_drift(
            today,
            || "2026-10-06T20:05:00Z".parse().unwrap(),
            &mut journal,
            Ok(BTreeSet::from([today])),
            async |journal, listed, today| merged(journal, listed, today, &shipped).await,
        )
        .await;
        let drifted: Vec<serde_json::Value> = journal
            .session_lines(today)
            .unwrap()
            .into_iter()
            .filter_map(|line| match line {
                ReadLine::Read(line) => Some(line.payload().clone()),
                ReadLine::Unreadable { .. } => None,
            })
            .collect();
        std::fs::remove_dir_all(&directory).ok();
        assert_eq!(drifted.len(), 1);
        assert_eq!(drifted[0]["unread"], serde_json::json!(1));
        assert_eq!(
            drifted[0]["model"],
            serde_json::json!({"kind": "unkeyed", "unkeyed": {"reason": "playbook_absent"}})
        );
    }

    /// Boot drift follow folds both shipped and local-only prior sessions, reuses `today_lines` from `carry` for
    /// post-midnight closes without re-reading `today`, skips reading for unkeyed playbooks, and surfaces shipped
    /// listing, local listing, mid-fold read, lookback cap, and monotonic startup budget outcomes deterministically.
    #[tokio::test]
    async fn test_boot_drift_follow_covers_local_shipped_reuse_lookback_budget_and_refusals() {
        use std::num::NonZeroU32;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use fund::common::decision::CalibrationSlope;
        use fund::common::drift::{DriftKey, DriftUnkeyed, MultipleModels};
        use fund::common::learning::registry::{ModelKey, ModelName};

        let digest = "a".repeat(64);
        let forecast_playbook_toml = |name: &str, version: u32, horizon: u32, slope: f64| {
            format!(
                r#"roll_off_minutes = 5

[[entries]]
from = "09:30"
until = "16:00"
strategy = {{ kind = "forecast", model = "{name}", scorer = "ridge", calibration_slope = {slope}, horizon_seconds = {horizon}, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }}
note = "test"

[cost]
name = "spread_deciles"
version = 1
sha256 = "{digest}"

[[models]]
name = "{name}"
version = {version}
manifest_sha256 = "{digest}"
"#
            )
        };
        let flat_playbook_toml = format!(
            r#"roll_off_minutes = 5

[[entries]]
from = "09:30"
until = "16:00"
strategy = {{ kind = "flat" }}
note = "flat"

[cost]
name = "spread_deciles"
version = 1
sha256 = "{digest}"
"#
        );
        let drift_key = |name: &str, version: u32| {
            DriftKey::new(
                ModelKey::new(
                    ModelName::new(name).unwrap(),
                    NonZeroU32::new(version).unwrap(),
                ),
                NonZeroU32::new(900).unwrap(),
                CalibrationSlope::new(0.5).unwrap(),
            )
        };
        let key = drift_key("short_ridge", 1);
        let other = drift_key("short_ridge", 2);
        let make_session_read = |day: SessionDate, toml: &str| {
            let line = run_line(
                1,
                1,
                "2026-10-05T13:30:00Z",
                Observation::PlaybookRead(PlaybookRead::new(toml.to_string())),
            );
            drift(day, &[line])
        };

        let directory =
            std::env::temp_dir().join(format!("fund-trader-follow-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(9)),
        )
        .unwrap();
        let today = session(8);
        let at: DateTime<Utc> = "2026-10-08T13:30:00Z".parse().unwrap();

        // Session 3 exists ONLY locally in `journal` (not in `shipped`), proving local-only sessions are folded.
        let version_one_toml = forecast_playbook_toml("short_ridge", 1, 900, 0.5);
        let version_two_toml = forecast_playbook_toml("short_ridge", 2, 900, 0.5);
        journal
            .append(
                "2026-10-03T20:05:00Z".parse().unwrap(),
                Observation::DriftRead(make_session_read(session(3), &version_one_toml)),
            )
            .unwrap();

        // Post-midnight close for session 4 lives inside `today_lines` (from `carry`), so `read` must NOT be called
        // for `today`.
        let today_lines = vec![
            run_line(
                4,
                1,
                "2026-10-08T04:05:00Z",
                Observation::DriftRead(make_session_read(session(4), &version_one_toml)),
            ),
            run_line(
                5,
                1,
                "2026-10-08T15:00:00Z",
                Observation::DriftRead(make_session_read(today, &version_one_toml)),
            ),
        ];
        let prior_shipped = BTreeMap::from([
            (
                session(5),
                vec![run_line(
                    1,
                    1,
                    "2026-10-05T20:05:00Z",
                    Observation::DriftRead(make_session_read(session(5), &version_one_toml)),
                )],
            ),
            (
                session(6),
                vec![run_line(
                    2,
                    1,
                    "2026-10-06T20:05:00Z",
                    Observation::DriftRead(make_session_read(session(6), &version_two_toml)),
                )],
            ),
            (
                session(7),
                vec![run_line(
                    3,
                    1,
                    "2026-10-07T20:05:00Z",
                    Observation::DriftRead(make_session_read(session(7), &flat_playbook_toml)),
                )],
            ),
        ]);
        let shipped = Ok(BTreeSet::from([
            session(5),
            session(6),
            session(7),
            today,
            session(9),
        ]));

        // 1. Fold shipped + local-only + reused `today_lines`, never calling `read` for `today` or future sessions.
        journal_drift_followed(
            today,
            || at,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            Some(&today_lines),
            &mut journal,
            async |journal, _, day| {
                assert!(
                    day < today,
                    "today or future session {day} must not be read"
                );
                let local = journal.session_lines(day).unwrap_or_default();
                Ok(SessionLines::of(local, prior_shipped.get(&day).cloned()))
            },
        )
        .await;

        // 2. Unkeyed (Unforecast and MultipleModels) skip all reads.
        journal_drift_followed(
            today,
            || at,
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::Unforecast,
            },
            &shipped,
            Some(&today_lines),
            &mut journal,
            async |_, _, day| panic!("unkeyed playbook should not read session {day}"),
        )
        .await;
        journal_drift_followed(
            today,
            || at,
            DriftModel::Unkeyed {
                unkeyed: DriftUnkeyed::MultipleModels {
                    models: MultipleModels::new(BTreeSet::from([key.clone(), other.clone()]))
                        .unwrap(),
                },
            },
            &shipped,
            Some(&today_lines),
            &mut journal,
            async |_, _, day| panic!("multi-model playbook should not read session {day}"),
        )
        .await;

        // 3. Shipped listing failure -> ShippedJournalsUnlisted.
        let unlisted = Err(BucketError::List {
            series: SeriesPrefix::journals(Host::Trader),
            reason: "throttled".to_string(),
        });
        journal_drift_followed(
            today,
            || at,
            DriftModel::Keyed { key: key.clone() },
            &unlisted,
            Some(&today_lines),
            &mut journal,
            async |_, _, _| panic!("failed listing should not read any session"),
        )
        .await;

        // 4. Mid-fold read failure after reading the newest session succeeds -> JournalUnread for failing session.
        let calls = AtomicUsize::new(0);
        journal_drift_followed(
            today,
            || at,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            Some(&today_lines),
            &mut journal,
            async |_, _, day| {
                let seen = calls.fetch_add(1, Ordering::Relaxed);
                if seen == 0 {
                    Ok(SessionLines::of(
                        Vec::new(),
                        prior_shipped.get(&day).cloned(),
                    ))
                } else {
                    Err(SessionJournalRefusal::ListedButGone { session: day })
                }
            },
        )
        .await;

        let records: Vec<serde_json::Value> = journal
            .session_lines(today)
            .unwrap()
            .into_iter()
            .filter_map(|line| match line {
                ReadLine::Read(line) if line.event_type() == "drift_followed" => {
                    Some(line.payload().clone())
                }
                ReadLine::Read(_) | ReadLine::Unreadable { .. } => None,
            })
            .collect();
        assert_eq!(records.len(), 5);
        assert_eq!(records[0]["reading"]["reading"], "followed");
        assert_eq!(
            records[0]["reading"]["sessions"]
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            vec!["2026-10-03", "2026-10-04", "2026-10-05"]
        );
        assert_eq!(
            records[0]["reading"]["skipped"],
            serde_json::json!({"other_model": 1, "unforecast": 1})
        );
        assert_eq!(records[0]["reading"]["unscanned_sessions"], 0);
        assert_eq!(records[1]["reading"]["reading"], "unkeyed");
        assert_eq!(records[1]["reading"]["unkeyed"]["reason"], "unforecast");
        assert_eq!(records[2]["reading"]["reading"], "unkeyed");
        assert_eq!(
            records[2]["reading"]["unkeyed"]["reason"],
            "multiple_models"
        );
        assert_eq!(
            records[3]["reading"]["reading"],
            "shipped_journals_unlisted"
        );
        assert_eq!(records[4]["reading"]["reading"], "journal_unread");
        assert_eq!(records[4]["reading"]["unread_session"], "2026-10-06");

        // 5. Lookback cap: with lookback = 2 over 4 prior sessions (3, 5, 6, 7), only 2 newest are read and
        // `unscanned_sessions == 2`.
        let scanned = std::sync::Mutex::new(Vec::new());
        let capped = read_drift_followed(
            today,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            Some(&[]),
            Duration::from_secs(10),
            2,
            &journal,
            async |_, _, day| {
                scanned.lock().unwrap().push(day);
                Ok(SessionLines::of(
                    Vec::new(),
                    prior_shipped.get(&day).cloned(),
                ))
            },
        )
        .await;
        assert_eq!(*scanned.lock().unwrap(), vec![session(7), session(6)]);
        match capped.reading() {
            DriftFollowReading::Followed {
                sessions,
                skipped,
                unscanned_sessions,
                ..
            } => {
                assert!(sessions.is_empty());
                assert_eq!(
                    serde_json::to_value(skipped).unwrap(),
                    serde_json::json!({"other_model": 1, "unforecast": 1})
                );
                assert_eq!(*unscanned_sessions, 2);
            }
            other @ (DriftFollowReading::Unkeyed { .. }
            | DriftFollowReading::ShippedJournalsUnlisted { .. }
            | DriftFollowReading::LocalJournalsUnlisted { .. }
            | DriftFollowReading::JournalUnread { .. }
            | DriftFollowReading::BudgetExhausted { .. }) => {
                panic!("expected Followed with unscanned_sessions=2, got {other:?}")
            }
        }

        // 6. When `today_lines` is `None` (carry failed), `today` is read first (picking up post-midnight closes) and
        // fails fast before scanning older sessions if `today` is still unreadable.
        let fallback_order = std::sync::Mutex::new(Vec::new());
        let fallback = read_drift_followed(
            today,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            None,
            Duration::from_secs(10),
            DRIFT_LOOKBACK_SESSIONS,
            &journal,
            async |journal, _, day| {
                fallback_order.lock().unwrap().push(day);
                if day == today {
                    return Ok(SessionLines::of(today_lines.clone(), None));
                }
                let local = journal.session_lines(day).unwrap_or_default();
                Ok(SessionLines::of(local, prior_shipped.get(&day).cloned()))
            },
        )
        .await;
        assert_eq!(fallback_order.lock().unwrap().first(), Some(&today));
        match fallback.reading() {
            DriftFollowReading::Followed { sessions, .. } => {
                assert_eq!(
                    sessions.keys().copied().collect::<Vec<_>>(),
                    vec![session(3), session(4), session(5)]
                );
            }
            other @ (DriftFollowReading::Unkeyed { .. }
            | DriftFollowReading::ShippedJournalsUnlisted { .. }
            | DriftFollowReading::LocalJournalsUnlisted { .. }
            | DriftFollowReading::JournalUnread { .. }
            | DriftFollowReading::BudgetExhausted { .. }) => {
                panic!("expected Followed from None fallback, got {other:?}")
            }
        }
        let fail_fast_order = std::sync::Mutex::new(Vec::new());
        let fail_fast = read_drift_followed(
            today,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            None,
            Duration::from_secs(10),
            DRIFT_LOOKBACK_SESSIONS,
            &journal,
            async |_, _, day| {
                fail_fast_order.lock().unwrap().push(day);
                Err(SessionJournalRefusal::ListedButGone { session: day })
            },
        )
        .await;
        assert_eq!(*fail_fast_order.lock().unwrap(), vec![today]);
        assert!(matches!(
            fail_fast.reading(),
            DriftFollowReading::JournalUnread { unread_session, .. } if *unread_session == today
        ));

        // 7. Local `journal.sessions()` failure -> LocalJournalsUnlisted.
        std::fs::remove_dir_all(&directory).unwrap();
        let local_unlisted = read_drift_followed(
            today,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            Some(&[]),
            Duration::from_secs(10),
            DRIFT_LOOKBACK_SESSIONS,
            &journal,
            async |_, _, _| panic!("failed local listing should not read any session"),
        )
        .await;
        assert!(matches!(
            local_unlisted.reading(),
            DriftFollowReading::LocalJournalsUnlisted { .. }
        ));
    }

    /// Monotonic startup budget stops reading prior sessions when elapsed time reaches the budget and records
    /// `BudgetExhausted` with the read and candidate session counts.
    #[tokio::test(start_paused = true)]
    async fn test_boot_drift_follow_stops_when_monotonic_budget_expires() {
        use std::num::NonZeroU32;

        use fund::common::decision::CalibrationSlope;
        use fund::common::drift::DriftKey;
        use fund::common::learning::registry::{ModelKey, ModelName};

        let directory =
            std::env::temp_dir().join(format!("fund-trader-budget-{}", uuid::Uuid::new_v4()));
        let journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(11)),
        )
        .unwrap();
        let today = session(8);
        let key = DriftKey::new(
            ModelKey::new(ModelName::new("short_ridge").unwrap(), NonZeroU32::MIN),
            NonZeroU32::new(900).unwrap(),
            CalibrationSlope::new(0.5).unwrap(),
        );
        let shipped = Ok(BTreeSet::from([session(5), session(6), session(7)]));
        let followed = read_drift_followed(
            today,
            DriftModel::Keyed { key: key.clone() },
            &shipped,
            Some(&[]),
            Duration::from_millis(50),
            DRIFT_LOOKBACK_SESSIONS,
            &journal,
            async |_, _, _| {
                tokio::time::sleep(Duration::from_millis(30)).await;
                Ok(SessionLines::of(Vec::new(), None))
            },
        )
        .await;
        std::fs::remove_dir_all(&directory).ok();
        assert_eq!(
            followed,
            DriftFollowed::budget_exhausted(today, key, 1, 3, 50)
        );
    }

    /// End-to-end seam from `journal_drift` (closing a session with a real `PlaybookRead`, admitted order, fill, and
    /// markout) into `read_drift_followed` at the next session's boot.
    #[tokio::test]
    async fn test_journal_drift_to_read_drift_followed_seam_with_real_fills() {
        use std::num::NonZeroU32;

        use fund::common::decision::CalibrationSlope;
        use fund::common::drift::{DriftKey, Priced};
        use fund::common::learning::registry::{ModelKey, ModelName};
        use fund::common::market::quote_bars::{Spread, StandingQuote};
        use fund::common::market::state::LastQuote;
        use fund::common::market::{Price, Shares, Symbol};
        use fund::common::order::{
            AdmittedEntry, ClientOrderId, DecisionQuote, EntrySpread, FillId, Marked,
            MarkoutHorizon, MarkoutRead, OrderFilled, OrderRequest, OrderSubmitted, Pricing,
        };
        use fund::common::strategy::{Holding, Target, orders};

        let directory =
            std::env::temp_dir().join(format!("fund-trader-seam-{}", uuid::Uuid::new_v4()));
        let run_one = fund::common::journal::RunId::new(uuid::Uuid::from_u128(1));
        let mut journal = Journal::open(&directory, run_one).unwrap();
        let day_one = session(5);
        let day_two = session(6);
        let digest = "a".repeat(64);
        let toml = format!(
            r#"roll_off_minutes = 5

[[entries]]
from = "09:30"
until = "16:00"
strategy = {{ kind = "forecast", model = "short_ridge", scorer = "ridge", calibration_slope = 0.5, horizon_seconds = 900, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }}
note = "seam"

[cost]
name = "spread_deciles"
version = 1
sha256 = "{digest}"

[[models]]
name = "short_ridge"
version = 1
manifest_sha256 = "{digest}"
"#
        );
        let at_open: DateTime<Utc> = "2026-10-05T13:30:00Z".parse().unwrap();
        let quote_at = |bid: i64, ask: i64| {
            let size = Shares::whole(100).unwrap();
            let standing = StandingQuote::new(
                at_open,
                Price::from_ticks(bid).unwrap(),
                Price::from_ticks(ask).unwrap(),
                size,
                size,
            )
            .unwrap();
            DecisionQuote::Quoted(LastQuote::of_standing(&standing))
        };
        let decision_quote = quote_at(50_000_000, 50_020_000);
        let target = Target::new(BTreeMap::from([(
            Symbol::new("AAA").unwrap(),
            Holding::Long(Shares::whole(10).unwrap()),
        )]));
        let order = orders(&Book::default(), &target).remove(0);
        let pricing = Pricing::of(&order, decision_quote).unwrap();
        let request = OrderRequest::priced(order, ClientOrderId::new(run_one, 0), pricing);
        let priced: Priced = serde_json::from_value(
            serde_json::json!({"edge": 20_000, "point": 5_000, "floor": 2_000}),
        )
        .unwrap();
        let entry_spread =
            EntrySpread::Admitted(AdmittedEntry::new(Spread::from_ticks(20_000), priced));
        let fill = OrderFilled::new(
            ClientOrderId::new(run_one, 0),
            FillId::new("seam-fill-1".to_string()),
            "2026-10-05T14:00:01Z".parse().unwrap(),
            Shares::whole(10).unwrap(),
            Price::from_ticks(50_010_000).unwrap(),
        );
        let markout = MarkoutRead::new(
            &fill,
            MarkoutHorizon::from_seconds(900),
            Marked::Read {
                quote: quote_at(50_020_000, 50_030_000),
            },
        );

        journal
            .append(at_open, Observation::PlaybookRead(PlaybookRead::new(toml)))
            .unwrap();
        journal
            .append(
                "2026-10-05T14:00:00Z".parse().unwrap(),
                Observation::OrderSubmitted(OrderSubmitted::of(
                    &request,
                    decision_quote,
                    entry_spread,
                )),
            )
            .unwrap();
        journal
            .append(
                "2026-10-05T14:00:01Z".parse().unwrap(),
                Observation::OrderFilled(fill),
            )
            .unwrap();
        journal
            .append(
                "2026-10-05T14:15:01Z".parse().unwrap(),
                Observation::MarkoutRead(markout),
            )
            .unwrap();

        journal_drift(
            day_one,
            || "2026-10-05T20:05:00Z".parse().unwrap(),
            &mut journal,
            Ok(BTreeSet::new()),
            async |journal, _, day| Ok(SessionLines::of(journal.session_lines(day).unwrap(), None)),
        )
        .await;

        let key = DriftKey::new(
            ModelKey::new(ModelName::new("short_ridge").unwrap(), NonZeroU32::MIN),
            NonZeroU32::new(900).unwrap(),
            CalibrationSlope::new(0.5).unwrap(),
        );
        let followed = read_drift_followed(
            day_two,
            DriftModel::Keyed { key },
            &Ok(BTreeSet::new()),
            Some(&[]),
            Duration::from_secs(10),
            DRIFT_LOOKBACK_SESSIONS,
            &journal,
            async |journal, _, day| Ok(SessionLines::of(journal.session_lines(day).unwrap(), None)),
        )
        .await;
        std::fs::remove_dir_all(&directory).ok();
        let tally = followed.reading().tally().unwrap();
        assert_eq!(tally.marked(), 1);
        assert_eq!(tally.edge().units(), 200_000_000_000);
        assert_eq!(tally.markout().units(), 150_000_000_000);
    }
}
