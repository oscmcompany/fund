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
    Attribution, BooksRefusal, CapitalFlowsRead, EquityObserved, Ledger, LedgerFolded,
    LedgerRefused, fold, observed_equity,
};
use fund::common::cost::lineage::{Chain, CostRule};
use fund::common::cost::model::CostOpenRefusal;
use fund::common::cost::refit::{CostModelRefitRefused, RefitRefusal};
use fund::common::drift::drift;
use fund::common::fold::arrival::{ArrivalBounds, ArrivalLag};
use fund::common::fold::context::{ContextRefusal, DailyLookback, SessionContext};
use fund::common::fold::market::MarketSet;
use fund::common::fold::read::IndexName;
use fund::common::fold::timing::PointInTime;
use fund::common::fold::{EventFold, Members, OpenRefusal};
use fund::common::journal::{
    NamesWatched, Observation, SessionLines, SessionOpened, StreamSubscribed, observations,
};
use fund::common::learning::boosting::ensemble::Booster;
use fund::common::learning::registry::{Model, ModelRefusal};
use fund::common::learning::ridge::Ridge;
use fund::common::market::quote_conditions::{LettersRefusal, QuoteLetters};
use fund::common::market::ranking::{Admission, UniverseRefusal, rank_session};
use fund::common::market::record::BarInterval;
use fund::common::market::state::MarketState;
use fund::common::market::ticks::RefusedCasts;
use fund::common::market::trade_bars::TradeBar;
use fund::common::market::{DollarVolume, Price, Symbol};
use fund::common::monoid::{Monoid, Tally};
use fund::common::order::MarkoutRead;
use fund::common::playbook::{
    ForecastFold, OpenedModel, PlayRefusal, Playbook, PlaybookRead, PlaybookRefusal, Played,
    ScorerKind,
};
use fund::common::standing::{HaltCause, SessionClosed, SessionEnding};
use fund::common::storage::{
    ConfigurationKey, Host, Key, ModelFile, ObjectKey, Provider, ReferenceKey, ReferenceTable,
    SeriesPrefix, Service, TradesKey,
};
use fund::common::strategy::Decide;
use fund::common::time::calendar::TradingCalendar;
use fund::common::time::{SessionDate, SessionRange};
use fund::common::viability::{CoverageRead, CoverageSource};
use fund::execution::CachedTradability;
use fund::ingest::alpaca::Alpaca;
use fund::ingest::{FetchError, VariableRefusal};
use fund::journal::Journal;
use fund::records::{
    RefusedToStart, SessionJournalRefusal, resolved, session_journal, ship_logged,
    shipped_sessions, start,
};
use fund::storage::reference::{
    ReferenceRefusal, SnapshotError, decode_details_snapshot, latest_conditions,
    latest_quote_conditions, latest_snapshot,
};
use fund::storage::{Bucket, BucketError, parquet, trade_bars};
use fund::trader::cost::{CostChosen, CostFollowRefusal, follow_lineage, refit_and_write};
use fund::trader::live::{
    Decoder, GapFilled, LiveFold, Streamed, StreamedTape, Undecoded, crosses_warning, mounting,
    send_events,
};
use fund::trader::parameters::Parameters;
use fund::trader::{
    DecisionInterval, Session, SessionError, Standing, coverage, coverage_from_fills, last_closes,
    resumed, warm,
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

const SERVICE: &str = "trader";
/// Calendar days read back for the daily lookback's sessions and the previous session, past holidays and weekends.
const CALENDAR_DAYS_BACK: i64 = 120;
/// Most recent prior sessions whose journaled arrival lag derives today's reorder window and stale bound.
const ARRIVAL_LAG_LOOKBACK_SESSIONS: usize = 20;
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
    #[error("the universe was refused: {0}")]
    Universe(UniverseRefusal),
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
        .map_err(|refusal| daily(DailyRefusal::Universe(refusal)))?;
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
    let index = closes.get(&IndexName::Spy.symbol()).unwrap_or(&empty);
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
    let calendar = rest
        .calendar(
            SessionRange::single(today)
                .reaching_back_to(today.plus_calendar_days(-CALENDAR_DAYS_BACK)),
        )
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
    // A run after another run's opening or decision resumes the session, so its tally misses what that run
    // admitted; the start is the session-opened record's instant, and an unread journal falls back to the fills.
    let coverage = match journal.session_lines(today) {
        Ok(lines) => CoverageRead::new(
            coverage(&lines, journal.run_id(), started),
            CoverageSource::Journal,
        ),
        Err(error) => {
            tracing::warn!(%error, "Journal unread, coverage read from the fills");
            CoverageRead::new(
                coverage_from_fills(&fills, started),
                CoverageSource::Fills {
                    journal_unread: error.to_string(),
                },
            )
        }
    };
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
        .append(Utc::now(), Observation::ArrivalBounds(arrival_bounds))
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
    );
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
    session.flush_pending_fills(&broker, journal).await;
    journal_markouts(session.end_markouts(Utc::now(), ending(&ran)), journal);
    journal_drift(today, journal);
    *refit_refused = refit_cost(&broker, profile, &chosen, &calendar, today, journal)
        .await
        .err();
    *books_refused = keep_books(broker.inner(), profile, &rest, today, ending(&ran), journal)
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
/// at a halt or the close; a failed read or a refused write is logged, which the alarms read, and the run's ending stands.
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
    match session.viability(Utc::now(), trade_size, opened, &fills, coverage) {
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

/// Journals the session's drift read from its journal once every markout is in; an unread journal or a refused write
/// is logged, and the next run's end reads the session again.
fn journal_drift(today: SessionDate, journal: &mut Journal) {
    let lines = match journal.session_lines(today) {
        Ok(lines) => lines,
        Err(error) => {
            tracing::error!(%error, "Drift not read: the journal did not read");
            return;
        }
    };
    let read = drift(today, &lines);
    if let Err(error) = journal.append(Utc::now(), Observation::DriftRead(read)) {
        tracing::error!(%error, "Drift read was not journaled");
    }
}

/// Journals each stream subscription instant; a refused write is logged and the session goes on.
fn journal_subscriptions(subscriptions: Vec<StreamSubscribed>, journal: &mut Journal) {
    for subscription in subscriptions {
        if let Err(error) = journal.append(
            subscription.at(),
            Observation::StreamSubscribed(subscription),
        ) {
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
    let mut sessions: BTreeSet<SessionDate> = local
        .into_iter()
        .filter(|session| *session < today)
        .collect();
    let shipped = shipped_sessions(profile, Host::Trader)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(%error, "Shipped journal sessions were not listed for arrival lag");
            BTreeSet::new()
        });
    sessions.extend(shipped.iter().copied().filter(|session| *session < today));
    let recent: Vec<SessionDate> = sessions
        .into_iter()
        .rev()
        .take(ARRIVAL_LAG_LOOKBACK_SESSIONS)
        .collect();
    let mut combined = ArrivalLag::empty();
    let mut counted = 0_u32;
    for session in recent {
        let lines = match session_journal(profile, Host::Trader, journal, &shipped, session).await {
            Ok(lines) => lines,
            Err(error) => {
                tracing::warn!(%error, %session, "Journal was not read for arrival lag");
                continue;
            }
        };
        let Some(lines) = lines.into_lines() else {
            continue;
        };
        let mut session_lag = ArrivalLag::empty();
        observations(&lines, |_, observation| {
            if let Observation::ArrivalLagRead(lag) = observation {
                session_lag = std::mem::take(&mut session_lag).combine(lag);
            }
        });
        if session_lag.count() > 0 {
            combined = combined.combine(session_lag);
            counted = counted.saturating_add(1);
        }
    }
    (combined, counted)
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
/// record that vouches for its bytes; a refusal is journaled and logged and fails the run, and the runs it left are
/// folded by the next refit.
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
    tracing::error!(%refused, "Cost model not refit");
    let record = CostModelRefitRefused::new(chosen.name().clone(), refused.clone());
    if let Err(error) = journal.append(Utc::now(), Observation::CostModelRefitRefused(record)) {
        tracing::error!(%error, "Cost model refit refusal was not journaled");
    }
    Err(refused)
}

/// Keeps the session's books once its run ends: journals the account's equity, as `ending` left the run, and every flow
/// it reports, matches the flows to the founders' attribution file and, from the inception it records, folds the unit
/// ledger through `today` and journals the session's row. A refusal is journaled and logged and fails the run; an absent
/// attribution file only lists the flows, so an account no founder attributes needs none.
async fn keep_books(
    broker: &AlpacaAccount,
    profile: &Bucket,
    rest: &Alpaca,
    today: SessionDate,
    ending: SessionEnding,
    journal: &mut Journal,
) -> Result<(), BooksRefusal> {
    let refused = match fold_books(broker, profile, rest, today, ending, journal).await {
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

/// The books `keep_books` keeps, or why they were not kept.
async fn fold_books(
    broker: &AlpacaAccount,
    profile: &Bucket,
    rest: &Alpaca,
    today: SessionDate,
    ending: SessionEnding,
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
    let attributed = attribution
        .attribute(&flows)
        .map_err(BooksRefusal::Unmatched)?;
    let inception = attribution.inception();
    tracing::info!(
        flows = attributed.len(),
        ?inception,
        "Capital flows attributed"
    );
    let Some(range) = inception.range_through(today) else {
        return Ok(());
    };
    let reader: &Journal = journal;
    let observed = observed_through(
        range,
        shipped_sessions(profile, Host::Trader).await,
        async |shipped, session| {
            session_journal(profile, Host::Trader, reader, shipped, session).await
        },
    )
    .await?;
    let calendar = rest
        .calendar(range)
        .await
        .map_err(|error| BooksRefusal::CalendarUnread {
            cause: error.to_string(),
        })?;
    match fold(&attributed, inception, &observed, &calendar, today).map_err(BooksRefusal::Ledger)? {
        Ledger::Folded(folded) => {
            if !folded.priced_before_close().is_empty() {
                tracing::warn!(
                    sessions = ?folded.priced_before_close(),
                    "Flows priced against equity observed before the close"
                );
            }
            append_books(
                journal,
                Observation::LedgerFolded(Box::new(LedgerFolded::of(&folded))),
            )?;
        }
        Ledger::Listed { .. } => {}
    }
    Ok(())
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

/// The last equity each day of `range` observed, its journal read by `read` beside the sessions `shipped` lists, so a
/// replaced host or a missed boot still finds what another run journaled. A failed listing refuses the books, since
/// this host's journals alone could hold an earlier run's observation and fold it silently.
async fn observed_through(
    range: SessionRange,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(
        &BTreeSet<SessionDate>,
        SessionDate,
    ) -> Result<SessionLines, SessionJournalRefusal>,
) -> Result<BTreeMap<SessionDate, EquityObserved>, BooksRefusal> {
    let shipped = shipped.map_err(|error| BooksRefusal::JournalsUnlisted {
        cause: error.to_string(),
    })?;
    let mut observed = BTreeMap::new();
    let mut session = range.first();
    while session <= range.last() {
        let lines = read(&shipped, session)
            .await
            .map_err(|cause| BooksRefusal::JournalUnread {
                session,
                cause: cause.to_string(),
            })?;
        if let Some(equity) = observed_equity(&lines.lines()) {
            observed.insert(session, equity);
        }
        session = session.plus_calendar_days(1);
    }
    Ok(observed)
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
    mut decoder: Decoder,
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
                if is_first {
                    decoder.set_pause_window_start(subscribed);
                }
                tape.subscribed(subscribed);
                tracing::info!(
                    symbols = symbols.len(),
                    %subscribed,
                    first = is_first,
                    "Stream subscribed"
                );
                if sender
                    .send(Streamed::Subscribed {
                        at: subscribed,
                        first: is_first,
                    })
                    .is_err()
                {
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
    use fund::common::journal::ReadLine;
    use fund::execution::{JournalFailure, ReconcileFailure};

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

    /// The equity a run of `day` observed, as its journal line reads back.
    fn equity_line(day: SessionDate, dollars: i128) -> ReadLine {
        let record = fund::common::journal::Record::new(
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(1)),
            std::num::NonZeroU64::new(1).unwrap(),
            day.regular_close(),
            None,
            Observation::EquityObserved(EquityObserved::new(
                day,
                Cash::from_units(dollars * Cash::PER_DOLLAR),
                day.regular_close(),
                SessionEnding::ToTheClose,
            )),
        );
        lines(&record.encode()).remove(0)
    }

    /// A session this host holds no journal of is observed from the copy another host shipped, and a journal that
    /// does not read refuses the books under its session.
    #[tokio::test]
    async fn test_the_books_observe_equity_only_a_shipped_journal_holds() {
        let listed = BTreeSet::from([session(6)]);
        let range = SessionRange::new(session(5), session(7)).unwrap();
        let observed = observed_through(range, Ok(listed), async |listed, day| {
            let local = match day == session(7) {
                true => vec![equity_line(day, 1_200)],
                false => Vec::new(),
            };
            let shipped = match listed.contains(&day) {
                true => Some(vec![equity_line(day, 1_100)]),
                false => None,
            };
            Ok(SessionLines::of(local, shipped))
        })
        .await
        .unwrap();
        let read: Vec<(SessionDate, i128)> = observed
            .iter()
            .map(|(day, observed)| (*day, observed.equity().units() / Cash::PER_DOLLAR))
            .collect();
        assert_eq!(read, [(session(6), 1_100), (session(7), 1_200)]);
        assert_eq!(
            observed_through(range, Ok(BTreeSet::new()), async |_, day| Err(
                SessionJournalRefusal::ListedButGone { session: day }
            ))
            .await,
            Err(BooksRefusal::JournalUnread {
                session: session(5),
                cause: "the journal of 2026-10-05 was listed but is gone".to_string()
            })
        );
    }

    /// A shipped listing that failed refuses the books rather than fold this host's journals alone, which could hold
    /// an earlier run's equity in place of the one another host shipped.
    #[tokio::test]
    async fn test_the_books_refuse_when_the_shipped_journals_were_not_listed() {
        let range = SessionRange::new(session(5), session(7)).unwrap();
        let refused = observed_through(
            range,
            Err(BucketError::List {
                series: SeriesPrefix::journals(Host::Trader),
                reason: "listing the journals failed".to_string(),
            }),
            async |_, day| Ok(SessionLines::of(vec![equity_line(day, 1_000)], None)),
        )
        .await;
        match refused {
            Err(BooksRefusal::JournalsUnlisted { cause }) => {
                assert!(cause.contains("listing the journals failed"), "{cause}");
            }
            other => panic!("{other:?}"),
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
}
