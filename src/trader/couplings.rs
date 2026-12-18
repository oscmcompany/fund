//! The trader's boot fit of its couplings: the archive's daily bars, security details and filed industry codes read
//! for the panel the playbook's `[couplings]` table sizes, fitted through yesterday's close.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Months, Utc};

use crate::common::couplings::{
    CouplingsFit, CouplingsRefusal, CouplingsRule, LookbackSessions, UniverseSize, fit_as_of,
    industries, panel, periods,
};
use crate::common::laboratory::sharpe::{INDEX, INDEX_PROVIDERS, IndexReadRefusal, index_files};
use crate::common::market::Symbol;
use crate::common::market::industry::FiledIndustryCodes;
use crate::common::market::ranking::{Admission, rank_session};
use crate::common::market::record::{BarInterval, Partition};
use crate::common::market::trade_bars::TradeBar;
use crate::common::storage::{Key, Provider, ReferenceTable, TradesKey};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;
use crate::storage::reference::{
    decode_details_snapshot, decode_filed_industry_codes, latest_snapshot,
};
use crate::storage::{Bucket, trade_bars};

/// The couplings `rule` asks for on `today`, fitted from the archive over the session's largest names and every name
/// of `held`, with the periods read; a refusal is the fit's, so the run prices nothing and runs declared.
pub async fn fit_at_boot(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    held: &BTreeSet<Symbol>,
    rule: CouplingsRule,
    at: DateTime<Utc>,
) -> (CouplingsFit, usize) {
    let CouplingsRule::Priced { size, lookback } = rule else {
        return (CouplingsFit::Declared, 0);
    };
    match fitted(archive, calendar, today, held, size, lookback, at).await {
        Ok((fit, periods)) => (fit, periods),
        Err(cause) => (CouplingsFit::Refused { cause }, 0),
    }
}

async fn fitted(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    held: &BTreeSet<Symbol>,
    size: UniverseSize,
    lookback: LookbackSessions,
    at: DateTime<Utc>,
) -> Result<(CouplingsFit, usize), CouplingsRefusal> {
    let yesterday = calendar
        .previous_trading_day(today)
        .ok_or(CouplingsRefusal::NoPreviousSession { today })?;
    let sessions = fit_sessions(calendar, today, yesterday, lookback);
    let bars = daily_partitions(archive, today, &sessions).await?;
    let details = details_before(archive, today).await?;
    let filed = filed_codes(archive).await?;
    let ranked = rank_session(
        today,
        bars.values().flat_map(Partition::rows),
        &details,
        Admission::CommonStocks,
    )
    .map_err(|refusal| CouplingsRefusal::Unranked {
        cause: refusal.to_string(),
    })?;
    let members = panel(
        ranked.members().iter().map(|member| member.symbol()),
        size,
        held,
    );
    let placed = industries(&members, &details, &filed, at);
    let read = periods(&bars, &members, &INDEX.symbol(), calendar, lookback);
    let fit = CouplingsFit::of(&read, &placed, fit_as_of(yesterday));
    Ok((fit, read.len()))
}

/// The sessions a fit on `today` reads: the `lookback` sessions through `yesterday` and the one before them, whose
/// close the first return reads, and the calendar month before today's, which the ranking reads.
fn fit_sessions(
    calendar: &TradingCalendar,
    today: SessionDate,
    yesterday: SessionDate,
    lookback: LookbackSessions,
) -> Vec<SessionDate> {
    let returns = std::iter::successors(Some(yesterday), |session| {
        calendar.previous_trading_day(*session)
    })
    .take(lookback.periods() + 1);
    let month = today
        .date()
        .with_day(1)
        .expect("every month has a first day");
    let prior_month = month - Months::new(1);
    let ranked = std::iter::successors(Some(yesterday), |session| {
        calendar.previous_trading_day(*session)
    })
    .take_while(|session| session.date() >= prior_month)
    .filter(|session| session.date() < month);
    let sessions: BTreeSet<SessionDate> = returns.chain(ranked).collect();
    sessions.into_iter().collect()
}

/// Each of `sessions`' whole daily bar partition from the first provider in the index's order whose file holds the
/// index's bar, so every name's return is read from the file the index's is; a session no listed file holds is left
/// out.
async fn daily_partitions(
    archive: &Bucket,
    today: SessionDate,
    sessions: &[SessionDate],
) -> Result<BTreeMap<SessionDate, Partition<TradeBar>>, CouplingsRefusal> {
    let unread = |cause| CouplingsRefusal::BarsUnread { cause };
    let mut listed = Vec::new();
    for provider in INDEX_PROVIDERS {
        let series = Key::from(TradesKey::new(provider, BarInterval::OneDay, today)).series();
        let paths = archive.list(&series).await.map_err(|error| {
            tracing::warn!(%error, %provider, "Daily bars not listed");
            unread(IndexReadRefusal::Unlisted { provider })
        })?;
        listed.push((provider, listed_bar_sessions(&paths)));
    }
    let index = INDEX.symbol();
    let mut partitions = BTreeMap::new();
    for (session, providers) in index_files(sessions, &listed) {
        for provider in providers {
            let partition = index_file(archive, session, provider)
                .await
                .map_err(unread)?;
            if partition.rows().iter().any(|bar| bar.symbol() == &index) {
                partitions.insert(session, partition);
                break;
            }
        }
    }
    Ok(partitions)
}

/// The session of each daily trade bar key among `paths`, every other path left out.
pub fn listed_bar_sessions(paths: &[String]) -> BTreeSet<SessionDate> {
    paths
        .iter()
        .filter_map(|path| match path.parse::<Key>() {
            Ok(Key::Trades(key)) => match key.interval() {
                BarInterval::OneDay => Some(key.session()),
                BarInterval::OneMinute | BarInterval::FiveMinute => None,
            },
            Ok(
                Key::Quotes(_)
                | Key::Reference(_)
                | Key::RawQuotes { .. }
                | Key::RawTrades { .. }
                | Key::RawReference(_)
                | Key::Ticks(_)
                | Key::Journal(_)
                | Key::Logs(_),
            )
            | Err(_) => None,
        })
        .collect()
}

/// `provider`'s daily bars of `session`, a listed file, read and decoded.
pub async fn index_file(
    archive: &Bucket,
    session: SessionDate,
    provider: Provider,
) -> Result<Partition<TradeBar>, IndexReadRefusal> {
    let key = TradesKey::new(provider, BarInterval::OneDay, session);
    let bytes = match archive.get(&Key::from(key)).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Err(IndexReadRefusal::Vanished { session, provider }),
        Err(error) => {
            tracing::warn!(%error, %session, %provider, "Daily bars not read");
            return Err(IndexReadRefusal::Unfetched { session, provider });
        }
    };
    match trade_bars::decode(&key, bytes) {
        Ok((partition, _)) => Ok(partition),
        Err(refusal) => {
            tracing::warn!(%refusal, %session, %provider, "Daily bars did not decode");
            Err(IndexReadRefusal::Undecoded { session, provider })
        }
    }
}

/// The newest security details snapshot before `today`, as the session's ranking reads it.
async fn details_before(
    archive: &Bucket,
    today: SessionDate,
) -> Result<crate::common::market::security_details::DetailsSnapshot, CouplingsRefusal> {
    let unread = |cause: String| CouplingsRefusal::DetailsUnread { cause };
    let key = latest_snapshot(
        archive,
        Provider::Massive,
        ReferenceTable::SecurityDetails,
        Some(today),
    )
    .await
    .map_err(|error| unread(error.to_string()))?
    .ok_or(CouplingsRefusal::DetailsAbsent { today })?;
    let bytes = archive
        .get(&Key::from(key))
        .await
        .map_err(|error| unread(error.to_string()))?
        .ok_or_else(|| unread(format!("{key:?} was listed but is gone")))?;
    decode_details_snapshot(&key, bytes)
        .map(|(details, _)| details)
        .map_err(|refusal| unread(format!("{refusal:?}")))
}

/// The newest filed industry codes snapshot, read whole, since each filing is placed by its own acceptance time.
async fn filed_codes(archive: &Bucket) -> Result<FiledIndustryCodes, CouplingsRefusal> {
    let unread = |cause: String| CouplingsRefusal::FiledCodesUnread { cause };
    let key = latest_snapshot(
        archive,
        Provider::Sec,
        ReferenceTable::FiledIndustryCodes,
        None,
    )
    .await
    .map_err(|error| unread(error.to_string()))?
    .ok_or(CouplingsRefusal::FiledCodesAbsent)?;
    let bytes = archive
        .get(&Key::from(key))
        .await
        .map_err(|error| unread(error.to_string()))?
        .ok_or_else(|| unread(format!("{key:?} was listed but is gone")))?;
    decode_filed_industry_codes(&key, bytes)
        .map(|(rows, _)| FiledIndustryCodes::new(&rows))
        .map_err(|refusal| unread(format!("{refusal:?}")))
}
