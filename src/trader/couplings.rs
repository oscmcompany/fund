//! The trader's boot fit of its couplings: the archive's daily bars, security details and filed industry codes read
//! for the panel the playbook's `[couplings]` table sizes, fitted through yesterday's close.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Months, TimeDelta, Utc};

use crate::common::couplings::{
    CouplingsFit, CouplingsFitted, CouplingsRefusal, CouplingsRule, LookbackSessions, UniverseSize,
    fit_as_of, industries, panel, periods,
};
use crate::common::journal::Observation;
use crate::common::laboratory::sharpe::{INDEX, INDEX_PROVIDERS, IndexReadRefusal, index_files};
use crate::common::market::Symbol;
use crate::common::market::industry::FiledIndustryCodes;
use crate::common::market::ranking::{Admission, rank_session};
use crate::common::market::record::{BarInterval, Partition};
use crate::common::market::security_details::DetailsSnapshot;
use crate::common::market::trade_bars::TradeBar;
use crate::common::storage::{Key, Provider, ReferenceTable, TradesKey};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingCalendar;
use crate::journal::Journal;
use crate::storage::reference::{
    decode_details_snapshot, decode_filed_industry_codes, latest_snapshot,
};
use crate::storage::{Bucket, trade_bars};

/// The calendar days a run's calendar must reach back for the fit `rule` asks for: the `lookback + 1` sessions it reads
/// at 250 sessions a year, two weeks beyond, and never less than two months, so the calendar month before today's is
/// held too; none when the rule declares its couplings.
pub fn calendar_reach(rule: CouplingsRule) -> i64 {
    match rule {
        CouplingsRule::Declared => 0,
        CouplingsRule::Priced { lookback, .. } => {
            let sessions = i64::try_from(lookback.periods() + 1).unwrap_or(i64::MAX);
            (sessions.saturating_mul(365) / 250 + 14).max(62)
        }
    }
}

/// The couplings `rule` asks for on `today`, fitted from the archive over the session's largest names and every name
/// of `held` and of `universe`; a refusal is the fit's, so the run prices nothing and runs declared.
pub async fn fit_at_boot(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    held: &BTreeSet<Symbol>,
    universe: &BTreeSet<Symbol>,
    rule: CouplingsRule,
    at: DateTime<Utc>,
) -> CouplingsFit {
    match rule {
        CouplingsRule::Declared => CouplingsFit::Declared,
        CouplingsRule::Priced { size, lookback } => {
            match fitted(archive, calendar, today, held, universe, size, lookback, at).await {
                Ok(fit) => fit,
                Err(cause) => CouplingsFit::Refused {
                    size,
                    lookback,
                    cause,
                },
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "each is one independent input the fit reads"
)]
async fn fitted(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    held: &BTreeSet<Symbol>,
    universe: &BTreeSet<Symbol>,
    size: UniverseSize,
    lookback: LookbackSessions,
    at: DateTime<Utc>,
) -> Result<CouplingsFit, CouplingsRefusal> {
    let yesterday = calendar
        .previous_trading_day(today)
        .ok_or(CouplingsRefusal::NoPreviousSession { today })?;
    let sessions = fit_sessions(calendar, today, yesterday, lookback)?;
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
    let panelled = panel(
        ranked.members().iter().map(|member| member.symbol()),
        size,
        held,
        universe,
    );
    let placed = industries(&panelled, &details, &filed, at);
    let market = INDEX.symbol();
    let read = periods(&bars, &panelled, &market, calendar, lookback);
    Ok(CouplingsFit::of(
        &read,
        &placed,
        &market,
        fit_as_of(yesterday),
        size,
        lookback,
    ))
}

/// The sessions a fit on `today` reads: the `lookback` sessions through `yesterday` and the one before them, whose
/// close the first return reads, and the calendar month before today's, which the ranking reads; refused when the
/// calendar holds fewer than `lookback + 1` sessions through yesterday, so a short calendar never shortens the fit.
fn fit_sessions(
    calendar: &TradingCalendar,
    today: SessionDate,
    yesterday: SessionDate,
    lookback: LookbackSessions,
) -> Result<Vec<SessionDate>, CouplingsRefusal> {
    let returns: Vec<SessionDate> = std::iter::successors(Some(yesterday), |session| {
        calendar.previous_trading_day(*session)
    })
    .take(lookback.periods() + 1)
    .collect();
    if returns.len() < lookback.periods() + 1 {
        return Err(CouplingsRefusal::CalendarShort {
            sessions: returns.len(),
            lookback,
        });
    }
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
    let sessions: BTreeSet<SessionDate> = returns.into_iter().chain(ranked).collect();
    Ok(sessions.into_iter().collect())
}

/// Each session's whole daily bar partition from the first of its `fetched` files, in the index's provider order, that
/// holds `index`'s bar, so every name's return is read from the file the index's is; a session none holds is left out,
/// and a refused file reached before the bar is found refuses the whole, as `index_bars` reads the index alone.
fn index_partitions(
    index: &Symbol,
    fetched: BTreeMap<SessionDate, Vec<Result<Partition<TradeBar>, IndexReadRefusal>>>,
) -> Result<BTreeMap<SessionDate, Partition<TradeBar>>, IndexReadRefusal> {
    let mut partitions = BTreeMap::new();
    for (session, files) in fetched {
        for file in files {
            let partition = file?;
            if partition.rows().iter().any(|bar| bar.symbol() == index) {
                partitions.insert(session, partition);
                break;
            }
        }
    }
    Ok(partitions)
}

/// Each of `sessions`' whole daily bar partition as `index_partitions` chooses it, a later provider's file fetched only
/// when the earlier lacks the index's bar.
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
            let file = index_file(archive, session, provider).await;
            let found = index_partitions(&index, BTreeMap::from([(session, vec![file])]))
                .map_err(unread)?;
            let held = !found.is_empty();
            partitions.extend(found);
            if held {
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

/// Journals `fit`, fitted in `elapsed`, and returns it, refused as unjournaled when it priced and the journal refused
/// its record, since the record is the only durable copy of what the run would price from.
pub fn journaled_fit(fit: CouplingsFit, elapsed: TimeDelta, journal: &mut Journal) -> CouplingsFit {
    let record = CouplingsFitted::new(Utc::now(), elapsed, &fit);
    match journal.append(Utc::now(), Observation::CouplingsFitted(Box::new(record))) {
        Ok(()) => fit,
        Err(error) => {
            tracing::warn!(%error, "Couplings fit not journaled, run declared");
            fit.refused(CouplingsRefusal::Unjournaled {
                cause: error.to_string(),
            })
        }
    }
}

/// The newest security details snapshot before `today`, as the session's ranking reads it.
async fn details_before(
    archive: &Bucket,
    today: SessionDate,
) -> Result<DetailsSnapshot, CouplingsRefusal> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::couplings::fixtures::{
        calendar, co_moving, daily_bar, fitted, session, symbol,
    };
    use crate::common::journal::RunId;

    /// A journal in a fresh directory, and the directory.
    fn journal() -> (Journal, std::path::PathBuf) {
        let directory =
            std::env::temp_dir().join(format!("fund-couplings-{}", uuid::Uuid::new_v4()));
        let journal = Journal::open(&directory, RunId::new(uuid::Uuid::new_v4())).unwrap();
        (journal, directory)
    }

    /// A priced fit journaled is returned as it was, its record written; one whose record the journal refuses is
    /// refused as unjournaled under its own counts, so the run prices declared rather than from an unrecorded matrix.
    #[test]
    fn test_a_fit_the_journal_refuses_prices_nothing() {
        let names = ["NA", "NB", "NC", "ND", "NE", "NF", "NG", "NH"];
        let (periods, industries) = co_moving(&names, 40, 1.0);
        let fit = fitted(&periods, &industries, session(40).regular_close());
        assert!(matches!(fit, CouplingsFit::Priced { .. }), "{fit:?}");
        let (mut written, directory) = journal();
        assert_eq!(
            journaled_fit(fit.clone(), TimeDelta::seconds(2), &mut written),
            fit
        );
        let lines: String = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
            .collect();
        assert_eq!(lines.matches("couplings_fitted").count(), 1, "{lines}");
        std::fs::remove_dir_all(&directory).unwrap();
        let (mut refusing, directory) = journal();
        std::fs::remove_dir_all(&directory).unwrap();
        let refused = journaled_fit(fit, TimeDelta::seconds(2), &mut refusing);
        assert!(
            matches!(
                &refused,
                CouplingsFit::Refused {
                    size,
                    lookback,
                    cause: CouplingsRefusal::Unjournaled { .. },
                } if (size.names(), lookback.periods()) == (10, 40)
            ),
            "{refused:?}"
        );
    }

    fn priced(lookback: u16) -> CouplingsRule {
        CouplingsRule::Priced {
            size: UniverseSize::try_from(200).unwrap(),
            lookback: LookbackSessions::try_from(lookback).unwrap(),
        }
    }

    /// A lookback of 120 reads 121 sessions, 176 calendar days at 250 sessions a year, and two weeks beyond; a short
    /// lookback still reaches two months back, and a declared rule reaches none.
    #[test]
    fn test_a_priced_rule_reaches_past_its_lookback_and_the_prior_month() {
        assert_eq!(
            [
                calendar_reach(priced(120)),
                calendar_reach(priced(3)),
                calendar_reach(CouplingsRule::Declared)
            ],
            [190, 62, 0]
        );
    }

    /// On Friday 2026-02-06 a lookback of three reads the four sessions through Thursday and all of January the
    /// ranking reads; a calendar holding only three sessions through yesterday refuses with the count rather than
    /// shortening the fit.
    #[test]
    fn test_a_fit_reads_its_lookback_and_the_prior_month_or_refuses_a_short_calendar() {
        let lookback = LookbackSessions::try_from(3).unwrap();
        let held = calendar(3 + 1 + 21);
        assert_eq!(session(24).date().to_string(), "2026-02-06");
        assert_eq!(
            fit_sessions(&held, session(24), session(23), lookback),
            Ok((0..24).map(session).collect())
        );
        let short = calendar(4);
        let refused = CouplingsRefusal::CalendarShort {
            sessions: 3,
            lookback,
        };
        assert_eq!(
            fit_sessions(&short, session(3), session(2), lookback),
            Err(refused.clone())
        );
        assert_eq!(
            refused.to_string(),
            "the calendar holds 3 sessions through yesterday, fewer than the 4 a lookback of 3 reads"
        );
    }

    fn partition(names: &[&str], on: SessionDate) -> Partition<TradeBar> {
        Partition::try_from(
            names
                .iter()
                .map(|name| daily_bar(&symbol(name), on, 10.0))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    /// In the index's provider order, the first file holding the index's bar gives the session's whole partition, a
    /// file without it passes to the next, a session no file holds is left out, a refused file reached first refuses
    /// the whole, and one past the file found is never read.
    #[test]
    fn test_each_session_s_partition_is_the_first_file_holding_the_index() {
        let index = INDEX.symbol();
        assert_eq!(index, symbol("SPY"));
        assert_eq!(INDEX_PROVIDERS, [Provider::Massive, Provider::Alpaca]);
        let refused = |on| IndexReadRefusal::Undecoded {
            session: on,
            provider: Provider::Alpaca,
        };
        let fetched = BTreeMap::from([
            (
                session(0),
                vec![
                    Ok(partition(&["SPY", "AAA"], session(0))),
                    Err(refused(session(0))),
                ],
            ),
            (
                session(1),
                vec![
                    Ok(partition(&["AAA"], session(1))),
                    Ok(partition(&["SPY", "BBB"], session(1))),
                ],
            ),
            (session(2), vec![Ok(partition(&["AAA"], session(2)))]),
        ]);
        assert_eq!(
            index_partitions(&index, fetched),
            Ok(BTreeMap::from([
                (session(0), partition(&["SPY", "AAA"], session(0))),
                (session(1), partition(&["SPY", "BBB"], session(1))),
            ]))
        );
        let refusing = BTreeMap::from([(
            session(3),
            vec![
                Err(refused(session(3))),
                Ok(partition(&["SPY"], session(3))),
            ],
        )]);
        assert_eq!(index_partitions(&index, refusing), Err(refused(session(3))));
    }
}
