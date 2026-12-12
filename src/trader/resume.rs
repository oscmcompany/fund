//! Resuming and warming a session: reading session coverage from the journal or fills, reconstructing the opening book
//! and per-name losses, warming market state from prior minutes, and reading each name's latest close.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use crate::common::book::{Book, Cash, Fill, ValuationRefusal};
use crate::common::journal::{ObservationKind, ReadLine, RunId};
use crate::common::market::aggregate::roll_up;
use crate::common::market::record::BarInterval;
use crate::common::market::state::{MarketEvent, MarketState};
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{Price, StampedPrice, Symbol};
use crate::common::monoid::{Monoid, concatenate};
use crate::common::risk::NameLosses;
use crate::common::viability::Coverage;

use super::DecisionInterval;

/// How much of the session `this_run`, started at `started`, covers: resumed when the day's journal `lines` hold
/// another run's opening or decision.
pub fn coverage(lines: &[ReadLine], this_run: RunId, started: DateTime<Utc>) -> Coverage {
    let other_run = lines.iter().any(|line| match line {
        ReadLine::Read(line) => {
            [
                <&str>::from(ObservationKind::SessionOpened),
                <&str>::from(ObservationKind::TargetDecided),
            ]
            .contains(&line.event_type())
                && line.run_id() != this_run
        }
        ReadLine::Unreadable { .. } => false,
    });
    match other_run {
        true => Coverage::ResumedAt(started),
        false => Coverage::Session,
    }
}

/// `coverage` when the day's journal does not read: resumed when a fill since the open came before `started`.
pub fn coverage_from_fills(fills: &[Fill], started: DateTime<Utc>) -> Coverage {
    match fills.iter().any(|fill| fill.filled_against() < started) {
        true => Coverage::ResumedAt(started),
        false => Coverage::Session,
    }
}

/// Where a session stands as a run starts: the book it opened with (the broker's book `now` less every fill since the
/// open), that book's worth at `close`, and each name's gain since the open. Refused for a position with no close.
pub fn resumed(
    now: &Book,
    fills: &[Fill],
    close: impl Fn(&Symbol) -> Option<Price>,
) -> Result<(Book, Cash, NameLosses), ValuationRefusal> {
    let opened = fills.iter().fold(now.clone(), |book, fill| {
        book.combine(Book::of(fill).negated())
    });
    let opening = opened.value(&close)?;
    let mut losses = NameLosses::open(&opened, close)?;
    for fill in fills {
        losses.take(fill);
    }
    Ok((opened, opening, losses))
}

/// The state a session deciding on `decision` bars starts from: the one-minute bars of `symbols` folded in beside their
/// decision bars, so each series holds its latest. On five-minute decisions it panics on a daily bar.
pub fn warm(
    minutes: impl IntoIterator<Item = TradeBar>,
    symbols: &BTreeSet<Symbol>,
    decision: DecisionInterval,
) -> MarketState {
    let minutes: Vec<TradeBar> = minutes
        .into_iter()
        .filter(|bar| symbols.contains(bar.symbol()))
        .collect();
    let rolled = rolled_up(&minutes, decision);
    concatenate(
        minutes
            .into_iter()
            .chain(rolled)
            .map(|bar| MarketState::of(MarketEvent::Trades(bar))),
    )
}

/// `minutes` rolled up into `decision` bars, as the archive rolls a session's minutes; none when the minutes are the
/// decision bars already. Panics on a daily bar under five-minute decisions.
pub(super) fn rolled_up(minutes: &[TradeBar], decision: DecisionInterval) -> Vec<TradeBar> {
    match decision {
        DecisionInterval::OneMinute => Vec::new(),
        DecisionInterval::FiveMinute => roll_up(minutes, BarInterval::FiveMinute)
            .expect("one-minute bars roll up to five minutes"),
    }
}

/// Each symbol's latest close among `bars`, however many bars without one follow it.
pub fn last_closes(bars: &[TradeBar]) -> BTreeMap<Symbol, Price> {
    let mut closes = BTreeMap::new();
    for bar in bars {
        if let Some(close) = bar.sums().open_close().map(|prices| prices.close()) {
            closes
                .entry(bar.symbol().clone())
                .and_modify(|latest: &mut StampedPrice| *latest = (*latest).max(close))
                .or_insert(close);
        }
    }
    closes
        .into_iter()
        .map(|(symbol, close)| (symbol, close.price()))
        .collect()
}
