//! Resuming and warming a session: carrying what the session's earlier runs journaled, reconstructing the opening book
//! and per-name losses, warming market state from prior minutes, and reading each name's latest close.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use crate::common::book::{Book, Cash, Fill, ValuationRefusal};
use crate::common::journal::{self, Observation, ObservationKind, ReadLine, RunId};
use crate::common::market::state::{MarketEvent, MarketState};
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{Price, StampedPrice, Symbol};
use crate::common::monoid::{Monoid, concatenate};
use crate::common::order::{ClientOrderId, FillId, Marked, MarkoutHorizon, OrderFilled};
use crate::common::playbook::HorizonsHeld;
use crate::common::risk::NameLosses;
use crate::common::viability::{Coverage, ViabilityTally};

use super::DecisionInterval;

/// How much of the session `this_run`, started at `started`, covers: resumed when the day's journal `lines` hold
/// another run's opening or decision.
pub fn coverage(lines: &[ReadLine], this_run: RunId, started: DateTime<Utc>) -> Coverage {
    match earlier_runs(lines, this_run).is_empty() {
        true => Coverage::Session,
        false => Coverage::ResumedAt(started),
    }
}

/// A fill an earlier run of the session journaled whose markout it ended unread, due after this run started, so this
/// run reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumedMarkout {
    symbol: Symbol,
    filled: OrderFilled,
    horizon: MarkoutHorizon,
}

impl ResumedMarkout {
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn filled(&self) -> &OrderFilled {
        &self.filled
    }

    pub fn into_parts(self) -> (Symbol, OrderFilled, MarkoutHorizon) {
        (self.symbol, self.filled, self.horizon)
    }
}

/// What a run carries into a session from the records its earlier runs journaled there: what the strategy last held
/// to its horizons, the tally of what they admitted with the coverage it gives, and the markouts this run reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Carried {
    horizons: HorizonsHeld,
    tally: ViabilityTally,
    coverage: Coverage,
    markouts: Vec<ResumedMarkout>,
}

impl Carried {
    /// What a run carries when the session's journal did not read: nothing, its coverage read from the fills.
    pub fn unread(coverage: Coverage) -> Self {
        Self {
            horizons: HorizonsHeld::default(),
            tally: ViabilityTally::default(),
            coverage,
            markouts: Vec::new(),
        }
    }

    pub fn coverage(&self) -> Coverage {
        self.coverage
    }

    pub fn into_parts(self) -> (HorizonsHeld, ViabilityTally, Vec<ResumedMarkout>) {
        (self.horizons, self.tally, self.markouts)
    }
}

/// What `this_run`, started at `started`, carries from the day's journal `lines` as `Carried` names it. The tally is
/// carried whole only when every earlier run that opened or decided journaled its own, and is otherwise left behind
/// with `coverage`'s resumption; the horizons are the latest any earlier run journaled; and a markout is carried when
/// every record of it was ended unread and it falls due after `started`, since the fold reads no touch before then.
pub fn carried(lines: &[ReadLine], this_run: RunId, started: DateTime<Utc>) -> Carried {
    let mut tallies: BTreeMap<RunId, ViabilityTally> = BTreeMap::new();
    let mut horizons: Option<(DateTime<Utc>, HorizonsHeld)> = None;
    let mut symbols: BTreeMap<ClientOrderId, Symbol> = BTreeMap::new();
    let mut filled: BTreeMap<FillId, OrderFilled> = BTreeMap::new();
    // Each fill's horizon while every markout of it was ended, none once one was read or missed.
    let mut ended: BTreeMap<FillId, Option<MarkoutHorizon>> = BTreeMap::new();
    journal::observations(lines, |line, observation| {
        if line.run_id() == this_run {
            return;
        }
        match observation {
            Observation::ViabilityTallied(tally) => {
                let run = tallies.entry(line.run_id()).or_default();
                *run = run.combine(tally);
            }
            Observation::HorizonsHeld(held) => {
                if horizons
                    .as_ref()
                    .is_none_or(|(at, _)| *at <= line.timestamp())
                {
                    horizons = Some((line.timestamp(), held));
                }
            }
            Observation::OrderSubmitted(submitted) => {
                symbols.insert(submitted.client_order_id(), submitted.symbol().clone());
            }
            Observation::OrderFilled(order_filled) => {
                filled.insert(order_filled.fill_id().clone(), order_filled);
            }
            Observation::MarkoutRead(markout) => {
                let horizon = match markout.marked() {
                    Marked::Ended { .. } => Some(markout.horizon()),
                    Marked::Read { .. } | Marked::Missed { .. } => None,
                };
                ended
                    .entry(markout.fill_id().clone())
                    .and_modify(|standing| *standing = standing.and(horizon))
                    .or_insert(horizon);
            }
            Observation::ConfigurationResolved(_)
            | Observation::PartitionWritten(_)
            | Observation::PartitionFailed(_)
            | Observation::ConditionsWritten(_)
            | Observation::TicksCopied(_)
            | Observation::TicksFound(_)
            | Observation::TicksDeleted(_)
            | Observation::HealFinished(_)
            | Observation::ArchiveSurveyed(_)
            | Observation::ViewsChecked(_)
            | Observation::DatasetRead(_)
            | Observation::ExperimentRan(_)
            | Observation::QuestionDeclared(_)
            | Observation::VerdictReached(_)
            | Observation::OrderAcknowledged(_)
            | Observation::OrderClosed(_)
            | Observation::FillUncosted(_)
            | Observation::OrderFillsUnmatched(_)
            | Observation::OrderRefused(_)
            | Observation::OrderUnresolved(_)
            | Observation::OrderGuarded(_)
            | Observation::TradabilityRead(_)
            | Observation::TradabilityUnread(_)
            | Observation::BookReconciled(_)
            | Observation::TargetDecided(_)
            | Observation::DecisionSkipped(_)
            | Observation::SessionOpened(_)
            | Observation::NamesWatched(_)
            | Observation::StreamSubscribed(_)
            | Observation::StreamResubscribed(_)
            | Observation::ArrivalBoundsDerived(_)
            | Observation::ArrivalLagRead(_)
            | Observation::BarBuilt(_)
            | Observation::MinuteAbandoned(_)
            | Observation::PlaybookRead(_)
            | Observation::PlaybookUploaded(_)
            | Observation::ModelUploaded(_)
            | Observation::CostModelUploaded(_)
            | Observation::CostModelRefitted(_)
            | Observation::CostModelRefitRefused(_)
            | Observation::CostModelFollowed(_)
            | Observation::SessionHalted(_)
            | Observation::BookFlattened(_)
            | Observation::ViabilityRead(_)
            | Observation::ReadsTallied(_)
            | Observation::DriftRead(_)
            | Observation::SessionClosed(_)
            | Observation::EquityObserved(_)
            | Observation::CapitalFlowsRead(_)
            | Observation::LedgerFolded(_)
            | Observation::LedgerRefused(_)
            | Observation::LiveRecordRead(_) => {}
        }
    });
    let runs = earlier_runs(lines, this_run);
    let (coverage, tally) = match runs.iter().all(|run| tallies.contains_key(run)) {
        true => (
            Coverage::Session,
            runs.iter()
                .filter_map(|run| tallies.get(run).copied())
                .fold(ViabilityTally::empty(), ViabilityTally::combine),
        ),
        false => (Coverage::ResumedAt(started), ViabilityTally::default()),
    };
    let markouts = ended
        .into_iter()
        .filter_map(|(fill, horizon)| {
            let horizon = horizon?;
            let filled = filled.remove(&fill)?;
            let symbol = symbols.get(&filled.client_order_id())?.clone();
            (horizon.after(filled.filled_at()) > started).then_some(ResumedMarkout {
                symbol,
                filled,
                horizon,
            })
        })
        .collect();
    Carried {
        horizons: horizons.map(|(_, held)| held).unwrap_or_default(),
        tally,
        coverage,
        markouts,
    }
}

/// The runs other than `this_run` that opened or decided in the day's journal `lines`, as `coverage` reads them.
fn earlier_runs(lines: &[ReadLine], this_run: RunId) -> BTreeSet<RunId> {
    lines
        .iter()
        .filter_map(|line| match line {
            ReadLine::Read(line) => Some(line),
            ReadLine::Unreadable { .. } => None,
        })
        .filter(|line| {
            [
                <&str>::from(ObservationKind::SessionOpened),
                <&str>::from(ObservationKind::TargetDecided),
            ]
            .contains(&line.event_type())
                && line.run_id() != this_run
        })
        .map(|line| line.run_id())
        .collect()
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
    let rolled = decision.roll_up(&minutes);
    concatenate(
        minutes
            .into_iter()
            .chain(rolled)
            .map(|bar| MarketState::of(MarketEvent::Trades(bar))),
    )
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
