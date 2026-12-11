//! Alpaca's spelling of a quote or print read into the fold's events: its tape letter, its condition letters read
//! through the listing, and prices and sizes counted in millionths. The laboratory's tape and the trader's stream both
//! read through here, so one tick decodes alike wherever it arrives.

use chrono::{DateTime, Utc};

use super::FoldEvent;
use super::event::{EventRefusal, HaltUpdate, PrintUpdate, PrintVenue, QuoteSides, QuoteUpdate};
use crate::common::market::quote_conditions::{QuoteClass, QuoteLetters, classify};
use crate::common::market::ticks::{AlpacaQuoteTick, AlpacaTradeTick, Millionths};
use crate::common::market::trade_bars::{ConditionLetter, Eligibility, Tape, TradeConditions};
use crate::common::market::{Price, Shares, Symbol};

/// Alpaca's letter for an intermarket sweep.
pub const ALPACA_SWEEP: ConditionLetter = ConditionLetter::of('F');

/// The exchange Alpaca reports an off-exchange print on (the trade reporting facilities).
pub const ALPACA_OFF_EXCHANGE: &str = "D";

/// Why a tick's letters were not read, the spelling at fault kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unlettered {
    /// A quote with no condition at all: null, or an empty list, which no sampled session carried on a regular
    /// quote, so it is refused rather than guessed a touch or not.
    Absent,
    /// A condition letter that is not one letter, or one the listing does not spell on the tick's tape.
    Letter(Option<String>),
    Tape(Option<String>),
}

/// The tape an Alpaca tape letter reports under: `A` and `B` under CTA's letters, `C` under UTP's.
pub fn tape_of(spelled: Option<&str>) -> Result<Tape, Unlettered> {
    match spelled {
        Some("A" | "B") => Ok(Tape::ConsolidatedTape),
        Some("C") => Ok(Tape::UnlistedTrading),
        Some(_) | None => Err(Unlettered::Tape(spelled.map(String::from))),
    }
}

/// The class of a quote whose `letters` are read on `tape` through the listing's `listing`.
pub fn quote_class<'a>(
    tape: Option<&str>,
    letters: Option<impl IntoIterator<Item = Option<&'a str>>>,
    listing: &QuoteLetters,
) -> Result<QuoteClass, Unlettered> {
    let tape = tape_of(tape)?;
    let conditions = letters
        .ok_or(Unlettered::Absent)?
        .into_iter()
        .map(|letter| {
            letter
                .and_then(|letter| ConditionLetter::new(letter).ok())
                .and_then(|letter| listing.condition(tape, letter))
                .ok_or_else(|| Unlettered::Letter(letter.map(String::from)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    match conditions.is_empty() {
        true => Err(Unlettered::Absent),
        false => Ok(classify(&conditions)),
    }
}

/// Whether a print whose `letters` are read on `tape` was a sweep, and what they let it update under `table`; a print
/// with no letters is a regular sale.
pub fn print_conditions<'a>(
    tape: Option<&str>,
    letters: Option<impl IntoIterator<Item = Option<&'a str>>>,
    table: &TradeConditions,
) -> Result<(bool, Eligibility), Unlettered> {
    let tape = tape_of(tape)?;
    let Some(letters) = letters else {
        return Ok((false, table.eligibility_of_letters(tape, &[])));
    };
    let letters = letters
        .into_iter()
        .map(|letter| {
            letter
                .and_then(|letter| ConditionLetter::new(letter).ok())
                .ok_or_else(|| Unlettered::Letter(letter.map(String::from)))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((
        letters.contains(&ALPACA_SWEEP),
        table.eligibility_of_letters(tape, &letters),
    ))
}

/// Where a print reported on `exchange` printed.
pub fn print_venue(exchange: Option<&str>) -> PrintVenue {
    match exchange == Some(ALPACA_OFF_EXCHANGE) {
        true => PrintVenue::OffExchange,
        false => PrintVenue::Exchange,
    }
}

/// A side's price from millionths, absent where none is held or no `Price` can be one, zero and negative included.
pub fn price(raw: Option<i128>) -> Option<Price> {
    raw.and_then(|raw| i64::try_from(raw).ok())
        .and_then(|ticks| Price::from_ticks(ticks).ok())
}

/// A size from millionths as quoted, zero included, absent where none is held or a negative one.
pub fn size(raw: Option<i128>) -> Option<Shares> {
    raw.and_then(|raw| u64::try_from(raw).ok())
        .map(Shares::from_units)
}

/// A size column a tick may lack, named as the ticks family spells it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::IntoStaticStr, strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum SizeColumn {
    BidSize,
    AskSize,
    Size,
}

/// Why a tick was not read into an event, with the spelling or field at fault.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TickRefusal {
    NoSipStamp,
    Letters(Unlettered),
    NoPrice,
    NoSize { column: SizeColumn },
    NoShares,
}

/// A quote tick as the fold takes it: an update, a pause or resumption, or nothing for a quote its conditions withdraw.
#[derive(Debug, Clone, PartialEq)]
pub enum LetteredQuote {
    Event(FoldEvent),
    Withdrawn(QuoteClass),
}

/// The quote of `symbol` from its sides in millionths, known at `known_at` and stamped by its venue at `venue_time`,
/// for the `class` its conditions read as.
pub fn quote_of(
    symbol: Symbol,
    known_at: DateTime<Utc>,
    venue_time: DateTime<Utc>,
    [bid, ask, bid_size, ask_size]: [Option<i128>; 4],
    class: QuoteClass,
) -> Result<LetteredQuote, TickRefusal> {
    match class {
        QuoteClass::Touch => {
            let sized = |raw, column| size(raw).ok_or(TickRefusal::NoSize { column });
            let sides = QuoteSides::of(
                price(bid),
                price(ask),
                sized(bid_size, SizeColumn::BidSize)?,
                sized(ask_size, SizeColumn::AskSize)?,
            );
            let update = QuoteUpdate::new(symbol, known_at, venue_time, sides)
                .expect("a venue stamp is never after the SIP's here");
            Ok(LetteredQuote::Event(FoldEvent::Quote(update)))
        }
        QuoteClass::Halt(halt) => Ok(LetteredQuote::Event(FoldEvent::Halt(HaltUpdate::new(
            symbol, known_at, halt,
        )))),
        QuoteClass::NotFirm(_) | QuoteClass::Unqualified => Ok(LetteredQuote::Withdrawn(class)),
    }
}

fn millionths(value: Option<Millionths>) -> Option<i128> {
    value.map(|value| i128::from(value.value()))
}

/// A streamed quote tick of `symbol`, known at its SIP stamp, which Alpaca keeps as the venue's too.
pub fn quote_event(
    symbol: Symbol,
    tick: &AlpacaQuoteTick,
    listing: &QuoteLetters,
) -> Result<LetteredQuote, TickRefusal> {
    let known_at = tick.timestamp.ok_or(TickRefusal::NoSipStamp)?;
    let class = quote_class(
        tick.tape.as_deref(),
        tick.conditions
            .as_ref()
            .map(|letters| letters.iter().map(|letter| Some(letter.as_str()))),
        listing,
    )
    .map_err(TickRefusal::Letters)?;
    quote_of(
        symbol,
        known_at,
        known_at,
        [
            millionths(tick.bid_price),
            millionths(tick.ask_price),
            millionths(tick.bid_size),
            millionths(tick.ask_size),
        ],
        class,
    )
}

/// A streamed trade tick of `symbol` as a print, known at its SIP stamp and classified by `table`.
pub fn print_event(
    symbol: Symbol,
    tick: &AlpacaTradeTick,
    table: &TradeConditions,
) -> Result<PrintUpdate, TickRefusal> {
    let known_at = tick.timestamp.ok_or(TickRefusal::NoSipStamp)?;
    let price = price(millionths(tick.price)).ok_or(TickRefusal::NoPrice)?;
    let shares = size(millionths(tick.size)).ok_or(TickRefusal::NoSize {
        column: SizeColumn::Size,
    })?;
    let (sweep, eligibility) = print_conditions(
        tick.tape.as_deref(),
        tick.conditions
            .as_ref()
            .map(|letters| letters.iter().map(|letter| Some(letter.as_str()))),
        table,
    )
    .map_err(TickRefusal::Letters)?;
    PrintUpdate::new(
        symbol,
        known_at,
        known_at,
        price,
        shares,
        sweep,
        print_venue(tick.exchange.as_deref()),
        eligibility,
    )
    .map_err(|refusal| match refusal {
        EventRefusal::NoShares { .. } => TickRefusal::NoShares,
        EventRefusal::ReceivedBeforeVenue { .. } => {
            unreachable!("a print here is stamped by the venue at its SIP stamp")
        }
    })
}

#[cfg(test)]
mod tests {
    use strum::IntoEnumIterator;

    use super::*;

    /// Each size column is named as the ticks family spells its column.
    #[test]
    fn test_each_size_column_is_named_as_the_ticks_spell_it() {
        let names: Vec<&'static str> = SizeColumn::iter().map(Into::into).collect();
        assert_eq!(names, ["bid_size", "ask_size", "size"]);
    }
}
