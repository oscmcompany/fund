//! Databento's `mbo` records read as order events; the vendor's vocabulary ends here.

use chrono::{DateTime, Utc};
use dbn::flags;
use dbn::record::MboMsg;

use crate::common::book::Side;
use crate::common::market::order_book::{
    InstrumentId, OrderEvent, OrderEventKind, OrderId, Origin, ReceivedBeforeVenue, VenueSequence,
};
use crate::common::market::{Price, Shares};

/// The vendor's prices count billionths of a dollar, a thousand to each of our ticks.
const BILLIONTHS_PER_TICK: i64 = 1_000;

/// Why a record was not read as an order event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecordRefusal {
    #[error("action `{action}` is not one an order book publishes")]
    Action { action: char },
    #[error("side `{side}` cannot rest an order")]
    Side { side: char },
    #[error("{billionths} billionths of a dollar is off the tick grid or out of range")]
    Price { billionths: i64 },
    #[error("{nanoseconds} nanoseconds is not an instant")]
    Time { nanoseconds: u64 },
    #[error(transparent)]
    Received(#[from] ReceivedBeforeVenue),
}

/// A record the vendor flagged as following an unrecoverable gap in its channel, after which no book on it is whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("record {sequence:?} of instrument {instrument:?} follows a gap in its channel")]
pub struct ChannelGap {
    pub instrument: InstrumentId,
    pub sequence: VenueSequence,
}

/// The gap `record` is flagged as following, if any.
pub fn channel_gap(record: &MboMsg) -> Option<ChannelGap> {
    (record.flags.raw() & flags::MAYBE_BAD_BOOK != 0).then_some(ChannelGap {
        instrument: InstrumentId::new(record.hd.instrument_id),
        sequence: VenueSequence::new(record.sequence),
    })
}

/// `record` as an order event; a record that only carries flags reads as one that changes nothing.
pub fn order_event(record: &MboMsg) -> Result<OrderEvent, RecordRefusal> {
    let order = OrderId::new(record.order_id);
    let shares = Shares::from_units(u64::from(record.size) * crate::common::market::SHARE_SCALE);
    let action = record.action as u8 as char;
    let kind = match action {
        'A' => OrderEventKind::Added {
            order,
            side: resting_side(record.side as u8 as char)?,
            price: price(record.price)?,
            shares,
        },
        'C' => OrderEventKind::Cancelled { order, shares },
        'M' => OrderEventKind::Modified {
            order,
            price: price(record.price)?,
            shares,
        },
        'F' => OrderEventKind::Filled { order, shares },
        'T' => OrderEventKind::Traded {
            aggressor: match record.side as u8 as char {
                'N' => None,
                side => Some(resting_side(side)?),
            },
            price: price(record.price)?,
            shares,
        },
        'R' => OrderEventKind::Cleared,
        'N' => OrderEventKind::Unchanged,
        action => return Err(RecordRefusal::Action { action }),
    };
    stamped(record, kind)
}

/// `record`'s end of its event, changing no order, when it ends one and its stamps read; what a refused record
/// still marks.
pub fn event_end(record: &MboMsg) -> Option<OrderEvent> {
    stamped(record, OrderEventKind::Unchanged).ok()?.end()
}

/// `kind` stamped with `record`'s instrument, times, sequence and flags.
fn stamped(record: &MboMsg, kind: OrderEventKind) -> Result<OrderEvent, RecordRefusal> {
    let origin = match record.flags.raw() & flags::SNAPSHOT {
        0 => Origin::Live,
        _ => Origin::Snapshot,
    };
    Ok(OrderEvent::new(
        InstrumentId::new(record.hd.instrument_id),
        instant(record.hd.ts_event)?,
        instant(record.ts_recv)?,
        VenueSequence::new(record.sequence),
        origin,
        record.flags.raw() & flags::LAST != 0,
        kind,
    )?)
}

/// The side a vendor's `B` or `A` names: a resting bid buys and a resting ask sells.
fn resting_side(side: char) -> Result<Side, RecordRefusal> {
    match side {
        'B' => Ok(Side::Buy),
        'A' => Ok(Side::Sell),
        side => Err(RecordRefusal::Side { side }),
    }
}

fn price(billionths: i64) -> Result<Price, RecordRefusal> {
    let refused = RecordRefusal::Price { billionths };
    match billionths % BILLIONTHS_PER_TICK {
        0 => Price::from_ticks(billionths / BILLIONTHS_PER_TICK).map_err(|_| refused),
        _ => Err(refused),
    }
}

pub(super) fn instant(nanoseconds: u64) -> Result<DateTime<Utc>, RecordRefusal> {
    i64::try_from(nanoseconds)
        .map(DateTime::from_timestamp_nanos)
        .map_err(|_| RecordRefusal::Time { nanoseconds })
}

#[cfg(test)]
pub(super) mod tests {
    use dbn::enums::rtype;
    use dbn::record::RecordHeader;
    use dbn::{FlagSet, UNDEF_PRICE, UNDEF_TIMESTAMP};

    use super::*;

    /// A synthetic record: `ts_recv` lands `delay` nanoseconds after `ts_event`.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::laboratory::depth) fn record(
        instrument: u32,
        action: u8,
        side: u8,
        order: u64,
        billionths: i64,
        size: u32,
        ts_event: u64,
        sequence: u32,
        raw_flags: u8,
    ) -> MboMsg {
        MboMsg {
            hd: RecordHeader::new::<MboMsg>(rtype::MBO, 1, instrument, ts_event),
            order_id: order,
            price: billionths,
            size,
            flags: FlagSet::new(raw_flags),
            channel_id: 0,
            action: action as std::ffi::c_char,
            side: side as std::ffi::c_char,
            ts_recv: ts_event + 200_000,
            ts_in_delta: 0,
            sequence,
        }
    }

    #[test]
    fn test_each_action_reads_as_its_event_with_prices_in_ticks_and_whole_shares() {
        let read = |action: u8, side: u8| {
            order_event(&record(
                7,
                action,
                side,
                42,
                12_340_000_000,
                300,
                1_000,
                9,
                flags::LAST,
            ))
            .unwrap()
            .kind()
        };
        let (order, price, shares) = (
            OrderId::new(42),
            Price::from_ticks(12_340_000).unwrap(),
            Shares::whole(300).unwrap(),
        );
        assert_eq!(
            read(b'A', b'B'),
            OrderEventKind::Added {
                order,
                side: Side::Buy,
                price,
                shares
            }
        );
        assert_eq!(
            read(b'A', b'A'),
            OrderEventKind::Added {
                order,
                side: Side::Sell,
                price,
                shares
            }
        );
        assert_eq!(
            read(b'C', b'A'),
            OrderEventKind::Cancelled { order, shares }
        );
        assert_eq!(
            read(b'M', b'B'),
            OrderEventKind::Modified {
                order,
                price,
                shares
            }
        );
        assert_eq!(read(b'F', b'A'), OrderEventKind::Filled { order, shares });
        assert_eq!(
            read(b'T', b'N'),
            OrderEventKind::Traded {
                aggressor: None,
                price,
                shares
            }
        );
        assert_eq!(
            read(b'T', b'B'),
            OrderEventKind::Traded {
                aggressor: Some(Side::Buy),
                price,
                shares
            }
        );
    }

    #[test]
    fn test_a_clear_reads_with_its_undefined_price_and_a_flag_only_record_changes_nothing() {
        let clear = record(7, b'R', b'N', 0, UNDEF_PRICE, 0, 1_000, 0, 0);
        assert_eq!(order_event(&clear).unwrap().kind(), OrderEventKind::Cleared);
        let flagged = record(7, b'N', b'N', 0, UNDEF_PRICE, 0, 1_000, 0, flags::LAST);
        assert_eq!(
            order_event(&flagged).unwrap().kind(),
            OrderEventKind::Unchanged
        );
    }

    #[test]
    fn test_only_a_record_flagged_after_a_gap_names_the_gap() {
        let gap = |raw_flags: u8| {
            channel_gap(&record(
                7,
                b'A',
                b'B',
                1,
                1_000_000_000,
                1,
                1_000,
                4,
                raw_flags,
            ))
        };
        assert_eq!(gap(flags::LAST | flags::BAD_TS_RECV), None);
        assert_eq!(
            gap(flags::MAYBE_BAD_BOOK),
            Some(ChannelGap {
                instrument: InstrumentId::new(7),
                sequence: VenueSequence::new(4),
            })
        );
    }

    #[test]
    fn test_the_snapshot_and_last_flags_set_the_origin_and_the_event_end() {
        let event = |raw_flags: u8| {
            order_event(&record(
                7,
                b'A',
                b'B',
                1,
                1_000_000_000,
                1,
                1_000,
                0,
                raw_flags,
            ))
            .unwrap()
        };
        let snapshot = event(flags::SNAPSHOT);
        let live = event(flags::LAST);
        assert_eq!(
            (snapshot, live),
            (
                OrderEvent::new(
                    InstrumentId::new(7),
                    DateTime::from_timestamp_nanos(1_000),
                    DateTime::from_timestamp_nanos(201_000),
                    VenueSequence::new(0),
                    Origin::Snapshot,
                    false,
                    snapshot.kind()
                )
                .unwrap(),
                OrderEvent::new(
                    InstrumentId::new(7),
                    DateTime::from_timestamp_nanos(1_000),
                    DateTime::from_timestamp_nanos(201_000),
                    VenueSequence::new(0),
                    Origin::Live,
                    true,
                    live.kind()
                )
                .unwrap()
            )
        );
    }

    #[test]
    fn test_what_cannot_be_read_is_refused_with_its_value() {
        let refused = |message: MboMsg| order_event(&message).unwrap_err();
        assert_eq!(
            refused(record(7, b'A', b'B', 1, 1_000_000_500, 1, 1_000, 0, 0)),
            RecordRefusal::Price {
                billionths: 1_000_000_500
            }
        );
        assert_eq!(
            refused(record(7, b'A', b'B', 1, UNDEF_PRICE, 1, 1_000, 0, 0)),
            RecordRefusal::Price {
                billionths: UNDEF_PRICE
            }
        );
        assert_eq!(
            refused(record(7, b'A', b'N', 1, 1_000_000_000, 1, 1_000, 0, 0)),
            RecordRefusal::Side { side: 'N' }
        );
        assert_eq!(
            refused(record(7, b'X', b'B', 1, 1_000_000_000, 1, 1_000, 0, 0)),
            RecordRefusal::Action { action: 'X' }
        );
        let mut undated = record(7, b'C', b'B', 1, 1_000_000_000, 1, 1_000, 0, 0);
        undated.ts_recv = UNDEF_TIMESTAMP;
        assert_eq!(
            refused(undated),
            RecordRefusal::Time {
                nanoseconds: UNDEF_TIMESTAMP
            }
        );
        let mut early = record(7, b'C', b'B', 1, 1_000_000_000, 1, 1_000, 0, 0);
        early.ts_recv = 999;
        assert_eq!(
            refused(early),
            RecordRefusal::Received(ReceivedBeforeVenue {
                venue_time: DateTime::from_timestamp_nanos(1_000),
                known_at: DateTime::from_timestamp_nanos(999),
            })
        );
    }
}
