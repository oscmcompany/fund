//! The depth columns: each venue's sampled book read at the row's arrival and its windows before, summed across the
//! venues, so the consolidated touch is the depth books' own best bid and offer.

use std::collections::BTreeSet;
use std::fmt::Write;

use crate::common::market::SHARE_SCALE;
use crate::common::storage::{Dataset, DepthKey};
use crate::common::time::SessionDate;

/// The bands around the consolidated mid, in basis points, that depth is summed within; only sampled levels count.
const BANDS: [u32; 2] = [10, 50];

/// The windows before the arrival, in seconds, that order arrivals and cancels are counted over.
const WINDOWS: [u32; 3] = [5, 30, 120];

/// The venues whose sampled books a table reads, at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthColumns(BTreeSet<Dataset>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("depth columns read at least one venue")]
pub struct NoVenues;

impl DepthColumns {
    pub fn new(venues: BTreeSet<Dataset>) -> Result<Self, NoVenues> {
        match venues.is_empty() {
            true => Err(NoVenues),
            false => Ok(Self(venues)),
        }
    }

    /// The columns the statements add to each row, in order.
    pub(super) fn names() -> Vec<String> {
        let mut names: Vec<String> = vec!["depth_imbalance_touch".into()];
        names.extend(BANDS.map(|band| format!("depth_imbalance_band_{band}")));
        names.push("depth_touch_relative".into());
        names.extend(BANDS.map(|band| format!("depth_behind_band_{band}")));
        names.push(format!("depth_imbalance_behind_band_{}", BANDS[0]));
        names.push("depth_venues_at_touch".into());
        for window in WINDOWS {
            names.extend([
                format!("order_arrival_seconds_{window}"),
                format!("order_arrival_imbalance_seconds_{window}"),
                format!("cancel_intensity_seconds_{window}"),
                format!("cancel_imbalance_seconds_{window}"),
                format!("cancel_to_add_seconds_{window}"),
            ]);
        }
        names
    }

    /// The statements writing `depth_wide`, one row per entry keyed by ticker, kind and key, after `entries` and
    /// `trades_wide` exist; `open` is the session's open as a timestamp literal.
    pub(super) fn statements(&self, session: SessionDate, open: &str) -> String {
        let states = self
            .0
            .iter()
            .map(|venue| {
                format!(
                    "SELECT '{venue}' AS venue, ticker, known_at, bid_price_ticks, bid_share_units, ask_price_ticks,
        ask_share_units, added_bid_share_units, added_ask_share_units, cancelled_bid_share_units,
        cancelled_ask_share_units
    FROM read_parquet(getvariable('scratch') || '/{path}')
    WHERE ticker IN (SELECT ticker FROM universe)",
                    venue = venue.as_str(),
                    path = DepthKey::new(venue.clone(), session).scratch_path(),
                )
            })
            .collect::<Vec<_>>()
            .join("\n    UNION ALL\n    ");
        let venues = self
            .0
            .iter()
            .map(|venue| format!("('{}')", venue.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        let offsets = WINDOWS
            .iter()
            .map(|window| format!("('back_{window}', -{window})"))
            .collect::<Vec<_>>()
            .join(", ");
        // Within `band` basis points of the mid, in integer ticks: 10000 × |2p − (bid + ask)| ≤ band × (bid + ask).
        let mut bands = String::new();
        for band in BANDS {
            for (side, distance, touch) in [
                ("bid", "best_bid + best_ask - 2 * price_ticks", "best_bid"),
                ("ask", "2 * price_ticks - best_bid - best_ask", "best_ask"),
            ] {
                let within = format!("10000 * ({distance}) <= {band} * (best_bid + best_ask)");
                let _ = write!(
                    bands,
                    "coalesce(sum(share_units) FILTER (WHERE side = '{side}' AND {within}), 0) AS band_{side}_{band},
        coalesce(sum(share_units) FILTER (WHERE side = '{side}' AND price_ticks <> {touch} AND {within}), 0)
            AS behind_{side}_{band},
        "
                );
            }
        }
        let mut features = String::new();
        for band in BANDS {
            let _ = write!(
                features,
                "(band_bid_{band} - band_ask_{band})::DOUBLE / nullif(band_bid_{band} + band_ask_{band}, 0)
            AS depth_imbalance_band_{band},
        "
            );
        }
        let _ = write!(
            features,
            "((touch_bid + touch_ask)::DOUBLE / 2 / {SHARE_SCALE}) / nullif(volume_now / nullif(print_number, 0), 0)
            AS depth_touch_relative,
        "
        );
        for band in BANDS {
            let _ = write!(
                features,
                "(behind_bid_{band} + behind_ask_{band})::DOUBLE / nullif(touch_bid + touch_ask, 0)
            AS depth_behind_band_{band},
        "
            );
        }
        let narrow = BANDS[0];
        let _ = write!(
            features,
            "(behind_bid_{narrow} - behind_ask_{narrow})::DOUBLE / nullif(behind_bid_{narrow} + behind_ask_{narrow}, 0)
            AS depth_imbalance_behind_band_{narrow},
        venues_at_touch AS depth_venues_at_touch,
        "
        );
        let mut windows = String::new();
        for window in WINDOWS {
            let difference = |count: &str, side: &str| {
                format!("(now.{count}_{side} - back_{window}.{count}_{side})")
            };
            let both = |count: &str| {
                format!(
                    "({} + {})",
                    difference(count, "bid"),
                    difference(count, "ask")
                )
            };
            let rate_since_open = |count: &str| {
                format!(
                    "((now.{count}_bid + now.{count}_ask - opened.{count}_bid - opened.{count}_ask)::DOUBLE / nullif(seconds_since_open, 0))"
                )
            };
            for (count, intensity, imbalance) in [
                (
                    "added",
                    format!("order_arrival_seconds_{window}"),
                    format!("order_arrival_imbalance_seconds_{window}"),
                ),
                (
                    "cancelled",
                    format!("cancel_intensity_seconds_{window}"),
                    format!("cancel_imbalance_seconds_{window}"),
                ),
            ] {
                let _ = write!(
                    features,
                    "({total}::DOUBLE / {window}) / nullif({rate}, 0) AS {intensity},
        ({bid} - {ask})::DOUBLE / nullif({total}, 0) AS {imbalance},
        ",
                    total = both(count),
                    rate = rate_since_open(count),
                    bid = difference(count, "bid"),
                    ask = difference(count, "ask"),
                );
            }
            let _ = write!(
                features,
                "{}::DOUBLE / nullif({}, 0) AS cancel_to_add_seconds_{window},
        ",
                both("cancelled"),
                both("added")
            );
            let _ = write!(
                windows,
                "
    LEFT JOIN (SELECT * FROM depth_flow WHERE probe = 'back_{window}') back_{window} USING (ticker, kind, key)"
            );
        }
        let features = features.trim_end().trim_end_matches(',');
        format!(
            "CREATE TEMP TABLE depth_states AS
    {states};
-- Every venue read at each probe, so a sum across venues is the consolidated book or flow at that instant.
CREATE TEMP TABLE depth_probed AS
    WITH probes AS (
        SELECT entries.ticker, entries.kind, entries.key, entries.arrival, offsets.probe, venues.venue,
            CASE offsets.probe WHEN 'open' THEN {open} ELSE entries.arrival + to_seconds(offsets.seconds) END AS probe_time
        FROM entries, (VALUES ('now', 0), {offsets}, ('open', 0)) AS offsets(probe, seconds),
            (VALUES {venues}) AS venues(venue))
    SELECT probes.*, depth_states.* EXCLUDE (ticker, venue)
    FROM probes ASOF LEFT JOIN depth_states
      ON probes.ticker = depth_states.ticker AND probes.venue = depth_states.venue
        AND probes.probe_time >= depth_states.known_at;
-- A venue with no state yet has counted nothing; totals stay integers until a ratio is taken.
CREATE TEMP TABLE depth_flow AS
    SELECT ticker, kind, key, probe,
        sum(coalesce(added_bid_share_units, 0)) AS added_bid,
        sum(coalesce(added_ask_share_units, 0)) AS added_ask,
        sum(coalesce(cancelled_bid_share_units, 0)) AS cancelled_bid,
        sum(coalesce(cancelled_ask_share_units, 0)) AS cancelled_ask
    FROM depth_probed GROUP BY ticker, kind, key, probe;
CREATE TEMP TABLE depth_levels AS
    SELECT ticker, kind, key, venue, 'bid' AS side, unnest(bid_price_ticks) AS price_ticks,
        unnest(bid_share_units) AS share_units
    FROM depth_probed WHERE probe = 'now'
    UNION ALL
    SELECT ticker, kind, key, venue, 'ask', unnest(ask_price_ticks), unnest(ask_share_units)
    FROM depth_probed WHERE probe = 'now';
CREATE TEMP TABLE depth_book AS
    WITH touch AS (
        SELECT ticker, kind, key, max(price_ticks) FILTER (WHERE side = 'bid') AS best_bid,
            min(price_ticks) FILTER (WHERE side = 'ask') AS best_ask
        FROM depth_levels GROUP BY ticker, kind, key)
    SELECT ticker, kind, key,
        sum(share_units) FILTER (WHERE side = 'bid' AND price_ticks = best_bid) AS touch_bid,
        sum(share_units) FILTER (WHERE side = 'ask' AND price_ticks = best_ask) AS touch_ask,
        {bands}count(DISTINCT venue) FILTER (WHERE (side = 'bid' AND price_ticks = best_bid)
            OR (side = 'ask' AND price_ticks = best_ask)) AS venues_at_touch
    FROM depth_levels JOIN touch USING (ticker, kind, key)
    -- Venues are sampled apart, so their sum can cross; a crossed or one-sided book has no mid to measure from.
    WHERE best_bid <= best_ask
    GROUP BY ticker, kind, key;
CREATE TEMP TABLE depth_wide AS
    SELECT entries.ticker, entries.kind, entries.key,
        (touch_bid - touch_ask)::DOUBLE / nullif(touch_bid + touch_ask, 0) AS depth_imbalance_touch,
        {features}
    FROM (SELECT *, epoch_ns(arrival - {open}) / 1e9 AS seconds_since_open FROM entries) entries
    LEFT JOIN depth_book USING (ticker, kind, key)
    LEFT JOIN trades_wide USING (ticker, kind, key)
    LEFT JOIN (SELECT * FROM depth_flow WHERE probe = 'now') now USING (ticker, kind, key)
    LEFT JOIN (SELECT * FROM depth_flow WHERE probe = 'open') opened USING (ticker, kind, key){windows};
"
        )
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;
    use crate::common::storage::ObjectKey;

    #[test]
    fn test_no_venue_is_refused_and_each_venue_is_read_from_its_own_path() {
        assert_eq!(DepthColumns::new(BTreeSet::new()), Err(NoVenues));
        let venues = ["XNAS.ITCH", "XBOS.ITCH"].map(|venue| Dataset::new(venue).unwrap());
        let depth = DepthColumns::new(venues.clone().into_iter().collect()).unwrap();
        let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 14).unwrap());
        let statements = depth.statements(session, "TIMESTAMP '2026-10-14 13:30:00'");
        for venue in venues {
            assert!(
                statements.contains(&format!("'{}' AS venue, ticker, known_at", venue.as_str()))
            );
            assert!(statements.contains(&format!(
                "/kind=depth/provider=databento/dataset={}/session=2026-10-14/data.parquet",
                venue.as_str()
            )));
        }
        assert_eq!(DepthColumns::names().len(), 23);
    }

    #[test]
    fn test_the_bucket_preamble_binds_scratch_where_a_depth_key_writes() {
        let key = DepthKey::new(
            Dataset::new("XNAS.ITCH").unwrap(),
            SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 14).unwrap()),
        );
        let path = key.path();
        let prefix = path.strip_suffix(&key.scratch_path()).unwrap();
        assert_eq!(prefix, "scratch/ticks/");
        assert!(
            crate::common::laboratory::event_table::BUCKET_PREAMBLE
                .contains(&format!("'/{}';", prefix.trim_end_matches('/')))
        );
    }
}
