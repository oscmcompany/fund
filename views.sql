-- Views over the archive layout of `src/common/storage.rs`: one series per provider view, and provider-neutral views
-- that take one provider per session, so no session mixes two cadences or two providers. Reads the buckets named by
-- AWS_S3_ARCHIVE_BUCKET_NAME and AWS_S3_PROFILE_BUCKET_NAME with the local AWS credential chain.

-- The setup must hold before any view is defined; a view that fails afterwards leaves the others usable.
.bail on
-- Instants print in UTC, as stored.
SET TimeZone = 'UTC';
INSTALL httpfs;
LOAD httpfs;
INSTALL aws;
LOAD aws;
CREATE OR REPLACE SECRET archive (TYPE s3, PROVIDER credential_chain);
-- An unset variable reads as empty, which would point every view at `s3:///`.
SET VARIABLE archive_bucket = CASE
    WHEN getenv('AWS_S3_ARCHIVE_BUCKET_NAME') = '' THEN error('AWS_S3_ARCHIVE_BUCKET_NAME is not set')
    ELSE getenv('AWS_S3_ARCHIVE_BUCKET_NAME')
END;
SET VARIABLE profile_bucket = CASE
    WHEN getenv('AWS_S3_PROFILE_BUCKET_NAME') = '' THEN error('AWS_S3_PROFILE_BUCKET_NAME is not set')
    ELSE getenv('AWS_S3_PROFILE_BUCKET_NAME')
END;

-- The partitions of a session-partitioned series that `days` globs, `year`/`month`/`day` folded into `session`.
CREATE OR REPLACE MACRO partitions(bucket, series, days) AS TABLE
SELECT * EXCLUDE (year, month, day), make_date(year, month, day) AS session
FROM read_parquet(
    's3://' || getvariable(bucket) || '/' || series || days || '/data.parquet',
    hive_partitioning = true,
    hive_types = {'year': BIGINT, 'month': BIGINT, 'day': BIGINT}
);

-- Every session of a series; filter on a `session` range, which prunes files, never on `year(session)`, which reads all.
CREATE OR REPLACE MACRO sessions(bucket, series) AS TABLE
SELECT * FROM partitions(bucket, series, 'year=*/month=*/day=*');

-- A nanosecond instant rounded up to the microsecond a `TIMESTAMPTZ` holds, so it is never read as earlier than it was.
CREATE OR REPLACE MACRO microsecond_ceiling(instant) AS make_timestamptz((epoch_ns(instant) + 999) // 1000);

-- A reference table's snapshots, dated by `as_of`, each row with `known_at`, the instant its file was fetched; a file
-- whose metadata lacks that instant fails any read of its rows, whatever the query selects.
CREATE OR REPLACE MACRO snapshots(series) AS TABLE
WITH fetched AS (
    SELECT file_name, microsecond_ceiling(decode(value)::TIMESTAMP_NS) AS known_at
    FROM parquet_kv_metadata('s3://' || getvariable('archive_bucket') || '/' || series || 'as_of=*/data.parquet')
    WHERE decode(key) = 'fund.fetched_at'
)
SELECT snapshot.* EXCLUDE (filename), fetched.known_at
FROM read_parquet(
    's3://' || getvariable('archive_bucket') || '/' || series || 'as_of=*/data.parquet',
    hive_partitioning = true,
    hive_types = {'as_of': DATE},
    filename = true
) AS snapshot
LEFT JOIN fetched ON fetched.file_name = snapshot.filename
WHERE CASE WHEN fetched.known_at IS NULL THEN error(snapshot.filename || ' has no fund.fetched_at') ELSE true END;

-- The sessions a market-data series holds, read from its file listing rather than its rows.
CREATE OR REPLACE MACRO held_sessions(series) AS TABLE
SELECT make_date(parts.year::BIGINT, parts.month::BIGINT, parts.day::BIGINT) AS session
FROM (
    SELECT regexp_extract(file, 'year=(\d+)/month=(\d+)/day=(\d+)/', ['year', 'month', 'day']) AS parts
    FROM glob('s3://' || getvariable('archive_bucket') || '/' || series || 'year=*/month=*/day=*/data.parquet')
);

-- One series both providers carry, Massive's where it holds the session and Alpaca's otherwise; `provider` says which.
-- Massive's tick series have had no writer since 2026-10-26, so every later session is Alpaca's.
CREATE OR REPLACE MACRO preferred(massive, alpaca) AS TABLE
SELECT * FROM sessions('archive_bucket', massive)
UNION ALL
SELECT * FROM sessions('archive_bucket', alpaca)
WHERE session NOT IN (SELECT session FROM held_sessions(massive));

-- A journaled count of millionths, a `Price` or `Shares`, in units.
CREATE OR REPLACE MACRO millionths(value) AS CAST(value AS DECIMAL(38, 0)) * 0.000001;

-- A journaled count of trillionths, a `DollarVolume`, in dollars.
CREATE OR REPLACE MACRO trillionths(value) AS CAST(value AS DECIMAL(38, 0)) * 0.000000000001;
.bail off

-- Each one-minute bar a trader run built live against the archive's for the same symbol and minute, in the partitions
-- `days` globs, over the names the run watched from its first journaled bar to its last: `presence` says which side
-- holds the bar and each `*_difference` is trader minus archive in the archive's units, `NULL` where either side lacks
-- the value.
CREATE OR REPLACE MACRO bar_seam_over(days) AS TABLE
WITH trader_journal AS (
    SELECT * FROM partitions('profile_bucket', 'records/journal/producer=trader/', days)
),
trader AS (
    SELECT
        session,
        run_id,
        payload ->> '$.symbol' AS symbol,
        CAST(payload ->> '$.timestamp' AS TIMESTAMPTZ) AS timestamp,
        CAST(payload ->> '$.trade_count' AS UBIGINT) AS trade_count,
        millionths(payload ->> '$.volume') AS volume,
        trillionths(payload ->> '$.dollar_volume') AS dollar_volume,
        CAST(payload ->> '$.opened_at' AS TIMESTAMPTZ) AS opened_at,
        millionths(payload ->> '$.open') AS open,
        CAST(payload ->> '$.closed_at' AS TIMESTAMPTZ) AS closed_at,
        millionths(payload ->> '$.close') AS close,
        millionths(payload ->> '$.high') AS high,
        millionths(payload ->> '$.low') AS low
    FROM trader_journal
    WHERE event_type = 'bar_built' AND (payload ->> '$.interval') = 'one_minute'
),
runs AS (
    SELECT run_id, session, min(timestamp) AS first, max(timestamp) AS last FROM trader GROUP BY run_id, session
),
-- The configured universe plus any held name the run built a bar for.
watched AS (
    SELECT run_id, unnest(string_split(payload ->> '$.parameters.universe.value', ',')) AS symbol
    FROM trader_journal
    WHERE event_type = 'configuration_resolved'
    UNION
    SELECT run_id, symbol FROM trader
),
archive AS (
    SELECT runs.run_id, bars.*
    FROM partitions('archive_bucket', 'data/equity/stage=parsed/trades/provider=alpaca/interval=one_minute/', days) AS bars
    JOIN runs ON runs.session = bars.session
    JOIN watched ON watched.run_id = runs.run_id AND watched.symbol = bars.symbol
    WHERE bars.timestamp BETWEEN runs.first AND runs.last
)
SELECT
    coalesce(trader.run_id, archive.run_id) AS run_id,
    coalesce(trader.session, archive.session) AS session,
    coalesce(trader.symbol, archive.symbol) AS symbol,
    coalesce(trader.timestamp, archive.timestamp) AS timestamp,
    CASE
        WHEN archive.symbol IS NULL THEN 'trader_only'
        WHEN trader.symbol IS NULL THEN 'archive_only'
        ELSE 'both'
    END AS presence,
    CAST(trader.trade_count AS BIGINT) - CAST(archive.trade_count AS BIGINT) AS trade_count_difference,
    trader.volume - archive.volume AS volume_difference,
    trader.dollar_volume - archive.dollar_volume AS dollar_volume_difference,
    trader.opened_at - archive.opened_at AS opened_at_difference,
    trader.open - archive.open AS open_difference,
    trader.closed_at - archive.closed_at AS closed_at_difference,
    trader.close - archive.close AS close_difference,
    trader.high - archive.high AS high_difference,
    trader.low - archive.low AS low_difference
FROM trader
FULL OUTER JOIN archive
    ON archive.run_id = trader.run_id AND archive.symbol = trader.symbol AND archive.timestamp = trader.timestamp;

-- The seam for one session, reading only that day's journal and trade bars; it fails until both partitions exist.
CREATE OR REPLACE MACRO bar_seam_on(day) AS TABLE
SELECT * FROM bar_seam_over(strftime(day, 'year=%Y/month=%m/day=%d'));

-- One-minute quote bars the nightly folds from Alpaca's SIP quotes.
CREATE OR REPLACE VIEW alpaca_minute_quote_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/quotes/provider=alpaca/interval=one_minute/');

-- Five-minute quote bars rolled up from Alpaca's one-minute quote bars.
CREATE OR REPLACE VIEW alpaca_five_minute_quote_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/quotes/provider=alpaca/interval=five_minute/');

-- Daily quote bars rolled up from Alpaca's one-minute quote bars.
CREATE OR REPLACE VIEW alpaca_daily_quote_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/quotes/provider=alpaca/interval=one_day/');

-- One-minute trade bars derived from Alpaca's SIP trades over the whole Eastern day by the trader's own fold.
CREATE OR REPLACE VIEW alpaca_minute_trade_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/trades/provider=alpaca/interval=one_minute/');

-- Five-minute trade bars rolled up from Alpaca's one-minute trade bars.
CREATE OR REPLACE VIEW alpaca_five_minute_trade_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/trades/provider=alpaca/interval=five_minute/');

-- Daily trade bars rolled up from Alpaca's one-minute trade bars.
CREATE OR REPLACE VIEW alpaca_daily_trade_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/');

-- Massive's tick series below are historical: no writer has added a session since 2026-10-26.

-- One-minute quote bars folded from Massive's quote flat files, time-weighted over regular hours.
CREATE OR REPLACE VIEW massive_minute_quote_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/quotes/provider=massive/interval=one_minute/');

-- Five-minute quote bars rolled up from Massive's one-minute quote bars.
CREATE OR REPLACE VIEW massive_five_minute_quote_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/quotes/provider=massive/interval=five_minute/');

-- Daily quote bars rolled up from Massive's one-minute quote bars.
CREATE OR REPLACE VIEW massive_daily_quote_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/quotes/provider=massive/interval=one_day/');

-- One-minute trade bars folded from Massive's trade flat files over the whole Eastern day.
CREATE OR REPLACE VIEW massive_minute_trade_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/trades/provider=massive/interval=one_minute/');

-- Five-minute trade bars rolled up from Massive's one-minute trade bars.
CREATE OR REPLACE VIEW massive_five_minute_trade_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/trades/provider=massive/interval=five_minute/');

-- Daily trade bars rolled up from Massive's one-minute trade bars.
CREATE OR REPLACE VIEW massive_daily_trade_bars AS
SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/trades/provider=massive/interval=one_day/');

-- One-minute quote bars from either provider, one provider per session.
CREATE OR REPLACE VIEW minute_quote_bars AS
SELECT * FROM preferred(
    'data/equity/stage=parsed/quotes/provider=massive/interval=one_minute/',
    'data/equity/stage=parsed/quotes/provider=alpaca/interval=one_minute/'
);

-- Five-minute quote bars from either provider, one provider per session.
CREATE OR REPLACE VIEW five_minute_quote_bars AS
SELECT * FROM preferred(
    'data/equity/stage=parsed/quotes/provider=massive/interval=five_minute/',
    'data/equity/stage=parsed/quotes/provider=alpaca/interval=five_minute/'
);

-- Daily quote bars from either provider, one provider per session.
CREATE OR REPLACE VIEW daily_quote_bars AS
SELECT * FROM preferred(
    'data/equity/stage=parsed/quotes/provider=massive/interval=one_day/',
    'data/equity/stage=parsed/quotes/provider=alpaca/interval=one_day/'
);

-- One-minute trade bars from either provider, one provider per session.
CREATE OR REPLACE VIEW minute_trade_bars AS
SELECT * FROM preferred(
    'data/equity/stage=parsed/trades/provider=massive/interval=one_minute/',
    'data/equity/stage=parsed/trades/provider=alpaca/interval=one_minute/'
);

-- Five-minute trade bars from either provider, one provider per session.
CREATE OR REPLACE VIEW five_minute_trade_bars AS
SELECT * FROM preferred(
    'data/equity/stage=parsed/trades/provider=massive/interval=five_minute/',
    'data/equity/stage=parsed/trades/provider=alpaca/interval=five_minute/'
);

-- Daily trade bars from either provider, one provider per session.
CREATE OR REPLACE VIEW daily_trade_bars AS
SELECT * FROM preferred(
    'data/equity/stage=parsed/trades/provider=massive/interval=one_day/',
    'data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/'
);

-- Each snapshot of the trade conditions table, one row per condition code.
CREATE OR REPLACE VIEW trade_conditions AS
SELECT * FROM snapshots('data/equity/stage=parsed/reference/provider=massive/table=conditions/');

-- Each snapshot of the bbo quote conditions, parsed from the same listing as the trade conditions.
CREATE OR REPLACE VIEW quote_conditions AS
SELECT * FROM snapshots('data/equity/stage=parsed/reference/provider=massive/table=quote_conditions/');

-- Each quarterly snapshot of every symbol's details as Massive held them on `as_of`.
CREATE OR REPLACE VIEW security_details AS
SELECT * FROM snapshots('data/equity/stage=parsed/reference/provider=massive/table=security_details/');

-- Each quarterly snapshot of the industry code each annual report's header assigned a filer of common stock or a
-- depositary receipt Massive gives no code, one row per report; `known_at` is EDGAR's `accepted_at`, the filing's
-- publication as DuckDB reads it to the microsecond, and a null code reads as the filer left unclassified, ending any
-- earlier code.
CREATE OR REPLACE VIEW filed_industry_codes AS
SELECT * REPLACE (accepted_at AS known_at)
FROM snapshots('data/equity/stage=parsed/reference/provider=sec/table=filed_industry_codes/');

-- Each nightly snapshot of Massive's whole split table, dated by the session it was taken after.
CREATE OR REPLACE VIEW splits AS
SELECT * FROM snapshots('data/equity/stage=parsed/reference/provider=massive/table=splits/');

-- Each nightly snapshot of the dates a symbol's series may not be read across, from Alpaca's corporate actions.
CREATE OR REPLACE VIEW series_boundaries AS
SELECT * FROM snapshots('data/equity/stage=parsed/reference/provider=alpaca/table=series_boundaries/');

-- Each nightly snapshot of whether every active asset was shortable and easy to borrow, as Alpaca listed it after the
-- session's close; a session trades on the snapshot dated before it.
CREATE OR REPLACE VIEW borrow_flags AS
SELECT * FROM snapshots('data/equity/stage=parsed/reference/provider=alpaca/table=borrow_flags/');

-- Every producer's journal, the hosts' and the operator's, one row per line; `payload` is JSON text for `json_extract`.
CREATE OR REPLACE VIEW journal AS
SELECT * FROM sessions('profile_bucket', 'records/journal/producer=*/');

-- Each trading session's last drift read: its forecast specification, its entries' edge and priced exit against their
-- markouts, its realized-over-forecast ratio when edge is positive, its unmarked fills by cause, and its net per
-- admitted decision in dollars, none when no reading valued it or a resumed run's tally left the count unread;
-- cross-session block errors and verdicts live in `drift_followed`.
CREATE OR REPLACE VIEW drift AS
WITH latest AS (
    SELECT
        CAST(payload ->> '$.session' AS DATE) AS session,
        payload ->> '$.model.kind' AS model_kind,
        payload ->> '$.model.key.model.name' AS model_name,
        CAST(payload ->> '$.model.key.model.version' AS UINTEGER) AS model_version,
        CAST(payload ->> '$.model.key.horizon_seconds' AS UINTEGER) AS horizon_seconds,
        CAST(payload ->> '$.model.key.calibration_slope' AS DOUBLE) AS calibration_slope,
        payload ->> '$.model.unkeyed.reason' AS unkeyed_reason,
        CAST(payload ->> '$.tally.marked' AS UBIGINT) AS marked,
        CAST(payload ->> '$.tally.unmarked.missed' AS UBIGINT) AS missed,
        CAST(payload ->> '$.tally.unmarked.ended' AS UBIGINT) AS ended,
        CAST(payload ->> '$.tally.unmarked.unquoted' AS UBIGINT) AS unquoted,
        CAST(payload ->> '$.tally.unmarked.unrealized' AS UBIGINT) AS unrealized,
        CAST(payload ->> '$.tally.unmarked.unjournaled' AS UBIGINT) AS unjournaled,
        trillionths(payload ->> '$.tally.edge') AS edge,
        trillionths(payload ->> '$.tally.priced') AS priced,
        trillionths(payload ->> '$.tally.markout') AS markout,
        trillionths(payload ->> '$.valued.net') AS net,
        CAST(payload ->> '$.valued.admitted.session' AS UBIGINT) AS admitted,
        CAST(payload ->> '$.valued.admitted.resumed_at' AS TIMESTAMPTZ) AS resumed_at,
        CAST(payload ->> '$.unread' AS UBIGINT) AS unread
    FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type = 'drift_read'
    QUALIFY row_number() OVER (
        PARTITION BY CAST(payload ->> '$.session' AS DATE)
        ORDER BY timestamp DESC, sequence DESC, run_id DESC
    ) = 1
)
SELECT
    session,
    model_kind,
    model_name,
    model_version,
    horizon_seconds,
    calibration_slope,
    unkeyed_reason,
    marked,
    missed,
    ended,
    unquoted,
    unrealized,
    unjournaled,
    edge,
    priced,
    markout,
    CASE WHEN edge > 0 THEN markout / edge END AS realized,
    net,
    admitted,
    resumed_at,
    net / nullif(admitted, 0) AS net_per_decision,
    unread
FROM latest;

-- Each trader session's latest loss attribution: its net in dollars, each cause's count, how the loss was attributed
-- (won, unvalued, nominal or lost), the causes a lost session counted, and unreadable journal lines.
CREATE OR REPLACE VIEW losses AS
SELECT
    CAST(payload ->> '$.session' AS DATE) AS session,
    trillionths(payload ->> '$.net') AS net,
    CAST(payload ->> '$.counts.couplings_fallback' AS UBIGINT) AS couplings_fallback,
    CAST(payload ->> '$.counts.relaxation_capped' AS UBIGINT) AS relaxation_capped,
    CAST(payload ->> '$.counts.fill_uncosted' AS UBIGINT) AS fill_uncosted,
    CAST(payload ->> '$.counts.refused_inside_floor' AS UBIGINT) AS refused_inside_floor,
    payload ->> '$.attribution.kind' AS attribution,
    CAST(payload -> '$.attribution.causes' AS VARCHAR[]) AS causes,
    CAST(payload ->> '$.unread' AS UBIGINT) AS unread
FROM sessions('profile_bucket', 'records/journal/producer=trader/')
WHERE event_type = 'loss_attributed'
QUALIFY row_number() OVER (
    PARTITION BY CAST(payload ->> '$.session' AS DATE)
    ORDER BY timestamp DESC, sequence DESC, run_id DESC
) = 1;

-- Each trader run's boot drift reading over prior sessions of its playbook's forecast specification: the matched,
-- active, and unscanned session counts, exact dollar tallies, block-clustered realized ratio, standard error, and
-- Student-t half-width, verdict against one (or why none was read or followed), skipped sessions by cause, and
-- unreadable journal lines.
CREATE OR REPLACE VIEW drift_followed AS
SELECT
    CAST(payload ->> '$.session' AS DATE) AS session,
    run_id,
    timestamp,
    payload ->> '$.reading.reading' AS reading,
    payload ->> '$.reading.key.model.name' AS model_name,
    CAST(payload ->> '$.reading.key.model.version' AS UINTEGER) AS model_version,
    CAST(payload ->> '$.reading.key.horizon_seconds' AS UINTEGER) AS horizon_seconds,
    CAST(payload ->> '$.reading.key.calibration_slope' AS DOUBLE) AS calibration_slope,
    CAST(len(json_keys(payload -> '$.reading.sessions')) AS UBIGINT) AS sessions,
    CAST(payload ->> '$.reading.active_sessions' AS UBIGINT) AS active_sessions,
    CAST(payload ->> '$.reading.unscanned_sessions' AS UBIGINT) AS unscanned_sessions,
    CAST(payload ->> '$.reading.tally.marked' AS UBIGINT) AS marked,
    trillionths(payload ->> '$.reading.tally.edge') AS edge,
    trillionths(payload ->> '$.reading.tally.priced') AS priced,
    trillionths(payload ->> '$.reading.tally.markout') AS markout,
    CAST(payload ->> '$.reading.realized' AS DOUBLE) AS realized,
    CAST(payload ->> '$.reading.standard_error' AS DOUBLE) AS standard_error,
    CAST(payload ->> '$.reading.half_width' AS DOUBLE) AS half_width,
    payload ->> '$.reading.grouping' AS grouping,
    CAST(payload ->> '$.reading.blocks' AS UBIGINT) AS blocks,
    CAST(payload ->> '$.reading.degrees_of_freedom' AS DOUBLE) AS degrees_of_freedom,
    payload ->> '$.reading.verdict' AS verdict,
    payload ->> '$.reading.verdict_cause' AS verdict_cause,
    payload ->> '$.reading.unkeyed.reason' AS unkeyed_reason,
    payload ->> '$.reading.reason' AS refusal_reason,
    CAST(payload ->> '$.reading.unread_session' AS DATE) AS unread_session,
    CAST(payload ->> '$.reading.read_sessions' AS UBIGINT) AS read_sessions,
    CAST(payload ->> '$.reading.candidate_sessions' AS UBIGINT) AS candidate_sessions,
    CAST(payload ->> '$.reading.budget_milliseconds' AS UBIGINT) AS budget_milliseconds,
    payload -> '$.reading.skipped' AS skipped,
    CAST(payload ->> '$.reading.unread' AS UBIGINT) AS unread
FROM sessions('profile_bucket', 'records/journal/producer=trader/')
WHERE event_type = 'drift_followed';

-- Each trading session's solves by how their relaxation ended, with the share of relaxed solves the sweep cap stopped
-- short of a fixed point and the most sweeps one converged in; a solve journaled before relaxations were is predated,
-- and a decision refused before solving is no solve.
CREATE OR REPLACE VIEW relaxations AS
SELECT
    session,
    count(*) AS solves,
    count(*) FILTER (WHERE (payload -> '$.solution.relaxation') IS NULL) AS predated,
    count(*) FILTER (WHERE payload ->> '$.solution.relaxation' = 'skipped') AS skipped,
    count(*) FILTER (WHERE (payload -> '$.solution.relaxation.converged') IS NOT NULL) AS converged,
    count(*) FILTER (WHERE (payload -> '$.solution.relaxation.capped') IS NOT NULL) AS capped,
    capped / nullif(converged + capped, 0) AS capped_share,
    max(CAST(payload ->> '$.solution.relaxation.converged.sweeps' AS UINTEGER)) AS most_sweeps
FROM sessions('profile_bucket', 'records/journal/producer=trader/')
WHERE event_type = 'target_decided' AND (payload -> '$.solution') IS NOT NULL
GROUP BY session;

-- Each trading session's couplings: how its latest run fitted them at boot, its factor model's measured names and
-- periods, with the null's margin and spread even when the null refused the fit, and how many decisions priced them,
-- declared them or fell back to declared, with the commonest fallback's cause; a decision journaled before couplings
-- were is predated.
CREATE OR REPLACE VIEW couplings AS
WITH fitted AS (
    SELECT
        session,
        payload ->> '$.reading.reading' AS fit,
        CAST(payload ->> '$.duration_milliseconds' AS UBIGINT) AS fit_milliseconds,
        CAST(len(json_keys(payload -> '$.reading.model.loadings')) AS UINTEGER) AS names,
        CAST(payload ->> '$.reading.model.periods' AS UINTEGER) AS periods,
        CAST(payload ->> '$.reading.explained' AS BIGINT) / 1000000 AS explained,
        CAST(coalesce(
            payload ->> '$.reading.clearance.cleared.margin',
            payload ->> '$.reading.clearance.uncleared.margin',
            payload ->> '$.reading.cause.clearance.uncleared.margin'
        ) AS DOUBLE) AS null_margin,
        CAST(coalesce(
            payload ->> '$.reading.clearance.cleared.error',
            payload ->> '$.reading.clearance.uncleared.error',
            payload ->> '$.reading.cause.clearance.uncleared.error'
        ) AS DOUBLE) AS null_spread,
        CAST(payload ->> '$.reading.model.market_variance_error' AS UBIGINT) AS market_variance_error,
        payload ->> '$.reading.cause.refusal' AS fit_refusal
    FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type = 'couplings_fitted'
    QUALIFY row_number() OVER (PARTITION BY session ORDER BY timestamp DESC) = 1
),
decided AS (
    SELECT
        session,
        count(*) AS decisions,
        count(*) FILTER (WHERE (payload -> '$.couplings') IS NULL) AS predated,
        count(*) FILTER (WHERE payload ->> '$.couplings.couplings' = 'declared') AS declared,
        count(*) FILTER (WHERE payload ->> '$.couplings.couplings' = 'priced') AS priced,
        count(*) FILTER (WHERE payload ->> '$.couplings.couplings' = 'fallback') AS fallback,
        mode(payload ->> '$.couplings.cause.refusal') AS commonest_fallback
    FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type = 'target_decided'
    GROUP BY session
)
SELECT * FROM fitted FULL OUTER JOIN decided USING (session);

-- Each solved decision's net market exposure under the boot fit's market loadings, for the solve's ground state and the
-- target it licensed: loading-weighted dollars and their fraction of the run's opening equity; the worth and count of
-- the uncovered names that carry a worth, and the count of those with no close to mark, whose worth is unread; and the
-- couplings the energy read. An unpriced decision has none of these; a refused one, or one journaled before
-- exposures were, has no row.
CREATE OR REPLACE VIEW net_exposure AS
WITH opened AS (
    SELECT run_id, trillionths(payload ->> '$.opening') AS opening
    FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type = 'session_opened'
    QUALIFY row_number() OVER (PARTITION BY run_id ORDER BY timestamp DESC) = 1
),
decided AS (
    SELECT
        session,
        run_id,
        CAST(payload ->> '$.bar' AS TIMESTAMPTZ) AS decided_at,
        payload ->> '$.couplings.couplings' AS couplings,
        payload ->> '$.solution.net_exposure.exposure' AS exposure,
        payload -> '$.solution.net_exposure.ground' AS ground,
        payload -> '$.solution.net_exposure.licensed' AS licensed
    FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type = 'target_decided' AND (payload -> '$.solution.net_exposure') IS NOT NULL
),
worths AS (
    SELECT
        *,
        json_extract_string(ground, '$.uncovered.*.worth') AS ground_worths,
        json_extract_string(licensed, '$.uncovered.*.worth') AS licensed_worths
    FROM decided
)
SELECT
    session,
    decided_at,
    couplings,
    exposure,
    trillionths(ground ->> '$.net') AS ground_dollars,
    ground_dollars / nullif(opening, 0) AS ground_fraction,
    CASE WHEN exposure = 'read' THEN coalesce(
        list_sum(list_transform(ground_worths, lambda worth: trillionths(worth))), 0
    ) END AS ground_uncovered_dollars,
    CASE WHEN exposure = 'read' THEN CAST(len(ground_worths) AS UINTEGER) END AS ground_uncovered_names,
    CASE WHEN exposure = 'read' THEN CAST(
        coalesce(len(json_keys(ground -> '$.uncovered')), 0) - len(ground_worths) AS UINTEGER
    ) END AS ground_unquoted_names,
    trillionths(licensed ->> '$.net') AS licensed_dollars,
    licensed_dollars / nullif(opening, 0) AS licensed_fraction,
    CASE WHEN exposure = 'read' THEN coalesce(
        list_sum(list_transform(licensed_worths, lambda worth: trillionths(worth))), 0
    ) END AS licensed_uncovered_dollars,
    CASE WHEN exposure = 'read' THEN CAST(len(licensed_worths) AS UINTEGER) END AS licensed_uncovered_names,
    CASE WHEN exposure = 'read' THEN CAST(
        coalesce(len(json_keys(licensed -> '$.uncovered')), 0) - len(licensed_worths) AS UINTEGER
    ) END AS licensed_unquoted_names
FROM worths LEFT JOIN opened USING (run_id);

-- Every service's logs, one row per line; a file holds the runs that started in its session.
CREATE OR REPLACE VIEW logs AS
SELECT * FROM sessions('profile_bucket', 'records/logs/producer=*/service=*/');

-- Every experiment a study journaled, one row each; settings and outputs stay JSON for `json_extract`.
CREATE OR REPLACE VIEW experiments AS
SELECT
    timestamp,
    session,
    payload ->> '$.label' AS label,
    payload -> '$.parameters' AS parameters,
    payload -> '$.metrics' AS metrics,
    payload,
    "commit",
    run_id
FROM sessions('profile_bucket', 'records/journal/producer=researcher/')
WHERE event_type = 'experiment_ran';

-- A verdict reads the latest declaration of its question made before it, so a later declaration cannot move its bar.
CREATE OR REPLACE VIEW verdicts AS
WITH records AS (
    SELECT * FROM sessions('profile_bucket', 'records/journal/producer=researcher/')
    WHERE event_type IN ('question_declared', 'verdict_reached')
),
declared AS (
    SELECT
        timestamp,
        payload ->> '$.label' AS label,
        payload ->> '$.question' AS question,
        payload AS declaration
    FROM records
    WHERE event_type = 'question_declared'
),
reached AS (
    SELECT *, payload ->> '$.label' AS label, payload ->> '$.question' AS question
    FROM records
    WHERE event_type = 'verdict_reached'
)
SELECT
    reached.timestamp,
    reached.session,
    reached.label,
    reached.question,
    reached.payload ->> '$.outcome.kind' AS outcome,
    CAST(reached.payload ->> '$.outcome.reading' AS DOUBLE) AS reading,
    reached.payload ->> '$.outcome.scope' AS scope,
    reached.payload ->> '$.outcome.reopen' AS reopen,
    reached.payload ->> '$.outcome.cause' AS cause,
    CAST(reached.payload ->> '$.runs' AS VARCHAR[]) AS runs,
    -- A serde enum's unit variant is a JSON string and its data variant an object keyed by its name.
    CASE json_type(reached.payload -> '$.deflated')
        WHEN 'VARCHAR' THEN reached.payload ->> '$.deflated'
        ELSE json_keys(reached.payload -> '$.deflated')[1]
    END AS deflated_reading,
    CAST(reached.payload ->> '$.deflated.read.bar' AS DOUBLE) AS deflated_bar_annualized,
    CAST(reached.payload ->> '$.deflated.read.trials' AS UINTEGER) AS deflated_trials,
    CAST(reached.payload ->> '$.deflated.read.confidence' AS DOUBLE) AS deflated_confidence,
    CASE json_type(reached.payload -> '$.deflated.refused.cause')
        WHEN 'VARCHAR' THEN reached.payload ->> '$.deflated.refused.cause'
        ELSE json_keys(reached.payload -> '$.deflated.refused.cause')[1]
    END AS deflated_refusal,
    declared.timestamp AS declared_at,
    declared.declaration ->> '$.baseline' AS baseline,
    declared.declaration ->> '$.metric' AS metric,
    declared.declaration -> '$.bar' AS bar,
    CAST(declared.declaration ->> '$.as_of' AS DATE) AS as_of,
    declared.declaration -> '$.parameters' AS parameters,
    reached."commit",
    reached.run_id
FROM reached
ASOF LEFT JOIN declared
    ON declared.label = reached.label AND declared.question = reached.question
    AND declared.timestamp <= reached.timestamp;

COMMENT ON VIEW verdicts IS 'Every question a study closed, one row per verdict, with the declaration it answered.';
COMMENT ON COLUMN verdicts.timestamp IS 'Instant the verdict was journaled, UTC.';
COMMENT ON COLUMN verdicts.session IS 'Session the verdict was journaled in, an America/New_York date.';
COMMENT ON COLUMN verdicts.label IS 'Free text naming what the study is about.';
COMMENT ON COLUMN verdicts.question IS 'What the study set out to answer.';
COMMENT ON COLUMN verdicts.outcome IS 'live, refuted or inconclusive.';
COMMENT ON COLUMN verdicts.reading IS 'The metric reading a live outcome cleared its bar with; null otherwise.';
COMMENT ON COLUMN verdicts.scope IS 'Exactly what a refutation covers; null otherwise.';
COMMENT ON COLUMN verdicts.reopen IS 'What would reopen a refutation; null otherwise.';
COMMENT ON COLUMN verdicts.cause IS 'Why an inconclusive outcome did not decide; null otherwise.';
COMMENT ON COLUMN verdicts.runs IS 'Study runs the verdict rests on; empty for a finding recorded after its journals.';
COMMENT ON COLUMN verdicts.deflated_reading IS
    'read, unread or refused: the best residual Sharpe on the index for the question, deflated; null when journaled before it.';
COMMENT ON COLUMN verdicts.deflated_bar_annualized IS
    'Annualized Sharpe the best of the family reaches by luck alone; null unless read.';
COMMENT ON COLUMN verdicts.deflated_trials IS 'Trials the best Sharpe was deflated by, at least its declared family; null unless read.';
COMMENT ON COLUMN verdicts.deflated_confidence IS
    'Probability the best Sharpe''s true value clears that bar; null unless read.';
COMMENT ON COLUMN verdicts.deflated_refusal IS 'Why the Sharpe was not deflated, by name; null unless refused.';
COMMENT ON COLUMN verdicts.declared_at IS
    'Instant of the latest declaration of the question at or before the verdict, UTC; null when undeclared.';
COMMENT ON COLUMN verdicts.baseline IS 'Trivial arm the declaration quoted skill against; null when undeclared.';
COMMENT ON COLUMN verdicts.metric IS 'Metric the declared bar reads; null when undeclared.';
COMMENT ON COLUMN verdicts.bar IS 'Where the metric had to land, as JSON; null when undeclared.';
COMMENT ON COLUMN verdicts.as_of IS 'Session after which data is the "as of" confirm read; null when undeclared.';
COMMENT ON COLUMN verdicts.parameters IS 'Free choices fixed at declaration, as JSON; null when undeclared.';
COMMENT ON COLUMN verdicts."commit" IS 'Git sha the binary that journaled the verdict was built from.';
COMMENT ON COLUMN verdicts.run_id IS 'The study run that journaled the verdict.';

-- Each declared question's trials, its distinct behaviours, counted against the smallest family any was haircut at,
-- so a larger later declaration cannot launder an earlier read; experiments read for no question, or journaled before
-- the family was, are counted per label beside them. Read from the journal as `experiments` is, so it creates alone.
CREATE OR REPLACE VIEW families AS
WITH standings AS (
    SELECT
        payload ->> '$.label' AS label,
        CASE
            WHEN json_type(payload, '$.checks.family') = 'OBJECT' THEN 'declared'
            WHEN json_type(payload, '$.checks') = 'OBJECT' AND json_type(payload, '$.checks.family') IS NULL
                THEN 'predated'
            ELSE 'undeclared'
        END AS standing,
        payload ->> '$.checks.family.declared.question' AS question,
        CAST(payload ->> '$.checks.family.declared.size' AS UINTEGER) AS size,
        coalesce(payload ->> '$.behaviour', run_id || '#' || sequence) AS behaviour
    FROM sessions('profile_bucket', 'records/journal/producer=researcher/')
    WHERE event_type = 'experiment_ran'
)
SELECT
    label,
    standing,
    question,
    count(*) AS experiments,
    count(DISTINCT behaviour) AS trials,
    min(size) AS family,
    count(DISTINCT behaviour) > min(size) AS overrun
FROM standings
GROUP BY label, standing, question;

COMMENT ON VIEW families IS
    'Experiments counted against the family they were read in, one row per declared question and per label otherwise.';
COMMENT ON COLUMN families.label IS 'Free text naming what the study is about.';
COMMENT ON COLUMN families.standing IS
    'declared, read for a question at a family size; undeclared, read for none; predated, journaled before the family.';
COMMENT ON COLUMN families.question IS 'The declared question the experiments were read for; null otherwise.';
COMMENT ON COLUMN families.experiments IS 'Experiments journaled in the row.';
COMMENT ON COLUMN families.trials IS
    'Distinct behaviours among the experiments, a record journaled before the digest counting as itself.';
COMMENT ON COLUMN families.family IS 'Smallest family size any of the experiments was read at; null unless declared.';
COMMENT ON COLUMN families.overrun IS 'Whether more trials ran than that family; null unless declared.';

-- Every fill the trader journaled, once, under the first record of it: the immutable trade record. A fill of an order
-- a run submitted carries the commit that decided it; one no run followed, as a backstop's close, carries none. Each
-- carries Alpaca's order id, from its order's acknowledgement when the fill record names none.
CREATE OR REPLACE VIEW trades AS
WITH records AS (
    SELECT * FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type IN ('order_submitted', 'order_acknowledged', 'order_filled', 'fill_uncosted')
),
acknowledged AS (
    SELECT
        payload ->> '$.client_order_id' AS client_order_id,
        min(payload ->> '$.broker_order_id') AS broker_order_id
    FROM records
    WHERE event_type = 'order_acknowledged'
    GROUP BY ALL
),
submitted AS (
    SELECT
        payload ->> '$.client_order_id' AS client_order_id,
        payload ->> '$.symbol' AS symbol,
        payload ->> '$.side' AS side,
        "commit" AS decided_commit
    FROM records
    WHERE event_type = 'order_submitted'
),
fills AS (
    SELECT
        payload ->> '$.fill_id' AS fill_id,
        CAST(payload ->> '$.filled_at' AS TIMESTAMPTZ) AS filled_at,
        coalesce(payload ->> '$.symbol', submitted.symbol) AS symbol,
        coalesce(payload ->> '$.side', submitted.side) AS side,
        millionths(payload ->> '$.shares') AS shares,
        millionths(payload ->> '$.price') AS price,
        records.payload ->> '$.client_order_id' AS client_order_id,
        coalesce(records.payload ->> '$.broker_order_id', acknowledged.broker_order_id) AS broker_order_id,
        submitted.decided_commit,
        records.timestamp AS journaled_at,
        records."commit" AS journaled_commit,
        records.run_id
    FROM records
    LEFT JOIN submitted ON submitted.client_order_id = (records.payload ->> '$.client_order_id')
    LEFT JOIN acknowledged ON acknowledged.client_order_id = (records.payload ->> '$.client_order_id')
    WHERE records.event_type IN ('order_filled', 'fill_uncosted')
)
SELECT * FROM fills
QUALIFY row_number() OVER (PARTITION BY fill_id ORDER BY journaled_at, run_id) = 1;

-- The account's equity as each trader run observed it when it ended, and how it ended, or as an operator backfilled a
-- session no run observed, under the session it backfills, which the ledger reads only while no run observed it.
CREATE OR REPLACE VIEW equity AS
SELECT
    timestamp,
    CAST(payload ->> '$.session' AS DATE) AS session,
    trillionths(payload ->> '$.equity') AS equity,
    CAST(payload ->> '$.observed_at' AS TIMESTAMPTZ) AS observed_at,
    payload ->> '$.ending' AS ending,
    producer,
    "commit",
    run_id
FROM sessions('profile_bucket', 'records/journal/producer=*/')
WHERE event_type = 'equity_observed' AND producer IN ('trader', 'operator');

-- Each trader run, one row per run and session journal it wrote in: its first and last record, the commit it was built
-- from, how its `session_closed` says it ended or `unclosed` when it journaled none, and its unreadable lines.
CREATE OR REPLACE VIEW runs AS
SELECT
    session,
    run_id,
    min(timestamp) AS started,
    max(timestamp) AS ended,
    max("commit") AS "commit",
    coalesce(max(payload ->> '$.ending') FILTER (WHERE event_type = 'session_closed'), 'unclosed') AS ending,
    count(*) FILTER (WHERE unreadable IS NOT NULL) AS unreadable
FROM sessions('profile_bucket', 'records/journal/producer=trader/')
GROUP BY session, run_id;

-- Every external flow Alpaca reported for the account, once per id and amount, with the first instant a run read it.
CREATE OR REPLACE VIEW capital_flows AS
WITH read AS (
    SELECT timestamp, unnest(CAST(payload -> '$.flows' AS JSON[])) AS flow
    FROM sessions('profile_bucket', 'records/journal/producer=trader/')
    WHERE event_type = 'capital_flows_read'
)
SELECT
    flow ->> '$.id' AS id,
    flow ->> '$.kind' AS kind,
    CAST(flow ->> '$.date' AS DATE) AS date,
    CAST(flow ->> '$.known_at' AS TIMESTAMPTZ) AS known_at,
    trillionths(flow ->> '$.amount') AS amount,
    flow ->> '$.reported_sign' AS reported_sign,
    min(timestamp) AS first_read_at
FROM read
GROUP BY ALL;

-- The unit ledger's row as each trader run folded it, one row per run rather than per session, the price per unit
-- derived as equity over units; a session's later run refolds the whole ledger, so its row supersedes an earlier one.
CREATE OR REPLACE VIEW ledger AS
SELECT
    timestamp,
    CAST(payload ->> '$.row.session' AS DATE) AS session,
    CAST(payload ->> '$.inception' AS DATE) AS inception,
    trillionths(payload ->> '$.row.equity') AS equity,
    trillionths(payload ->> '$.row.net_flow') AS net_flow,
    millionths(payload ->> '$.row.units') AS units,
    trillionths(payload ->> '$.row.equity') / nullif(millionths(payload ->> '$.row.units'), 0) AS price_per_unit,
    payload -> '$.holdings' AS holdings,
    payload -> '$.priced_before_close' AS priced_before_close,
    "commit",
    run_id
FROM sessions('profile_bucket', 'records/journal/producer=trader/')
WHERE event_type = 'ledger_folded';

-- The seam over every session, which reads every partition of both series; `bar_seam_on` reads one.
CREATE OR REPLACE VIEW bar_seam AS
SELECT * FROM bar_seam_over('year=*/month=*/day=*');

-- Each built sample table in the profile bucket's scratch, one row per `(digest, session)` sidecar, with walk tallies
-- summed, panel columns null unless a panel was written, and `tallies` and `design` kept as JSON; filter on `digest`
-- or a `session` range, which prunes files, never on `year(session)`, which reads all.
CREATE OR REPLACE VIEW sample_tables AS
WITH sidecars AS (
    SELECT
        design AS digest,
        session,
        json,
        CAST(json -> '$.tallies' AS JSON[]) AS shard_tallies,
        json_type(json -> '$.design.panel') IS NOT DISTINCT FROM 'OBJECT' AS has_panel
    FROM read_json_objects(
        's3://' || getvariable('profile_bucket') || '/scratch/samples/design=*/session=*/sidecar.json',
        hive_partitioning = true,
        hive_types = {'design': VARCHAR, 'session': DATE}
    )
),
flattened AS (
    SELECT
        *,
        has_panel AND list_bool_and(
            list_transform(
                shard_tallies,
                lambda tally: json_type(tally -> '$.panel.written.rows') IS NOT DISTINCT FROM 'UBIGINT'
            )
        ) AS has_panel_rows,
        has_panel AND list_bool_and(
            list_transform(
                shard_tallies,
                lambda tally: json_type(tally -> '$.panel.written.refused') IS NOT DISTINCT FROM 'ARRAY'
            )
        ) AS has_panel_refused,
        CASE WHEN has_panel_refused THEN flatten(
            list_transform(
                shard_tallies,
                lambda tally: CAST(tally -> '$.panel.written.refused' AS JSON[])
            )
        ) ELSE CAST([] AS JSON[]) END AS refusal_entries
    FROM sidecars
),
expanded AS (
    SELECT
        digest,
        session,
        json,
        shard_tallies,
        has_panel_rows,
        has_panel_refused,
        unnest(
            CASE
                WHEN has_panel_refused AND len(refusal_entries) > 0 THEN refusal_entries
                ELSE [CAST(NULL AS JSON)]
            END
        ) AS refusal_entry
    FROM flattened
),
by_cause AS (
    SELECT
        digest,
        session,
        any_value(json) AS json,
        any_value(shard_tallies) AS shard_tallies,
        any_value(has_panel_rows) AS has_panel_rows,
        any_value(has_panel_refused) AS has_panel_refused,
        refusal_entry ->> '$[0]' AS cause,
        CAST(sum(CAST(refusal_entry ->> '$[1]' AS UBIGINT)) AS UBIGINT) AS cause_count
    FROM expanded
    GROUP BY digest, session, cause
)
SELECT
    digest,
    session,
    any_value(json) ->> '$.build' AS build,
    CAST(len(any_value(shard_tallies)) AS UINTEGER) AS shards,
    CAST(
        list_sum(list_transform(any_value(shard_tallies), lambda tally: CAST(tally ->> '$.reads' AS UBIGINT)))
        AS UBIGINT
    ) AS reads,
    CAST(
        list_sum(
            list_transform(any_value(shard_tallies), lambda tally: CAST(tally ->> '$.sample_rows' AS UBIGINT))
        ) AS UBIGINT
    ) AS sample_rows,
    CAST(
        list_sum(list_transform(any_value(shard_tallies), lambda tally: CAST(tally ->> '$.spanning' AS UBIGINT)))
        AS UBIGINT
    ) AS spanning,
    CAST(any_value(json) ->> '$.design.panel.every.seconds' AS UINTEGER) AS panel_clock_seconds,
    CASE WHEN any_value(has_panel_rows) THEN CAST(
        list_sum(
            list_transform(any_value(shard_tallies), lambda tally: CAST(tally ->> '$.panel.written.rows' AS UBIGINT))
        ) AS UBIGINT
    ) END AS panel_rows,
    CASE WHEN any_value(has_panel_refused) THEN CAST(
        coalesce(sum(cause_count) FILTER (WHERE cause IS NOT NULL), 0) AS UBIGINT
    ) END AS panel_refused_total,
    CASE WHEN any_value(has_panel_refused) THEN coalesce(
        map_from_entries(list({'key': cause, 'value': cause_count} ORDER BY cause) FILTER (WHERE cause IS NOT NULL)),
        CAST(MAP {} AS MAP(VARCHAR, UBIGINT))
    ) END AS panel_refused,
    CAST(any_value(json) ->> '$.design.walk' AS USMALLINT) AS walk_version,
    CAST(any_value(json) -> '$.design.horizons' AS UINTEGER[]) AS horizons,
    any_value(json) -> '$.tallies' AS tallies,
    any_value(json) -> '$.design' AS design
FROM by_cause
GROUP BY digest, session;
