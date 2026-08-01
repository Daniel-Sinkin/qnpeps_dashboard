\set ON_ERROR_STOP on

CREATE SCHEMA IF NOT EXISTS observability;

CREATE TABLE IF NOT EXISTS observability.journal (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    record_type text NOT NULL,
    run_uuid uuid,
    payload jsonb NOT NULL,
    CONSTRAINT journal_payload_object
        CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX IF NOT EXISTS journal_run_recorded_idx
    ON observability.journal (run_uuid, recorded_at, id);

CREATE INDEX IF NOT EXISTS journal_type_recorded_idx
    ON observability.journal (record_type, recorded_at, id);

CREATE TABLE IF NOT EXISTS observability.run_snapshots (
    run_uuid uuid PRIMARY KEY,
    run_id text NOT NULL UNIQUE,
    display_order integer NOT NULL UNIQUE,
    revision bigint NOT NULL,
    title text NOT NULL,
    status text NOT NULL,
    connected boolean NOT NULL,
    registered_at timestamptz,
    last_update_at timestamptz,
    state jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT run_snapshot_state_object
        CHECK (jsonb_typeof(state) = 'object')
);

CREATE OR REPLACE FUNCTION observability.display_json(value jsonb)
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT CASE jsonb_typeof(value)
        WHEN 'string' THEN value #>> '{}'
        ELSE value::text
    END
$$;

CREATE OR REPLACE VIEW observability.events AS
SELECT
    journal.id,
    journal.recorded_at,
    journal.run_uuid,
    (journal.payload #>> '{event,timestamp}')::timestamptz AS event_time,
    (journal.payload #>> '{event,sequence}')::bigint AS sequence,
    journal.payload #>> '{event,type}' AS event_type,
    journal.payload #>> '{event,component}' AS component,
    journal.payload #>> '{event,level}' AS level,
    (journal.payload #>> '{event,iteration}')::bigint AS iteration,
    journal.payload #>> '{event,allocation_id}' AS allocation_id,
    journal.payload #> '{event,data}' AS data,
    journal.payload #> '{event,tags}' AS tags
FROM observability.journal AS journal
WHERE journal.record_type = 'event';

CREATE OR REPLACE VIEW observability.progress_samples AS
SELECT
    events.id,
    events.run_uuid,
    events.event_time,
    events.sequence,
    events.iteration,
    (events.data ->> 'energy')::double precision AS energy,
    (events.data ->> 'energy_moving_average')::double precision
        AS energy_moving_average,
    (events.data ->> 'ess_percent')::double precision AS ess_percent,
    (events.data ->> 'iteration_seconds')::double precision
        AS iteration_seconds,
    (events.data ->> 'gpu_tflops')::double precision AS gpu_tflops,
    (events.data ->> 'gpu_tpp_percent')::double precision
        AS gpu_tpp_percent,
    (events.data ->> 'gpu_memory_used_gib')::double precision
        AS gpu_memory_used_gib,
    (events.data ->> 'gpu_memory_total_gib')::double precision
        AS gpu_memory_total_gib,
    (events.data ->> 'throughput')::double precision AS throughput,
    events.data ->> 'throughput_unit' AS throughput_unit,
    (events.data ->> 'eta_seconds')::double precision AS eta_seconds,
    events.data ->> 'phase' AS phase
FROM observability.events AS events
WHERE events.event_type = 'progress.sample';

CREATE OR REPLACE VIEW observability.provider_logs AS
SELECT
    journal.id,
    journal.recorded_at,
    journal.run_uuid,
    (journal.payload #>> '{message,entry,timestamp}')::timestamptz AS event_time,
    (journal.payload #>> '{message,sequence}')::bigint AS sequence,
    journal.payload #>> '{message,entry,level}' AS level,
    journal.payload #>> '{message,entry,component}' AS component,
    (journal.payload #>> '{message,entry,iteration}')::bigint AS iteration,
    journal.payload #>> '{message,entry,message}' AS message
FROM observability.journal AS journal
WHERE journal.record_type = 'log';

CREATE OR REPLACE VIEW observability.activity AS
SELECT
    provider_logs.run_uuid,
    provider_logs.event_time,
    provider_logs.sequence,
    provider_logs.level,
    provider_logs.component,
    provider_logs.iteration,
    'log'::text AS source,
    provider_logs.message
FROM observability.provider_logs
UNION ALL
SELECT
    events.run_uuid,
    events.event_time,
    events.sequence,
    events.level,
    events.component,
    events.iteration,
    'event'::text AS source,
    events.event_type
        || COALESCE(
            '  ' || NULLIF(events.data ->> 'note', ''),
            '  ' || NULLIF(events.data ->> 'phase', ''),
            '  ' || NULLIF(events.data ->> 'outcome', ''),
            '  ' || NULLIF(events.data ->> 'category', ''),
            ''
        ) AS message
FROM observability.events;

CREATE OR REPLACE VIEW observability.current_summary AS
SELECT
    snapshots.run_uuid,
    snapshots.run_id,
    snapshots.display_order,
    snapshots.title,
    snapshots.status,
    snapshots.connected,
    snapshots.registered_at,
    snapshots.last_update_at,
    (snapshots.state ->> 'started_at')::timestamptz AS started_at,
    (snapshots.state ->> 'finished_at')::timestamptz AS finished_at,
    (snapshots.state ->> 'current_iteration')::bigint AS current_iteration,
    (snapshots.state ->> 'expected_iterations')::bigint AS expected_iterations,
    (snapshots.state ->> 'progress_percent')::double precision
        AS progress_percent,
    snapshots.state #>> '{metrics,phase}' AS phase,
    (snapshots.state ->> 'core_hour_budget')::double precision
        AS core_hour_budget,
    (snapshots.state ->> 'core_hours_spent')::double precision
        AS core_hours_spent,
    (snapshots.state #>> '{iteration_timing,current_seconds}')::double precision
        AS iteration_seconds,
    -- The sampler keeps effective sample size in its own bounded series, and
    -- only some producers also repeat it as a metric, so fall back to the most
    -- recent point rather than reporting nothing.
    COALESCE(
        (snapshots.state #>> '{metrics,ess_percent}')::double precision,
        (snapshots.state #> '{ess,points}' -> -1 ->> 'value')::double precision
    ) AS ess_percent,
    (snapshots.state #>> '{metrics,gpu_tpp_percent}')::double precision
        AS gpu_tpp_percent,
    (snapshots.state #>> '{metrics,gpu_memory_used_gib}')::double precision
        AS gpu_memory_used_gib,
    (snapshots.state #>> '{metrics,gpu_memory_total_gib}')::double precision
        AS gpu_memory_total_gib,
    (snapshots.state #>> '{metrics,throughput}')::double precision
        AS throughput,
    snapshots.state #>> '{metrics,throughput_unit}' AS throughput_unit,
    (snapshots.state #>> '{checkpoints,count}')::bigint AS checkpoint_count,
    (snapshots.state #>> '{incidents,numerical_error}')::bigint
        AS numerical_errors,
    (snapshots.state #>> '{incidents,crash}')::bigint AS crashes,
    (snapshots.state #>> '{incidents,reset}')::bigint AS resets,
    (snapshots.state #>> '{incidents,stall}')::bigint AS stalls,
    snapshots.updated_at,
    -- Appended, because CREATE OR REPLACE VIEW may only add columns at the end.
    (snapshots.state #> '{energy,points}' -> -1 ->> 'value')::double precision
        AS energy,
    (snapshots.state #>> '{hardware,gpus_per_node}')::bigint AS gpus_per_node
FROM observability.run_snapshots AS snapshots;

CREATE OR REPLACE VIEW observability.run_detail_rows AS
WITH base_rows AS (
    SELECT
        snapshots.run_uuid,
        'Identity'::text AS section,
        1 AS section_order,
        rows.field,
        rows.value,
        rows.field_order
    FROM observability.run_snapshots AS snapshots
    CROSS JOIN LATERAL (
        VALUES
            ('Title', snapshots.state ->> 'title', 1),
            ('Description', snapshots.state #>> '{registration,description}', 2),
            ('Run label', snapshots.state ->> 'run_id', 3),
            ('Reconnect UUID', snapshots.state ->> 'run_uuid', 4),
            ('Status', snapshots.state ->> 'status', 5),
            ('Connected', snapshots.state #>> '{connection,connected}', 6),
            ('Registered', snapshots.state ->> 'registered_at', 7),
            ('Last update', snapshots.state ->> 'last_update_at', 8)
    ) AS rows(field, value, field_order)
), parameter_rows AS (
    SELECT
        snapshots.run_uuid,
        'Parameters'::text AS section,
        2 AS section_order,
        initcap(replace(parameters.key, '_', ' ')) AS field,
        observability.display_json(parameters.value) AS value,
        row_number() OVER (
            PARTITION BY snapshots.run_uuid
            ORDER BY parameters.key
        )::integer AS field_order
    FROM observability.run_snapshots AS snapshots
    CROSS JOIN LATERAL jsonb_each(
        COALESCE(snapshots.state #> '{registration,parameters}', '{}'::jsonb)
    ) AS parameters
), hardware_rows AS (
    SELECT
        snapshots.run_uuid,
        'Hardware'::text AS section,
        3 AS section_order,
        initcap(replace(hardware.key, '_', ' ')) AS field,
        observability.display_json(hardware.value) AS value,
        row_number() OVER (
            PARTITION BY snapshots.run_uuid
            ORDER BY hardware.key
        )::integer AS field_order
    FROM observability.run_snapshots AS snapshots
    CROSS JOIN LATERAL jsonb_each(
        COALESCE(snapshots.state #> '{registration,hardware}', '{}'::jsonb)
    ) AS hardware
), software_rows AS (
    SELECT
        snapshots.run_uuid,
        'Software'::text AS section,
        4 AS section_order,
        initcap(replace(software.key, '_', ' ')) AS field,
        observability.display_json(software.value) AS value,
        row_number() OVER (
            PARTITION BY snapshots.run_uuid
            ORDER BY software.key
        )::integer AS field_order
    FROM observability.run_snapshots AS snapshots
    CROSS JOIN LATERAL jsonb_each(
        COALESCE(snapshots.state #> '{registration,software}', '{}'::jsonb)
        - 'dependencies'
    ) AS software
), dependency_rows AS (
    SELECT
        snapshots.run_uuid,
        'Dependencies'::text AS section,
        5 AS section_order,
        dependencies.key AS field,
        observability.display_json(dependencies.value) AS value,
        row_number() OVER (
            PARTITION BY snapshots.run_uuid
            ORDER BY dependencies.key
        )::integer AS field_order
    FROM observability.run_snapshots AS snapshots
    CROSS JOIN LATERAL jsonb_each(
        COALESCE(
            snapshots.state #> '{registration,software,dependencies}',
            '{}'::jsonb
        )
    ) AS dependencies
)
SELECT * FROM base_rows
UNION ALL SELECT * FROM parameter_rows
UNION ALL SELECT * FROM hardware_rows
UNION ALL SELECT * FROM software_rows
UNION ALL SELECT * FROM dependency_rows;

CREATE OR REPLACE VIEW observability.catalog_items AS
SELECT
    snapshots.run_uuid,
    artifacts.value ->> 'artifact_id' AS artifact_id,
    artifacts.value ->> 'kind' AS kind,
    artifacts.value ->> 'label' AS label,
    (artifacts.value ->> 'iteration')::bigint AS iteration,
    artifacts.value ->> 'checkpoint_id' AS checkpoint_id,
    (artifacts.value ->> 'size_bytes')::bigint AS size_bytes,
    artifacts.value ->> 'content_type' AS content_type,
    artifacts.value ->> 'encoding' AS encoding,
    (artifacts.value ->> 'temporary')::boolean AS temporary,
    (artifacts.value ->> 'expires_at')::timestamptz AS expires_at,
    artifacts.value -> 'shape' AS shape,
    artifacts.value ->> 'dtype' AS dtype
FROM observability.run_snapshots AS snapshots
CROSS JOIN LATERAL jsonb_array_elements(
    COALESCE(snapshots.state #> '{catalog,artifacts}', '[]'::jsonb)
) AS artifacts;

CREATE OR REPLACE VIEW observability.artifact_requests AS
SELECT
    snapshots.run_uuid,
    requests.value ->> 'request_id' AS request_id,
    requests.value ->> 'artifact_id' AS artifact_id,
    requests.value ->> 'status' AS status,
    (requests.value ->> 'created_at')::timestamptz AS created_at,
    (requests.value ->> 'updated_at')::timestamptz AS updated_at,
    requests.value ->> 'error' AS error,
    requests.value ->> 'cache_id' AS cache_id
FROM observability.run_snapshots AS snapshots
CROSS JOIN LATERAL jsonb_array_elements(
    COALESCE(snapshots.state -> 'requests', '[]'::jsonb)
) AS requests;

CREATE OR REPLACE VIEW observability.cached_artifacts AS
SELECT
    snapshots.run_uuid,
    artifacts.value ->> 'cache_id' AS cache_id,
    artifacts.value ->> 'request_id' AS request_id,
    artifacts.value ->> 'artifact_id' AS artifact_id,
    artifacts.value ->> 'kind' AS kind,
    artifacts.value ->> 'label' AS label,
    (artifacts.value ->> 'iteration')::bigint AS iteration,
    (artifacts.value ->> 'size_bytes')::bigint AS size_bytes,
    artifacts.value ->> 'content_type' AS content_type,
    (artifacts.value ->> 'temporary')::boolean AS temporary,
    artifacts.value ->> 'sha256' AS sha256,
    (artifacts.value ->> 'received_at')::timestamptz AS received_at
FROM observability.run_snapshots AS snapshots
CROSS JOIN LATERAL jsonb_array_elements(
    COALESCE(snapshots.state -> 'cached_artifacts', '[]'::jsonb)
) AS artifacts;
