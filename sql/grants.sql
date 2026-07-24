\set ON_ERROR_STOP on

GRANT USAGE ON SCHEMA observability TO observability_writer;
GRANT SELECT, INSERT ON observability.journal TO observability_writer;
GRANT USAGE, SELECT ON SEQUENCE observability.journal_id_seq
    TO observability_writer;
GRANT SELECT, INSERT, UPDATE ON observability.run_snapshots
    TO observability_writer;

GRANT USAGE ON SCHEMA observability TO observability_reader;
GRANT SELECT ON
    observability.progress_samples,
    observability.activity,
    observability.current_summary,
    observability.run_detail_rows,
    observability.catalog_items,
    observability.artifact_requests,
    observability.cached_artifacts
TO observability_reader;
