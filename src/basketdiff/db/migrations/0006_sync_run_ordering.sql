-- Give snapshot runs a strict start order and a terminal state for losing an out-of-order
-- completion race. A stale SNAPSHOT must never apply once a newer run has already applied.
ALTER TABLE sync_runs
    ADD COLUMN run_seq bigint GENERATED ALWAYS AS IDENTITY,
    ADD COLUMN superseded_by uuid REFERENCES sync_runs(id) ON DELETE SET NULL,
    DROP CONSTRAINT sync_runs_status_check,
    DROP CONSTRAINT sync_runs_completion_state_check,
    ADD CONSTRAINT sync_runs_status_check
        CHECK (status IN ('RUNNING', 'QUARANTINED', 'COMPLETED', 'FAILED', 'SUPERSEDED')),
    ADD CONSTRAINT sync_runs_completion_state_check
        CHECK (
            (status IN ('RUNNING', 'QUARANTINED') AND completed_at IS NULL)
            OR (status IN ('COMPLETED', 'FAILED', 'SUPERSEDED') AND completed_at IS NOT NULL)
        ),
    ADD CONSTRAINT sync_runs_superseded_reference_check
        CHECK (
            (status = 'SUPERSEDED' AND superseded_by IS NOT NULL AND superseded_by <> id)
            OR (status <> 'SUPERSEDED' AND superseded_by IS NULL)
        );

CREATE INDEX sync_runs_store_run_seq
    ON sync_runs (store, run_seq);
