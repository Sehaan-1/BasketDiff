ALTER TABLE sync_runs
    ADD COLUMN run_type text NOT NULL DEFAULT 'SNAPSHOT'
        CHECK (run_type IN ('SNAPSHOT', 'DLQ_REPLAY'));

ALTER TABLE dlq_items
    ADD COLUMN replay_run_id uuid REFERENCES sync_runs(id) ON DELETE SET NULL;
CREATE INDEX dlq_items_replay_run_lookup
    ON dlq_items (replay_run_id) WHERE replay_run_id IS NOT NULL;
