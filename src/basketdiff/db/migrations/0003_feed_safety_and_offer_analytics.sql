ALTER TABLE sync_runs
    DROP CONSTRAINT IF EXISTS sync_runs_status_check,
    DROP CONSTRAINT IF EXISTS sync_runs_check,
    ADD COLUMN quality_metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN quarantine_reasons text[] NOT NULL DEFAULT '{}'::text[],
    ADD COLUMN quarantined_at timestamptz,
    ADD COLUMN approved_at timestamptz,
    ADD COLUMN vanished_offer_count integer NOT NULL DEFAULT 0
        CHECK (vanished_offer_count >= 0),
    ADD CONSTRAINT sync_runs_status_check
        CHECK (status IN ('RUNNING', 'QUARANTINED', 'COMPLETED', 'FAILED')),
    ADD CONSTRAINT sync_runs_completion_state_check
        CHECK (
            (status IN ('RUNNING', 'QUARANTINED') AND completed_at IS NULL)
            OR (status IN ('COMPLETED', 'FAILED') AND completed_at IS NOT NULL)
        ),
    ADD CONSTRAINT sync_runs_quarantine_timestamp_check
        CHECK (status <> 'QUARANTINED' OR quarantined_at IS NOT NULL),
    ADD CONSTRAINT sync_runs_approval_timestamp_check
        CHECK (approved_at IS NULL OR status = 'COMPLETED'),
    ADD CONSTRAINT sync_runs_quality_metrics_object_check
        CHECK (jsonb_typeof(quality_metrics) = 'object');

ALTER TABLE canonical_products
    ADD COLUMN allergens_complete boolean NOT NULL DEFAULT false,
    ADD COLUMN dietary_tags_complete boolean NOT NULL DEFAULT false;
CREATE INDEX canonical_products_category_lookup
    ON canonical_products (lower(btrim(category))) WHERE category IS NOT NULL;
CREATE INDEX store_offers_in_stock_lookup
    ON store_offers_scd2 (store, in_stock) WHERE is_current;

CREATE TABLE sync_run_offer_staging (
    sync_run_id uuid NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
    store text NOT NULL CHECK (length(btrim(store)) > 0),
    sku text NOT NULL CHECK (length(btrim(sku)) > 0),
    product_id text REFERENCES canonical_products(product_id) ON DELETE SET NULL,
    title text NOT NULL CHECK (length(btrim(title)) > 0),
    price numeric NOT NULL CHECK (price >= 0),
    base_qty numeric,
    base_unit text,
    pack_count integer,
    in_stock boolean NOT NULL,
    source_updated_at timestamptz,
    content_hash char(64) NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (sync_run_id, sku),
    CHECK (
        (base_qty IS NULL AND base_unit IS NULL AND pack_count IS NULL)
        OR (
            base_qty IS NOT NULL AND base_qty > 0
            AND base_unit IS NOT NULL AND base_unit IN ('g', 'ml', 'count')
            AND pack_count IS NOT NULL AND pack_count >= 1
        )
    )
);
CREATE INDEX sync_run_offer_staging_store_sku
    ON sync_run_offer_staging (store, sku, sync_run_id);
