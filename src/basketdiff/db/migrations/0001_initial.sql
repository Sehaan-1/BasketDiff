CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE sync_runs (
    id uuid PRIMARY KEY,
    store text NOT NULL CHECK (length(btrim(store)) > 0),
    status text NOT NULL DEFAULT 'RUNNING'
        CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED')),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    failure_reason text,
    new_offer_count integer NOT NULL DEFAULT 0 CHECK (new_offer_count >= 0),
    changed_offer_count integer NOT NULL DEFAULT 0 CHECK (changed_offer_count >= 0),
    unchanged_offer_count integer NOT NULL DEFAULT 0 CHECK (unchanged_offer_count >= 0),
    CHECK ((status = 'RUNNING' AND completed_at IS NULL)
        OR (status IN ('COMPLETED', 'FAILED') AND completed_at IS NOT NULL))
);

CREATE TABLE canonical_products (
    product_id text PRIMARY KEY CHECK (length(btrim(product_id)) > 0),
    name text NOT NULL CHECK (length(btrim(name)) > 0),
    brand text,
    category text,
    allergens jsonb NOT NULL DEFAULT '[]'::jsonb,
    dietary_tags jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (jsonb_typeof(allergens) = 'array'),
    CHECK (jsonb_typeof(dietary_tags) = 'array')
);

CREATE TABLE store_offers_scd2 (
    offer_version_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sync_run_id uuid NOT NULL REFERENCES sync_runs(id),
    store text NOT NULL CHECK (length(btrim(store)) > 0),
    sku text NOT NULL CHECK (length(btrim(sku)) > 0),
    product_id text REFERENCES canonical_products(product_id) ON DELETE SET NULL,
    title text NOT NULL,
    price numeric NOT NULL CHECK (price >= 0),
    base_qty numeric,
    base_unit text,
    pack_count integer,
    in_stock boolean NOT NULL,
    source_updated_at timestamptz,
    content_hash char(64) NOT NULL CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    is_current boolean NOT NULL,
    CHECK (
        (base_qty IS NULL AND base_unit IS NULL AND pack_count IS NULL)
        OR (
            base_qty IS NOT NULL AND base_qty > 0
            AND base_unit IS NOT NULL AND base_unit IN ('g', 'ml', 'count')
            AND pack_count IS NOT NULL AND pack_count >= 1
        )
    ),
    CHECK ((is_current AND valid_to IS NULL) OR (NOT is_current AND valid_to IS NOT NULL))
);

CREATE UNIQUE INDEX store_offers_one_current_version
    ON store_offers_scd2 (store, sku) WHERE is_current;
CREATE INDEX store_offers_history_lookup
    ON store_offers_scd2 (store, sku, valid_from DESC);
CREATE INDEX store_offers_sync_run_lookup
    ON store_offers_scd2 (sync_run_id);

CREATE TABLE dlq_items (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sync_run_id uuid REFERENCES sync_runs(id),
    store text NOT NULL,
    sku text,
    raw_payload jsonb NOT NULL,
    error_code text NOT NULL,
    error_message text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    replayed_at timestamptz
);
CREATE INDEX dlq_items_pending_lookup ON dlq_items (sync_run_id, created_at)
    WHERE replayed_at IS NULL;

CREATE TABLE schema_gaps (
    store text NOT NULL CHECK (length(btrim(store)) > 0),
    field_path text NOT NULL CHECK (length(btrim(field_path)) > 0),
    inferred_type text NOT NULL
        CHECK (inferred_type IN ('null', 'boolean', 'integer', 'number', 'string', 'array', 'object')),
    sample_value jsonb NOT NULL,
    seen_count bigint NOT NULL DEFAULT 1 CHECK (seen_count > 0),
    first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (store, field_path, inferred_type)
);
