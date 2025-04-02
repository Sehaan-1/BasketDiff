-- Snapshot discovery of new products must commit atomically with the snapshot itself.
-- CREATE_NEW decisions stage their product here, scoped to the sync run, until the run's
-- offers are applied (completed run) or explicitly approved (quarantined run). Failed and
-- unapproved runs therefore never leak products into canonical_products, where they would
-- otherwise influence future entity matching.
CREATE TABLE canonical_product_staging (
    sync_run_id uuid NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
    product_id text NOT NULL CHECK (length(btrim(product_id)) > 0),
    name text NOT NULL CHECK (length(btrim(name)) > 0),
    brand text,
    category text,
    allergens jsonb NOT NULL DEFAULT '[]'::jsonb,
    dietary_tags jsonb NOT NULL DEFAULT '[]'::jsonb,
    allergens_complete boolean NOT NULL DEFAULT false,
    dietary_tags_complete boolean NOT NULL DEFAULT false,
    gtin text,
    base_qty numeric,
    base_unit text,
    PRIMARY KEY (sync_run_id, product_id),
    CHECK (jsonb_typeof(allergens) = 'array'),
    CHECK (jsonb_typeof(dietary_tags) = 'array'),
    CONSTRAINT canonical_product_staging_gtin_format
        CHECK (gtin IS NULL OR gtin ~ '^([0-9]{8}|[0-9]{12}|[0-9]{13}|[0-9]{14})$'),
    CONSTRAINT canonical_product_staging_quantity_family
        CHECK (
            (base_qty IS NULL AND base_unit IS NULL)
            OR (
                base_qty IS NOT NULL AND base_qty > 0
                AND base_unit IS NOT NULL AND base_unit IN ('g', 'ml', 'count')
            )
        )
);

-- Staged offers may reference products still pending in canonical_product_staging, so the
-- staging table can no longer enforce the reference. store_offers_scd2 keeps its hard
-- foreign key: applied offers must point at a promoted canonical product.
ALTER TABLE sync_run_offer_staging
    DROP CONSTRAINT sync_run_offer_staging_product_id_fkey;
