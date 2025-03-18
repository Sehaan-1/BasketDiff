ALTER TABLE canonical_products
    ADD COLUMN gtin text,
    ADD COLUMN base_qty numeric,
    ADD COLUMN base_unit text,
    ADD CONSTRAINT canonical_products_gtin_format
        CHECK (gtin IS NULL OR gtin ~ '^([0-9]{8}|[0-9]{12}|[0-9]{13}|[0-9]{14})$'),
    ADD CONSTRAINT canonical_products_quantity_family
        CHECK (
            (base_qty IS NULL AND base_unit IS NULL)
            OR (
                base_qty IS NOT NULL AND base_qty > 0
                AND base_unit IS NOT NULL AND base_unit IN ('g', 'ml', 'count')
            )
        );

CREATE UNIQUE INDEX canonical_products_gtin_unique
    ON canonical_products (gtin) WHERE gtin IS NOT NULL;
CREATE INDEX canonical_products_name_trgm
    ON canonical_products USING gin (lower(name) public.gin_trgm_ops);
CREATE INDEX canonical_products_brand_trgm
    ON canonical_products USING gin (lower(COALESCE(brand, '')) public.gin_trgm_ops);

CREATE TABLE sku_match_overrides (
    store text NOT NULL CHECK (length(btrim(store)) > 0),
    sku text NOT NULL CHECK (length(btrim(sku)) > 0),
    product_id text NOT NULL REFERENCES canonical_products(product_id) ON DELETE RESTRICT,
    reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (store, sku)
);
CREATE INDEX sku_match_overrides_product_lookup
    ON sku_match_overrides (product_id);
