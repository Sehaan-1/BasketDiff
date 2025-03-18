CREATE INDEX store_offers_product_history_lookup
    ON store_offers_scd2 (product_id, valid_from DESC, offer_version_id DESC);
