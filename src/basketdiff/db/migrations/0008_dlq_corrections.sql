ALTER TABLE dlq_items
    ADD COLUMN corrected_payload jsonb,
    ADD COLUMN corrected_by text,
    ADD COLUMN correction_reason text,
    ADD COLUMN correction_file_sha256 text,
    ADD COLUMN corrected_at timestamptz,
    ADD CONSTRAINT dlq_items_correction_complete CHECK (
        corrected_payload IS NULL
        OR (
            corrected_by IS NOT NULL AND length(btrim(corrected_by)) > 0
            AND correction_reason IS NOT NULL AND length(btrim(correction_reason)) > 0
            AND corrected_at IS NOT NULL
        )
    );
