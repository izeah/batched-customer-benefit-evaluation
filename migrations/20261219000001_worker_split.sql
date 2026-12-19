-- Split of the service into an API process and a worker process.
--
-- 1. Manual scan requests. The API no longer runs batches itself: it writes a
--    row here and the worker picks it up on its next poll (about a second).
--    The table doubles as a record of who asked for a scan and what it did.
CREATE TABLE scan_requests (
    id              CHAR(36)      NOT NULL,
    requested_by    VARCHAR(100)  NOT NULL,
    -- PENDING -> RUNNING -> DONE | FAILED
    status          VARCHAR(16)   NOT NULL,
    worker_id       VARCHAR(100)  NULL,
    report          LONGTEXT      NULL,
    error           VARCHAR(2000) NULL,
    requested_at    DATETIME(6)   NOT NULL,
    started_at      DATETIME(6)   NULL,
    finished_at     DATETIME(6)   NULL,
    PRIMARY KEY (id),
    KEY idx_scan_requests_status (status, requested_at)
);

-- 2. Audit export status and lease. The exporter now runs in the worker, so
--    the API can no longer read its status from memory; the worker keeps it
--    here. The lease makes sure only one worker exports at a time, even when
--    several worker replicas run: two exporters would race on the cursor and
--    push the same events twice.
ALTER TABLE audit_export_cursor ADD COLUMN target VARCHAR(255) NULL;
ALTER TABLE audit_export_cursor ADD COLUMN last_success_at DATETIME(6) NULL;
ALTER TABLE audit_export_cursor ADD COLUMN last_error VARCHAR(2000) NULL;
ALTER TABLE audit_export_cursor ADD COLUMN last_error_at DATETIME(6) NULL;
ALTER TABLE audit_export_cursor ADD COLUMN lease_owner VARCHAR(100) NULL;
ALTER TABLE audit_export_cursor ADD COLUMN lease_until DATETIME(6) NULL;
