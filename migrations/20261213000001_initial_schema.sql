-- Benefit Evaluator schema (OceanBase MySQL mode; also runs on MySQL 8).
--
-- Design notes:
-- * Rule versions are immutable: rows in benefit_rule_versions are only ever
--   inserted. Activating a rule only moves benefit_rules.active_version.
-- * JSON that is hashed (decisions, audit details) is stored as LONGTEXT so the
--   exact bytes survive; a JSON column may re-format the document.
-- * audit_events.id is assigned from audit_chain_head, not AUTO_INCREMENT:
--   in a distributed database auto-increment values are unique but not
--   guaranteed to be gapless or ordered, and the hash chain needs both.

CREATE TABLE benefit_rules (
    id              BIGINT        NOT NULL AUTO_INCREMENT,
    code            VARCHAR(64)   NOT NULL,
    name            VARCHAR(200)  NOT NULL,
    description     VARCHAR(1000) NOT NULL DEFAULT '',
    active_version  INT           NULL,
    created_by      VARCHAR(100)  NOT NULL,
    created_at      DATETIME(6)   NOT NULL,
    updated_at      DATETIME(6)   NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_benefit_rules_code (code)
);

CREATE TABLE benefit_rule_versions (
    rule_id         BIGINT        NOT NULL,
    version         INT           NOT NULL,
    decision_json   LONGTEXT      NOT NULL,
    checksum        CHAR(64)      NOT NULL,
    change_note     VARCHAR(1000) NOT NULL DEFAULT '',
    created_by      VARCHAR(100)  NOT NULL,
    created_at      DATETIME(6)   NOT NULL,
    PRIMARY KEY (rule_id, version),
    CONSTRAINT fk_rule_versions_rule FOREIGN KEY (rule_id) REFERENCES benefit_rules (id)
);

-- Idempotency registry: one row per distinct inbound file content.
CREATE TABLE inbound_files (
    file_sha256     CHAR(64)      NOT NULL,
    file_name       VARCHAR(255)  NOT NULL,
    status          VARCHAR(16)   NOT NULL,
    batch_id        CHAR(36)      NOT NULL,
    updated_at      DATETIME(6)   NOT NULL,
    PRIMARY KEY (file_sha256)
);

CREATE TABLE batches (
    id                  CHAR(36)      NOT NULL,
    file_name           VARCHAR(255)  NOT NULL,
    file_sha256         CHAR(64)      NOT NULL,
    period              CHAR(7)       NOT NULL,
    status              VARCHAR(16)   NOT NULL,
    rows_read           BIGINT        NOT NULL DEFAULT 0,
    rows_rejected       BIGINT        NOT NULL DEFAULT 0,
    customers_evaluated BIGINT        NOT NULL DEFAULT 0,
    benefits_granted    BIGINT        NOT NULL DEFAULT 0,
    rule_versions       LONGTEXT      NOT NULL,
    output_file         VARCHAR(255)  NULL,
    output_sha256       CHAR(64)      NULL,
    timings             LONGTEXT      NULL,
    error               VARCHAR(2000) NULL,
    started_at          DATETIME(6)   NOT NULL,
    finished_at         DATETIME(6)   NULL,
    PRIMARY KEY (id),
    KEY idx_batches_started (started_at),
    KEY idx_batches_sha (file_sha256)
);

CREATE TABLE batch_rejections (
    batch_id        CHAR(36)      NOT NULL,
    line_no         BIGINT        NOT NULL,
    reason          VARCHAR(500)  NOT NULL,
    raw_line        VARCHAR(1000) NOT NULL,
    PRIMARY KEY (batch_id, line_no)
);

-- One row per benefit granted: the record of every decision sent to Core Banking.
CREATE TABLE customer_benefits (
    batch_id        CHAR(36)      NOT NULL,
    customer_id     VARCHAR(64)   NOT NULL,
    rule_id         BIGINT        NOT NULL,
    rule_version    INT           NOT NULL,
    benefit_code    VARCHAR(64)   NOT NULL,
    period          CHAR(7)       NOT NULL,
    payload         JSON          NOT NULL,
    PRIMARY KEY (batch_id, customer_id, rule_id),
    KEY idx_customer_benefits_customer (customer_id, period)
);

CREATE TABLE audit_events (
    id              BIGINT        NOT NULL,
    occurred_at     DATETIME(6)   NOT NULL,
    actor           VARCHAR(100)  NOT NULL,
    action          VARCHAR(64)   NOT NULL,
    entity_type     VARCHAR(32)   NOT NULL,
    entity_id       VARCHAR(128)  NOT NULL,
    batch_id        CHAR(36)      NULL,
    details         LONGTEXT      NOT NULL,
    prev_hash       CHAR(64)      NOT NULL,
    hash            CHAR(64)      NOT NULL,
    PRIMARY KEY (id),
    KEY idx_audit_batch (batch_id),
    KEY idx_audit_entity (entity_type, entity_id)
);

-- Single-row lock that serialises audit appends and links the chain.
CREATE TABLE audit_chain_head (
    id              TINYINT       NOT NULL,
    last_id         BIGINT        NOT NULL,
    last_hash       CHAR(64)      NOT NULL,
    PRIMARY KEY (id)
);
INSERT INTO audit_chain_head (id, last_id, last_hash)
VALUES (1, 0, '0000000000000000000000000000000000000000000000000000000000000000');

-- Transactional outbox cursor: how far each external sink has been fed.
CREATE TABLE audit_export_cursor (
    sink            VARCHAR(32)   NOT NULL,
    last_id         BIGINT        NOT NULL,
    updated_at      DATETIME(6)   NOT NULL,
    PRIMARY KEY (sink)
);
