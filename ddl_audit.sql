CREATE SCHEMA IF NOT EXISTS governance;

CREATE TABLE governance.dq_audit_results (
    run_id           VARCHAR(36)    NOT NULL,
    as_of_timestamp  TIMESTAMP      NOT NULL,
    executed_at      TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP,
    rule_id          VARCHAR(20)    NOT NULL,
    table_name       VARCHAR(100)   NOT NULL,
    column_name      VARCHAR(100)   NOT NULL,
    dimension        VARCHAR(30)    NOT NULL,
    severity         VARCHAR(20)    NOT NULL,
    total_rows       BIGINT         NOT NULL,
    passed_rows      BIGINT         NOT NULL,
    failed_rows      BIGINT         NOT NULL,
    pass_rate        DECIMAL(6, 2)  NOT NULL,
    threshold        DECIMAL(6, 2)  NOT NULL,
    status           VARCHAR(10)    NOT NULL, -- 'PASS' atau 'FAIL'
    execution_ms     INT            NOT NULL,
    PRIMARY KEY (run_id, rule_id)
);

CREATE INDEX idx_dq_audit_table_asof 
ON governance.dq_audit_results (table_name, as_of_timestamp);
