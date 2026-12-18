CREATE TABLE IF NOT EXISTS load_runs (
    source          TEXT PRIMARY KEY,
    loaded_at       TIMESTAMPTZ NOT NULL,
    analytics_file  TEXT,
    evaluation_file TEXT
);

CREATE TABLE IF NOT EXISTS kpi_summary (
    source             TEXT PRIMARY KEY,
    total_transactions BIGINT NOT NULL,
    fraud_count        BIGINT NOT NULL,
    fraud_rate         DOUBLE PRECISION NOT NULL,
    total_amount       DOUBLE PRECISION NOT NULL,
    suspect_amount     DOUBLE PRECISION NOT NULL,
    loaded_at          TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS kpi_by_type (
    source            TEXT NOT NULL,
    type              TEXT NOT NULL,
    transaction_count BIGINT NOT NULL,
    fraud_count       BIGINT NOT NULL,
    suspect_amount    DOUBLE PRECISION NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source, type)
);

CREATE TABLE IF NOT EXISTS kpi_by_risk (
    source            TEXT NOT NULL,
    risk_level        TEXT NOT NULL,
    transaction_count BIGINT NOT NULL,
    total_amount      DOUBLE PRECISION NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source, risk_level)
);

CREATE TABLE IF NOT EXISTS kpi_windows (
    source            TEXT NOT NULL,
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    transaction_count BIGINT NOT NULL,
    fraud_count       BIGINT NOT NULL,
    suspect_amount    DOUBLE PRECISION NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source, window_start)
);
CREATE TABLE IF NOT EXISTS model_metrics (
    source             TEXT PRIMARY KEY,
    selected_model     TEXT NOT NULL,
    selected_threshold DOUBLE PRECISION NOT NULL,
    valid_rows         BIGINT,
    fraud_rows         BIGINT,
    test_rows          BIGINT,
    precision_score    DOUBLE PRECISION,
    recall_score       DOUBLE PRECISION,
    f1_score           DOUBLE PRECISION,
    area_under_pr      DOUBLE PRECISION,
    area_under_roc     DOUBLE PRECISION,
    true_positive      BIGINT,
    false_positive     BIGINT,
    false_negative     BIGINT,
    true_negative      BIGINT,
    loaded_at          TIMESTAMPTZ NOT NULL
);