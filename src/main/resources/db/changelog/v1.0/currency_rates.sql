CREATE TABLE currency_rates
(
    code       VARCHAR(3)     NOT NULL,
    rate       DECIMAL(18, 6) NOT NULL,
    source_id  VARCHAR(50)    NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    version    INT         DEFAULT 0,
    PRIMARY KEY (code, source_id)
);

CREATE INDEX idx_updated_at ON currency_rates (updated_at);

CREATE INDEX idx_version ON currency_rates (version);