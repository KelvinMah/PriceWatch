-- PriceWatch schema
-- Composite indexes are chosen to match the hot query paths:
--   * products: lookup by (retailer_id, external_sku) on every ingested event
--   * price_records: history scans by (product_id, observed_at) for charts and analytics
--   * watches: fan-out by (product_id, active) when a price changes

CREATE TABLE retailers (
    id          BIGINT AUTO_INCREMENT PRIMARY KEY,
    code        VARCHAR(64)  NOT NULL,
    name        VARCHAR(255) NOT NULL,
    base_url    VARCHAR(512),
    created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT uq_retailers_code UNIQUE (code)
) ENGINE=InnoDB;

CREATE TABLE products (
    id              BIGINT AUTO_INCREMENT PRIMARY KEY,
    retailer_id     BIGINT        NOT NULL,
    external_sku    VARCHAR(128)  NOT NULL,
    name            VARCHAR(512)  NOT NULL,
    category        VARCHAR(128),
    url             VARCHAR(1024),
    currency        CHAR(3)       NOT NULL DEFAULT 'CAD',
    current_price   DECIMAL(12,2),
    in_stock        BOOLEAN       NOT NULL DEFAULT TRUE,
    last_seen_at    DATETIME(3),
    created_at      DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at      DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    CONSTRAINT fk_products_retailer FOREIGN KEY (retailer_id) REFERENCES retailers(id),
    CONSTRAINT uq_products_retailer_sku UNIQUE (retailer_id, external_sku)
) ENGINE=InnoDB;

CREATE INDEX idx_products_category_price ON products (category, current_price);
CREATE FULLTEXT INDEX ftx_products_name ON products (name);

CREATE TABLE price_records (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_id   BIGINT        NOT NULL,
    price        DECIMAL(12,2) NOT NULL,
    in_stock     BOOLEAN       NOT NULL,
    observed_at  DATETIME(3)   NOT NULL,
    event_id     VARCHAR(64)   NOT NULL,
    CONSTRAINT fk_price_records_product FOREIGN KEY (product_id) REFERENCES products(id),
    CONSTRAINT uq_price_records_event UNIQUE (event_id)
) ENGINE=InnoDB;

CREATE INDEX idx_price_records_product_time ON price_records (product_id, observed_at);

-- Idempotency ledger: one row per Kafka event that has been fully processed
CREATE TABLE processed_events (
    event_id     VARCHAR(64) PRIMARY KEY,
    processed_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB;

CREATE TABLE watches (
    id                BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_id        BIGINT        NOT NULL,
    email             VARCHAR(255)  NOT NULL,
    target_price      DECIMAL(12,2),
    notify_restock    BOOLEAN       NOT NULL DEFAULT TRUE,
    active            BOOLEAN       NOT NULL DEFAULT TRUE,
    last_alerted_at   DATETIME(3),
    last_alert_price  DECIMAL(12,2),
    created_at        DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    CONSTRAINT fk_watches_product FOREIGN KEY (product_id) REFERENCES products(id),
    CONSTRAINT uq_watches_product_email UNIQUE (product_id, email)
) ENGINE=InnoDB;

CREATE INDEX idx_watches_product_active ON watches (product_id, active);

CREATE TABLE alerts (
    id           BIGINT AUTO_INCREMENT PRIMARY KEY,
    watch_id     BIGINT        NOT NULL,
    product_id   BIGINT        NOT NULL,
    type         VARCHAR(32)   NOT NULL,
    old_price    DECIMAL(12,2),
    new_price    DECIMAL(12,2),
    message      VARCHAR(1024) NOT NULL,
    status       VARCHAR(16)   NOT NULL DEFAULT 'PENDING',
    created_at   DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    sent_at      DATETIME(3),
    CONSTRAINT fk_alerts_watch FOREIGN KEY (watch_id) REFERENCES watches(id),
    CONSTRAINT fk_alerts_product FOREIGN KEY (product_id) REFERENCES products(id)
) ENGINE=InnoDB;

CREATE INDEX idx_alerts_product_created ON alerts (product_id, created_at);
CREATE INDEX idx_alerts_status_created ON alerts (status, created_at);

-- Written by the Spark analytics job; read by the API
CREATE TABLE product_price_stats (
    product_id         BIGINT PRIMARY KEY,
    record_count       BIGINT        NOT NULL,
    all_time_low       DECIMAL(12,2) NOT NULL,
    all_time_low_at    DATETIME(3),
    all_time_high      DECIMAL(12,2) NOT NULL,
    avg_price_30d      DECIMAL(12,2),
    min_price_30d      DECIMAL(12,2),
    avg_price_7d       DECIMAL(12,2),
    trend_pct_7d_vs_30d DECIMAL(8,2),
    trend_label        VARCHAR(16),
    is_at_historical_low BOOLEAN     NOT NULL DEFAULT FALSE,
    computed_at        DATETIME(3)   NOT NULL
) ENGINE=InnoDB;

CREATE TABLE daily_price_summary (
    product_id   BIGINT        NOT NULL,
    day          DATE          NOT NULL,
    min_price    DECIMAL(12,2) NOT NULL,
    max_price    DECIMAL(12,2) NOT NULL,
    avg_price    DECIMAL(12,2) NOT NULL,
    close_price  DECIMAL(12,2) NOT NULL,
    PRIMARY KEY (product_id, day)
) ENGINE=InnoDB;

CREATE TABLE category_trends (
    category        VARCHAR(128) NOT NULL,
    day             DATE         NOT NULL,
    avg_price       DECIMAL(12,2) NOT NULL,
    product_count   INT          NOT NULL,
    PRIMARY KEY (category, day)
) ENGINE=InnoDB;
