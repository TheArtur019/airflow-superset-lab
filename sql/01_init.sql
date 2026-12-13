CREATE SCHEMA staging;
CREATE SCHEMA mart;

CREATE TABLE staging.sales_lines (
    sale_date date NOT NULL,
    store_id text NOT NULL,
    receipt_id text NOT NULL,
    line_no integer NOT NULL,
    sold_at timestamptz NOT NULL,
    category text NOT NULL,
    quantity integer NOT NULL,
    unit_price_minor integer NOT NULL
);

CREATE TABLE mart.daily_sales (
    sale_date date NOT NULL,
    store_id text NOT NULL,
    receipt_count bigint NOT NULL CHECK (receipt_count >= 0),
    units bigint NOT NULL CHECK (units >= 0),
    revenue_minor bigint NOT NULL CHECK (revenue_minor >= 0),
    PRIMARY KEY (sale_date, store_id)
);

CREATE ROLE dashboard_reader LOGIN PASSWORD 'lab_read_2026';
GRANT USAGE ON SCHEMA mart TO dashboard_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO dashboard_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA mart
    GRANT SELECT ON TABLES TO dashboard_reader;