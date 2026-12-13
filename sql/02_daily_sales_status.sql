CREATE TABLE IF NOT EXISTS mart.daily_sales_status (
    sale_date date NOT NULL,
    store_id text NOT NULL,
    last_attempt_status text NOT NULL
        CHECK (last_attempt_status IN ('processing', 'success', 'failed')),
    attempted_at timestamptz NOT NULL,
    reason text,
    PRIMARY KEY (sale_date, store_id)
);

CREATE OR REPLACE VIEW mart.daily_sales_coverage AS
WITH calendar AS (
    SELECT day::date AS sale_date
    FROM generate_series(
        date '2026-09-07',
        date '2026-10-31',
        interval '1 day'
    ) AS dates(day)
),
expected_stores(store_id) AS (
    VALUES ('store_01'::text), ('store_02'::text)
),
expected AS (
    SELECT calendar.sale_date, expected_stores.store_id
    FROM calendar
    CROSS JOIN expected_stores
)
SELECT
    expected.sale_date,
    expected.store_id,
    (sales.sale_date IS NOT NULL) AS published,
    status.last_attempt_status,
    status.attempted_at AS last_attempt_at,
    status.reason AS last_attempt_reason,
    (
        sales.sale_date IS NOT NULL
        AND status.last_attempt_status = 'failed'
    ) AS published_data_may_be_stale,
    sales.receipt_count,
    sales.units,
    sales.revenue_minor
FROM expected
LEFT JOIN mart.daily_sales AS sales
    ON sales.sale_date = expected.sale_date
   AND sales.store_id = expected.store_id
LEFT JOIN mart.daily_sales_status AS status
    ON status.sale_date = expected.sale_date
   AND status.store_id = expected.store_id;

GRANT SELECT ON ALL TABLES IN SCHEMA mart TO dashboard_reader;
