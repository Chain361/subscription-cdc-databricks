-- Silver: the newest version of every customer. A deleted one stays, marked, so an old event that arrives late cannot bring it back.
CREATE OR REFRESH STREAMING TABLE customers
COMMENT 'Silver: every customer that ever existed, also deleted ones';

CREATE TEMPORARY VIEW customer_changes
AS
SELECT
    row_id AS customer_id,
    row_json:name::string AS name,
    row_json:email::string AS email,
    row_json:country::string AS country,
    row_json:created_at::timestamp AS created_at,
    row_json:updated_at::timestamp AS updated_at,
    kafka_offset, -- the Bronze event this row comes from
    op = 'd' AS is_deleted,
    position
FROM STREAM(changes)
WHERE source_table = 'customers' AND problem IS NULL;

CREATE FLOW customers_flow AS AUTO CDC INTO customers
FROM STREAM(customer_changes)
KEYS (customer_id)
SEQUENCE BY position
COLUMNS * EXCEPT (position)
STORED AS SCD TYPE 1;

CREATE VIEW customers_current
COMMENT 'Silver: every customer that exists in Postgres now'
AS
SELECT * EXCEPT (is_deleted) FROM customers WHERE NOT is_deleted;
