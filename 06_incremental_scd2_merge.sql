-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### 1. Simulate a 2-Row Incoming Daily Batch (1 Moved Customer + 1 New Customer)

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.staging_customer_batch AS
(
  SELECT
    customer_unique_id,
    '20040' AS zip_code_prefix,
    'Rio De Janeiro' AS city,
    'RJ' AS state,
    TIMESTAMP '2018-10-01 12:00:00' AS event_ts
  FROM olist_ecommerce.gold.dim_customer
  WHERE is_current = TRUE AND zip_code_prefix <> '20040'
  ORDER BY customer_unique_id
  LIMIT 1
)
UNION ALL
(
  SELECT
    'demo_new_customer_001' AS customer_unique_id,
    '01001' AS zip_code_prefix,
    'Sao Paulo' AS city,
    'SP' AS state,
    TIMESTAMP '2018-10-01 12:05:00' AS event_ts
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 2. MERGE INTO (Expire Old Address + Insert Brand-New Customer)

-- COMMAND ----------

MERGE INTO olist_ecommerce.gold.dim_customer AS target
USING olist_ecommerce.silver.staging_customer_batch AS source
ON target.customer_unique_id = source.customer_unique_id
AND target.is_current = TRUE

WHEN MATCHED AND target.zip_code_prefix <> source.zip_code_prefix THEN
  UPDATE SET
    target.effective_to = source.event_ts,
    target.is_current = FALSE

WHEN NOT MATCHED THEN
  INSERT (customer_sk, customer_unique_id, zip_code_prefix, city, state, effective_from, effective_to, is_current)
  VALUES (
    sha2(concat_ws('||', source.customer_unique_id, CAST(source.event_ts AS STRING)), 256),
    source.customer_unique_id,
    source.zip_code_prefix,
    source.city,
    source.state,
    source.event_ts,
    TIMESTAMP '9999-12-31 23:59:59',
    TRUE
  );

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3. Insert the Moved Customer's New Active Row & Verify!

-- COMMAND ----------

INSERT INTO olist_ecommerce.gold.dim_customer
SELECT
  sha2(concat_ws('||', s.customer_unique_id, CAST(s.event_ts AS STRING)), 256) AS customer_sk,
  s.customer_unique_id,
  s.zip_code_prefix,
  s.city,
  s.state,
  s.event_ts AS effective_from,
  TIMESTAMP '9999-12-31 23:59:59' AS effective_to,
  TRUE AS is_current
FROM olist_ecommerce.silver.staging_customer_batch AS s
LEFT ANTI JOIN olist_ecommerce.gold.dim_customer AS d
  ON s.customer_unique_id = d.customer_unique_id
 AND d.is_current = TRUE;

-- Verify: moved customer now has 2 rows (1 FALSE, 1 TRUE); new customer has 1 TRUE row
SELECT customer_unique_id, zip_code_prefix, city, state, effective_from, effective_to, is_current
FROM olist_ecommerce.gold.dim_customer
WHERE customer_unique_id IN (SELECT customer_unique_id FROM olist_ecommerce.silver.staging_customer_batch)
ORDER BY customer_unique_id, effective_from;

-- COMMAND ----------

