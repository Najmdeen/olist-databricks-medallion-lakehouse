-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### gold.dim_customer

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.dim_customer AS
WITH customer_timeline AS (
  -- Step 1: Join customers + orders and peek at each customer's PREVIOUS zip code
  SELECT
    c.customer_unique_id,
    c.zip_code_prefix,
    c.city,
    c.state,
    o.order_purchase_timestamp AS event_ts,
    LAG(c.zip_code_prefix) OVER (
      PARTITION BY c.customer_unique_id
      ORDER BY o.order_purchase_timestamp
    ) AS prev_zip
  FROM olist_ecommerce.silver.customers AS c
  INNER JOIN olist_ecommerce.silver.orders AS o
    ON c.customer_id = o.customer_id

),
address_changes AS (
  -- Step 2: Keep only the first order OR rows where the zip code actually changed
  SELECT
    customer_unique_id,
    zip_code_prefix,
    city,
    state,
    event_ts AS effective_from
  FROM customer_timeline
  WHERE prev_zip IS NULL OR zip_code_prefix <> prev_zip
)
-- Step 3: Build surrogate key + effective_to (using LEAD) + is_current flag
SELECT
  sha2(concat_ws('||', customer_unique_id, CAST(effective_from AS STRING)), 256) AS customer_sk,
  customer_unique_id,
  zip_code_prefix,
  city,
  state,
  effective_from,
  COALESCE(
    LEAD(effective_from) OVER (
      PARTITION BY customer_unique_id
      ORDER BY effective_from
    ),
    TIMESTAMP '9999-12-31 23:59:59'
  ) AS effective_to,
  CASE
    WHEN LEAD(effective_from) OVER (
      PARTITION BY customer_unique_id
      ORDER BY effective_from
    ) IS NULL THEN TRUE
    ELSE FALSE
  END AS is_current
FROM address_changes;


SELECT is_current, COUNT(*) AS row_count
FROM olist_ecommerce.gold.dim_customer
GROUP BY is_current;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.dim_date
-- MAGIC

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.dim_date AS
WITH date_spine AS (
  SELECT EXPLODE(SEQUENCE(DATE '2016-01-01', DATE '2019-12-31', INTERVAL 1 DAY)) AS full_date
)
SELECT
  CAST(DATE_FORMAT(full_date, 'yyyyMMdd') AS INT) AS date_key,
  full_date,
  YEAR(full_date) AS year,
  QUARTER(full_date) AS quarter,
  MONTH(full_date) AS month,
  DATE_FORMAT(full_date, 'MMMM') AS month_name,
  DAY(full_date) AS day_of_month,
  DATE_FORMAT(full_date, 'EEEE') AS day_name,
  CASE WHEN DAYOFWEEK(full_date) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM date_spine;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.dim_product

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.dim_product AS
SELECT
  product_id,
  product_category_name,
  product_category_name_english,
  product_name_length,
  product_description_length,
  product_photos_qty,
  product_weight_g,
  product_length_cm,
  product_height_cm,
  product_width_cm
FROM olist_ecommerce.silver.products;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.dim_seller

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.dim_seller AS
SELECT
  seller_id,
  zip_code_prefix,
  city,
  state
FROM olist_ecommerce.silver.sellers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.dim_geolocation

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.dim_geolocation AS
SELECT
  zip_code_prefix,
  latitude,
  longitude,
  city,
  state
FROM olist_ecommerce.silver.geolocation;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.fact_order_items

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.fact_order_items
USING DELTA
CLUSTER BY (purchase_date_key, product_id)
AS
SELECT
  sha2(concat_ws('||', oi.order_id, CAST(oi.order_item_id AS STRING)), 256) AS order_item_sk,
  oi.order_id,
  oi.order_item_id,
  dc.customer_sk,
  oi.product_id,
  oi.seller_id,
  CAST(DATE_FORMAT(o.order_purchase_timestamp, 'yyyyMMdd') AS INT) AS purchase_date_key,
  o.order_status,
  o.order_purchase_timestamp,
  o.order_delivered_customer_date,
  o.order_estimated_delivery_date,
  oi.shipping_limit_date,
  oi.price,
  oi.freight_value,
  oi.total_value AS total_item_value,
  o.delivery_days,
  o.delivery_delay_days,
  o.is_late_delivery
FROM olist_ecommerce.silver.order_items AS oi
INNER JOIN olist_ecommerce.silver.orders AS o
  ON oi.order_id = o.order_id
INNER JOIN olist_ecommerce.silver.customers AS c
  ON o.customer_id = c.customer_id
LEFT JOIN olist_ecommerce.gold.dim_customer AS dc
  ON c.customer_unique_id = dc.customer_unique_id
 AND o.order_purchase_timestamp >= dc.effective_from
 AND o.order_purchase_timestamp < dc.effective_to;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.fact_payments

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.fact_payments
USING DELTA
CLUSTER BY (purchase_date_key, payment_type)
AS
SELECT
  sha2(concat_ws('||', op.order_id, CAST(op.payment_sequential AS STRING)), 256) AS payment_sk,
  op.order_id,
  op.payment_sequential,
  dc.customer_sk,
  CAST(DATE_FORMAT(o.order_purchase_timestamp, 'yyyyMMdd') AS INT) AS purchase_date_key,
  op.payment_type,
  op.payment_installments,
  op.payment_value
FROM olist_ecommerce.silver.order_payments AS op
INNER JOIN olist_ecommerce.silver.orders AS o
  ON op.order_id = o.order_id
INNER JOIN olist_ecommerce.silver.customers AS c
  ON o.customer_id = c.customer_id
LEFT JOIN olist_ecommerce.gold.dim_customer AS dc
  ON c.customer_unique_id = dc.customer_unique_id
 AND o.order_purchase_timestamp >= dc.effective_from
 AND o.order_purchase_timestamp < dc.effective_to;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.fact_reviews

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.gold.fact_reviews
USING DELTA
CLUSTER BY (review_creation_date_key, review_score)
AS
SELECT
  sha2(concat_ws('||', r.review_id, r.order_id), 256) AS review_sk,
  r.review_id,
  r.order_id,
  dc.customer_sk,
  CAST(DATE_FORMAT(r.review_creation_date, 'yyyyMMdd') AS INT) AS review_creation_date_key,
  r.review_score,
  r.review_comment_title,
  r.review_comment_message
FROM olist_ecommerce.silver.order_reviews AS r
INNER JOIN olist_ecommerce.silver.orders AS o
  ON r.order_id = o.order_id
INNER JOIN olist_ecommerce.silver.customers AS c
  ON o.customer_id = c.customer_id
LEFT JOIN olist_ecommerce.gold.dim_customer AS dc
  ON c.customer_unique_id = dc.customer_unique_id
 AND o.order_purchase_timestamp >= dc.effective_from
 AND o.order_purchase_timestamp < dc.effective_to;
