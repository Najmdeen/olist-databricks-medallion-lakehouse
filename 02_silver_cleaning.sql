-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### silver.orders

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.orders AS
SELECT
  order_id,
  customer_id,
  TRIM(LOWER(order_status)) AS order_status,
  CAST(order_purchase_timestamp AS TIMESTAMP) AS order_purchase_timestamp,
  CAST(order_approved_at AS TIMESTAMP) AS order_approved_at,
  CAST(order_delivered_carrier_date AS TIMESTAMP) AS order_delivered_carrier_date,
  CAST(order_delivered_customer_date AS TIMESTAMP) AS order_delivered_customer_date,
  CAST(order_estimated_delivery_date AS TIMESTAMP) AS order_estimated_delivery_date,
  DATEDIFF(CAST(order_delivered_customer_date AS DATE), CAST(order_purchase_timestamp AS DATE)) AS delivery_days,
  DATEDIFF(CAST(order_delivered_customer_date AS DATE), CAST(order_estimated_delivery_date AS DATE)) AS delivery_delay_days,
  CASE
    WHEN order_delivered_customer_date IS NOT NULL
    THEN CAST(order_delivered_customer_date AS DATE) > CAST(order_estimated_delivery_date AS DATE)
  END AS is_late_delivery
FROM olist_ecommerce.bronze.orders;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.customers

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.customers AS
SELECT customer_id, customer_unique_id,
    LPAD(CAST(customer_zip_code_prefix AS STRING), 5, '0') AS zip_code_prefix,
    TRIM(INITCAP(customer_city)) AS city,
    TRIM(UPPER(customer_state)) AS state
FROM olist_ecommerce.bronze.customers;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.order_items

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.order_items AS 

SELECT CAST(order_id AS STRING) AS order_id,
       CAST(order_item_id AS INTEGER) AS order_item_id,
       CAST(product_id AS STRING) AS product_id,
       CAST(seller_id AS STRING) AS seller_id,
       CAST (shipping_limit_date AS TIMESTAMP) AS shipping_limit_date,
       CAST(price AS DECIMAL(10,2)) AS price,
       CAST(freight_value AS DECIMAL(10,2)) AS freight_value,
       CAST(price AS DECIMAL(10,2)) + CAST(freight_value AS DECIMAL(10,2)) AS total_value
FROM olist_ecommerce.bronze.order_items;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.order_reviews

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.order_reviews AS 

SELECT CAST(review_id AS STRING) AS review_id,
       CAST(order_id AS STRING) AS order_id, 
       CAST(review_score AS INT) AS review_score, 
       CAST(review_comment_title AS STRING) AS review_comment_title, 
       CAST(review_comment_message AS STRING) AS review_comment_message, 
       CAST(review_creation_date AS TIMESTAMP) AS review_creation_date, 
       CAST(review_answer_timestamp AS TIMESTAMP) AS review_answer_timestamp

FROM olist_ecommerce.bronze.order_reviews;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.order_payments

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.order_payments AS 

SELECT CAST(order_id AS STRING) AS order_id, 
       CAST(payment_sequential AS INT) AS payment_sequential, 
       TRIM(LOWER(payment_type)) AS payment_type, 
       CAST(payment_installments AS INT) AS payment_installments, 
       CAST(payment_value AS DECIMAL(10,2)) AS payment_value

FROM olist_ecommerce.bronze.order_payments;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.geolocation

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.geolocation AS
SELECT
  LPAD(CAST(geolocation_zip_code_prefix AS STRING), 5, '0') AS zip_code_prefix,
  AVG(geolocation_lat)  AS latitude,
  AVG(geolocation_lng)  AS longitude,
  TRIM(INITCAP(MODE(geolocation_city))) AS city,
  TRIM(UPPER(MODE(geolocation_state))) AS state
FROM olist_ecommerce.bronze.geolocation
WHERE geolocation_zip_code_prefix IS NOT NULL
GROUP BY geolocation_zip_code_prefix;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.sellers

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.sellers AS
SELECT seller_id, 
       LPAD(CAST(seller_zip_code_prefix AS STRING), 5, '0') AS zip_code_prefix,
       TRIM(INITCAP(seller_city)) AS city, 
       TRIM(UPPER(seller_state)) AS state
FROM olist_ecommerce.bronze.sellers;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### silver.products

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.silver.products AS
SELECT
  p.product_id,
  COALESCE(p.product_category_name, 'unknown') AS product_category_name,
  COALESCE(
    pc.product_category_name_english,
    CASE p.product_category_name
      WHEN 'pc_gamer' THEN 'pc_gamer'
      WHEN 'portateis_cozinha_e_preparadores_de_alimentos' THEN 'kitchen_appliances'
      ELSE p.product_category_name
    END,
    'unknown'
  ) AS product_category_name_english,
  p.product_name_lenght AS product_name_length,
  p.product_description_lenght AS product_description_length,
  p.product_photos_qty,
  p.product_weight_g,
  p.product_length_cm,
  p.product_height_cm,
  p.product_width_cm
FROM olist_ecommerce.bronze.products AS p
LEFT JOIN olist_ecommerce.bronze.category_translation AS pc
  ON p.product_category_name = pc.product_category_name;