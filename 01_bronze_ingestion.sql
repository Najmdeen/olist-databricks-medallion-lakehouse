-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### bronze.orders
-- MAGIC

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.orders AS
SELECT *, current_timestamp AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_orders_dataset.csv', format => 'csv', header => true, multiline => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.order_items
-- MAGIC

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.order_items AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_order_items_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.order_payment

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.order_payments AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_order_payments_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.order_reviews

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.order_reviews AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_order_reviews_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.customers

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.customers AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_customers_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.sellers

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.sellers AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_sellers_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.products

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.products AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_products_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.geolocation

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.geolocation AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/olist_geolocation_dataset.csv', format => 'csv', header => true, multiLine => true, escape => '"');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### bronze.category_translation

-- COMMAND ----------

CREATE OR REPLACE TABLE olist_ecommerce.bronze.category_translation AS
SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
FROM read_files('/Volumes/olist_ecommerce/bronze/raw_files/Brazilian E-Commerce Public Dataset by Olist/product_category_name_translation.csv', format => 'csv', header => true, multiLine => true, escape => '"');