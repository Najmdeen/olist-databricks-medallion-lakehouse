-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### Check 1: Zero duplicate primary keys in gold.fact_order_items

-- COMMAND ----------


SELECT ASSERT_TRUE(
  COUNT(*) - COUNT(DISTINCT order_item_sk) = 0,
  'DQ FAILED: Duplicate order_item_sk found in gold.fact_order_items'
)
FROM olist_ecommerce.gold.fact_order_items;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Check 2: Bronze-to-Gold exact revenue & row reconciliation

-- COMMAND ----------


WITH bronze_rev AS (
  SELECT COUNT(*) AS cnt, SUM(CAST(price AS DECIMAL(10,2))) AS rev
  FROM olist_ecommerce.bronze.order_items
),
gold_rev AS (
  SELECT COUNT(*) AS cnt, SUM(price) AS rev
  FROM olist_ecommerce.gold.fact_order_items
)
SELECT ASSERT_TRUE(
  b.cnt = g.cnt AND b.rev = g.rev,
  'DQ FAILED: Bronze vs Gold row count or revenue mismatch'
)
FROM bronze_rev b CROSS JOIN gold_rev g;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Check 3: Zero orphan product_ids in gold.fact_order_items

-- COMMAND ----------


SELECT ASSERT_TRUE(
  COUNT(*) = 0,
  'DQ FAILED: Orphan product_id found in gold.fact_order_items'
)
FROM olist_ecommerce.gold.fact_order_items f
LEFT ANTI JOIN olist_ecommerce.gold.dim_product d
  ON f.product_id = d.product_id;