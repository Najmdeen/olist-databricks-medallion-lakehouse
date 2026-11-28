-- Databricks notebook source
-- MAGIC %md
-- MAGIC ### gold.vw_monthly_gmv_growth

-- COMMAND ----------

CREATE OR REPLACE VIEW olist_ecommerce.gold.vw_monthly_gmv_growth AS
WITH monthly_sales AS (
  SELECT
    d.year,
    d.month,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.price) AS gmv,
    ROUND(SUM(f.price) / COUNT(DISTINCT f.order_id), 2) AS aov
  FROM olist_ecommerce.gold.fact_order_items AS f
  INNER JOIN olist_ecommerce.gold.dim_date AS d
    ON f.purchase_date_key = d.date_key
  WHERE f.order_status = 'delivered'
  GROUP BY d.year, d.month
)
SELECT
  year,
  month,
  total_orders,
  gmv,
  aov,
  LAG(gmv) OVER (ORDER BY year, month) AS prev_month_gmv,
  ROUND(
    (gmv - LAG(gmv) OVER (ORDER BY year, month))
    / NULLIF(LAG(gmv) OVER (ORDER BY year, month), 0) * 100,
    2
  ) AS mom_growth_pct
FROM monthly_sales
ORDER BY year, month;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.vw_category_performance

-- COMMAND ----------

CREATE OR REPLACE VIEW olist_ecommerce.gold.vw_category_performance AS

WITH category_sales AS (
  SELECT
    p.product_category_name_english AS category,
    COUNT(*) AS units_sold,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.price) AS category_gmv,
    ROUND(AVG(f.price), 2) AS avg_item_price
  FROM olist_ecommerce.gold.fact_order_items AS f
  INNER JOIN olist_ecommerce.gold.dim_product AS p
    ON f.product_id = p.product_id
  WHERE f.order_status = 'delivered'
  GROUP BY p.product_category_name_english
)
SELECT
  category,
  units_sold,
  total_orders,
  category_gmv,
  avg_item_price,
  ROUND(category_gmv / SUM(category_gmv) OVER () * 100, 2) AS revenue_share_pct,
  DENSE_RANK() OVER (ORDER BY category_gmv DESC) AS revenue_rank
FROM category_sales
ORDER BY category_gmv DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.vw_late_delivery_review_impact

-- COMMAND ----------

CREATE OR REPLACE VIEW olist_ecommerce.gold.vw_late_delivery_review_impact AS
WITH order_delivery AS (
  SELECT
    order_id,
    MAX(is_late_delivery) AS is_late_delivery,
    MAX(delivery_days) AS delivery_days
  FROM olist_ecommerce.gold.fact_order_items
  WHERE order_status = 'delivered' AND is_late_delivery IS NOT NULL
  GROUP BY order_id
),
order_review AS (
  SELECT
    order_id,
    AVG(review_score) AS avg_order_review_score,
    MIN(review_score) AS min_review_score
  FROM olist_ecommerce.gold.fact_reviews
  GROUP BY order_id
)
SELECT
  d.is_late_delivery,
  COUNT(*) AS total_orders,
  ROUND(AVG(d.delivery_days), 1) AS avg_delivery_days,
  ROUND(AVG(r.avg_order_review_score), 2) AS avg_review_score,
  ROUND(AVG(CASE WHEN r.min_review_score = 1 THEN 1.0 ELSE 0.0 END) * 100, 2) AS pct_one_star
FROM order_delivery AS d
INNER JOIN order_review AS r
  ON d.order_id = r.order_id
GROUP BY d.is_late_delivery;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### gold.vw_customer_retention

-- COMMAND ----------

CREATE OR REPLACE VIEW olist_ecommerce.gold.vw_customer_retention AS
WITH customer_orders AS (
  SELECT
    c.customer_unique_id,
    COUNT(DISTINCT f.order_id) AS order_count,
    SUM(f.price) AS lifetime_spend
  FROM olist_ecommerce.gold.fact_order_items AS f
  INNER JOIN olist_ecommerce.gold.dim_customer AS c
    ON f.customer_sk = c.customer_sk
  WHERE f.order_status = 'delivered'
  GROUP BY c.customer_unique_id
),
segmented AS (
  SELECT
    CASE
      WHEN order_count > 1 THEN 'Repeat Buyer'
      ELSE 'One-Time Buyer'
    END AS buyer_segment,
    order_count,
    lifetime_spend
  FROM customer_orders
)
SELECT
  buyer_segment,
  COUNT(*) AS customer_count,
  ROUND(COUNT(*) / SUM(COUNT(*)) OVER () * 100, 2) AS pct_of_customers,
  SUM(lifetime_spend) AS total_gmv,
  ROUND(AVG(lifetime_spend), 2) AS avg_lifetime_spend
FROM segmented
GROUP BY buyer_segment;