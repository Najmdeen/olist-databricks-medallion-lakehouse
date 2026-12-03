# Olist E-Commerce Databricks Medallion Lakehouse

End-to-end **Databricks Unity Catalog** data engineering pipeline transforming 9 raw Brazilian e-commerce CSV datasets (Olist) through **Bronze → Silver → Gold (Kimball Star Schema + SCD Type 2 + Liquid Clustering)** with automated `ASSERT_TRUE` Data Quality gates, executive Gold Analytics Views, a published AI/BI Dashboard, and an incremental Delta `MERGE INTO` SCD Type 2 upsert pattern.

## Tech Stack & Architecture Highlights

* **Platform:** Databricks Serverless SQL, Unity Catalog (`olist_ecommerce`), & Databricks AI/BI Dashboards
* **Storage Format:** Delta Lake (`USING DELTA`) with **Liquid Clustering (`CLUSTER BY`)**
* **Data Modeling:** Kimball Star Schema (5 Conformed Dimensions, 3 Separate Fact Tables) + **SCD Type 2** customer address history
* **Incremental Processing:** Production Delta `MERGE INTO` + `LEFT ANTI JOIN` SCD Type 2 upsert pattern (`06_incremental_scd2_merge.sql`)
* **Orchestration:** 5-task Databricks Workflow DAG (`olist_ecommerce_medallion_pipeline`, verified 3m 40s end-to-end Serverless run with full Unity Catalog lineage: 20 upstream / 25 downstream tables)
* **Data Quality:** Fail-loud `ASSERT_TRUE` SQL assertions for PK uniqueness, Bronze-to-Gold revenue reconciliation, and referential integrity

---

## Medallion Pipeline & Workflow DAG

```mermaid
flowchart LR
    V[(Unity Catalog Volume<br/>9 Raw Olist CSVs)] --> B[01_bronze_ingestion<br/>9 Delta Tables<br/>+ _ingested_at, _source_file]
    B --> S[02_silver_cleaning<br/>8 Delta Tables<br/>Cast, Deduplicate, Translate]
    S --> G[03_gold_star_schema<br/>5 Dims + 3 Facts<br/>SCD Type 2 + Liquid Clustering]
    G --> DQ[04_data_quality_checks<br/>3 ASSERT_TRUE Gates<br/>0 Dups · 0.00 Diff · 0 Orphans]
    DQ --> AN[05_gold_analytics_views<br/>4 Executive KPI Views<br/>GMV · Categories · SLA · Retention]
```
![workflow_pipeline](images/workflow_pipeline.png)


| Layer | Schema / Notebook | Objects | Key Responsibilities |
| :--- | :--- | ---: | :--- |
| **Bronze** | `olist_ecommerce.bronze` | 9 tables | Raw 1:1 ingestion via `read_files()`, preserving source columns + `_ingested_at` and `_source_file` |
| **Silver** | `olist_ecommerce.silver` | 8 tables | `DECIMAL(10,2)` currency casting, 5-char `LPAD` zip codes, 1M→19K geolocation deduplication, English category merge, date-level `is_late_delivery` |
| **Gold** | `olist_ecommerce.gold` | 8 tables | Kimball Star Schema (5 Dimensions including `dim_customer` SCD Type 2 + 3 Liquid-Clustered Fact tables) |
| **DQ Gate** | `04_data_quality_checks` | 3 checks | Fails job loudly if duplicates > 0, Bronze vs. Gold revenue diff != 0.00, or orphan FKs > 0 |
| **Analytics** | `05_gold_analytics_views` | 4 views | Stakeholder-ready KPIs using window functions (`LAG`, `DENSE_RANK`, `SUM OVER`) and fan-out-safe cross-fact CTEs |
| **Incremental** | `06_incremental_scd2_merge` | `MERGE INTO` | Daily incremental SCD Type 2 upsert expiring changed customer addresses and inserting new active versions without full reloads |

---

## 1. Conceptual ER Diagram

Early profiling revealed three fan-out traps: orders have up to **21 line items**, **29 split payment rows**, and **3 reviews**. Joining `order_items` directly to `order_payments` or `order_reviews` on `order_id` multiplies rows and double-counts revenue. Separating them into three Kimball fact processes sharing five conformed dimensions eliminates fan-out.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_ORDER_ITEMS : "purchase date"
    DIM_DATE ||--o{ FACT_PAYMENTS : "purchase date"
    DIM_DATE ||--o{ FACT_REVIEWS : "review creation date"

    DIM_CUSTOMER ||--o{ FACT_ORDER_ITEMS : "places (point-in-time)"
    DIM_CUSTOMER ||--o{ FACT_PAYMENTS : "pays (point-in-time)"
    DIM_CUSTOMER ||--o{ FACT_REVIEWS : "submits (point-in-time)"

    DIM_PRODUCT ||--o{ FACT_ORDER_ITEMS : "purchased in"
    DIM_SELLER ||--o{ FACT_ORDER_ITEMS : "fulfilled by"

    DIM_GEOLOCATION ||--o{ DIM_CUSTOMER : "locates zip"
    DIM_GEOLOCATION ||--o{ DIM_SELLER : "locates zip"
```

---

## 2. Logical ER Diagram (Keys, Cardinalities & SCD Type 2)

In raw Olist data, `customer_id` is 1:1 with `orders` (99,441 rows), while `customer_unique_id` identifies the 96,096 distinct buyers—**250 of whom ordered from multiple zip codes**. `dim_customer` implements **SCD Type 2** using `LAG()` to detect real address changes and `LEAD()` to stamp `effective_to`, producing **96,096 active rows + 256 historical rows**. Every fact table resolves `customer_sk` via a half-open range join (`order_purchase_timestamp >= effective_from AND < effective_to`).

```mermaid
erDiagram
    dim_customer {
        string customer_sk PK "sha2(customer_unique_id || effective_from)"
        string customer_unique_id "Business Key"
        string zip_code_prefix FK
        string city
        string state
        timestamp effective_from "SCD2 start"
        timestamp effective_to "SCD2 end (9999-12-31 if active)"
        boolean is_current "TRUE for latest address"
    }

    dim_product {
        string product_id PK
        string product_category_name
        string product_category_name_english "Merged from translation CSV"
        int product_name_length
        int product_description_length
        int product_photos_qty
        int product_weight_g
    }

    dim_seller {
        string seller_id PK
        string zip_code_prefix FK
        string city
        string state
    }

    dim_geolocation {
        string zip_code_prefix PK "19,015 unique zips (collapsed from 1,000,163)"
        double latitude "AVG(geolocation_lat)"
        double longitude "AVG(geolocation_lng)"
        string city "MODE(geolocation_city)"
        string state "MODE(geolocation_state)"
    }

    dim_date {
        int date_key PK "yyyyMMdd"
        date full_date
        int year
        int quarter
        int month
        string month_name
        string day_name
        boolean is_weekend
    }

    fact_order_items {
        string order_item_sk PK "sha2(order_id || order_item_id)"
        string order_id "Degenerate Dimension"
        int order_item_id "Degenerate Dimension"
        string customer_sk FK
        string product_id FK
        string seller_id FK
        int purchase_date_key FK
        string order_status
        decimal price "Measure"
        decimal freight_value "Measure"
        decimal total_item_value "Derived Measure"
        int delivery_days "Derived Measure"
        int delivery_delay_days "Derived Measure"
        boolean is_late_delivery "DATE > DATE flag"
    }

    fact_payments {
        string payment_sk PK "sha2(order_id || payment_sequential)"
        string order_id
        int payment_sequential
        string customer_sk FK
        int purchase_date_key FK
        string payment_type
        int payment_installments
        decimal payment_value "Measure"
    }

    fact_reviews {
        string review_sk PK "sha2(review_id || order_id)"
        string review_id
        string order_id
        string customer_sk FK
        int review_creation_date_key FK
        int review_score "Measure"
        string review_comment_title
        string review_comment_message
    }

    dim_customer ||--o{ fact_order_items : "customer_sk"
    dim_customer ||--o{ fact_payments : "customer_sk"
    dim_customer ||--o{ fact_reviews : "customer_sk"
    dim_product ||--o{ fact_order_items : "product_id"
    dim_seller ||--o{ fact_order_items : "seller_id"
    dim_date ||--o{ fact_order_items : "purchase_date_key"
    dim_date ||--o{ fact_payments : "purchase_date_key"
    dim_date ||--o{ fact_reviews : "review_creation_date_key"
    dim_geolocation ||--o{ dim_customer : "zip_code_prefix"
    dim_geolocation ||--o{ dim_seller : "zip_code_prefix"
```

---

## 3. Physical Model (Databricks Delta Lake & Data Dictionary)

### Key Physical Engineering Decisions

* **Exact Currency Precision (`DECIMAL(10, 2)`):** Prevents floating-point rounding drift in `price`, `freight_value`, `total_item_value`, and `payment_value` (casting before summing).
* **Leading-Zero Preservation (`STRING` + `LPAD(..., 5, '0')`):** Keeps Brazilian 5-digit zip prefixes (e.g., São Paulo `01001`) intact.
* **Liquid Clustering (`CLUSTER BY`) over `PARTITIONED BY`:** Avoids small-file fragmentation on ~100K-row fact tables while accelerating date, product, payment-type, and score filters.
* **Date-Level Late Delivery Logic:** Raw `order_estimated_delivery_date` values are stamped at `00:00:00`, so `is_late_delivery` compares `CAST(order_delivered_customer_date AS DATE) > CAST(order_estimated_delivery_date AS DATE)` to prevent same-day deliveries from being misclassified as late.

### Gold Schema Data Dictionary

| Table | Grain | Primary Key | SCD / Clustering | Verified Rows |
| :--- | :--- | :--- | :--- | ---: |
| `gold.fact_order_items` | 1 row per `(order_id, order_item_id)` | `order_item_sk` (`STRING`) | `CLUSTER BY (purchase_date_key, product_id)` | 112,650 |
| `gold.fact_payments` | 1 row per `(order_id, payment_sequential)` | `payment_sk` (`STRING`) | `CLUSTER BY (purchase_date_key, payment_type)` | 103,886 |
| `gold.fact_reviews` | 1 row per `(review_id, order_id)` | `review_sk` (`STRING`) | `CLUSTER BY (review_creation_date_key, review_score)` | 99,224 |
| `gold.dim_customer` | 1 row per `(customer_unique_id, effective_from)` | `customer_sk` (`STRING`) | SCD Type 2 (`96,096` active + `256` historical) | 96,352 |
| `gold.dim_product` | 1 row per `product_id` | `product_id` (`STRING`) | SCD Type 1 (English category merged; 610 nulls handled) | 32,951 |
| `gold.dim_geolocation` | 1 row per `zip_code_prefix` | `zip_code_prefix` (`STRING`) | SCD Type 1 (collapsed from 1,000,163 raw rows) | 19,015 |
| `gold.dim_seller` | 1 row per `seller_id` | `seller_id` (`STRING`) | SCD Type 1 | 3,095 |
| `gold.dim_date` | 1 row per calendar day (2016–2019) | `date_key` (`INT`) | Generated via `EXPLODE(SEQUENCE(...))` | 1,461 |

---

## 4. Data Quality & Incremental SCD Type 2 Verification

### Automated `ASSERT_TRUE` Gates (`04_data_quality_checks`)

| Check | Assertion | Result |
| :--- | :--- | :--- |
| Primary Key Uniqueness | `COUNT(*) - COUNT(DISTINCT order_item_sk) = 0` | **PASSED** (`0` duplicates) |
| Bronze-to-Gold Reconciliation | `bronze.order_items` count & `SUM(price)` equal `gold.fact_order_items` | **PASSED** (`0` row diff / `0.00` price diff) |
| Referential Integrity | `LEFT ANTI JOIN` (`fact_order_items` → `dim_product`) = 0 | **PASSED** (`0` orphans) |

### Incremental `MERGE INTO` SCD Type 2 Demo (`06_incremental_scd2_merge`)

To support daily incremental batches without full table rebuilds, `06_incremental_scd2_merge.sql` runs a 2-step Delta `MERGE INTO` + `LEFT ANTI JOIN` insert against `gold.dim_customer`. Verified test output for 1 moved customer (`0000366f3b9a7992bf8c76cfdf3221e2`) + 1 brand-new customer (`demo_new_customer_001`):

| `customer_unique_id` | `zip_code_prefix` | `city` | `state` | `effective_from` | `effective_to` | `is_current` |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `0000366f3b9a7992bf8c76cfdf3221e2` | `07787` | Cajamar | SP | `2018-05-10 10:56:27` | `2018-10-01 12:00:00` | `false` |
| `0000366f3b9a7992bf8c76cfdf3221e2` | `20040` | Rio De Janeiro | RJ | `2018-10-01 12:00:00` | `9999-12-31 23:59:59` | `true` |
| `demo_new_customer_001` | `01001` | Sao Paulo | SP | `2018-10-01 12:05:00` | `9999-12-31 23:59:59` | `true` |

---

## 5. Gold Business Analytics Views & Executive Dashboard

Four SQL views in `05_gold_analytics_views` serve a published Databricks AI/BI Dashboard covering **R$13.22M** in delivered GMV (2016–2018):
![images/executive_dashboard](images/executive_dashboard.png)



* **Peak Seasonality (`gold.vw_monthly_gmv_growth`):** Monthly GMV peaked in **November 2017 (Black Friday)** at **R$987,765.37** across **7,289 delivered orders** (**+52.37% MoM**), before stabilizing at R$838K–R$978K/month in 2018 with AOV steady between R$126 and R$145.
* **Category Concentration (`gold.vw_category_performance`):** The top 5 of 74 categories—`health_beauty` (R$1.23M, 9.33%), `watches_gifts` (R$1.17M, 8.82%), `bed_bath_table` (R$1.02M, 7.74%), `sports_leisure` (R$955K, 7.22%), and `computers_accessories` (R$889K, 6.72%)—generate **39.83%** of all delivered revenue.
* **Logistics SLA Impact (`gold.vw_late_delivery_review_impact`):** Pre-aggregating both fact tables to the `order_id` grain reveals a sharp satisfaction cliff when deliveries miss their estimate:

| Delivery SLA | Delivered Orders | Avg Delivery Days | Avg Review Score | 1-Star Review Rate |
| :--- | ---: | ---: | ---: | ---: |
| **On Time (`false`)** | 89,443 | 10.9 days | 4.29 / 5.00 | 6.65% |
| **Late (`true`)** | 6,381 | 33.8 days | 2.27 / 5.00 | 53.80% |

* **Customer Retention (`gold.vw_customer_retention`):** **97%** of delivered customers (**90,557**) are One-Time Buyers (R$137.96 avg lifetime spend), while the **3%** Repeat Buyers (**2,801**) spend **1.88× more** (R$260.05 avg lifetime spend)—highlighting post-purchase retention and late-delivery reduction as Olist's largest growth levers.

---

## Project Repository Structure

```text
olist-databricks-medallion-lakehouse/
├── images/
│   ├── workflow_pipeline.png        # 5-task Databricks Serverless Workflow run
│   └── executive_dashboard.png      # Published 4-tile Databricks AI/BI Dashboard
├── 01_bronze_ingestion.sql          # 9 Bronze Delta tables from Unity Catalog Volume
├── 02_silver_cleaning.sql           # 8 cleaned, type-cast, deduplicated Silver tables
├── 03_gold_star_schema.sql          # 5 Gold Dimensions (SCD2 dim_customer) + 3 Liquid-Clustered Facts
├── 04_data_quality_checks.sql       # 3 fail-loud ASSERT_TRUE quality gates
├── 05_gold_analytics_views.sql      # 4 executive KPI views (GMV, Categories, SLA Impact, Retention)
├── 06_incremental_scd2_merge.sql    # Incremental Delta MERGE INTO SCD Type 2 upsert demo
└── README.md                        # Architecture, Conceptual/Logical/Physical ERDs & KPI Findings
```

## Quickstart (Databricks Free Edition / Serverless SQL)

### 1. Prerequisites
- A Databricks workspace with **Unity Catalog** and **Serverless SQL** enabled (works on Databricks Free Edition).
- The 9 raw CSV files from the **Brazilian E-Commerce Public Dataset by Olist** on Kaggle.

### 2. Set Up Unity Catalog & Upload Raw CSVs
1. In Databricks Catalog Explorer, create the catalog `olist_ecommerce` with schemas `bronze`, `silver`, and `gold`.
2. Create a Unity Catalog Volume (e.g., `/Volumes/olist_ecommerce/bronze/raw_files/`) and upload all 9 Olist CSV files into it.

### 3. Import the Repo & Run the Pipeline
1. In your Databricks Workspace, add this repo via **Workspace → Create → Git folder** (`https://github.com/Najmdeen/olist-databricks-medallion-lakehouse.git`).
2. Run the SQL notebooks sequentially (or wire them into a 5-task **Databricks Workflow** on Serverless compute):
   - `01_bronze_ingestion.sql` — ingests all 9 raw CSVs into `olist_ecommerce.bronze`
   - `02_silver_cleaning.sql` — casts currency/zip types, deduplicates geolocation, and merges English categories
   - `03_gold_star_schema.sql` — builds the 5 conformed dimensions (including SCD Type 2 `dim_customer`) and 3 Liquid-Clustered fact tables
   - `04_data_quality_checks.sql` — runs the 3 fail-loud `ASSERT_TRUE` quality gates
   - `05_gold_analytics_views.sql` — creates the 4 executive KPI views powering the AI/BI Dashboard

### 4. Test Incremental SCD Type 2 Upserts (Optional)
Run `06_incremental_scd2_merge.sql` to execute the 2-step Delta `MERGE INTO` + `LEFT ANTI JOIN` batch upsert against `gold.dim_customer` without rebuilding the full table.


*Built by [Najeemdeen Lamidi](https://github.com/Najmdeen)*
