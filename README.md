# E-commerce Lakehouse on Databricks: Medallion ETL with PySpark & Delta Lake

An end-to-end data engineering project built on **Databricks**. Raw e-commerce CSV files are ingested, cleaned and modelled into a **star schema** using the **Medallion architecture** (Bronze → Silver → Gold). The Gold tables feed an **AI/BI dashboard** and a **customer segmentation (RFM)** table.

**Highlights**
- **Incremental loading** with Auto Loader and Delta `MERGE` (idempotent, no duplicates on reruns)
- **Data-quality gate** that fails the job before bad data reaches the dashboard
- **Orchestrated as a Databricks Job**, defined as code with Databricks Asset Bundles (`databricks.yml`)
- **10 real data-quality issues** found and fixed in the Silver layer

![Sales dashboard](images/dashboard.png)

---

## Tech stack

| Area | Tools |
|---|---|
| Platform | Databricks (Serverless compute, Free Edition) |
| Processing | PySpark, Spark SQL |
| Storage | Delta Lake tables, Unity Catalog Volumes |
| Ingestion | Auto Loader (`cloudFiles`), Structured Streaming with `availableNow` trigger |
| Governance | Unity Catalog (`ecommerce` catalog with `bronze`, `silver`, `gold` and `source_data` schemas) |
| Modelling | Star schema: 1 fact table + 3 dimension tables, plus an RFM customer table |
| Orchestration | Databricks Jobs, Databricks Asset Bundles |
| BI | Databricks AI/BI Dashboards |

---

## Architecture

```mermaid
flowchart LR
    A["Raw CSV files<br/>/Volumes/ecommerce/source_data/raw"] -->|Auto Loader| B["BRONZE<br/>raw data + ingestion metadata"]
    B -->|clean + MERGE| C["SILVER<br/>cleaned, typed, deduplicated"]
    C -->|MERGE| D["GOLD<br/>star schema, BI-ready"]
    D --> Q{"Data quality<br/>checks"}
    Q --> E["AI/BI Dashboard"]
    Q --> F["RFM customer<br/>segments"]
```

| Layer | Purpose | Tables |
|---|---|---|
| **Source** | Raw CSVs in a Unity Catalog Volume | `brands`, `category`, `customers`, `date`, `order_items`, `products` |
| **Bronze** | Raw ingestion with an explicit schema, plus `_source_file` / `ingest_timestamp` columns for lineage | `bronze_brands`, `bronze_category`, `brz_products`, `brz_customers`, `brz_calendar`, `brz_order_items` |
| **Silver** | Cleaning, type casting, deduplication, standardisation | `slv_brands`, `slv_category`, `slv_products`, `slv_customers`, `slv_calendar`, `slv_order_items` |
| **Gold** | Star schema and analytics tables | `gld_dim_products`, `gld_dim_customers`, `gld_dim_date`, `gld_fact_order_items`, `gld_customer_rfm` |

![Unity Catalog and raw volume](images/raw_volume_and_catalog.png)

---

## Repository structure

```
DataBricksETL/
├── databricks.yml                          # Asset Bundle: the whole pipeline as one Job
├── notebooks/
│   ├── dimensions/
│   │   ├── 01_bronze_dimensions.ipynb      # ingest brands, category, products, customers, calendar
│   │   ├── 02_silver_dimensions.ipynb      # clean and standardise all dimensions
│   │   └── 03_gold_dimensions.ipynb        # build dim_products, dim_customers, dim_date
│   ├── facts/
│   │   ├── 01_bronze_order_items.ipynb     # batch: ingest order line items (exploration)
│   │   ├── 02_silver_order_items.ipynb     # batch: clean and type the transactions (exploration)
│   │   ├── 03_gold_fact_order_items.ipynb  # batch: fact table with sales measures and FX (exploration)
│   │   └── 04_incremental_order_items.ipynb # production: Auto Loader + MERGE, Bronze → Silver → Gold
│   ├── quality/
│   │   └── data_quality_checks.ipynb       # blocking and warning checks on the Gold layer
│   └── analytics/
│       └── customer_rfm_segmentation.ipynb # RFM scores and customer segments
└── images/                                 # dashboard and data-sample screenshots
```

The batch fact notebooks (01–03) show the step-by-step exploration and cleaning. Notebook 04 packs the same logic into an incremental pipeline for scheduled runs.

![Databricks workspace structure](images/workspace_structure.png)

---

## What each layer does

### Bronze: raw ingestion
- Reads CSVs with an **explicit `StructType` schema**, so there's no schema inference. Columns with dirty values (for example `"305g"` or `"22,2"`) are read as strings on purpose.
- Adds **lineage metadata** from `_metadata.file_path` and an ingestion timestamp.
- Writes Delta tables with `mergeSchema` so schema changes don't break the load.

### Silver: data quality and cleaning
Real data-quality problems found in the source and fixed:

| Issue | Fix |
|---|---|
| Category code typos (`GROCERY`, `BOOKS`, `TOYS` vs `GRCY`, `BKS`, `TOY`) | Mapping dictionary with `DataFrame.replace` |
| Units inside numbers (`305g`, `22,2`) | `regexp_replace` + cast to int/float |
| Misspelled materials (`Coton`, `Alumium`, `Ruber`) | Conditional correction with `when` |
| Negative `rating_count` | `abs()`, with nulls set to 0 |
| 300 customers with a null `customer_id` | Dropped (300,000 → 299,700 rows) |
| ~30k missing phone numbers | Filled with `"Not Available"` |
| Duplicate calendar dates (95 → 92 rows) | `dropDuplicates` on `date` |
| Mixed timestamp formats in orders | `coalesce` of two `to_timestamp` patterns |
| `quantity = "Two"`, prices with `$`, discounts with `%` | Normalised and cast to numeric types |
| Inconsistent channel values (`web`, `app`) | Mapped to `Website` / `Mobile` |

### Gold: star schema
- **`gld_dim_products`**: products enriched with brand and category names (Spark SQL CTE + joins, with `COALESCE` for missing values).
- **`gld_dim_customers`**: customers enriched with a **region** derived from a country/state mapping (India, US, UK, UAE, Australia, Canada, Singapore).
- **`gld_dim_date`**: integer `date_id` (yyyyMMdd), month name and a weekend flag.
- **`gld_fact_order_items`** (183,378 rows): calculated `gross_amount`, `discount_amount`, `net_amount` and `coupon_flag`, plus **multi-currency conversion to INR** by joining a fixed FX-rate table.

Sample of the Gold product dimension:

![Gold dim_products sample](images/gold_dim_products_sample.png)

### Incremental loading (production pipeline)
`04_incremental_order_items` replaces full reloads with incremental processing:
- **Auto Loader** reads only new files from the landing folder and tracks progress in a checkpoint stored in a Unity Catalog volume.
- Each new micro-batch goes through the Silver cleaning rules, then is **upserted with Delta `MERGE`** into Silver (key `order_id, item_seq`) and Gold (key `transaction_id, seq_no`). Reruns and corrected files never create duplicates.
- `trigger(availableNow=True)` processes everything new and then stops, so it fits a scheduled job and runs on serverless compute.
- A `full_refresh` parameter resets the checkpoints for a clean rebuild.

### Data quality gate
`data_quality_checks` runs after each load and checks:
- **Blocking checks** (they fail the job): no null keys, unique fact and dimension keys, positive quantities, and an FX rate for every currency.
- **Warning checks:** discount range, and referential integrity between the fact table and every dimension.

### Customer segmentation (RFM)
`customer_rfm_segmentation` scores every customer on **Recency, Frequency and Monetary** value (quintiles with `ntile`) and assigns segments such as *Champions*, *Loyal*, *At Risk* and *Lost*. The result, enriched with country and region, is the table `gld_customer_rfm`.

### Orchestration
`databricks.yml` defines the pipeline as one Databricks Job with task dependencies:

```mermaid
flowchart LR
    A[bronze_dimensions] --> B[silver_dimensions] --> C[gold_dimensions]
    D[incremental_order_items]
    C --> E[data_quality_checks]
    D --> E
    E --> F[customer_rfm]
```

The dimension and fact branches run in parallel, and the quality gate must pass before the RFM table is refreshed.

---

## Dashboard

Built on the Gold layer with Databricks AI/BI Dashboards:
- KPIs: total net sales, total orders, units sold
- Monthly net sales trend
- Net sales by channel, category, region and top brands
- **Day × hour heatmap** of net sales (cross-filters the whole page)

---

## Skills shown

- Medallion / lakehouse architecture on Databricks
- PySpark transformations and Spark SQL
- Incremental ingestion with Auto Loader and idempotent upserts with Delta `MERGE`
- Delta Lake and Unity Catalog (catalogs, schemas, volumes)
- Data-quality profiling, cleaning and automated quality gates
- Dimensional modelling (fact and dimension tables, surrogate date keys)
- Customer analytics (RFM segmentation with window functions)
- Orchestration as code (Databricks Jobs, Asset Bundles)
- BI dashboarding on curated Gold tables

## How to reproduce

1. Create a catalog `ecommerce` with the schemas `source_data`, `bronze`, `silver` and `gold`.
2. Create the volume `ecommerce.source_data.raw` and upload the CSVs into folders `brands/`, `category/`, `customers/`, `date/`, `order_items/landing/` and `products/`.
3. Deploy and run the job with the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/):
   ```bash
   databricks bundle deploy -t dev
   databricks bundle run ecommerce_medallion_pipeline -t dev
   ```
   Or import the notebooks and run them in this order: dimensions 01 → 02 → 03, `facts/04_incremental_order_items` (with `full_refresh = true` the first time), `quality/data_quality_checks`, then `analytics/customer_rfm_segmentation`.
4. Build the dashboard on top of the `gold` tables.

> The raw data isn't included in this repo. Only screenshots of data samples are shown.
