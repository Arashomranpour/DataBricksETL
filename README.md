# E-commerce Lakehouse on Databricks: Medallion ETL with PySpark & Delta Lake

An end-to-end data engineering project built on **Databricks**. Raw e-commerce CSV files are ingested, cleaned and modelled into a **star schema** using the **Medallion architecture** (Bronze → Silver → Gold). The Gold tables feed an **AI/BI dashboard**.

![Sales dashboard](images/dashboard.png)

---

## Tech stack

| Area | Tools |
|---|---|
| Platform | Databricks (Serverless compute, Free Edition) |
| Processing | PySpark, Spark SQL |
| Storage | Delta Lake tables, Unity Catalog Volumes |
| Governance | Unity Catalog (`ecommerce` catalog with `bronze`, `silver`, `gold` and `source_data` schemas) |
| Modelling | Star schema: 1 fact table + 3 dimension tables |
| BI | Databricks AI/BI Dashboards |

---

## Architecture

```mermaid
flowchart LR
    A["Raw CSV files<br/>/Volumes/ecommerce/source_data/raw"] --> B["BRONZE<br/>raw data + ingestion metadata"]
    B --> C["SILVER<br/>cleaned, typed, deduplicated"]
    C --> D["GOLD<br/>star schema, BI-ready"]
    D --> E["AI/BI Dashboard"]
```

| Layer | Purpose | Tables |
|---|---|---|
| **Source** | Raw CSVs in a Unity Catalog Volume | `brands`, `category`, `customers`, `date`, `order_items`, `products` |
| **Bronze** | Raw ingestion with an explicit schema, plus `_source_file` / `ingest_timestamp` columns for lineage | `bronze_brands`, `bronze_category`, `brz_products`, `brz_customers`, `brz_calendar`, `brz_order_items` |
| **Silver** | Cleaning, type casting, deduplication, standardisation | `slv_brands`, `slv_category`, `slv_products`, `slv_customers`, `slv_calendar`, `slv_order_items` |
| **Gold** | Star schema for analytics | `gld_dim_products`, `gld_dim_customers`, `gld_dim_date`, `gld_fact_order_items` |

![Unity Catalog and raw volume](images/raw_volume_and_catalog.png)

---

## Repository structure

```
DataBricksETL/
├── notebooks/
│   ├── dimensions/
│   │   ├── 01_bronze_dimensions.ipynb    # ingest brands, category, products, customers, calendar
│   │   ├── 02_silver_dimensions.ipynb    # clean and standardise all dimensions
│   │   └── 03_gold_dimensions.ipynb      # build dim_products, dim_customers, dim_date
│   └── facts/
│       ├── 01_bronze_order_items.ipynb   # ingest order line items
│       ├── 02_silver_order_items.ipynb   # clean and type the transactions
│       └── 03_gold_fact_order_items.ipynb # build the fact table with sales measures and FX
└── images/                               # dashboard and data-sample screenshots
```

**Run order:** dimensions 01 → 02 → 03, then facts 01 → 02 → 03.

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
- Delta Lake and Unity Catalog (catalogs, schemas, volumes)
- Data-quality profiling and cleaning of messy real-world data
- Dimensional modelling (fact and dimension tables, surrogate date keys)
- BI dashboarding on curated Gold tables

## How to reproduce

1. Create a catalog `ecommerce` with the schemas `source_data`, `bronze`, `silver` and `gold`.
2. Create the volume `ecommerce.source_data.raw` and upload the CSVs into folders `brands/`, `category/`, `customers/`, `date/`, `order_items/landing/` and `products/`.
3. Import the notebooks into your workspace and run them in the order above.
4. Build the dashboard on top of the `gold` tables.

> The raw data isn't included in this repo. Only screenshots of data samples are shown.
