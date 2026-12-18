# Retail Sales Lakehouse

A retail sales analytics lakehouse built with Azure Data Factory, ADLS Gen2,
Azure Databricks (PySpark), Delta Lake and Power BI. The same Bronze - Silver -
Gold logic also runs locally in pure Python so the results can be verified
without a cloud account.

Author: Dharma Cheemakurthi - GitHub: https://github.com/Deepak261220

## Architecture

1. Ingestion - Azure Data Factory copies retail order files from the source
   system into the Bronze container of ADLS Gen2, unchanged, partitioned by
   load date. ADF handles scheduling, retries and copy activity monitoring.
2. Bronze - raw CSV files in ADLS Gen2 (`abfss://bronze@<account>.dfs.core.windows.net/retail_orders/`).
3. Silver - Databricks PySpark notebook `notebooks/01_bronze_to_silver.py`
   reads Bronze, applies explicit types, trims and normalises text fields,
   deduplicates on `order_id`, and runs data quality checks (null required
   fields, valid dates, positive quantity and price,
   `quantity * unit_price = order_total`, return flag in {0, 1}). Failing rows
   are quarantined and counted, not silently dropped. Output is a Silver
   Delta table in ADLS Gen2.
4. Gold - Databricks PySpark notebook `notebooks/02_silver_to_gold.py` builds
   Gold KPI Delta tables: `kpi_summary`, `sales_by_month`, `sales_by_channel`,
   `sales_by_city` and `top_products`. The same logic is in
   `sql/gold_kpis.sql` for Databricks SQL.
5. Serving - Power BI connects to the Gold Delta tables for KPI cards, product
   and channel breakdowns and the monthly sales trend. A self-contained local
   version of that dashboard is in `dashboard.html`.

Net sales exclude returned orders throughout. Gross sales include every order.

## Data source

Synthetic sample data generated for this portfolio project - not real customer
or company data. File: `data/sample/retail_orders.csv` (200 orders, calendar
year 2025, 8 products, 5 Texas store cities, 3 channels).

Note on inventory: the sample data has no inventory, stock level or stock-out
columns, so stock-out KPIs cannot be computed from it. Units sold per product
is reported as the demand signal instead. With a real inventory feed, a Gold
table joining daily units sold to on-hand stock would flag stock-out risk.

## Schema

| Column | Type | Description |
| --- | --- | --- |
| order_id | string | Unique order identifier |
| order_date | date | Order date (yyyy-MM-dd) |
| customer_id | string | Customer identifier |
| product_id | string | Product identifier |
| product_name | string | Product name |
| quantity | int | Units in the order |
| unit_price | double | Price per unit in USD |
| order_total | double | quantity * unit_price |
| channel | string | store, online or mobile_app |
| store_city | string | Texas store city |
| is_returned | int | 1 if the order was returned, else 0 |

Silver adds `order_month` (yyyy-MM) derived from `order_date`.

## KPIs

- Gross sales, returned value and net sales
- Return rate (returned orders / total orders), overall and per product,
  channel and city
- Average order value on kept (non-returned) orders
- Units sold (net of returns)
- Top products by net sales
- Net sales by month, channel and store city
- Unique customers and unique products

## How to run locally

No dependencies - Python 3 standard library only.

```bash
cd retail-sales-lakehouse
python3 src/run_pipeline.py
```

This reads `data/sample/retail_orders.csv`, runs the Bronze - Silver cleaning
and Gold aggregations, prints the KPI summary, and writes to `output/`:

- `silver_retail_orders.csv` - cleaned Silver rows
- `gold_kpi_summary.json` - KPI summary plus all Gold tables
- `gold_sales_by_month.csv`, `gold_sales_by_channel.csv`,
  `gold_sales_by_city.csv`, `gold_top_products.csv`

Open `dashboard.html` in a browser for the KPI cards and charts.

For Azure: land the CSV in the Bronze container with ADF, then run
`notebooks/01_bronze_to_silver.py` and `notebooks/02_silver_to_gold.py` in
Databricks (set `STORAGE_ACCOUNT` first), and point Power BI at the Gold
Delta tables.

## Verified results

From an actual local run of `python3 src/run_pipeline.py` on the sample data:

- Bronze: 200 raw rows. Silver: 200 clean rows, 0 rejected - all data quality
  checks passed (0 nulls, 0 duplicate order IDs, 0 bad dates, 0 non-positive
  quantity or price, 0 order total mismatches, 0 bad return flags).
- Total orders: 200. Gross sales: $34,565.00.
- Returned orders: 23. Returned value: $4,459.40. Return rate: 11.5%.
- Net sales: $30,105.60. Average order value (net): $170.09.
- Units sold (net): 440. Unique customers: 102. Unique products: 8.
- Top product: Smart Watch - $9,399.53 net, 47 units, 24 orders,
  16.67% return rate. Next: Running Shoes $4,799.60, Coffee Maker $3,779.37.
- Highest return rates: Smart Watch and Desk Lamp, both 16.67%.
  Lowest: Wireless Headphones, 4.55%.
- Sales by channel (net): store $11,138.49 (68 orders), online $10,098.51
  (67 orders), mobile_app $8,868.60 (65 orders).
- Sales by city (net): San Antonio $10,488.69 (59 orders), Houston $6,729.15,
  Fort Worth $5,519.00, Austin $4,129.32, Dallas $3,239.44.
- Best month: 2025-06 with $4,589.30 net on 28 orders. Weakest: 2025-01 with
  $749.86 net on 8 orders.

## Project structure

```
retail-sales-lakehouse/
  README.md
  dashboard.html
  data/sample/retail_orders.csv
  src/run_pipeline.py
  notebooks/01_bronze_to_silver.py
  notebooks/02_silver_to_gold.py
  sql/gold_kpis.sql
  output/            (generated by the local run)
```
