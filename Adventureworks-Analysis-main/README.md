# Adventureworks-Analysis

Medallion Architecture pipeline (Bronze → Silver → Gold) over AdventureWorks extracts, producing Power BI–ready reporting tables (star schema) with clean, validated dimensions and facts.


## Medallion Architecture (Diagram)

```mermaid
flowchart LR
  Source[AdventureWorks extracts] --> Bronze[Bronze\nRaw landing]
  Bronze --> Silver[Silver\nCleaned + conformed]
  Silver --> Gold[Gold\nStar schema for reporting]
```


## Datasets (1-line each)

- **customer**: Customer master (account + person/store + territory).
- **product**: Product master (identity + pricing/cost + lifecycle).
- **product_category**: Product category lookup (high-level categories).
- **sales_order_header**: Order-level transactions (dates, status, totals).
- **sales_order_detail**: Line-level transactions (qty, pricing, discounts).


## Silver Layer (Cleaning, Filtering, SCD2)

- **customer (SCD2)**: Validates keys, enforces account format, deduplicates, derives `customer_type`, versions changes over time (one active record per customer).
- **product (SCD2)**: Cleans null-literals, validates non-negative pricing/cost, standardizes attributes, deduplicates, derives `profit_margin` and `is_active`, versions attribute changes over time (one active record per product).
- **product_category**: Trims/standardizes names, filters null/blank keys, deduplicates.
- **sales_order_header**: Filters null keys/dates, validates status range, enforces non-negative amounts, deduplicates, derives channel/status labels and order-to-ship days.
- **sales_order_detail**: Filters null keys, enforces `order_qty > 0` and non-negative unit price, clamps discount to `[0,1]`, validates/recomputes line totals, deduplicates by (order, line), derives discount amount.


## Gold Layer (Power BI Star Schema)

```mermaid
erDiagram
  GOLD_FACT_SALES }o--|| GOLD_DIM_DATE : order_date_key
  GOLD_FACT_SALES }o--|| GOLD_DIM_CUSTOMER : customer_key
  GOLD_FACT_SALES }o--|| GOLD_DIM_PRODUCT : product_key
```


- **GOLD_DIM_DATE**: Date attributes for slicing (year/quarter/month/week/day, weekend flag).
- **GOLD_DIM_CUSTOMER**: Customer dimension built from Silver SCD2 output.
- **GOLD_DIM_PRODUCT**: Product dimension built from Silver SCD2 output (with category label where available).
- **GOLD_FACT_SALES**: Sales fact at order-line grain; joins to **current** dimension versions for reporting stability.



