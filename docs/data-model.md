# Gold Data Model (Star Schema)

## Dimensions

- **dim_customer**
  - customer_sk (surrogate key)
  - customer_id (business key)
  - full_name, email, country, created_at

- **dim_product**
  - product_sk
  - product_id
  - product_name, category, brand, unit_price, active

- **dim_date**
  - date_sk (yyyymmdd)
  - date, year, month, day, week_of_year, day_of_week

## Fact

- **fact_order_items** (grain: 1 row per order item)
  - order_item_sk
  - order_id (degenerate dimension)
  - line_id
  - customer_sk
  - product_sk
  - date_sk
  - order_ts
  - order_status
  - currency
  - quantity
  - unit_price
  - discount_pct, tax_pct
  - gross_total, discount_amount, tax_amount, net_total
