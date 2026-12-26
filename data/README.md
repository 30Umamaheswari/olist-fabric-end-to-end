# Data

> [!NOTE]
> The raw data is **not stored** in this repository. It is downloaded by code when the Bronze notebook runs.

## Source

**Brazilian E-Commerce Public Dataset by Olist** (Kaggle)
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

- About **100k orders** placed between **September 2016 and October 2018**
- **9 CSV files** that link together through order, customer, seller and product ids
- Real commercial data from the Olist marketplace, anonymised by Olist

## How the data is loaded

The notebook `fabric/01_bronze_load.Notebook` downloads the dataset with `kagglehub` and copies the CSVs into the Lakehouse:

```python
%pip install -q kagglehub
import kagglehub

path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
```

The files land in `Files/bronze/olist/` and are also saved as Delta tables in the `bronze` schema.

## Files

| File | Rows | What it holds |
|---|---:|---|
| olist_orders_dataset.csv | 99,441 | One row per order: status, purchase, approval, carrier, delivery and estimated dates |
| olist_order_items_dataset.csv | 112,650 | Products in each order, with seller, price and freight |
| olist_order_payments_dataset.csv | 103,886 | Payment type, installments and value (an order can have several payments) |
| olist_order_reviews_dataset.csv | 99,224 | Review score (1–5), comment title and message |
| olist_customers_dataset.csv | 99,441 | Customer zip prefix, city and state (one id per order; `customer_unique_id` identifies the person) |
| olist_sellers_dataset.csv | 3,095 | Seller zip prefix, city and state |
| olist_products_dataset.csv | 32,951 | Product category, photos, weight and dimensions |
| olist_geolocation_dataset.csv | 1,000,163 | Zip prefix to latitude and longitude (many rows per zip) |
| product_category_name_translation.csv | 71 | Category names from Portuguese to English |

## Data quality notes

| Issue found | How it was handled (Silver layer) |
|---|---|
| Review comments mostly empty (title 88%, message 59%) | Kept as is; added a `has_comment` flag |
| 3% of orders have no delivery date | These are mostly orders that were never delivered; 8 orders marked *delivered* without a date get an empty `is_late` |
| 1.9% of products have no category | Filled with `unknown` |
| Column names spelt `lenght` in the source | Renamed to `length` |
| Incomplete months at the start (Sep–Dec 2016) and end (Sep–Oct 2018) | Flagged with `in_full_months`; trend charts use Jan 2017 – Aug 2018 |
| Geolocation points outside Brazil | Removed, then averaged to one point per zip prefix |

## Licence

The dataset is published by Olist on Kaggle under **CC BY-NC-SA 4.0**. Please check the Kaggle page before reusing it.
