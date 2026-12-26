# Olist E-commerce Analytics on Microsoft Fabric

End-to-end analytics project on **Microsoft Fabric**: raw marketplace data is loaded into a Lakehouse, cleaned with **PySpark** through a **Bronze → Silver → Gold** medallion architecture, modelled as a **star schema**, and reported in **Power BI (Direct Lake)**. All Fabric items are version-controlled in this repo through **Fabric Git integration**.

**Business question:** *How do sales, delivery performance and logistics cost shape customer satisfaction on a Brazilian e-commerce marketplace?*

---

## Key Insights

| Area | Finding |
|---|---|
| Revenue | **R$ 13.59M** from **99,441 orders** and **96,096 unique customers** (Sep 2016 – Oct 2018) |
| Growth | Revenue grew steadily through 2017, with a **Black Friday spike in Nov 2017**, then held at about **R$ 1M per month** in 2018 |
| Geography | **São Paulo (SP)** alone brings **R$ 5.20M, about 38%** of revenue |
| Delivery | **6.8%** of delivered orders arrived after the estimated date; the late rate peaked at **about 19% in March 2018** |
| Satisfaction | On-time orders average a **4.21** review score; late orders average **2.27**, a **46% drop**. Late delivery is the strongest driver of poor reviews |
| Regions | **Alagoas (AL)** has the highest late rate (21.4%); **Roraima (RR)** has the longest average delivery time (29.3 days). Long distance alone does not mean late delivery, so the accuracy of delivery estimates matters |
| Logistics cost | Freight is **16.6% of revenue**, higher for heavy categories (bed_bath_table 19.7%) than for light, high-value ones (watches_gifts 8.3%) |
| Payments | **77%** of orders are paid by credit card and **19.9%** by boleto (bank slip) |
| Retention | Only about **3%** of customers ordered more than once |

---

## Architecture

```mermaid
flowchart LR
    A[Kaggle: Olist dataset<br/>9 CSV files] -->|kagglehub| B[Bronze<br/>Files/bronze + bronze.* tables]
    B -->|PySpark: types, cleaning, flags| C[Silver<br/>silver.* tables]
    C -->|PySpark: star schema| D[Gold<br/>2 facts + 4 dimensions]
    D -->|Direct Lake| E[Semantic model<br/>sm_olist]
    E --> F[Power BI report<br/>rpt_olist, 3 pages]
    G[(GitHub)] <-->|Fabric Git integration| B & C & D & E & F
```

| Layer | What it holds |
|---|---|
| **Bronze** | Raw CSVs in `Files/bronze/olist/` and 9 Delta tables in the `bronze` schema. All columns kept as text, with `_ingested_at` and `_source_file` columns for lineage |
| **Silver** | Typed and cleaned Delta tables in the `silver` schema |
| **Gold** | Star schema in the `gold` schema, ready for reporting |

---

## Tech Stack

Microsoft Fabric (Lakehouse with schemas, Notebooks, Semantic model, Power BI) · PySpark · Delta Lake · DAX · Direct Lake · Fabric Git integration with GitHub · Python (pandas, kagglehub)

---

## Dataset

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) on Kaggle: about 100k orders from 2016 to 2018 across 9 related tables (orders, items, payments, reviews, customers, sellers, products, geolocation, category translation). Raw data is not stored in this repo; see [data/README.md](data/README.md).

---

## Data Preparation Decisions (Silver)

| Decision | Why |
|---|---|
| Kept zip code prefixes as **text** | Converting to numbers drops leading zeros (`01310` becomes `1310`) and breaks joins |
| `is_late` = delivered **date** later than estimated **date** | The estimate has no time part (midnight), so comparing timestamps marks same-day deliveries as late. Date-level gives 6.8% instead of 8.1% |
| 8 orders marked *delivered* with no delivery date | Left `is_late` empty so they don't distort the late rate |
| Geolocation: kept only points inside Brazil's bounds, then averaged per zip prefix | 1,000,163 rows became 19,010 clean locations |
| Products: fixed the source typo `lenght` → `length`, added English category names | Readable categories; Portuguese name, then `unknown`, as fallback |
| `in_full_months` flag (Jan 2017 – Aug 2018) | Sep–Dec 2016 and Sep–Oct 2018 are incomplete months, so trend charts use the full months only |
| `customer_unique_id` for customer counts | `customer_id` is created per order, so it overcounts customers |

---

## Data Model (Gold)

![Star schema](docs/04_star_schema_model.png)

| Table | Grain | Rows |
|---|---|---|
| `fact_sales` | one row per order item | 112,650 |
| `fact_orders` | one row per order | 99,441 |
| `dim_customer` | customer (per order id) | 99,441 |
| `dim_seller` | seller | 3,095 |
| `dim_product` | product | 32,951 |
| `dim_date` | day, 2016–2018 | 1,096 |

**Why two fact tables:** delivery and review metrics belong to the order, while revenue and freight belong to the item. Keeping them separate avoids counting a 3-item order three times in the late-delivery rate. Both facts share the customer and date dimensions; there is no direct fact-to-fact relationship.

**Semantic model:** Direct Lake on the Gold tables, 6 single-direction many-to-one relationships, `dim_date` marked as the date table, and 25+ DAX measures, for example:

```DAX
Late Delivery % =
DIVIDE(
    CALCULATE(COUNTROWS(fact_orders), fact_orders[is_late] = TRUE()),
    CALCULATE(COUNTROWS(fact_orders), NOT ISBLANK(fact_orders[is_late]))
)

Customers = CALCULATE(DISTINCTCOUNT(dim_customer[customer_unique_id]), fact_orders)

Review Late = CALCULATE([Avg Review Score], fact_orders[is_late] = TRUE())
```

---

## Report

**1. Executive Overview:** KPIs, monthly revenue trend, top categories and states
![Executive Overview](docs/01_executive_overview.png)

**2. Delivery Performance:** late rate over time, review impact, slowest and latest states
![Delivery Performance](docs/02_delivery_performance.png)

**3. Products, Sellers & Payments:** category table, payment mix, top sellers
![Products, Sellers & Payments](docs/03_products_sellers_payments.png)

The full report is also available as a [PDF](docs/rpt_olist.pdf).

---

## Repository Structure

```
olist-fabric-end-to-end/
├── fabric/                          # synced from the Fabric workspace by Git integration
│   ├── 01_bronze_load.Notebook
│   ├── 02_silver_transform.Notebook
│   ├── 03_gold_star_schema.Notebook
│   ├── 05_export_gold.Notebook
│   ├── lh_olist.Lakehouse
│   ├── sm_olist.SemanticModel
│   └── rpt_olist.Report
├── notebooks/
│   └── 00_olist_first_look.ipynb    # first data exploration in Colab
├── data/
│   └── README.md                    # how to download the dataset
└── docs/                            # report screenshots, model diagram, PDF
```

---

## How to Reproduce

1. Create a Fabric workspace and a Lakehouse named `lh_olist` with **Lakehouse schemas** enabled.
2. Connect the workspace to this repo (Workspace settings → Git integration → GitHub, folder `fabric`) and update all items, or import the notebooks manually.
3. Attach `lh_olist` as the default lakehouse and run the notebooks in order: `01_bronze_load` → `02_silver_transform` → `03_gold_star_schema`.
4. Open `sm_olist` and `rpt_olist`. The report reads the Gold tables through Direct Lake, so no refresh or import is needed.

Built on a Microsoft Fabric trial capacity. Notebooks, model and report definitions are kept in this repo, and `05_export_gold` exports the Gold tables to CSV for use outside Fabric.

---

## Next Steps

- Late-delivery prediction model (classification, about 7% positive class) with MLflow tracking
- Data Factory pipeline to run the three notebooks on a schedule
- Incremental loads with Delta `MERGE`

---

## Author

**Uma Maheswari Pushparaj**
Data Analyst · Microsoft Certified: Power BI Data Analyst Associate (PL-300) and Fabric Data Engineer Associate
GitHub: [30Umamaheswari](https://github.com/30Umamaheswari)
