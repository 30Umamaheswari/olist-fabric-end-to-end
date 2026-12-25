# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "78d2f050-7ec9-4f96-974c-0fadc61e0422",
# META       "default_lakehouse_name": "lh_olist",
# META       "default_lakehouse_workspace_id": "88dcecf1-3098-4d2b-acc7-2ef77d68b3b4",
# META       "known_lakehouses": [
# META         {
# META           "id": "78d2f050-7ec9-4f96-974c-0fadc61e0422"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import functions as F, Window

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")

def s(name):
    return spark.table(f"silver.{name}")

def save(df, name):
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"gold.{name}"))
    print(f"gold.{name}: {spark.table(f'gold.{name}').count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

geo = s("geolocation").select("geolocation_zip_code_prefix", "lat", "lng")

dim_customer = s("customers").join(
    geo.withColumnRenamed("geolocation_zip_code_prefix", "customer_zip_code_prefix"),
    "customer_zip_code_prefix", "left")
save(dim_customer, "dim_customer")

dim_seller = s("sellers").join(
    geo.withColumnRenamed("geolocation_zip_code_prefix", "seller_zip_code_prefix"),
    "seller_zip_code_prefix", "left")
save(dim_seller, "dim_seller")

dim_product = s("products").select(
    "product_id", "category", "product_category_name", "product_photos_qty",
    "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm")
save(dim_product, "dim_product")

yrs = s("orders").agg(F.min(F.year("order_purchase_timestamp")).alias("a"),
                      F.max(F.year("order_purchase_timestamp")).alias("b")).first()
dim_date = (spark.sql(f"""SELECT explode(sequence(to_date('{yrs.a}-01-01'),
                          to_date('{yrs.b}-12-31'), interval 1 day)) AS date""")
    .withColumn("year", F.year("date"))
    .withColumn("quarter", F.concat(F.lit("Q"), F.quarter("date")))
    .withColumn("month_num", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMM"))
    .withColumn("year_month", F.date_format("date", "yyyy-MM"))
    .withColumn("day_name", F.date_format("date", "EEE"))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7)))
save(dim_date, "dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

o = s("orders")

w = Window.partitionBy("order_id").orderBy(F.col("review_answer_timestamp").desc())
review = (s("reviews").withColumn("rn", F.row_number().over(w)).filter("rn = 1")
          .select("order_id", "review_score", "has_comment"))

pay = s("payments").groupBy("order_id").agg(
    F.sum("payment_value").alias("payment_value"),
    F.max("payment_installments").alias("installments"),
    F.first(F.when(F.col("payment_sequential") == 1, F.col("payment_type")),
            ignorenulls=True).alias("payment_type"))

items = s("order_items").groupBy("order_id").agg(
    F.count("*").alias("item_count"),
    F.sum("price").alias("items_value"),
    F.sum("freight_value").alias("freight_value"))

fact_orders = (o.select("order_id", "customer_id", "order_status",
                        F.to_date("order_purchase_timestamp").alias("purchase_date"),
                        "is_delivered", "is_late", "delivery_days", "in_full_months")
               .join(items, "order_id", "left")
               .join(pay, "order_id", "left")
               .join(review, "order_id", "left"))
save(fact_orders, "fact_orders")

fact_sales = (s("order_items")
    .join(o.select("order_id", "customer_id", "order_status", "in_full_months",
                   F.to_date("order_purchase_timestamp").alias("purchase_date")), "order_id")
    .select("order_id", "order_item_id", "product_id", "seller_id", "customer_id",
            "purchase_date", "order_status", "in_full_months", "price", "freight_value",
            (F.col("price") + F.col("freight_value")).alias("item_total")))
save(fact_sales, "fact_sales")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT COUNT(*) AS orders,
       ROUND(SUM(items_value), 0) AS revenue,
       ROUND(AVG(CAST(is_late AS INT)) * 100, 1) AS late_pct,
       ROUND(AVG(review_score), 2) AS avg_review
FROM gold.fact_orders
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
