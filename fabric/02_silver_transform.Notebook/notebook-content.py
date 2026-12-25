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

from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS silver")

def bronze(name):
    return spark.table(f"bronze.{name}").drop("_ingested_at", "_source_file")

def save(df, name):
    (df.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"silver.{name}"))
    print(f"silver.{name}: {spark.table(f'silver.{name}').count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ts_cols = ["order_purchase_timestamp", "order_approved_at",
           "order_delivered_carrier_date", "order_delivered_customer_date",
           "order_estimated_delivery_date"]

o = bronze("orders")
for c in ts_cols:
    o = o.withColumn(c, F.to_timestamp(c))

o = (o
     .withColumn("is_delivered", F.col("order_status") == "delivered")
     .withColumn("delivery_days",
                 F.datediff("order_delivered_customer_date", "order_purchase_timestamp"))
     .withColumn("is_late",
                 F.when(F.col("order_delivered_customer_date").isNull(), None)
                  .otherwise(F.to_date("order_delivered_customer_date")
                             > F.to_date("order_estimated_delivery_date")))
     .withColumn("purchase_month", F.date_format("order_purchase_timestamp", "yyyy-MM"))
     .withColumn("in_full_months",
                 F.col("order_purchase_timestamp").between("2017-01-01", "2018-08-31 23:59:59")))
save(o, "orders")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

oi = (bronze("order_items")
      .withColumn("order_item_id", F.col("order_item_id").cast("int"))
      .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
      .withColumn("price", F.col("price").cast("double"))
      .withColumn("freight_value", F.col("freight_value").cast("double")))
save(oi, "order_items")

pay = (bronze("payments")
       .withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
       .withColumn("payment_installments", F.col("payment_installments").cast("int"))
       .withColumn("payment_value", F.col("payment_value").cast("double")))
save(pay, "payments")

rv = (bronze("reviews").dropDuplicates()
      .withColumn("review_score", F.col("review_score").cast("int"))
      .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
      .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
      .withColumn("has_comment", F.col("review_comment_message").isNotNull()))
save(rv, "reviews")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

cu = bronze("customers").withColumn("customer_city", F.initcap(F.trim("customer_city")))
save(cu, "customers")

se = bronze("sellers").withColumn("seller_city", F.initcap(F.trim("seller_city")))
save(se, "sellers")

pr = (bronze("products")
      .withColumnRenamed("product_name_lenght", "product_name_length")
      .withColumnRenamed("product_description_lenght", "product_description_length"))
for c in ["product_name_length", "product_description_length", "product_photos_qty",
          "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
    pr = pr.withColumn(c, F.col(c).cast("double"))
pr = (pr.join(bronze("category_translation"), "product_category_name", "left")
        .withColumn("category", F.coalesce("product_category_name_english",
                                           "product_category_name", F.lit("unknown"))))
save(pr, "products")

geo = (bronze("geolocation")
       .withColumn("lat", F.col("geolocation_lat").cast("double"))
       .withColumn("lng", F.col("geolocation_lng").cast("double"))
       .filter(F.col("lat").between(-34, 6) & F.col("lng").between(-74, -34))  # inside Brazil
       .groupBy("geolocation_zip_code_prefix")
       .agg(F.avg("lat").alias("lat"), F.avg("lng").alias("lng"),
            F.first("geolocation_state").alias("state")))
save(geo, "geolocation")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("""
SELECT ROUND(AVG(CAST(is_late AS INT)) * 100, 1) AS late_pct,
       SUM(CASE WHEN is_delivered AND order_delivered_customer_date IS NULL THEN 1 ELSE 0 END) AS delivered_no_date
FROM silver.orders WHERE is_delivered
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
