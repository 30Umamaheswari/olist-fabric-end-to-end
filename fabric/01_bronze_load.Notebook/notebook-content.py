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

%pip install -q kagglehub

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import kagglehub, os, shutil, glob

path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")

bronze_dir = "/lakehouse/default/Files/bronze/olist"
os.makedirs(bronze_dir, exist_ok=True)

for f in glob.glob(f"{path}/*.csv"):
    shutil.copy(f, bronze_dir)

print(sorted(os.listdir(bronze_dir)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

files = {
    "orders":        "olist_orders_dataset.csv",
    "order_items":   "olist_order_items_dataset.csv",
    "payments":      "olist_order_payments_dataset.csv",
    "reviews":       "olist_order_reviews_dataset.csv",
    "customers":     "olist_customers_dataset.csv",
    "sellers":       "olist_sellers_dataset.csv",
    "products":      "olist_products_dataset.csv",
    "geolocation":   "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

for table, fname in files.items():
    df = (spark.read
            .option("header", True)
            .option("multiLine", True)   # review comments have line breaks
            .option("escape", '"')
            .csv(f"Files/bronze/olist/{fname}")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(fname)))
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"bronze.{table}"))
    print(f"bronze.{table}: {df.count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
