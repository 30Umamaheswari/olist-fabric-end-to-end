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

import os, shutil

export_dir = "/lakehouse/default/Files/export/gold"
os.makedirs(export_dir, exist_ok=True)

tables = ["dim_customer", "dim_seller", "dim_product", "dim_date",
          "fact_orders", "fact_sales"]

for t in tables:
    pdf = spark.table(f"gold.{t}").toPandas()
    pdf.to_csv(f"{export_dir}/{t}.csv", index=False)
    print(f"{t}: {len(pdf):,} rows")

shutil.make_archive("/lakehouse/default/Files/export/olist_gold", "zip", export_dir)
print("Zip size (MB):",
      round(os.path.getsize("/lakehouse/default/Files/export/olist_gold.zip") / 1e6, 1))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
