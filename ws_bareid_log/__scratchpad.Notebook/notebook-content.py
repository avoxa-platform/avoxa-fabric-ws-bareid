# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "de5d1c91-6cfc-4c88-83ac-4650cafed37d",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "7d8afdee-db73-40ed-a690-5104c52668da",
# META       "known_lakehouses": [
# META         {
# META           "id": "de5d1c91-6cfc-4c88-83ac-4650cafed37d"
# META         },
# META         {
# META           "id": "32dffecd-f679-4ea0-8fde-42adcca9889d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

j = F.col("json")
spark.conf.set("spark.sql.session.timeZone", "Europe/Berlin")
df = (
    spark.sql("SELECT * FROM lh_bronze.dbo.bronze_bareid_events_loaded LIMIT 1000")
        .withColumn("app_uuid",  F.get_json_object(j, "$.application.uuid"))
        .withColumn("app_name",  F.get_json_object(j, "$.application.client_id"))
        .withColumn("user_uuid", F.get_json_object(j, "$.user.uuid"))
        .withColumn("user_name", F.get_json_object(j, "$.user.username"))
        .orderBy("event_at", ascending=False)
        #.filter()
)
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("""
    SELECT response FROM json.`abfss://ws_Nutzerdaten@onelake.dfs.fabric.microsoft.com/lh_Nutzerdaten.Lakehouse/Files/bronze/piano/traffic_data/site=5858533492551576427/2026/11/30/page_1795993200.json.gz`
""")
df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

nutzerdaten = spark.sql("""
    SELECT * FROM (
        SELECT inline(response.events) FROM json.`abfss://ws_Nutzerdaten@onelake.dfs.fabric.microsoft.com/lh_Nutzerdaten.Lakehouse/Files/bronze/piano/traffic_data/site=5858533492551576427/2026/11/30/page_1795993200.json.gz`
    )
    WHERE SIZE(externalUserIds) > 0
""")
display(nutzerdaten.orderBy("time", ascending=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
