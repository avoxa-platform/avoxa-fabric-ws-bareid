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
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

from datetime import datetime, timezone

CONTAINER = "bareid-events"
BAREID_ENVIRONMENT = "production"  # Bei der API URL der letzte Abschnitt kann frei gewählt werden und landet dann in dem hier angesprochenen ordner.
OVERLAP = "2 hours"

BRONZE_TABLE = "bronze_bareid_events_loaded"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

PATH = f"Files/{CONTAINER}/{BAREID_ENVIRONMENT}"
LOADED_AT = datetime.now(timezone.utc)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Schaut, was die neusten Events sind, sodass nicht jedes mal versucht wird alle Events einzuladen

table_exists = spark.catalog.tableExists(BRONZE_TABLE)
watermark = None

if table_exists:
    watermark = spark.sql(f"""
        SELECT date_format(max(_received_at) - INTERVAL {OVERLAP},
                           "yyyy-MM-dd'T'HH:mm:ss") AS wm
        FROM {BRONZE_TABLE}
    """).first()["wm"]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Lese neue Dateien ein

reader = spark.read.option("wholetext", True)
if watermark:
    reader = reader.option("modifiedAfter", watermark)

j = F.col("json")

type_raw = F.trim(F.get_json_object(j, "$.type"))

new = (
    reader.text(PATH)
    .select(
        F.col("value").alias("json"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_received_at"),
    )
    .select(
        F.get_json_object(j, "$.uuid").alias("bareid_event_id"),
    
        F.when(type_raw != "", type_raw).alias("event_type"),
        F.expr("""
            timestamp_micros(
                cast(get_json_object(json, '$.timestamp.seconds') as bigint) * 1000000
                + coalesce(cast(get_json_object(json, '$.timestamp.nanos') as bigint), 0) div 1000
            )
        """).alias("event_at"),
        "json",
        F.get_json_object(j, "$").isNotNull().alias("_is_valid_json"),
        "_source_file",
        "_received_at",
        F.current_timestamp().alias("_loaded_at"),
        F.sha2(j, 256).alias("_json_hash"),
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if watermark:
    known = (spark.table(BRONZE_TABLE)
             .filter(F.col("_received_at") >= F.to_timestamp(F.lit(watermark)))
             .select("_source_file"))
    print("known:", known.count())
    new = new.join(known, "_source_file", "left_anti")

new = new.cache()
n_new = new.count()

print("new:", n_new)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if n_new > 0:
    new.write.format("delta").mode("append").saveAsTable(BRONZE_TABLE)

print(f"{n_new} neue Events geladen")
new.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
