# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "374927e5-3199-4536-ae0a-447c61bfefaa",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "7D8AFDEE-DB73-40ED-A690-5104C52668DA",
# META       "known_lakehouses": [
# META         {
# META           "id": "374927E5-3199-4536-AE0A-447C61BFEFAA"
# META         },
# META         {
# META           "id": "4B4F37C9-EC5F-4E88-BBE9-D0B5C8BDCD36"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

FROM_DATE = "2026-11-20"

# CELL ********************

import table_helper as th
import log
from functools import reduce
from pyspark.sql import DataFrame, functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

tables = [
    'lh_silver.dbo.split_code_to_token',
    'lh_silver.dbo.split_login',
    'lh_silver.dbo.split_login_error',
    'lh_silver.dbo.split_refresh_token',
    'lh_silver.dbo.split_register',
    'lh_silver.dbo.split_register_error',
    'lh_silver.dbo.split_restart_authentication',
    'lh_silver.dbo.split_send_reset_password',
    'lh_silver.dbo.split_send_verify_email',
    'lh_silver.dbo.split_send_verify_email_error',
    'lh_silver.dbo.split_update_credential',
    'lh_silver.dbo.split_update_credential_error',
    'lh_silver.dbo.split_update_password',
    'lh_silver.dbo.split_update_password_error',
    'lh_silver.dbo.split_user_info_request',
    'lh_silver.dbo.split_verify_email',
    'lh_silver.dbo.split_verify_email_error',
    'lh_silver.dbo.split_verify_profile',
]

# CELL ********************

cols = ["event_at", "bareid_event_id", "event_type",
        "application__uuid", "application__client_id", "user__uuid"]

where = F.col("event_at") >= F.to_date(F.lit(FROM_DATE))

dfs = [
    spark.table(t)
         .where(where)
         .select(*cols)
         .withColumn("source_table", F.lit(t))
    for t in tables
]

recent_entries = reduce(DataFrame.unionByName, dfs)

# CELL ********************

TARGET = "gold_all_user_and_application_events"
LOG_PATH = "lh_admin.log.03_10_gold_process_to_all_events_with_user"

log_entry = log.LogEntry(
    source_table="diverse",
    target_table=TARGET,
)

th.merge_delta(
    recent_entries,
    target=TARGET,
    keys=["event_at", "bareid_event_id", "event_type"],
    source_name="check_table",
    log=log_entry,
    date_col="event_at",
    spark=spark,
)

log.helper_init_write_log(log_entry, LOG_PATH, spark=spark)
