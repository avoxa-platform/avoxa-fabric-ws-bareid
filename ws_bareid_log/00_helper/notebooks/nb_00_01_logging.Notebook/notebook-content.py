# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import uuid
from dataclasses import dataclass, field, astuple
from datetime import datetime, date, timezone
from typing import Optional
from delta.tables import DeltaTable
from pyspark.sql.types import StructType, StructField, StringType, DateType, LongType, TimestampType

def now_utc():
    return datetime.now(timezone.utc)

@dataclass
class LogEntry:
    source_table:    str
    target_table:    str
    action:          Optional[str] = None
    run_id:          str = field(default_factory=lambda: str(uuid.uuid4()))
    source_date:     Optional[date] = None
    source_version:  Optional[int] = None
    source_modified: Optional[datetime] = None
    rows_written:    Optional[int] = None
    status:          str = "SUCCESS"
    error:           Optional[str] = None
    started_at:      datetime = field(default_factory=now_utc)
    finished_at:     Optional[datetime] = None

    def fail(self, e: Exception):
        self.status = "FAILED"
        self.error = str(e)[:4000]

LOG_SCHEMA = StructType([
    StructField("run_id",          StringType()),
    StructField("source_table",    StringType()),
    StructField("source_date",     DateType()),
    StructField("source_version",  LongType()),
    StructField("source_modified", TimestampType()),
    StructField("target_table",    StringType()),
    StructField("action",          StringType()),
    StructField("rows_written",    LongType()),
    StructField("status",          StringType()),
    StructField("error",           StringType()),
    StructField("started_at",      TimestampType()),
    StructField("finished_at",     TimestampType()),
])

def helper_init_ensure_log_table(path):
    if not spark.catalog.tableExists(path):
        spark.createDataFrame([], LOG_SCHEMA).write.format("delta").saveAsTable(path)

def helper_init_write_log(entry: LogEntry, path):
    entry.finished_at = entry.finished_at or now_utc()
    row = tuple(getattr(entry, f) for f in LOG_SCHEMA.fieldNames())
    spark.createDataFrame([row], LOG_SCHEMA) \
         .write.format("delta").mode("append").saveAsTable(path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
