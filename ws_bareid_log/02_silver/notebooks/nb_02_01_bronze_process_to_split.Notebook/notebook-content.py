# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4b4f37c9-ec5f-4e88-bbe9-d0b5c8bdcd36",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "7d8afdee-db73-40ed-a690-5104c52668da",
# META       "known_lakehouses": [
# META         {
# META           "id": "DE5D1C91-6CFC-4C88-83AC-4650CAFED37D"
# META         },
# META         {
# META           "id": "4B4F37C9-EC5F-4E88-BBE9-D0B5C8BDCD36"
# META         },
# META         {
# META           "id": "5A6D7C41-9BA4-4E3A-BAE6-305E38F07077"
# META         }
# META       ]
# META     },
# META     "environment": {}
# META   }
# META }

# CELL ********************

date = "2026-12-04"
past_days = 20

# CELL ********************

import os
from env import log, table_helper
import pandas as pd
from pyspark.sql import functions as F
from dataclasses import dataclass, field

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

@dataclass(frozen=True)
class Converter:
    target_table: str                                      # Tabelle im Default-Lakehouse
    mapping: dict[str, str] = field(default_factory=dict)  # JSON-Pfad (ohne "$.") -> Spaltenname

EVENT_FIELDS: dict[str, list[str]] = {
    "CODE_TO_TOKEN": [
        "application.client_id",
        "application.uuid",
        "details.client_auth_method",
        "details.code_id",
        "details.device_fingerprint",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.grant_type",
        "details.refresh_token_id",
        "details.refresh_token_provider_id",
        "details.refresh_token_type",
        "details.scope",
        "details.token_id",
        "type",
        "user.uuid",
        "user_auth.session_uuid",
        "uuid",
    ],
    "LOGIN": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.auth_type",
        "details.code_id",
        "details.consent",
        "details.context",
        "details.credential_type",
        "details.custom_required_action",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "type",
        "user.uuid",
        "user_auth.session_uuid",
        "uuid",
    ],
    "LOGIN_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.auth_type",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.reason",
        "details.redirect_uri",
        "details.restart_after_timeout",
        "error",
        "type",
        "user.uuid",
        "uuid",
    ],
    "REFRESH_TOKEN": [
        "application.client_id",
        "application.uuid",
        "details.access_token_expiration_time",
        "details.age_of_refresh_token",
        "details.client_auth_method",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.grant_type",
        "details.scope",
        "details.token_id",
        "details.updated_refresh_token_id",
        "type",
        "user.uuid",
        "user_auth.session_uuid",
        "uuid",
    ],
    "REFRESH_TOKEN_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.client_auth_method",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.grant_type",
        "details.reason",
        "error",
        "type",
        "user_auth.session_uuid",
        "uuid",
    ],
    "REGISTER": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.auth_type",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.register_method",
        "type",
        "user.uuid",
        "uuid",
    ],
    "REGISTER_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.auth_type",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.reason",
        "details.redirect_uri",
        "details.register_method",
        "details.response_mode",
        "details.response_type",
        "error",
        "type",
        "user.uuid",
        "uuid",
    ],
    "RESET_PASSWORD_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.device_useragent",
        "details.geoip_countrycode",
        "error",
        "type",
        "uuid",
    ],
    "RESTART_AUTHENTICATION": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.device_useragent",
        "details.geoip_countrycode",
        "type",
        "user.uuid",
        "uuid",
    ],
    "RESTART_AUTHENTICATION_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.redirected_to_client",
        "details.response_mode",
        "details.response_type",
        "details.restart_after_timeout",
        "error",
        "type",
        "uuid",
    ],
    "SEND_RESET_PASSWORD": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.auth_type",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "type",
        "user.uuid",
        "uuid",
    ],
    "SEND_VERIFY_EMAIL": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.custom_required_action",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "type",
        "user.uuid",
        "uuid",
    ],
    "SEND_VERIFY_EMAIL_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.reason",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "error",
        "type",
        "user.uuid",
        "uuid",
    ],
    "UPDATE_CREDENTIAL": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.credential_type",
        "details.custom_required_action",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "type",
        "user.uuid",
        "uuid",
    ],
    "UPDATE_CREDENTIAL_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.credential_type",
        "details.custom_required_action",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "error",
        "type",
        "user.uuid",
        "uuid",
    ],
    "UPDATE_PASSWORD": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.credential_type",
        "details.custom_required_action",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "type",
        "user.uuid",
        "uuid",
    ],
    "UPDATE_PASSWORD_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.credential_type",
        "details.custom_required_action",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "error",
        "type",
        "user.uuid",
        "uuid",
    ],
    "USER_INFO_REQUEST": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.signature_required",
        "type",
        "user.uuid",
        "user_auth.session_uuid",
        "uuid",
    ],
    "USER_SESSION_DELETED": [
        "details.reason",
        "type",
        "user.uuid",
        "user_auth.session_uuid",
        "uuid",
    ],
    "VERIFY_EMAIL": [
        "application.client_id",
        "application.uuid",
        "details.action",
        "details.auth_method",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "details.token_id",
        "type",
        "user.uuid",
        "uuid",
    ],
    "VERIFY_EMAIL_ERROR": [
        "application.client_id",
        "application.uuid",
        "details.action",
        "details.auth_method",
        "details.code_id",
        "details.device_useragent",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "details.token_id",
        "error",
        "type",
        "user.uuid",
        "uuid",
    ],
    "VERIFY_PROFILE": [
        "application.client_id",
        "application.uuid",
        "details.auth_method",
        "details.code_id",
        "details.device_fingerprint",
        "details.device_useragent",
        "details.fields_to_update",
        "details.geoip_countrycode",
        "details.redirect_uri",
        "details.remember_me",
        "details.response_mode",
        "details.response_type",
        "type",
        "user.uuid",
        "uuid",
    ],
}


def _col_name(path: str) -> str:
    return path.replace(".", "__")


converters: dict[str, Converter] = {
    et: Converter(
        target_table=f"05_split_{et.lower()}",
        mapping={p: _col_name(p) for p in paths},
    )
    for et, paths in EVENT_FIELDS.items()
}

# CELL ********************

def convert(df, *, converter: Converter):
    cols = []
    for path, col in converter.mapping.items():
        c = F.get_json_object(F.col("json"), f"$.{path}")
        cols.append(c.alias(col))
    return df.select(
        "bareid_event_id",
        "event_type",
        "event_at",
        "_json_hash",
        "_loaded_at",
        *cols
    )


def export_keys(df, *, event_type: str) -> str:
    """Leitet die JSON-Keys eines event_type ab und schreibt sie als xlsx nach exports."""

    EXPORT_DIR = "/lakehouse/default/Files/exports/missing_event_types/"
    os.makedirs(EXPORT_DIR, exist_ok=True)

    json_rdd = df.select("json").rdd.map(lambda r: r.json)
    schema = spark.read.json(json_rdd).schema
    keys = pd.DataFrame(
        [(event_type, path, typ) for path, typ in flatten_schema(schema)],
        columns=["event_type", "path", "type"],
    ).sort_values("path")
    target = f"{EXPORT_DIR}/{event_type}.xlsx"
    keys.to_excel(target, index=False)
    return target


base = (
    spark.read.table("lh_bronze.dbo.bronze_bareid_events_loaded")
    .where(F.col("_loaded_at") >= F.to_date(F.lit(date)))
    .cache()
)

for event_type in [r.event_type for r in base.select("event_type").distinct().collect()]:
    events_raw = base.where(F.col("event_type") == event_type)
    converter = converters.get(event_type)
    if converter is None:
        path_exported_keys = export_keys(events_raw, event_type=event_type)
        print(f"kein Converter für {event_type}, Keys exportiert nach {path_exported_keys}")
        continue
    events_flat = convert(events_raw, converter=converter)
    display(events_flat)

    table_helper.merge_delta(
        events_flat,
        target=converter.target_table,
        keys=["bareid_event_id"],
        source_name="bronze_bareid_events_loaded",
        log_path="lh_admin.log.02_05_bronze_process_to_split",
        spark=spark
    )
