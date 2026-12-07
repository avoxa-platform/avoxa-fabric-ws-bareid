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

from env import log, table_helper

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("""
    SELECT * FROM lh_silver.dbo.split_restart_authentication
""").limit(10))

# CELL ********************

"""
CODE_TO_TOKEN
LOGIN
LOGIN_ERROR
REFRESH_TOKEN
REGISTER
REGISTER_ERROR
RESTART_AUTHENTICATION
SEND_RESET_PASSWORD
SEND_VERIFY_EMAIL
SEND_VERIFY_EMAIL_ERROR
UPDATE_CREDENTIAL
UPDATE_CREDENTIAL_ERROR
UPDATE_PASSWORD
UPDATE_PASSWORD_ERROR
USER_INFO_REQUEST
USER_SESSION_DELETED
VERIFY_EMAIL
VERIFY_EMAIL_ERROR
VERIFY_PROFILE
"""

# CELL ********************

split_code_to_token
split_login
split_login_error
split_refresh_token
split_register
split_register_error
split_restart_authentication
split_send_reset_password
split_send_verify_email
split_send_verify_email_error
split_update_credential
split_update_credential_error
split_update_password
split_update_password_error
split_user_info_request
split_user_session_deleted
split_verify_email
split_verify_email_error
split_verify_profile

# CELL ********************

spark.sql("""
    SELECT * FROM lh.silver.dbo.split_code_token
    WHERE
""")

# CELL ********************

display(spark.sql("SHOW TABLES IN lh_silver.dbo"))
