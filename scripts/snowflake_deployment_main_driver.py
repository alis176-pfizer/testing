# Databricks notebook source
# DBTITLE 1,Widget Inputs for deployment job
dbutils.widgets.text('target_branch','','target_branch')
dbutils.widgets.text('changed_files','','changed_files')
dbutils.widgets.text('env','','env')

# COMMAND ----------

# DBTITLE 1,Parse and Decode Deployment Widget Inputs
import base64
import json
import base64
import gzip

target_branch = dbutils.widgets.get("target_branch")
changed_files = json.loads(
    gzip.decompress(
        base64.b64decode(dbutils.widgets.get("changed_files"))
    ).decode("utf-8")
)

env = dbutils.widgets.get("env")
migration_rfc_id = target_branch.split("/")[1]
print(f"Environment:{env}")
print(f"Deployment ID:{migration_rfc_id}")
print(f"Target Branch name:{target_branch}")
print("Changed files identified:")
for file in changed_files:
	print(file)

# COMMAND ----------

# MAGIC %run ./utils/Load_Config

# COMMAND ----------

# DBTITLE 1,Load Deployment required records
config_obj = LoadConfig(env, migration_rfc_id)
df_input = config_obj.run_deployment_config()
display(df_input)

# COMMAND ----------

# MAGIC %run ./utils/snowflake_connector

# COMMAND ----------

# DBTITLE 1,code for snowflake_connector
obj = SnowflakeConnector(env,df_input,migration_rfc_id,changed_files)
obj.run_deployment()
