# Databricks notebook source
# DBTITLE 1,Widget Configuration for script generator
dbutils.widgets.text('migration_rfc_id','','migration_rfc_id')
dbutils.widgets.text('env','','env')

# COMMAND ----------

# DBTITLE 1,Retrieve Migration RFC ID and Environment Variables
migration_rfc_id = dbutils.widgets.get("migration_rfc_id")
env = dbutils.widgets.get("env")
print(f"Environment:{env}")
print(f"Deployment ID:{migration_rfc_id}")
# System-filled
FILE_PATH = "/Volumes/gpdip_control_us_east_1_dev/automation_metadata/automation_volume/GPD Insights MDM_STTM_v11.0.xlsx"
df = spark.read.format("binaryFile").load(FILE_PATH)
display(df.select("path", "modificationTime", "length"))

# COMMAND ----------

# DBTITLE 1,Validate Environment Against Allowed Values
import os

local_dir = f"file:{os.getcwd()}"
dbutils.fs.ls(local_dir)
valid_envs = {"dev", "stg", "prod"}
if env.lower() not in valid_envs:
    raise ValueError(f"Invalid environment: {env}. Allowed values are: dev, stg, prod.")

# COMMAND ----------

# MAGIC %run ./utils/Load_Config

# COMMAND ----------

# MAGIC %run ./utils/script_generator

# COMMAND ----------

# DBTITLE 1,Load DB Config
config_obj = LoadConfig(env, migration_rfc_id)
df_input = config_obj.run_script_gen_config()
display(df_input)

# COMMAND ----------

# DBTITLE 1,Code for script_generator
obj = DatabricksMetadata(migration_rfc_id, env, df_input)
obj.run()
