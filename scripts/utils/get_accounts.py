# Databricks notebook source
dbutils.widgets.text("env", "", "env")
dbutils.widgets.text("snowflake_environment", "sf_prod_dr", "snowflake_environment")

# COMMAND ----------

env = dbutils.widgets.get("env")
snowflake_environment = dbutils.widgets.get("snowflake_environment")

print(f"Environment: {env}")
print(f"Snowflake Target Environment: {snowflake_environment}")

# COMMAND ----------

# MAGIC %run ./Load_Config

# COMMAND ----------

config_obj = LoadConfig(env)
df_accounts = config_obj.get_accounts()
accounts_list = [row['snowflake_instance_id'] for row in df_accounts.collect()]
dbutils.jobs.taskValues.set(key="accounts_list", value=accounts_list)
display(df_accounts)
print("List of accounts:", accounts_list)