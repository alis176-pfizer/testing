# Databricks notebook source
# MAGIC %run ./snowflake_connector

# COMMAND ----------

# MAGIC %run ./Github_connector

# COMMAND ----------

# MAGIC %run ./Load_Config

# COMMAND ----------

# MAGIC %run ./constants

# COMMAND ----------

# MAGIC %run ./func_utils

# COMMAND ----------

dbutils.widgets.text("env", "", "env")
dbutils.widgets.text("snowflake_instance_id", "", "snowflake_instance_id")
dbutils.widgets.text("snowflake_environment", "", "snowflake_environment")

# COMMAND ----------

env = dbutils.widgets.get("env")
dr_branch = const_config[env].dr_branch_name
snowflake_instance_id = dbutils.widgets.get("snowflake_instance_id")
snowflake_environment = dbutils.widgets.get("snowflake_environment")

print(f"Environment: {env}")
print(f"DR Branch Name: {dr_branch}")
print(f"Snowflake Instance ID: {snowflake_instance_id}")
print(f"Snowflake Target Environment: {snowflake_environment}")

# COMMAND ----------

config_obj = LoadConfig(env)
df_input, df_objects = config_obj.dr_platform_details(snowflake_environment, snowflake_instance_id)
display(df_input)
display(df_objects)

# COMMAND ----------

from collections import defaultdict

class DRHandler:
    def __init__(self, env, branch_name, df_input, df_objects, snowflake_instance_id):
        self.env = env
        self.branch_name = branch_name
        self.df_input = df_input
        self.df_objects = df_objects
        self.snowflake_instance_id = snowflake_instance_id
        self.schema_statements = defaultdict(list)
        self.alter_statements = defaultdict(list)
        self.snowflake_conn = SnowflakeConnector(env=self.env,df_input=self.df_input,branch_name=self.branch_name)
        self.log = get_log('INFO', 'Snowflake DR Handler')
        self.github_target_path_recovery = f"ddl_scripts/{self.snowflake_instance_id}"
        self.file_name = 'alter_script.sql'
        self.constants = const_config[self.env]
        self.github_conn_dr = GithubConnector(env= self.env, repo_name=self.constants.repo_name, owner_name=self.constants.owner_name, branch_name=self.constants.dr_branch_name, scope = self.constants.scope_name,key = self.constants.key_name)
        self.dr_file_check = False
        self.empty_file_content = '--None'
    
    def create_schema_alter_statements(self):
        self.log.info("********\nCreating schema and swap statements")
        self.schemas_map = {x['target_table_schema']:x['target_table_schema_dr'] for x in self.df_objects.collect()}
        data = self.snowflake_conn.check_schemas(self.snowflake_instance_id, True, df_objects, df_input)
        self.log.info(data)
        # Build db -> schemas mapping using defaultdict
        schemas_by_db = defaultdict(list)
        for x in data:
            schemas_by_db[x['database_name']].append(x['schema_name'].upper())
        # Collect df_input once and build schema swap mapping
        schemas_map = {
            row['target_table_schema']: row['target_table_schema_dr']
            for row in self.df_objects.collect()
        }

        self.log.info("Schemas mapping",schemas_map)
        # Generate ALTER SCHEMA SWAP statements
        for db, schemas in schemas_by_db.items():
            file_data = self.github_conn_dr.read_single_file_from_github(file_path=f"alter_scripts/{db}", file_name=self.file_name)
            if file_data != self.empty_file_content and file_data != None:
                self.log.info("Alter scripts are present in GitHub Repo due to DR run or file is not updated as part of DR run")
                self.alter_statements[db]=file_data.split("\n")
                self.dr_file_check = True
            else:
                self.log.info("Alter scripts are not present in GitHub Repo due to initial DR run, creating them....")
                for schema in schemas:
                    schema_stmt = f"CREATE SCHEMA IF NOT EXISTS {db}.{schemas_map[schema]};"
                    self.schema_statements[db].append(schema_stmt)
                    if not self.dr_file_check:
                        stmt = f"ALTER SCHEMA {db}.{schema} SWAP WITH {db}.{schemas_map[schema]};"
                        self.alter_statements[db].append(stmt)
        self.log.info(f"Schema creation: {str(self.schema_statements)}")
        self.log.info(f"Alter statement: {str(self.alter_statements)}")
    
    def execute_schema_alter_statements(self):
        for db in self.schema_statements:
            self.log.info(f"Starting execution of schema creation for DB:{db}")
            if not self.dr_file_check:
                for stmt in self.schema_statements[db]:
                    self.log.info(stmt)
                    self.snowflake_conn.execute(stmt)
                self.log.info(f"Finished execution of schema creation for DB:{db}")
                self.snowflake_conn.run_dr_deployment()
        for db in self.alter_statements:
            self.log.info(f"Starting execution of schema switch for DB:{db}")
            for stmt in self.alter_statements[db]:
                self.log.info(f"Executing:{stmt}")
                self.snowflake_conn.execute(stmt)
            self.log.info(f"Finished execution of schema switch for DB:{db}")
            if self.dr_file_check:
                self.github_conn_dr.write_single_file_to_github(file_path = f"alter_scripts/{db}", file_name = self.file_name, file_content=self.empty_file_content, commit_message= f"Removed Alter script for {db} after recovery execution")
                self.log.info(f"Removed Alter script for {db} after recovery execution")
            else:
                file_data = "\n".join(self.alter_statements[db])
                self.log.info(file_data)
                self.github_conn_dr.write_single_file_to_github(file_path = f"alter_scripts/{db}", file_name = self.file_name, file_content=file_data, commit_message= f"Added Alter script for {db} before recovery execution")
                self.log.info(f"Added Alter script for {db} before recovery execution")
    
    def run_switch(self):
        self.create_schema_alter_statements()
        self.execute_schema_alter_statements()     

# COMMAND ----------

obj = DRHandler(env=env, branch_name=dr_branch, df_input=df_input, df_objects=df_objects, snowflake_instance_id=snowflake_instance_id)
obj.run_switch()
