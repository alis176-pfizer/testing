# Databricks notebook source
# DBTITLE 1,Constants
# MAGIC %run ./constants

# COMMAND ----------

# DBTITLE 1,GitHub Connector
# MAGIC %run ./Github_connector

# COMMAND ----------

# DBTITLE 1,Load Configuration
# MAGIC %run ./Load_Config

# COMMAND ----------

# DBTITLE 1,functional utils
# MAGIC %run ./func_utils

# COMMAND ----------

# DBTITLE 1,Snowflake Connector Class for OAuth and DDL Execution
import snowflake.connector
import requests
import json
import re
from pyspark.sql import functions as F

class SnowflakeConnector:
    def __init__(self, env, df_input, migration_rfc_id=None, changed_files=[], branch_name = None):
        self.env =env
        self.migration_rfc_id = migration_rfc_id
        self.log = get_log('INFO', 'Snowflake Connector')
        self.constants = const_config[self.env]
        self.df_input = df_input
        self.migration_table = self.constants.migration_table
        self.changed_files = {}
        if branch_name is None:    
            self.branch_name=f"release/{self.migration_rfc_id}"
        elif branch_name:
            self.branch_name = branch_name
        for file in changed_files:
            temp = file.split("/")[-1]
            self.changed_files[temp]=file

    def set_params(self, snowflake_connection_parameters,):
        try:
            self.github_conn = GithubConnector(env= self.env, repo_name=self.constants.repo_name, owner_name=self.constants.owner_name, branch_name=self.branch_name, scope = self.constants.scope_name,key = self.constants.key_name)
            self.username = dbutils.secrets.get(scope=snowflake_connection_parameters['secrets_scope'],key='SNFLK_USERNAME')
            self.snowflake_account = snowflake_connection_parameters['snowflake_account']
            self.warehouse = snowflake_connection_parameters['warehouse']
            self.database  = snowflake_connection_parameters['target_database']
            self.client_id = dbutils.secrets.get(scope=snowflake_connection_parameters['secrets_scope'],key='CLIENT_ID')
            self.client_secret = dbutils.secrets.get(scope=snowflake_connection_parameters['secrets_scope'],key='CLIENT_SECRET')
            self.__cursor = None
            self.snowflake_connection_parameters = snowflake_connection_parameters
            self.snowflake_instance_id = snowflake_connection_parameters['snowflake_instance_id']
            error = self.get_cursor()
            return error
        except Exception as e:
            error = f"error at init method:{e}"
            self.log.error(error)
            return error

    def get_oauth_token(self):
        try:
            data = {
                'client_id': self.client_id ,
                'client_secret': self.client_secret,
                'username': self.username,
                'password': dbutils.secrets.get(scope=self.snowflake_connection_parameters['secrets_scope'],key='SNFLK_SECRET'),
                'grant_type': 'password',
                'scope': 'SESSION:ROLE-ANY'
            }
            headers = { 'Content-type': 'application/x-www-form-urlencoded;charset=UTF-8'}
            url = self.constants.oauth_token_url
            response = json.loads(requests.post(url, headers=headers, data=data).text)['access_token']
            del(data)
            return [response, None]
        except Exception as e:
            error = f"error at get_oauth_token:{e}"
            self.log.error(error)
            return [None, error]

    def get_cursor(self):
        try:
            self.__token, error = self.get_oauth_token()
            if error:
                return error
            connection_parameters = {
                'user': self.username,
                'account': self.snowflake_account,
                'sfUrl': f'{self.snowflake_account}.privatelink.snowflakecomputing.com',
                'authenticator': 'oauth',
                'token': self.__token,
                'warehouse': self.warehouse,
                'database': self.database,
                "role": self.constants.snowflake_role
            }
            del(self.__token)
            self.__cursor = snowflake.connector.connect(**connection_parameters).cursor()
            return None
        except Exception as e:
            error = f"error at get_cursor:{e}"
            self.log.error(error)
            return error

    def execute(self, ddl_script):
        try:
            if self.__cursor is None:
                error = "Couldn't execute due to cursor not available"
                self.log.error(error)
                return error
            else:
                statements = [s.strip() + ";" for s in re.split(r";(?=(?:[^']*'[^']*')*[^']*$)", ddl_script) if s.strip()]
                for stmt in statements:
                    self.__cursor.execute(stmt)
                    for row in self.__cursor:
                        self.log.info(f"Execution result: {row[0]}")
            return None
        except Exception as e:
            error = f"error at execute:{e}"
            self.log.error(f"*****\n{error}\n*****")
            return error

    def close(self):
        self.__cursor.close()

    def read_script(self,file_name):
        file_name = self.files_downloaded[file_name]
        self.log.info(f"Reading file {file_name}")
        with open(file_name,'r') as f:
            return f.read()

    
    
    def check_schemas(self, snowflake_instance_id, get_existing = False, df_objects = None, config = None):
        try:
            if get_existing:
                platform_config_list = config.toPandas().to_dict(orient='records')[0]
                self.set_params(platform_config_list)
            else:
                platform_config_df = spark.sql(f"""select distinct snowflake_instance_id, snowflake_account, endpoint_url, secrets_scope, warehouse from {self.constants.platform_table_view} where snowflake_instance_id = '{snowflake_instance_id}'""")
                platform_config_list = platform_config_df.toPandas().to_dict(orient='records')[0]
            if get_existing:
                distinct_schemas_df = (
                    df_objects.select(
                        F.col("target_database"),
                        F.col("target_table_schema").alias("target_schema")
                    )
                    .filter(F.col("target_schema").isNotNull())
                    .distinct()
                )
            else:
                distinct_schemas_df = (
                    self.df_input.select(
                        F.col("target_database"),
                        F.col("target_table_schema").alias("target_schema")
                    )
                    .filter(F.col("target_schema").isNotNull())
                    .unionByName(
                        self.df_input.select(
                            F.col("target_database"),
                            F.col("target_view_schema").alias("target_schema")
                        )
                        .filter(F.col("target_schema").isNotNull())
                    )
                    .distinct()
                )

            distinct_schemas = [
                {"target_database": row["target_database"], "target_schema": row["target_schema"]}
                for row in distinct_schemas_df.collect()
            ]

            not_present,present = [], []
            grouped_schemas = {}
            for row in distinct_schemas:
                db_name = row["target_database"]
                schema_name = row["target_schema"]
                grouped_schemas.setdefault(db_name, []).append(schema_name)

            for db_name, schemas in grouped_schemas.items():
                # Update database name in platform_config_list and set params
                platform_config_list["target_database"] = db_name
                platform_config_list["env"] = self.env
                self.set_params(platform_config_list)
                for schema_name in schemas:
                    self.schema_name = schema_name
                    self.database_name = db_name
                    stmt = f"""SELECT distinct SCHEMA_NAME
                                FROM {self.database_name.upper()}.INFORMATION_SCHEMA.SCHEMATA
                                WHERE upper(SCHEMA_NAME) = '{self.schema_name.upper()}'"""
                    self.__cursor.execute(stmt)
                    result = self.__cursor.fetchall()
                    if not result:
                        not_present.append({'schema_name': self.schema_name, 'database_name': self.database_name})
                    else:
                        present.append({'schema_name': self.schema_name, 'database_name': self.database_name})
            if get_existing:
                return present
            return not_present
        except Exception as e:
            error = f"error at check_schemas:{e}"
            self.log.error(error)

    def run_script(self,file_name):
        try:
            self.log.info(f"**********\nExecution started for {file_name}")
            ddl_script = self.read_script(file_name)
            error = self.execute(ddl_script)
            return error
        except Exception as e:
            error = f"error at run_script:{e}"
            self.log.error(error)
            return error

    def run_deployment(self):
        try:
            if self.df_input.count() == 0:
                self.log.info("No scripts ready to execute")
                return
            self.log.info("****")
            for connector in self.df_input.toPandas().to_dict(orient='records'):
                if not self._init_connector(connector):
                    continue
                self._deploy_all_batches(connector)
                self.close()
        except Exception as e:
            self.log.error(f"Error at main block: {e}")

    def _init_connector(self, connector):
        """Set up Snowflake connection and download GitHub files. Returns False on error."""
        self.log.info(
            f"Started deployment for environment {connector['env']}, "
            f"Region:{connector['snowflake_instance_id']}, Database: {connector['target_database']}"
        )
        error = self.set_params(connector)
        self.files_downloaded = self.github_conn.read_files_from_github(
            folder_path=f"{self.migration_rfc_id}/{connector['env']}/{connector['snowflake_instance_id']}"
        )
        if error is not None:
            self.log.error(f"Skipping the Region-{connector['snowflake_instance_id']} due to error: {error}")
            return False
        return True

    def _deploy_all_batches(self, connector):
        """Deploy schema DDL (if present) then execute all ordered batches."""
        status_prefix = ''
        if 'create_schema.sql' in self.files_downloaded:
            error = self.run_script('create_schema.sql')
            if error is None:
                status_prefix = "Schema created. "
        for order in range(1, connector['max_ord_seq'] + 1):
            self._deploy_batch(connector, order, status_prefix)
            status_prefix = ''

    def _deploy_batch(self, connector, order, status_prefix=''):
        """Execute all objects in a single ordered batch."""
        self.log.info(f"Started deployment for Batch-{order}")
        if order not in connector['ord_seq_sql_file_names']:
            self.log.error(f"Error in executing Batch-{order} as there are no files.")
            return
        for key in connector['ord_seq_sql_file_names'][order]:
            object_id, file_name = key.split("|")
            self._deploy_object(object_id, file_name, status_prefix)
            status_prefix = ''
        self.log.info(f"Completed deployment for Batch-{order}")

    def _deploy_object(self, object_id, file_name, status_prefix=''):
        """Execute one DDL file and record the outcome in the migration table."""
        key_columns = ["migration_rfc_id", "object_id", "snowflake_instance_id"]
        if file_name in self.changed_files:
            error = self.run_script(file_name)
            status_details = status_prefix + ("Script deployed to Snowflake" if error is None else error_format(error))
            migration_update_df = spark.sql(f"""
                SELECT migration_rfc_id, object_id, snowflake_instance_id, ord_seq,
                       'Completed' as execution_flag, ddl_generation_flag, ddl_generation_timestamp,
                       'Y' as ddl_execution_flag, current_timestamp() as ddl_execution_timestamp,
                       '{status_details}' as status_message, sql_file_name, 'N' as soft_delete
                FROM {self.migration_table}
                WHERE migration_rfc_id = '{self.migration_rfc_id}'
                  AND object_id = '{object_id}'
                  AND snowflake_instance_id = '{self.snowflake_instance_id}'
                  AND DELETE_FLAG = 'N'
            """)
        else:
            self.log.error(f"File {file_name} is not present in changed files from GITHUB")
            status_details = error_format(f"Script is not present in GITHUB branch-release/{self.migration_rfc_id}")
            migration_update_df = spark.sql(f"""
                SELECT migration_rfc_id, object_id, snowflake_instance_id, ord_seq,
                       execution_flag, ddl_generation_flag, ddl_generation_timestamp,
                       'N' as ddl_execution_flag, null as ddl_execution_timestamp,
                       '{status_details}' as status_message, sql_file_name, 'N' as soft_delete
                FROM {self.migration_table}
                WHERE migration_rfc_id = '{self.migration_rfc_id}'
                  AND object_id = '{object_id}'
                  AND snowflake_instance_id = '{self.snowflake_instance_id}'
                  AND DELETE_FLAG = 'N'
            """)
        scd_type2_merge(migration_update_df, self.migration_table, key_columns)
        self.log.info(f"Deployment completed for table - {file_name}")

    def run_dr_deployment(self):
        try:
            execution_objects_list = self.df_input.toPandas().to_dict(orient='records')
            self.log.info(execution_objects_list)
            if self.df_input.count()==0:
                self.log.info("No entry exist for the region")
            else:
                self.log.info("****")
                for connector in execution_objects_list:
                    error = ''
                    self.log.info(f"Started deployment for environment {self.env}, Region:{connector['snowflake_instance_id']}, Database: {connector['target_database']}")
                    error = self.set_params(connector)
                    self.files_downloaded = self.github_conn.read_files_from_github(folder_path=f"ddl_scripts/{connector['snowflake_instance_id']}")
                    self.log.info(self.files_downloaded)
                    if error is not None:
                        self.log.error(f"Skipping the Region-{connector['snowflake_instance_id']} due to error: {error}")
                        continue
                    for file_name in connector['files']:
                        self.log.info(file_name)
                        error = self.run_script(file_name)
                        if error:
                            self.log.error(f"Error in deployment for table - {file_name}: {error}")
                        self.log.info(f"Deployment completed for table - {file_name}")
                    #self.close()
        except Exception as e:
            self.log.error(f"Error at DR block: {e}")
