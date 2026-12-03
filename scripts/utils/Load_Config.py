# Databricks notebook source
# DBTITLE 1,GitHub Connector
# MAGIC %run ./Github_connector

# COMMAND ----------

# MAGIC %run ./func_utils

# COMMAND ----------

# DBTITLE 1,Constants
# MAGIC %run ./constants

# COMMAND ----------

# DBTITLE 1,Metadata Data Loading and Table Update Configuration
import pandas as pd

class LoadConfig:
    def __init__(self, env, migration_rfc_id=None):
        self.env = env
        self.constants = const_config[self.env]
        self.migration_rfc_id = migration_rfc_id
        self.catalog_name = self.constants.automation_catalog_name
        self.schema_name = self.constants.automation_schema_name
        self.platform_table = self.constants.platform_table
        self.integration_table = self.constants.integration_table
        self.object_table = self.constants.object_table
        self.migration_table = self.constants.migration_table
        self.data_type_mapping_table = self.constants.data_type_mapping_table
        self.log = get_log('INFO', 'Load Config')
  
    def set_script_gen_params(self):
        self.connector = GithubConnector(env=self.env, repo_name=self.constants.repo_name, owner_name=self.constants.owner_name, branch_name=f"feature/{self.migration_rfc_id}", scope = self.constants.scope_name,key = self.constants.key_name)
        self.file_contents = self.connector.read_files_from_github(f"{self.migration_rfc_id}/{self.env}/metadata_csv_files")
        print(self.file_contents)
  
    def set_deployment_params(self):
        self.connector = GithubConnector(env = self.env, repo_name=self.constants.repo_name, owner_name=self.constants.owner_name, branch_name=f"release/{self.migration_rfc_id}", scope = self.constants.scope_name,key = self.constants.key_name)
  
    def update_platform_table(self):
        if 'platform_config_metadata.csv' in self.file_contents:
            print("Updating platform table")
            spark.createDataFrame(pd.read_csv(self.file_contents['platform_config_metadata.csv'])).createOrReplaceTempView("df_platform")
            df_platform = spark.sql("select distinct snowflake_instance_id,snowflake_account,endpoint_url,secrets_scope,warehouse,snowflake_account_dr,endpoint_url_dr,secrets_scope_dr,soft_delete from df_platform")
            display(df_platform)
            key_columns = ["snowflake_instance_id"]
            scd_type2_merge(df_platform, self.platform_table, key_columns)

    def update_integration_table(self):
        if 'platform_integration_metadata.csv' in self.file_contents:
            print("Updating integration table")
            spark.createDataFrame(pd.read_csv(self.file_contents['platform_integration_metadata.csv'])).createOrReplaceTempView("df_integration")
            df_integration = spark.sql("select distinct snowflake_instance_id,source_catalog,catalog_integration_name,external_volume_name,catalog_integration_name_dr,external_volume_name_dr,soft_delete from df_integration")
            display(df_integration)
            key_columns = ["snowflake_instance_id","source_catalog"]
            scd_type2_merge(df_integration, self.integration_table, key_columns)

    def update_object_and_migration_table(self):
        if 'object_details_metadata.csv' in self.file_contents:
            print("Updating object and migration table")
            spark.createDataFrame(pd.read_csv(self.file_contents['object_details_metadata.csv'])).createOrReplaceTempView("df_object_details")
            df_object_details = spark.sql("select distinct md5(lower(snowflake_instance_id||'.'||source_catalog||'.'||case when source_table_name is not null then source_table_schema||'.'||source_table_name when source_table_name is null and source_hist_view_name is not null then source_view_schema||'.'||source_hist_view_name when source_table_name is null and source_hist_view_name is null and source_active_view_name is not null then source_view_schema||'.'||source_active_view_name else 'NA' end)) as object_id,source_catalog,source_table_schema,source_table_name,source_view_schema,source_hist_view_name,source_active_view_name, source_security_group_name,custom_sql, target_database, target_table_schema, target_view_schema, target_table_name, target_hist_view_name,target_active_view_name,soft_delete from df_object_details")
            display(df_object_details)
            key_columns = ["object_id"]
            scd_type2_merge(df_object_details, self.object_table, key_columns)

            df_migration_details = spark.sql("select migration_rfc_id,md5(lower(snowflake_instance_id||'.'||source_catalog||'.'||case when source_table_name is not null then source_table_schema||'.'||source_table_name when source_table_name is null and source_hist_view_name is not null then source_view_schema||'.'||source_hist_view_name when source_table_name is null and source_hist_view_name is null and source_active_view_name is not null then source_view_schema||'.'||source_active_view_name else 'NA' end)) as object_id,snowflake_instance_id,ord_seq,execution_flag,null as ddl_generation_flag,null as ddl_generation_timestamp, null as ddl_execution_flag, null as ddl_execution_timestamp,null as status_message,null as sql_file_name,soft_delete from df_object_details")
            display(df_migration_details)
            key_columns = ["migration_rfc_id","object_id","snowflake_instance_id"]
            scd_type2_merge(df_migration_details, self.migration_table, key_columns)
  
    def update_data_type_mapping_table(self):
        if 'data_type_mapping_metadata.csv' in self.file_contents:
            print("Updating data type mapping table")
            spark.createDataFrame(pd.read_csv(self.file_contents['data_type_mapping_metadata.csv'])).createOrReplaceTempView("df_data_type_mapping_metadata")
            df_data_type_mapping_metadata = spark.sql("select distinct md5(lower(snowflake_instance_id||'.'||source_catalog||'.'||source_table_schema||'.'||source_table_name)) as object_id,source_column_name,source_data_type,target_column_name,target_data_type,target_data_length,target_data_precision,soft_delete from df_data_type_mapping_metadata")
            display(df_data_type_mapping_metadata)
            key_columns = ["object_id","source_column_name"]
            scd_type2_merge(df_data_type_mapping_metadata, self.data_type_mapping_table, key_columns)

    def load_script_gen_config(self):
        df_config = spark.sql(f"""select a.migration_rfc_id,a.object_id,a.snowflake_instance_id,a.ord_seq,b.custom_sql,a.execution_flag,a.ddl_generation_flag,a.ddl_generation_timestamp,a.ddl_execution_flag,a.ddl_execution_timestamp,a.status_message,a.sql_file_name,b.source_catalog,b.source_table_schema,b.source_table_name,b.source_view_schema,b.source_hist_view_name,b.source_active_view_name,b.source_security_group_name,b.target_database,b.target_table_schema,b.target_view_schema,b.source_security_group_name,b.target_table_name,b.target_hist_view_name,b.target_active_view_name,c.catalog_integration_name,c.external_volume_name,c.catalog_integration_name_dr,c.external_volume_name_dr,d.snowflake_account,d.endpoint_url,d.secrets_scope,d.warehouse,d.snowflake_account_dr,d.endpoint_url_dr,d.secrets_scope_dr from
        (select * from {self.migration_table}_v where migration_rfc_id='{self.migration_rfc_id}' and execution_flag in ('ReadyToCreate','ReadyToDeprecate', 'RevokeAccess', 'GrantAccess'))a
        left join (select * from {self.object_table}_v)b
        on a.object_id=b.object_id
        left join (select * from {self.integration_table}_v)c
        on a.snowflake_instance_id=c.snowflake_instance_id and b.source_catalog=c.source_catalog
        left join (select * from {self.platform_table}_v)d
        on c.snowflake_instance_id=d.snowflake_instance_id
        """)
        return df_config
  
    def load_config_deployment(self):
        df_config = spark.sql(f"""select env,migration_rfc_id, snowflake_instance_id,target_database, map_from_entries(collect_list(struct(ord_seq, sql_file_names))) as ord_seq_sql_file_names, max(ord_seq) as max_ord_seq, snowflake_account, endpoint_url, secrets_scope, warehouse from (
        select '{self.env}' as env,a.migration_rfc_id, a.snowflake_instance_id, a.ord_seq,b.target_database, collect_list(a.object_id||'|'||a.sql_file_name) as sql_file_names, d.snowflake_account, d.endpoint_url, d.secrets_scope, d.warehouse, d.snowflake_account_dr, d.endpoint_url_dr, d.secrets_scope_dr
        from {self.migration_table}_v a
        left join (select * from {self.object_table}_v)b
        on a.object_id=b.object_id
        left join {self.platform_table}_v d
        on a.snowflake_instance_id = d.snowflake_instance_id
        where a.migration_rfc_id = '{self.migration_rfc_id}' and a.execution_flag in ('ReadyToCreate','ReadyToDeprecate') and a.ddl_generation_flag = 'Y'
        group by a.migration_rfc_id, a.snowflake_instance_id, b.target_database,a.ord_seq, d.snowflake_account, d.endpoint_url, d.secrets_scope, d.warehouse, d.snowflake_account_dr, d.endpoint_url_dr, d.secrets_scope_dr)
        group by env,migration_rfc_id, snowflake_instance_id,target_database, snowflake_account, endpoint_url, secrets_scope, warehouse, snowflake_account_dr, endpoint_url_dr, secrets_scope_dr
        """)
        if self.env == 'prod':
            df_config_2 = spark.sql(f"""select env,migration_rfc_id, snowflake_instance_id,target_database, map_from_entries(collect_list(struct(ord_seq, sql_file_names))) as ord_seq_sql_file_names, max(ord_seq) as max_ord_seq, snowflake_account_dr as snowflake_account, endpoint_url_dr as endpoint_url, secrets_scope_dr as secrets_scope, warehouse from (
            select 'prod_dr' as env,a.migration_rfc_id, a.snowflake_instance_id, a.ord_seq,b.target_database, collect_list(a.object_id||'|'||a.sql_file_name) as sql_file_names, d.snowflake_account, d.endpoint_url, d.secrets_scope, d.warehouse, d.snowflake_account_dr, d.endpoint_url_dr, d.secrets_scope_dr
            from {self.migration_table}_v a
            left join (select * from {self.object_table}_v)b
            on a.object_id=b.object_id
            left join {self.platform_table}_v d
            on a.snowflake_instance_id = d.snowflake_instance_id
            where a.migration_rfc_id = '{self.migration_rfc_id}' and a.execution_flag in ('ReadyToCreate','ReadyToDeprecate') and a.ddl_generation_flag = 'Y'
            group by a.migration_rfc_id, a.snowflake_instance_id, b.target_database,a.ord_seq, d.snowflake_account, d.endpoint_url, d.secrets_scope, d.warehouse, d.snowflake_account_dr, d.endpoint_url_dr, d.secrets_scope_dr)
            group by env,migration_rfc_id, snowflake_instance_id,target_database, snowflake_account, endpoint_url, secrets_scope, warehouse, snowflake_account_dr, endpoint_url_dr, secrets_scope_dr
            """)
            df_config = df_config.union(df_config_2)
        return df_config
  
    def dr_platform_details(self, snowflake_environment, snowflake_instance_id):
        if snowflake_environment == 'sf_prod_dr':
            df_input = spark.sql(f"""select 'prod_dr' as env,a.*,b.target_database,b.files from
            (select snowflake_instance_id,snowflake_account_dr as snowflake_account,secrets_scope_dr as secrets_scope,warehouse from {self.platform_table}_v where snowflake_instance_id='{snowflake_instance_id}') a
            left join
            (select snowflake_instance_id,target_database,collect_list(file_name) as files from (
            select '{snowflake_instance_id}' as snowflake_instance_id,target_database,source_catalog||'.'||source_table_schema||'.'||source_table_name||'.sql' as file_name from {self.object_table}_v where source_table_name is not null and object_id in
            (select distinct object_id from {self.migration_table}_v where snowflake_instance_id='{snowflake_instance_id}'))
            group by snowflake_instance_id,target_database) b
            on a.snowflake_instance_id=b.snowflake_instance_id""")
        elif snowflake_environment == 'sf_prod':
            df_input = spark.sql(f"""select 'prod' as env,a.*,b.target_database,b.files from
            (select snowflake_instance_id,snowflake_account,secrets_scope,warehouse from {self.platform_table}_v where snowflake_instance_id='{snowflake_instance_id}') a
            left join
            (select snowflake_instance_id,target_database,collect_list(file_name) as files from (
            select '{snowflake_instance_id}' as snowflake_instance_id,target_database,source_catalog||'.'||source_table_schema||'.'||source_table_name||'.sql' as file_name from {self.object_table}_v where source_table_name is not null and object_id in
            (select distinct object_id from {self.migration_table}_v where snowflake_instance_id='{snowflake_instance_id}'))
            group by snowflake_instance_id,target_database) b
            on a.snowflake_instance_id=b.snowflake_instance_id""")
        df_objects = spark.sql(f"""select distinct target_database,upper(target_table_schema) as target_table_schema, upper(target_table_schema)||'_DR' as target_table_schema_dr from {self.object_table}_v where target_table_schema is not null and object_id in
            (select distinct object_id from {self.migration_table}_v where snowflake_instance_id='{snowflake_instance_id}')""")
        return df_input, df_objects
    
    def get_accounts(self):
        df_accounts = spark.sql(f"""select distinct snowflake_instance_id from {self.platform_table}_v""")
        return df_accounts

    def run_script_gen_config(self):
        self.set_script_gen_params()
        if self.file_contents is not None:
            self.update_platform_table()
            self.update_integration_table()
            self.update_object_and_migration_table()
            self.update_data_type_mapping_table()
        else:
            self.log.info("No new updates are present")
        return self.load_script_gen_config()
  
    def run_deployment_config(self):
        self.set_deployment_params()
        return self.load_config_deployment()
