# Databricks notebook source
# DBTITLE 1,Define Development Constants and Metadata Table Paths
class Constants:
  def __init__(self, automation_catalog_name, database, snowflake_role, oauth_token_url):
    self.scope_name = "github_sf"
    self.repo_name = "gpdip-snowflake-enablement"
    self.owner_name = "pfizer-analytics"
    self.key_name = "github_pem"
    self.dr_branch_name = "dr/snowflake-recovery"
    self.snowflake_role = snowflake_role
    self.database = database
    self.oauth_token_url = oauth_token_url
    self.automation_catalog_name = automation_catalog_name
    self.automation_schema_name = "automation_metadata"
    self.platform_table = f"{self.automation_catalog_name}.{self.automation_schema_name}.platform_config_metadata"
    self.integration_table = f"{self.automation_catalog_name}.{self.automation_schema_name}.platform_integration_metadata"
    self.object_table = f"{self.automation_catalog_name}.{self.automation_schema_name}.object_mapping_metadata"
    self.migration_table = f"{self.automation_catalog_name}.{self.automation_schema_name}.migration_metadata"
    self.data_type_mapping_table = f"{self.automation_catalog_name}.{self.automation_schema_name}.data_type_mapping_metadata"
    self.grant_audit_metadata = f"{self.automation_catalog_name}.{self.automation_schema_name}.grant_audit_metadata"
    self.data_type_mapping_view = f"{self.automation_catalog_name}.{self.automation_schema_name}.data_type_mapping_metadata_v"
    self.object_table_view = f"{self.automation_catalog_name}.{self.automation_schema_name}.object_mapping_metadata_v"
    self.migration_table_view = f"{self.automation_catalog_name}.{self.automation_schema_name}.migration_metadata_v"
    self.platform_table_view = f"{self.automation_catalog_name}.{self.automation_schema_name}.platform_config_metadata_v"


# COMMAND ----------

# DBTITLE 1,Initialize Development Environment Constants Configurat ...
dev_url = "https://devfederate.pfizer.com/as/token.oauth2"
prod_url = "https://prodfederate.pfizer.com/as/token.oauth2"
const_config = {
  'dev':Constants('gpdip_control_us_east_1_dev', 'GPDIPSF_DEV', 'GPDIPSF_DOMAIN_RW_DEV', dev_url),
  'stg':Constants('gpdip_control_us_east_1_stg', 'GPDIPSF_STG', 'GPDIPSF_DOMAIN_RW_STG', prod_url),
  'prod':Constants('gpdip_control_us_east_1_prod', 'GPDIPSF_PROD', 'GPDIPSF_DOMAIN_RW_PROD', prod_url),
  'prod_dr':Constants('gpdip_control_us_east_1_prod', 'GPDIPSF_PROD', 'GPDIPSF_DOMAIN_RW_PROD', prod_url)
}

# COMMAND ----------

# DBTITLE 1,Object Mapping query
object_mapping_query = """
WITH cte AS (
                SELECT 
                    b.snowflake_instance_id,
                    MAP(
                        CASE WHEN source_table_schema IS NULL OR  source_table_name IS NULL THEN
                        'NA' ELSE
                        source_catalog || '.' || source_table_schema || '.' || source_table_name END,
                        CASE 
                            WHEN target_table_name IS NULL AND target_table_schema IS NULL THEN 
                                target_database || '.' || source_table_schema || '.' || source_table_name
                            WHEN target_table_name IS NULL AND target_table_schema IS NOT NULL THEN 
                                target_database || '.' || target_table_schema || '.' || source_table_name
                            ELSE 
                                target_database || '.' || target_table_schema || '.' || target_table_name 
                        END
                    ) AS table_name,
                    MAP(
                        CASE WHEN source_view_schema IS NULL OR source_hist_view_name IS NULL THEN
                        'NA' ELSE
                        source_catalog || '.' || source_view_schema || '.' || source_hist_view_name END,
                        CASE 
                            WHEN target_hist_view_name IS NULL AND target_view_schema IS NULL THEN 
                                target_database || '.' || source_view_schema || '.' || source_hist_view_name
                            WHEN target_hist_view_name IS NULL AND target_view_schema IS NOT NULL THEN 
                                target_database || '.' || target_view_schema || '.' || source_hist_view_name
                            ELSE 
                                target_database || '.' || target_view_schema || '.' || target_hist_view_name 
                        END
                    ) AS hist_name,
                    MAP(
                        CASE WHEN source_view_schema IS NULL OR source_active_view_name IS NULL THEN
                        'NA' ELSE
                        source_catalog || '.' || source_view_schema || '.' || source_active_view_name END,
                        CASE 
                            WHEN target_active_view_name IS NULL AND target_view_schema IS NULL THEN 
                                target_database || '.' || source_view_schema || '.' || source_active_view_name
                            WHEN target_active_view_name IS NULL AND target_view_schema IS NOT NULL THEN 
                                target_database || '.' || target_view_schema || '.' || source_active_view_name
                            ELSE 
                                target_database || '.' || target_view_schema || '.' || target_active_view_name 
                        END
                    ) AS active_name
                FROM {constants.object_table_view} a 
                LEFT JOIN {constants.migration_table_view} b
                    ON a.object_id = b.object_id
            )
            SELECT snowflake_instance_id, COLLECT_LIST(table_name) AS data
            FROM (
                SELECT snowflake_instance_id, table_name FROM cte
                UNION ALL
                SELECT snowflake_instance_id, hist_name FROM cte
                UNION ALL
                SELECT snowflake_instance_id, active_name FROM cte
            )
            GROUP BY snowflake_instance_id
"""

# COMMAND ----------

# DBTITLE 1,Object Existing Query
existing_objects_query = """
SELECT 
                object_id, 
                source_catalog || '.' || source_table_schema || '.' || source_table_name AS table_name, 
                source_catalog || '.' || source_view_schema || '.' || source_hist_view_name AS hist_view_name, 
                source_catalog || '.' || source_view_schema || '.' || source_active_view_name AS active_view_name,
                CASE 
                    WHEN target_table_name IS NULL AND target_table_schema IS NULL THEN 
                        target_database || '.' || source_table_schema || '.' || source_table_name
                    WHEN target_table_name IS NULL AND target_table_schema IS NOT NULL THEN 
                        target_database || '.' || target_table_schema || '.' || source_table_name
                    ELSE 
                        target_database || '.' || target_table_schema || '.' || target_table_name 
                END AS target_table_name,
                CASE 
                    WHEN target_hist_view_name IS NULL AND target_view_schema IS NULL THEN
                        target_database || '.' || source_view_schema || '.' || source_hist_view_name
                    WHEN target_hist_view_name IS NULL AND target_view_schema IS NOT NULL THEN
                        target_database || '.' || target_view_schema || '.' || source_hist_view_name
                    ELSE 
                        target_database || '.' || target_view_schema || '.' || target_hist_view_name 
                END AS target_hist_view_name,
                CASE 
                    WHEN target_active_view_name IS NULL AND target_view_schema IS NULL THEN
                        target_database || '.' || source_view_schema || '.' || source_hist_view_name
                    WHEN target_active_view_name IS NULL AND target_view_schema IS NOT NULL THEN
                        target_database || '.' || target_view_schema || '.' || source_hist_view_name
                    ELSE  
                        target_database || '.' || target_view_schema || '.' || target_active_view_name 
                END AS target_active_view_name
            FROM (
                SELECT object_id, source_catalog, source_table_schema, source_table_name, source_view_schema, source_hist_view_name, source_active_view_name, source_security_group_name, custom_sql, target_database, target_table_schema, target_view_schema, target_table_name, target_hist_view_name, target_active_view_name, 
                    RANK() OVER(PARTITION BY object_id ORDER BY start_dt DESC) AS row_rank 
                FROM {constants.object_table}
            )
            WHERE row_rank = 2
"""
