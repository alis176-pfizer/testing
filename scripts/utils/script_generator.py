# Databricks notebook source
# DBTITLE 1,GitHub Connector
# MAGIC %run ./Github_connector

# COMMAND ----------

# MAGIC %run ./Load_Config

# COMMAND ----------

# DBTITLE 1,Snowflake Connector
# MAGIC %run ./snowflake_connector

# COMMAND ----------

# DBTITLE 1,Constants
# MAGIC %run ./constants

# COMMAND ----------

# MAGIC %run ./func_utils

# COMMAND ----------

# DBTITLE 1,Main Script Generator
import re
import textwrap
import sys
import json

from datetime import datetime
from pyspark.sql.functions import regexp_extract
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from collections import defaultdict

class DatabricksMetadata:
    def __init__(self,migration_rfc_id, env, migration_metadata_df):
        self.env = env
        self.migration_rfc_id = migration_rfc_id
        self.constants = const_config[self.env]
        self.github_conn = GithubConnector(env=self.env, repo_name=self.constants.repo_name, owner_name=self.constants.owner_name, branch_name=f"feature/{self.migration_rfc_id}", scope = self.constants.scope_name,key = self.constants.key_name)
        self.github_conn_dr = GithubConnector(env=self.env, repo_name=self.constants.repo_name, owner_name=self.constants.owner_name, branch_name="dr/snowflake-recovery", scope = self.constants.scope_name,key = self.constants.key_name)
        self.migration_metadata_df = migration_metadata_df
        self.delimiter = "###separator###"
        self.object_id = None
        self.snowflake_instance_id = None
        self.source_catalog = None
        self.source_table_schema = None
        self.source_table_name = None
        self.source_hist_view_name = None
        self.source_active_view_name = None
        self.source_view_schema = None
        self.target_database = None
        self.target_table_schema = None
        self.target_view_schema = None
        self.target_table_name = None
        self.target_hist_view_name = None
        self.target_active_view_name = None
        self.catalog_integration_name = None
        self.external_volume_name = None
        self.view_after_where = None
        self.hist_view_after_where = None
        self.catalog_integration_name_dr = None
        self.external_volume_name_dr = None
        self.target_table_schema_dr = None
        self.custom_sql = None
        self.snowflake_account = None
        self.github_target_path_recovery = None
        self.object_mapping_dict = {}
        self.existing_objects_dict = {}
        self.source_security_group_name = []
        self.log = get_log('INFO', 'Script Generation')
        self.df_all_privileges = spark.createDataFrame([], schema="grantee STRING, table_catalog STRING, view_schema STRING, table_name STRING, privilege_type STRING, inherited_from STRING, snowflake_instance_id STRING")

        self.FUNCTION_MAP = {
            r"\bif\s*\(": "IFF(",
            r"\bifnull\s*\(": "IFFNULL(",
            r"\bnvl\s*\(": "NVL(",
            r"\bsubstring\s*\(": "SUBSTR(",
            r"\binstr\s*\(": "POSITION(",
            r"\bltrim\s*\(": "LTRIM(",
            r"\brtrim\s*\(": "RTRIM(",
            r"\bto_date\s*\(": "TO_DATE(",
            r"\bcurrent_date\s*\(": "CURRENT_DATE(",
            r"\bcurrent_timestamp\s*\(": "CURRENT_TIMESTAMP(",
            r"\bconcat_ws\s*\(": "concat(",
        }

        self.SPECIAL_FUNCTIONS = [
            (r"explode\((.*?)\)", r"LATERAL FLATTEN(input => \1)")
        ]

        self.TYPE_MAP = {
            r"\bSTRING\b": "VARCHAR",
            r"\bINT\b": "INTEGER",
            r"\bBIGINT\b": "NUMBER",
            r"\bDOUBLE\b": "FLOAT",
        }

        self.DATE_FORMAT_MAP = {
            "yyyy-MM-dd HH:mm:ss": "YYYY-MM-DD HH24:MI:SS",
            "yyyy/MM/dd HH:mm:ss": "YYYY/MM/DD HH24:MI:SS"
        }
        # Snowflake reserved keywords that cannot be used as unquoted identifiers
        self.SNOWFLAKE_RESERVED_KEYWORDS = {
            'order', 'start', 'end', 'object', 'comment', 'column', 'group',
            'table', 'select', 'from', 'where', 'join', 'on', 'and', 'or',
            'not', 'in', 'between', 'like', 'is', 'null', 'true', 'false',
            'case', 'when', 'then', 'else', 'create', 'alter', 'drop',
            'insert', 'update', 'delete', 'set', 'grant', 'revoke', 'with',
            'union', 'all', 'distinct', 'limit', 'fetch', 'offset', 'having',
            'values', 'primary', 'references', 'constraint', 'default',
            'exists', 'cross', 'full', 'inner', 'outer', 'left', 'right',
            'natural', 'using', 'lateral', 'pivot', 'unpivot', 'connect',
            'prior', 'level', 'rownum', 'increment', 'identity', 'merge',
            'copy', 'trigger', 'procedure', 'function', 'view', 'schema',
            'database', 'account', 'user', 'role', 'warehouse', 'stage',
            'file', 'format', 'pipe', 'stream', 'task', 'sequence', 'share',
            'policy', 'tag', 'session', 'transaction', 'commit', 'rollback',
            'begin', 'declare', 'return', 'call', 'execute', 'replace',
            'any', 'some', 'both', 'date', 'time', 'timestamp', 'interval',
            'localtime', 'localtimestamp', 'organization', 'connection',
            'type', 'value', 'result', 'row', 'rows', 'range', 'preceding',
            'following', 'current', 'partition', 'over', 'window', 'qualify',
            'sample', 'tablesample', 'for', 'ilike'
        }    
    
    def convert_quotes(self, sql):
        return re.sub(r'"([^"]*)"', r"'\1'", sql)

    def convert_date_formats(self, sql):
        for dbx_fmt, snow_fmt in self.DATE_FORMAT_MAP.items():
            sql = sql.replace(dbx_fmt, snow_fmt)
        
        sql = re.sub(
        r"COALESCE\s*\(\s*`?(\w+)`?\s*,\s*cast\s*\(\s*'([^']+)'\s+as\s+timestamp\s*\)\s*\)\s+as\s+(\w+)",
        r"COALESCE(\1, TIMESTAMP '\2') AS \3",
        sql,
        flags=re.IGNORECASE
        )
        return sql

    def apply_function_mapping(self, sql):
        for pattern, repl in self.FUNCTION_MAP.items():
            sql = re.sub(pattern, repl, sql, flags=re.IGNORECASE)
        return sql

    def apply_special_functions(self, sql):
        for pattern, repl in self.SPECIAL_FUNCTIONS:
            sql = re.sub(pattern, repl, sql, flags=re.IGNORECASE)
        return sql

    def convert_types(self, sql):
        for pattern, repl in self.TYPE_MAP.items():
            sql = re.sub(pattern, repl, sql, flags=re.IGNORECASE)
        return sql
    
    def extract_alias(self, text, start):
        """Extract alias after 'AS '"""
        i = start
        while i < len(text) and text[i].isspace():
            i += 1

        if text[i:i+2].lower() != "as":
            return None, 0

        i += 2
        while i < len(text) and text[i].isspace():
            i += 1

        alias_start = i
        while i < len(text) and (text[i].isalnum() or text[i] == "_"):
            i += 1

        return text[alias_start:i], i - start

    def process_cast(self, text, index):
        """Process a CAST(...) expression starting at index"""
        i = index + 5  # skip 'cast('
        depth = 1
        start = i

        # Find matching closing parenthesis
        while i < len(text) and depth > 0:
            if text[i] == "(":
                depth += 1
            elif text[i] == ")":
                depth -= 1
            i += 1

        if depth != 0:
            return None, index  # malformed

        inner = text[start:i-1]

        # Split into expression + datatype
        parts = inner.lower().rsplit(" as ", 1)
        if len(parts) != 2:
            return None, index

        expr = inner[:len(parts[0])].strip()

        # Find alias after CAST(...)
        alias, consumed = self.extract_alias(text, i)
        if not alias:
            return expr, i

        return f"{expr} as {alias}", i + consumed

    def convert_cast(self, sql: str) -> str:
        try:
            result = []
            i = 0

            while i < len(sql):
                if sql[i:i+5].lower() == "cast(":
                    replacement, new_pos = self.process_cast(sql, i)
                    if replacement:
                        result.append(replacement)
                        i = new_pos
                        continue

                result.append(sql[i])
                i += 1

            return "".join(result)
        except Exception as e:
            raise RuntimeError(f"Failed to convert casting fucntion : {e}")


    def convert_date_add(self, sql):
        """Convert date_add(col, 5) into dateadd(day, 5, col)."""
        return re.sub(
            r"date_add\s*\(\s*(\w+)\s*,\s*(\d+)\s*\)",
            r"dateadd(day, \2, \1)",
            sql,
            flags=re.IGNORECASE
        )

    def replace_catalog_schema(self, sql):
        try:
            pattern = r"\b(\w+)\.(\w+)\.(\w+)\b"
            sql = re.sub(pattern, self.replace_match, sql)
            return sql
        except Exception as e:
            raise RuntimeError(f"Catalog schema replacement failed: {e}")

    
    def replace_match(self, match):
        value = None
        for mapping in self.object_mapping_dict.get(self.snowflake_instance_id, []):
            for key in mapping.keys():
                if match.group(0).lower() == key.lower():
                    value = mapping[key]
                    break
            if value is not None:
                break
        if value is None:
            raise RuntimeError(f"No mapping found for {match.group(0)}")
        return value
    
    def replace_catalog(self, sql):
        sql = re.sub(self.target_database, "{target_database}", sql, flags=re.IGNORECASE)
        return sql
    
    def replace_end_dt(self, sql):
        pattern = (
                r'((?:\w+\.)*\w+)\s*=\s*to_date\(\s*[\'"]'
                r'(\d{4}-\d{2}-\d{2})\s+00:00:00'
                r'[\'"]\s*,\s*[\'"]yyyy-MM-dd HH:mm:ss[\'"]\s*\)'
            )
        replacement = (
            r"TO_DATE(CONVERT_TIMEZONE('UTC', \1)) = DATE '\2'"
        )
        sql = re.sub(pattern, replacement, sql, flags=re.IGNORECASE)
        
        pattern2 = (
                    r"(?i)("
                    r"end_dt\s*=\s*to_date\s*\(\s*['\"]2099/12/31\s+00:00:00['\"]\s*,\s*['\"]YYYY/MM/DD\s+HH24:MI:SS['\"]\s*\)"
                    r"|end_dt\s*=\s*to_timestamp\s*\(\s*['\"]2099/12/31\s+00:00:00['\"]\s*,\s*['\"](?:[Yy]{4}/[Mm]{2}/[Dd]{2}\s+(?:HH:mm:ss|HH24:MI:SS))['\"]\s*\)"
                    r"|end_dt\s*like\s*['\"]2099-12-31%['\"]"
                    r"|end_dt\s*like\s*['\"]2099%['\"]"
                    r"|end_dt\s*=\s*['\"]2099-12-31['\"]"
                    r"|end_dt\s*=\s*['\"]2099-12-31\s+00:00:00['\"]"
                    r")"
                )

        sql = re.sub(
            pattern2,
            "TO_DATE(CONVERT_TIMEZONE('UTC', end_dt)) = DATE '2099-12-31'",
            sql, flags=re.IGNORECASE
            )
        return sql
    
    def check_table_exists(self, catalog, schema, table):
        query = f"""
            SHOW TABLES IN {catalog}.{schema}
        """
        df = spark.sql(query)
        return df.filter(F.col("tableName") == table).count() > 0

    def check_view_exists(self, catalog, schema, view):
        view_exists = spark.catalog.tableExists(f"{catalog}.{schema}.{view}")
        return view_exists

    def check_iceberg_enables(self, catalog_name, schema_name, table_name):
        full_table_name = f"{catalog_name}.{schema_name}.{table_name}"
        type_row = spark.sql(f"""
            SELECT table_type
            FROM {catalog_name}.information_schema.tables
            WHERE table_schema = '{schema_name.lower()}'
              AND table_name   = '{table_name.lower()}'
        """).first()
        table_type = type_row["table_type"] if type_row else ""

        if table_type == "STREAMING_TABLE":
            # Streaming Tables are assumed to have Iceberg enabled; skip the property check.
            self.log.info("Skipping the iceberg check since it's a Streaming Table")
            return True

        # Regular tables: use SHOW TBLPROPERTIES to check Iceberg enablement.
        props_df = spark.sql(f"SHOW TBLPROPERTIES {full_table_name}")
        props = {row["key"]: row["value"] for row in props_df.collect()}

        enabled_formats = props.get("delta.universalFormat.enabledFormats", "")
        iceberg_compat_v2 = props.get("delta.enableIcebergCompatV2") == "true"
        iceberg_compat_location = "delta.universalFormat.compatibility.location" in props

        iceberg_enabled = iceberg_compat_v2 or "iceberg" in enabled_formats.lower() or iceberg_compat_location
        return iceberg_enabled

    # Fills null target columns with corresponding source columns for migration metadata
    def null_transform(self, migration_metadata):
        migration_metadata = migration_metadata.withColumns({
            "target_table_name": F.coalesce(F.col("target_table_name"), F.col("source_table_name")),
            "target_table_schema": F.coalesce(F.col("target_table_schema"), F.col("source_table_schema")),
            "target_active_view_name": F.coalesce(F.col("target_active_view_name"), F.col("source_active_view_name")),
            "target_view_schema": F.coalesce(F.col("target_view_schema"), F.col("source_view_schema")),
            "target_hist_view_name": F.coalesce(F.col("target_hist_view_name"), F.col("source_hist_view_name"))
        })
        return migration_metadata

    # Retrieves object mapping dictionary from the object_mapping_query result
    def object_mapping(self):
        df_object_mapping = spark.sql(object_mapping_query.format(constants=self.constants))
        object_mapping_dict = {row["snowflake_instance_id"]: row["data"] for row in df_object_mapping.collect()}
        return object_mapping_dict
    
    # Retrieves a dictionary of existing objects with their associated names for table and views
    def existing_objects(self):
        
        df_object_temp = spark.sql(existing_objects_query.format(constants=self.constants))   
        existing_objects_dict = {
            row["object_id"]: {
                "table_name": row["table_name"],
                "hist_view_name": row["hist_view_name"],
                "active_view_name": row["active_view_name"],
                "target_table_name": row["target_table_name"],
                "target_hist_view_name": row["target_hist_view_name"],
                "target_active_view_name": row["target_active_view_name"]
            }
            for row in df_object_temp.collect()
        }
        return existing_objects_dict
    
    def pre_condition_check(self):
        """
        Checks the existence of source table, history view, active view, and verifies if the table is enabled for Iceberg.Returns an error message string if any check fails, otherwise returns None.
        """
        try:
            if not any([
                self.source_table_name,
                self.source_hist_view_name,
                self.source_active_view_name
            ]):
                return "Source table, history view, and active view are all None. Please provide at least one of them."

            if self.source_table_name and self.source_table_schema:
                error = self._check_table_conditions()
                if error:
                    return error

            if (
                self.source_hist_view_name
                and self.source_view_schema
                and not self.check_view_exists(
                    self.source_catalog,
                    self.source_view_schema,
                    self.source_hist_view_name
                )):
                return f"{self.source_catalog}.{self.source_view_schema}.{self.source_hist_view_name} history view doesn't exist"

            if (
                self.source_active_view_name
                and self.source_view_schema
                and not self.check_view_exists(
                    self.source_catalog,
                    self.source_view_schema,
                    self.source_active_view_name
                )
            ):
                return f"{self.source_catalog}.{self.source_view_schema}.{self.source_active_view_name} view doesn't exist"

            return None

        except Exception as e:
            raise RuntimeError(f"Error in pre-condition check: {str(e)}")


    def _check_table_conditions(self):
        """Helper to reduce complexity in main function"""
        if not self.check_table_exists(
            self.source_catalog,
            self.source_table_schema,
            self.source_table_name
        ):
            return f"{self.source_catalog}.{self.source_table_schema}.{self.source_table_name} table doesn't exist"

        if not self.check_iceberg_enables(
            self.source_catalog,
            self.source_table_schema,
            self.source_table_name
        ):
            return f"{self.source_catalog}.{self.source_table_schema}.{self.source_table_name} table is not enabled for Iceberg"

        return None
    
    # Retrieves the column names and their ordinal positions for a given view from the information schema
    def get_view_columns(self, view_name, view_schema_name):
        try:
            view_column_query = f"""
                SELECT column_name, ordinal_position FROM system.information_schema.columns
                WHERE (table_schema) = '{view_schema_name.lower()}'
                AND (table_name) = '{view_name.lower()}'
                AND (table_catalog) = '{self.source_catalog.lower()}'
            """
            df_view_columns = spark.sql(view_column_query)
        except Exception as e:
            raise RuntimeError(f"Error getting the View columns: {str(e)}")
        return df_view_columns

    # Retrieves the view definition for a given view from the information schema
    def get_view_details(self, view_name, view_schema_name):
        try:
            view_query = f"""
                    SELECT '{self.object_id}' as object_id,view_definition
                    FROM system.information_schema.views
                    WHERE (table_schema) = '{view_schema_name.lower()}'
                    AND (table_name) = '{view_name.lower()}'
                    AND (table_catalog) = '{self.source_catalog.lower()}'
                """

            df_view = spark.sql(view_query)
            view_defintion = df_view.select("view_definition").first()[0]
        except Exception as e:
            raise RuntimeError(f"Error getting the View details: {str(e)}")
        return view_defintion
    
    # Maps columns from a source view to target data types and formats for DDL generation.
    # Joins view columns with data type mapping, applies type conversions, truncations, and formatting as needed.
    # Returns a formatted SELECT expression string for use in view DDL.
    def build_expr(self, row):
        col_name = row['column_name']
        type_base = row['target_data_type'].split('(')[0].strip().upper() if row['target_data_type'] else None
        data_length = int(float(row['target_data_length'])) if row['target_data_length'] is not None else None
        data_precision = int(float(row['target_data_precision'])) if row['target_data_precision'] is not None else None

        if type_base == 'VARCHAR' and data_length:
            return f"LEFT({col_name},{data_length})::VARCHAR({data_length}) AS {col_name}"
        if type_base == 'TIMESTAMP_TZ':
            return f"CONVERT_TIMEZONE('UTC', {col_name})::TIMESTAMP_TZ AS {col_name}"
        if type_base and data_length and data_precision:
            return f"{col_name}::{type_base}({data_length},{data_precision}) AS {col_name}"
        if type_base and data_length:
            return f"{col_name}::{type_base}({data_length}) AS {col_name}"
        if type_base:
            return f"{col_name}::{type_base} AS {col_name}"
        return f"{col_name}"
    
    def _build_column_expr(self, row):
        """Build a single column expression for view DDL from a mapping row."""
        col_name = row['column_name']
        type_base = row['target_data_type'].split('(')[0].strip().upper() if row['target_data_type'] else None
        data_length = int(float(row['target_data_length'])) if row['target_data_length'] is not None else None
        data_precision = int(float(row['target_data_precision'])) if row['target_data_precision'] is not None else None

        # Quote column name if it's a Snowflake reserved keyword
        col_ref = f'"{col_name}"' if col_name.lower() in self.SNOWFLAKE_RESERVED_KEYWORDS else col_name

        if type_base == 'VARCHAR' and data_length:
            return f"LEFT({col_ref},{data_length})::VARCHAR({data_length}) AS {col_ref}"
        if type_base == 'TIMESTAMP_TZ':
            return f"CONVERT_TIMEZONE('UTC', {col_ref})::TIMESTAMP_TZ AS {col_ref}"
        if type_base and data_length and data_precision:
            return f"{col_ref}::{type_base}({data_length},{data_precision}) AS {col_ref}"
        if type_base and data_length:
            return f"{col_ref}::{type_base}({data_length}) AS {col_ref}"
        if type_base:
            return f"{col_ref}::{type_base} AS {col_ref}"
        return f"{col_ref}"

    def column_mapping(self, query_data_type_mapping, view_name, view_schema_name):
        try:
            df_view_columns = self.get_view_columns(view_name, view_schema_name)

            df_joined = df_view_columns.join(
                query_data_type_mapping,
                F.upper(df_view_columns.column_name) == F.upper(query_data_type_mapping.source_column_name),
                "left"
            ).select(
                df_view_columns.column_name,
                df_view_columns.ordinal_position,
                query_data_type_mapping.target_data_type,
                query_data_type_mapping.target_data_length,
                query_data_type_mapping.target_data_precision
            )

            df_mapping_sub_sorted = df_joined.orderBy("ordinal_position")
            exprs = [self._build_column_expr(row) for row in df_mapping_sub_sorted.collect()]

            return ",\n".join(exprs)

        except Exception as e:
            raise RuntimeError(f"Error while generating the columns mapping :{e}")

        # Converts a Databricks SQL DDL string to Snowflake-compatible syntax by applying multiple transformations
    def quote_reserved_keyword_columns(self, sql, keyword_columns):
        """
        Quotes Snowflake reserved keywords used as column names/aliases in SQL.
        Handles two patterns:
        1. Aliases: 'AS end' -> 'AS "end"'
        2. Column references inside expressions: 'func(end)' -> 'func("end")'
        """
        if not keyword_columns:
            return sql
        
        for col in keyword_columns:
            escaped = re.escape(col)
            
            # 1. Quote as alias: AS <keyword> at end of expression (before comma, newline, or end)
            sql = re.sub(
                rf'\bAS\s+{escaped}\b(?!\w)',
                f'AS "{col}"',
                sql,
                flags=re.IGNORECASE
            )
            
            # 2. Quote as column reference: standalone keyword after ( or , and before ) or , or ::
            # e.g., CONVERT_TIMEZONE('UTC', end) -> CONVERT_TIMEZONE('UTC', "end")
            # e.g., LEFT(object, 500) -> LEFT("object", 500)
            sql = re.sub(
                rf'(?<=[,(])\s*\b{escaped}\b\s*(?=[),:])',
                f' "{col}" ',
                sql,
                flags=re.IGNORECASE
            )
        
        return sql

    def get_keyword_columns(self, view_name, view_schema_name):
        """
        Returns column names from the view that are Snowflake reserved keywords.
        """
        try:
            df_cols = self.get_view_columns(view_name, view_schema_name)
            col_names = [row['column_name'] for row in df_cols.collect()]
            return [c for c in col_names if c.lower() in self.SNOWFLAKE_RESERVED_KEYWORDS]
        except Exception as e:
            self.log.warning(f"Could not determine keyword columns: {e}")
            return []

    # Converts a Databricks SQL DDL string to Snowflake-compatible syntax by applying multiple transformations
    def get_struct_columns(self, catalog, schema, table_or_view):
        """
        Retrieves column names that have STRUCT data type from the source table/view.
        Returns a list of struct column names.
        """
        try:
            query = f"""
                SELECT column_name, data_type
                FROM system.information_schema.columns
                WHERE table_catalog = '{catalog.lower()}'
                AND table_schema = '{schema.lower()}'
                AND table_name = '{table_or_view.lower()}'
                AND data_type LIKE 'STRUCT%'
            """
            df_struct_cols = spark.sql(query)
            struct_columns = [row['column_name'] for row in df_struct_cols.collect()]
            return struct_columns
        except Exception as e:
            self.log.warning(f"Could not retrieve struct columns: {e}")
            return []

    def convert_struct_access(self, sql, struct_columns):
        """
        Converts Databricks STRUCT dot notation to Snowflake colon notation.
        e.g., __START_AT.modified_date__v  ->  __START_AT:modified_date__v
        
        Only converts dot access for columns confirmed to be STRUCT type.
        Handles nested struct access (e.g., struct_col.field1.field2 -> struct_col:field1:field2).
        """
        if not struct_columns:
            return sql
        
        for col_name in struct_columns:
            # Pattern: struct_column_name.field_name (possibly chained like col.field1.field2)
            # Match the struct column followed by one or more .field accesses
            pattern = rf"\b({re.escape(col_name)})\.([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*)"
            
            def _replace_dots_with_colons(m):
                struct_col = m.group(1)
                fields = m.group(2).replace('.', ':')
                return f"{struct_col}:{fields}"
            
            sql = re.sub(pattern, _replace_dots_with_colons, sql, flags=re.IGNORECASE)
        
        return sql
    
    # Converts a Databricks SQL DDL string to Snowflake-compatible syntax by applying multiple transformations
    def convert_databricks_to_snowflake(self, ddl, struct_columns=None, keyword_columns=None):
        try:
            # Convert struct access BEFORE catalog.schema.table replacement
            if struct_columns:
                ddl = self.convert_struct_access(ddl, struct_columns)
            ddl = self.replace_end_dt(ddl)
            ddl = self.convert_quotes(ddl)
            ddl = self.convert_date_formats(ddl)
            ddl = self.convert_date_add(ddl)
            ddl = self.apply_function_mapping(ddl)
            ddl = self.apply_special_functions(ddl)
            ddl = self.convert_types(ddl)
            ddl = self.convert_cast(ddl)
            ddl = self.replace_catalog_schema(ddl)
            ddl = self.replace_catalog(ddl)
            ddl = ddl.replace("==", "=")
            if keyword_columns:
                ddl = self.quote_reserved_keyword_columns(ddl, keyword_columns)
        except Exception as e:
            raise RuntimeError(f"Error applying the databricks to snowflake formats :{e}")
        return ddl
    
    # Checks if the table/view exists in the existing_objects_dict and matches the source key value.
    # If matched, returns the corresponding target key value; otherwise returns None.
    # This function to create the drop statement for a same source table different target table mentioned then the previous target table
    def existing_objects_name_check(self, object_id, match, s_key, t_key):
        try:
            if self.object_id in self.existing_objects_dict:
                value = self.existing_objects_dict[self.object_id][s_key]
                if value and match and value.lower() == match.lower():
                    return self.existing_objects_dict[object_id][t_key]
                else:
                    return None
        except Exception as e:
            raise RuntimeError(f"Error while checking the existing objects name :{e}")
    
    # Creates a view DDL statement based on the provided parameters
    def create_view_ddl(self, view_name, target_view_name, view_schema_name, view_type, query_data_type_mapping):
        try:
            if view_type == "active_view":
                view_query = '{active_view_subquery}'
            else:
                view_query = '{history_view_subquery}'
            self.log.info(f"Starting create_view_ddl for view: {view_name}, target: {target_view_name}, schema: {view_schema_name}")
            select_expr = self.column_mapping(query_data_type_mapping, view_name, view_schema_name)
            view_ddl = (
                f"CREATE OR REPLACE SECURE VIEW {{target_database}}.{{target_view_schema}}.{target_view_name} AS\n"
                "SELECT\n"
                f"{select_expr}\n"
                "FROM (\n"
                f"{view_query}\n"
                ");"
            )
            self.log.info(f"Successfully generated DDL for view: {target_view_name}")
        except Exception as e:
            raise RuntimeError(f"Error in create_view_ddl: {e}")
        return view_ddl
    
    # Creates a table and view DDL statement based on the provided parameters, this would be the template DDL
    def script_generator_mapping(self):
        try:
            table_ddl = ""
            dr_table_ddl = ""
            active_view_ddl = ""
            hist_view_ddl = ""
            query_data_type_mapping = f"""
                SELECT distinct object_id, source_column_name, source_data_type, target_column_name, target_data_type, target_data_length, target_data_precision, start_dt, end_dt, delete_flag FROM {self.constants.data_type_mapping_view}
                WHERE object_id = '{self.object_id}'
            """
            df_data_type_mapping = spark.sql(query_data_type_mapping)

            if self.source_table_name:
                table_ddl = (
                    f"CREATE OR REPLACE ICEBERG TABLE {{target_database}}.{{target_table_schema}}.{self.target_table_name} \n"
                    "EXTERNAL_VOLUME = '{external_volume_name}'\n"
                    "CATALOG = '{catalog_integration_name}'\n"
                    f"CATALOG_TABLE_NAME = '{self.source_table_name}'\n"
                    f"CATALOG_NAMESPACE = '{self.source_table_schema}'\n"
                    "AUTO_REFRESH = TRUE;"
                )
                dr_table_ddl = (
                    f"CREATE OR REPLACE ICEBERG TABLE {{target_database}}.{{target_table_schema_dr}}.{self.target_table_name} \n"
                    "EXTERNAL_VOLUME = '{external_volume_name_dr}'\n"
                    "CATALOG = '{catalog_integration_name_dr}'\n"
                    f"CATALOG_TABLE_NAME = '{self.source_table_name}'\n"
                    f"CATALOG_NAMESPACE = '{self.source_table_schema}'\n"
                    "AUTO_REFRESH = TRUE;"
                )

            if self.source_active_view_name:
                active_view_ddl= self.create_view_ddl(
                    self.source_active_view_name,
                    self.target_active_view_name,
                    self.source_view_schema,
                    "active_view",
                    df_data_type_mapping
                )
            if self.source_hist_view_name:
                hist_view_ddl= self.create_view_ddl(
                    self.source_hist_view_name,
                    self.target_hist_view_name,
                    self.source_view_schema,
                    "hist_view",
                    df_data_type_mapping
                )

            combined_view_ddl = (
                f"{table_ddl}\n\n{self.delimiter}\n"
                f"{dr_table_ddl}\n\n{self.delimiter}\n"
                f"{hist_view_ddl}\n\n{self.delimiter}\n"
                f"{active_view_ddl}"
            )
            return combined_view_ddl
        except Exception as e:
            raise RuntimeError(f"Error while generating the create statement for the object - {self.source_table_name} : {e}")
    
    # Updates the migration table with the error message
    def update_migration_error_status(self, error_message):
        migration_update_error_df = spark.sql(f"""
            SELECT
                migration_rfc_id,
                object_id,
                snowflake_instance_id,
                ord_seq,
                execution_flag,
                'N' AS ddl_generation_flag,
                current_timestamp() AS ddl_generation_timestamp,
                ddl_execution_flag,
                ddl_execution_timestamp,
                "{error_message}" AS status_message,
                sql_file_name,
                'N' as soft_delete
            FROM {self.constants.migration_table}
            WHERE migration_rfc_id = '{self.migration_rfc_id}'
            AND object_id = '{self.object_id}'
            AND snowflake_instance_id = '{self.snowflake_instance_id}'
            AND DELETE_FLAG = 'N'
        """)
        key_columns = ["migration_rfc_id", "object_id", "snowflake_instance_id"]
        scd_type2_merge(migration_update_error_df, self.constants.migration_table, key_columns)
        self.log.error(f"Skipping DDL creation due to error: {error_message} \n")
    
    # Updates the migration table with the success message
    def update_migration_success_status(self, file_name):
        migration_update_df = spark.sql(f"""
            SELECT
                migration_rfc_id,
                object_id,
                snowflake_instance_id,
                ord_seq,
                execution_flag,
                'Y' AS ddl_generation_flag,
                current_timestamp() AS ddl_generation_timestamp,
                ddl_execution_flag,
                ddl_execution_timestamp,
                "Script generated" AS status_message,
                '{file_name}' AS sql_file_name,
                'N' as soft_delete
            FROM {self.constants.migration_table}
            WHERE migration_rfc_id = '{self.migration_rfc_id}'
            AND object_id = '{self.object_id}'
            AND snowflake_instance_id = '{self.snowflake_instance_id}'
            AND DELETE_FLAG = 'N'
        """)
        key_columns = ["migration_rfc_id", "object_id", "snowflake_instance_id"]
        scd_type2_merge(migration_update_df, self.constants.migration_table, key_columns)
    
    # Updates the grant metadata table
    def update_grant_metadata_status(self, migration_rfc_id, instance_id, grantee, status_flag, grant_file_name, role_status):
        role_grant_df = spark.sql(f"""
            SELECT
                '{migration_rfc_id}' AS migration_rfc_id,
                '{instance_id}' AS snowflake_instance_id,
                '{grantee}' AS databricks_role_name,
                '{status_flag}' AS snowflake_grant_script_creation_flag,
                '{grant_file_name}' AS snowflake_grant_script_filename,
                '{role_status}' AS status_message,
                'N' as soft_delete
        """)
        key_columns = ["migration_rfc_id", "snowflake_instance_id", "databricks_role_name"]
        scd_type2_merge(role_grant_df, self.constants.grant_audit_metadata, key_columns)
    
    def create_view_query(self, view_name, view_schema_name):
        try:
            view_definition = self.get_view_details(view_name, view_schema_name)
            # Detect STRUCT columns from the source table to convert dot notation to colon notation
            # Extract table names referenced in the view query using FROM and JOIN keywords
            table_pattern = r'(?:FROM|JOIN)\s+([A-Za-z0-9_.]+)'
            referenced_tables = re.findall(table_pattern, view_definition, flags=re.IGNORECASE)
            struct_columns = []
            for tbl in referenced_tables:
                # Split catalog.schema.table if present
                tbl_parts = tbl.split('.')
                if len(tbl_parts) == 3:
                    cat, sch, tbl_name = tbl_parts
                elif len(tbl_parts) == 2:
                    # Assume default catalog if catalog missing
                    cat = self.source_catalog
                    sch, tbl_name = tbl_parts
                else:
                    cat = self.source_catalog
                    sch = self.source_table_schema
                    tbl_name = tbl_parts[0]
                # Aggregate struct columns from all referenced tables/views
                struct_columns += self.get_struct_columns(cat, sch, tbl_name)
            struct_columns = list(set(struct_columns))  # remove duplicates
            # Detect columns that are Snowflake reserved keywords
            keyword_columns = self.get_keyword_columns(view_name, view_schema_name)
            view_ddl = self.convert_databricks_to_snowflake(view_definition, struct_columns, keyword_columns)
            return view_ddl
        except Exception as e:
            raise RuntimeError(f"{e}")

    # Read the DDL from github and write to the target path after replacing the corresponding template values
    def get_drop_script(self, obj_type, exist_check, expected, drop_fmt):
        try:
            exist = self.existing_objects_name_check(
                self.object_id,
                exist_check,
                f"{obj_type}_name" if obj_type != "table" else "table_name",
                f"target_{obj_type}_name" if obj_type != "table" else "target_table_name"
            )
            if exist and exist != expected:
                return drop_fmt.format(exist)
            return ""
        except Exception as e:
            raise RuntimeError(f"Error while checking the existing object{e}")
    
    def replace_templates(self, script, mapping):
        for old, new in mapping.items():
            if new is not None:
                script = re.sub(rf"\{{{old}\}}", str(new), script)
        return script
                  
    def read_github_ddl(self, github_template_path, github_target_path, github_target_path_dr, file_name, template_file_name, table_template_mapping, table_name):
        try:
            combined_view_ddl = self.github_conn.read_single_file_from_github(github_template_path, template_file_name)
            commit_message = f"Added the {table_name} ddl"
            ddl_script_array = combined_view_ddl.split(self.delimiter)

            ddl_script = "".join(
                part for part in (
                    ddl_script_array[0],
                    ddl_script_array[2],
                    ddl_script_array[3]
                )
                if part and part.strip()
            )

            if self.source_active_view_name:
                active_view_query = self.create_view_query(self.source_active_view_name, self.source_view_schema)
                ddl_script = ddl_script.replace("{active_view_subquery}", active_view_query)
            if self.source_hist_view_name:
                hist_view_query = self.create_view_query(self.source_hist_view_name, self.source_view_schema)
                ddl_script = ddl_script.replace("{history_view_subquery}", hist_view_query)

            ddl_script = self.replace_templates(ddl_script, table_template_mapping)

            
            drop_script = self.get_drop_script(
                "table",
                f"{self.source_catalog}.{self.source_table_schema}.{self.source_table_name}",
                f"{self.target_database}.{self.target_table_schema}.{self.target_table_name}",
                "DROP TABLE IF EXISTS {};\n\n"
            )
            table_drop_script = ""
            if drop_script and self.env == 'prod':
                catalog_name_dr, schema_name_dr, table_name_split_dr = drop_script.split()[4].replace(';', '').split(".")
                table_exist_dr = f"{catalog_name_dr}.{schema_name_dr}_DR.{table_name_split_dr}"
                table_drop_script = f"DROP TABLE IF EXISTS {table_exist_dr};\n\n"

            drop_script += self.get_drop_script(
                "active_view",
                f"{self.source_catalog}.{self.source_view_schema}.{self.source_active_view_name}",
                f"{self.target_database}.{self.target_view_schema}.{self.target_active_view_name}",
                "DROP VIEW IF EXISTS {};\n\n"
            )
            drop_script += self.get_drop_script(
                "hist_view",
                f"{self.source_catalog}.{self.source_view_schema}.{self.source_hist_view_name}",
                f"{self.target_database}.{self.target_view_schema}.{self.target_hist_view_name}",
                "DROP VIEW IF EXISTS {};\n\n"
            )

            combined_ddl_script = drop_script + ddl_script if drop_script else ddl_script

            self.github_conn.write_single_file_to_github(
                github_target_path, file_name, combined_ddl_script, commit_message
            )
            self.log.info(f"DDL script written to Path {github_target_path}/{file_name}")

            if self.env.lower() == "prod":
                ddl_script_dr = ddl_script_array[1].strip()
                self.github_conn.write_single_file_to_github(
                    github_target_path_dr, file_name, combined_ddl_script, commit_message
                )
                self.log.info(f"DR DDL script written to Path {github_target_path_dr}/{file_name}")

                if ddl_script_dr:
                    ddl_script_dr = self.replace_templates(ddl_script_dr, table_template_mapping)
                    combined_ddl_script_dr = table_drop_script + ddl_script_dr if table_drop_script else ddl_script_dr
                    self.github_conn_dr.write_single_file_to_github(
                        self.github_target_path_recovery, file_name, combined_ddl_script_dr, commit_message
                    )
                    self.log.info(f"DR DDL script written to Recovery Path {self.github_target_path_recovery}/{file_name}")

        except Exception as e:
            raise RuntimeError(f"Error while reading / writing for the object in function read_github_ddl - {self.source_table_name} :{e}")
    
    # Generate the DROP DDL for the table and views, this is for execution_flag = ReadyToDeprecate
    def handle_dr_scripts(self, github_target_path_dr, file_name, table_name, target_table_schema, deprecate_script):
        if self.target_table_name and target_table_schema:
            deprecate_script_recovery = f"DROP TABLE IF EXISTS {self.target_database}.{target_table_schema}_DR.{self.target_table_name};"
        else:
            deprecate_script_recovery = ""
        self.github_conn_dr.write_single_file_to_github(self.github_target_path_recovery, file_name, deprecate_script_recovery, f"Added the DR drop script for {table_name} ")
        self.log.info(f"DR Deprecate script written to recovery path - {self.github_target_path_recovery}/{file_name}")
        deprecate_script_dr_status = self.github_conn.write_single_file_to_github(github_target_path_dr, file_name, deprecate_script, f"Added the drop script for {table_name}")
        self.log.info(f"DR Deprecate script written to {github_target_path_dr}/{file_name}")
        
        return deprecate_script_dr_status
            
    def ready_to_deprecate(self, github_target_path, github_target_path_dr, file_name, table_name, target_table_schema):
        try:
            parts = []
            if self.target_table_name and target_table_schema:
                parts.append(f"DROP TABLE IF EXISTS {self.target_database}.{target_table_schema}.{self.target_table_name};")
            if self.target_active_view_name and self.target_view_schema:
                parts.append(f"DROP VIEW IF EXISTS {self.target_database}.{self.target_view_schema}.{self.target_active_view_name};")
            if self.target_hist_view_name and self.target_view_schema:
                parts.append(f"DROP VIEW IF EXISTS {self.target_database}.{self.target_view_schema}.{self.target_hist_view_name};")

            deprecate_script = "\n".join(parts) + ("\n" if parts else "")
            status = self.github_conn.write_single_file_to_github(github_target_path, file_name, deprecate_script, f"Added the drop script for {table_name}")
            if self.env.lower() == "prod":
                deprecate_script_dr_status = self.handle_dr_scripts(github_target_path_dr, file_name, table_name, target_table_schema, deprecate_script)
                if deprecate_script_dr_status:
                    self.log.info(f"Deprecate script added for DR and Recovery {table_name}")
                    self.update_migration_success_status(file_name)
                else:
                    self.log.error(f"Deprecate script not added for DR and Recovery {table_name}")
                    self.update_migration_error_status(f"Deprecate script not added for {table_name}") 
            elif status:
                self.log.info(f"Deprecate script added for {table_name}")
                self.update_migration_success_status(file_name)
            else:
                self.log.error(f"Deprecate script not added for {table_name}")
                self.update_migration_error_status(f"Deprecate script not added for {table_name}")
        except Exception as e:
            raise RuntimeError(f"Error While generating Deprecate script: {e}")
    
    # Generate the REVOKE DDL for the table and views, this is for execution_flag = RevokeAccess
    def revoke_access(self):
        try:
            revoke_script = ""
            revoke_script = (
                "USE ROLE GPDIPSF_DOMAIN_ADMIN;\n"
                f"USE DATABASE {self.target_database};\n"
            )
            for group in self.source_security_group_name:
                role = group.replace('dbx', 'GPDIPSF').replace('-', '_').upper()
                role_name_alias = f"GPDIPSF__{self.env}_{role}_RO_ROLE".upper()
                if self.target_active_view_name and self.target_view_schema:
                    revoke_script += f"REVOKE SELECT ON VIEW {self.target_database}.{self.target_view_schema}.{self.target_active_view_name} FROM ROLE {role_name_alias};\n"
                if self.target_hist_view_name and self.target_view_schema:
                    revoke_script += f"REVOKE SELECT ON VIEW {self.target_database}.{self.target_view_schema}.{self.target_hist_view_name} FROM ROLE {role_name_alias};\n"
            return revoke_script
        except Exception as e:
            raise RuntimeError(f"Error in generating DDL grants script (Role_dll): {e}")
    
    # Generate the GRANT DDL for the table and views, this is for execution_flag = GrantAccess
    def grant_access(self):
        try:
            grant_access_script = (
                "USE ROLE GPDIPSF_DOMAIN_ADMIN;\n"
                f"USE DATABASE {self.target_database};\n"
            )
            for group in self.source_security_group_name:
                role = group.replace('dbx', 'GPDIPSF').replace('-', '_').upper()
                role_name_alias = f"GPDIPSF__{self.env}_{role}_RO_ROLE".upper()
                grant_access_script += (
                f"\n CREATE ROLE IF NOT EXISTS {role_name_alias};\n"
                f"GRANT USAGE ON DATABASE {self.target_database} TO ROLE {role_name_alias};\n"
                f"GRANT USAGE ON SCHEMA {self.target_database}.{self.target_view_schema} TO ROLE {role_name_alias};\n"
                )
                if self.target_active_view_name and self.target_view_schema:
                    grant_access_script += f"GRANT SELECT ON VIEW {self.target_database}.{self.target_view_schema}.{self.target_active_view_name} TO ROLE {role_name_alias};\n"
                if self.target_hist_view_name and self.target_view_schema:
                    grant_access_script += f"GRANT SELECT ON VIEW {self.target_database}.{self.target_view_schema}.{self.target_hist_view_name} TO ROLE {role_name_alias};\n"
            return grant_access_script
        except Exception as e:
            raise RuntimeError(f"Error in generating GrantAccess DDL script (Role_dll): {e}")
    
    # Generate the DDL for the roles
    def role_ddl(self, df_all_privileges, role_mapping_dict, instance_id, grantee):
        try:
            ddl_grant_script_schema = ""
            ddl_grant_script_table = ""
            role = grantee.replace('dbx', 'GPDIPSF').replace('-', '_').upper()
            role_name_alias = f"GPDIPSF__{self.env}_{role}_RO_ROLE".upper()

            # Schema-level grants
            df_schema_privs = (
                df_all_privileges
                .filter(
                    (F.col("inherited_from").isin("SCHEMA", "CATALOG")) &
                    (F.col("snowflake_instance_id") == instance_id) &
                    (F.col("grantee") == grantee)
                )
                .select("table_catalog", "view_schema")
                .distinct()
            )

            for row in df_schema_privs.collect():
                table_catalog = row['table_catalog']
                view_schema = row['view_schema']
                target_database = next((d["target_database"] for d in role_mapping_dict if d["source_catalog"] == table_catalog), None)
                view_schema = next((d["target_view_schema"] for d in role_mapping_dict if d["source_view_schema"] == view_schema), None)
                if view_schema:
                    ddl_grant_script_schema += (
                        f"GRANT USAGE ON SCHEMA {view_schema} TO ROLE {role_name_alias};\n"
                        f"GRANT SELECT ON ALL VIEWS IN SCHEMA {view_schema} TO ROLE {role_name_alias};\n"
                    )

            # Table-level grants
            df_table_privs = (
                df_all_privileges
                .filter(
                    (F.col("inherited_from") == "NONE") &
                    (F.col("snowflake_instance_id") == instance_id) &
                    (F.col("grantee") == grantee)
                )
                .select("table_catalog", "view_schema", "table_name")
                .distinct()
            )

            table_grants = defaultdict(list)
            for row in df_table_privs.collect():
                key = (row['table_catalog'], row['view_schema'])
                table_grants[key].append(row['table_name'])

            for (table_catalog, view_schema), table_names in table_grants.items():
                target_database = next((d["target_database"] for d in role_mapping_dict if d["source_catalog"] == table_catalog), None)
                view_schema = next((d["target_view_schema"] for d in role_mapping_dict if d["source_view_schema"] == view_schema), None)
                if target_database and view_schema and table_names:
                    for tbl in table_names:
                        ddl_grant_script_table += f"GRANT SELECT ON VIEW {target_database}.{view_schema}.{tbl} TO ROLE {role_name_alias};\n"

            ddl_grant_alias_role = f"GRANT ROLE {role_name_alias} TO ROLE {role};\n"

            # Prefix for role creation and grants
            target_database = next((d["target_database"] for d in role_mapping_dict), None)
            role_grant_prefix = (
                "USE ROLE GPDIPSF_DOMAIN_ADMIN;\n"
                f"USE DATABASE {target_database};\n"
                f"CREATE ROLE IF NOT EXISTS {role_name_alias};\n"
                f"GRANT USAGE ON DATABASE {target_database} TO ROLE {role_name_alias};\n"
            )

            ddl_grant_script = (
                role_grant_prefix +
                ddl_grant_script_schema +
                ddl_grant_script_table +
                ddl_grant_alias_role
            )
            return ddl_grant_script, role

        except Exception as e:
            self.log.info(f"Error in generating DDL grants script (Role_dll): {e}")
            raise RuntimeError(f"Error in generating DDL grants script (Role_dll): {e}")

    # Generates CREATE SCHEMA statements for schemas that do not exist in the target Snowflake instance.
    def create_schema_stmt(self, instance_id, migration_metadata):
        try:
            schema_obj = SnowflakeConnector(self.env, migration_metadata, self.migration_rfc_id)
            non_exist_schema = schema_obj.check_schemas(instance_id)
            if not non_exist_schema:
                return "--******** No new schemas to be created ********"
            create_schema_stmt = "\n".join(
                f"CREATE SCHEMA IF NOT EXISTS {row['database_name']}.{row['schema_name']} with managed access;"
                for row in non_exist_schema
            )
            return create_schema_stmt
        except Exception as e:
            raise RuntimeError(f"Error in create_schema_stmt function: {e}")

    def run(self):
        migration_metadata = self.null_transform(self.migration_metadata_df)
        self.object_mapping_dict = self.object_mapping()
        self.existing_objects_dict = self.existing_objects()
        for row in migration_metadata.collect():
            try:
                self._set_row_attributes(row)
                table_name, file_name, template_file_name = self._get_table_file_names()
                if not table_name:
                    self.update_migration_error_status(f"Source Table/View/History View name is not specified for object id : {self.object_id}")
                    self.log.error("Source Table/View/History View name is not specified")
                    continue
                table_template_mapping = self._get_table_template_mapping()
                github_paths = self._get_github_paths()
                self.log.info(f"***** Generating ddl of {table_name} in {self.env} for {self.snowflake_instance_id} *****")
                if self.execution_flag.lower() == 'readytodeprecate':
                    self.ready_to_deprecate(github_paths["target"], github_paths["target_dr"], file_name, table_name, self.target_table_schema)
                elif self.execution_flag.lower() == 'revokeaccess':
                    self._handle_revoke_access(github_paths, table_name)
                elif self.execution_flag.lower() == 'grantaccess':
                    self._handle_grant_access(github_paths, table_name)
                elif self.custom_sql:
                    self._handle_custom_sql(github_paths, file_name, table_name)
                else:
                    initial_check = self.pre_condition_check()
                    if initial_check is not None:
                        self.log.error("Pre-Condition check has been Failed")
                        self.update_migration_error_status(initial_check)
                        continue
                    self.log.info("Pre-Condition check has been Passed")  
                    self._handle_standard_ddl(github_paths, file_name, template_file_name, table_template_mapping, table_name)
                    self.update_migration_success_status(file_name)
                    self._update_privileges(row)
                self.log.info(f"****** Generated DDL script for {table_name} ******\n")
            except Exception as e:
                error_message = error_format(f"Error while generating DDL for {table_name} - {e}")
                self.update_migration_error_status(error_message)
                continue
        self._handle_role_grants(migration_metadata)
        self._handle_schema_creation(migration_metadata)
        self.github_conn.create_pr_branch(self.env)

    def _set_row_attributes(self, row):
        self.migration_rfc_id = row['migration_rfc_id']
        self.object_id = row['object_id']
        self.snowflake_instance_id = row['snowflake_instance_id']
        self.source_catalog = row['source_catalog']
        self.source_table_schema = row['source_table_schema']
        self.source_table_name = row['source_table_name']
        self.source_hist_view_name = row['source_hist_view_name']
        self.source_view_schema = row['source_view_schema']
        self.source_active_view_name = row['source_active_view_name']
        self.target_database = row['target_database']
        self.target_table_schema = row['target_table_schema']
        self.target_view_schema = row['target_view_schema']
        self.target_table_name = row['target_table_name']
        self.target_hist_view_name = row['target_hist_view_name']
        self.target_active_view_name = row['target_active_view_name']
        self.catalog_integration_name = row['catalog_integration_name']
        self.external_volume_name = row['external_volume_name']
        self.execution_flag = row['execution_flag']
        self.catalog_integration_name_dr = row['catalog_integration_name_dr']
        self.external_volume_name_dr = row['external_volume_name_dr']
        self.snowflake_account = row['snowflake_account']
        self.snowflake_account_dr = row['snowflake_account_dr']
        self.source_security_group_name = [g.strip() for g in row['source_security_group_name'].split('|') if g.strip()] if row['source_security_group_name'] else []
        self.target_table_schema_dr = f"{row['target_table_schema']}_DR" if row['target_table_schema'] is not None else None
        self.custom_sql = row['custom_sql']

    def _get_table_file_names(self):
        table_name = None
        if self.source_table_schema and self.source_table_name:
            table_name = f"{self.source_catalog}.{self.source_table_schema}.{self.source_table_name}"
        elif self.source_view_schema and self.source_hist_view_name:
            table_name = f"{self.source_catalog}.{self.source_view_schema}.{self.source_hist_view_name}"
        elif self.source_view_schema and self.source_active_view_name:
            table_name = f"{self.source_catalog}.{self.source_view_schema}.{self.source_active_view_name}"
        file_name = f"{table_name}.sql".lower() if table_name else None
        template_file_name = re.sub(r'(_)[^_\.]+(\.)', r'\1env\2', file_name, count=1) if file_name else None
        return table_name, file_name, template_file_name

    def _get_table_template_mapping(self):
        return {
            "target_database": self.target_database,
            "target_table_schema": self.target_table_schema,
            "target_view_schema": self.target_view_schema,
            "external_volume_name": self.external_volume_name,
            "catalog_integration_name": self.catalog_integration_name
        }

    def _get_github_paths(self):
        region = self.snowflake_account.split('.')[1] if self.snowflake_account and '.' in self.snowflake_account else None
        if self.env == 'prod':
            self.github_target_path_recovery = f"ddl_scripts/{self.snowflake_instance_id}"
        github_template_path = f"{self.migration_rfc_id}/template/{region}"
        github_target_path =  f"{self.migration_rfc_id}/{self.env}/{self.snowflake_instance_id}/ddl_scripts"
        github_target_path_dr = f"{self.migration_rfc_id}/{self.env}_dr/{self.snowflake_instance_id}/ddl_scripts"
        github_role_path = f"{self.migration_rfc_id}/{self.env}/{self.snowflake_instance_id}/role_grants"
        github_role_path_dr = f"{self.migration_rfc_id}/{self.env}_dr/{self.snowflake_instance_id}/role_grants"
        return {
            "template": github_template_path,
            "target": github_target_path,
            "target_dr": github_target_path_dr,
            "role": github_role_path,
            "role_dr": github_role_path_dr
        }

    def _handle_revoke_access(self, github_paths, table_name):
        try:
            self.log.info(f"*** Started to create the RevokeAccess DDL script for {table_name} ***") 
            revoke_script = self.revoke_access()
            revoke_grant_file_name = f"{table_name}_revoke_script.sql".lower()
            role_creation_status = self.github_conn.write_single_file_to_github(github_paths["role"], revoke_grant_file_name, revoke_script, f"Added the DDL for revoking grants for {table_name}")
            if self.env == 'prod':
                role_creation_status = self.github_conn.write_single_file_to_github(github_paths["role_dr"], revoke_grant_file_name, revoke_script, f"Added the DR DDL for revoking grants for {table_name}")
            if role_creation_status:
                self.log.info(f"Role DDL Script Created for {table_name}\n")
                self.update_migration_success_status(revoke_grant_file_name)
            else:
                self.update_migration_error_status('Failed to write into GitHub')
                self.log.error("Error while writing the DDL for revoking grants into GitHub\n")
            self.log.info(f"*** Created the Revoke Grant DDL script - {table_name}***") 
        except Exception as e:
            raise RuntimeError(f"Error in generating revoke access script for {table_name}: {e}")

    
    def _handle_grant_access(self, github_paths, table_name):
        try:
            self.log.info(f"*** Started to create the GrantAccess DDL script - {table_name}***") 
            grant_access_script = self.grant_access()
            grant_access_file_name = f"{table_name}_access_grant_script.sql".lower()
            grant_access_status = self.github_conn.write_single_file_to_github(github_paths["role"], grant_access_file_name, grant_access_script, f"Added the DDL for adding grants for {table_name}")
            if self.env == 'prod':
                grant_access_status = self.github_conn.write_single_file_to_github(github_paths["role_dr"], grant_access_file_name, grant_access_script, f"Added the DR DDL for adding grants for {table_name}")
            if grant_access_status:
                self.log.info(f"Role DDL Script Created for {table_name}\n")
                self.update_migration_success_status(grant_access_file_name)
            else:
                self.update_migration_error_status('Failed to write into GitHub DR path')
                self.log.error("Error while writing the DDL for adding grants into GitHub\n")
            self.log.info(f"*** Created the GrantAccess DDL script - {table_name}***") 
        except Exception as e:
            raise RuntimeError(f"Error in _handle_grant_access for {table_name}: {e}")

    def _handle_custom_sql(self, github_paths, file_name, table_name):
        try:
            table_ddl = ''
            self.log.info(f"Custom SQL found for {table_name}")
            if self.source_table_name and self.source_table_schema:       
                table_ddl = (
                    f"CREATE OR REPLACE ICEBERG TABLE {self.target_database}.{self.target_table_schema}.{self.target_table_name} \n"
                    f"EXTERNAL_VOLUME = '{self.external_volume_name}'\n"
                    f"CATALOG = '{self.catalog_integration_name}'\n"
                    f"CATALOG_TABLE_NAME = '{self.source_table_name}'\n"
                    f"CATALOG_NAMESPACE = '{self.source_table_schema}'\n"
                    "AUTO_REFRESH = TRUE;"
                )
            custom_sql_script = f"{table_ddl}\n\n{self.custom_sql}" if table_ddl else self.custom_sql
            ddl_status = self.github_conn.write_single_file_to_github(github_paths["target"], file_name, custom_sql_script, f"Added the Custom SQL for {table_name}")
            if ddl_status:
                self.log.info(f"Generated custom DDL script for {table_name}")
                self.update_migration_success_status(file_name)
            else:
                self.log.error(f"Issue with writing the custom file {table_name}")
                self.update_migration_error_status(f"Issue with writing the custom file {table_name}")
            if self.env == 'prod':
                dr_table_ddl = ''
                ddl_status_dr = self.github_conn.write_single_file_to_github(github_paths["target_dr"], file_name, custom_sql_script, f"Added the Custom SQL for DR - {table_name}")
                if self.source_table_name and self.source_table_schema:
                    dr_table_ddl = (
                        f"CREATE OR REPLACE ICEBERG TABLE {self.target_database}.{self.target_table_schema_dr}.{self.target_table_name} \n"
                        f"EXTERNAL_VOLUME = '{self.external_volume_name_dr}'\n"
                        f"CATALOG = '{self.catalog_integration_name_dr}'\n"
                        f"CATALOG_TABLE_NAME = '{self.source_table_name}'\n"
                        f"CATALOG_NAMESPACE = '{self.source_table_schema}'\n"
                        "AUTO_REFRESH = TRUE;"
                    )
                    ddl_status_dr = self.github_conn_dr.write_single_file_to_github(self.github_target_path_recovery, file_name, dr_table_ddl, f"Added the Custom SQL for DR Recovery -  {table_name}")
                if ddl_status_dr:
                    self.log.info(f"Generated custom DR and Recovery DDL script for {table_name}")
                    self.update_migration_success_status(file_name)
                else:
                    self.log.error(f"Issue with writing the custom DR and Recovery file {table_name}")
                    self.update_migration_error_status(f"Issue with writing the custom file into DR Path {table_name}")
        except Exception as e:
            raise RuntimeError(f"Error while creating custom sql for {table_name}: {e}")
    
    def _handle_standard_ddl(self, github_paths, file_name, template_file_name, table_template_mapping, table_name):
        try:
            if self.env == "dev":
                self.log.info(f"Creating DDL template for {table_name}")
                combined_view_ddl = self.script_generator_mapping()
                ddl_status = self.github_conn.write_single_file_to_github(github_paths["template"], template_file_name, combined_view_ddl, f"Added the DDL template for {template_file_name}")
                if ddl_status:
                    self.log.info(f"Generating DDL script for {table_name}")
                    self.read_github_ddl(github_paths["template"], github_paths["target"], github_paths["target_dr"], file_name, template_file_name, table_template_mapping, table_name)
                else:
                    self.log.error(f"Issue with writing the file {file_name}")
                    self.update_migration_error_status("issue with writing the file")
            elif self.env == "stg":
                self.read_github_ddl(github_paths["template"], github_paths["target"], github_paths["target_dr"], file_name, template_file_name, table_template_mapping, table_name)
            elif self.env == "prod":
                table_template_mapping.update({
                    "catalog_integration_name_dr": self.catalog_integration_name_dr,
                    "external_volume_name_dr": self.external_volume_name_dr,
                    "target_table_schema_dr": self.target_table_schema_dr
                })
                self.read_github_ddl(github_paths["template"], github_paths["target"], github_paths["target_dr"], file_name, template_file_name, table_template_mapping, table_name)
            else:
                self.log.error(f"Invalid environment {self.env}")
        except Exception as e:
            raise RuntimeError(f"Error while while generating the DDL script for {table_name}: {e}")

    def _update_privileges(self, row):
        df_privileges = spark.sql(f"""select distinct grantee, table_catalog, table_schema as view_schema, table_name, privilege_type
            , inherited_from, '{self.snowflake_instance_id}' as snowflake_instance_id FROM system.information_schema.table_privileges 
            WHERE table_catalog = "{row['source_catalog']}" 
            and table_Schema = "{row['source_view_schema']}" 
            and table_name in ("{row['source_hist_view_name']}","{row['source_active_view_name']}")
            and grantee IN ({','.join([f'"{g}"' for g in self.source_security_group_name])})
            and privilege_type = 'SELECT'
            """)
        self.df_all_privileges = self.df_all_privileges.unionByName(df_privileges)

    def _handle_role_grants(self, migration_metadata):
        role_mapping_dict = (
            migration_metadata
            .select("source_catalog", "source_view_schema", "target_database", "target_view_schema", "target_table_schema")
            .distinct()
            .toPandas()
            .to_dict(orient="records")
        )
        distinct_grantee_instance_ids = (
            self.df_all_privileges
            .select("grantee", "snowflake_instance_id")
            .distinct()
            .collect()
        )
        self.log.info("# Role Grant DDL creation started #")
        for row in distinct_grantee_instance_ids:
            try:
                instance_id = row["snowflake_instance_id"]
                grantee = row["grantee"]
                self.log.info(f"*** Started to create the Role Grant DDL script for {grantee} - {instance_id} ***")
                github_role_path = f"{self.migration_rfc_id}/{self.env}/{instance_id}/role_grants"
                github_role_path_dr = f"{self.migration_rfc_id}/{self.env}_dr/{instance_id}/role_grants"
                ddl_script_role, role = self.role_ddl(self.df_all_privileges, role_mapping_dict, instance_id, grantee)
                grant_file_name = f"{role}_grant_script.sql".lower()
                role_creation_status = self.github_conn.write_single_file_to_github(github_role_path, grant_file_name, ddl_script_role, f"Added the DDL for grants for {role}")
                if role_creation_status:
                    self.log.info(f"Role DDL Script Created for {grantee}")
                    self.update_grant_metadata_status(self.migration_rfc_id, instance_id, grantee, 'Y', grant_file_name , 'Success')
                else:
                    self.update_grant_metadata_status(self.migration_rfc_id, instance_id, grantee, 'N', grant_file_name , 'Failed to write into GitHub')
                    self.log.error("Error while writing the DDL for grants into GitHub\n")
                if self.env == 'prod':
                    role_creation_status_dr = self.github_conn.write_single_file_to_github(github_role_path_dr, grant_file_name, ddl_script_role, f"Added the DR DDL for grants for {role}")
                    if role_creation_status_dr:
                        self.log.info(f"Role DR DDL Script Created for {grantee}\n")
                    else:
                        self.log.error("Error while writing the DDL for grants into GitHub\n")
            except Exception as e:
                error_message = error_format(f"Error while generating the DDL for grants: {e}")
                self.log.info(error_message)
                self.update_grant_metadata_status(self.migration_rfc_id, instance_id, grantee, 'N', grant_file_name , error_message)

    def _handle_schema_creation(self, migration_metadata):
        distinct_instance_ids = [row['snowflake_instance_id'] for row in migration_metadata.select('snowflake_instance_id').distinct().collect()]
        for instance_id in distinct_instance_ids:
            try:
                self.log.info(f"### Started to create the Schema DDL script for {instance_id} ###")
                github_schema_path = f"{self.migration_rfc_id}/{self.env}/{instance_id}/create_schema"
                github_schema_path_dr = f"{self.migration_rfc_id}/{self.env}_dr/{instance_id}/create_schema"
                schema_file_name = "create_schema.sql"
                create_schema_stmt = self.create_schema_stmt(instance_id, migration_metadata)
                schema_creation_status = self.github_conn.write_single_file_to_github(github_schema_path, schema_file_name, create_schema_stmt, "Added the ddl for create schema")
                if schema_creation_status:
                    self.log.info(f"Schema DDL Script Created for {instance_id}\n")
                else:
                    self.log.error(f"Schema DDL Script Creation Failed for {instance_id}\n")
                if self.env == 'prod':
                    schema_creation_status_dr = self.github_conn.write_single_file_to_github(github_schema_path_dr, schema_file_name, create_schema_stmt, "Added the DR ddl for create schema")
                    if schema_creation_status_dr:
                        self.log.info(f"Schema DR DDL Script Created for {instance_id}\n")
                    else:
                        self.log.error(f"Schema DR DDL Script Creation Failed for {instance_id}\n")
            except Exception as e:
                self.log.error(f"Error while generating the DDL for schema: {e}")
