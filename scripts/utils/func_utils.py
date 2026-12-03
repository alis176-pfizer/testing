# Databricks notebook source
# DBTITLE 1,scd type 2 merge function implementation
from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp, to_timestamp, lit, md5, concat_ws, coalesce, col
from datetime import datetime


def scd_type2_merge(source_df, target_table, pk_cols, start_col="start_dt", end_col="end_dt", delete_col="delete_flag", soft_delete_col="soft_delete"):
    non_key_cols = [c for c in source_df.columns if c not in pk_cols and c not in soft_delete_col]

    def md5_cols(cols):
        return md5(concat_ws("||", *[coalesce(col(c).cast("string"), lit("")) for c in cols]))

    # SQL expression builder for inline hash computation on the target side
    def md5_sql_expr(alias, cols):
        col_exprs = ", ".join([f"coalesce(cast({alias}.{c} as string), '')" for c in cols])
        return f"md5(concat_ws('||', {col_exprs}))"

    source_df = source_df.withColumn("pk_md5", md5_cols(pk_cols))
    source_df = source_df.withColumn("non_pk_md5", md5_cols(non_key_cols))

    delta_table = DeltaTable.forName(spark, target_table)
    target_df = (
        delta_table.toDF()
        .withColumn("pk_md5", md5_cols(pk_cols))
        .withColumn("non_pk_md5", md5_cols(non_key_cols))
    )

    # Rows that exist in target but have changed non-key values.
    # Give them a NULL merge_key so they will NOT match any target row
    # and will be inserted as new current records via whenNotMatchedInsert.
    changed_rows = (
        source_df.alias("s")
        .join(
            target_df.where(col(delete_col) == "N").alias("t"),
            col("s.pk_md5") == col("t.pk_md5"),
        )
        .where(col("s.non_pk_md5") != col("t.non_pk_md5"))
        .select("s.*")
        .withColumn("merge_key", lit(None).cast("string"))
    )

    # Original source rows keep their real merge_key so they CAN match
    # existing target rows (used to close expired records).
    source_with_key = source_df.withColumn("merge_key", col("pk_md5"))

    # Staged source = originals (for matching/closing) + changed duplicates (for inserting)
    staged_source = source_with_key.unionByName(changed_rows)

    # --- Single atomic MERGE ---
    # Compute hashes inline from the target's physical columns
    merge_cond = f"source.merge_key = {md5_sql_expr('target', pk_cols)} AND target.{delete_col}='N'"
    update_condition = f"(source.non_pk_md5 <> {md5_sql_expr('target', non_key_cols)} OR source.{soft_delete_col} = 'Y')"

    source_value_cols = {
        c: f"source.{c}"
        for c in source_df.columns
        if c not in ["pk_md5", "non_pk_md5",soft_delete_col]
    }
    current_timestamp_str = "to_timestamp('{t}')".format(t=datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    delta_table.alias("target").merge(
        staged_source.alias("source"),
        merge_cond,
    ).whenMatchedUpdate(
        condition=update_condition,
        set={
            end_col: current_timestamp_str,
            delete_col: "'Y'",
        },
    ).whenNotMatchedInsert(
        values={
            **source_value_cols,
            start_col: current_timestamp_str,
            end_col: "to_timestamp('2099-12-31 00:00:00')",
            delete_col: "'N'",
        },
    ).execute()

# COMMAND ----------

# DBTITLE 1,Error Handler
def error_format(value):
  """Escape special characters for safe SQL string interpolation.
  Handles single quotes, newlines, and carriage returns."""
  if value is None:
    return ''
  return str(value).replace("'", "''").replace("\n", " ").replace("\r", " ")

# COMMAND ----------

# DBTITLE 1,Logging module
# Databricks notebook source
### Logging
import logging
DTM_PRINT_FMT = "%Y-%m-%d %H:%M:%S"
def get_log_level(log_level):
    result = logging.INFO
    if str(log_level).strip().upper()=='DEBUG':
        result = logging.DEBUG
    elif str(log_level).strip().upper()=='WARN':
        result = logging.WARNING
    elif str(log_level).strip().upper() == 'ERROR':
        result = logging.ERROR
    return result
 
def get_log(log_level,process):
    log_level = get_log_level(log_level)
    log = logging.getLogger(process)
    log.setLevel(log_level)
    if not log.handlers:
        ch = logging.StreamHandler()
        ch.setLevel(log_level)
        formatter = logging.Formatter('%(asctime)s %(levelname)s %(message)s', datefmt='%y/%m/%d %H:%M:%S')
        ch.setFormatter(formatter)
        log.addHandler(ch)
    return log