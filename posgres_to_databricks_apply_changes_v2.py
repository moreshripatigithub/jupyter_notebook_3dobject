# Databricks notebook source
dbutils.widgets.text("source_table_name", "")
dbutils.widgets.text("source_schema", "")
dbutils.widgets.text("source_catalog", "")

dbutils.widgets.text("silver_table_name", "")
dbutils.widgets.text("silver_schema", "")
dbutils.widgets.text("silver_catalog", "")

dbutils.widgets.text("incremental_key", "")
dbutils.widgets.text("primary_key", "")
dbutils.widgets.text("load_type", "")

dbutils.widgets.text("job_id", "no_job_id")
dbutils.widgets.text("run_id", "no_run_id")


# COMMAND ----------

# Define function to fetch Pipeline Details
def get_pipeline_identifier():
    try:
        # job_id = dbutils.jobs.taskValues.get('job_id', 'no_job_id')
        # run_id = dbutils.jobs.taskValues.get('run_id', 'no_run_id')
        job_id = dbutils.widgets.get("job_id")
        run_id = dbutils.widgets.get("run_id")
        
        if job_id != 'no_job_id' and run_id != 'no_run_id':
            return job_id, run_id
        else:
            timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
            return f"InteractiveRun_{timestamp}",f"InteractiveRun_{timestamp}"
    except Exception as e:
        timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        print(f"Warning: Could not retrieve Databricks job/run ID ({e}).")
        return f"InteractiveRun_{timestamp}",f"InteractiveRun_{timestamp}"

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp, col
from pyspark.sql.utils import AnalysisException
import datetime

# COMMAND ----------

# PostgreSQL connection
jdbc_hostname = "your_postgres_host"
jdbc_port = 5432
jdbc_database = "your_database"
jdbc_url = f"jdbc:postgresql://{jdbc_hostname}:{jdbc_port}/{jdbc_database}"
jdbc_user = "your_username"
jdbc_password = "your_password"

# COMMAND ----------

# Read config table (from Delta or JDBC)
config_df = spark.table("safra_catalog.bronze_etl_fm.config_hdfc_life")

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.utils import AnalysisException

def merge_scd2_with_audit(staging_df, primary_keys, increment_col, silver_table):
    #audit columns
    process_time = spark.sql("SELECT current_timestamp()").collect()[0][0]
    inserted_rows = 0
    updated_rows = 0
    status = "SUCCESS"
    message = ""
    job_id, run_id= get_pipeline_identifier()

    try:
        # Add SCD2 columns to staging
        staged = staging_df.withColumn("scd_start_date", current_timestamp()) \
                           .withColumn("scd_end_date", lit(None).cast("timestamp")) \
                           .withColumn("scd_is_current", lit(True))
        
        final_table_exists = spark.catalog.tableExists(f"{silver_catalog}.{silver_schema}.{silver_table_name}")
        scd_columns = ["scd_start_date", "scd_end_date", "scd_is_current" ,"etl_created_at"]
        data_columns = [col for col in staged.columns if col not in scd_columns + primary_keys]
        # Check if silver table exists
        if not final_table_exists:
            print(f"Creating table {silver_table} as it does not exist.")
            staged.write.format("delta").mode("overwrite").saveAsTable(silver_table)
            inserted_rows = staged.count()
        else:
            staged.createOrReplaceTempView("staging_data")

            # Step 1: Expire existing records if changed
            updates = spark.sql(f"""
                SELECT t.*
                FROM {silver_table} t
                JOIN staging_data s
                ON {" AND ".join([f"t.{k} = s.{k}" for k in primary_keys])}
                WHERE t.scd_is_current = true
                AND ({' OR '.join([f"t.{col} <> s.{col}" for col in staged.columns if col in data_columns])})
            """)

            updated_rows = updates.count()

            spark.sql(f"""
                MERGE INTO {silver_table} t
                USING staging_data s
                ON {" AND ".join([f"t.{k} = s.{k}" for k in primary_keys])}
                AND t.scd_is_current = true
                WHEN MATCHED AND (
                    {" OR ".join([f"t.{col} <> s.{col}" for col in staged.columns if col in data_columns])}
                ) THEN
                    UPDATE SET t.scd_end_date = current_timestamp(), t.scd_is_current = false
            """)

            # Step 2: Insert new rows
            new_rows = spark.sql(f"""
                SELECT s.*
                FROM staging_data s
                LEFT ANTI JOIN {silver_table} t
                ON {" AND ".join([f"t.{k} = s.{k}" for k in primary_keys])}
                AND t.scd_is_current = true
            """)

            inserted_rows = new_rows.count()

            if inserted_rows > 0:
                new_rows.write.format("delta").mode("append").saveAsTable(silver_table)

    except Exception as e:
        status = "FAILURE"
        message = str(e)
    
    finally:
        # Write audit log
        audit_row = [(job_id, run_id, silver_table, process_time, inserted_rows, updated_rows, status, message)]
        columns = ["job_id", "run_id", "table_name", "process_time", "inserted_rows", "updated_rows", "status", "message"]
        spark.createDataFrame(audit_row, columns).write.option("mergeSchema", "true").mode("append").saveAsTable("safra_catalog.bronze_etl_fm.audit_log_hdfc_life")


# COMMAND ----------


source_table_name = dbutils.widgets.get("source_table_name") #row['source_table_name']
source_schema = dbutils.widgets.get("source_schema") #row['source_schema']
source_catalog = dbutils.widgets.get("source_catalog") #row['source_catalog']

silver_table_name = dbutils.widgets.get("silver_table_name") #row['silver_table_name']
silver_schema = dbutils.widgets.get("silver_schema") #row['silver_schema']
silver_catalog = dbutils.widgets.get("silver_catalog") #row['silver_catalog']

increment_col = dbutils.widgets.get("incremental_key") #row['incremental_key']
primary_key = dbutils.widgets.get("primary_key").split(',') #row['primary_key'].split(",")
load_type = dbutils.widgets.get("load_type") #row['load_type']

print(source_table_name)
#checking if final table exists
final_table_exists = spark.catalog.tableExists(f"{silver_catalog}.{silver_schema}.{silver_table_name}")

if not final_table_exists or load_type.upper() != 'INCREMENTAL':
    # Full load: table doesn't exist OR not incremental
    source_query = f"""
        SELECT * FROM {source_catalog}.{source_schema}.{source_table_name}
    """
else:
    # Incremental load: table exists and is incremental
    # Get the last incremental value
    max_val_query = f"""
        SELECT COALESCE(MAX({increment_col}), '1900-01-01') AS max_val
        FROM {silver_catalog}.{silver_schema}.{silver_table_name}
    """
    max_val = spark.sql(max_val_query).collect()[0]["max_val"]

    # Use it in the incremental query
    source_query = f"""
        SELECT * FROM {source_catalog}.{source_schema}.{source_table_name}
        WHERE {increment_col} > '{max_val}'
    """

print(source_query)
df = spark.sql(source_query)

# # Extract from PostgreSQL
# df = spark.read.format("jdbc").options(
#     url=jdbc_url,
#     dbtable=source_query,
#     user=jdbc_user,
#     password=jdbc_password
# ).load()

# # df.createOrReplaceTempView("staging_view")

# Load staging table
# df.write.format("delta").mode("overwrite").saveAsTable(f"staging.{table}")

silver_table = f"{silver_catalog}.{silver_schema}.{silver_table_name}"
merge_scd2_with_audit(df, primary_key, increment_col, silver_table)

# COMMAND ----------

dbutils.notebook.exit("Success")

# COMMAND ----------

print(source_query)

# COMMAND ----------

source_query

# COMMAND ----------

df.display()

# COMMAND ----------

silver_table

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from safra_catalog.bronze_etl_fm.audit_log_hdfc_life order by process_time desc

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from safra_catalog.bronze_etl_fm.tbl_sl_employee_hdfc_life

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from safra_catalog.bronze_etl_fm.tbl_sl_sales_data_hdfc_life

# COMMAND ----------

yaml_df = spark.read.text("abfss://gcpl@expoetlframework.dfs.core.windows.net/dq_yaml/employee_hdfc_life/DQ_employee_hdfc_life.yml")

# Convert to string, then parse as YAML
yaml_str = "\n".join(row.value for row in yaml_df.collect())

import yaml
rules = yaml.safe_load(yaml_str)


# COMMAND ----------

print(rules)

# COMMAND ----------

yaml_content = dbutils.fs.head("abfss://gcpl@expoetlframework.dfs.core.windows.net/dq_yaml/employee_hdfc_life/DQ_employee_hdfc_life.yml")

# COMMAND ----------

print(yaml_content)

# COMMAND ----------

yaml_defined_checks = yaml.safe_load(yaml_content)

# COMMAND ----------

print(yaml_defined_checks)

# COMMAND ----------



# COMMAND ----------

# ----------------------------------------
# 📦 Imports final code// insted of writing config table we need to padd value in widget
# ----------------------------------------
import datetime
from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.utils import AnalysisException

# ----------------------------------------
# 🛠️ Databricks Widgets
# ----------------------------------------
dbutils.widgets.text("source_table_name", "")
dbutils.widgets.text("source_schema", "")
dbutils.widgets.text("source_catalog", "")

dbutils.widgets.text("silver_table_name", "")
dbutils.widgets.text("silver_schema", "")
dbutils.widgets.text("silver_catalog", "")

dbutils.widgets.text("incremental_key", "")
dbutils.widgets.text("primary_key", "")
dbutils.widgets.text("load_type", "")


# ----------------------------------------
# 🔑 Utility: Get Pipeline Identifier
# ----------------------------------------
def get_pipeline_identifier():
    try:
        job_id = dbutils.jobs.taskValues.get('job_id', 'no_job_id')
        run_id = dbutils.jobs.taskValues.get('run_id', 'no_run_id')

        if job_id != 'no_job_id' and run_id != 'no_run_id':
            return f"Job_{job_id}_Run_{run_id}"
        else:
            timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
            return f"InteractiveRun_{timestamp}"
    except Exception as e:
        timestamp = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        print(f"⚠️ Warning: Could not retrieve Databricks job/run ID ({e}).")
        return f"InteractiveRun_{timestamp}"


# ----------------------------------------
# 🛠️ Function: Build Source Query
# ----------------------------------------
def build_source_query(source_catalog, source_schema, source_table, 
                       silver_catalog, silver_schema, silver_table, 
                       load_type, increment_col):
    """
    Returns SQL query for either full load or incremental load.
    """
    final_table_exists = spark.catalog.tableExists(f"{silver_catalog}.{silver_schema}.{silver_table}")

    if not final_table_exists or load_type.upper() != 'INCREMENTAL':
        # Full load
        return f"""
            SELECT * FROM {source_catalog}.{source_schema}.{source_table}
        """
    else:
        # Incremental load
        max_val_query = f"""
            SELECT COALESCE(MAX({increment_col}), '1900-01-01') AS max_val
            FROM {silver_catalog}.{silver_schema}.{silver_table}
        """
        max_val = spark.sql(max_val_query).collect()[0]["max_val"]

        return f"""
            SELECT * FROM {source_catalog}.{source_schema}.{source_table}
            WHERE {increment_col} > '{max_val}'
        """


# ----------------------------------------
# 🛠️ Function: Merge SCD2 with Audit Logging
# ----------------------------------------
def merge_scd2_with_audit(staging_df, primary_keys, increment_col, silver_table):
    process_time = spark.sql("SELECT current_timestamp()").collect()[0][0]
    inserted_rows, updated_rows = 0, 0
    status, message = "SUCCESS", ""
    pipeline_id = get_pipeline_identifier()

    try:
        # Add SCD2 columns
        staged = staging_df.withColumn("scd_start_date", current_timestamp()) \
                           .withColumn("scd_end_date", lit(None).cast("timestamp")) \
                           .withColumn("scd_is_current", lit(True))

        final_table_exists = spark.catalog.tableExists(silver_table)
        scd_columns = ["scd_start_date", "scd_end_date", "scd_is_current", "etl_created_at"]
        data_columns = [c for c in staged.columns if c not in scd_columns + primary_keys]

        if not final_table_exists:
            print(f"🆕 Creating table {silver_table} as it does not exist.")
            staged.write.format("delta").mode("overwrite").saveAsTable(silver_table)
            inserted_rows = staged.count()
        else:
            staged.createOrReplaceTempView("staging_data")

            # Step 1: Expire existing records if changed
            updates = spark.sql(f"""
                SELECT t.*
                FROM {silver_table} t
                JOIN staging_data s
                ON {" AND ".join([f"t.{k} = s.{k}" for k in primary_keys])}
                WHERE t.scd_is_current = true
                AND ({' OR '.join([f"t.{col} <> s.{col}" for col in data_columns])})
            """)
            updated_rows = updates.count()

            spark.sql(f"""
                MERGE INTO {silver_table} t
                USING staging_data s
                ON {" AND ".join([f"t.{k} = s.{k}" for k in primary_keys])}
                AND t.scd_is_current = true
                WHEN MATCHED AND (
                    {" OR ".join([f"t.{col} <> s.{col}" for col in data_columns])}
                ) THEN
                    UPDATE SET t.scd_end_date = current_timestamp(), t.scd_is_current = false
            """)

            # Step 2: Insert new rows
            new_rows = spark.sql(f"""
                SELECT s.*
                FROM staging_data s
                LEFT ANTI JOIN {silver_table} t
                ON {" AND ".join([f"t.{k} = s.{k}" for k in primary_keys])}
                AND t.scd_is_current = true
            """)
            inserted_rows = new_rows.count()

            if inserted_rows > 0:
                new_rows.write.format("delta").mode("append").saveAsTable(silver_table)

    except Exception as e:
        status = "FAILURE"
        message = str(e)
    
    finally:
        # Write audit log
        audit_row = [(pipeline_id, silver_table, process_time, inserted_rows, updated_rows, status, message)]
        audit_cols = ["pipeline_id", "table_name", "process_time", "inserted_rows", "updated_rows", "status", "message"]

        spark.createDataFrame(audit_row, audit_cols) \
             .write.option("mergeSchema", "true").mode("append") \
             .saveAsTable("safra_catalog.bronze_etl_fm.audit_log_hdfc_life")


# ----------------------------------------
# 🚀 Main Orchestration Function
# ----------------------------------------
def run_pipeline():
    # Read widget values
    source_table = dbutils.widgets.get("source_table_name")
    source_schema = dbutils.widgets.get("source_schema")
    source_catalog = dbutils.widgets.get("source_catalog")

    silver_table = dbutils.widgets.get("silver_table_name")
    silver_schema = dbutils.widgets.get("silver_schema")
    silver_catalog = dbutils.widgets.get("silver_catalog")

    increment_col = dbutils.widgets.get("incremental_key")
    primary_keys = dbutils.widgets.get("primary_key").split(",")
    load_type = dbutils.widgets.get("load_type")

    # Build query
    query = build_source_query(source_catalog, source_schema, source_table,
                               silver_catalog, silver_schema, silver_table,
                               load_type, increment_col)
    print(f"✅ Source Query:\n{query}")

    # Extract Data
    df = spark.sql(query)

    # Target table full name
    silver_table_full = f"{silver_catalog}.{silver_schema}.{silver_table}"

    # Apply SCD2 Merge with Audit Logging
    merge_scd2_with_audit(df, primary_keys, increment_col, silver_table_full)


# ----------------------------------------
# ▶️ Execute Pipeline
# ----------------------------------------
run_pipeline()
