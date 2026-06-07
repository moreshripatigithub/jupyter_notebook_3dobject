# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC Sample data{Incremental}

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS safra_catalog.config_etl_fm.employee_hdfc (
# MAGIC     EmployeeID INT,
# MAGIC     FirstName STRING,
# MAGIC     LastName STRING,
# MAGIC     Email STRING,
# MAGIC     PhoneNumber STRING,
# MAGIC     HireDate DATE,
# MAGIC     JobTitle STRING,
# MAGIC     DepartmentID INT,
# MAGIC     Salary DECIMAL(10, 2),
# MAGIC     Status STRING,
# MAGIC     CreatedAt TIMESTAMP,
# MAGIC     UpdatedAt TIMESTAMP,
# MAGIC     is_deleted  string
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO safra_catalog.config_etl_fm.employee_hdfc (
# MAGIC     EmployeeID, FirstName, LastName, Email, PhoneNumber,
# MAGIC     HireDate, JobTitle, DepartmentID, Salary, Status, CreatedAt, UpdatedAt,is_deleted 
# MAGIC )
# MAGIC VALUES 
# MAGIC     (1, 'Alice', 'Smith', 'alice.smith@example.com', '123-456-7890', '2022-05-10', 'Software Engineer', 101, 85000.00, 'Active', current_timestamp(), current_timestamp(),'false'),
# MAGIC     (2, 'Bob', 'Johnson', 'bob.johnson@example.com', '234-567-8901', '2021-03-15', 'Data Analyst', 102, 70000.00, 'Active', current_timestamp(), current_timestamp(),'false'),
# MAGIC     (3, 'tom', 'Johnson', 'bob.johnson@example.com', '234-567-8901', '2021-03-15', 'Data Analyst', 102, 70000.00, 'Active', current_timestamp(), current_timestamp(),'false')
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from safra_catalog.config_etl_fm.employee_hdfc;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC INSERT INTO safra_catalog.config_etl_fm.employee_hdfc (
# MAGIC     EmployeeID, FirstName, LastName, Email, PhoneNumber,
# MAGIC     HireDate, JobTitle, DepartmentID, Salary, Status, CreatedAt, UpdatedAt,is_deleted 
# MAGIC )
# MAGIC VALUES 
# MAGIC     (4, 'sham', 'Smith', 'alice.smith@example.com', '123-456-7890', '2022-05-10', 'Software Engineer', 1, 85000.00, 'Active', current_timestamp(), current_timestamp(),'true'),
# MAGIC     (6, 'tom', 'Johnson', 'bob.johnson@example.com', '234-567-8901', '2021-03-15', 'Data Analyst', 102, 70000.00, 'Active', current_timestamp(), current_timestamp(),'false')
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table safra_catalog.config_etl_fm.employee_hdfc;
# MAGIC drop table safra_catalog.config_etl_fm.tbl_bl_employee_hdfc;
# MAGIC drop table safra_catalog.config_etl_fm.audit_log_hdfc;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from safra_catalog.config_etl_fm.employee_hdfc

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC UPDATE safra_catalog.config_etl_fm.employee_hdfc
# MAGIC SET 
# MAGIC     JobTitle = 'Senior Software Engineer',
# MAGIC     Salary = 85000.00,
# MAGIC     UpdatedAt = current_timestamp()
# MAGIC WHERE 
# MAGIC     EmployeeID = 2;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO safra_catalog.config_etl_fm.employee_hdfc (
# MAGIC     EmployeeID, FirstName, LastName, Email, PhoneNumber,
# MAGIC     HireDate, JobTitle, DepartmentID, Salary, Status, CreatedAt, UpdatedAt
# MAGIC )
# MAGIC VALUES 
# MAGIC     (3, 'jhon', 'Smith', 'Brian.smith@example.com', '123-456-7890', '2022-05-10', 'Software Engineer', 104, 85000.00, 'Active', current_timestamp(), current_timestamp())

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS safra_catalog.config_etl_fm.config_hdfc (
# MAGIC     
# MAGIC     source_catalog      STRING NOT NULL,
# MAGIC     source_schema       STRING NOT NULL,
# MAGIC     source_table_name   STRING NOT NULL,
# MAGIC
# MAGIC     bronze_catalog      STRING NOT NULL,
# MAGIC     bronze_schema       STRING NOT NULL,
# MAGIC     bronze_table_name   STRING NOT NULL,
# MAGIC
# MAGIC     quarantine_catalog      STRING NOT NULL,
# MAGIC     quarantine_schema       STRING NOT NULL,
# MAGIC     quarantine_table_name   STRING NOT NULL,
# MAGIC
# MAGIC     silver_catalog      STRING NOT NULL,
# MAGIC     silver_schema       STRING NOT NULL,
# MAGIC     silver_table_name   STRING NOT NULL,
# MAGIC
# MAGIC     gold_catalog      STRING NOT NULL,
# MAGIC     gold_schema       STRING NOT NULL,
# MAGIC     gold_table_name   STRING NOT NULL,
# MAGIC
# MAGIC     primary_key         STRING,
# MAGIC     incremental_key     STRING,
# MAGIC     load_type           STRING NOT NULL,          -- FULL, INCREMENTAL, etc.
# MAGIC
# MAGIC     is_active           BOOLEAN,                  -- default set manually
# MAGIC     created_at          TIMESTAMP,                -- set manually
# MAGIC     updated_at          TIMESTAMP,
# MAGIC     deleted_flag        string
# MAGIC
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO safra_catalog.config_etl_fm.config_hdfc (
# MAGIC     source_catalog, source_schema, source_table_name,
# MAGIC     bronze_catalog, bronze_schema, bronze_table_name,
# MAGIC     quarantine_catalog, quarantine_schema, quarantine_table_name,
# MAGIC     silver_catalog, silver_schema, silver_table_name,
# MAGIC     gold_catalog, gold_schema, gold_table_name,
# MAGIC     primary_key, incremental_key, load_type,
# MAGIC     is_active, created_at, updated_at,deleted_flag
# MAGIC )
# MAGIC VALUES (
# MAGIC     'safra_catalog', 'config_etl_fm', 'employee_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_bl_employee_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_ql_employee_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_sl_employee_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_gl_employee_hdfc',
# MAGIC     'EmployeeID', 'UpdatedAt', 'INCREMENTAL',
# MAGIC     true, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(),'is_deleted'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from safra_catalog.config_etl_fm.config_hdfc;

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table   safra_catalog.config_etl_fm.config_hdfc

# COMMAND ----------

# MAGIC %md
# MAGIC Sample data (FL)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE safra_catalog.config_etl_fm.sales_data_hdfc (
# MAGIC     sale_id        INT,
# MAGIC     product_name   STRING,
# MAGIC     quantity       INT,
# MAGIC     price          DECIMAL(10, 2),
# MAGIC     sale_date      DATE,
# MAGIC     region         STRING,
# MAGIC     CreatedAt      TIMESTAMP,
# MAGIC     update_time    TIMESTAMP
# MAGIC )
# MAGIC USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO safra_catalog.config_etl_fm.sales_data_hdfc (sale_id, product_name, quantity, price, sale_date, region,CreatedAt , update_time)
# MAGIC VALUES
# MAGIC     (1, 'Laptop',         2, 1200.00, DATE '2024-11-15', 'North America', CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP()),
# MAGIC     (2, 'Smartphone',     5,  699.99, DATE '2024-11-16', 'Europe',         CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP()),
# MAGIC     (3, 'Headphones',     3,  199.95, DATE '2024-11-17', 'Asia',           CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP()),
# MAGIC     (4, 'Monitor',        1,  299.99, DATE '2024-11-18', 'South America',  CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP()),
# MAGIC     (5, 'Keyboard',       4,   89.99, DATE '2024-11-19', 'North America',  CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP()),
# MAGIC     (6, 'Tablet',         2,  399.00, DATE '2024-11-20', 'Africa',         CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP())
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC --insert into config table
# MAGIC
# MAGIC INSERT INTO safra_catalog.config_etl_fm.config_hdfc (
# MAGIC     source_catalog, source_schema, source_table_name,
# MAGIC     bronze_catalog, bronze_schema, bronze_table_name,
# MAGIC     quarantine_catalog, quarantine_schema, quarantine_table_name,
# MAGIC     silver_catalog, silver_schema, silver_table_name,
# MAGIC     gold_catalog, gold_schema, gold_table_name,
# MAGIC     primary_key, incremental_key, load_type,
# MAGIC     is_active, created_at, updated_at,deleted_flag
# MAGIC )
# MAGIC VALUES (
# MAGIC     'safra_catalog', 'config_etl_fm', 'sales_data_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_bl_sales_data_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_ql_sales_data_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_sl_sales_data_hdfc',
# MAGIC     'safra_catalog', 'config_etl_fm', 'tbl_sales_data_hdfc',
# MAGIC     'sale_id', 'update_time', 'INCREMENTAL',
# MAGIC     true, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(),'aaa'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table safra_catalog.config_etl_fm.sales_data_hdfc

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from safra_catalog.config_etl_fm.sales_data_hdfc

# COMMAND ----------

# MAGIC %md
# MAGIC for add config table for sales_data in created config table
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC check for full_load [updating value and inserting]

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO safra_catalog.config_etl_fm.sales_data_hdfc (sale_id, product_name, quantity, price, sale_date, region,CreatedAt , update_time)
# MAGIC VALUES
# MAGIC     (10, 'Lp',         2, 1200.00, DATE '2024-11-15', 'North America', CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP()),
# MAGIC     (9, 'Smartphone',     5,  699.99, DATE '2024-11-16', 'Europe',         CURRENT_TIMESTAMP(),CURRENT_TIMESTAMP())