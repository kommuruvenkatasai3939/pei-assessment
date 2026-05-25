# Databricks notebook source
# MAGIC %md
# MAGIC # E-commerce Sales Data Processing Pipeline

# COMMAND ----------

# DBTITLE 1,Install Dependencies
# Install required dependency for reading Excel files
%pip install openpyxl -q

# COMMAND ----------

# DBTITLE 1,Setup and Configuration
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, round as spark_round, year, regexp_replace, trim,
    to_date, when, lit, sum as spark_sum, count
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, LongType, DateType
)
import os

# Determine base directory (works in both Databricks notebooks and local VS Code)
try:
    # Local script execution (e.g., VS Code)
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
except NameError:
    # Databricks notebook (no __file__ defined)
    BASE_DIR = os.getcwd()

# Source file paths (relative to notebook/script location)
BASE_PATH = os.path.join(BASE_DIR, "source_files")
ORDERS_PATH = os.path.join(BASE_PATH, "Orders.json")
PRODUCTS_PATH = os.path.join(BASE_PATH, "Products.csv")
CUSTOMERS_PATH = os.path.join(BASE_PATH, "Customer.xlsx")

print(f"Base dir:  {BASE_DIR}")
print(f"Config loaded.")
print(f"  Orders:    {ORDERS_PATH}")
print(f"  Products:  {PRODUCTS_PATH}")
print(f"  Customers: {CUSTOMERS_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1: Create raw tables for each source dataset

# COMMAND ----------

# DBTITLE 1,Raw Table Loading Functions
def standardize_column_names(df: DataFrame) -> DataFrame:
    """Convert column names to snake_case (e.g. 'Order Date' -> 'order_date')."""
    for col_name in df.columns:
        new_name = col_name.lower().replace(" ", "_").replace("-", "_")
        if new_name != col_name:
            df = df.withColumnRenamed(col_name, new_name)
    return df


def load_raw_orders(spark: SparkSession, file_path: str) -> DataFrame:
    """Load Orders.json. Uses 'file:' prefix for workspace filesystem access."""
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Orders file not found at: {file_path}")
    df = spark.read.option("multiline", "true").json(f"file:{file_path}")
    return standardize_column_names(df)


def load_raw_products(spark: SparkSession, file_path: str) -> DataFrame:
    """Load Products.csv. Uses 'file:' prefix for workspace filesystem access"""
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Products file not found at: {file_path}")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"file:{file_path}")
    return standardize_column_names(df)


def load_raw_customers(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Load Customer.xlsx via pandas (Spark can't read xlsx natively).
    Had to cast phone to str - Arrow was failing on mixed types.
    """
    import pandas as pd

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Customers file not found at: {file_path}")

    pandas_df = pd.read_excel(file_path)
    pandas_df['phone'] = pandas_df['phone'].astype(str)  # fix Arrow conversion
    pandas_df.columns = [c.lower().replace(" ", "_").replace("-", "_") for c in pandas_df.columns]

    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("postal_code", LongType(), True),
        StructField("region", StringType(), True),
    ])
    return spark.createDataFrame(pandas_df, schema=schema)

# COMMAND ----------

# DBTITLE 1,Execute Raw Table Creation
# Load all raw tables
raw_orders_df = load_raw_orders(spark, ORDERS_PATH)
raw_products_df = load_raw_products(spark, PRODUCTS_PATH)
raw_customers_df = load_raw_customers(spark, CUSTOMERS_PATH)

# Register temp views so SQL cells can access them
raw_orders_df.createOrReplaceTempView("raw_orders")
raw_products_df.createOrReplaceTempView("raw_products")
raw_customers_df.createOrReplaceTempView("raw_customers")

print(f"Counts: \n{raw_orders_df.count()} orders \n{raw_products_df.count()} products \n{raw_customers_df.count()} customers")

# COMMAND ----------

# display(raw_orders_df)
# display(raw_products_df)
# display(raw_customers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2: Create an enriched table for customers and products 
# MAGIC Clean and join raw data:
# MAGIC - Customer names: remove special chars, digits, collapse whitespace
# MAGIC - Order dates: parse from `d/M/yyyy` to proper `DateType`
# MAGIC - Profit: round to 2dp
# MAGIC - Join orders with customer + product dimensions

# COMMAND ----------

# DBTITLE 1,Data Cleaning and Transformation Functions
def clean_customer_name(df: DataFrame) -> DataFrame:
    """
    Strip special chars and digits from names, collapse whitespace.
    Not perfect - names like "O'Brien" lose the apostrophe.
    """
    cleaned = df.withColumn("customer_name", regexp_replace(col("customer_name"), r"[^a-zA-Z\s]", ""))
    cleaned = cleaned.withColumn("customer_name", trim(regexp_replace(col("customer_name"), r"\s+", " ")))
    return cleaned


def parse_order_dates(df: DataFrame) -> DataFrame:
    """Parse date strings (d/M/yyyy) to proper DateType."""
    return (df
        .withColumn("order_date", to_date(col("order_date"), "d/M/yyyy"))
        .withColumn("ship_date", to_date(col("ship_date"), "d/M/yyyy"))
    )


def round_profit(df: DataFrame) -> DataFrame:
    return df.withColumn("profit", spark_round(col("profit"), 2))


def add_order_year(df: DataFrame) -> DataFrame:
    return df.withColumn("order_year", year(col("order_date")))

# COMMAND ----------

# DBTITLE 1,Enriched Table - Customers and Products
def create_enriched_customers_products(customers_df, products_df):
    """Clean customers and deduplicate products."""
    clean_customers = clean_customer_name(customers_df)

    enriched_customers = clean_customers.select(
        "customer_id", "customer_name", "segment", "country", "city", "state", "region"
    )

    # NOTE: Products.csv has same product_id appearing in multiple states.
    # Without dedup here, the join in enriched_orders blows up from 9994 to ~10337 rows.
    enriched_products = (products_df
        .select(
            col("product_id"),
            col("category").alias("product_category"),
            col("sub_category").alias("product_sub_category"),
            col("product_name")
        )
        .dropDuplicates(["product_id"])
    )

    return enriched_customers, enriched_products


enriched_customers_df, enriched_products_df = create_enriched_customers_products(
    raw_customers_df, raw_products_df
)
enriched_customers_df.createOrReplaceTempView("enriched_customers")
enriched_products_df.createOrReplaceTempView("enriched_products")

print(f"Enriched: {enriched_customers_df.count()} customers, {enriched_products_df.count()} products (deduped)")
display(enriched_customers_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3: Create an enriched table which has 
# MAGIC - ### order information 
# MAGIC     - #### Profit rounded to 2 decimal places
# MAGIC - ### Customer name and country
# MAGIC - ### Product category and sub category

# COMMAND ----------

# DBTITLE 1,Enriched Table - Orders with Customer and Product Details
def create_enriched_orders(orders_df, customers_df, products_df):
    """
    Main enrichment step: parse dates, round profit, join dimensions.
    Using left joins so we don't lose orders with bad IDs.
    """
    orders = parse_order_dates(orders_df)
    orders = round_profit(orders)
    orders = add_order_year(orders)

    orders = orders.join(
        customers_df.select("customer_id", "customer_name", "country"),
        on="customer_id", how="left"
    )
    orders = orders.join(
        products_df.select("product_id", "product_category", "product_sub_category"),
        on="product_id", how="left"
    )

    return orders.select(
        "row_id", "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "customer_name", "country",
        "product_id", "product_category", "product_sub_category",
        "quantity", "price", "discount", "profit", "order_year"
    )


enriched_orders_df = create_enriched_orders(
    raw_orders_df, enriched_customers_df, enriched_products_df
)
enriched_orders_df.createOrReplaceTempView("enriched_orders")

print(f"Enriched Orders: {enriched_orders_df.count()} records")
display(enriched_orders_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4: Create an aggregate table that shows profit by 
# MAGIC - ### Year
# MAGIC - ### Product Category
# MAGIC - ### Product Sub Category
# MAGIC - ### Customer

# COMMAND ----------

# DBTITLE 1,Aggregate Table - Profit Summary
def create_profit_aggregate(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate profit by year + category + sub_category + customer."""
    return (enriched_orders
        .groupBy("order_year", "product_category", "product_sub_category", "customer_name")
        .agg(
            spark_round(spark_sum("profit"), 2).alias("total_profit"),
            spark_sum("quantity").alias("total_quantity"),
            count("order_id").alias("order_count")
        )
        .orderBy("order_year", "product_category", "product_sub_category", "customer_name")
    )


agg_profit_df = create_profit_aggregate(enriched_orders_df)
agg_profit_df.createOrReplaceTempView("agg_profit_summary")

print(f"Aggregate: {agg_profit_df.count()} rows")
display(agg_profit_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5: Using SQL output the following aggregates
# MAGIC - ### Profit by Year
# MAGIC - ### Profit by Year + Product Category
# MAGIC - ### Profit by Customer
# MAGIC - ### Profit by Customer + Year

# COMMAND ----------

# DBTITLE 1,SQL Output - Profit by Year
# MAGIC %sql
# MAGIC -- Profit by Year
# MAGIC SELECT 
# MAGIC     order_year AS year,
# MAGIC     ROUND(SUM(profit), 2) AS total_profit,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders
# MAGIC FROM enriched_orders
# MAGIC GROUP BY order_year
# MAGIC ORDER BY order_year

# COMMAND ----------

# DBTITLE 1,SQL Output - Profit by Year and Product Category
# MAGIC %sql
# MAGIC -- Profit by Year + Product Category
# MAGIC SELECT 
# MAGIC     order_year AS year,
# MAGIC     product_category,
# MAGIC     ROUND(SUM(profit), 2) AS total_profit,
# MAGIC     COUNT(*) AS order_lines
# MAGIC FROM enriched_orders
# MAGIC GROUP BY order_year, product_category
# MAGIC ORDER BY order_year, total_profit DESC

# COMMAND ----------

# DBTITLE 1,SQL Output - Profit by Customer
# MAGIC %sql
# MAGIC -- Profit by Customer
# MAGIC SELECT 
# MAGIC     customer_name,
# MAGIC     country,
# MAGIC     ROUND(SUM(profit), 2) AS total_profit,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders
# MAGIC FROM enriched_orders
# MAGIC GROUP BY customer_name, country
# MAGIC ORDER BY total_profit DESC

# COMMAND ----------

# DBTITLE 1,SQL Output - Profit by Customer and Year
# MAGIC %sql
# MAGIC -- Profit by Customer + Year
# MAGIC SELECT 
# MAGIC     customer_name,
# MAGIC     order_year AS year,
# MAGIC     ROUND(SUM(profit), 2) AS total_profit,
# MAGIC     COUNT(DISTINCT order_id) AS total_orders
# MAGIC FROM enriched_orders
# MAGIC GROUP BY customer_name, order_year
# MAGIC ORDER BY customer_name, year