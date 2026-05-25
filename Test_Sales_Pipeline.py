# Databricks notebook source
# MAGIC %md
# MAGIC # Test Suite: E-commerce Sales Pipeline

# COMMAND ----------

# DBTITLE 1,Import Pipeline Functions via %run
# MAGIC %run "./Ecommerce Sales Pipeline"

# COMMAND ----------

# DBTITLE 1,Test Framework Setup
# MAGIC %pip install ipytest -q
# MAGIC import pytest
# MAGIC import ipytest
# MAGIC import sys
# MAGIC import re
# MAGIC import types
# MAGIC from datetime import date
# MAGIC from pyspark.sql.types import DateType
# MAGIC
# MAGIC ipytest.autoconfig()
# MAGIC ipytest.config(
# MAGIC     coverage=False,
# MAGIC     addopts=[
# MAGIC         "-v",
# MAGIC         "--tb=short",
# MAGIC         "--no-header",
# MAGIC         "-W",
# MAGIC         "ignore::DeprecationWarning",
# MAGIC         "-W",
# MAGIC         "ignore::coverage.exceptions.CoverageWarning",
# MAGIC         "-p",
# MAGIC         "no:cacheprovider",
# MAGIC     ],
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # Session fixtures - expensive objects created once
# MAGIC @pytest.fixture(scope="session")
# MAGIC def spark_session():
# MAGIC     return spark
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def raw_orders():
# MAGIC     return raw_orders_df
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def raw_products():
# MAGIC     return raw_products_df
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def raw_customers():
# MAGIC     return raw_customers_df
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def enriched_customers():
# MAGIC     return enriched_customers_df
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def enriched_products():
# MAGIC     return enriched_products_df
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def enriched_orders():
# MAGIC     return enriched_orders_df
# MAGIC
# MAGIC
# MAGIC @pytest.fixture(scope="session")
# MAGIC def agg_profit():
# MAGIC     return agg_profit_df
# MAGIC
# MAGIC
# MAGIC # Function fixtures - fresh data each time
# MAGIC @pytest.fixture
# MAGIC def dirty_names_df(spark_session):
# MAGIC     """Covers: special chars, digits, symbols, clean input, whitespace, apostrophes, empty."""
# MAGIC     return spark_session.createDataFrame(
# MAGIC         [
# MAGIC             ("C001", "Ad.       ..am Hart"),
# MAGIC             ("C002", "Gary567 Hansen"),
# MAGIC             ("C003", "Pete@#$ Takahito"),
# MAGIC             ("C004", "John Smith"),
# MAGIC             ("C005", "  Maria   Garcia  "),
# MAGIC             ("C006", "O'Brien123"),
# MAGIC             ("C007", ""),
# MAGIC         ],
# MAGIC         ["customer_id", "customer_name"],
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC @pytest.fixture
# MAGIC def dates_df(spark_session):
# MAGIC     return spark_session.createDataFrame(
# MAGIC         [
# MAGIC             ("1", "21/8/2016", "25/8/2016"),
# MAGIC             ("2", "3/10/2014", "3/10/2014"),
# MAGIC             ("3", "27/11/2016", "30/11/2016"),
# MAGIC             ("4", "1/1/2015", "5/1/2015"),
# MAGIC             ("5", "31/12/2017", "31/12/2017"),
# MAGIC         ],
# MAGIC         ["row_id", "order_date", "ship_date"],
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC @pytest.fixture
# MAGIC def profits_df(spark_session):
# MAGIC     return spark_session.createDataFrame(
# MAGIC         [
# MAGIC             (1, 63.6899999),
# MAGIC             (2, -14.925),
# MAGIC             (3, 0.0),
# MAGIC             (4, 100.005),
# MAGIC             (5, -378.4),
# MAGIC             (6, 5.555),
# MAGIC         ],
# MAGIC         ["row_id", "profit"],
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC @pytest.fixture
# MAGIC def mock_orders(spark_session):
# MAGIC     """Two orders: one matches CUST-001, one has unknown customer."""
# MAGIC     return spark_session.createDataFrame(
# MAGIC         [
# MAGIC             (
# MAGIC                 1,
# MAGIC                 "ORD-001",
# MAGIC                 "1/1/2020",
# MAGIC                 "5/1/2020",
# MAGIC                 "Standard",
# MAGIC                 "CUST-001",
# MAGIC                 "PROD-001",
# MAGIC                 1,
# MAGIC                 10.0,
# MAGIC                 0.0,
# MAGIC                 5.0,
# MAGIC             ),
# MAGIC             (
# MAGIC                 2,
# MAGIC                 "ORD-002",
# MAGIC                 "15/6/2020",
# MAGIC                 "20/6/2020",
# MAGIC                 "Express",
# MAGIC                 "UNKNOWN-ID",
# MAGIC                 "PROD-001",
# MAGIC                 2,
# MAGIC                 20.0,
# MAGIC                 0.1,
# MAGIC                 8.5,
# MAGIC             ),
# MAGIC         ],
# MAGIC         [
# MAGIC             "row_id",
# MAGIC             "order_id",
# MAGIC             "order_date",
# MAGIC             "ship_date",
# MAGIC             "ship_mode",
# MAGIC             "customer_id",
# MAGIC             "product_id",
# MAGIC             "quantity",
# MAGIC             "price",
# MAGIC             "discount",
# MAGIC             "profit",
# MAGIC         ],
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC @pytest.fixture
# MAGIC def mock_customers(spark_session):
# MAGIC     return spark_session.createDataFrame(
# MAGIC         [
# MAGIC             ("CUST-001", "John Doe", "Consumer", "US", "NY", "NY", "East"),
# MAGIC         ],
# MAGIC         [
# MAGIC             "customer_id",
# MAGIC             "customer_name",
# MAGIC             "segment",
# MAGIC             "country",
# MAGIC             "city",
# MAGIC             "state",
# MAGIC             "region",
# MAGIC         ],
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC @pytest.fixture
# MAGIC def mock_products(spark_session):
# MAGIC     return spark_session.createDataFrame(
# MAGIC         [
# MAGIC             ("PROD-001", "Tech", "Gadgets", "Widget"),
# MAGIC         ],
# MAGIC         ["product_id", "product_category", "product_sub_category", "product_name"],
# MAGIC     )

# COMMAND ----------

# DBTITLE 1,Test Suite 1 - TestRawLayer
class TestRawLayer:
    """Validates raw data loading: schema, counts, naming conventions."""

    # Check that each raw table has the expected columns
    @pytest.mark.parametrize("df_fixture,expected_columns", [
        ("raw_orders", {"row_id", "order_id", "order_date", "ship_date",
                       "ship_mode", "customer_id", "product_id",
                       "quantity", "price", "discount", "profit"}),
        ("raw_products", {"product_id", "category", "sub_category",
                         "product_name", "state", "price_per_product"}),
        ("raw_customers", {"customer_id", "customer_name", "email", "phone",
                          "address", "segment", "country", "city",
                          "state", "postal_code", "region"}),
    ], ids=["orders", "products", "customers"])
    def test_schema(self, df_fixture, expected_columns, request):
        df = request.getfixturevalue(df_fixture)
        assert set(df.columns) == expected_columns

    # Ensure no table loaded empty
    @pytest.mark.parametrize("df_fixture", ["raw_orders", "raw_products", "raw_customers"])
    def test_not_empty(self, df_fixture, request):
        assert request.getfixturevalue(df_fixture).count() > 0

    # All columns should follow snake_case after standardization
    @pytest.mark.parametrize("df_fixture", ["raw_orders", "raw_products", "raw_customers"])
    def test_snake_case_columns(self, df_fixture, request):
        df = request.getfixturevalue(df_fixture)
        for c in df.columns:
            assert re.match(r'^[a-z][a-z0-9_]*$', c), f"'{c}' not snake_case"

    # Customer IDs must be unique in source
    def test_customer_ids_unique(self, raw_customers):
        total = raw_customers.count()
        distinct = raw_customers.select("customer_id").distinct().count()
        assert total == distinct, f"{total - distinct} duplicate customer IDs"

    # After dedup, product_ids should be unique
    def test_products_deduped(self, enriched_products):
        total = enriched_products.count()
        distinct = enriched_products.select("product_id").distinct().count()
        assert total == distinct

    # Should raise FileNotFoundError for invalid path
    def test_bad_path_raises(self, spark_session):
        with pytest.raises(FileNotFoundError):
            load_raw_orders(spark_session, "/nonexistent/orders.json")

# COMMAND ----------

# DBTITLE 1,Test Suite 2 - TestTransformations
class TestTransformations:
    """Unit tests for individual transformation functions using controlled dummy data."""

    # Name Cleaning
    @pytest.mark.parametrize("cid,expected", [
        ("C001", "Ad am Hart"),
        ("C002", "Gary Hansen"),
        ("C003", "Pete Takahito"),
        ("C004", "John Smith"),
        ("C005", "Maria Garcia"),
        ("C006", "OBrien"),
        ("C007", ""),
    ], ids=["special_chars", "digits", "symbols", "clean", "spaces", "apostrophe", "empty"])
    def test_name_cleaning(self, dirty_names_df, cid, expected):
        cleaned = clean_customer_name(dirty_names_df)
        result = cleaned.filter(col("customer_id") == cid).collect()[0]["customer_name"]
        assert result == expected, f"Got '{result}'"

    # Null names shouldn't crash the function
    def test_null_name_handling(self, spark_session):
        df = spark_session.createDataFrame([("X", None), ("Y", "OK")], ["customer_id", "customer_name"])
        assert clean_customer_name(df).count() == 2

    # Date Parsing
    @pytest.mark.parametrize("row_id,exp_order,exp_ship", [
        ("1", date(2016, 8, 21), date(2016, 8, 25)),
        ("2", date(2014, 10, 3), date(2014, 10, 3)),
        ("3", date(2016, 11, 27), date(2016, 11, 30)),
        ("4", date(2015, 1, 1), date(2015, 1, 5)),
        ("5", date(2017, 12, 31), date(2017, 12, 31)),
    ], ids=["single_digit", "october", "double_digit", "jan_1", "dec_31"])
    def test_date_parse(self, dates_df, row_id, exp_order, exp_ship):
        parsed = parse_order_dates(dates_df)
        row = parsed.filter(col("row_id") == row_id).collect()[0]
        assert row["order_date"] == exp_order
        assert row["ship_date"] == exp_ship

    # Output columns should be DateType, not strings
    def test_date_output_type(self, dates_df):
        schema = {f.name: f.dataType for f in parse_order_dates(dates_df).schema.fields}
        assert isinstance(schema["order_date"], DateType)
        assert isinstance(schema["ship_date"], DateType)

    # Null date input should produce null output, not error
    def test_null_dates_dont_crash(self, spark_session):
        from pyspark.sql.types import StructType, StructField, StringType
        schema = StructType([
            StructField("row_id", StringType()),
            StructField("order_date", StringType()),
            StructField("ship_date", StringType()),
        ])
        df = spark_session.createDataFrame([("1", None, "1/1/2020")], schema=schema)
        result = parse_order_dates(df)
        assert result.count() == 1
        assert result.collect()[0]["order_date"] is None

    # Profit Rounding
    @pytest.mark.parametrize("row_id,expected", [
        (1, 63.69), (3, 0.0), (5, -378.4),
    ], ids=["standard", "zero", "already_rounded"])
    def test_rounding(self, profits_df, row_id, expected):
        result = round_profit(profits_df).filter(col("row_id") == row_id).collect()[0]["profit"]
        assert result == expected

    # Spark uses banker's rounding - allow for either result
    def test_negative_rounding(self, profits_df):
        result = round_profit(profits_df).filter(col("row_id") == 2).collect()[0]["profit"]
        assert result in (-14.93, -14.92)

    # Null profit should stay null after rounding
    def test_null_profit_stays_null(self, spark_session):
        from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
        schema = StructType([
            StructField("row_id", IntegerType()),
            StructField("profit", DoubleType()),
        ])
        df = spark_session.createDataFrame([(1, None)], schema=schema)
        assert round_profit(df).collect()[0]["profit"] is None

# COMMAND ----------

# DBTITLE 1,Test Suite 3 - TestEnrichedLayer
class TestEnrichedLayer:
    """Integration tests: joins, data quality, edge cases on the enriched table."""

    EXPECTED_COLS = {
        "row_id", "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "customer_name", "country",
        "product_id", "product_category", "product_sub_category",
        "quantity", "price", "discount", "profit", "order_year"
    }

    # Enriched table should have all 16 expected columns
    def test_columns(self, enriched_orders):
        assert set(enriched_orders.columns) == self.EXPECTED_COLS

    # Left join should preserve all raw orders (no record loss)
    def test_no_record_loss(self, raw_orders, enriched_orders):
        assert raw_orders.count() == enriched_orders.count()

    # Profit should have at most 2 decimal places after rounding
    def test_profit_max_2dp(self, enriched_orders):
        from pyspark.sql.functions import length, split
        decimals = (enriched_orders
            .select(col("profit").cast("string").alias("p"))
            .filter(col("p").contains("."))
            .withColumn("d", length(split(col("p"), "\\.")[1]))
        )
        max_d = decimals.agg({"d": "max"}).collect()[0][0]
        assert max_d is None or max_d <= 2

    # Years should be within a reasonable range
    def test_year_values_reasonable(self, enriched_orders):
        years = {r[0] for r in enriched_orders.select("order_year").distinct().collect() if r[0]}
        assert all(2010 <= y <= 2025 for y in years)

    # No digits or special chars should remain in cleaned names
    def test_names_are_clean(self, enriched_orders):
        names = enriched_orders.filter(col("customer_name").isNotNull()).select("customer_name").limit(50).collect()
        for row in names:
            assert re.match(r'^[a-zA-Z\s]*$', row[0]), f"Bad name: '{row[0]}'"

    # order_date should be DateType after parsing
    def test_date_type(self, enriched_orders):
        dtypes = {f.name: f.dataType for f in enriched_orders.schema.fields}
        assert isinstance(dtypes["order_date"], DateType)

    # Some nulls are expected (unmatched IDs) but should be under 5%
    def test_low_null_rate(self, enriched_orders):
        total = enriched_orders.count()
        nulls = enriched_orders.filter(col("customer_name").isNull()).count()
        pct = nulls / total * 100
        assert pct < 5, f"{pct:.1f}% null customer names ({nulls}/{total})"

    # Edge Cases
    # Orders with unknown customer_id should still be kept (left join)
    def test_unmatched_customer_kept(self, mock_orders, mock_customers, mock_products):
        result = create_enriched_orders(mock_orders, mock_customers, mock_products)
        assert result.count() == 2
        unmatched = result.filter(col("customer_id") == "UNKNOWN-ID").collect()[0]
        assert unmatched["customer_name"] is None

    # Orders with unknown product_id should still be kept
    def test_unmatched_product_kept(self, spark_session, mock_customers, mock_products):
        orders = spark_session.createDataFrame([
            (1, "O1", "1/1/2020", "5/1/2020", "S", "CUST-001", "BAD-PROD", 1, 10.0, 0.0, 5.0),
        ], ["row_id", "order_id", "order_date", "ship_date", "ship_mode",
            "customer_id", "product_id", "quantity", "price", "discount", "profit"])
        result = create_enriched_orders(orders, mock_customers, mock_products)
        assert result.collect()[0]["product_category"] is None

# COMMAND ----------

# DBTITLE 1,Test Suite 4 - TestAggregate
class TestAggregate:
    """Validates aggregate table correctness."""

    # Aggregate table should have exactly these 7 columns
    def test_agg_columns(self, agg_profit):
        expected = {"order_year", "product_category", "product_sub_category",
                    "customer_name", "total_profit", "total_quantity", "order_count"}
        assert set(agg_profit.columns) == expected

    def test_agg_not_empty(self, agg_profit):
        assert agg_profit.count() > 0

    # Total profit in aggregate should match sum from enriched_orders
    def test_profit_totals_match(self, enriched_orders, agg_profit):
        src = enriched_orders.agg(spark_round(spark_sum("profit"), 2).alias("t")).collect()[0]["t"]
        agg = agg_profit.agg(spark_round(spark_sum("total_profit"), 2).alias("t")).collect()[0]["t"]
        assert abs(src - agg) < 0.1

    # All years from enriched should appear in aggregate
    def test_all_years_present(self, enriched_orders, agg_profit):
        src_years = {r[0] for r in enriched_orders.select("order_year").distinct().collect() if r[0]}
        agg_years = {r[0] for r in agg_profit.select("order_year").distinct().collect() if r[0]}
        assert src_years == agg_years

    # Sum of order_count in aggregate should equal total enriched rows
    def test_order_count_consistent(self, enriched_orders, agg_profit):
        assert enriched_orders.count() == agg_profit.agg(spark_sum("order_count")).collect()[0][0]

    # Test with a single row to verify basic aggregation logic
    def test_single_row_aggregate(self, spark_session):
        single = spark_session.createDataFrame([
            (1, "O1", date(2020, 1, 1), date(2020, 1, 5), "S",
             "C1", "John", "US", "P1", "Tech", "Phones",
             1, 10.0, 0.0, 5.55, 2020),
        ], ["row_id", "order_id", "order_date", "ship_date", "ship_mode",
            "customer_id", "customer_name", "country", "product_id",
            "product_category", "product_sub_category",
            "quantity", "price", "discount", "profit", "order_year"])
        result = create_profit_aggregate(single)
        assert result.count() == 1
        assert result.collect()[0]["total_profit"] == 5.55

    # Test grouping logic with multiple years
    @pytest.mark.parametrize("yr,exp_profit,exp_count", [
        (2020, 15.75, 2), (2021, 3.0, 1),
    ])
    def test_multi_group_aggregate(self, spark_session, yr, exp_profit, exp_count):
        data = spark_session.createDataFrame([
            (1, "O1", date(2020, 1, 1), date(2020, 1, 5), "S", "C1", "J", "US", "P1", "T", "Ph", 1, 10.0, 0.0, 5.50, 2020),
            (2, "O2", date(2020, 2, 1), date(2020, 2, 5), "S", "C1", "J", "US", "P2", "T", "Ph", 2, 20.0, 0.0, 10.25, 2020),
            (3, "O3", date(2021, 1, 1), date(2021, 1, 5), "S", "C1", "J", "US", "P1", "T", "Ph", 1, 10.0, 0.0, 3.00, 2021),
        ], ["row_id", "order_id", "order_date", "ship_date", "ship_mode",
            "customer_id", "customer_name", "country", "product_id",
            "product_category", "product_sub_category",
            "quantity", "price", "discount", "profit", "order_year"])
        row = [r for r in create_profit_aggregate(data).collect() if r["order_year"] == yr][0]
        assert row["total_profit"] == exp_profit
        assert row["order_count"] == exp_count

# COMMAND ----------

# DBTITLE 1,Test Suite 5 - TestSQLOutputs
class TestSQLOutputs:
    """Validates SQL aggregate queries produce correct results."""

    # Each SQL aggregate query should return at least one row
    @pytest.mark.parametrize("query", [
        "SELECT order_year, ROUND(SUM(profit),2) t FROM enriched_orders GROUP BY order_year",
        "SELECT order_year, product_category, ROUND(SUM(profit),2) t FROM enriched_orders GROUP BY order_year, product_category",
        "SELECT customer_name, ROUND(SUM(profit),2) t FROM enriched_orders GROUP BY customer_name",
        "SELECT customer_name, order_year, ROUND(SUM(profit),2) t FROM enriched_orders GROUP BY customer_name, order_year",
    ], ids=["by_year", "by_year_cat", "by_customer", "by_customer_year"])
    def test_sql_queries_return_data(self, spark_session, query):
        assert spark_session.sql(query).count() > 0

    # SQL total should match PySpark total (cross-validation)
    def test_sql_vs_pyspark_totals(self, spark_session, enriched_orders):
        sql_t = spark_session.sql("SELECT ROUND(SUM(profit),2) t FROM enriched_orders").collect()[0]["t"]
        py_t = enriched_orders.agg(spark_round(spark_sum("profit"), 2).alias("t")).collect()[0]["t"]
        assert abs(sql_t - py_t) < 0.1

# COMMAND ----------

# DBTITLE 1,Final Test Summary
ipytest.run()