import pytest
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, BooleanType, DateType, DecimalType
import pandas as pd
from pandas.testing import assert_frame_equal
from src.main import (
    store_products_data,
    store_sales_order_header_data,
    store_sales_order_detail_data,
    product_master_transformations,
    sales_order_transformations
)
from datetime import date
from decimal import Decimal

from unittest.mock import patch

@patch("src.main.write_delta_table")
def test_store_products_data(mock_write, spark, tmp_path):
    data = [
        ("1", "True", "500", "375", "100.50", "150.00", "2.5"),
        ("2", "False", "10", "5", "10.00", "20.00", "0.5")
    ]
    columns = ["ProductID", "MakeFlag", "SafetyStockLevel", "ReorderPoint", "StandardCost", "ListPrice", "Weight"]
    df = spark.createDataFrame(data, columns)
    
    output_path = str(tmp_path)
    result_df = store_products_data(output_path, df)
    
    expected_schema = StructType([
        StructField("ProductID", IntegerType(), True),
        StructField("MakeFlag", BooleanType(), True),
        StructField("SafetyStockLevel", IntegerType(), True),
        StructField("ReorderPoint", IntegerType(), True),
        StructField("StandardCost", DecimalType(19, 4), True),
        StructField("ListPrice", DecimalType(19, 4), True),
        StructField("Weight", FloatType(), True)
    ])
    
    # Check schema by checking types of columns
    expected_data = [
        (1, True, 500, 375, Decimal("100.5000"), Decimal("150.0000"), 2.5),
        (2, False, 10, 5, Decimal("10.0000"), Decimal("20.0000"), 0.5)
    ]
    expected_df = spark.createDataFrame(expected_data, expected_schema)
    
    # Sort by ID to ensure order
    result_pd = result_df.orderBy("ProductID").toPandas()
    expected_pd = expected_df.orderBy("ProductID").toPandas()
    
    assert_frame_equal(result_pd, expected_pd)

@patch("src.main.write_delta_table")
def test_store_sales_order_header_data(mock_write, spark, tmp_path):
    data = [
        ("1001", "2023-01-01", "2023-01-05", "True", "1", "10", "100.00"),
        ("1002", "2023-02", "2023-02-05", "False", "2", "20", "50.50")
    ]
    columns = ["SalesOrderID", "OrderDate", "ShipDate", "OnlineOrderFlag", "CustomerID", "SalesPersonID", "Freight"]
    df = spark.createDataFrame(data, columns)
    
    output_path = str(tmp_path)
    result_df = store_sales_order_header_data(output_path, df)
    
    expected_data = [
        (1001, date(2023, 1, 1), date(2023, 1, 5), True, 1, 10, Decimal("100.0000")),
        (1002, date(2023, 2, 1), date(2023, 2, 5), False, 2, 20, Decimal("50.5000"))
    ]
    
    expected_schema = StructType([
        StructField("SalesOrderID", IntegerType(), True),
        StructField("OrderDate", DateType(), True),
        StructField("ShipDate", DateType(), True),
        StructField("OnlineOrderFlag", BooleanType(), True),
        StructField("CustomerID", IntegerType(), True),
        StructField("SalesPersonID", IntegerType(), True),
        StructField("Freight", DecimalType(19, 4), True)
    ])
    
    expected_df = spark.createDataFrame(expected_data, expected_schema)
    # Sort by ID to ensure order
    result_pd = result_df.orderBy("SalesOrderID").toPandas()
    expected_pd = expected_df.orderBy("SalesOrderID").toPandas()
    
    assert_frame_equal(result_pd, expected_pd)

@patch("src.main.write_delta_table")
def test_product_master_transformations(mock_write, spark, tmp_path):
    # Prepare data based on categories logic
    data = [
        (1, None, "Gloves", None), # Should become N/A, Clothing
        (2, "Red", "Helmets", None), # Should match Red, Accessories
        (3, "Blue", "Road Frames", None), # Should match Blue, Components (contains Frames)
        (4, "Black", "Saddles", None), # Should match Black, Components (in list)
        (5, None, "Other", "OriginalCategory") # Should match N/A, OriginalCategory
    ]
    columns = ["ProductID", "Color", "ProductSubCategoryName", "ProductCategoryName"]
    # Need to match the schema expected by the function
    # The function returns the full DF with transformations.
    
    df = spark.createDataFrame(data, columns)
    
    output_path = str(tmp_path)
    result_df = product_master_transformations(output_path, df)
    
    expected_data = [
        (1, "N/A", "Gloves", "Clothing"),
        (2, "Red", "Helmets", "Accessories"),
        (3, "Blue", "Road Frames", "Components"),
        (4, "Black", "Saddles", "Components"),
        (5, "N/A", "Other", "OriginalCategory")
    ]
    expected_df = spark.createDataFrame(expected_data, columns)
    
    # Sort by ID to ensure order
    result_pd = result_df.orderBy("ProductID").toPandas()
    expected_pd = expected_df.orderBy("ProductID").toPandas()
    
    assert_frame_equal(result_pd, expected_pd)

@patch("src.main.write_delta_table")
def test_sales_order_transformations(mock_write, spark, tmp_path):
    # Header data
    header_schema = StructType([
        StructField("SalesOrderID", IntegerType(), True),
        StructField("OrderDate", DateType(), True),
        StructField("ShipDate", DateType(), True),
        StructField("Freight", DecimalType(19, 4), True)
    ])
    header_data = [
        (1, date(2023, 10, 5), date(2023, 10, 9), Decimal("10.0000")),
        (2, date(2023, 10, 6), date(2023, 10, 7), Decimal("20.0000"))
    ]
    header_df = spark.createDataFrame(header_data, header_schema)
    
    # Detail data
    detail_schema = StructType([
        StructField("SalesOrderID", IntegerType(), True),
        StructField("SalesOrderDetailID", IntegerType(), True),
        StructField("OrderQty", IntegerType(), True),
        StructField("ProductID", IntegerType(), True),
        StructField("UnitPrice", DecimalType(19, 4), True),
        StructField("UnitPriceDiscount", DecimalType(19, 4), True)
    ])
    detail_data = [
        (1, 101, 2, 800, Decimal("100.0000"), Decimal("0.0000")),
        (2, 102, 1, 801, Decimal("50.0000"), Decimal("5.0000"))
    ]
    detail_df = spark.createDataFrame(detail_data, detail_schema)
    
    output_path = str(tmp_path)
    result_df = sales_order_transformations(output_path, header_df, detail_df)
    
    expected_data = [
        (1, 101, 2, 800, Decimal("100.0000"), Decimal("0.0000"), date(2023, 10, 5), date(2023, 10, 9), Decimal("10.0000"), 2, Decimal("200.0000")),
        (2, 102, 1, 801, Decimal("50.0000"), Decimal("5.0000"), date(2023, 10, 6), date(2023, 10, 7), Decimal("20.0000"), 0, Decimal("45.0000"))
    ]
    
    expected_schema = StructType([
        StructField("SalesOrderID", IntegerType(), True),
        StructField("SalesOrderDetailID", IntegerType(), True),
        StructField("OrderQty", IntegerType(), True),
        StructField("ProductID", IntegerType(), True),
        StructField("UnitPrice", DecimalType(19, 4), True),
        StructField("UnitPriceDiscount", DecimalType(19, 4), True),
        StructField("OrderDate", DateType(), True),
        StructField("ShipDate", DateType(), True),
        StructField("TotalOrderFreight", DecimalType(19, 4), True),
        StructField("LeadTimeInBusinessDays", IntegerType(), True),
        StructField("TotalLineExtendedPrice", DecimalType(19, 4), True)
    ])
    
    expected_df = spark.createDataFrame(expected_data, expected_schema)
    
    # Select specific columns to ensure order match and sort by ID
    result_pd = result_df.select(expected_df.columns).orderBy("SalesOrderID").toPandas()
    expected_pd = expected_df.orderBy("SalesOrderID").toPandas()
    
    # Verify content
    assert_frame_equal(result_pd, expected_pd)
