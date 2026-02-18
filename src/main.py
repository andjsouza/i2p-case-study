from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, sum, avg, count, desc, year, expr, sequence, dayofweek, size, date_format, to_date
from pyspark.sql.window import Window
from delta import configure_spark_with_delta_pip
import os


def load_csv_file(spark, input_path, file_name):
    return spark.read \
        .option("header", "true") \
        .csv(os.path.join(input_path, file_name))


def write_delta_table(df, output_path, table_name):
    df.write.format("delta") \
        .mode("overwrite") \
        .save(os.path.join(output_path, table_name))  


def load_products_data(spark, input_path):
    print("--- Task 1: Products data loading ---")

    # Loading CSV
    raw_products_df = load_csv_file(spark, input_path, "products.csv")
    # Printing schema for log purposes
    print("Product Schema:")
    raw_products_df.printSchema()
    
    print("Product data loaded successfully!")
    return raw_products_df


def load_sales_order_header_data(spark, input_path):
    print("--- Task 1: Sales Order Header data loading ---")

    # Loading CSV
    raw_sales_order_header_df = load_csv_file(spark, input_path, "sales_order_header.csv")
    # Printing schema for log purposes
    print("Sales Order Header Schema:")
    raw_sales_order_header_df.printSchema()
    
    print("Sales Order Header data loaded successfully!")
    return raw_sales_order_header_df


def load_sales_order_detail_data(spark, input_path):
    print("--- Task 1: Sales Order Detail data loading ---")

    # Loading CSV
    raw_sales_order_detail_df = load_csv_file(spark, input_path, "sales_order_detail.csv")
    # Printing schema for log purposes
    print("Sales Order Detail Schema:")
    raw_sales_order_detail_df.printSchema()

    print("Sales Order Detail data loaded successfully!")
    return raw_sales_order_detail_df


def store_products_data(output_path, raw_products_df):
    print("\n--- Task 2: Products data review and storage ---")

    # Casting to appropriate types and identifying keys
    # Products
    # Primary Key: ProductID
    store_products_df = (
        raw_products_df
        .withColumn("ProductID", col("ProductID").cast("integer")) \
        .withColumn("MakeFlag", col("MakeFlag").cast("boolean")) \
        .withColumn("SafetyStockLevel", col("SafetyStockLevel").cast("integer")) \
        .withColumn("ReorderPoint", col("ReorderPoint").cast("integer")) \
        .withColumn("StandardCost", col("StandardCost").cast("decimal(19, 4)")) \
        .withColumn("ListPrice", col("ListPrice").cast("decimal(19, 4)")) \
        .withColumn("Weight", col("Weight").cast("float"))
    )
    
    # Printing schema and data for log purposes
    print("Changed Product Schema:")
    store_products_df.printSchema()
    store_products_df.show(10)

    write_delta_table(store_products_df, output_path, "store_products")
    
    print("Products data stored!")
    return store_products_df


def store_sales_order_header_data(output_path, raw_sales_order_header_df):
    print("\n--- Task 2: Sales Order Header data review and storage ---")
    # Review schemas (printing for log purposes)
    raw_sales_order_header_df.printSchema()

    # Casting to appropriate types and identifying keys
    # Sales Order Header keys
    # Primary Key: SalesOrderID
    # Foreign Key: CustomerID, SalesPersonID
    store_sales_order_header_df = (
        raw_sales_order_header_df
        .withColumn("SalesOrderID", col("SalesOrderID").cast("integer")) \
        # Handle OrderDate format: "yyyy-MM" or "yyyy-MM-dd"
        .withColumn("OrderDate", 
                    when(size(expr("split(OrderDate, '-')")) == 3, to_date(col("OrderDate"), "yyyy-MM-dd"))
                    .otherwise(to_date(expr("concat(OrderDate, '-01')"), "yyyy-MM-dd"))) \
        .withColumn("ShipDate", to_date(col("ShipDate"), "yyyy-MM-dd")) \
        .withColumn("OnlineOrderFlag", col("OnlineOrderFlag").cast("boolean")) \
        .withColumn("CustomerID", col("CustomerID").cast("integer")) \
        .withColumn("SalesPersonID", col("SalesPersonID").cast("integer")) \
        .withColumn("Freight", col("Freight").cast("decimal(19, 4)"))
    )
    
    # Printing schema and data for log purposes
    print("Changed Sales Order Header Schema:")
    store_sales_order_header_df.printSchema()
    store_sales_order_header_df.show(10)

    write_delta_table(store_sales_order_header_df, output_path, "store_sales_order_header")
    
    print("Sales Order Header data stored!")
    return store_sales_order_header_df


def store_sales_order_detail_data(output_path, raw_sales_order_detail_df):
    print("\n--- Task 2: Sales Order Detail data review and storage ---")

    # Casting to appropriate types and identifying keys
    # Sales Order Detail keys
    # Primary Key: SalesOrderDetailID
    # Foreign Key: SalesOrderID, ProductID
    store_sales_order_detail_df = (
        raw_sales_order_detail_df
        .withColumn("SalesOrderID", col("SalesOrderID").cast("integer")) \
        .withColumn("SalesOrderDetailID", col("SalesOrderDetailID").cast("integer")) \
        .withColumn("OrderQty", col("OrderQty").cast("integer")) \
        .withColumn("ProductID", col("ProductID").cast("integer")) \
        .withColumn("UnitPrice", col("UnitPrice").cast("decimal(19, 4)")) \
        .withColumn("UnitPriceDiscount", col("UnitPriceDiscount").cast("decimal(19, 4)"))
    )

    # Printing schema and data for log purposes
    print("Changed Sales Order Detail Schema:")
    store_sales_order_detail_df.printSchema()
    store_sales_order_detail_df.show(10)

    write_delta_table(store_sales_order_detail_df, output_path, "store_sales_order_detail")
    
    print("Sales Order Detail data stored!")
    return store_sales_order_detail_df


def product_master_transformations(output_path, store_products_df):
    print("\n--- Task 3: Product Master transformations ---")
    # 1. Replace NULL values in Color with 'N/A'
    # 2. Enhance ProductCategoryName
        # Logic for Category enhancement:
        # If ProductSubCategoryName is in ('Gloves', 'Shorts', 'Socks', 'Tights', 'Vests') -> 'Clothing'
        # If ProductSubCategoryName is in ('Locks', 'Lights', 'Headsets', 'Helmets', 'Pedals', 'Pumps') -> 'Accessories'
        # If ProductSubCategoryName contains 'Frames' OR is in ('Wheels', 'Saddles') -> 'Components'
    
    clothing_subs = ['Gloves', 'Shorts', 'Socks', 'Tights', 'Vests']
    accessories_subs = ['Locks', 'Lights', 'Headsets', 'Helmets', 'Pedals', 'Pumps']
    components_subs = ['Wheels', 'Saddles']
    
    publish_product_df = store_products_df.withColumn("Color", when(col("Color").isNull() | (col("Color") == "null") | (col("Color") == ""), "N/A").otherwise(col("Color"))) \
        .withColumn("ProductCategoryName", 
                    when(col("ProductCategoryName").isNotNull() & (col("ProductCategoryName") != "null") & (col("ProductCategoryName") != ""), col("ProductCategoryName"))
                    .otherwise(
                        when(col("ProductSubCategoryName").isin(clothing_subs), "Clothing")
                        .when(col("ProductSubCategoryName").isin(accessories_subs), "Accessories")
                        .when(col("ProductSubCategoryName").contains("Frames") | col("ProductSubCategoryName").isin(components_subs), "Components")
                        .otherwise(col("ProductCategoryName")) # Some ProductSubCategoryName not match in the conditions above, so I kept the original ProductCategoryName
                    )
        )
    
    # Write to delta lake table
    write_delta_table(publish_product_df, output_path, "publish_product")

    print("publish_product delta table created!")
    return publish_product_df


def sales_order_transformations(output_path, store_sales_order_header_df, store_sales_order_detail_df):    
    print("\n--- Task 4: Sales Order transformations ---")

    # Alias the dataframes to unambiguous selection
    df_detail = store_sales_order_detail_df.alias("d")
    df_header = store_sales_order_header_df.alias("h")
    
    # Join Detail with Header
    orders_joined = df_detail.join(df_header, "SalesOrderID", "inner")
    
    # List header cols to include (exclude SalesOrderID and Freight)
    header_cols_to_include = [c for c in store_sales_order_header_df.columns if c != "SalesOrderID" and c != "Freight"]
    
    publish_orders_df = orders_joined.withColumn("date_seq", sequence(col("OrderDate"), col("ShipDate"))) \
        .withColumn("LeadTimeInBusinessDays", 
                    size(expr("filter(date_seq, x -> dayofweek(x) not in (1, 7))")) - 1 # dayofweek in Spark: 1=Sunday, 7=Saturday
                   ) \
        .withColumn("TotalLineExtendedPrice", (col("OrderQty") * (col("UnitPrice") - col("UnitPriceDiscount"))).cast("decimal(19, 4)")) \
        .select(
            col("d.*"), # All fields from Detail
            *[col(f"h.{c}") for c in header_cols_to_include], # All from Header except SalesOrderID and Freight
            col("h.Freight").alias("TotalOrderFreight"),
            col("LeadTimeInBusinessDays"),
            col("TotalLineExtendedPrice")
        )
    
    # Write to delta lake table
    write_delta_table(publish_orders_df, output_path, "publish_orders")

    print("publish_orders delta table created!")
    return publish_orders_df


def answer_questions(publish_orders_df, publish_product_df):
    print("\n--- Task 5: Analysis Questions ---")
    
    # 1. Which color generated the highest revenue each year?
    print("Question 1: Which color generated the highest revenue each year?")
    
    revenue_df = publish_orders_df.join(publish_product_df, "ProductID") \
        .withColumn("Year", year("OrderDate")) \
        .groupBy("Year", "Color") \
        .agg(sum("TotalLineExtendedPrice").alias("TotalRevenue"))
    
    window_spec = Window.partitionBy("Year").orderBy(desc("TotalRevenue"))
    
    ranked_revenue = revenue_df.withColumn("rank", expr("rank() over (partition by Year order by TotalRevenue desc)"))
    
    top_color_per_year = ranked_revenue.filter(col("rank") == 1).orderBy("Year")
    top_color_per_year.show()
    
    # 2. What is the average LeadTimeInBusinessDays by ProductCategoryName?
    print("Question 2: What is the average LeadTimeInBusinessDays by ProductCategoryName?")
    
    avg_lead_time = publish_orders_df.join(publish_product_df, "ProductID") \
        .groupBy("ProductCategoryName") \
        .agg(avg("LeadTimeInBusinessDays").alias("AvgLeadTime")) \
        .orderBy("AvgLeadTime")
        
    avg_lead_time.show()


def execute_pipeline():

    # Initialize Spark Session with Delta
    builder = SparkSession.builder \
        .appName("Case Study") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    
    # Set log level to warn to reduce noise
    spark.sparkContext.setLogLevel("WARN")
    
    # Paths
    input_path = "data/input/"
    output_path = "data/output/"

    # Load data
    raw_products_df = load_products_data(spark, input_path)
    raw_sales_order_header_df = load_sales_order_header_data(spark, input_path)
    raw_sales_order_detail_df = load_sales_order_detail_data(spark, input_path)

    # Review and store data
    store_products_df = store_products_data(output_path, raw_products_df)
    store_sales_order_header_df = store_sales_order_header_data(output_path, raw_sales_order_header_df)
    store_sales_order_detail_df = store_sales_order_detail_data(output_path, raw_sales_order_detail_df)

    # Product master transformations
    publish_product_df = product_master_transformations(output_path, store_products_df)

    # Sales order transformations
    publish_sales_order_df = sales_order_transformations(output_path, store_sales_order_header_df, store_sales_order_detail_df)

    # Answer questions
    answer_questions(publish_product_df, publish_sales_order_df)

    # Stop Spark session
    spark.stop()


if __name__ == "__main__":
    execute_pipeline()
