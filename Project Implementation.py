--- BRONZE CODE
--- Bronze_orders_sdp
from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, col

SOURCE_PATH = "/Volumes/ecommerce_sdp/ecommerce_data/landing"

@dp.table(
    name="bronze_orders_sdp",
    comment="Raw e-commerce order data ingested using Auto Loader"
)
def bronze_orders_sdp():

    raw_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .load(SOURCE_PATH)
    )

    bronze_df = (
        raw_df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )

    return bronze_df

--- SILVER CODE
--- silver_orders_cleaned
from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim, regexp_replace, initcap, upper

def read_bronze():
    return spark.readStream.table(
        "ecommerce_sdp.default.bronze_orders_sdp" 
    )

def clean_string_columns(df):
    string_columns = [
        "order_id", "customer_id", "customer_name", "city",
        "product_name", "category", "payment_mode", "order_status"
    ]

    for column_name in string_columns:
        df = df.withColumn(
            column_name,
            regexp_replace(trim(col(column_name)), r"\\s+", " ")
        )
    return df

def standardize_columns(df):
    return (
        df
        .withColumn("customer_name", initcap(col("customer_name")))
        .withColumn("city", initcap(col("city")))
        .withColumn("product_name", initcap(col("product_name")))
        .withColumn("category", initcap(col("category")))
        .withColumn("payment_mode", upper(col("payment_mode")))
        .withColumn("order_status", initcap(col("order_status")))
    )

@dp.table(
    name="silver_orders_cleaned",
    comment="Cleaned and standardized e-commerce order records"
)
def silver_orders_cleaned():
    df = read_bronze()
    df = clean_string_columns(df)
    df = standardize_columns(df)
    return df
    
--- silver_orders_typed
from pyspark import pipelines as dp
from pyspark.sql.functions import col, when, trim, coalesce, expr

def handle_missing_values(df):
    columns_to_check = [
        "order_id", "order_date", "customer_id", "customer_name",
        "city", "product_name", "category", "quantity",
        "unit_price", "payment_mode", "order_status"
    ]

    for column_name in columns_to_check:
        df = df.withColumn(
            column_name,
            when(trim(col(column_name)) == "", None)
            .otherwise(col(column_name))
        )
    return df

def convert_data_types(df):
    df = df.withColumn(
        "order_date",
        coalesce(
            expr("try_to_timestamp(order_date, 'dd/MM/yyyy')"),
            expr("try_to_timestamp(order_date, 'yyyy-MM-dd')")
        ).cast("date")
    )

    df = df.withColumn(
        "quantity",
        expr("try_cast(quantity AS INT)")
    )

    df = df.withColumn(
        "unit_price",
        expr("try_cast(unit_price AS DECIMAL(12,2))")
    )

    df = df.withColumn(
        "order_amount",
        (
            col("quantity").cast("decimal(12,2)") *
            col("unit_price")
        ).cast("decimal(18,2)")
    )
    return df

@dp.table(
    name="silver_orders_typed",
    comment="Records with blank values normalized and data types converted"
)
def silver_orders_typed():
    df = spark.readStream.table(
        "ecommerce_sdp.default.silver_orders_cleaned"
    )
    df = handle_missing_values(df)
    df = convert_data_types(df)
    return df

--- GOLD CODE
--- gold_delivered_orders
from pyspark import pipelines as dp
from pyspark.sql.functions import col

def read_silver():
    return spark.readStream.table(
        "ecommerce_sdp.default.silver_orders_cleaned"

    )

def get_delivered_orders(df):
    return df.filter(col("order_status") == "Delivered")

@dp.table(
    name="gold_delivered_orders",
    comment="Delivered e-commerce orders prepared for Gold analytics"
)
def gold_delivered_orders():
    silver_df = read_silver()
    delivered_df = get_delivered_orders(silver_df)
    return delivered_df
    
--- gold_category_sales
from pyspark import pipelines as dp
# from databricks import pipelines as dp
from pyspark.sql.functions import col, sum, count, avg, round, dense_rank
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_category_sales",
    comment="Category-wise delivered sales and product performance"
)
def gold_category_sales():
    delivered_df = spark.read.table("gold_delivered_orders")

    category_sales_df = (
        delivered_df
        .groupBy("category")
        .agg(
            count("*").alias("total_delivered_orders"),
            sum("quantity").alias("total_units_sold"),
            sum("order_id").alias("total_revenue"),
            round(avg("order_id"), 2).alias("average_order_value")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())

    return category_sales_df.select(
        "*",
        dense_rank().over(ranking_window).alias("revenue_rank")
    )
    
--- gold_city_sales
# from pyspark import pipelines as dp
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, count, avg, round, dense_rank
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_city_sales",
    comment="City-wise delivered orders and sales performance"
)
def gold_city_sales():
    delivered_df = spark.read.table("gold_delivered_orders")

    city_sales_df = (
        delivered_df
        .groupBy("city")
        .agg(
            count("*").alias("total_delivered_orders"),
            round(avg("unit_price"), 2).alias("average_order_value"),
            sum("unit_price").alias("total_revenue")
        )
    )

    ranking_window = Window.orderBy(col("total_revenue").desc())

    return city_sales_df.select(
        "*",
        dense_rank().over(ranking_window).alias("revenue_rank")
    )

--- gold_product_sales
from pyspark import pipelines as dp
from pyspark.sql.functions import col, sum, count, dense_rank, round
from pyspark.sql.window import Window

@dp.materialized_view(
    name="gold_product_sales",
    comment="Product-wise delivered sales and product performance"
)
def gold_product_sales():
    delivered_df = spark.read.table("gold_delivered_orders")

    product_sales_df = (
        delivered_df
        .groupBy("product_name")
        .agg(
            count("*").alias("total_order_records"),
            sum("quantity").alias("total_units_sold"),
             sum("amount").alias("total_revenue"),
             round(sum("amount") / sum("quantity"), 2).alias("average_selling_price")
        )
    )

    ranking_window = Window.orderBy(col("total_order_records").desc())

    return product_sales_df.select(
        "*",
        dense_rank().over(ranking_window).alias("revenue_rank")
    )
