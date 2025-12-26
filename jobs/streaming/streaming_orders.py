import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, sum as _sum, count, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType, DoubleType

# Cấu hình Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    return SparkSession.builder \
        .appName("RealtimeECommerceSales") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.streaming.schemaInference", "true") \
        .getOrCreate()

def get_orders_schema():
    """Định nghĩa cấu trúc dữ liệu JSON từ Kafka"""
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("price", FloatType(), True),
        StructField("seller_id", StringType(), True),
        StructField("timestamp", DoubleType(), True) # Timestamp gửi dạng số (unix time)
    ])

def write_to_postgres(batch_df, batch_id):
    """Hàm này sẽ được gọi mỗi khi xử lý xong 1 lô dữ liệu (Micro-batch)"""
    logger.info(f"Writing batch {batch_id} to Postgres...")
    
    mode = "append"
    url = "jdbc:postgresql://postgres-dw:5432/warehouse"
    properties = {
        "user": "admin",
        "password": "admin",
        "driver": "org.postgresql.Driver"
    }
    
    # Ghi dữ liệu vào bảng realtime_sales
    batch_df.write.jdbc(url=url, table="realtime_sales", mode=mode, properties=properties)
    logger.info(f"Finished writing batch {batch_id}")

def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # 1. ĐỌC DỮ LIỆU TĨNH (PRODUCTS)
    # Chúng ta load file CSV sản phẩm vào DataFrame để join (Enrichment)
    # Vì file này nhỏ, Spark sẽ tự động Broadcast để join cực nhanh
    products_df = spark.read \
        .format("csv") \
        .option("header", "true") \
        .load("/opt/spark/datasets/olist_products_dataset.csv") \
        .select("product_id", "product_category_name")

    # 2. ĐỌC DỮ LIỆU STREAMING TỪ KAFKA
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "orders") \
        .option("startingOffsets", "latest") \
        .load()

    # 3. GIẢI MÃ DỮ LIỆU JSON
    # Dữ liệu Kafka nằm trong cột 'value' dưới dạng binary -> chuyển thành String -> Parse JSON
    orders_df = kafka_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), get_orders_schema()).alias("data")) \
        .select("data.*")
    
    # Chuyển đổi timestamp từ số sang định dạng thời gian chuẩn
    orders_df = orders_df.withColumn("timestamp", col("timestamp").cast(TimestampType()))

    # 4. JOIN STREAM VỚI STATIC (Enrichment)
    # Ghép đơn hàng với bảng sản phẩm để lấy tên danh mục (category)
    enriched_df = orders_df.join(products_df, "product_id", "inner")

    # 5. TÍNH TOÁN (AGGREGATION)
    # Tính tổng doanh thu theo từng cửa sổ 1 phút (Sliding Window)
    # Ví dụ: Doanh thu từ 10:00 - 10:01
    sales_agg_df = enriched_df \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "1 minute"),
            col("product_category_name").alias("category_name")
        ) \
        .agg(
            _sum("price").alias("total_revenue"),
            count("order_id").alias("order_count")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("category_name"),
            col("total_revenue"),
            col("order_count")
        )

    # 6. GHI KẾT QUẢ VÀO POSTGRES
    query = sales_agg_df.writeStream \
        .foreachBatch(write_to_postgres) \
        .outputMode("update") \
        .trigger(processingTime="10 seconds") \
        .option("checkpointLocation", "/tmp/checkpoints/sales_agg") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()