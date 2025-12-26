import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, from_unixtime, to_timestamp, 
    when, lit, round, concat, substring, date_format, window, sum, count
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Cấu hình logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def main():
    spark = SparkSession.builder \
        .appName("KafkaFinalPipeline") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # 1. Đọc stream từ Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "orders") \
        .option("startingOffsets", "earliest") \
        .load()

    # 2. Schema đầu vào
    schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("seller_id", StringType(), True),
        StructField("timestamp", DoubleType(), True)
    ])

    # 3. Parse JSON & Làm sạch cơ bản
    df_parsed = df.selectExpr("CAST(value AS STRING)").select(from_json(col("value"), schema).alias("data")).select("data.*")
    
    # Lọc rác & Tạo cột event_time
    df_clean = df_parsed.filter((col("price") > 0) & (col("order_id").isNotNull())) \
        .withColumn("event_time", to_timestamp(from_unixtime(col("timestamp"))))

    # ====================================================
    # LUỒNG 1: XỬ LÝ CHI TIẾT (ĐÃ SỬA LỖI THỨ TỰ)
    # ====================================================
    df_detail = df_clean \
        .withColumn("report_date", date_format(col("event_time"), "yyyy-MM-dd")) \
        .withColumn("vat_amount", round(col("price") * 0.1, 2)) \
        .withColumn("total_payment", round(col("price") * 1.1, 2)) \
        .withColumn("order_type", when(col("price") * 1.1 > 200, "VIP").otherwise("NORMAL")) \
        .withColumn("seller_id_masked", concat(lit("****"), substring(col("seller_id"), -4, 4))) \
        .withColumnRenamed("price", "original_price") \
        .drop("seller_id", "timestamp") 
        # LƯU Ý: Dòng withColumnRenamed đã được chuyển xuống dưới cùng để các dòng trên vẫn dùng được 'price'

    def write_orders_to_postgres(batch_df, batch_id):
        batch_df.write \
            .format("jdbc") \
            .option("url", "jdbc:postgresql://postgres-dw:5432/dw") \
            .option("dbtable", "orders") \
            .option("user", "dw") \
            .option("password", "dw") \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()

    # Khởi động Stream 1
    query_detail = df_detail.writeStream \
        .foreachBatch(write_orders_to_postgres) \
        .outputMode("append") \
        .trigger(processingTime='5 seconds') \
        .start()

    # ====================================================
    # LUỒNG 2: TÍNH TOÁN REAL-TIME (AGGREGATION)
    # ====================================================
    df_agg = df_clean \
        .withColumn("total_payment_raw", col("price") * 1.1) \
        .withWatermark("event_time", "2 minutes") \
        .groupBy(window(col("event_time"), "1 minute")) \
        .agg(
            sum("total_payment_raw").alias("total_revenue"),
            count("order_id").alias("order_count")
        ) \
        .withColumn("category_name", lit("General")) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("category_name"),
            round(col("total_revenue"), 2).alias("total_revenue"),
            col("order_count")
        )

    def write_agg_to_postgres(batch_df, batch_id):
        if batch_df.count() > 0:
            print(f"Writing Aggregation Batch: {batch_df.count()} rows")
            batch_df.write \
                .format("jdbc") \
                .option("url", "jdbc:postgresql://postgres-dw:5432/dw") \
                .option("dbtable", "realtime_sales") \
                .option("user", "dw") \
                .option("password", "dw") \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()

    # Khởi động Stream 2
    query_agg = df_agg.writeStream \
        .foreachBatch(write_agg_to_postgres) \
        .outputMode("update") \
        .trigger(processingTime='10 seconds') \
        .start()

    logger.info(">>> DUAL STREAM PIPELINE STARTED <<<")
    
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()