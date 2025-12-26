-- 1. Bảng Dimensions (Dữ liệu tĩnh)
CREATE TABLE IF NOT EXISTS dim_products (
    product_id VARCHAR(50) PRIMARY KEY,
    product_category_name VARCHAR(100),
    product_weight_g INT,
    product_length_cm INT,
    product_height_cm INT,
    product_width_cm INT
);

-- 2. Bảng Real-time Sales (Spark Streaming sẽ ghi vào đây)
CREATE TABLE IF NOT EXISTS realtime_sales (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    category_name VARCHAR(100),
    total_revenue FLOAT,
    order_count INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. Bảng Batch Reporting (Airflow chạy hàng ngày sẽ ghi vào đây)
CREATE TABLE IF NOT EXISTS daily_reports (
    report_date DATE,
    category_name VARCHAR(100),
    total_sales FLOAT,
    top_selling_product VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);