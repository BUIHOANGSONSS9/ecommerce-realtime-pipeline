# 🚀 End-to-End Realtime Data Engineering Project

## 📖 Overview
Dự án xây dựng một Data Pipeline xử lý dữ liệu thương mại điện tử (E-commerce) theo cả hai luồng: **Real-time** (Thời gian thực) và **Batch** (Định kỳ). Hệ thống mô phỏng trọn vẹn quy trình từ lúc phát sinh đơn hàng, xử lý Stream, lưu trữ kho dữ liệu (Data Warehouse) đến lập báo cáo tự động.

## 🛠 Tech Stack
- **Language:** Python, SQL
- **Ingestion:** Kafka, Zookeeper
- **Streaming Processing:** Apache Spark (Structured Streaming)
- **Batch Processing:** Apache Airflow
- **Data Warehouse:** PostgreSQL (Star Schema)
- **Infrastructure:** Docker, Docker Compose

## 🏗 Architecture
1. **Producer:** Python script giả lập dữ liệu đơn hàng và bắn vào Kafka topic `orders`.
2. **Spark Streaming:**
   - Đọc dữ liệu Real-time từ Kafka.
   - **Transformation:** Làm sạch dữ liệu, che giấu thông tin nhạy cảm (Masking).
   - **Aggregation:** Tính doanh thu theo cửa sổ thời gian (Windowing 1 phút).
   - **Loading:** Ghi dữ liệu sạch vào Postgres (bảng `orders` và `realtime_sales`).
3. **Airflow:**
   - Lập lịch chạy định kỳ vào 00:00 hàng ngày.
   - Thực thi SQL để tổng hợp báo cáo doanh thu theo phân khúc khách hàng (VIP/Normal) vào bảng `daily_reports`.

## 📂 Project Structure
```text
project_1/
├── dags/                  # Airflow DAGs (Batch Processing)
├── jobs/                  # Spark Jobs (Streaming Processing)
├── scripts/               # SQL Scripts (Init Database)
├── docker/                # Docker Configs
├── docker-compose.yml     # Infrastructure Setup
├── requirements.txt       # Python Dependencies
└── README.md              # Project Documentation


## 🚀 How to Run
1. Prerequisites
Đảm bảo máy tính đã cài đặt:

Docker Desktop & Docker Compose.

2. Start Services
Khởi động toàn bộ hạ tầng (Kafka, Spark, Postgres, Airflow):

Bash

docker-compose up -d
Đợi khoảng 30s để các service khởi động hoàn tất.

3. Initialize Database
Cấu trúc bảng (Schema) sẽ được tạo tự động thông qua file scripts/init_postgres.sql khi container Postgres khởi động lần đầu.

4. Submit Spark Job (Streaming)
Chạy lệnh sau để submit job xử lý luồng dữ liệu vào Spark Master:

Bash

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0 \
  --master spark://spark-master:7077 \
  /opt/spark/jobs/spark_processor.py
5. Access Airflow (Batch)
URL: http://localhost:8081

User/Pass: airflow / airflow

Action: Tìm DAG daily_sales_report và bật (Unpause) để chạy báo cáo ngày.

## 📊 Verify Results
Truy cập vào Database để kiểm tra dữ liệu báo cáo cuối cùng:

Bash

docker exec -it postgres-dw psql -U dw -d dw -c "SELECT * FROM daily_reports;"
