from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago

# SQL để tổng hợp dữ liệu
# Logic: Xóa dữ liệu cũ của ngày đó (nếu chạy lại) -> Tính toán từ bảng orders -> Insert vào daily_reports
SQL_CALCULATE_DAILY_SALES = """
    DELETE FROM daily_reports WHERE report_date = '{{ ds }}';

    INSERT INTO daily_reports (report_date, category_name, total_sales, top_selling_product)
    SELECT 
        report_date::DATE,
        order_type,               -- Tạm dùng order_type (VIP/NORMAL) làm Category
        SUM(total_payment),       -- Tổng tiền
        MAX(product_id)           -- Giả lập: Lấy 1 product_id đại diện (Logic tìm Top thật cần query phức tạp hơn)
    FROM orders
    WHERE report_date = '{{ ds }}'
    GROUP BY report_date, order_type;
"""

default_args = {
    'owner': 'hoangson',
    'start_date': days_ago(1), # Bắt đầu từ ngày hôm qua
}

with DAG(
    'daily_sales_report',
    default_args=default_args,
    schedule_interval='@daily', # Chạy mỗi ngày một lần vào 00:00
    catchup=False               # Không chạy bù các ngày quá khứ
) as dag:

    # Task 1: Chạy câu SQL tổng hợp
    generate_report = PostgresOperator(
        task_id='calculate_daily_sales',
        postgres_conn_id='postgres_dw_conn', # ID bạn vừa tạo trên Web UI
        sql=SQL_CALCULATE_DAILY_SALES
    )

    generate_report