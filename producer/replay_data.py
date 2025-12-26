import pandas as pd
import json
import time
import os
from kafka import KafkaProducer

# 1. Cấu hình Kafka
KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = 'orders'

print(f"🔄 Đang kết nối tới Kafka tại: {KAFKA_SERVER}...")

# Thử kết nối cho đến khi thành công (phòng trường hợp Kafka khởi động chậm)
producer = None
for i in range(10):
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVER,
            value_serializer=lambda v: json.dumps(v).encode('utf-8') # Chuyển dict thành JSON bytes
        )
        print("✅ Kết nối Kafka thành công!")
        break
    except Exception as e:
        print(f"⚠️ Chưa kết nối được (lần {i+1}), đợi 5s... Lỗi: {e}")
        time.sleep(5)

if not producer:
    print("❌ Không thể kết nối tới Kafka. Dừng chương trình.")
    exit(1)

# 2. Đọc dữ liệu từ CSV
print("📂 Đang đọc file CSV...")
try:
    # Đọc file order items (chi tiết đơn hàng)
    orders_df = pd.read_csv('/app/datasets/olist_order_items_dataset.csv')
    
    # Lấy mẫu 1000 dòng để demo cho nhanh (bỏ dòng này nếu muốn chạy full)
    # orders_df = orders_df.head(1000) 
    
    print(f"🚀 Bắt đầu gửi {len(orders_df)} dòng dữ liệu vào topic '{TOPIC_NAME}'...")
except FileNotFoundError:
    print("❌ Lỗi: Không tìm thấy file CSV trong thư mục datasets!")
    exit(1)

# 3. Gửi dữ liệu vào Kafka
count = 0
for index, row in orders_df.iterrows():
    # Tạo message đơn giản
    message = {
        "order_id": row['order_id'],
        "product_id": row['product_id'],
        "price": float(row['price']),
        "seller_id": row['seller_id'],
        "timestamp": time.time() # Gán thời gian hiện tại để giả lập realtime
    }
    
    # Gửi vào Kafka
    producer.send(TOPIC_NAME, message)
    
    count += 1
    if count % 100 == 0:
        print(f"📨 Đã gửi {count} đơn hàng...")
        
    # Giả lập độ trễ (Sleep 0.1 giây mỗi đơn -> 10 đơn/giây)
    # Bạn có thể chỉnh số này nhỏ hơn để bắn nhanh hơn
    time.sleep(0.1)

print("🏁 Đã gửi xong toàn bộ dữ liệu!")
producer.flush()
producer.close()