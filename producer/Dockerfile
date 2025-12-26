FROM python:3.9-slim

WORKDIR /app

# Copy requirements và cài đặt
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY . .

# Lệnh mặc định (sẽ bị override bởi docker-compose nếu cần)
CMD ["python", "replay_data.py"]