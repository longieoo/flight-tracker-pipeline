# =============================
# Dockerfile cho flight-extractor
# =============================
FROM python:3.11-slim

WORKDIR /app

# Cài đặt dependencies trước để tận dụng Docker layer cache
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy mã nguồn vào image
COPY . .

# Chạy dưới non-root user và cấp quyền cho volume /data
RUN useradd --create-home --shell /bin/bash appuser \
    && mkdir -p /data \
    && chown -R appuser:appuser /app /data
USER appuser

ENTRYPOINT ["python", "flight_extractor.py"]
