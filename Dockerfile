FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .

RUN useradd -r -u 10001 app && mkdir -p /data && chown -R app:app /data
USER app

ENV DB_PATH=/data/demo.db \
    FILE_SIZE=8192 \
    GRACE_SECONDS=30 \
    PORT=8000

EXPOSE 8000
CMD ["python", "app.py"]
