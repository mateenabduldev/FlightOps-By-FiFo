FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app
WORKDIR /app
COPY services/ingestor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common /app/common
COPY services/ingestor/ingestor.py /app/ingestor.py
COPY scripts /app/scripts
CMD ["python", "/app/ingestor.py"]
