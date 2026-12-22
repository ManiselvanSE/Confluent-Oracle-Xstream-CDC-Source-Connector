# Example CDC consumer: Kafka (Oracle XStream CDC topics) -> PostgreSQL
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY cdc_to_postgres.py .
USER nobody
CMD ["python", "-u", "cdc_to_postgres.py"]
