FROM python:3.11-slim

WORKDIR /app

# Lightweight API service dependencies (pandas-based ETL simulation,
# no JVM/Spark required to run the API and demo)
COPY src/main/python/api/requirements.txt ./api-requirements.txt
RUN pip install --no-cache-dir -r api-requirements.txt

COPY . .

WORKDIR /app/src/main/python/api

ENV PYTHONUNBUFFERED=1
EXPOSE 8025

CMD ["python", "app.py"]
