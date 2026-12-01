FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY dashboard/ ./dashboard/

EXPOSE 8000

CMD ["uvicorn", "async_market_pipeline.api:app", "--app-dir", "src", "--host", "0.0.0.0", "--port", "8000"]
