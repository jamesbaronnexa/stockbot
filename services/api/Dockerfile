FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi \
    uvicorn \
    asyncpg \
    redis \
    python-dotenv

COPY services/api/main.py .
COPY shared /app/shared

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]