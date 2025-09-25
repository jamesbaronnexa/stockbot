FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    asyncio \
    asyncpg \
    redis \
    python-dotenv \
    aiohttp \
    yfinance \
    pandas \
    numpy

COPY services/worker/main.py .
COPY shared /app/shared

CMD ["python", "-u", "main.py"]