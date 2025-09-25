FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    alpaca-trade-api \
    asyncpg \
    redis \
    python-dotenv

COPY services/broker/alpaca_trader.py .
COPY shared /app/shared

CMD ["python", "-u", "alpaca_trader.py"]