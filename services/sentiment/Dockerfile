FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    asyncio \
    asyncpg \
    redis \
    python-dotenv \
    aiohttp \
    tweepy \
    praw \
    feedparser \
    beautifulsoup4 \
    vaderSentiment \
    yfinance

COPY services/sentiment/main.py .
COPY shared /app/shared

CMD ["python", "-u", "main.py"]
