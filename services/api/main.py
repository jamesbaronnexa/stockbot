import os
import sys
sys.path.append('/app')

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from datetime import datetime
from typing import List, Dict, Any
import json

from shared.database import db

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await db.connect()
    print("✅ Connected to database")
    yield
    # Shutdown
    await db.disconnect()
    print("👋 Disconnected from database")

app = FastAPI(lifespan=lifespan)

# Add CORS middleware to allow dashboard access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Allow all origins for development
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
async def root():
    return {"message": "StockBot API is running! 🚀"}

@app.get("/health")
async def health():
    try:
        async with db.acquire() as conn:
            result = await conn.fetchval("SELECT 1")
        return {
            "status": "healthy",
            "database": "connected",
            "timestamp": datetime.now().isoformat()
        }
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))

@app.get("/alerts")
async def get_alerts(limit: int = 10):
    async with db.acquire() as conn:
        alerts = await conn.fetch("""
            SELECT ticker, price, volume, signal_type, created_at 
            FROM alerts 
            ORDER BY created_at DESC 
            LIMIT $1
        """, limit)
    return [dict(a) for a in alerts]

@app.get("/buylist")
async def get_buylist():
    async with db.acquire() as conn:
        items = await conn.fetch("""
            SELECT ticker, added_at, added_by, status
            FROM buy_list
            WHERE status = 'active'
            ORDER BY added_at DESC
        """)
    return [dict(item) for item in items]

@app.post("/buylist/{ticker}")
async def add_to_buylist(ticker: str, user: str = "system"):
    ticker = ticker.upper()
    async with db.acquire() as conn:
        try:
            await conn.execute("""
                INSERT INTO buy_list (ticker, added_by, status)
                VALUES ($1, $2, 'active')
                ON CONFLICT (ticker, status) DO NOTHING
            """, ticker, user)
            return {"message": f"Added {ticker} to buy list"}
        except Exception as e:
            raise HTTPException(status_code=400, detail=str(e))

@app.get("/papertrades", response_class=HTMLResponse)
async def view_papertrades():
    async with db.acquire() as conn:
        trades = await conn.fetch("""
            SELECT * FROM paper_trades
            ORDER BY opened_at DESC
            LIMIT 50
        """)
    
    rows = ""
    for trade in trades:
        status_color = "green" if trade['status'] == 'closed' else "orange"
        
        # Handle all possible None values
        ticker = trade['ticker'] or 'UNKNOWN'
        entry_price = float(trade['entry_price'] or 0)
        exit_price = float(trade['exit_price'] or 0)
        quantity = int(trade['quantity'] or 0)
        status = trade['status'] or 'unknown'
        pnl = float(trade['pnl'] or 0)
        
        # Format displays
        exit_display = f"${exit_price:.2f}" if exit_price > 0 else "-"
        pnl_color = "green" if pnl > 0 else "red" if pnl < 0 else "gray"
        pnl_display = f"${pnl:.2f}" if trade['status'] == 'closed' and pnl != 0 else "-"
        opened = trade['opened_at'].strftime('%H:%M:%S') if trade['opened_at'] else "N/A"
        
        rows += f"""
        <tr>
            <td>{ticker}</td>
            <td>${entry_price:.2f}</td>
            <td>{exit_display}</td>
            <td>{quantity}</td>
            <td style="color: {status_color}">{status}</td>
            <td style="color: {pnl_color}">{pnl_display}</td>
            <td>{opened}</td>
        </tr>
        """
    
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>Paper Trades</title>
        <style>
            body {{ font-family: Arial, sans-serif; margin: 20px; }}
            table {{ border-collapse: collapse; width: 100%; }}
            th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
            th {{ background-color: #4CAF50; color: white; }}
            h1 {{ color: #333; }}
        </style>
        <meta http-equiv="refresh" content="10">
    </head>
    <body>
        <h1>📊 Paper Trades Monitor</h1>
        <table>
            <thead>
                <tr>
                    <th>Ticker</th>
                    <th>Entry</th>
                    <th>Exit</th>
                    <th>Qty</th>
                    <th>Status</th>
                    <th>P&L</th>
                    <th>Time</th>
                </tr>
            </thead>
            <tbody>
                {rows if rows else '<tr><td colspan="7">No trades yet</td></tr>'}
            </tbody>
        </table>
        <p>Auto-refreshing every 10 seconds...</p>
    </body>
    </html>
    """

@app.post("/test-alert")
async def create_test_alert():
    """Create a test alert for debugging"""
    import random
    ticker = random.choice(['AAPL', 'GOOGL', 'MSFT', 'TSLA'])
    price = random.uniform(100, 500)
    
    async with db.acquire() as conn:
        await conn.execute("""
            INSERT INTO alerts (ticker, price, volume, signal_type)
            VALUES ($1, $2, $3, $4)
        """, ticker, price, random.randint(1000000, 10000000), 'test')
    
    return {"message": f"Created test alert for {ticker} at ${price:.2f}"}