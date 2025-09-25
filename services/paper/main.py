import os
import sys
import asyncio
import random
from datetime import datetime
from decimal import Decimal

sys.path.append('/app')
from shared.database import db

class PaperTrader:
    def __init__(self):
        self.budget = float(os.getenv('PAPER_TRADE_BUDGET', 1000))
        self.max_position_size = 100  # Max $ per position
        self.stop_loss = 0.10  # 10% stop loss
        self.take_profit = 0.20  # 20% take profit
        self.max_positions = 20  # Max concurrent positions
        
    async def connect(self):
        await db.connect()
        print(f"💰 Paper Trader connected with ${self.budget} budget")
        
    async def get_buy_list(self):
        """Get active stocks from buy list"""
        async with db.acquire() as conn:
            return await conn.fetch("""
                SELECT DISTINCT ticker 
                FROM buy_list 
                WHERE status = 'active'
                AND ticker NOT IN (
                    SELECT ticker FROM paper_trades WHERE status = 'open'
                )
                LIMIT $1
            """, self.max_positions)
            
    async def get_latest_price(self, ticker):
        """Get latest price from alerts or simulate"""
        async with db.acquire() as conn:
            result = await conn.fetchrow("""
                SELECT price FROM alerts 
                WHERE ticker = $1 
                ORDER BY created_at DESC 
                LIMIT 1
            """, ticker)
            
            if result:
                return float(result['price'])
            
            # Simulate price if no alert
            return random.uniform(0.50, 5.00)
            
    async def open_position(self, ticker, price):
        """Open a new paper trade position"""
        quantity = int(self.max_position_size / price)
        if quantity < 1:
            quantity = 1
            
        async with db.acquire() as conn:
            trade_id = await conn.fetchval("""
                INSERT INTO paper_trades (
                    ticker, entry_price, quantity, status, opened_at
                ) VALUES ($1, $2, $3, 'open', $4)
                RETURNING id
            """, ticker, price, quantity, datetime.now())
            
            print(f"📈 Opened: {ticker} - {quantity} shares @ ${price:.2f}")
            return trade_id
            
    async def check_positions(self):
    """Check open positions for stop loss or take profit"""
    async with db.acquire() as conn:
        open_trades = await conn.fetch("""
            SELECT id, ticker, entry_price, quantity 
            FROM paper_trades 
            WHERE status = 'open'
        """)
        
        for trade in open_trades:
            current_price = await self.get_latest_price(trade['ticker'])
            entry_price = float(trade['entry_price'])
            
            # Calculate P&L
            price_change = (current_price - entry_price) / entry_price
            pnl = (current_price - entry_price) * trade['quantity']
            
            # Check exit conditions
            should_exit = False
            exit_reason = ""
            
            if price_change <= -self.stop_loss:
                should_exit = True
                exit_reason = "STOP_LOSS"
            elif price_change >= self.take_profit:
                should_exit = True
                exit_reason = "TAKE_PROFIT"
            elif random.random() < 0.05:  # 5% random exit (simulation)
                should_exit = True
                exit_reason = "RANDOM_EXIT"
                
            if should_exit:
                await conn.execute("""
                    UPDATE paper_trades 
                    SET status = $1, exit_price = $2, closed_at = $3, pnl = $4
                    WHERE id = $5
                """, 'closed', current_price, datetime.now(), pnl, trade['id'])
                
                # RESTORE BUDGET WHEN CLOSING POSITION
                self.budget += self.max_position_size
                
                emoji = "🟢" if pnl > 0 else "🔴"
                print(f"{emoji} Closed: {trade['ticker']} @ ${current_price:.2f} | P&L: ${pnl:.2f} ({price_change*100:+.1f}%) | {exit_reason}")
                print(f"💰 Budget restored to: ${self.budget:.2f}")
                    
    async def process_new_signals(self):
        """Process buy list and open new positions"""
        buy_list = await self.get_buy_list()
        
        for row in buy_list:
            ticker = row['ticker']
            price = await self.get_latest_price(ticker)
            
            # Check if we have budget
            if self.max_position_size <= self.budget:
                await self.open_position(ticker, price)
                self.budget -= self.max_position_size
                await asyncio.sleep(0.5)  # Avoid overwhelming
                
    async def calculate_stats(self):
        """Calculate and display trading stats"""
        async with db.acquire() as conn:
            stats = await conn.fetchrow("""
                SELECT 
                    COUNT(*) as total_trades,
                    COUNT(*) FILTER (WHERE status = 'open') as open_trades,
                    COUNT(*) FILTER (WHERE status = 'closed') as closed_trades,
                    SUM(pnl) FILTER (WHERE status = 'closed') as total_pnl,
                    COUNT(*) FILTER (WHERE pnl > 0) as winning_trades,
                    COUNT(*) FILTER (WHERE pnl < 0) as losing_trades
                FROM paper_trades
            """)
            
            if stats['closed_trades'] > 0:
                win_rate = (stats['winning_trades'] / stats['closed_trades']) * 100
                print(f"\n📊 Stats: {stats['open_trades']} open | {stats['closed_trades']} closed | Win Rate: {win_rate:.1f}% | Total P&L: ${stats['total_pnl']:.2f}")
                
    async def run(self):
        """Main trading loop"""
        await self.connect()
        
        print("🤖 Paper Trader Started!")
        print(f"💰 Budget: ${self.budget}")
        print(f"📊 Strategy: {self.stop_loss*100}% stop loss, {self.take_profit*100}% take profit")
        
        while True:
            try:
                # Check existing positions
                await self.check_positions()
                
                # Open new positions from buy list
                await self.process_new_signals()
                
                # Show stats
                await self.calculate_stats()
                
                # Wait before next cycle
                await asyncio.sleep(30)  # Check every 30 seconds
                
            except Exception as e:
                print(f"❌ Trading error: {e}")
                await asyncio.sleep(10)

if __name__ == "__main__":
    trader = PaperTrader()
    asyncio.run(trader.run())