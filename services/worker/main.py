import os
import sys
import asyncio
import random
import time
from datetime import datetime, timedelta
import asyncpg
import redis
import aiohttp
import yfinance as yf
import pandas as pd
import numpy as np

sys.path.append('/app')
from shared.database import db

class HighRiskScanner:
    def __init__(self):
        self.redis_client = None
        self.scan_interval = 60  # seconds between scans
        self.is_market_hours = False
        
        # High-risk strategy parameters
        self.min_price = 0.10  # Penny stocks
        self.max_price = 10.00  # Under $10
        self.min_volume = 1000000  # Minimum volume for liquidity
        self.volatility_threshold = 0.05  # 5% move triggers alert
        self.rsi_oversold = 30  # RSI under 30 = oversold
        self.volume_spike = 2.0  # 2x average volume
        
    async def connect(self):
        """Initialize connections"""
        await db.connect()
        self.redis_client = redis.from_url(os.getenv('REDIS_URL'), decode_responses=True)
        print("🚀 High-Risk Scanner connected to database and Redis")
        
    async def get_penny_stocks(self):
        """Get list of penny/high-risk stocks to scan"""
        # Real penny stocks and volatile tickers
        penny_stocks = [
            # Cannabis stocks
            'SNDL', 'HEXO', 'ACB', 'TLRY', 'CGC', 'CRON',
            'OGI', 'VFF', 'GRWG', 'CURLF',
            
            # Biotech pennies
            'OCGN', 'VXRT', 'NVAX', 'INO', 'SRNE', 'IBIO', 
            'BNGO', 'PROG', 'ATER', 'XELA', 'CEI',
            
            # Energy pennies
            'ENSV', 'HUSA', 'INDO', 'IMPP', 'USWS', 'REI',
            'GEVO', 'AMTX', 'PECK', 'VTNR',
            
            # Tech/EV pennies  
            'IDEX', 'SOLO', 'WKHS', 'RIDE', 'NKLA', 'HYLN',
            'BLNK', 'CHPT', 'EVGO', 'FSR', 'GOEV', 'ARVL',
            'MULN', 'FFIE', 'LCID', 'RIVN',
            
            # Meme stocks
            'AMC', 'GME', 'BB', 'NOK', 'EXPR', 'KOSS',
            'BBBY', 'WISH', 'CLOV', 'SOFI', 'PLTR',
            
            # Crypto-related
            'RIOT', 'MARA', 'BTBT', 'CAN', 'EBON', 'SOS',
            'NCTY', 'LGHL', 'GREE', 'HUT', 'BITF', 'HIVE',
            'ARBK', 'CIFR', 'BTDR', 'MSTR'
        ]
        
        # Only add test tickers if explicitly in simulate mode
        if os.getenv('SIMULATE') == 'true' and os.getenv('USE_REAL_DATA') != 'true':
            for i in range(50):
                penny_stocks.append(f"TEST{i:03d}")
        
        # Remove duplicates and sort
        penny_stocks = list(set(penny_stocks))
        penny_stocks.sort()
        
        print(f"📊 Scanning {len(penny_stocks)} stocks ({'REAL' if os.getenv('USE_REAL_DATA') == 'true' else 'MIXED'} mode)")
        return penny_stocks
        
    async def calculate_signals(self, ticker, data):
        """Calculate buy signals for high-risk strategy"""
        signals = []
        
        if data is None or len(data) < 2:
            return signals
            
        current_price = data['Close'].iloc[-1]
        prev_price = data['Close'].iloc[-2] if len(data) > 1 else current_price
        current_volume = data['Volume'].iloc[-1]
        
        # Price within penny stock range
        if self.min_price <= current_price <= self.max_price:
            
            # 1. Volume spike detection
            if len(data) >= 20:
                avg_volume = data['Volume'].rolling(20).mean().iloc[-1]
                if pd.notna(avg_volume) and avg_volume > 0 and current_volume > avg_volume * self.volume_spike:
                    signals.append({
                        'type': 'VOLUME_SPIKE',
                        'strength': min((current_volume / avg_volume), 5.0) / 5.0,
                        'message': f"Volume {current_volume/avg_volume:.1f}x average"
                    })
                
            # 2. Price momentum (sharp moves)
            if prev_price > 0:
                price_change = (current_price - prev_price) / prev_price
                if abs(price_change) > self.volatility_threshold:
                    signals.append({
                        'type': 'PRICE_BREAKOUT' if price_change > 0 else 'OVERSOLD_BOUNCE',
                        'strength': min(abs(price_change) / 0.10, 1.0),
                        'message': f"{price_change*100:+.1f}% move detected"
                    })
                
            # 3. RSI calculation
            if len(data) >= 14:
                delta = data['Close'].diff()
                gain = (delta.where(delta > 0, 0)).rolling(14).mean()
                loss = (-delta.where(delta < 0, 0)).rolling(14).mean()
                
                if loss.iloc[-1] != 0:
                    rs = gain.iloc[-1] / loss.iloc[-1]
                    rsi = 100 - (100 / (1 + rs))
                    
                    if rsi < self.rsi_oversold:
                        signals.append({
                            'type': 'RSI_OVERSOLD',
                            'strength': (self.rsi_oversold - rsi) / self.rsi_oversold,
                            'message': f"RSI {rsi:.0f} (oversold)"
                        })
                    elif rsi > 70:
                        signals.append({
                            'type': 'RSI_OVERBOUGHT',
                            'strength': (rsi - 70) / 30,
                            'message': f"RSI {rsi:.0f} (overbought - short signal)"
                        })
                    
            # 4. Gap detection
            if len(data) >= 2:
                overnight_gap = (data['Open'].iloc[-1] - data['Close'].iloc[-2]) / data['Close'].iloc[-2]
                if abs(overnight_gap) > 0.05:  # 5% gap
                    signals.append({
                        'type': 'GAP_UP' if overnight_gap > 0 else 'GAP_DOWN',
                        'strength': min(abs(overnight_gap) / 0.15, 1.0),
                        'message': f"{overnight_gap*100:+.1f}% gap detected"
                    })
                    
        return signals
        
    async def scan_stock(self, ticker):
        """Scan individual stock for signals using real market data"""
        try:
            # Skip test tickers if we're in real data mode
            if ticker.startswith('TEST'):
                if os.getenv('USE_REAL_DATA') == 'true':
                    return None
                else:
                    return await self.simulate_stock_data(ticker)
            
            # Get real data from yfinance
            stock = yf.Ticker(ticker)
            
            # Try to get intraday data first (1-minute bars)
            try:
                data = stock.history(period="1d", interval="1m")
                
                # If intraday data is empty, try daily data
                if data.empty:
                    data = stock.history(period="5d", interval="1d")
                    
            except Exception as e:
                print(f"⚠️ Error getting data for {ticker}: {e}")
                # Fallback to daily data
                data = stock.history(period="5d", interval="1d")
            
            if data.empty:
                return None
                
            signals = await self.calculate_signals(ticker, data)
            
            if signals:
                current_price = data['Close'].iloc[-1]
                current_volume = data['Volume'].iloc[-1]
                
                # Calculate overall signal strength
                total_strength = sum(s['strength'] for s in signals) / len(signals)
                
                return {
                    'ticker': ticker,
                    'price': float(current_price),
                    'volume': int(current_volume),
                    'signals': signals,
                    'total_strength': total_strength,
                    'timestamp': datetime.now()
                }
                
        except Exception as e:
            if 'TEST' not in ticker:  # Don't log errors for test tickers
                print(f"❌ Error scanning {ticker}: {e}")
            return None
            
    async def simulate_stock_data(self, ticker):
        """Generate simulated data for testing (only used when SIMULATE=true)"""
        random.seed(hash(ticker) + int(time.time() / 60))
        
        price = random.uniform(self.min_price, self.max_price)
        volume = random.randint(self.min_volume, self.min_volume * 10)
        
        # Randomly generate signals
        signals = []
        if random.random() < 0.1:  # 10% chance of signal
            signal_type = random.choice(['VOLUME_SPIKE', 'PRICE_BREAKOUT', 'RSI_OVERSOLD'])
            signals.append({
                'type': signal_type,
                'strength': random.uniform(0.5, 1.0),
                'message': f"Simulated {signal_type}"
            })
            
        if signals:
            return {
                'ticker': ticker,
                'price': price,
                'volume': volume,
                'signals': signals,
                'total_strength': signals[0]['strength'],
                'timestamp': datetime.now()
            }
        return None
        
    async def save_alert(self, alert_data):
        """Save alert to database and check if it should go to buy list"""
        async with db.acquire() as conn:
            # Save to alerts table
            await conn.execute("""
                INSERT INTO alerts (ticker, price, volume, signal_type, created_at)
                VALUES ($1, $2, $3, $4, $5)
            """, 
                alert_data['ticker'],
                alert_data['price'],
                alert_data['volume'],
                ','.join([s['type'] for s in alert_data['signals']]),
                alert_data['timestamp']
            )
            
            # Auto-add to buy list if signal is strong enough
            if alert_data['total_strength'] > 0.7:  # 70% strength threshold
                await conn.execute("""
                    INSERT INTO buy_list (ticker, added_by, status)
                    VALUES ($1, $2, 'active')
                    ON CONFLICT (ticker, status) DO NOTHING
                """, alert_data['ticker'], 'scanner')
                
                print(f"🎯 {alert_data['ticker']} auto-added to buy list (strength: {alert_data['total_strength']:.2f})")
                
            # Store in Redis for real-time access
            if self.redis_client:
                self.redis_client.setex(
                    f"alert:{alert_data['ticker']}", 
                    300,  # Expire after 5 minutes
                    str(alert_data)
                )
            
    async def run_scan_cycle(self):
        """Run one complete scan cycle"""
        print(f"\n🔍 Starting scan cycle at {datetime.now().strftime('%H:%M:%S')}")
        
        stocks = await self.get_penny_stocks()
        alerts_found = 0
        
        # Scan in batches to avoid overwhelming the API
        batch_size = 10
        for i in range(0, len(stocks), batch_size):
            batch = stocks[i:i + batch_size]
            tasks = [self.scan_stock(ticker) for ticker in batch]
            results = await asyncio.gather(*tasks)
            
            for result in results:
                if result:
                    await self.save_alert(result)
                    alerts_found += 1
                    
                    # Color code based on signal type
                    signal_types = [s['type'] for s in result['signals']]
                    if 'VOLUME_SPIKE' in signal_types:
                        emoji = "📊"
                    elif 'RSI_OVERSOLD' in signal_types:
                        emoji = "📉"
                    elif 'PRICE_BREAKOUT' in signal_types:
                        emoji = "🚀"
                    else:
                        emoji = "⚡"
                        
                    print(f"{emoji} Alert: {result['ticker']} @ ${result['price']:.2f} - {result['signals'][0]['message']}")
                    
            # Small delay between batches to respect API limits
            await asyncio.sleep(1)
            
        print(f"✅ Scan complete: {alerts_found} alerts from {len(stocks)} stocks")
        
        # Update stats in Redis
        if self.redis_client:
            self.redis_client.hincrby('scanner:stats', 'total_scans', 1)
            self.redis_client.hincrby('scanner:stats', 'total_alerts', alerts_found)
            self.redis_client.set('scanner:last_run', datetime.now().isoformat())
        
    async def check_market_hours(self):
        """Check if market is open (EST timezone)"""
        from datetime import timezone
        import pytz
        
        # Get current time in EST
        est = pytz.timezone('US/Eastern')
        now = datetime.now(est)
        weekday = now.weekday()
        hour = now.hour
        minute = now.minute
        
        # For testing/development, allow override
        if os.getenv('SIMULATE') == 'true':
            return True
            
        # Market hours: Mon-Fri, 9:30 AM - 4:00 PM EST
        if weekday < 5:  # Monday = 0, Friday = 4
            # Pre-market: 4:00 AM - 9:30 AM
            if (hour == 4 and minute >= 0) or (hour > 4 and hour < 9) or (hour == 9 and minute < 30):
                print("📈 Pre-market hours")
                return True
            # Regular market: 9:30 AM - 4:00 PM
            elif (hour == 9 and minute >= 30) or (hour > 9 and hour < 16):
                return True
            # After-hours: 4:00 PM - 8:00 PM
            elif hour >= 16 and hour < 20:
                print("📉 After-hours trading")
                return True
                
        return False
        
    async def run(self):
        """Main scanner loop"""
        await self.connect()
        
        print("🚀 High-Risk Scanner Started!")
        print(f"📊 Strategy: ${self.min_price}-${self.max_price}, >{self.min_volume:,} volume")
        print(f"⚡ Signals: {self.volatility_threshold*100}% moves, {self.volume_spike}x volume spikes")
        print(f"🔧 Mode: {'REAL DATA' if os.getenv('USE_REAL_DATA') == 'true' else 'SIMULATION'}")
        
        while True:
            try:
                if await self.check_market_hours() or os.getenv('SIMULATE') == 'true':
                    await self.run_scan_cycle()
                else:
                    print("💤 Market closed, waiting...")
                    
                await asyncio.sleep(self.scan_interval)
                
            except Exception as e:
                print(f"❌ Scanner error: {e}")
                await asyncio.sleep(10)

if __name__ == "__main__":
    scanner = HighRiskScanner()
    asyncio.run(scanner.run())