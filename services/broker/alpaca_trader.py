import os
import sys
import asyncio
from datetime import datetime, timedelta

import alpaca_trade_api as tradeapi
from decimal import Decimal

sys.path.append('/app')
from shared.database import db


class AlpacaTrader:
    def __init__(self):
        # --- Broker connection (paper by default; flip URL for live) ---
        self.api = tradeapi.REST(
            os.getenv('ALPACA_API_KEY'),
            os.getenv('ALPACA_SECRET_KEY'),
            base_url=os.getenv('ALPACA_BASE_URL', 'https://paper-api.alpaca.markets'),
            api_version='v2'
        )

        # --- Risk & exposure knobs (env overrides; sane defaults) ---
        self.max_position_size = float(os.getenv('MAX_POSITION_SIZE', 1000))   # $ per trade
        self.max_positions = int(os.getenv('MAX_POSITIONS', 10))              # concurrent open positions

        # Stops/targets as fractions (e.g., 0.05 == 5%)
        self.stop_loss_pct = float(os.getenv('STOP_LOSS_PCT', 0.05))
        self.take_profit_pct = float(os.getenv('TAKE_PROFIT_PCT', 0.10))

        # Main loop cadence
        self.loop_sleep_seconds = int(os.getenv('LOOP_SLEEP_SECONDS', 60))

        # --- Momentum burst rule (buy if +momo_threshold over window) ---
        self.momo_window_min = int(os.getenv('MOMO_WINDOW_MIN', 3))             # Y minutes
        self.momo_threshold = float(os.getenv('MOMO_THRESHOLD', 0.02))           # +X% => 0.02 = 2%
        self.momo_cooldown_min = int(os.getenv('MOMO_COOLDOWN_MIN', 20))         # per-ticker cooldown
        self._last_trigger = {}  # ticker -> datetime (UTC)

        # Optional trading window guards (set to "" to disable)
        self.trade_start_et = os.getenv('TRADE_START_ET', '09:35')  # skip opening chaos
        self.trade_end_et   = os.getenv('TRADE_END_ET',   '15:50')  # avoid end-of-day scramble

    # -------------------- Setup / Utilities --------------------

    async def connect(self):
        await db.connect()
        account = self.api.get_account()
        print(f"💰 Connected to Alpaca - Balance: ${account.portfolio_value}")
        print(f"🏦 Buying Power: ${account.buying_power}")
        print(f"⚠️ Mode: {'PAPER' if 'paper' in str(self.api._base_url) else 'REAL MONEY'}")

        # Ensure optional watch_log exists (for visibility into what we’re scanning)
        try:
            async with db.acquire() as conn:
                await conn.execute("""
                CREATE TABLE IF NOT EXISTS watch_log (
                    id SERIAL PRIMARY KEY,
                    ticker TEXT NOT NULL,
                    observed_at TIMESTAMP NOT NULL,
                    pct_change DOUBLE PRECISION,
                    triggered BOOLEAN DEFAULT FALSE
                )
                """)
        except Exception as e:
            print(f"⚠️ Could not ensure watch_log table: {e}")

    async def can_trade(self, ticker):
        try:
            asset = self.api.get_asset(ticker)
            return asset.tradable and asset.status == 'active'
        except Exception:
            return False

    def _in_cooldown(self, ticker, now_utc):
        ts = self._last_trigger.get(ticker)
        if not ts:
            return False
        return (now_utc - ts).total_seconds() < self.momo_cooldown_min * 60

    def _et_time_guard_ok(self, now_utc):
        """Optional time-of-day filter (ET). Returns True if trading is allowed now."""
        try:
            # Alpaca times are effectively ET for market clock; approximating by reading clock
            clock = self.api.get_clock()
            now_et = clock.timestamp  # timezone-aware ET datetime from Alpaca
            start_h, start_m = map(int, self.trade_start_et.split(':')) if self.trade_start_et else (0, 0)
            end_h, end_m = map(int, self.trade_end_et.split(':')) if self.trade_end_et else (23, 59)
            start = now_et.replace(hour=start_h, minute=start_m, second=0, microsecond=0)
            end = now_et.replace(hour=end_h, minute=end_m, second=0, microsecond=0)
            return start <= now_et <= end
        except Exception:
            # If anything goes wrong, fail open to avoid blocking trades.
            return True

    # -------------------- Data & Signals --------------------

    def get_pct_change_over_minutes(self, ticker, minutes):
        """
        Uses 1-minute bars to compute % change over the last `minutes`.
        Returns a float like 0.021 for +2.1%, or None if insufficient data.
        """
        try:
            bars = self.api.get_bars(ticker, '1Min', limit=minutes + 1)
            if not bars or len(bars) < minutes + 1:
                return None
            old = float(bars[0].c)   # close N minutes ago
            last = float(bars[-1].c) # most recent close
            if old <= 0:
                return None
            return (last / old) - 1.0
        except Exception as e:
            print(f"⚠️ get_pct_change_over_minutes error for {ticker}: {e}")
            return None

    async def process_momentum_signals(self):
        """
        For each active ticker in buy_list:
          - compute % change over momo_window_min
          - if >= threshold and not in cooldown, place a bracket market buy
        """
        # Universe: your existing buy_list (status=active)
        async with db.acquire() as conn:
            rows = await conn.fetch("""
                SELECT DISTINCT ticker
                FROM buy_list
                WHERE status = 'active'
                AND ticker NOT IN (
                    SELECT symbol FROM real_trades WHERE status = 'open'
                )
                LIMIT $1
            """, self.max_positions * 3)  # scan a few multiples of max positions

        now = datetime.utcnow()

        for r in rows:
            ticker = r['ticker']

            if self._in_cooldown(ticker, now):
                continue
            if not await self.can_trade(ticker):
                continue
            if not self._et_time_guard_ok(now):
                continue

            pct = self.get_pct_change_over_minutes(ticker, self.momo_window_min)
            if pct is None:
                continue

            # Log the observation (optional analytics)
            try:
                async with db.acquire() as conn:
                    await conn.execute("""
                        INSERT INTO watch_log (ticker, observed_at, pct_change, triggered)
                        VALUES ($1, $2, $3, FALSE)
                    """, ticker, now, float(pct))
            except Exception as e:
                print(f"⚠️ watch_log insert failed for {ticker}: {e}")

            if pct >= self.momo_threshold:
                order = await self.place_buy_order(ticker, 0.9)
                if order:
                    self._last_trigger[ticker] = now
                    print(f"⚡ MOMENTUM BUY {ticker}: +{pct*100:.2f}% in {self.momo_window_min}m")

    # -------------------- Orders & Positions --------------------

    async def place_buy_order(self, ticker, signal_strength):
        """Place a market buy with OCO bracket (stop + take profit)."""
        try:
            if not await self.can_trade(ticker):
                print(f"❌ {ticker} is not tradable")
                return None

            # Latest trade price
            snapshot = self.api.get_latest_trade(ticker)
            current_price = snapshot.price

            # Quantity by dollar cap
            quantity = int(self.max_position_size / current_price)
            if quantity < 1:
                quantity = 1

            stop_price = round(current_price * (1 - self.stop_loss_pct), 2)
            take_price = round(current_price * (1 + self.take_profit_pct), 2)

            order = self.api.submit_order(
                symbol=ticker,
                qty=quantity,
                side='buy',
                type='market',
                time_in_force='day',
                order_class='bracket',
                stop_loss={'stop_price': stop_price},
                take_profit={'limit_price': take_price}
            )

            print(f"🎯 BUY ORDER: {ticker} x{quantity} @ ${current_price:.2f}")
            print(f"   Stop Loss: ${stop_price:.2f} | Take Profit: ${take_price:.2f}")

            # Log trade to DB
            async with db.acquire() as conn:
                await conn.execute("""
                    INSERT INTO real_trades (
                        ticker, broker_order_id, quantity,
                        entry_price, status, opened_at
                    ) VALUES ($1, $2, $3, $4, 'open', $5)
                """, ticker, order.id, quantity, current_price, datetime.now())

            return order

        except Exception as e:
            print(f"❌ Error placing order for {ticker}: {e}")
            return None

    async def check_positions(self):
        """Print open positions and P&L."""
        try:
            positions = self.api.list_positions()
        except Exception as e:
            print(f"⚠️ list_positions error: {e}")
            return

        for position in positions:
            try:
                current_price = float(position.current_price)
                entry_price = float(position.avg_entry_price)
                pnl = float(position.unrealized_pl)
                pnl_pct = float(position.unrealized_plpc) * 100
                print(f"📊 {position.symbol}: ${current_price:.2f} | P&L: ${pnl:.2f} ({pnl_pct:+.1f}%)")
            except Exception:
                continue

    async def get_account_info(self):
        """Basic account status."""
        account = self.api.get_account()
        return {
            'equity': float(account.equity),
            'buying_power': float(account.buying_power),
            'portfolio_value': float(account.portfolio_value),
            'pattern_day_trader': account.pattern_day_trader,
            'trades_today': account.daytrade_count
        }

    async def process_buy_signals(self):
        """
        Your original buy-list executor: opens buys for active tickers not already open.
        This stays as-is so you can still push manual picks through your DB.
        """
        async with db.acquire() as conn:
            buy_list = await conn.fetch("""
                SELECT DISTINCT ticker
                FROM buy_list
                WHERE status = 'active'
                AND ticker NOT IN (
                    SELECT symbol FROM real_trades WHERE status = 'open'
                )
                LIMIT $1
            """, self.max_positions)

        for row in buy_list:
            ticker = row['ticker']
            await self.place_buy_order(ticker, 0.7)
            await asyncio.sleep(1)  # rate limiting

    # -------------------- Main Loop --------------------

    async def run(self):
        await self.connect()
        print("🤖 Alpaca Trader Started!")

        while True:
            try:
                clock = self.api.get_clock()
                if clock.is_open:
                    info = await self.get_account_info()
                    print(f"💼 Portfolio: ${info['portfolio_value']:.2f} | Power: ${info['buying_power']:.2f}")

                    # New: momentum signals (action!)
                    await self.process_momentum_signals()

                    # Original: DB-provided buy list
                    await self.process_buy_signals()

                    # Monitor open positions
                    await self.check_positions()
                else:
                    print("🔒 Market closed")

                await asyncio.sleep(self.loop_sleep_seconds)

            except Exception as e:
                print(f"❌ Trading error: {e}")
                await asyncio.sleep(30)


if __name__ == "__main__":
    trader = AlpacaTrader()
    asyncio.run(trader.run())
