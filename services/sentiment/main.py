import os
import sys
import asyncio
import json
from datetime import datetime, timedelta
from typing import List, Dict, Optional
import aiohttp
import feedparser
import tweepy
import praw
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
import redis

sys.path.append('/app')
from shared.database import db

class NewsSentimentAnalyzer:
    """
    Analyzes news and social media for your existing penny stocks
    Feeds directly into your buy_list table
    """
    
    def __init__(self):
        self.redis_client = None
        self.vader = SentimentIntensityAnalyzer()
        self.scan_interval = 120  # 2 minutes between news scans
        
        # API clients
        self.twitter_client = None
        self.reddit_client = None
        
        # News RSS feeds
        self.rss_feeds = {
            'benzinga': 'https://feeds.benzinga.com/benzinga/news',
            'marketwatch': 'https://feeds.marketwatch.com/marketwatch/topstories',
            'investing': 'https://www.investing.com/rss/news.rss',
            'yahoo': 'https://feeds.finance.yahoo.com/rss/2.0/headline',
            'seekingalpha': 'https://seekingalpha.com/market_currents.xml',
            'cnbc': 'https://www.cnbc.com/id/10001147/device/rss/rss.html'
        }
        
        # High-impact keywords for penny stocks
        self.catalyst_keywords = {
            'bullish': [
                'FDA approval', 'patent', 'partnership', 'contract', 'deal',
                'breakthrough', 'positive results', 'beat', 'upgrade', 'buyout',
                'merger', 'acquisition', 'funding', 'investment', 'expansion'
            ],
            'bearish': [
                'FDA rejection', 'lawsuit', 'SEC', 'investigation', 'bankruptcy',
                'delisted', 'offering', 'dilution', 'missed', 'downgrade',
                'recalled', 'failed trial', 'halted', 'suspended'
            ],
            'high_impact': [
                'BREAKING', 'URGENT', 'JUST IN', 'ALERT', 'EXCLUSIVE'
            ]
        }
        
        # Twitter accounts that move penny stocks
        self.penny_stock_accounts = [
            'PennyStockFlow',
            'stockstobuy',
            'PennyStockPicks',
            'TimothySykes',
            'stt2318',  # Stan the Trading Man
            'InvestorsLive',
            'modern_rock',
            'TraderBryce'
        ]
        
    async def connect(self):
        """Initialize connections"""
        await db.connect()
        self.redis_client = redis.from_url(os.getenv('REDIS_URL'), decode_responses=True)
        
        # Initialize Twitter if configured
        if os.getenv('TWITTER_BEARER_TOKEN'):
            self.twitter_client = tweepy.Client(
                bearer_token=os.getenv('TWITTER_BEARER_TOKEN')
            )
            print("🐦 Twitter API connected")
            
        # Initialize Reddit if configured
        if os.getenv('REDDIT_CLIENT_ID'):
            self.reddit_client = praw.Reddit(
                client_id=os.getenv('REDDIT_CLIENT_ID'),
                client_secret=os.getenv('REDDIT_CLIENT_SECRET'),
                user_agent='StockBot/1.0'
            )
            print("🤖 Reddit API connected")
            
        print("📰 News Sentiment Analyzer connected")
        
    async def get_active_tickers(self) -> List[str]:
        """Get tickers from your existing scanner"""
        async with db.acquire() as conn:
            # Get recently alerted stocks
            recent = await conn.fetch("""
                SELECT DISTINCT ticker 
                FROM alerts 
                WHERE created_at > NOW() - INTERVAL '1 hour'
                LIMIT 50
            """)
            
            # Get stocks already in buy list
            active = await conn.fetch("""
                SELECT DISTINCT ticker 
                FROM buy_list 
                WHERE status = 'active'
            """)
            
            tickers = list(set([r['ticker'] for r in recent + active]))
            
            # Add some high-volume penny stocks always monitored
            always_watch = ['AMC', 'GME', 'SNDL', 'TLRY', 'BB', 'NAKD']
            tickers.extend(always_watch)
            
            return list(set(tickers))[:100]  # Limit to 100 for API limits
            
    async def fetch_rss_news(self, tickers: List[str]) -> List[Dict]:
        """Fetch news from RSS feeds"""
        news_items = []
        
        for source, url in self.rss_feeds.items():
            try:
                feed = feedparser.parse(url)
                
                for entry in feed.entries[:20]:  # Last 20 per feed
                    # Check if any of our tickers are mentioned
                    text = f"{entry.title} {entry.get('summary', '')}"
                    mentioned_tickers = []
                    
                    for ticker in tickers:
                        if ticker in text.upper():
                            mentioned_tickers.append(ticker)
                            
                    if mentioned_tickers or any(kw in text for kw in self.catalyst_keywords['high_impact']):
                        news_items.append({
                            'source': source,
                            'title': entry.title,
                            'summary': entry.get('summary', ''),
                            'url': entry.link,
                            'published': entry.get('published', ''),
                            'tickers': mentioned_tickers,
                            'text': text,
                            'timestamp': datetime.now()
                        })
                        
            except Exception as e:
                print(f"Error fetching {source}: {e}")
                
        return news_items
        
    async def fetch_twitter_sentiment(self, tickers: List[str]) -> List[Dict]:
        """Fetch Twitter mentions and sentiment"""
        if not self.twitter_client:
            return []
            
        twitter_data = []
        
        # Search for cashtags
        for ticker in tickers[:10]:  # API limit
            try:
                query = f"${ticker} -is:retweet lang:en"
                
                tweets = self.twitter_client.search_recent_tweets(
                    query=query,
                    max_results=10,
                    tweet_fields=['created_at', 'public_metrics', 'author_id']
                )
                
                if tweets.data:
                    for tweet in tweets.data:
                        twitter_data.append({
                            'source': 'twitter',
                            'ticker': ticker,
                            'text': tweet.text,
                            'created_at': tweet.created_at,
                            'engagement': sum(tweet.public_metrics.values()),
                            'timestamp': datetime.now()
                        })
                        
            except Exception as e:
                print(f"Twitter error for {ticker}: {e}")
                
        # Check penny stock influencers
        for account in self.penny_stock_accounts[:3]:  # Limit API calls
            try:
                query = f"from:{account} -is:retweet"
                tweets = self.twitter_client.search_recent_tweets(
                    query=query,
                    max_results=5,
                    tweet_fields=['created_at', 'public_metrics']
                )
                
                if tweets.data:
                    for tweet in tweets.data:
                        # Extract tickers from tweet
                        import re
                        found_tickers = re.findall(r'\$([A-Z]{1,5})\b', tweet.text)
                        
                        if found_tickers:
                            twitter_data.append({
                                'source': 'twitter_influencer',
                                'author': account,
                                'tickers': found_tickers,
                                'text': tweet.text,
                                'created_at': tweet.created_at,
                                'engagement': sum(tweet.public_metrics.values()),
                                'timestamp': datetime.now()
                            })
                            
            except Exception as e:
                print(f"Twitter influencer error {account}: {e}")
                
        return twitter_data
        
    async def fetch_reddit_sentiment(self, tickers: List[str]) -> List[Dict]:
        """Fetch Reddit mentions from penny stock subreddits"""
        if not self.reddit_client:
            return []
            
        reddit_data = []
        subreddits = ['pennystocks', 'RobinHoodPennyStocks', 'Shortsqueeze', 'wallstreetbets']
        
        try:
            for sub_name in subreddits:
                subreddit = self.reddit_client.subreddit(sub_name)
                
                # Get hot posts
                for post in subreddit.hot(limit=10):
                    text = f"{post.title} {post.selftext}"
                    
                    # Check for ticker mentions
                    mentioned = []
                    for ticker in tickers:
                        if ticker in text.upper():
                            mentioned.append(ticker)
                            
                    if mentioned:
                        reddit_data.append({
                            'source': f'reddit_{sub_name}',
                            'tickers': mentioned,
                            'title': post.title,
                            'text': text[:500],  # Limit text length
                            'score': post.score,
                            'comments': post.num_comments,
                            'created': datetime.fromtimestamp(post.created_utc),
                            'url': f"https://reddit.com{post.permalink}",
                            'timestamp': datetime.now()
                        })
                        
        except Exception as e:
            print(f"Reddit error: {e}")
            
        return reddit_data
        
    def calculate_sentiment(self, text: str) -> Dict:
        """Calculate sentiment using VADER and keyword analysis"""
        # VADER sentiment
        scores = self.vader.polarity_scores(text)
        
        # Boost score for catalyst keywords
        catalyst_score = 0
        for keyword in self.catalyst_keywords['bullish']:
            if keyword.lower() in text.lower():
                catalyst_score += 0.2
                
        for keyword in self.catalyst_keywords['bearish']:
            if keyword.lower() in text.lower():
                catalyst_score -= 0.2
                
        # High impact modifier
        urgency = 1.0
        for keyword in self.catalyst_keywords['high_impact']:
            if keyword in text.upper():
                urgency = 1.5
                break
                
        # Combined score
        final_score = (scores['compound'] + catalyst_score) * urgency
        
        return {
            'vader_compound': scores['compound'],
            'catalyst_score': catalyst_score,
            'urgency': urgency,
            'final_score': max(min(final_score, 1.0), -1.0),  # Clamp to [-1, 1]
            'sentiment': 'bullish' if final_score > 0.2 else 'bearish' if final_score < -0.2 else 'neutral'
        }
        
    async def process_sentiment_signals(self, all_data: List[Dict]):
        """Process all sentiment data and generate trading signals"""
        ticker_sentiments = {}
        
        for item in all_data:
            tickers = item.get('tickers', [])
            if isinstance(tickers, str):
                tickers = [tickers]
                
            for ticker in tickers:
                if ticker not in ticker_sentiments:
                    ticker_sentiments[ticker] = {
                        'bullish_count': 0,
                        'bearish_count': 0,
                        'total_score': 0,
                        'sources': [],
                        'high_impact_news': []
                    }
                    
                sentiment = self.calculate_sentiment(item.get('text', ''))
                ticker_sentiments[ticker]['total_score'] += sentiment['final_score']
                
                if sentiment['sentiment'] == 'bullish':
                    ticker_sentiments[ticker]['bullish_count'] += 1
                elif sentiment['sentiment'] == 'bearish':
                    ticker_sentiments[ticker]['bearish_count'] += 1
                    
                ticker_sentiments[ticker]['sources'].append(item['source'])
                
                # Track high-impact news
                if sentiment['urgency'] > 1.0 or abs(sentiment['catalyst_score']) > 0.2:
                    ticker_sentiments[ticker]['high_impact_news'].append({
                        'title': item.get('title', item.get('text', '')[:100]),
                        'score': sentiment['final_score'],
                        'source': item['source']
                    })
                    
        return ticker_sentiments
        
    async def save_sentiment_signals(self, ticker_sentiments: Dict):
        """Save strong sentiment signals to database"""
        async with db.acquire() as conn:
            for ticker, data in ticker_sentiments.items():
                total_mentions = data['bullish_count'] + data['bearish_count']
                
                if total_mentions > 0:
                    avg_sentiment = data['total_score'] / total_mentions
                    
                    # Save to new sentiment_signals table (you'll need to create this)
                    await conn.execute("""
                        INSERT INTO alerts (ticker, price, volume, signal_type, created_at)
                        VALUES ($1, $2, $3, $4, $5)
                    """,
                        ticker,
                        0.0,  # Will be updated by price fetcher
                        total_mentions,  # Use mention count as volume
                        f"SENTIMENT_{data['sentiment'].upper()}",
                        datetime.now()
                    )
                    
                    # Auto-add to buy list if strong bullish sentiment
                    if avg_sentiment > 0.5 and total_mentions >= 3:
                        await conn.execute("""
                            INSERT INTO buy_list (ticker, added_by, status)
                            VALUES ($1, $2, 'active')
                            ON CONFLICT (ticker, status) DO NOTHING
                        """, ticker, 'sentiment')
                        
                        print(f"🎯 {ticker} added to buy list - Sentiment: {avg_sentiment:.2f}, Mentions: {total_mentions}")
                        
                    # Store in Redis for real-time access
                    self.redis_client.setex(
                        f"sentiment:{ticker}",
                        600,  # 10 minute expiry
                        json.dumps({
                            'score': avg_sentiment,
                            'mentions': total_mentions,
                            'sources': list(set(data['sources'])),
                            'high_impact': data['high_impact_news']
                        })
                    )
                    
                    # Log high-impact news
                    if data['high_impact_news']:
                        print(f"📰 {ticker} High-Impact News:")
                        for news in data['high_impact_news'][:2]:
                            print(f"   - {news['title'][:80]}... (score: {news['score']:.2f})")
                            
    async def run_sentiment_cycle(self):
        """Run one complete sentiment analysis cycle"""
        print(f"\n📰 Starting sentiment scan at {datetime.now().strftime('%H:%M:%S')}")
        
        # Get tickers to monitor
        tickers = await self.get_active_tickers()
        print(f"📊 Monitoring {len(tickers)} tickers for sentiment")
        
        all_data = []
        
        # Fetch from all sources
        print("  📡 Fetching RSS news...")
        news = await self.fetch_rss_news(tickers)
        all_data.extend(news)
        print(f"    Found {len(news)} relevant news items")
        
        if self.twitter_client:
            print("  🐦 Fetching Twitter sentiment...")
            twitter = await self.fetch_twitter_sentiment(tickers)
            all_data.extend(twitter)
            print(f"    Found {len(twitter)} tweets")
            
        if self.reddit_client:
            print("  🤖 Fetching Reddit sentiment...")
            reddit = await self.fetch_reddit_sentiment(tickers)
            all_data.extend(reddit)
            print(f"    Found {len(reddit)} Reddit posts")
            
        # Process sentiment
        print("  🧠 Analyzing sentiment...")
        ticker_sentiments = await self.process_sentiment_signals(all_data)
        
        # Save signals
        await self.save_sentiment_signals(ticker_sentiments)
        
        # Update stats
        self.redis_client.hincrby('sentiment:stats', 'total_scans', 1)
        self.redis_client.hincrby('sentiment:stats', 'total_items', len(all_data))
        self.redis_client.set('sentiment:last_run', datetime.now().isoformat())
        
        print(f"✅ Sentiment scan complete: {len(ticker_sentiments)} tickers analyzed")
        
    async def run(self):
        """Main sentiment analysis loop"""
        await self.connect()
        
        print("📰 News Sentiment Analyzer Started!")
        print(f"📡 Monitoring RSS feeds: {len(self.rss_feeds)}")
        print(f"🐦 Twitter: {'Connected' if self.twitter_client else 'Not configured'}")
        print(f"🤖 Reddit: {'Connected' if self.reddit_client else 'Not configured'}")
        
        while True:
            try:
                await self.run_sentiment_cycle()
                await asyncio.sleep(self.scan_interval)
                
            except Exception as e:
                print(f"❌ Sentiment analyzer error: {e}")
                await asyncio.sleep(30)

if __name__ == "__main__":
    analyzer = NewsSentimentAnalyzer()
    asyncio.run(analyzer.run())