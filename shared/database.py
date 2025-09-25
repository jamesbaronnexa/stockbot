import os
import asyncpg
from typing import Optional

class Database:
    def __init__(self):
        self.pool = None
        
    async def connect(self):
        if not self.pool:
            # Build connection string from environment variables
            host = os.getenv('POSTGRES_HOST', 'timescaledb')
            user = os.getenv('POSTGRES_USER', 'postgres')
            password = os.getenv('POSTGRES_PASSWORD', 'password')
            database = os.getenv('POSTGRES_DB', 'stockbot')
            
            connection_string = f'postgresql://{user}:{password}@{host}:5432/{database}'
            
            self.pool = await asyncpg.create_pool(
                connection_string,
                min_size=1,
                max_size=10
            )
            
    async def disconnect(self):
        if self.pool:
            await self.pool.close()
            
    def acquire(self):
        return self.pool.acquire()
        
    async def execute(self, query, *args):
        async with self.acquire() as conn:
            return await conn.execute(query, *args)
            
    async def fetch(self, query, *args):
        async with self.acquire() as conn:
            return await conn.fetch(query, *args)
            
    async def fetchrow(self, query, *args):
        async with self.acquire() as conn:
            return await conn.fetchrow(query, *args)
            
    async def fetchval(self, query, *args):
        async with self.acquire() as conn:
            return await conn.fetchval(query, *args)

# Global database instance
db = Database()