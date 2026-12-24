"""
Storage for each alliance's Activity Log channel. It's picked under Channel Setup.
"""
from discord.ext import commands
import sqlite3
import logging
from contextlib import closing

logger = logging.getLogger('alliance')

class AllianceLogs(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.setup_database()

    def setup_database(self):
        try:
            with closing(sqlite3.connect('db/settings.sqlite', timeout=30.0)) as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS alliance_logs (
                        alliance_id INTEGER PRIMARY KEY,
                        channel_id INTEGER,
                        FOREIGN KEY (alliance_id) REFERENCES alliance_list (alliance_id)
                    )
                """)
        except Exception as e:
            logger.error(f"Error setting up log system database: {e}")
            print(f"Error setting up log system database: {e}")


async def setup(bot):
    await bot.add_cog(AllianceLogs(bot))
