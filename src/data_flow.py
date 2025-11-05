import time
import threading
from datetime import datetime
from typing import List, Optional
from src.clients.binance_client import CryptoAPIClient
from src.database.postgres_manager import SQLDatabaseManager
from src.database.cassandra_manager import NoSQLDatabaseManager
from src.cdc.replicator import DataSyncReplicator
from config.config import Config


class DataProcessor:
    def __init__(self, trading_pairs: Optional[List[str]] = None, use_debezium: bool = False):
        self.crypto_client = CryptoAPIClient()
        self.sql_db = SQLDatabaseManager()
        self.nosql_db = NoSQLDatabaseManager()
        self.use_debezium = use_debezium
        self.trading_pairs = trading_pairs or ["BTCUSDT", "ETHUSDT", "BNBUSDT", "ADAUSDT", "SOLUSDT"]

        if use_debezium:
            from src.cdc.debezium_consumer import DebeziumConsumer
            self.debezium = DebeziumConsumer(self.nosql_db)
            self.cdc_thread = None
        else:
            self.cdc = DataSyncReplicator(self.sql_db, self.nosql_db)

    def collect_price_data(self):
        price_data = self.crypto_client.get_24h_tickers(self.trading_pairs)
        self.sql_db.insert_tickers(price_data)
        print(f"[{datetime.now()}] Stored {len(price_data)} price records")

    def collect_candlestick_data(self):
        for pair in self.trading_pairs:
            candlesticks = self.crypto_client.get_klines(pair, interval="1m", limit=10)
            self.sql_db.insert_klines(candlesticks)
        print(f"[{datetime.now()}] Stored candlesticks for {len(self.trading_pairs)} trading pairs")

    def start_cdc_consumer(self):
        self.cdc_thread = threading.Thread(target=self.debezium.consume, daemon=True)
        self.cdc_thread.start()

    def execute_data_sync(self):
        count = self.cdc.replicate_all()
        if count > 0:
            print(f"[{datetime.now()}] Synced {count} records to analytics database")

    def run(self):
        cdc_mode = "Debezium" if self.use_debezium else "Custom timestamp-based"
        print(f"Starting cryptocurrency data processor with {cdc_mode} CDC...")

        if self.use_debezium:
            self.start_cdc_consumer()

        last_fetch = 0
        last_sync = 0

        try:
            while True:
                current = time.time()

                if current - last_fetch >= Config.FETCH_INTERVAL:
                    self.collect_price_data()
                    self.collect_candlestick_data()
                    last_fetch = current

                if not self.use_debezium and current - last_sync >= Config.CDC_INTERVAL:
                    self.execute_data_sync()
                    last_sync = current

                time.sleep(1)

        except KeyboardInterrupt:
            print("\nShutting down data processor...")
        finally:
            self.sql_db.close()
            if self.use_debezium:
                self.debezium.close()
            self.nosql_db.close()
