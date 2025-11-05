from src.data_flow import DataProcessor
from config.config import Config


if __name__ == "__main__":
    data_processor = DataProcessor(use_debezium=Config.USE_DEBEZIUM)
    data_processor.run()
