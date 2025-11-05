# Binance Cryptocurrency Data Pipeline with CDC

A real-time cryptocurrency data pipeline that fetches market data from Binance API, stores it in PostgreSQL, and replicates to Cassandra using Change Data Capture (CDC) with two modes: Debezium-based streaming and custom timestamp-based replication.

## Architecture

The system consists of several components working together:

- **Data Collection**: Fetches 24h ticker data and 1-minute candlesticks from Binance API
- **Primary Storage**: PostgreSQL for transactional data storage
- **Analytics Storage**: Cassandra for high-performance analytics queries
- **CDC Layer**: Two replication modes:
  - **Debezium Mode**: Real-time streaming via Kafka
  - **Custom Mode**: Timestamp-based batch replication
- **Monitoring**: Grafana dashboard for data visualization

## Features

- Real-time cryptocurrency data collection from Binance
- Dual database architecture (PostgreSQL + Cassandra)
- Configurable CDC modes (Debezium or custom replication)
- Support for multiple trading pairs (BTC, ETH, BNB, ADA, SOL)
- Dockerized deployment with all dependencies
- Grafana dashboard for monitoring
- Configurable intervals for data fetching and CDC

## Quick Start

### Prerequisites

- Docker and Docker Compose
- Python 3.9+ (for local development)

### Running with Docker

1. **Clone and navigate to the project:**
   ```bash
   git clone <repository-url>
   cd binance_cdc
   ```

2. **Start all services:**
   ```bash
   # Default mode (custom CDC)
   docker-compose up -d
   
   # Or with Debezium CDC
   USE_DEBEZIUM=true docker-compose up -d
   ```

3. **Access services:**
   - Grafana Dashboard: http://localhost:3001 (admin/admin)
   - Cassandra: localhost:9042
   - Kafka: localhost:9092

### Configuration

Environment variables can be set in `docker-compose.yml` or via `.env` file:

```bash
# CDC Mode
USE_DEBEZIUM=false          # true for Debezium, false for custom CDC

# Timing Intervals (seconds)
FETCH_INTERVAL=60           # Data fetch interval from Binance
CDC_INTERVAL=10             # Custom CDC sync interval

# Database Connections
POSTGRES_HOST=postgres
CASSANDRA_HOSTS=cassandra
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
```

## Project Structure

```
binance_cdc/
├── config/
│   ├── config.py              # Configuration management
│   └── debezium-connector.json # Debezium connector config
├── src/
│   ├── cdc/
│   │   ├── debezium_consumer.py    # Debezium Kafka consumer
│   │   └── replicator.py            # Custom CDC replicator
│   ├── clients/
│   │   └── binance_client.py        # Binance API client
│   ├── database/
│   │   ├── cassandra_manager.py     # Cassandra operations
│   │   └── postgres_manager.py      # PostgreSQL operations
│   ├── models/
│   │   └── crypto_data.py           # Data models
│   └── data_flow.py                 # Main data processor
├── grafana/                         # Grafana provisioning
├── scripts/
│   └── setup_debezium.sh           # Debezium setup script
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── main.py                         # Application entry point
```

## CDC Modes

### 1. Debezium Mode (Real-time)

When `USE_DEBEZIUM=true`, the system uses Debezium for real-time CDC:

- Debezium connector captures PostgreSQL changes
- Changes are published to Kafka topics
- Consumer processes events in real-time
- Near-zero latency data replication

### 2. Custom Mode (Batch)

When `USE_DEBEZIUM=false`, the system uses timestamp-based replication:

- Periodic polling of PostgreSQL for new records
- Batch replication to Cassandra
- Configurable sync intervals
- Lower resource usage

## Data Models

### Ticker24h
- Symbol, price changes, volume data
- 24-hour trading statistics
- Updated every fetch interval

### Kline
- OHLCV data (Open, High, Low, Close, Volume)
- 1-minute candlesticks
- Historical price data

## Development

### Local Development

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Set up environment:**
   ```bash
   cp .env.example .env
   # Edit .env with your configuration
   ```

3. **Run locally:**
   ```bash
   python main.py
   ```

### Database Setup

The application automatically creates necessary tables and keyspaces on startup:

- PostgreSQL: `ticker_24h`, `klines` tables
- Cassandra: `crypto_data` keyspace with corresponding tables

## Monitoring

Grafana dashboard provides:
- Real-time price charts
- Trading volume metrics
- System performance indicators
- Data pipeline health status

Access at: http://localhost:3001

## API Endpoints

The system integrates with Binance API:
- `/api/v3/ticker/24hr` - 24-hour ticker statistics
- `/api/v3/klines` - Kline/candlestick data
- `/api/v3/ticker/price` - Current price

## Troubleshooting

### Common Issues

1. **Debezium not working:**
   - Ensure `USE_DEBEZIUM=true` is set
   - Check Kafka connectivity
   - Verify Debezium connector registration

2. **Cassandra connection issues:**
   - Check Cassandra container health
   - Verify keyspace creation
   - Ensure proper network connectivity

3. **Data not appearing in Grafana:**
   - Check data source configuration
   - Verify Cassandra connection
   - Check data replication status

### Logs

Monitor application logs:
```bash
docker-compose logs -f app
```

## License

This project is licensed under the MIT License.