# Parquet File Compactor

A standalone Rust application that performs background compaction of Parquet files and bucket metadata management, converted from Python functions in the SCAR collector.

## Features

- **Asynchronous Processing**: Uses Tokio for async file operations and periodic tasks
- **Redis Integration**: Connects to Redis for index and file tracking (with filesystem fallback)
- **Bucket Info Storage**: Periodically scans bucket directories and stores file metadata in Redis
- **Intelligent Partitioning**: Groups files by date and partitions by size/count limits
- **Graceful Shutdown**: Handles SIGINT/SIGTERM signals properly
- **Error Handling**: Moves corrupted files to a "broken" directory
- **Memory Management**: Efficient processing of large Parquet files
- **Configurable**: Supports TOML configuration files and command-line overrides

## Installation

### Prerequisites

- Rust 1.70+ 
- Redis server (will fall back to filesystem scanning if not available)

### Build

```bash
cd compactor-rust
cargo build --release
```

## Usage

### Basic Usage

```bash
# Use default configuration
./target/release/compactor

# Specify custom bucket store directory
./target/release/compactor --bucket-store /path/to/data

# Use Redis for index tracking
./target/release/compactor --redis-url redis://localhost:6379

# Enable debug logging
./target/release/compactor --log-level DEBUG
```

### Configuration File

Create a `config.toml` file:

```toml
[collector]
bucket_store = "./data"
compaction_cron_pattern = "0 1 * * *"
short_compaction_interval = "5min"
compaction_threshold = "100MB"
compaction_file_limit = 200
max_bucket_size = "1GB"
log_level = "INFO"
```

Then run:

```bash
./target/release/compactor --config config.toml
```

### Command Line Options

```
OPTIONS:
    -c, --config <FILE>          Sets a custom config file
    -b, --bucket-store <DIR>     Sets the bucket store directory
    -r, --redis-url <URL>        Sets the Redis URL
    -l, --log-level <LEVEL>      Sets the log level (DEBUG, INFO, WARN, ERROR) [default: INFO]
    --local-only                 Use only local file scanner, skip Redis connection
    --http-port <PORT>           HTTP server port (default: 8080, set to 0 to disable)
```

### HTTP Server

The compactor runs an HTTP server by default on port **8080** for data ingestion and health monitoring. You can customize the port or disable it:

```bash
# Run with default HTTP server on port 8080
./target/release/compactor --redis-url redis://localhost:6379

# Run with custom port
./target/release/compactor --http-port 9000 --redis-url redis://localhost:6379

# Disable HTTP server
./target/release/compactor --http-port 0 --redis-url redis://localhost:6379
```

**Note**: The HTTP server requires Redis to be configured.

#### Available Endpoints

##### POST /index
Submit raw data for indexing through Redis pub/sub queue for high-throughput scenarios.

**Request:**
```bash
curl -X POST http://localhost:8080/index \
  -H "Content-Type: application/octet-stream" \
  -H "X-Real-IP: 192.168.1.100" \
  --data-binary @data.bin
```

**Response (200 OK):**
```
Indexed 1024 bytes from 192.168.1.100 in 2ms. Headers: [host: localhost:8080, x-request-id: , x-real-ip: 192.168.1.100, ...]
```

**Response (500 Internal Server Error):**
```
Failed to queue data from 192.168.1.100 in 5ms. Error: Connection refused
```

##### GET /health
Basic health check endpoint that returns system status and resource usage.

**Request:**
```bash
curl http://localhost:8080/health
```

**Response (200 OK):**
```json
{
  "status": "ok",
  "description": "Service is healthy",
  "memory_mb": "45.23"
}
```

##### GET /ready
Comprehensive readiness check including Redis connectivity.

**Request:**
```bash
curl http://localhost:8080/ready
```

**Response (200 OK):**
```json
{
  "status": "ready",
  "redis": "connected"
}
```

**Response (503 Service Unavailable):**
```json
{
  "status": "not ready",
  "error": "Failed to connect to Redis",
  "detail": "Connection refused (os error 61)"
}
```

#### Use Cases

- **Data Ingestion**: Use the `/index` endpoint to queue data for processing via Redis
- **Health Monitoring**: Use `/health` for basic liveness checks
- **Readiness Probes**: Use `/ready` for Kubernetes readiness probes or load balancer health checks
- **Version Info**: Use `/version` to get the current compactor version

## Architecture

The compactor consists of several modules:

### `config.rs`
- Handles configuration loading from TOML files
- Provides defaults and command-line overrides
- Parses duration and size strings (e.g., "5min", "100MB")

### `timestamp.rs`
- Extracts timestamps from Parquet filenames
- Handles the `YYYYMMDDHHMMSS` format used by the collector
- Groups files by date for compaction

### `redis_client.rs`
- Redis integration for tracking indexes and file lists
- Fallback to filesystem scanning when Redis is unavailable
- Mock client for testing and Redis-free operation

### `parquet_utils.rs`
- Parquet file metadata reading and validation
- File merging using Apache Arrow
- Schema compatibility checking
- Error handling for corrupted files

### `compactor.rs`
- Main compaction logic
- File partitioning and grouping algorithms
- Process management and timeout handling
- Graceful shutdown coordination

## How It Works

1. **Discovery**: Scans Redis or filesystem to find available indexes
2. **Grouping**: Groups Parquet files by date (YYYYMMDD)
3. **Filtering**: Removes files that are too large or don't exist
4. **Partitioning**: Splits files into partitions respecting size and count limits
5. **Compaction**: Merges each partition into a single Parquet file
6. **Cleanup**: Renames old files and updates Redis tracking

## Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `bucket_store` | `"./data"` | Directory containing Parquet files |
| `compaction_cron_pattern` | `0 1 * * *` | When to do a full check for all files to compact |
| `short_compaction_interval` | `10min` | How often to check for new files to compact |
| `compaction_threshold` | `100MB` | Skip files larger than this |
| `compaction_file_limit` | `200` | Max files per compaction batch |
| `max_bucket_size` | `1GB` | Max uncompressed size per partition |
| `store_interval` | `60min` | How often to scan and store bucket file metadata |
| `timeout_seconds` | `600` | Timeout for compaction operations |
| `read_batch_size` | `16384` | Batch size for parquet read operations |
| `write_batch_size` | `16384` | Batch size for parquet write operations |
| `redis_url` | `None` | Redis connection string |

**Note**: The legacy `batch_size` configuration is still supported for backward compatibility. If present, it sets both `read_batch_size` and `write_batch_size` to the same value. Individual settings will override the legacy setting.

## ✅ Conversion Summary

This Rust application successfully converts Python functions from the SCAR collector (`run_compaction_task` and `store_parquet_buckets_info_task`) into a standalone, production-ready service with the following improvements:

### Key Features Implemented ✅

- **✅ Core Compaction Logic**: Full port of the Python compaction algorithm
- **✅ Bucket Info Management**: Port of the `store_parquet_buckets_info_task` from Python collector
- **✅ Async Processing**: Uses Tokio for non-blocking I/O operations  
- **✅ Redis Integration**: Connects to Redis for index tracking with filesystem fallback
- **✅ Configuration Management**: TOML-based config with CLI overrides
- **✅ Error Handling**: Comprehensive error handling with graceful degradation
- **✅ Memory Safety**: Rust's ownership system prevents memory leaks
- **✅ Performance**: Native compilation with zero-cost abstractions
- **✅ Logging**: Structured logging with configurable levels
- **✅ Graceful Shutdown**: Proper signal handling (SIGINT/SIGTERM)
- **✅ Resource Management**: Automatic cleanup and RAII principles

### What's Different from Python Version

1. **Memory Safety**: Rust's ownership system prevents common memory issues
2. **Performance**: Compiled binary is significantly faster than interpreted Python
3. **Type Safety**: Compile-time guarantees prevent many runtime errors
4. **Resource Efficiency**: Better memory usage and CPU efficiency
5. **Deployment**: Single static binary, no Python runtime required
6. **Error Handling**: More robust error handling with Result types
7. **Concurrency**: Built-in async/await with Tokio runtime

### Production Ready Features ✅

- **✅ Docker Support**: Multi-stage Dockerfile for containerized deployment
- **✅ Systemd Service**: Service files for Linux deployment  
- **✅ Installation Scripts**: Automated installation for system/user mode
- **✅ Health Checks**: Process monitoring and health validation
- **✅ Configuration**: Comprehensive configuration management
- **✅ Logging**: JSON structured logging compatible with log aggregators
- **✅ Security**: Runs with minimal privileges, no root required


## Monitoring

The compactor logs its progress at various levels:

- **INFO**: High-level operations (start/stop, file counts, timing)
- **DEBUG**: Detailed file processing information
- **WARN**: Non-fatal issues (broken files, Redis connection issues)
- **ERROR**: Fatal errors that stop the compactor

Example log output:

```
2024-07-30T10:00:00Z INFO compactor: Starting Parquet File Compactor
2024-07-30T10:00:00Z INFO compactor: ✅ Background bucket compaction task started.
2024-07-30T10:00:01Z INFO compactor: Checking for files to compact...
2024-07-30T10:00:01Z INFO compactor: Checking for files to compact in logs...
2024-07-30T10:00:02Z INFO compactor: Compacting partition 1 with 15 files for logs:20240730...
2024-07-30T10:00:05Z INFO compactor: Compaction completed in 3.2s for file logs/20240730120000-20240730130000_packed_20240730100005.parquet
```

## Development

### Running Tests

```bash
cargo test
```

### Code Coverage

```bash
cargo install cargo-tarpaulin
cargo tarpaulin --out Html
```

### Linting

```bash
cargo clippy -- -D warnings
cargo fmt
```

## Deployment

### Systemd Service

Create `/etc/systemd/system/compactor.service`:

```ini
[Unit]
Description=Parquet File Compactor
After=network.target

[Service]
Type=simple
User=compactor
WorkingDirectory=/opt/compactor
ExecStart=/opt/compactor/target/release/compactor --config /etc/compactor/config.toml
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Enable and start:

```bash
sudo systemctl enable compactor.service
sudo systemctl start compactor.service
```

### Docker

```dockerfile
FROM rust:1.70 as builder
WORKDIR /usr/src/app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/src/app/target/release/compactor /usr/local/bin/compactor
CMD ["compactor"]
```

Build and run:

```bash
docker build -t compactor .
docker run -v /path/to/data:/data compactor --bucket-store /data
```
