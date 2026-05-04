# Build stage
FROM registry.pdmfc.com/pdm/compactor:base AS builder

WORKDIR /usr/src/app
COPY Cargo.toml Cargo.lock ./
COPY src ./src

# Build the application
RUN cargo build --release --features jemalloc

# Runtime stage
FROM debian:bookworm-slim

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    libssl3 \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Create app directory
RUN mkdir -p /app

# Copy the binary from builder stage
COPY --from=builder /usr/src/app/target/release/compactor /app/compactor

# Copy the configuration file
COPY config.toml /app/config.toml

# Add non-root user and group
RUN groupadd -g 10001 appgroup && useradd -u 10001 -g appgroup -s /usr/sbin/nologin appuser

# Set proper permissions
RUN chown -R appuser:appgroup /app
USER appuser

# Set working directory
WORKDIR /app

# Default command
CMD ["/app/compactor"]

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD  kill -0 1 || exit 1

EXPOSE 8080