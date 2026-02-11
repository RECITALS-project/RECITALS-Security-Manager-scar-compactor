# Copilot Instructions

When using GitHub Copilot with this project, please consider the following:

## Project Overview
This is a Rust-based Parquet file compactor application that processes large datasets from SCAR collectors. It manages Redis integration, bucket metadata, and Parquet file compaction operations.

## Key Implementation Areas

### Rust Development
- Focus on memory safety and idiomatic Rust patterns
- Prioritize proper error handling with Result types
- Ensure thread-safe concurrent operations
- Validate ownership and borrowing patterns
- Write comprehensive unit tests
- Keep async boundaries explicit (avoid blocking calls inside async code paths)

### Redis Integration
- Use Redis pub/sub for high-throughput scenarios
- Implement fallback to filesystem scanning when Redis is unavailable
- Maintain proper connection management and cleanup
- Support configuration for Redis URL and fallback behavior

### Parquet File Processing
- Handle large file operations efficiently using Tokio async
- Validate Parquet schema compatibility
- Manage file merging using Apache Arrow
- Track file metadata and error handling for corrupted files

### HTTP Surface (Axum)
- Keep handler behavior explicit and deterministic
- Preserve health/readiness endpoint semantics for operations tooling
- Validate request size/content-type for ingestion endpoints
- Return stable status codes and error bodies

## Best Practices

### Code Style
- Follow Rust naming conventions (snake_case for functions)
- Use descriptive variable and function names
- Add focused comments only for non-obvious logic
- Ensure proper module organization

### Testing
- Write tests for core compaction logic
- Test Redis connection scenarios
- Validate Parquet file handling
- Create integration tests for HTTP endpoints
- Prefer fast unit tests for partitioning/grouping logic and targeted integration tests for Redis fallback and HTTP handlers

### Error Handling
- Use `Result<T, E>` patterns consistently
- Implement graceful degradation for Redis failures
- Log errors appropriately with `tracing` and actionable context
- Handle file system and network errors systematically

## Common Patterns to Avoid

- Long-lived lock guards across `.await`
- Unbounded channel/buffer growth under ingestion pressure
- Blocking I/O operations in async code
- Hidden behavior changes in health/readiness or compaction scheduling paths

## When Copilot Generates Code

Please review generated code against:
1. Rust ownership and borrowing semantics
2. Proper async/await patterns with Tokio
3. Error handling and Result types
4. Thread safety for shared state
5. Lock scope and contention risk in async contexts
6. Configuration loading and validation
7. Logging throughout the codebase

## Definition Of Done

Before merging generated or assisted code:
- `cargo fmt --check`
- `cargo clippy -- -D warnings`
- `cargo test`
- Update tests/docs when behavior or operational contracts change

This ensures the resulting code maintains the high standards of this project's architecture while leveraging Copilot's assistance efficiently.
