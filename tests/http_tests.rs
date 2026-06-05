use axum::{
    http::StatusCode,
    routing::{get, post},
    Router,
};
use axum_test::TestServer;
use compactor::{
    compact_handler, health_handler, index_handler, legacy_index_handler, memory_handler,
    ready_handler, AppState,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};

use mockall::mock;

mock! {
    pub RedisOpsImpl {}
    impl compactor::http_handlers::RedisOps for RedisOpsImpl {
        fn lpush(&mut self, channel: &str, data: &[u8]) -> Result<i32, redis::RedisError>;
        fn ping(&mut self) -> Result<String, redis::RedisError>;
        fn cache_get(&mut self, key: &str) -> Result<Option<String>, redis::RedisError>;
        fn cache_set(&mut self, key: &str, ttl_secs: usize, value: &str) -> Result<(), redis::RedisError>;
    }
}

/// Builds an AppState with auth disabled (the default). All existing tests use this.
fn make_state(redis: MockRedisOpsImpl) -> AppState {
    AppState {
        redis_ops: Arc::new(Mutex::new(redis)),
        compactor: None,
        agent_tracker: None,
        index_auth_enabled: false,
        jwt_secret_key: String::new(),
        jwt_algorithm: "HS256".to_string(),
        db_pool: None,
    }
}

/// Builds an AppState with auth enabled but no DB pool (fails closed).
fn make_state_auth_no_db(redis: MockRedisOpsImpl, secret: &str) -> AppState {
    AppState {
        redis_ops: Arc::new(Mutex::new(redis)),
        compactor: None,
        agent_tracker: None,
        index_auth_enabled: true,
        jwt_secret_key: secret.to_string(),
        jwt_algorithm: "HS256".to_string(),
        db_pool: None,
    }
}

#[tokio::test]
async fn test_health_endpoint() {
    // Create a test server with the health handler
    let app = Router::new().route("/health", get(health_handler));

    let server = TestServer::new(app);

    // Test the health endpoint
    let response = server.get("/health").await;

    assert_eq!(response.status_code(), StatusCode::OK);

    let json_response: serde_json::Value = response.json();
    assert_eq!(json_response["status"], "ok");
    assert_eq!(json_response["description"], "Service is healthy");
    assert!(json_response["memory_mb"].is_string());
}

#[tokio::test]
async fn test_memory_endpoint() {
    // Create a test server with the memory handler
    let app = Router::new().route("/memory", get(memory_handler));

    let server = TestServer::new(app);

    // Test the memory endpoint
    let response = server.get("/memory").await;

    assert_eq!(response.status_code(), StatusCode::OK);

    let memory_info: serde_json::Value = response.json();
    assert!(memory_info["rss_bytes"].is_string());
    assert!(memory_info["rss_kb"].is_string());
    assert!(memory_info["rss_mb"].is_string());
    assert!(memory_info["virtual_bytes"].is_string());
    assert!(memory_info["virtual_kb"].is_string());
    assert!(memory_info["virtual_mb"].is_string());
    assert!(memory_info["cpu_usage_percent"].is_string());
}

#[tokio::test]
async fn test_ready_endpoint_redis_connected() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis
        .expect_ping()
        .returning(|| Ok("PONG".to_string()));

    let app = Router::new()
        .route("/ready", get(ready_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);

    // Test the ready endpoint
    let response = server.get("/ready").await;

    // Should return 200 OK when Redis is available
    assert_eq!(response.status_code(), StatusCode::OK);

    let json_response: Value = response.json();
    assert_eq!(json_response["status"], "ready");
    assert_eq!(json_response["redis"], "connected");
}

#[tokio::test]
async fn test_index_endpoint_success() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);

    // Test data to send
    let test_data = b"Hello, World!";

    // Test the index endpoint
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(test_data.to_vec()))
        .add_header("x-real-ip", "192.168.1.100")
        .add_header("x-request-id", "test-request-123")
        .await;

    // Should return 200 OK when Redis is available
    assert_eq!(response.status_code(), StatusCode::OK);

    let response_text = response.text();
    assert!(response_text.contains("Indexed"));
    assert!(response_text.contains("bytes from 192.168.1.100"));
}

#[tokio::test]
async fn test_index_endpoint_with_headers() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);

    // Test data to send
    let test_data = b"test data for indexing";

    // Test with various headers
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(test_data.to_vec()))
        .add_header("x-real-ip", "10.0.0.1")
        .add_header("x-forwarded-for", "192.168.1.1")
        .add_header("x-request-id", "req-456")
        .add_header("content-length", "22")
        .add_header("host", "localhost:8080")
        .await;

    // Should return 200 OK when Redis is available
    assert_eq!(response.status_code(), StatusCode::OK);

    let response_text = response.text();
    println!("Response: {}", response_text);
    assert!(response_text.contains("Indexed"));
    assert!(response_text.contains("bytes from 10.0.0.1"));
    assert!(response_text.contains("host: localhost:8080"));
}

#[tokio::test]
async fn test_index_endpoint_empty_body() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);

    // Test with empty body
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(vec![]))
        .await;

    // Should return 200 OK when Redis is available (empty data is still valid)
    assert_eq!(response.status_code(), StatusCode::OK);

    let response_text = response.text();
    assert!(response_text.contains("Indexed 0 bytes"));
}

#[tokio::test]
async fn test_endpoints_not_found() {
    let mock_redis = MockRedisOpsImpl::new();

    // Create a test server with only the defined routes
    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/index", post(legacy_index_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);

    // Test non-existent endpoint
    let response = server.get("/nonexistent").await;
    assert_eq!(response.status_code(), StatusCode::NOT_FOUND);

    // Test wrong method
    let response = server.post("/health").await;
    assert_eq!(response.status_code(), StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn test_compact_endpoint_no_compactor() {
    let mock_redis = MockRedisOpsImpl::new();

    let app = Router::new()
        .route("/compact", post(compact_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);

    // Test compact endpoint when no compactor is available
    let response = server.post("/compact").await;
    assert_eq!(response.status_code(), StatusCode::SERVICE_UNAVAILABLE);

    let json_response: Value = response.json();
    assert_eq!(json_response["status"], "error");
    assert_eq!(json_response["message"], "Compactor not available");
}

// ---------------------------------------------------------------------------
// /index auth tests
// ---------------------------------------------------------------------------

/// When index_auth_enabled=false (the default), requests pass through without
/// an Authorization header — existing behaviour must not regress.
#[tokio::test]
async fn test_index_auth_disabled_passes_without_header() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state(mock_redis));

    let server = TestServer::new(app);
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::OK);
}

/// When index_auth_enabled=true and no DB pool is configured the handler must
/// fail closed and return 401 — no credentials should sneak through.
#[tokio::test]
async fn test_index_auth_enabled_no_db_pool_returns_401() {
    let mock_redis = MockRedisOpsImpl::new();

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state_auth_no_db(mock_redis, "secret"));

    let server = TestServer::new(app);
    let response = server
        .post("/index")
        .add_header("authorization", "Bearer sometoken")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::UNAUTHORIZED);
}

/// Missing Authorization header when auth is enabled → 401.
#[tokio::test]
async fn test_index_auth_enabled_missing_header_returns_401() {
    let mock_redis = MockRedisOpsImpl::new();

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state_auth_no_db(mock_redis, "secret"));

    let server = TestServer::new(app);
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::UNAUTHORIZED);
}

/// Non-Bearer Authorization header (e.g. Basic) when auth is enabled → 401.
#[tokio::test]
async fn test_index_auth_enabled_non_bearer_header_returns_401() {
    let mock_redis = MockRedisOpsImpl::new();

    let app = Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state_auth_no_db(mock_redis, "secret"));

    let server = TestServer::new(app);
    let response = server
        .post("/index")
        .add_header("authorization", "Basic dXNlcjpwYXNz")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------------------
// POST /index/{index_name} tests
// ---------------------------------------------------------------------------

fn make_named_index_app(redis: MockRedisOpsImpl) -> Router {
    Router::new()
        .route("/index/{index_name}", post(index_handler))
        .with_state(make_state(redis))
}

fn make_named_index_app_auth(redis: MockRedisOpsImpl, secret: &str) -> Router {
    Router::new()
        .route("/index/{index_name}", post(index_handler))
        .with_state(make_state_auth_no_db(redis, secret))
}

#[tokio::test]
async fn test_named_index_success() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let server = TestServer::new(make_named_index_app(mock_redis));
    let response = server
        .post("/index/my-index")
        .bytes(axum::body::Bytes::from(b"payload".to_vec()))
        .add_header("x-real-ip", "10.0.0.1")
        .await;

    assert_eq!(response.status_code(), StatusCode::OK);
    assert!(response.text().contains("Indexed"));
}

#[tokio::test]
async fn test_named_index_with_underscore_and_dash() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let server = TestServer::new(make_named_index_app(mock_redis));
    let response = server
        .post("/index/my_index-v2")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::OK);
}

#[tokio::test]
async fn test_named_index_invalid_name_dot() {
    let mock_redis = MockRedisOpsImpl::new();

    let server = TestServer::new(make_named_index_app(mock_redis));
    let response = server
        .post("/index/my.index")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_named_index_invalid_name_slash() {
    let mock_redis = MockRedisOpsImpl::new();

    // axum will treat "a/b" as two path segments and return 404
    let server = TestServer::new(make_named_index_app(mock_redis));
    let response = server
        .post("/index/a/b")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_named_index_invalid_name_special_chars() {
    let mock_redis = MockRedisOpsImpl::new();

    let server = TestServer::new(make_named_index_app(mock_redis));
    let response = server
        .post("/index/bad%40name")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_named_index_auth_disabled_no_header() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let server = TestServer::new(make_named_index_app(mock_redis));
    let response = server
        .post("/index/events")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::OK);
}

#[tokio::test]
async fn test_named_index_auth_enabled_no_db_returns_401() {
    let mock_redis = MockRedisOpsImpl::new();

    let server = TestServer::new(make_named_index_app_auth(mock_redis, "secret"));
    let response = server
        .post("/index/events")
        .add_header("authorization", "Bearer sometoken")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn test_named_index_auth_enabled_missing_header_returns_401() {
    let mock_redis = MockRedisOpsImpl::new();

    let server = TestServer::new(make_named_index_app_auth(mock_redis, "secret"));
    let response = server
        .post("/index/events")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::UNAUTHORIZED);
}

// ---------------------------------------------------------------------------
// Legacy POST /index tests (backward compat)
// ---------------------------------------------------------------------------

fn make_legacy_index_app(redis: MockRedisOpsImpl) -> Router {
    Router::new()
        .route("/index", post(legacy_index_handler))
        .with_state(make_state(redis))
}

#[tokio::test]
async fn test_legacy_index_success_with_metago_header() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let server = TestServer::new(make_legacy_index_app(mock_redis));
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(b"payload".to_vec()))
        .add_header("metago-index", "chimera-index")
        .add_header("x-real-ip", "10.0.0.1")
        .await;

    assert_eq!(response.status_code(), StatusCode::OK);
    assert!(response.text().contains("Indexed"));
}

#[tokio::test]
async fn test_legacy_index_success_without_metago_header() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| Ok(1));

    let server = TestServer::new(make_legacy_index_app(mock_redis));
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(b"payload".to_vec()))
        .await;

    // Falls back to "unknown" — still accepted
    assert_eq!(response.status_code(), StatusCode::OK);
}

#[tokio::test]
async fn test_legacy_index_redis_failure_returns_500() {
    let mut mock_redis = MockRedisOpsImpl::new();
    mock_redis.expect_lpush().returning(|_, _| {
        Err(redis::RedisError::from(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "connection refused",
        )))
    });

    let server = TestServer::new(make_legacy_index_app(mock_redis));
    let response = server
        .post("/index")
        .bytes(axum::body::Bytes::from(b"data".to_vec()))
        .await;

    assert_eq!(response.status_code(), StatusCode::INTERNAL_SERVER_ERROR);
}
