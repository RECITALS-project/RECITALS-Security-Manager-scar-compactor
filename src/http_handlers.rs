use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use redis::Commands;
use serde_json::json;
use sysinfo::System;
use tracing::debug;

#[derive(Clone)]
pub struct AppState {
    pub redis_url: String,
}

// HTTP endpoint handler for /index
pub async fn index_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let start_time = chrono::Utc::now();

    // Extract source IP from headers
    let source = headers
        .get("x-real-ip")
        .or_else(|| headers.get("x-forwarded-for"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown");

    // Extract selected headers for logging
    let selected_headers: Vec<(&str, String)> = vec![
        ("host", headers.get("host")),
        ("x-request-id", headers.get("x-request-id")),
        ("x-real-ip", headers.get("x-real-ip")),
        ("x-forwarded-for", headers.get("x-forwarded-for")),
        ("content-length", headers.get("content-length")),
        ("x-original-forwarded-for", headers.get("x-original-forwarded-for")),
    ]
    .into_iter()
    .map(|(k, v)| (k, v.and_then(|h| h.to_str().ok()).unwrap_or("").to_string()))
    .collect();

    let redis_channel = "input";
    let data_len = body.len();

    // Push data to Redis
    match redis::Client::open(state.redis_url.as_str()) {
        Ok(client) => {
            match client.get_connection() {
                Ok(mut conn) => {
                    let data_vec = body.to_vec();
                    match conn.lpush::<_, _, i32>(redis_channel, &data_vec) {
                        Ok(_) => {
                            debug!("Published data to Redis channel '{}'.", redis_channel);
                        }
                        Err(e) => {
                            tracing::error!("Failed to publish data to Redis: {}", e);
                            let duration = chrono::Utc::now() - start_time;
                            let msg = format!(
                                "Failed to queue data from {} in {:?}. Error: {}",
                                source, duration, e
                            );
                            return (StatusCode::INTERNAL_SERVER_ERROR, msg);
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to get Redis connection: {}", e);
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Failed to connect to Redis: {}", e),
                    );
                }
            }
        }
        Err(e) => {
            tracing::error!("Failed to create Redis client: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to create Redis client: {}", e),
            );
        }
    }

    let duration = chrono::Utc::now() - start_time;
    let headers_str: Vec<String> = selected_headers
        .iter()
        .map(|(k, v)| format!("{}: {}", k, v))
        .collect();
    let msg = format!(
        "Indexed {} bytes from {} in {:?}. Headers: [{}]",
        data_len,
        source,
        duration,
        headers_str.join(", ")
    );
    debug!("{}", msg);

    (StatusCode::OK, msg)
}

// HTTP endpoint handler for /health
pub async fn health_handler() -> impl IntoResponse {
    let start_time = chrono::Utc::now();

    // Small async delay to ensure endpoint is responsive
    tokio::time::sleep(tokio::time::Duration::from_micros(10)).await;

    // Get memory usage using sysinfo
    let memory_mb = match sysinfo::get_current_pid() {
        Ok(pid) => {
            let mut sys = System::new();
            sys.refresh_processes_specifics(
                sysinfo::ProcessesToUpdate::Some(&[pid]),
                true,
                sysinfo::ProcessRefreshKind::everything(),
            );
            sys.process(pid)
                .map(|p| p.memory() as f64 / (1024.0 * 1024.0))
                .unwrap_or(0.0)
        }
        Err(_) => 0.0,
    };

    let duration = chrono::Utc::now() - start_time;
    tracing::info!(
        "/health responded in {:?} - Compactor health check: Memory usage: {:.2} MB.",
        duration, memory_mb
    );

    let response = json!({
        "status": "ok",
        "description": "Service is healthy",
        "memory_mb": format!("{:.2}", memory_mb)
    });

    (StatusCode::OK, Json(response))
}

// HTTP endpoint handler for /ready
pub async fn ready_handler(State(state): State<AppState>) -> impl IntoResponse {
    let start_time = chrono::Utc::now();

    // Small async delay to ensure endpoint is responsive
    tokio::time::sleep(tokio::time::Duration::from_micros(10)).await;

    // Check if Redis is available
    match redis::Client::open(state.redis_url.as_str()) {
        Ok(client) => {
            match client.get_connection() {
                Ok(mut conn) => {
                    // Ping Redis to verify connectivity
                    match redis::cmd("PING").query::<String>(&mut conn) {
                        Ok(_) => {
                            let duration = chrono::Utc::now() - start_time;
                            tracing::info!("/ready responded in {:?} - Compactor is ready.", duration);

                            let response = json!({
                                "status": "ready",
                                "redis": "connected"
                            });

                            (StatusCode::OK, Json(response))
                        }
                        Err(e) => {
                            tracing::error!("/ready check failed: Redis ping failed: {}", e);
                            let response = json!({
                                "status": "not ready",
                                "error": "Redis ping failed",
                                "detail": format!("{}", e)
                            });
                            (StatusCode::SERVICE_UNAVAILABLE, Json(response))
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("/ready check failed: Failed to get Redis connection: {}", e);
                    let response = json!({
                        "status": "not ready",
                        "error": "Failed to connect to Redis",
                        "detail": format!("{}", e)
                    });
                    (StatusCode::SERVICE_UNAVAILABLE, Json(response))
                }
            }
        }
        Err(e) => {
            tracing::error!("/ready check failed: Failed to create Redis client: {}", e);
            let response = json!({
                "status": "not ready",
                "error": "Failed to create Redis client",
                "detail": format!("{}", e)
            });
            (StatusCode::SERVICE_UNAVAILABLE, Json(response))
        }
    }
}

// HTTP endpoint handler for /version
pub async fn version_handler() -> impl IntoResponse {
    let version = env!("CARGO_PKG_VERSION");
    let response = json!({
        "version": version
    });
    (StatusCode::OK, Json(response))
}