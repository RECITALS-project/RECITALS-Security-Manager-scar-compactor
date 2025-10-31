use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use redis::Commands;
use serde_json::json;
use std::sync::{Arc, Mutex};
use sysinfo::System;
use tracing::debug;

#[cfg_attr(test, mockall::automock)]
pub trait RedisOps: Send + Sync {
    fn lpush(&mut self, channel: &str, data: &[u8]) -> Result<i32, redis::RedisError>;
    fn ping(&mut self) -> Result<String, redis::RedisError>;
}


#[derive(Clone)]
pub struct AppState {
    pub redis_ops: Arc<Mutex<dyn RedisOps>>,
}

pub struct RealRedisOps {
    pub client: redis::Client,
}

impl RedisOps for RealRedisOps {
    fn lpush(&mut self, channel: &str, data: &[u8]) -> Result<i32, redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        conn.lpush(channel, data)
    }

    fn ping(&mut self) -> Result<String, redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        redis::cmd("PING").query(&mut conn)
    }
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

    // Extract specific headers for logging
    let header_names = [
        ("host", "host"),
        ("x-real-ip", "ip"),
        ("content-length", "length"),
        ("metago-agentid", "agentid"),
        ("metago-format", "format"),
        ("metago-host", "host"),
        ("metago-index", "index"),
        ("metago-source", "source"),
        ("metago-sourcetype", "sourcetype"),
    ];
    
    let selected_headers: Vec<(String, String)> = header_names
        .iter()
        .filter_map(|&(name, alias)| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(|v| (alias.to_string(), v.to_string()))
        })
        .collect();

    let redis_channel = "input";
    let data_len = body.len();

    // Push data to Redis
    match state.redis_ops.lock() {
        Ok(mut redis_ops) => match redis_ops.lpush(redis_channel, &body) {
            Ok(_) => {
            }
            Err(e) => {
                tracing::error!("Failed to publish data to Redis: {}", e);
                let duration = (chrono::Utc::now() - start_time).num_milliseconds();
                let msg = format!(
                    "Failed to queue data from {} in {} ms. Error: {}",
                    source, duration, e
                );
                return (StatusCode::INTERNAL_SERVER_ERROR, msg);
            }
        },
        Err(e) => {
            tracing::error!("Failed to lock Redis ops: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to lock Redis ops: {}", e),
            );
        }
    }

    let duration = (chrono::Utc::now() - start_time).num_milliseconds();
    let headers_str: Vec<String> = selected_headers
        .iter()
        .map(|(k, v)| format!("{}: {}", k, v))
        .collect();
    let msg = format!(
        "Indexed {} bytes from {} in {} ms. Headers: [{}]",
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
    match state.redis_ops.lock() {
        Ok(mut redis_ops) => match redis_ops.ping() {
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
        },
        Err(e) => {
            tracing::error!("/ready check failed: Failed to lock Redis ops: {}", e);
            let response = json!({
                "status": "not ready",
                "error": "Failed to lock Redis ops",
                "detail": format!("{}", e)
            });
            (StatusCode::SERVICE_UNAVAILABLE, Json(response))
        }
    }
}

// HTTP endpoint handler for /version
pub async fn version_handler() -> impl IntoResponse {
    let version = env!("CARGO_PKG_VERSION");
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());
    let response = json!({
        "version": version,
        "host_id": host_id
    });
    (StatusCode::OK, Json(response))
}