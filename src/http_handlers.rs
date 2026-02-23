use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use redis::Commands;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use sysinfo::System;
use tracing::debug;
use utoipa::ToSchema;

#[cfg_attr(test, mockall::automock)]
pub trait RedisOps: Send + Sync {
    fn lpush(&mut self, channel: &str, data: &[u8]) -> Result<i32, redis::RedisError>;
    fn ping(&mut self) -> Result<String, redis::RedisError>;
}

#[derive(Clone)]
pub struct AppState {
    pub redis_ops: Arc<Mutex<dyn RedisOps>>,
    pub compactor: Option<Arc<crate::compactor::FileCompactor>>,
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

// Response schemas for OpenAPI documentation
#[derive(Serialize, Deserialize, ToSchema)]
pub struct HealthResponse {
    pub status: String,
    pub description: String,
    pub memory_mb: String,
    pub host_id: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct ReadyResponse {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redis: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_id: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct VersionResponse {
    pub version: String,
    pub host_id: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct CompactResponse {
    pub status: String,
    pub host_id: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_info: Option<std::collections::HashMap<String, String>>,
}

// HTTP endpoint handler for /index
#[utoipa::path(
    post,
    path = "/index",
    request_body(content = Vec<u8>, description = "Data to index", content_type = "application/octet-stream"),
    responses(
        (status = 200, description = "Data indexed successfully", body = String),
        (status = 500, description = "Internal server error", body = String)
    ),
    tag = "data"
)]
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
            Ok(_) => {}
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
#[utoipa::path(
    get,
    path = "/health",
    responses(
        (status = 200, description = "Service is healthy", body = HealthResponse)
    ),
    tag = "health"
)]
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
        duration,
        memory_mb
    );
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());

    let response = HealthResponse {
        status: "ok".to_string(),
        host_id: host_id,
        description: "Service is healthy".to_string(),
        memory_mb: format!("{:.2}", memory_mb),
    };

    (StatusCode::OK, Json(response))
}

// HTTP endpoint handler for /ready
#[utoipa::path(
    get,
    path = "/ready",
    responses(
        (status = 200, description = "Service is ready", body = ReadyResponse),
        (status = 503, description = "Service is not ready", body = ReadyResponse)
    ),
    tag = "health"
)]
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

                let response = ReadyResponse {
                    status: "ready".to_string(),
                    redis: Some("connected".to_string()),
                    error: None,
                    detail: None,
                    host_id: Some(
                        std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string()),
                    ),
                };

                (StatusCode::OK, Json(response))
            }
            Err(e) => {
                tracing::error!("/ready check failed: Redis ping failed: {}", e);
                let response = ReadyResponse {
                    status: "not ready".to_string(),
                    redis: None,
                    error: Some("Redis ping failed".to_string()),
                    detail: Some(format!("{}", e)),
                    host_id: Some(
                        std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string()),
                    ),
                };
                (StatusCode::SERVICE_UNAVAILABLE, Json(response))
            }
        },
        Err(e) => {
            tracing::error!("/ready check failed: Failed to lock Redis ops: {}", e);
            let response = ReadyResponse {
                status: "not ready".to_string(),
                redis: None,
                error: Some("Failed to lock Redis ops".to_string()),
                detail: Some(format!("{}", e)),
                host_id: Some(std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string())),
            };
            (StatusCode::SERVICE_UNAVAILABLE, Json(response))
        }
    }
}

// HTTP endpoint handler for /version
#[utoipa::path(
    get,
    path = "/version",
    responses(
        (status = 200, description = "Returns service version and host information", body = VersionResponse)
    ),
    tag = "info"
)]
pub async fn version_handler() -> impl IntoResponse {
    let version = env!("CARGO_PKG_VERSION");
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());
    let response = VersionResponse {
        version: version.to_string(),
        host_id,
    };
    (StatusCode::OK, Json(response))
}

// HTTP endpoint handler for /memory
#[utoipa::path(
    get,
    path = "/memory",
    responses(
        (status = 200, description = "Returns detailed memory usage statistics")
    ),
    tag = "info"
)]
pub async fn memory_handler() -> impl IntoResponse {
    let start_time = chrono::Utc::now();

    let mut memory_info = mem_info();

    let duration = chrono::Utc::now() - start_time;
    tracing::info!("/memory responded in {:?} - Memory usage report", duration);
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());
    memory_info.insert("host_id".to_string(), host_id);

    (StatusCode::OK, Json(memory_info))
}

fn mem_info() -> std::collections::HashMap<String, String> {
    // Get detailed memory usage using sysinfo
    let memory_info = match sysinfo::get_current_pid() {
        Ok(pid) => {
            let mut sys = System::new();
            sys.refresh_processes_specifics(
                sysinfo::ProcessesToUpdate::Some(&[pid]),
                true,
                sysinfo::ProcessRefreshKind::everything(),
            );
            sys.process(pid)
                .map(|p| {
                    let memory_bytes = p.memory();
                    let virtual_memory_bytes = p.virtual_memory();
                    let memory_kb = memory_bytes / 1024;
                    let virtual_memory_kb = virtual_memory_bytes / 1024;
                    let memory_mb = memory_kb as f64 / 1024.0;
                    let virtual_memory_mb = virtual_memory_kb as f64 / 1024.0;

                    let mut memory_info = std::collections::HashMap::new();
                    memory_info.insert("rss_bytes".into(), memory_bytes.to_string());
                    memory_info.insert("rss_kb".into(), memory_kb.to_string());
                    memory_info.insert("rss_mb".into(), format!("{:.2}", memory_mb));
                    memory_info.insert("virtual_bytes".into(), virtual_memory_bytes.to_string());
                    memory_info.insert("virtual_kb".into(), virtual_memory_kb.to_string());
                    memory_info.insert("virtual_mb".into(), format!("{:.2}", virtual_memory_mb));
                    memory_info.insert("cpu_usage_percent".into(), format!("{:.1}", p.cpu_usage()));
                    memory_info
                })
                .unwrap_or_else(|| {
                    let mut hm = std::collections::HashMap::new();
                    hm.insert(
                        "error".to_string(),
                        "Failed to get process memory info".to_string(),
                    );
                    hm
                })
        }
        Err(_) => {
            let mut hm = std::collections::HashMap::new();
            hm.insert("error".to_string(), "Failed to get current PID".to_string());
            hm
        }
    };
    memory_info
}

// HTTP endpoint handler for /compact
#[utoipa::path(
    post,
    path = "/compact",
    responses(
        (status = 200, description = "Compaction triggered successfully", body = CompactResponse),
        (status = 500, description = "Compaction failed", body = CompactResponse),
        (status = 503, description = "Compactor not available", body = CompactResponse)
    ),
    tag = "operations"
)]
pub async fn compact_handler(State(state): State<AppState>) -> impl IntoResponse {
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());

    if let Some(compactor) = &state.compactor {
        match compactor.trigger_compaction().await {
            Ok(message) => {
                let memory_info = mem_info();
                let response = CompactResponse {
                    status: "success".to_string(),
                    host_id,
                    message,
                    memory_info: Some(memory_info),
                };
                (StatusCode::OK, Json(response))
            }
            Err(e) => {
                let response = CompactResponse {
                    host_id,
                    status: "error".to_string(),
                    message: format!("Compaction failed: {}", e),
                    memory_info: None,
                };
                (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
            }
        }
    } else {
        let response = CompactResponse {
            status: "error".to_string(),
            host_id,
            message: "Compactor not available".to_string(),
            memory_info: None,
        };
        (StatusCode::SERVICE_UNAVAILABLE, Json(response))
    }
}
