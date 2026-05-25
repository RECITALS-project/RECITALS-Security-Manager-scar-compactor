use axum::{
    extract::{Path, State},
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

use crate::agent_tracker::{AgentInfo, AgentTracker};
use crate::auth::{extract_bearer_token, is_api_key, validate_jwt};
use crate::db::DbPool;

fn or_header<'a>(h: &'a HeaderMap, pref: &str, fb: &str) -> Option<&'a str> {
    h.get(fb).or_else(|| h.get(pref)).and_then(|v| v.to_str().ok())
}

fn or_header_def(h: &HeaderMap, pref: &str, fb: &str, def: &str) -> String {
    or_header(h, pref, fb).map(|s| s.to_string()).unwrap_or_else(|| def.to_string())
}

#[cfg_attr(test, mockall::automock)]
pub trait RedisOps: Send + Sync {
    fn lpush(&mut self, channel: &str, data: &[u8]) -> Result<i32, redis::RedisError>;
    fn ping(&mut self) -> Result<String, redis::RedisError>;
    fn cache_get(&mut self, key: &str) -> Result<Option<String>, redis::RedisError>;
    fn cache_set(&mut self, key: &str, ttl_secs: usize, value: &str) -> Result<(), redis::RedisError>;
}

#[derive(Clone)]
pub struct AppState {
    pub redis_ops: Arc<Mutex<dyn RedisOps>>,
    pub compactor: Option<Arc<crate::compactor::FileCompactor>>,
    pub agent_tracker: Option<Arc<AgentTracker>>,
    pub index_auth_enabled: bool,
    pub jwt_secret_key: String,
    pub jwt_algorithm: String,
    pub db_pool: Option<DbPool>,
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

    fn cache_get(&mut self, key: &str) -> Result<Option<String>, redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        redis::cmd("GET").arg(key).query(&mut conn)
    }

    fn cache_set(&mut self, key: &str, ttl_secs: usize, value: &str) -> Result<(), redis::RedisError> {
        let mut conn = self.client.get_connection()?;
        redis::cmd("SETEX").arg(key).arg(ttl_secs).arg(value).query(&mut conn)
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
pub struct AgentListResponse {
    pub status: String,
    pub host_id: String,
    pub count: usize,
    pub agents: Vec<AgentInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct AgentDetailResponse {
    pub status: String,
    pub host_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct CompactResponse {
    pub status: String,
    pub host_id: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_info: Option<std::collections::HashMap<String, String>>,
}

const REDIS_CHANNEL: &str = "input";

/// TTL for write-permission cache entries (5 minutes, same as the collector).
const WRITE_PERM_TTL_SECS: usize = 300;

/// Read a cached permission result from Redis.  Returns `Some(true/false)` on a cache hit,
/// `None` on a miss or any Redis error (errors are silently ignored so auth degrades to DB).
fn redis_perm_get(redis_ops: &Arc<Mutex<dyn RedisOps>>, key: &str) -> Option<bool> {
    match redis_ops.lock() {
        Ok(mut ops) => match ops.cache_get(key) {
            Ok(Some(v)) => match v.as_str() {
                "1" => Some(true),
                "0" => Some(false),
                _ => None,
            },
            _ => None,
        },
        Err(_) => None,
    }
}

/// Write a permission result to Redis with a fixed TTL.  Errors are silently ignored.
fn redis_perm_set(redis_ops: &Arc<Mutex<dyn RedisOps>>, key: &str, allowed: bool) {
    if let Ok(mut ops) = redis_ops.lock() {
        let _ = ops.cache_set(key, WRITE_PERM_TTL_SECS, if allowed { "1" } else { "0" });
    }
}

/// Validate the Authorization header for POST /index.
/// Returns true if the credential is valid and the user has write access to `index_name`.
///
/// - JWT warm path: JWT signature validated locally (CPU only) → Redis cache lookup; no DB.
/// - JWT cold path: as above → DB user-active check + write-access check → cached in Redis.
/// - API key warm path: Redis cache lookup on SHA-256 prefix; no DB.
/// - API key cold path: DB lookup → cached in Redis.
///
/// Cache key: `scar:write_perm:{user_id}:{index}` (JWT)
///            `scar:write_perm:ak:{hash16}:{index}` (API key)
///
/// Fails closed: if the DB pool is not configured or any query fails, the request is rejected.
async fn check_index_auth(headers: &HeaderMap, state: &AppState, index_name: &str) -> bool {
    let pool = match &state.db_pool {
        Some(p) => p,
        None => {
            tracing::error!("/index auth: no database pool configured; rejecting request");
            return false;
        }
    };

    let auth_header = match headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
    {
        Some(h) => h,
        None => {
            tracing::warn!("/index request rejected: missing Authorization header");
            return false;
        }
    };

    let token = match extract_bearer_token(auth_header) {
        Some(t) => t,
        None => {
            tracing::warn!("/index request rejected: Authorization header is not Bearer");
            return false;
        }
    };

    if is_api_key(token) {
        // API key path: use SHA-256 prefix as cache key so we never hit the DB on a warm request.
        use sha2::{Digest, Sha256};
        let hash = Sha256::digest(token.as_bytes());
        let hex: String = hash.iter().map(|b| format!("{:02x}", b)).collect();
        let cache_key = format!("scar:write_perm:ak:{}:{}", &hex[..16], index_name);

        // Warm path — cache hit.
        if let Some(cached) = redis_perm_get(&state.redis_ops, &cache_key) {
            if !cached {
                tracing::warn!("/index request rejected (cached): API key lacks write access to '{}'", index_name);
            }
            return cached;
        }

        // Cold path — DB lookup.
        let user_id = match crate::db::validate_api_key(pool, &hex).await {
            Ok(Some(id)) => id,
            Ok(None) => {
                tracing::warn!("/index request rejected: API key not found or inactive");
                return false;
            }
            Err(e) => {
                tracing::error!("/index auth: DB error validating API key: {}", e);
                return false;
            }
        };
        let allowed = match crate::db::user_has_index_write_access(pool, user_id, index_name).await {
            Ok(b) => b,
            Err(e) => {
                tracing::error!("/index auth: DB error checking index write access: {}", e);
                return false;
            }
        };
        redis_perm_set(&state.redis_ops, &cache_key, allowed);
        if !allowed {
            tracing::warn!("/index request rejected: user {} lacks write access to index '{}'", user_id, index_name);
        }
        allowed
    } else {
        // JWT path: extract user_id from claims without any DB query (local validation only).
        let claims = match validate_jwt(token, &state.jwt_secret_key, &state.jwt_algorithm) {
            Some(c) => c,
            None => {
                tracing::warn!("/index request rejected: invalid or expired JWT");
                return false;
            }
        };
        let user_id: i32 = match claims.sub.parse() {
            Ok(n) => n,
            Err(_) => {
                tracing::warn!("/index request rejected: JWT sub claim is not a valid user ID");
                return false;
            }
        };
        let cache_key = format!("scar:write_perm:{}:{}", user_id, index_name);

        // Warm path — cache hit.
        if let Some(cached) = redis_perm_get(&state.redis_ops, &cache_key) {
            if !cached {
                tracing::warn!("/index request rejected (cached): user {} lacks write access to '{}'", user_id, index_name);
            }
            return cached;
        }

        // Cold path — confirm user is still active, then check write permission.
        match crate::db::validate_user_active(pool, user_id).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!("/index request rejected: user {} is inactive", user_id);
                return false;
            }
            Err(e) => {
                tracing::error!("/index auth: DB error checking user liveness: {}", e);
                return false;
            }
        }
        let allowed = match crate::db::user_has_index_write_access(pool, user_id, index_name).await {
            Ok(b) => b,
            Err(e) => {
                tracing::error!("/index auth: DB error checking index write access: {}", e);
                return false;
            }
        };
        redis_perm_set(&state.redis_ops, &cache_key, allowed);
        if !allowed {
            tracing::warn!("/index request rejected: user {} lacks write access to index '{}'", user_id, index_name);
        }
        allowed
    }
}

fn is_valid_index_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.chars().all(|c| c.is_alphanumeric() || c == '-' || c == '_')
}

async fn index_core(
    state: AppState,
    headers: HeaderMap,
    body: axum::body::Bytes,
    index_name: &str,
) -> (StatusCode, String) {
    let start_time = chrono::Utc::now();

    if state.index_auth_enabled {
        let authorized = check_index_auth(&headers, &state, index_name).await;
        if !authorized {
            return (StatusCode::UNAUTHORIZED, "Unauthorized".to_string());
        }
    }

    let source = headers
        .get("x-real-ip")
        .or_else(|| headers.get("x-forwarded-for"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown");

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

    let data_len = body.len();

    let agent_id = headers
        .get("metago-agentid")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();
    let agent_version = headers
        .get("metago-agentversion")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();
    let data_format = AgentTracker::detect_format(
        or_header(&headers, "x-agent-format", "metago-format"),
        headers.get("content-type").and_then(|v| v.to_str().ok()),
    );
    let timezone = or_header_def(&headers, "x-agent-timezone", "metago-timezone", "unknown");
    let locale = or_header_def(&headers, "x-agent-locale", "metago-locale", "unknown");
    let source_port = headers
        .get("x-forwarded-port")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();
    let hostname = or_header_def(&headers, "x-agent-hostname", "metago-host", "");
    let agent_os = or_header_def(&headers, "x-agent-os", "metago-os", "");
    let agent_arch = or_header_def(&headers, "x-agent-arch", "metago-architecture", "");

    // Parse body into a list of events. Accepts a JSON array, a single JSON
    // object, or falls back to a single {"_raw": "..."} event for plain text.
    let mut events: Vec<serde_json::Value> = match serde_json::from_slice::<serde_json::Value>(&body) {
        Ok(serde_json::Value::Array(arr)) => arr,
        Ok(val) => vec![val],
        Err(_) => {
            let raw = std::str::from_utf8(&body).unwrap_or("").trim().to_string();
            vec![serde_json::json!({"_raw": raw})]
        }
    };

    // The collector skips any event missing a "_time" field. Stamp events that
    // don't already have one with the ingest time in ISO-8601 format.
    let now = start_time.to_rfc3339();
    for event in &mut events {
        if let Some(obj) = event.as_object_mut() {
            obj.entry("_time").or_insert_with(|| serde_json::Value::String(now.clone()));
        }
    }

    // Wrap in the envelope the collector's Redis consumer expects:
    // {"header": {"index": "<name>"}, "events": [...]}
    let payload = serde_json::json!({
        "header": { "index": index_name },
        "events": events,
    });

    let encoded = match serde_json::to_vec(&payload) {
        Ok(b) => b,
        Err(e) => {
            tracing::error!("Failed to serialize payload: {}", e);
            let duration = (chrono::Utc::now() - start_time).num_milliseconds();
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to serialize payload in {} ms. Error: {}", duration, e),
            );
        }
    };

    match state.redis_ops.lock() {
        Ok(mut redis_ops) => match redis_ops.lpush(REDIS_CHANNEL, &encoded) {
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

    // Fire-and-forget: update agent registry without adding latency to the response.
    if let Some(tracker) = state.agent_tracker.clone() {
        let source_ip = source.to_string();
        tokio::spawn(async move {
            let result = tokio::task::spawn_blocking(move || {
                tracker.upsert_agent(
                    &agent_id,
                    &agent_version,
                    &data_format,
                    &timezone,
                    &locale,
                    &source_ip,
                    &source_port,
                    &hostname,
                    &agent_os,
                    &agent_arch,
                    data_len,
                )
            })
            .await;
            match result {
                Ok(Err(e)) => tracing::warn!("Agent tracker upsert failed: {}", e),
                Err(e) => tracing::warn!("Agent tracker task panicked: {}", e),
                _ => {}
            }
        });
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

// HTTP endpoint handler for /index/{index_name}
#[utoipa::path(
    post,
    path = "/index/{index_name}",
    params(
        ("index_name" = String, Path, description = "Target index name (alphanumeric, hyphens, underscores; max 64 chars)")
    ),
    request_body(content = Vec<u8>, description = "Data to index", content_type = "application/octet-stream"),
    responses(
        (status = 200, description = "Data indexed successfully", body = String),
        (status = 400, description = "Invalid index name", body = String),
        (status = 500, description = "Internal server error", body = String)
    ),
    tag = "data"
)]
pub async fn index_handler(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    if !is_valid_index_name(&index_name) {
        return (
            StatusCode::BAD_REQUEST,
            format!(
                "Invalid index name '{}': must be 1-64 alphanumeric, hyphen, or underscore characters",
                index_name
            ),
        );
    }
    index_core(state, headers, body, &index_name).await
}

// HTTP endpoint handler for /index (backward compatibility for Chimera agent)
//
// Resolves the target index from the `metago-index` request header, falling
// back to "unknown" when the header is absent.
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
pub async fn index_legacy_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let index_name = headers
        .get("metago-index")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .to_string();
    index_core(state, headers, body, &index_name).await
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
        host_id,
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

// HTTP endpoint handler for GET /agents
#[utoipa::path(
    get,
    path = "/agents",
    responses(
        (status = 200, description = "List of all known agents", body = AgentListResponse),
        (status = 503, description = "Agent tracking not available", body = AgentListResponse)
    ),
    tag = "agents"
)]
pub async fn agents_handler(State(state): State<AppState>) -> impl IntoResponse {
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());

    if let Some(tracker) = state.agent_tracker {
        match tokio::task::spawn_blocking(move || tracker.list_agents()).await {
            Ok(Ok(agents)) => {
                let count = agents.len();
                let response = AgentListResponse {
                    status: "ok".to_string(),
                    host_id,
                    count,
                    agents,
                    error: None,
                };
                (StatusCode::OK, Json(response))
            }
            Ok(Err(e)) => {
                tracing::error!("Failed to list agents: {}", e);
                let response = AgentListResponse {
                    status: "error".to_string(),
                    host_id,
                    count: 0,
                    agents: vec![],
                    error: Some(e.to_string()),
                };
                (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
            }
            Err(e) => {
                tracing::error!("Agent list task panicked: {}", e);
                let response = AgentListResponse {
                    status: "error".to_string(),
                    host_id,
                    count: 0,
                    agents: vec![],
                    error: Some(e.to_string()),
                };
                (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
            }
        }
    } else {
        let response = AgentListResponse {
            status: "error".to_string(),
            host_id,
            count: 0,
            agents: vec![],
            error: Some("Agent tracking not available".to_string()),
        };
        (StatusCode::SERVICE_UNAVAILABLE, Json(response))
    }
}

// HTTP endpoint handler for GET /agents/{agent_id}
#[utoipa::path(
    get,
    path = "/agents/{agent_id}",
    params(
        ("agent_id" = String, Path, description = "Agent identifier (value of metago-agentid header)")
    ),
    responses(
        (status = 200, description = "Agent details", body = AgentDetailResponse),
        (status = 404, description = "Agent not found or TTL expired", body = AgentDetailResponse),
        (status = 503, description = "Agent tracking not available", body = AgentDetailResponse)
    ),
    tag = "agents"
)]
pub async fn agent_handler(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> impl IntoResponse {
    let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());

    if let Some(tracker) = state.agent_tracker {
        let id = agent_id.clone();
        match tokio::task::spawn_blocking(move || tracker.get_agent(&id)).await {
            Ok(Ok(Some(agent))) => {
                let response = AgentDetailResponse {
                    status: "ok".to_string(),
                    host_id,
                    agent: Some(agent),
                    error: None,
                };
                (StatusCode::OK, Json(response))
            }
            Ok(Ok(None)) => {
                let response = AgentDetailResponse {
                    status: "not found".to_string(),
                    host_id,
                    agent: None,
                    error: Some(format!("agent '{}' not found or TTL expired", agent_id)),
                };
                (StatusCode::NOT_FOUND, Json(response))
            }
            Ok(Err(e)) => {
                tracing::error!("Failed to get agent {}: {}", agent_id, e);
                let response = AgentDetailResponse {
                    status: "error".to_string(),
                    host_id,
                    agent: None,
                    error: Some(e.to_string()),
                };
                (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
            }
            Err(e) => {
                tracing::error!("Agent get task panicked: {}", e);
                let response = AgentDetailResponse {
                    status: "error".to_string(),
                    host_id,
                    agent: None,
                    error: Some(e.to_string()),
                };
                (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
            }
        }
    } else {
        let response = AgentDetailResponse {
            status: "error".to_string(),
            host_id,
            agent: None,
            error: Some("Agent tracking not available".to_string()),
        };
        (StatusCode::SERVICE_UNAVAILABLE, Json(response))
    }
}
