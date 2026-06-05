mod agent_tracker;
mod auth;
mod bucket_info_store;
mod db;
mod compactor;
mod config;
mod http_handlers;
mod memory_monitor;
mod model;
mod parquet_utils;
mod redis_client;
mod rwlock;
mod timestamp;
mod utils;

// Use jemalloc as global allocator when feature is enabled
#[cfg(feature = "jemalloc")]
use jemallocator::Jemalloc;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

use anyhow::Result;
use axum::{
    routing::{get, post},
    Router,
};
use clap::{Arg, Command};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tracing::info;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

use crate::bucket_info_store::run_bucket_info_store_task;
use crate::bucket_info_store::run_initial_sync;
use crate::compactor::FileCompactor;
use crate::config::load_config;
use crate::http_handlers::{
    agent_handler, agents_handler, compact_handler, health_handler, index_handler,
    legacy_index_handler, memory_handler, ready_handler, version_handler, AgentDetailResponse,
    AgentListResponse, AppState,
    CompactResponse, HealthResponse, ReadyResponse, RealRedisOps, VersionResponse,
};
use crate::memory_monitor::MemoryMonitor;
use std::sync::Mutex;

#[derive(OpenApi)]
#[openapi(
    paths(
        http_handlers::health_handler,
        http_handlers::ready_handler,
        http_handlers::version_handler,
        http_handlers::memory_handler,
        http_handlers::compact_handler,
        http_handlers::index_handler,
        http_handlers::legacy_index_handler,
        http_handlers::agents_handler,
        http_handlers::agent_handler,
    ),
    components(
        schemas(
            HealthResponse, ReadyResponse, VersionResponse, CompactResponse,
            AgentListResponse, AgentDetailResponse,
            agent_tracker::AgentInfo,
        )
    ),
    tags(
        (name = "health", description = "Health and readiness endpoints"),
        (name = "info", description = "Service information endpoints"),
        (name = "operations", description = "Compaction operations"),
        (name = "data", description = "Data ingestion endpoints"),
        (name = "agents", description = "Connected agent registry")
    ),
    info(
        title = "Compactor API",
        version = "0.1.4",
        description = "Parquet file compactor service API",
    )
)]
struct ApiDoc;

// Function to start the HTTP server
async fn run_http_server(
    redis_url: String,
    http_addr: SocketAddr,
    running: Arc<AtomicBool>,
    compactor: Option<Arc<FileCompactor>>,
    host_id: String,
    agent_ttl: u64,
    index_auth_enabled: bool,
    jwt_secret_key: String,
    jwt_algorithm: String,
    db_pool: Option<crate::db::DbPool>,
) -> Result<()> {
    let client = redis::Client::open(redis_url.as_str())?;
    let redis_ops = Arc::new(Mutex::new(RealRedisOps { client }));

    let agent_client = redis::Client::open(redis_url.as_str())?;
    let agent_tracker = Arc::new(crate::agent_tracker::AgentTracker::new(
        agent_client,
        host_id,
        agent_ttl,
    ));
    let cleanup_handle = Arc::clone(&agent_tracker).start_cleanup(running.clone());

    let state = AppState {
        redis_ops,
        compactor: compactor.clone(),
        agent_tracker: Some(agent_tracker),
        index_auth_enabled,
        jwt_secret_key,
        jwt_algorithm,
        db_pool,
    };

    let app = Router::new()
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
        .route("/index/{index_name}", post(index_handler))
        .route("/index", post(legacy_index_handler))
        .route("/health", get(health_handler))
        .route("/ready", get(ready_handler))
        .route("/version", get(version_handler))
        .route("/memory", get(memory_handler))
        .route("/compact", post(compact_handler))
        .route("/agents", get(agents_handler))
        .route("/agents/{agent_id}", get(agent_handler))
        .with_state(state);

    info!("HTTP server listening on {}", http_addr);
    info!("Swagger UI available at http://{}/docs", http_addr);

    let listener = tokio::net::TcpListener::bind(http_addr).await?;

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            while running.load(Ordering::Relaxed) {
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            }
            info!("HTTP server shutting down...");
        })
        .await?;

    cleanup_handle.await.ok();
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let matches = Command::new("compactor")
        .version("0.1.0")
        .about("Standalone Parquet file compactor")
        .arg(
            Arg::new("config")
                .short('c')
                .long("config")
                .value_name("FILE")
                .help("Sets a custom config file (TOML file)"),
        )
        .arg(
            Arg::new("bucket-store")
                .short('b')
                .long("bucket-store")
                .value_name("DIR")
                .help("Sets the bucket store directory"),
        )
        .arg(
            Arg::new("redis-url")
                .short('r')
                .long("redis-url")
                .value_name("URL")
                .help("Sets the Redis URL"),
        )
        .arg(
            Arg::new("log-level")
                .short('l')
                .long("log-level")
                .value_name("LEVEL")
                .help("Sets the log level (DEBUG, INFO, WARN, ERROR)"),
        )
        .arg(
            Arg::new("local-only")
                .long("local-only")
                .help("Use only local file scanner, skip Redis connection")
                .action(clap::ArgAction::SetTrue),
        )
        .arg(
            Arg::new("http-port")
                .long("http-port")
                .value_name("PORT")
                .help("HTTP server port (config file default: 8080, set to 0 to disable)")
                .num_args(0..=1)
                .require_equals(true),
        )
        .get_matches();

    // Load configuration first
    let config_path = matches.get_one::<String>("config");
    let mut config = load_config(config_path.map(|s| s.as_str()))?;

    // Override config with command line arguments
    if let Some(bucket_store) = matches.get_one::<String>("bucket-store") {
        config.bucket_store = Some(bucket_store.into());
    }

    // If the ENV variable `REDIS_HOST` is set, use it as the Redis URL
    if let Ok(redis_host) = std::env::var("REDIS_HOST") {
        let redis_port = std::env::var("REDIS_PORT").unwrap_or_else(|_| "6379".to_string());
        config.redis_url = Some(match std::env::var("REDIS_PASS").ok() {
            Some(pass) => format!("redis://:{pass}@{redis_host}:{redis_port}"),
            None => format!("redis://{redis_host}:{redis_port}"),
        });
    }

    if let Some(redis_url) = matches.get_one::<String>("redis-url") {
        config.redis_url = Some(redis_url.clone());
    }

    // If the ENV variable `HOST_ID` is set, use it as the host ID
    if let Ok(host_id) = std::env::var("HOST_ID") {
        config.host_id = host_id;
    }

    // Auth env var overrides (take priority over config.toml)
    if let Ok(v) = std::env::var("INDEX_AUTH_ENABLED") {
        config.index_auth_enabled = v.parse::<bool>().unwrap_or(false);
    }
    if let Ok(v) = std::env::var("JWT_SECRET_KEY") {
        config.jwt_secret_key = v;
    }
    if let Ok(v) = std::env::var("JWT_ALGORITHM") {
        config.jwt_algorithm = v;
    }

    // Build PostgreSQL URL from env vars (DB_URL takes precedence, then POSTGRES_* vars)
    if let Ok(db_url) = std::env::var("DB_URL") {
        config.pg_url = Some(db_url);
    } else if let Ok(pg_host) = std::env::var("POSTGRES_HOST") {
        let pg_port = std::env::var("POSTGRES_PORT").unwrap_or_else(|_| "5432".to_string());
        let pg_db = std::env::var("POSTGRES_DB").unwrap_or_else(|_| "collector".to_string());
        let pg_user = std::env::var("POSTGRES_USER").unwrap_or_else(|_| "collector".to_string());
        let pg_sslmode = std::env::var("POSTGRES_SSLMODE").unwrap_or_else(|_| "prefer".to_string());
        config.pg_url = Some(match std::env::var("POSTGRES_PASSWORD").ok() {
            Some(pass) => format!(
                "postgres://{}:{}@{}:{}/{}?sslmode={}",
                pg_user, pass, pg_host, pg_port, pg_db, pg_sslmode
            ),
            None => format!(
                "postgres://{}@{}:{}/{}?sslmode={}",
                pg_user, pg_host, pg_port, pg_db, pg_sslmode
            ),
        });
    }

    // Override http_port only if explicitly provided via command line
    if let Some(http_port_str) = matches.get_one::<String>("http-port") {
        if let Ok(port) = http_port_str.parse::<u16>() {
            config.http_port = port;
        }
    }

    if matches.get_flag("local-only") {
        config.local_only = true;
        config.redis_url = None;
    }

    // Override log level only if explicitly provided via command line
    if let Some(cmd_log_level) = matches.get_one::<String>("log-level") {
        config.log_level = cmd_log_level.clone();
    }

    // Initialize logging with the final log level from config
    let level = match config.log_level.to_uppercase().as_str() {
        "DEBUG" => tracing::Level::DEBUG,
        "INFO" => tracing::Level::INFO,
        "WARN" => tracing::Level::WARN,
        "ERROR" => tracing::Level::ERROR,
        _ => tracing::Level::INFO,
    };

    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_file(true)
        .with_line_number(true)
        .with_target(false)
        .with_thread_ids(true)
        .init();

    info!("Starting Parquet File Compactor");

    info!("Configuration loaded: {:?}", config);

    // Set up graceful shutdown
    let running = Arc::new(AtomicBool::new(true));
    let running_clone = running.clone();

    tokio::spawn(async move {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to listen for ctrl+c");
        info!("Received shutdown signal");
        running_clone.store(false, Ordering::Relaxed);
    });

    // Connect to the collector's PostgreSQL database (used for auth validation)
    let db_pool = if let Some(pg_url) = &config.pg_url {
        match crate::db::connect(pg_url).await {
            Ok(pool) => {
                info!("Connected to PostgreSQL for auth validation");
                Some(pool)
            }
            Err(e) => {
                if config.index_auth_enabled {
                    tracing::error!(
                        "Failed to connect to PostgreSQL (required when index_auth_enabled=true): {}",
                        e
                    );
                } else {
                    tracing::warn!("Failed to connect to PostgreSQL: {}", e);
                }
                None
            }
        }
    } else {
        if config.index_auth_enabled {
            tracing::warn!(
                "index_auth_enabled=true but no PostgreSQL URL configured; all /index requests will be rejected"
            );
        }
        None
    };

    // Create the compactor (no Mutex needed; internal atomic lock coordinates tasks)
    let compactor = Arc::new(FileCompactor::new(config.clone(), running.clone())?);

    // Run initial sync task in background (if enabled) - don't block HTTP startup
    if config.redis_url.is_some() && config.enable_startup_sync {
        info!("🔄 Starting initial sync task in background...");
        let config_clone = config.clone();
        let running_clone = running.clone();
        tokio::spawn(async move {
            if let Err(e) = run_initial_sync(config_clone, running_clone).await {
                tracing::error!("Background initial sync task failed: {}", e);
            } else {
                tracing::info!("✅ Background initial sync completed.");
            }
        });
    }

    // Create and start the memory monitor
    let mut memory_monitor = MemoryMonitor::new(running.clone());

    // Run the bucket info store task (only if Redis is configured)
    let bucket_info_task = if config.redis_url.is_some() && config.bucket_store.is_some() {
        let config_clone = config.clone();
        let running_clone = running.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = run_bucket_info_store_task(config_clone, running_clone).await {
                tracing::error!("Bucket info store task failed: {}", e);
            }
        }))
    } else {
        info!("Bucket info store task disabled (Redis or bucket_store not configured)");
        None
    };

    // Run the short compaction task with shutdown handling
    let compactor_short = compactor.clone();
    let short_compactor_task = tokio::spawn(async move {
        if let Err(e) = compactor_short.run_short_compaction_task().await {
            tracing::error!("Short compaction task failed: {}", e);
        }
    });

    // Run the compaction task with shutdown handling
    let compactor_main = compactor.clone();
    let compactor_task = tokio::spawn(async move {
        if let Err(e) = compactor_main.run_compaction_task().await {
            tracing::error!("Compaction task failed: {}", e);
        }
    });

    // Run the memory monitoring task
    let memory_monitor_task = tokio::spawn(async move {
        memory_monitor.start_monitoring().await;
    });

    // Determine HTTP port: command line argument takes precedence, then config file, then default
    let http_port = if let Some(http_port_str) = matches.get_one::<String>("http-port") {
        http_port_str.parse::<u16>()?
    } else {
        config.http_port
    };

    // Run the HTTP server task (if enabled)
    let http_server_task = if http_port > 0 {
        if let Some(redis_url) = &config.redis_url {
            let http_addr = SocketAddr::from(([0, 0, 0, 0], http_port));
            let redis_url_clone = redis_url.clone();
            let running_clone = running.clone();
            let host_id_clone = config.host_id.clone();
            let agent_ttl = config.agent_ttl;
            let index_auth_enabled = config.index_auth_enabled;
            let jwt_secret_key = config.jwt_secret_key.clone();
            let jwt_algorithm = config.jwt_algorithm.clone();
            let db_pool_clone = db_pool.clone();
            Some(tokio::spawn(async move {
                if let Err(e) = run_http_server(
                    redis_url_clone,
                    http_addr,
                    running_clone,
                    Some(compactor.clone()),
                    host_id_clone,
                    agent_ttl,
                    index_auth_enabled,
                    jwt_secret_key,
                    jwt_algorithm,
                    db_pool_clone,
                )
                .await
                {
                    tracing::error!("HTTP server task failed: {}", e);
                }
            }))
        } else {
            tracing::error!("HTTP server requires Redis to be configured");
            None
        }
    } else {
        info!("HTTP server disabled (port set to 0)");
        None
    };

    // Wait for shutdown signal
    while running.load(Ordering::Relaxed) {
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }

    info!("Shutting down compactor...");

    // Wait for all tasks to finish with shorter timeout since they're more responsive now
    let join_future = async move {
        match (bucket_info_task, http_server_task) {
            (Some(bucket_task), Some(http_task)) => {
                let (
                    short_compactor_result,
                    compactor_result,
                    monitor_result,
                    bucket_result,
                    http_result,
                ) = tokio::join!(
                    short_compactor_task,
                    compactor_task,
                    memory_monitor_task,
                    bucket_task,
                    http_task
                );
                (
                    short_compactor_result,
                    compactor_result,
                    monitor_result,
                    Some(bucket_result),
                    Some(http_result),
                )
            }
            (Some(bucket_task), None) => {
                let (short_compactor_result, compactor_result, monitor_result, bucket_result) = tokio::join!(
                    short_compactor_task,
                    compactor_task,
                    memory_monitor_task,
                    bucket_task
                );
                (
                    short_compactor_result,
                    compactor_result,
                    monitor_result,
                    Some(bucket_result),
                    None,
                )
            }
            (None, Some(http_task)) => {
                let (short_compactor_result, compactor_result, monitor_result, http_result) = tokio::join!(
                    short_compactor_task,
                    compactor_task,
                    memory_monitor_task,
                    http_task
                );
                (
                    short_compactor_result,
                    compactor_result,
                    monitor_result,
                    None,
                    Some(http_result),
                )
            }
            (None, None) => {
                let (short_compactor_result, compactor_result, monitor_result) =
                    tokio::join!(short_compactor_task, compactor_task, memory_monitor_task);
                (
                    short_compactor_result,
                    compactor_result,
                    monitor_result,
                    None,
                    None,
                )
            }
        }
    };

    let timeout = tokio::time::timeout(tokio::time::Duration::from_secs(5), join_future).await;

    match timeout {
        Ok((
            short_compactor_result,
            compactor_result,
            monitor_result,
            bucket_result,
            http_result,
        )) => {
            if let Err(e) = short_compactor_result {
                tracing::error!("Short compaction task panicked: {}", e);
            }
            if let Err(e) = compactor_result {
                tracing::error!("Compactor task panicked: {}", e);
            }
            if let Err(e) = monitor_result {
                tracing::error!("Memory monitor task panicked: {}", e);
            }
            if let Some(Err(e)) = bucket_result {
                tracing::error!("Bucket info store task panicked: {}", e);
            }
            if let Some(Err(e)) = http_result {
                tracing::error!("HTTP server task panicked: {}", e);
            }
        }
        Err(_) => {
            tracing::error!("Tasks did not finish within timeout");
        }
    }

    info!("Compactor shutdown complete");
    Ok(())
}
