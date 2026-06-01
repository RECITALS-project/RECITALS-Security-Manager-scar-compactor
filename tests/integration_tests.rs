use compactor::{CompactorConfig, FileCompactor};
use cron::Schedule;
use std::str::FromStr;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

#[tokio::test]
async fn test_compactor_integration() {
    // Create a temporary directory for testing
    let temp_dir = tempdir().unwrap();

    // Create a test configuration
    let config = CompactorConfig {
        bucket_store: Some(temp_dir.path().to_path_buf()),
        compaction_cron_pattern: Schedule::from_str("*/1 * * * * *").unwrap(),
        short_compaction_interval: Duration::from_secs(1),
        compaction_threshold: 1024,
        compaction_file_limit: 5,
        max_bucket_size: 10 * 1024,
        log_level: "DEBUG".to_string(),
        date_format: "%Y%m%d".to_string(),
        redis_url: None,
        local_only: true,
        host_id: "test_host".to_string(),
        read_batch_size: 1024,
        write_batch_size: 1024,
        store_interval: Duration::from_secs(50),
        timeout_seconds: 60,
        row_group_size: 256 * 1024 * 1024,
        bucket_schema_cache_ttl: 3600,
        enable_startup_sync: false,
        http_port: 8080,
        sync_on_startup: false,
        background_sync: false,
        agent_ttl: 3600,
        index_auth_enabled: false,
        jwt_secret_key: String::new(),
        jwt_algorithm: "HS256".to_string(),
        pg_url: None,
    };

    let running = Arc::new(AtomicBool::new(true));

    // Create the compactor
    let compactor = FileCompactor::new(config, running.clone());
    assert!(compactor.is_ok());

    // Test that compactor was created successfully
    let _compactor = compactor.unwrap();

    // Basic integration test - just verify the compactor can be created
    // More comprehensive tests would require setting up actual parquet files
    assert!(true); // Compactor creation succeeded
}

#[test]
fn test_config_loading_integration() {
    // Test loading default config
    let config = CompactorConfig::default();
    assert_eq!(config.log_level, "INFO");
    assert_eq!(config.local_only, false);

    // Test that the config can be used to create a compactor
    let running = Arc::new(AtomicBool::new(true));
    let compactor = FileCompactor::new(config, running);
    assert!(compactor.is_ok());
}

#[test]
fn test_timestamp_integration() {
    use compactor::{extract_timestamp, format_date_key};

    // Test a realistic filename
    let filename = "20241201120000-20241201130000_packed_20241201140000.parquet";
    let timestamp = extract_timestamp(filename).unwrap();

    let date_key = format_date_key(&timestamp, "%Y%m%d");
    assert_eq!(date_key, "20241201");

    let hour_key = format_date_key(&timestamp, "%Y%m%d%H");
    assert_eq!(hour_key, "2024120112");
}

#[tokio::test]
async fn test_sleep_chunks_integration() {
    use compactor::sleep_chunks;
    use std::time::Instant;

    let running = AtomicBool::new(true);
    let start = Instant::now();

    // Test a very short sleep
    sleep_chunks(
        Duration::from_millis(50),
        &running,
        Some(Duration::from_millis(10)),
    )
    .await;

    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_millis(40));
    assert!(elapsed <= Duration::from_millis(100));
}
