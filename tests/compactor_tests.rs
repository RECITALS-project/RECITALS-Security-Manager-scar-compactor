use compactor::compactor::human_bytes;
use compactor::{CompactorConfig, FileCompactor};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use cron::Schedule;

    use super::*;

    fn create_test_config() -> CompactorConfig {
        let temp_dir = tempdir().unwrap();
        CompactorConfig {
            bucket_store: Some(temp_dir.path().to_path_buf()),
            compaction_cron_pattern: Schedule::from_str("*/1 * * * * *").unwrap(),
            short_compaction_interval: Duration::from_secs(1),
            compaction_threshold: 1024 * 1024, // 1MB
            compaction_file_limit: 10,
            max_bucket_size: 10 * 1024 * 1024, // 10MB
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
        }
    }

    #[test]
    fn test_file_compactor_new() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));

        let compactor = FileCompactor::new(config.clone(), running.clone());
        assert!(compactor.is_ok());

        let compactor = compactor.unwrap();
        assert_eq!(compactor.config.local_only, true);
        assert!(compactor.redis_client.is_none());
    }

    #[test]
    fn test_file_compactor_new_with_redis() {
        let mut config = create_test_config();
        config.local_only = false;
        config.redis_url = Some("redis://localhost:6379".to_string());

        let running = Arc::new(AtomicBool::new(true));

        // This should handle Redis connection failure gracefully
        let compactor = FileCompactor::new(config, running);
        assert!(compactor.is_ok());
    }

    #[test]
    fn test_extract_index_from_path() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config.clone(), running).unwrap();

        // Create test directory structure
        let bucket_store = config.bucket_store.unwrap();
        let index_dir = bucket_store.join("test_index");
        fs::create_dir_all(&index_dir).unwrap();

        let test_file = index_dir.join("20241201120000-20241201130000_bucket_001.parquet");
        let file_path = test_file.to_string_lossy();

        let index = compactor.extract_index_from_path(&file_path);
        assert_eq!(index, Some("test_index".to_string()));
    }

    #[test]
    fn test_extract_index_from_path_invalid() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let index = compactor.extract_index_from_path("/some/random/path/file.parquet");
        assert_eq!(index, None);
    }

    #[test]
    fn test_get_times_from_bucket_id() {
        let (start_time, end_time) =
            FileCompactor::get_times_from_bucket_id("20241201120000-20241201130000_packed")
                .unwrap();

        assert_eq!(start_time, "2024-12-01T12:00:00+00:00");
        assert_eq!(end_time, "2024-12-01T13:00:00+00:00");
    }

    #[test]
    fn test_get_times_from_bucket_id_invalid() {
        let result = FileCompactor::get_times_from_bucket_id("invalid_bucket_id");
        assert!(result.is_err());

        let result = FileCompactor::get_times_from_bucket_id("20241201120000");
        assert!(result.is_err());

        let result = FileCompactor::get_times_from_bucket_id("20241201120000-invalid");
        assert!(result.is_err());
    }

    #[test]
    fn test_group_files_by_date() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let files = vec![
            "20241201120000-20241201130000_bucket_001.parquet".to_string(),
            "20241201140000-20241201150000_bucket_002.parquet".to_string(),
            "20241202120000-20241202130000_bucket_003.parquet".to_string(),
        ];

        let grouped = compactor.group_files_by_date(&files).unwrap();

        assert_eq!(grouped.len(), 2); // Two different dates
        assert!(grouped.contains_key("20241201"));
        assert!(grouped.contains_key("20241202"));
        assert_eq!(grouped["20241201"].len(), 2);
        assert_eq!(grouped["20241202"].len(), 1);
    }

    #[test]
    fn test_group_files_by_date_invalid_timestamp() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let files = vec![
            "20241201120000-20241201130000_bucket_001.parquet".to_string(),
            "invalid_filename.parquet".to_string(),
            "20241202120000-20241202130000_bucket_003.parquet".to_string(),
        ];

        let grouped = compactor.group_files_by_date(&files).unwrap();

        // Should only include files with valid timestamps
        assert_eq!(grouped.len(), 2);
        assert!(grouped.contains_key("20241201"));
        assert!(grouped.contains_key("20241202"));
    }

    #[test]
    fn test_human_bytes() {
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(1024), "1.00 KB");
        assert_eq!(human_bytes(1536), "1.50 KB");
        assert_eq!(human_bytes(1024 * 1024), "1.00 MB");
        assert_eq!(human_bytes(1024 * 1024 * 1024), "1.00 GB");
        assert_eq!(human_bytes(1024_u64.pow(4)), "1.00 TB");
    }

    #[tokio::test]
    async fn test_partition_files_empty() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let files: Vec<String> = vec![];
        let partitions = compactor.partition_files(&files).await.unwrap();

        assert!(partitions.is_empty());
    }

    #[test]
    fn test_filter_mergeable_files_empty() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let files: Vec<String> = vec![];
        let filtered = compactor.filter_mergeable_files(files);

        assert!(filtered.is_empty());
    }

    #[test]
    fn test_get_indexes_local_only() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config.clone(), running).unwrap();

        // Create some test index directories
        let bucket_store = config.bucket_store.unwrap();
        fs::create_dir_all(bucket_store.join("index1")).unwrap();
        fs::create_dir_all(bucket_store.join("index2")).unwrap();

        let indexes = compactor.get_indexes(false).unwrap();
        assert!(indexes.contains(&"index1".to_string()));
        assert!(indexes.contains(&"index2".to_string()));
    }

    #[test]
    fn test_get_bucket_files_local_only() {
        let config = create_test_config();
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config.clone(), running).unwrap();

        // Create test directory and files
        let bucket_store = config.bucket_store.unwrap();
        let index_dir = bucket_store.join("test_index").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();

        // Create some test files
        let test_file1 = index_dir.join("20241201120000-20241201130000_bucket_001.parquet");
        let test_file2 = index_dir.join("20241201140000-20241201150000_bucket_002.parquet");
        fs::write(&test_file1, b"test content").unwrap();
        fs::write(&test_file2, b"test content").unwrap();

        let files = compactor.get_bucket_files("test_index", false).unwrap();
        assert_eq!(files.len(), 2);
        assert!(files.iter().any(|f| f.contains("bucket_001.parquet")));
        assert!(files.iter().any(|f| f.contains("bucket_002.parquet")));
    }

    #[test]
    fn test_extract_index_from_path_with_dot_prefix() {
        let mut config = create_test_config();
        config.bucket_store = Some(std::path::PathBuf::from("./data"));
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let file_path = "data/_audit/buckets/20251216142426-20251216145426_0.parquet";
        let index = compactor.extract_index_from_path(file_path);

        assert_eq!(index, Some("_audit".to_string()));
    }

    #[test]
    fn test_extract_index_from_path_absolute_path() {
        let mut config = create_test_config();
        config.bucket_store = Some(std::path::PathBuf::from("./data"));
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        // Simulate absolute path that matches current dir structure
        let current_dir = std::env::current_dir().unwrap();
        let absolute_path =
            current_dir.join("data/_audit/buckets/20251216142426-20251216145426_0.parquet");
        let file_path = absolute_path.to_str().unwrap();

        let index = compactor.extract_index_from_path(file_path);

        assert_eq!(index, Some("_audit".to_string()));
    }

    #[test]
    fn test_extract_index_from_path_relative_dot_prefix() {
        let mut config = create_test_config();
        config.bucket_store = Some(std::path::PathBuf::from("./data"));
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let file_path = "./data/_audit/buckets/20251216142426-20251216145426_0.parquet";
        let index = compactor.extract_index_from_path(file_path);

        assert_eq!(index, Some("_audit".to_string()));
    }

    #[test]
    fn test_validate_file_in_bucket_with_dot_prefix_duplication() {
        let temp_dir = tempdir().unwrap();
        let bucket_store = temp_dir.path().to_path_buf();
        
        let index_dir = bucket_store.join("data").join("my_index").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();
        
        let test_file = index_dir.join("20251216142426-20251216145426_0.parquet");
        fs::write(&test_file, b"test parquet content").unwrap();

        let current_dir = std::env::current_dir().unwrap();
        let rel_bucket_store = bucket_store.strip_prefix(current_dir).unwrap_or(bucket_store.as_path());
        let mut config = create_test_config();
        config.bucket_store = Some(PathBuf::from(rel_bucket_store));
        
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        // Case: file_path has "./" prefix when bucket_store also has "./"
        let file_path = "./data/my_index/buckets/20251216142426-20251216145426_0.parquet";
        let result = compactor.validate_file_in_bucket(file_path);
        assert!(result.is_ok(), "Should resolve ./data/ duplication: {:?}", result);
        // Canonicalize to handle macOS symlinks (/var/folders vs /private/var/folders)
        assert_eq!(std::fs::canonicalize(result.unwrap()).unwrap(), std::fs::canonicalize(&test_file).unwrap());
    }

    #[test]
    fn test_validate_file_in_bucket_without_leading_dot() {
        let temp_dir = tempdir().unwrap();
        let bucket_store = temp_dir.path().to_path_buf();
        
        let index_dir = bucket_store.join("data").join("my_index").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();
        
        let test_file = index_dir.join("20251216142426-20251216145426_0.parquet");
        fs::write(&test_file, b"test parquet content").unwrap();

        let current_dir = std::env::current_dir().unwrap();
        let rel_bucket_store = bucket_store.strip_prefix(current_dir).unwrap_or(bucket_store.as_path());
        let mut config = create_test_config();
        config.bucket_store = Some(PathBuf::from(rel_bucket_store));
        
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        // Case: file_path without ./ prefix
        let file_path = "data/my_index/buckets/20251216142426-20251216145426_0.parquet";
        let result = compactor.validate_file_in_bucket(file_path);
        assert!(result.is_ok(), "Should resolve without dot prefix: {:?}", result);
        assert_eq!(std::fs::canonicalize(result.unwrap()).unwrap(), std::fs::canonicalize(&test_file).unwrap());
    }

    #[test]
    fn test_validate_file_in_bucket_absolute_paths() {
        let temp_dir = tempdir().unwrap();
        let bucket_store = temp_dir.path().to_path_buf();
        
        let index_dir = bucket_store.join("data").join("my_index").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();
        
        let test_file = index_dir.join("20251216142426-20251216145426_0.parquet");
        fs::write(&test_file, b"test parquet content").unwrap();

        let current_dir = std::env::current_dir().unwrap();
        let rel_bucket_store = bucket_store.strip_prefix(current_dir).unwrap_or(bucket_store.as_path());
        let mut config = create_test_config();
        config.bucket_store = Some(PathBuf::from(rel_bucket_store));
        
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        // Case: Absolute file path
        let absolute_file_path = bucket_store.join("data/my_index/buckets/20251216142426-20251216145426_0.parquet");
        let result = compactor.validate_file_in_bucket(absolute_file_path.to_str().unwrap());
        assert!(result.is_ok(), "Should resolve absolute path: {:?}", result);
        assert_eq!(std::fs::canonicalize(result.unwrap()).unwrap(), std::fs::canonicalize(&test_file).unwrap());
    }

    #[test]
    fn test_validate_file_in_bucket_different_prefix_should_fail() {
        let temp_dir = tempdir().unwrap();
        let bucket_store = temp_dir.path().to_path_buf();
        
        let index_dir = bucket_store.join("data").join("my_index").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();
        
        let test_file = index_dir.join("20251216142426-20251216145426_0.parquet");
        fs::write(&test_file, b"test parquet content").unwrap();

        let mut config = create_test_config();
        config.bucket_store = Some(PathBuf::from("/completely/different/path"));
        
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        // Case: Different prefix should fail
        let file_path = "./data/my_index/buckets/20251216142426-20251216145426_0.parquet";
        let result = compactor.validate_file_in_bucket(file_path);
        assert!(result.is_err(), "Should fail with mismatched paths");
    }

    #[test]
    fn test_validate_file_in_bucket_mismatched_prefix_should_fail() {
        let temp_dir = tempdir().unwrap();
        let bucket_store = temp_dir.path().to_path_buf();
        
        let index_dir = bucket_store.join("data").join("my_index").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();
        
        let test_file = index_dir.join("20251216142426-20251216145426_0.parquet");
        fs::write(&test_file, b"test parquet content").unwrap();

        let current_dir = std::env::current_dir().unwrap();
        let rel_bucket_store = bucket_store.strip_prefix(current_dir).unwrap_or(bucket_store.as_path());
        
        let mut config = create_test_config();
        // bucket_store = "./other" but file_path = "./data/..." - mismatch
        let other_prefix = format!("./other_{}", rel_bucket_store.to_string_lossy().split('/').last().unwrap_or("dir"));
        config.bucket_store = Some(PathBuf::from(other_prefix));
        
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        let file_path = "./data/my_index/buckets/20251216142426-20251216145426_0.parquet";
        let result = compactor.validate_file_in_bucket(file_path);
        assert!(result.is_err(), "Should fail when prefix doesn't match actual bucket_store");
    }

    #[test]
    fn test_validate_file_in_bucket_complex_nested_index() {
        let temp_dir = tempdir().unwrap();
        let bucket_store = temp_dir.path().to_path_buf();
        
        let index_dir = bucket_store.join("data").join("it6_k8s_connection").join("buckets");
        fs::create_dir_all(&index_dir).unwrap();
        
        let test_file = index_dir.join("20260217114106-20260217121106_7.parquet");
        fs::write(&test_file, b"test parquet content").unwrap();

        let current_dir = std::env::current_dir().unwrap();
        let rel_bucket_store = bucket_store.strip_prefix(current_dir).unwrap_or(bucket_store.as_path());
        let mut config = create_test_config();
        config.bucket_store = Some(PathBuf::from(rel_bucket_store));
        
        let running = Arc::new(AtomicBool::new(true));
        let compactor = FileCompactor::new(config, running).unwrap();

        // Real-world k8s-like path
        let file_path = "data/it6_k8s_connection/buckets/20260217114106-20260217121106_7.parquet";
        let result = compactor.validate_file_in_bucket(file_path);
        assert!(result.is_ok(), "Should resolve complex nested index: {:?}", result);
        assert_eq!(std::fs::canonicalize(result.unwrap()).unwrap(), std::fs::canonicalize(&test_file).unwrap());
    }
}
