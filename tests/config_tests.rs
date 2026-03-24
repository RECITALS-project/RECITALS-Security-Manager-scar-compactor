use compactor::{load_config, CompactorConfig};
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;
use tempfile::NamedTempFile;

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use cron::Schedule;

    use super::*;

    #[test]
    fn test_default_config() {
        let config = CompactorConfig::default();

        assert_eq!(config.bucket_store, Some(PathBuf::from("./data")));
        assert_eq!(
            config.compaction_cron_pattern,
            Schedule::from_str("0 */5 * * * *").unwrap()
        );
        assert_eq!(config.short_compaction_interval, Duration::from_secs(60));
        assert_eq!(config.compaction_threshold, 100 * 1024 * 1024);
        assert_eq!(config.compaction_file_limit, 200);
        assert_eq!(config.max_bucket_size, 1024 * 1024 * 1024);
        assert_eq!(config.log_level, "INFO");
        assert_eq!(config.date_format, "%Y%m%d");
        assert_eq!(config.redis_url, Some("redis://localhost:6379".to_string()));
        assert_eq!(config.local_only, false);
        assert_eq!(config.read_batch_size, 16384);
        assert_eq!(config.write_batch_size, 16384);
        assert_eq!(config.timeout_seconds, 600);
    }

    #[test]
    fn test_load_config_from_file() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"
bucket_store = "/tmp/test-data"
compaction_cron_pattern = "*/1 * * * *"
short_compaction_interval = "10s"
compaction_threshold = 50000000
compaction_file_limit = 100
max_bucket_size = 2147483648
log_level = "DEBUG"
date_format = "%Y%m%d%H"
redis_url = "redis://test:6379"
local_only = true
read_batch_size = 8192
write_batch_size = 8192
timeout_seconds = 300
        "#
        )
        .unwrap();

        let config = load_config(Some(temp_file.path().to_str().unwrap())).unwrap();

        assert_eq!(config.bucket_store, Some(PathBuf::from("/tmp/test-data")));
        assert_eq!(
            config.compaction_cron_pattern,
            Schedule::from_str("0 */1 * * * *").unwrap()
        );
        assert_eq!(config.short_compaction_interval, Duration::from_secs(10));
        assert_eq!(config.compaction_threshold, 50_000_000);
        assert_eq!(config.compaction_file_limit, 100);
        assert_eq!(config.max_bucket_size, 2_147_483_648);
        assert_eq!(config.log_level, "DEBUG");
        assert_eq!(config.date_format, "%Y%m%d%H");
        assert_eq!(config.redis_url, Some("redis://test:6379".to_string()));
        assert_eq!(config.local_only, true);
        assert_eq!(config.read_batch_size, 8192);
        assert_eq!(config.write_batch_size, 8192);
        assert_eq!(config.timeout_seconds, 300);
    }

    #[test]
    fn test_load_config_partial_file() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"
bucket_store = "/custom/path"
compaction_threshold = 75000000
log_level = "ERROR"
        "#
        )
        .unwrap();

        let config = load_config(Some(temp_file.path().to_str().unwrap())).unwrap();

        // Overridden values
        assert_eq!(config.bucket_store, Some(PathBuf::from("/custom/path")));
        assert_eq!(config.compaction_threshold, 75_000_000);
        assert_eq!(config.log_level, "ERROR");

        // Default values for non-specified fields
        assert_eq!(
            config.compaction_cron_pattern,
            Schedule::from_str("0 */5 * * * *").unwrap()
        );
        assert_eq!(config.short_compaction_interval, Duration::from_secs(60));
        assert_eq!(config.compaction_file_limit, 200);
        assert_eq!(config.max_bucket_size, 1024 * 1024 * 1024);
        assert_eq!(config.date_format, "%Y%m%d");
        assert_eq!(config.local_only, false);
    }

    #[test]
    fn test_load_config_nonexistent_file() {
        let result = load_config(Some("/nonexistent/config.toml"));
        assert!(result.is_err());
    }

    #[test]
    fn test_load_config_invalid_toml() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"
invalid toml content [
        "#
        )
        .unwrap();

        let result = load_config(Some(temp_file.path().to_str().unwrap()));
        assert!(result.is_err());
    }

    #[test]
    fn test_load_config_invalid_duration() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"
short_compaction_interval = "invalid_duration"
        "#
        )
        .unwrap();

        let result = load_config(Some(temp_file.path().to_str().unwrap()));
        assert!(result.is_err());
    }

    #[test]
    fn test_load_config_invalid_cron_pattern() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"
compaction_cron_pattern = "some_invalid_pattern"
        "#
        )
        .unwrap();

        let result = load_config(Some(temp_file.path().to_str().unwrap()));
        assert!(result.is_err());
    }

    #[test]
    fn test_load_config_none_path() {
        // Save current directory and change to /tmp to avoid picking up config.toml
        let original_dir = std::env::current_dir().unwrap();
        std::env::set_current_dir("/tmp").unwrap();

        // Test loading without a config path (should use defaults)
        let config = load_config(None).unwrap();

        // Restore original directory
        std::env::set_current_dir(original_dir).unwrap();

        // Should match default config
        let default_config = CompactorConfig::default();
        assert_eq!(config.bucket_store, default_config.bucket_store);
        assert_eq!(
            config.compaction_cron_pattern,
            default_config.compaction_cron_pattern
        );
        assert_eq!(
            config.short_compaction_interval,
            default_config.short_compaction_interval
        );
        assert_eq!(config.log_level, default_config.log_level);
    }

    // #[test]
    // fn test_config_serialization() {
    //     let config = CompactorConfig::default();
    //
    //     // Test that the config can be serialized to TOML
    //     let toml_string = toml::to_string(&config).unwrap();
    //     assert!(toml_string.contains("bucket_store"));
    //     assert!(toml_string.contains("compaction_threshold"));
    //     assert!(toml_string.contains("log_level"));
    // }

    #[test]
    fn test_config_clone() {
        let config = CompactorConfig::default();
        let cloned_config = config.clone();

        assert_eq!(config.bucket_store, cloned_config.bucket_store);
        assert_eq!(
            config.compaction_threshold,
            cloned_config.compaction_threshold
        );
        assert_eq!(config.log_level, cloned_config.log_level);
    }

    #[test]
    fn test_config_debug() {
        let config = CompactorConfig::default();
        let debug_string = format!("{:?}", config);

        assert!(debug_string.contains("CompactorConfig"));
        assert!(debug_string.contains("bucket_store"));
        assert!(debug_string.contains("compaction_threshold"));
    }
}
