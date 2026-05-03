use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{bail, Context};
use cron::Schedule;

#[derive(Debug, Clone)]
pub struct CompactorConfig {
    pub bucket_store: Option<PathBuf>,
    pub compaction_cron_pattern: Schedule,
    pub short_compaction_interval: Duration,
    pub compaction_threshold: u64,
    pub compaction_file_limit: usize,
    pub max_bucket_size: u64,
    pub log_level: String,
    pub date_format: String,
    pub redis_url: Option<String>,
    pub local_only: bool,
    pub host_id: String,
    pub read_batch_size: usize,
    pub write_batch_size: usize,
    pub row_group_size: usize,
    pub store_interval: Duration,
    // TTL for cached bucket schemas in seconds
    pub bucket_schema_cache_ttl: u64,
    #[allow(dead_code)]
    pub timeout_seconds: u64,
    pub enable_startup_sync: bool,

    // HTTP server configuration
    pub http_port: u16,

    // Agent tracking configuration
    /// TTL in seconds for agent registry keys. Agents that stop sending data are evicted after
    /// this period. Defaults to 3600 (1 hour).
    pub agent_ttl: u64,

    // Auth configuration for /index
    /// When true, POST /index requires a valid Authorization: Bearer header (JWT or API key).
    /// Disabled by default to preserve backwards compatibility. Enable via config.toml or
    /// the INDEX_AUTH_ENABLED environment variable.
    pub index_auth_enabled: bool,
    /// Shared HS256/HS384/HS512 secret — must match the collector's JWT_SECRET_KEY.
    /// Also configurable via the JWT_SECRET_KEY environment variable.
    pub jwt_secret_key: String,
    /// JWT algorithm, must match the collector's JWT_ALGORITHM. Defaults to HS256.
    /// Also configurable via the JWT_ALGORITHM environment variable.
    pub jwt_algorithm: String,

    // PostgreSQL connection URL for the collector's database (used for auth validation)
    pub pg_url: Option<String>,

    // New compactor section - these fields are for future use and configuration file compatibility
    #[allow(dead_code)]
    pub sync_on_startup: bool,
    #[allow(dead_code)]
    pub background_sync: bool,
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self {
            bucket_store: Some(PathBuf::from("./data")),
            compaction_cron_pattern: Schedule::from_str("0 */5 * * * *").unwrap(), // Every 5 minutes
            short_compaction_interval: Duration::from_secs(60),                    // 1 minute
            compaction_threshold: 100 * 1024 * 1024,                               // 100MB
            compaction_file_limit: 200,
            max_bucket_size: 1024 * 1024 * 1024, // 1GB
            log_level: "INFO".to_string(),
            date_format: "%Y%m%d".to_string(),
            redis_url: Some("redis://localhost:6379".to_string()),
            local_only: false,
            host_id: std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string()),
            read_batch_size: 16384,
            write_batch_size: 16384,
            row_group_size: 256 * 1024 * 1024,            // 256MB
            store_interval: Duration::from_secs(60 * 60), // 60 minutes
            sync_on_startup: false,
            background_sync: false,
            enable_startup_sync: false,    // Disabled by default
            timeout_seconds: 600,          // 10 minutes
            bucket_schema_cache_ttl: 3600, // 1 hour
            http_port: 8080,               // Default HTTP server port
            agent_ttl: 3600,               // 1 hour
            index_auth_enabled: false,
            jwt_secret_key: String::new(),
            jwt_algorithm: "HS256".to_string(),
            pg_url: None,
        }
    }
}

pub fn load_config(config_path: Option<&str>) -> anyhow::Result<CompactorConfig> {
    let mut config = CompactorConfig::default();

    // Determine which config file to use
    let path_to_use = match config_path {
        Some(path) => path.to_string(),
        None => {
            // Try to find config.toml in current directory
            if std::path::Path::new("config.toml").exists() {
                "config.toml".to_string()
            } else {
                // No config file found, use defaults
                return Ok(config);
            }
        }
    };

    let content = std::fs::read_to_string(&path_to_use)?;

    // Simple TOML parser for our specific use case
    let mut in_collector_section = false;
    let mut found_any_section = false;

    for line in content.lines() {
        let line = line.trim();

        // Skip empty lines and comments
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        // Check for section headers
        if line.starts_with('[') && line.ends_with(']') {
            found_any_section = true;
            let section_name = &line[1..line.len() - 1];
            in_collector_section = section_name == "collector" || section_name == "compactor";
            continue;
        }

        // If no sections found yet, assume we're in the root/default section
        // If we found sections but not in collector section, skip
        if found_any_section && !in_collector_section {
            continue;
        }

        // Parse key = value pairs
        if let Some(eq_pos) = line.find('=') {
            let key = line[..eq_pos].trim();
            let value = line[eq_pos + 1..].trim();

            // Check for malformed lines (like unclosed brackets)
            if line.contains('[') && !line.contains(']') {
                return Err(anyhow::anyhow!("Malformed configuration line: {}", line));
            }

            // Remove quotes if present
            let value = if (value.starts_with('"') && value.ends_with('"'))
                || (value.starts_with('\'') && value.ends_with('\''))
            {
                &value[1..value.len() - 1]
            } else {
                value
            };

            match key {
                "bucket_store" => {
                    config.bucket_store = Some(PathBuf::from(value));
                }
                "compaction_cron_pattern" => {
                    config.compaction_cron_pattern = parse_cron_pattern(value)?;
                }
                "short_compaction_interval" => {
                    config.short_compaction_interval = parse_duration(value)?;
                }
                "compaction_threshold" => {
                    config.compaction_threshold = parse_size(value)?;
                }
                "compaction_file_limit" => {
                    config.compaction_file_limit = value.parse::<usize>()?;
                }
                "max_bucket_size" => {
                    config.max_bucket_size = parse_size(value)?;
                }
                "log_level" => {
                    config.log_level = value.to_string();
                }
                "date_format" => {
                    config.date_format = value.to_string();
                }
                "local_only" => {
                    config.local_only = value.parse::<bool>()?;
                }
                "redis_url" => {
                    config.redis_url = Some(value.to_string());
                }
                "timeout_seconds" => {
                    config.timeout_seconds = value.parse::<u64>()?;
                }
                "batch_size" => {
                    // Handle legacy batch_size for backward compatibility
                    let size = value.parse::<usize>()?;
                    config.read_batch_size = size;
                    config.write_batch_size = size;
                }
                "read_batch_size" => {
                    config.read_batch_size = value.parse::<usize>()?;
                }
                "write_batch_size" => {
                    config.write_batch_size = value.parse::<usize>()?;
                }
                "row_group_size" => {
                    config.row_group_size = parse_size(value)? as usize;
                }
                "store_interval" => {
                    config.store_interval = parse_duration(value)?;
                }
                "bucket_schema_cache_ttl" => {
                    config.bucket_schema_cache_ttl = value.parse::<u64>()?;
                }
                "enable_startup_sync" => {
                    config.enable_startup_sync = value.parse::<bool>()?;
                }
                "sync_on_startup" => {
                    config.sync_on_startup = value.parse::<bool>()?;
                }
                "background_sync" => {
                    config.background_sync = value.parse::<bool>()?;
                }
                "http_port" => {
                    config.http_port = value.parse::<u16>()?;
                }
                "agent_ttl" => {
                    config.agent_ttl = value.parse::<u64>()?;
                }
                "index_auth_enabled" => {
                    config.index_auth_enabled = value.parse::<bool>()?;
                }
                "jwt_secret_key" => {
                    config.jwt_secret_key = value.to_string();
                }
                "jwt_algorithm" => {
                    config.jwt_algorithm = value.to_string();
                }
                "pg_url" => {
                    config.pg_url = Some(value.to_string());
                }
                // Note: data_directory is deprecated, use bucket_store instead
                _ => {
                    // Unknown key, ignore
                }
            }
        } else if !line.is_empty() {
            // Non-empty line that doesn't contain '=' and isn't a section header
            // This indicates malformed configuration
            return Err(anyhow::anyhow!("Malformed configuration line: {}", line));
        }
    }

    Ok(config)
}

fn parse_duration(s: &str) -> anyhow::Result<Duration> {
    if s.ends_with("s") {
        let num = s.trim_end_matches("s").parse::<u64>()?;
        Ok(Duration::from_secs(num))
    } else if s.ends_with("m") || s.ends_with("min") {
        let num = s
            .trim_end_matches("min")
            .trim_end_matches("m")
            .parse::<u64>()?;
        Ok(Duration::from_secs(num * 60))
    } else if s.ends_with("h") {
        let num = s.trim_end_matches("h").parse::<u64>()?;
        Ok(Duration::from_secs(num * 3600))
    } else {
        Ok(Duration::from_secs(s.parse::<u64>()?))
    }
}

fn parse_size(s: &str) -> anyhow::Result<u64> {
    let s = s.to_uppercase();
    if s.ends_with("GB") {
        let num = s.trim_end_matches("GB").parse::<u64>()?;
        Ok(num * 1024 * 1024 * 1024)
    } else if s.ends_with("MB") {
        let num = s.trim_end_matches("MB").parse::<u64>()?;
        Ok(num * 1024 * 1024)
    } else if s.ends_with("KB") {
        let num = s.trim_end_matches("KB").parse::<u64>()?;
        Ok(num * 1024)
    } else if s.ends_with("B") {
        let num = s.trim_end_matches("B").parse::<u64>()?;
        Ok(num)
    } else {
        Ok(s.parse::<u64>()?)
    }
}

pub fn parse_cron_pattern(s: &str) -> anyhow::Result<Schedule> {
    let trimmed = s.trim();

    // Expand nicknames to standard 5-field form (no seconds).
    let expanded = match trimmed {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * 0",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        "@reboot" => bail!("'@reboot' is not supported"),
        _ => trimmed,
    };

    let parts: Vec<&str> = expanded.split_whitespace().collect();
    match parts.len() {
        5 | 6 => {}
        n => bail!("expected 5 or 6 fields, got {n}"),
    }

    // Canonicalize whitespace and add seconds if needed.
    let canonical = parts.join(" ");
    let with_seconds = if parts.len() == 5 {
        format!("0 {canonical}")
    } else {
        canonical
    };

    Schedule::from_str(&with_seconds).with_context(|| format!("invalid cron expression: '{s}'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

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
[collector]
bucket_store = "/tmp/test-data"
compaction_cron_pattern = "*/5 * * * *"
short_compaction_interval = "10s"
compaction_threshold = "50MB"
compaction_file_limit = 100
max_bucket_size = "2GB"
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
            Schedule::from_str("0 */5 * * * *").unwrap()
        );
        assert_eq!(config.short_compaction_interval, Duration::from_secs(10));
        assert_eq!(config.compaction_threshold, 50 * 1024 * 1024);
        assert_eq!(config.compaction_file_limit, 100);
        assert_eq!(config.max_bucket_size, 2 * 1024 * 1024 * 1024);
        assert_eq!(config.log_level, "DEBUG");
        assert_eq!(config.date_format, "%Y%m%d%H");
        assert_eq!(config.redis_url, Some("redis://test:6379".to_string()));
        assert_eq!(config.local_only, true);
        assert_eq!(config.read_batch_size, 8192);
        assert_eq!(config.write_batch_size, 8192);
        assert_eq!(config.timeout_seconds, 300);
    }

    #[test]
    fn test_load_config_nonexistent_file() {
        let result = load_config(Some("/nonexistent/config.toml"));
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_size_with_units() {
        assert_eq!(parse_size("100MB").unwrap(), 100 * 1024 * 1024);
        assert_eq!(parse_size("50KB").unwrap(), 50 * 1024);
        assert_eq!(parse_size("1024B").unwrap(), 1024);
        assert_eq!(parse_size("1000").unwrap(), 1000);
        assert_eq!(parse_size("1GB").unwrap(), 1024 * 1024 * 1024);

        // Test error cases
        assert!(parse_size("invalid").is_err());
        assert!(parse_size("").is_err());
        assert!(parse_size("10XB").is_err());
    }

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
