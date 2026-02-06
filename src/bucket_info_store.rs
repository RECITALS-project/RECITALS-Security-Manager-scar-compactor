use anyhow::{anyhow, Result};
use regex::Regex;
use std::collections::HashSet;
use std::path::{Path};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

use crate::config::CompactorConfig;
use crate::parquet_utils::get_parquet_file_info;
use crate::redis_client::RedisClient;
use crate::timestamp::smart_strptime;
use crate::model::BucketInfo;

const PARQUET_EXTENSION: &str = ".parquet";
const BUCKETS_STR: &str = "buckets";

/// Manager for storing bucket file information in Redis
pub struct BucketInfoStore {
    config: CompactorConfig,
    redis_client: Option<RedisClient>,
    running: Arc<AtomicBool>,
    bucket_path_regex: Regex,
}

impl BucketInfoStore {
    pub fn new(config: CompactorConfig, running: Arc<AtomicBool>) -> Result<Self> {
        let redis_client = if let Some(redis_url) = &config.redis_url {
            Some(RedisClient::new(redis_url)?)
        } else {
            None
        };

        // Create regex pattern to match bucket files
        // Pattern: bucket_path/[^/]*/buckets/(?!broken/).*\.parquet$
        let bucket_store = config.bucket_store.as_ref()
            .ok_or_else(|| anyhow!("bucket_store is required"))?;
        
        let pattern = format!(
            r"^{}/[^/]*/{}/.*\.parquet$",
            regex::escape(&bucket_store.to_string_lossy()),
            BUCKETS_STR
        );
        let bucket_path_regex = Regex::new(&pattern)?;

        Ok(Self {
            config,
            redis_client,
            running,
            bucket_path_regex,
        })
    }

    /// Run the periodic bucket info storage task
    pub async fn run_store_task(&mut self) {
        info!("✅ Started store Parquet bucket files info task...");
        
        let store_interval = self.config.store_interval;
        let check_interval = Duration::from_millis(100);
        
        while self.running.load(Ordering::Relaxed) {
            let start_task_time = Instant::now();
            info!("🔍 Buckets info - Updating from files...");
            
            match self.store_parquet_buckets_info().await {
                Ok(_) => {
                    let elapsed = start_task_time.elapsed();
                    info!("✅ Buckets info - Updated to redis in {:.2}s... Sleeping for {:?}.", 
                          elapsed.as_secs_f64(), store_interval);
                }
                Err(e) => {
                    error!("Failed to store bucket info: {}", e);
                }
            }
            
            // Sleep with periodic checks for shutdown
            crate::utils::sleep_chunks(store_interval, &self.running, Some(check_interval)).await;
        }
        
        info!("Bucket info store task stopped");
    }

    /// Store information about Parquet files in Redis
    async fn store_parquet_buckets_info(&mut self) -> Result<()> {
        let bucket_path = self.config.bucket_store.as_ref()
            .ok_or_else(|| anyhow!("bucket_store is required"))?
            .clone();

        if !bucket_path.exists() {
            return Err(anyhow!("Bucket store path does not exist: {:?}", bucket_path));
        }

        let total_start_time = Instant::now();
      
        // Get existing Redis keys
        let redis_keys = if let Some(redis_client) = &self.redis_client {
            redis_client.get_host_bucket_keys()?
        } else {
            HashSet::new()
        };
        
        debug!("Redis keys before scan: {} ({:.2}s)", redis_keys.len(), total_start_time.elapsed().as_secs_f64());

        let proc_start_time = Instant::now();
        let mut fs_keys = HashSet::new();

        // Walk through bucket directory iteratively to avoid recursion
        self.process_directory_iterative(&bucket_path, &mut fs_keys).await?;

        debug!("Filesystem keys after scan: {} ({:.2}s)", fs_keys.len(), 
               proc_start_time.elapsed().as_secs_f64());

        // Remove stale Redis keys
        if let Some(redis_client) = &self.redis_client {
            let proc_start_time = Instant::now();
            let keys_to_remove: HashSet<_> = redis_keys.difference(&fs_keys).collect();
            
            for key in keys_to_remove.iter() {
                if !self.running.load(Ordering::Relaxed) {
                    info!("Stopping store_parquet_buckets_info due to shutdown signal.");
                    return Ok(());
                }
                
                if let Some((index, bucket_id)) = self.parse_bucket_key(key) {
                    if redis_client.bucket_exists(&index, &bucket_id)? {
                        redis_client.remove_bucket_file(&index, &bucket_id)?;
                        debug!("Removed stale bucket info: {}:{} from Redis.", index, bucket_id);
                    }
                }
            }
            
            debug!("Removed {} stale keys from Redis ({:.2}s)", 
                   keys_to_remove.len(), proc_start_time.elapsed().as_secs_f64());
        }

        // report the total time taken for the operation
        let total_elapsed = total_start_time.elapsed();
        info!("Total time taken to process bucket files: {:.2}s", total_elapsed.as_secs_f64());

        Ok(())
    }

    /// Iteratively process directories for parquet files
    async fn process_directory_iterative(&mut self, root_path: &Path, fs_keys: &mut HashSet<String>) -> Result<()> {
        let mut dirs_to_process = vec![root_path.to_path_buf()];
        
        while let Some(current_dir) = dirs_to_process.pop() {
            if !self.running.load(Ordering::Relaxed) {
                return Ok(());
            }
            
            let mut entries = tokio::fs::read_dir(&current_dir).await?;
            
            while let Some(entry) = entries.next_entry().await? {
                if !self.running.load(Ordering::Relaxed) {
                    return Ok(());
                }

                let path = entry.path();
                
                if path.is_dir() {
                    if path.file_name().unwrap() == "broken" {
                        continue; // Skip broken directories
                    }
                    dirs_to_process.push(path);
                } else if path.is_file() {
                    let path_str = path.to_string_lossy();
                    
                    if self.bucket_path_regex.is_match(&path_str) {
                        if let Ok(Some(key)) = self.store_parquet_bucket_file_info(&path).await {
                            fs_keys.insert(key);
                        }
                    }
                }
            }
        }
        
        Ok(())
    }

    /// Store information about a single parquet bucket file
    async fn store_parquet_bucket_file_info(&mut self, filepath: &Path) -> Result<Option<String>> {
        let proc_start_time = Instant::now();
        
        if !filepath.exists() {
            debug!("File {:?} does not exist, skipping ({:.2}s)", 
                   filepath, proc_start_time.elapsed().as_secs_f64());
            return Ok(None);
        }

        if !filepath.to_string_lossy().ends_with(PARQUET_EXTENSION) {
            debug!("File {:?} does not end with {}, skipping ({:.2}s)", 
                   filepath, PARQUET_EXTENSION, proc_start_time.elapsed().as_secs_f64());
            return Ok(None);
        }

        // check if the filepath last directory is "broken"
        if let Some(parent) = filepath.parent() {
            if parent.file_name().is_some_and(|n| n == "broken") {
                debug!("File {:?} is in 'broken' directory, skipping ({:.2}s)", 
                       filepath, proc_start_time.elapsed().as_secs_f64());
                return Ok(None);
            }
        }

        // Parse bucket info from filename and path
        let bucket_info = match self.parse_bucket_file_info(filepath)? {
            Some(info) => info,
            None => return Ok(None),
        };

        // Check if we need to store this bucket info
        let redis_client = match &self.redis_client {
            Some(client) => client,
            None => return Ok(None), // No Redis, skip storage
        };

        let bucket_key = redis_client.build_bucket_key(&bucket_info.index, &bucket_info.bucket_id);
        let needs_storage = !redis_client.bucket_exists(&bucket_info.index, &bucket_info.bucket_id)?;
        
        if needs_storage {
            debug!("Storing bucket info: {}:{}", bucket_info.index, bucket_info.bucket_id);
            
            // Get parquet file metadata
            let file_path_str = filepath.to_string_lossy();
            let pq_info = match get_parquet_file_info(&file_path_str) {
                Ok(info) => info,
                Err(e) => {
                    warn!("Error reading Parquet {} metadata: {} - skipping ({:.2}s)", 
                          file_path_str, e, proc_start_time.elapsed().as_secs_f64());
                    return Ok(None);
                }
            };

            // Create updated bucket info with file metadata
            let updated_bucket_info = BucketInfo {
                uncompressed_file_size: pq_info.raw_size,
                record_count: pq_info.rows,
                cpu_usage: pq_info.cpu_usage,
                last_event_reception_time: pq_info.last_event_reception_time,
                ..bucket_info
            };

            // Store in Redis
            redis_client.add_bucket_info(&updated_bucket_info)?;
            
            debug!("Stored bucket info: {}:{} ({:.2}s)", 
                   updated_bucket_info.index, updated_bucket_info.bucket_id,
                   proc_start_time.elapsed().as_secs_f64());
        }

        // Return the bucket key
        Ok(Some(bucket_key))
    }

    /// Parse bucket information from file path
    fn parse_bucket_file_info(&self, filepath: &Path) -> Result<Option<BucketInfo>> {
        let filename = filepath.file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow!("Invalid filename"))?;

        let parent_dir = filepath.parent()
            .ok_or_else(|| anyhow!("No parent directory"))?;

        // Remove .parquet extension
        let bucket_id = filename.strip_suffix(PARQUET_EXTENSION)
            .ok_or_else(|| anyhow!("File doesn't end with .parquet"))?;

        // Parse start_time-end_time_sequence format
        // Example: 20231001000000-20231001235959_1
        let parts: Vec<&str> = bucket_id.split('-').collect();
        if parts.len() != 2 {
            return Err(anyhow!("Invalid bucket filename format: {}", filename));
        }

        let start_time_str = parts[0];
        let end_time_seq = parts[1];
        let end_time_str = end_time_seq.split('_').next()
            .ok_or_else(|| anyhow!("Invalid end time format"))?;

        let start_time = smart_strptime(start_time_str, Some("%Y%m%d%H%M%S"))?;
        let end_time = smart_strptime(end_time_str, Some("%Y%m%d%H%M%S"))?;

        // Extract index from parent directory path
        let index = parent_dir.parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow!("Cannot extract index from path"))?
            .to_lowercase();

        Ok(Some(BucketInfo {
            index,
            bucket_id: bucket_id.to_string(),
            start_time,
            end_time,
            uncompressed_file_size: 0, // Will be filled from parquet metadata
            record_count: 0, // Will be filled from parquet metadata
            file_location: filepath.to_string_lossy().to_string(),
            cpu_usage: 0.0,
            last_event_reception_time: None,
        }))
    }

    /// Parse index and bucket_id from a bucket key
    fn parse_bucket_key(&self, key: &str) -> Option<(String, String)> {
        let parts: Vec<&str> = key.split(':').collect();
        if parts.len() >= 4 && parts[0] == "buckets" && parts[1] == self.config.host_id {
            let index = parts[2].to_string();
            let bucket_id = parts[3..].join(":");
            Some((index, bucket_id))
        } else {
            None
        }
    }
}

/// Create and run the bucket info storage task
pub async fn run_bucket_info_store_task(
    config: CompactorConfig,
    running: Arc<AtomicBool>,
) -> Result<()> {
    let mut store = BucketInfoStore::new(config, running)?;
    store.run_store_task().await;
    Ok(())
}
