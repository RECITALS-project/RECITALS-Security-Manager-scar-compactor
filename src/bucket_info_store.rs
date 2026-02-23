use anyhow::{anyhow, Result};
use regex::Regex;
use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

use crate::config::CompactorConfig;
use crate::model::BucketInfo;
use crate::parquet_utils::{get_parquet_file_info, move_to_broken};
use crate::redis_client::RedisClient;
use crate::timestamp::smart_strptime;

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
        let bucket_store = config
            .bucket_store
            .as_ref()
            .ok_or_else(|| anyhow!("bucket_store is required"))?;

        let pattern = format!(
            r"^{}/[^/]*/{}/[^/]*\.parquet$",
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
                    info!(
                        "✅ Buckets info - Updated to redis in {:.2}s... Sleeping for {:?}.",
                        elapsed.as_secs_f64(),
                        store_interval
                    );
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
        let bucket_path = self
            .config
            .bucket_store
            .as_ref()
            .ok_or_else(|| anyhow!("bucket_store is required"))?
            .clone();

        if !bucket_path.exists() {
            return Err(anyhow!(
                "Bucket store path does not exist: {:?}",
                bucket_path
            ));
        }

        let total_start_time = Instant::now();

        // Get existing Redis keys
        let (redis_keys_from_sets, redis_hash_keys) = if let Some(redis_client) = &self.redis_client
        {
            (
                redis_client.get_host_bucket_keys()?,
                redis_client.get_host_bucket_hash_keys()?,
            )
        } else {
            (HashSet::new(), HashSet::new())
        };

        debug!(
            "Redis keys before scan (sets): {}, hash keys: {} ({:.2}s)",
            redis_keys_from_sets.len(),
            redis_hash_keys.len(),
            total_start_time.elapsed().as_secs_f64()
        );

        let proc_start_time = Instant::now();
        let mut fs_keys = HashSet::new();

        // Walk through bucket directory iteratively to avoid recursion
        self.process_directory_iterative(&bucket_path, &mut fs_keys)
            .await?;

        debug!(
            "Filesystem keys after scan: {} ({:.2}s)",
            fs_keys.len(),
            proc_start_time.elapsed().as_secs_f64()
        );

        // Remove stale Redis keys
        if let Some(redis_client) = &self.redis_client {
            let proc_start_time = Instant::now();
            let stale_keys_from_sets: HashSet<_> =
                redis_keys_from_sets.difference(&fs_keys).collect();
            let orphan_hash_keys: HashSet<_> = redis_hash_keys.difference(&fs_keys).collect();

            // 1) Remove keys tracked by set metadata but missing on filesystem
            for key in stale_keys_from_sets.iter() {
                if !self.running.load(Ordering::Relaxed) {
                    info!("Stopping store_parquet_buckets_info due to shutdown signal.");
                    return Ok(());
                }

                if let Some((index, bucket_id)) = self.parse_bucket_key(key) {
                    if redis_client.bucket_exists(&index, &bucket_id)? {
                        redis_client.remove_bucket_file(&index, &bucket_id)?;
                        debug!(
                            "Removed stale bucket info: {}:{} from Redis.",
                            index, bucket_id
                        );
                    }
                }
            }

            // 2) Remove orphan hash keys discovered by SCAN (not present in filesystem)
            for key in orphan_hash_keys.iter() {
                if !self.running.load(Ordering::Relaxed) {
                    info!("Stopping store_parquet_buckets_info due to shutdown signal.");
                    return Ok(());
                }

                if redis_client.exists(key)? {
                    redis_client.delete_bucket_metadata(key)?;
                    debug!("Removed orphan bucket hash key: {}", key);
                }
            }

            debug!(
                "Removed {} stale set-tracked keys and {} orphan hash keys from Redis ({:.2}s)",
                stale_keys_from_sets.len(),
                orphan_hash_keys.len(),
                proc_start_time.elapsed().as_secs_f64()
            );
        }

        // report the total time taken for the operation
        let total_elapsed = total_start_time.elapsed();
        info!(
            "Total time taken to process bucket files: {:.2}s",
            total_elapsed.as_secs_f64()
        );

        Ok(())
    }

    /// Iteratively process directories for parquet files
    async fn process_directory_iterative(
        &mut self,
        root_path: &Path,
        fs_keys: &mut HashSet<String>,
    ) -> Result<()> {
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
            debug!(
                "File {:?} does not exist, skipping ({:.2}s)",
                filepath,
                proc_start_time.elapsed().as_secs_f64()
            );
            return Ok(None);
        }

        if !filepath.to_string_lossy().ends_with(PARQUET_EXTENSION) {
            debug!(
                "File {:?} does not end with {}, skipping ({:.2}s)",
                filepath,
                PARQUET_EXTENSION,
                proc_start_time.elapsed().as_secs_f64()
            );
            return Ok(None);
        }

        // check if the filepath last directory is "broken"
        if let Some(parent) = filepath.parent() {
            if parent.file_name().is_some_and(|n| n == "broken") {
                debug!(
                    "File {:?} is in 'broken' directory, skipping ({:.2}s)",
                    filepath,
                    proc_start_time.elapsed().as_secs_f64()
                );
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
        let new_file_location = filepath.to_string_lossy().to_string();

        // Check if bucket exists
        let bucket_exists =
            redis_client.bucket_exists(&bucket_info.index, &bucket_info.bucket_id)?;

        // Check if bucket exists and update file location if it differs
        if bucket_exists {
            if let Ok(Some(existing_info)) =
                redis_client.get_bucket_info(&bucket_info.index, &bucket_info.bucket_id)
            {
                if existing_info.file_location != new_file_location {
                    debug!(
                        "Updating file location for {}: {} -> {}",
                        bucket_info.bucket_id, existing_info.file_location, new_file_location
                    );
                    redis_client.update_file_location(&bucket_key, &new_file_location)?;
                }
            }
        }

        // Store if bucket doesn't exist yet
        let needs_storage = !bucket_exists;

        if needs_storage {
            debug!(
                "Storing bucket info: {}:{}",
                bucket_info.index, bucket_info.bucket_id
            );

            // Get parquet file metadata
            let file_path_str = filepath.to_string_lossy();
            let pq_info = match get_parquet_file_info(&file_path_str) {
                Ok(info) => info,
                Err(e) => {
                    warn!(
                        "Error reading Parquet {} metadata: {} - moving to broken and skipping ({:.2}s)",
                        file_path_str,
                        e,
                        proc_start_time.elapsed().as_secs_f64()
                    );
                    if let Err(move_err) = move_to_broken(&file_path_str) {
                        warn!("Failed to move file to broken: {}", move_err);
                    }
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

            debug!(
                "Stored bucket info: {}:{} ({:.2}s)",
                updated_bucket_info.index,
                updated_bucket_info.bucket_id,
                proc_start_time.elapsed().as_secs_f64()
            );
        }

        // Return the bucket key
        Ok(Some(bucket_key))
    }

    /// Parse bucket information from file path
    fn parse_bucket_file_info(&self, filepath: &Path) -> Result<Option<BucketInfo>> {
        let filename = filepath
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow!("Invalid filename"))?;

        let parent_dir = filepath
            .parent()
            .ok_or_else(|| anyhow!("No parent directory"))?;

        // Remove .parquet extension
        let bucket_id = filename
            .strip_suffix(PARQUET_EXTENSION)
            .ok_or_else(|| anyhow!("File doesn't end with .parquet"))?;

        // Parse start_time-end_time_sequence format
        // Example: 20231001000000-20231001235959_1
        let parts: Vec<&str> = bucket_id.split('-').collect();
        if parts.len() != 2 {
            return Err(anyhow!("Invalid bucket filename format: {}", filename));
        }

        let start_time_str = parts[0];
        let end_time_seq = parts[1];
        let end_time_str = end_time_seq
            .split('_')
            .next()
            .ok_or_else(|| anyhow!("Invalid end time format"))?;

        let start_time = smart_strptime(start_time_str, Some("%Y%m%d%H%M%S"))?;
        let end_time = smart_strptime(end_time_str, Some("%Y%m%d%H%M%S"))?;

        // Extract index from parent directory path
        let index = parent_dir
            .parent()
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
            record_count: 0,           // Will be filled from parquet metadata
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

    /// Perform immediate full sync of all bucket files to Redis
    async fn sync_all(&mut self) -> Result<()> {
        info!("✨ Starting initial synchronization of all parquet files...");

        let bucket_path = self
            .config
            .bucket_store
            .as_ref()
            .ok_or_else(|| anyhow!("bucket_store is required"))?
            .clone();

        if !bucket_path.exists() {
            return Err(anyhow!(
                "Bucket store path does not exist: {:?}",
                bucket_path
            ));
        }

        info!("📁 Bucket store path: {:?}", bucket_path);

        // Step 1: Get existing Redis keys
        let (redis_keys_from_sets, redis_hash_keys) = if let Some(redis_client) = &self.redis_client
        {
            info!("📋 Fetching existing Redis keys...");
            let start = std::time::Instant::now();
            let keys_from_sets = redis_client.get_host_bucket_keys()?;
            let hash_keys = redis_client.get_host_bucket_hash_keys()?;
            info!(
                "✅ Found {} set-tracked keys and {} hash keys in Redis (took {:.2}s)",
                keys_from_sets.len(),
                hash_keys.len(),
                start.elapsed().as_secs_f64()
            );
            (keys_from_sets, hash_keys)
        } else {
            info!("📡 No Redis client - will add all files");
            (HashSet::new(), HashSet::new())
        };

        // Step 2: Scan filesystem for all parquet files
        info!("📁 Scanning filesystem for parquet files...");
        let mut fs_keys = HashSet::new();

        self.scan_buckets_directory_full(&bucket_path, &mut fs_keys)
            .await?;

        info!(
            "✅ Found {} parquet files on filesystem (matching regex: {})",
            fs_keys.len(),
            self.bucket_path_regex
        );

        // Step 3: Count files that need to be added vs verified
        let mut new_files = 0u64;
        let mut verified_files = 0u64;

        for key in &fs_keys {
            // Parse bucket key to extract index and bucket_id
            if let Some((index, bucket_id)) = self.parse_bucket_key(key) {
                // Check if file exists in Redis
                let needs_add = if let Some(redis_client) = &self.redis_client {
                    !redis_client.bucket_exists(&index, &bucket_id)?
                } else {
                    true
                };

                if needs_add {
                    new_files += 1;
                    // Add to Redis by scanning for the specific file
                    let bucket_file_path = bucket_path
                        .join(index)
                        .join("buckets")
                        .join(&format!("{}.parquet", bucket_id));
                    if bucket_file_path.exists() {
                        self.store_parquet_bucket_file_info(&bucket_file_path)
                            .await?;
                    }
                } else {
                    verified_files += 1;
                }
            }
        }

        // Step 4: Remove stale entries from Redis
        let stale_count = if let Some(redis_client) = &self.redis_client {
            info!("🗑️  Cleaning up stale Redis entries...");
            let mut removed = 0;

            for key in redis_keys_from_sets.difference(&fs_keys) {
                if let Some((index, bucket_id)) = self.parse_bucket_key(key) {
                    if redis_client.bucket_exists(&index, &bucket_id)? {
                        redis_client.remove_bucket_file(&index, &bucket_id)?;
                        removed += 1;
                    }
                }
            }

            for key in redis_hash_keys.difference(&fs_keys) {
                if redis_client.exists(key)? {
                    redis_client.delete_bucket_metadata(key)?;
                    removed += 1;
                }
            }

            removed
        } else {
            0
        };

        // Step 5: Report summary
        info!("📊 Initial Sync Summary:");
        info!("  - Files scanned on filesystem: {}", fs_keys.len());
        info!("  - New files added: {}", new_files);
        info!("  - Existing files verified: {}", verified_files);
        info!("  - Stale entries removed: {}", stale_count);

        info!("🚀 Initial sync completed!");

        Ok(())
    }

    /// Recursively scan buckets directory for parquet files (full scan)
    async fn scan_buckets_directory_full(
        &mut self,
        root_path: &Path,
        fs_keys: &mut HashSet<String>,
    ) -> Result<()> {
        let mut dirs_to_process = vec![root_path.to_path_buf()];

        while let Some(current_dir) = dirs_to_process.pop() {
            let mut entries = tokio::fs::read_dir(&current_dir).await?;

            while let Some(entry) = entries.next_entry().await? {
                let path = entry.path();

                // Handle both files and symlinks to files
                let path_resolved = if path.is_symlink() {
                    // Try to resolve the symlink
                    if let Ok(resolved) = path.canonicalize() {
                        resolved
                    } else {
                        path.to_path_buf()
                    }
                } else {
                    path.to_path_buf()
                };

                if path_resolved.is_dir() {
                    // Skip broken directory
                    if path_resolved.file_name().unwrap() != "broken" {
                        dirs_to_process.push(path_resolved);
                    }
                } else if path_resolved.is_file() {
                    let path_str = path_resolved.to_string_lossy();
                    let is_parquet = self.bucket_path_regex.is_match(&path_str);

                    if is_parquet {
                        debug!("MATCHED: {}", path_str);
                        match self.store_parquet_bucket_file_info(&path_resolved).await {
                            Ok(Some(key)) => {
                                fs_keys.insert(key);
                            }
                            Ok(None) => {
                                debug!(
                                    "store_parquet_bucket_file_info returned None for: {}",
                                    path_str
                                );
                            }
                            Err(e) => {
                                debug!(
                                    "store_parquet_bucket_file_info error for {}: {}",
                                    path_str, e
                                );
                            }
                        }
                    } else {
                        debug!("SKIPPED (regex not match): {}", path_str);
                    }
                }
            }
        }

        Ok(())
    }
}

/// Run the initial bucket info synchronization task
pub async fn run_initial_sync(config: CompactorConfig, running: Arc<AtomicBool>) -> Result<()> {
    info!("🚀 Starting initial bucket sync task...");
    let start = Instant::now();

    // Don't spin a new loop - just run the sync once and exit
    let mut store = BucketInfoStore::new(config.clone(), running.clone())?;

    match store.sync_all().await {
        Ok(_) => {
            info!(
                "🎉 Initial sync completed successfully in {:.2}s!",
                start.elapsed().as_secs_f64()
            );
        }
        Err(e) => {
            warn!(
                "Initial sync encountered errors (non-blocking) after {:.2}s: {}",
                start.elapsed().as_secs_f64(),
                e
            );
            // Don't log as error since this is startup and we don't want to halt startup
        }
    }

    Ok(())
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
