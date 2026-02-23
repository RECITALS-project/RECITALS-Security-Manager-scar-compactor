use anyhow::Result;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, info, trace, warn};

use crate::config::CompactorConfig;
use crate::model::BucketInfo;
use crate::parquet_utils::{
    get_parquet_file_info, get_parquet_file_size, merge_parquet_files, move_to_broken,
    ParquetFileInfo,
};
use crate::redis_client::{LocalFileScanner, RedisClient};
use crate::rwlock::{writer_try_lock, writer_unlock, LockOutcome};
use crate::timestamp::{extract_timestamp, format_date_key};
use crate::utils::sleep_chunks;

pub fn human_bytes(bytes: u64) -> String {
    const UNITS: &[&str] = &["B", "KB", "MB", "GB", "TB"];
    let mut size = bytes as f64;
    let mut unit_index = 0;

    while size >= 1024.0 && unit_index < UNITS.len() - 1 {
        size /= 1024.0;
        unit_index += 1;
    }

    if unit_index == 0 {
        format!("{} {}", bytes, UNITS[unit_index])
    } else {
        format!("{:.2} {}", size, UNITS[unit_index])
    }
}

pub struct FileCompactor {
    pub config: CompactorConfig,
    pub redis_client: Option<RedisClient>,
    pub local_file_scanner: Option<LocalFileScanner>,
    pub running: Arc<AtomicBool>,
    pub compaction_lock: Arc<AtomicBool>,
}

impl FileCompactor {
    pub fn new(config: CompactorConfig, running: Arc<AtomicBool>) -> Result<Self> {
        let redis_client = if config.local_only {
            info!("Local-only mode enabled, skipping Redis connection");
            None
        } else if let Some(redis_url) = &config.redis_url {
            match RedisClient::new(redis_url) {
                Ok(client) => {
                    info!("Connected to Redis at {}", redis_url);
                    Some(client)
                }
                Err(e) => {
                    warn!(
                        "Failed to connect to Redis: {}. Using filesystem fallback.",
                        e
                    );
                    None
                }
            }
        } else {
            None
        };

        let mock_client = config
            .bucket_store
            .as_ref()
            .map(|path| LocalFileScanner::new(path.clone()));
        let compaction_lock = Arc::new(AtomicBool::new(false));

        Ok(Self {
            config,
            redis_client,
            local_file_scanner: mock_client,
            running,
            compaction_lock,
        })
    }

    pub async fn run_compaction_task(&self) -> Result<()> {
        info!("✅ Background bucket compaction task started.");
        let mut upcoming = self.config.compaction_cron_pattern.upcoming(Utc);
        let no_sleep = Duration::from_secs(0);
        let mut next_sleep = no_sleep;
        while self.running.load(Ordering::Relaxed) {
            let next = upcoming.next().expect("no next time");
            let now = Utc::now();
            let sleep = (next - now).to_std().unwrap_or(Duration::from_secs(0));
            if next_sleep == no_sleep && sleep > Duration::from_secs(0) {
                debug!("Next compaction at {}, sleeping for {:?}", next, sleep);
                sleep_chunks(sleep, &self.running, None).await;
            } else if next_sleep != no_sleep {
                debug!(
                    "Next compaction in {:?} due to previous block by other compaction",
                    next_sleep
                );
                sleep_chunks(next_sleep, &self.running, None).await;
            }
            debug!("Starting compaction check...");

            let start_time = std::time::Instant::now();
            if self
                .compaction_lock
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let start_time = std::time::Instant::now();

                let result = self.compact_files(false).await;

                // Always release the lock, even if compaction failed
                self.compaction_lock.store(false, Ordering::Release);

                match result {
                    Ok(_) => {
                        debug!("Compaction check complete in {:?}", start_time.elapsed());
                    }
                    Err(e) => {
                        warn!("Compaction failed in {:?}: {}", start_time.elapsed(), e);
                    }
                }
                next_sleep = no_sleep;
            } else {
                debug!(
                    "Skipping compaction - another compaction is already running, in {:?}",
                    start_time.elapsed()
                );
                // If another compaction is running, sleep for a shorter time
                next_sleep = Duration::from_secs(5);
            }
        }

        info!("Compaction task stopped.");
        Ok(())
    }

    pub async fn trigger_compaction(&self) -> Result<String> {
        info!("Manual compaction triggered via API");
        if self
            .compaction_lock
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            let start_time = std::time::Instant::now();
            let result = self.compact_files(false).await;
            self.compaction_lock.store(false, Ordering::Release);

            match result {
                Ok(_) => {
                    let duration = start_time.elapsed();
                    info!("Manual compaction completed successfully in {:?}", duration);
                    Ok(format!(
                        "Compaction completed successfully in {:?}",
                        duration
                    ))
                }
                Err(e) => {
                    let duration = start_time.elapsed();
                    warn!("Manual compaction failed in {:?}: {}", duration, e);
                    Err(e)
                }
            }
        } else {
            info!("Manual compaction skipped - another compaction is already running");
            Ok("Compaction already in progress".to_string())
        }
    }

    pub async fn run_short_compaction_task(&self) -> Result<()> {
        info!("✅ Background bucket short compaction task started.");

        while self.running.load(Ordering::Relaxed) {
            debug!("Starting short compaction check...");
            let start_time = std::time::Instant::now();
            // Try to acquire the lock
            if self
                .compaction_lock
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let start_time = std::time::Instant::now();
                let result = self.compact_files(true).await;

                // Always release the lock, even if compaction failed
                self.compaction_lock.store(false, Ordering::Release);

                match result {
                    Ok(_) => {
                        let elapsed = start_time.elapsed();
                        debug!(
                            "Short compaction check complete in {:?}. Sleeping for {:?}.",
                            elapsed, self.config.short_compaction_interval
                        );
                    }
                    Err(e) => {
                        debug!(
                            "Short compaction check incomplete in {:?}. Sleeping for {:?}.",
                            start_time.elapsed(),
                            self.config.short_compaction_interval
                        );
                        warn!(
                            "Short compaction failed in {:?}: {}",
                            start_time.elapsed(),
                            e
                        );
                    }
                }
            } else {
                debug!(
                    "Skipping short compaction - another compaction is already running, in {:?}, sleeping for {:?}",
                    start_time.elapsed(),
                    self.config.short_compaction_interval
                );
            }

            sleep_chunks(self.config.short_compaction_interval, &self.running, None).await;
        }

        info!("Short compaction task stopped.");
        Ok(())
    }

    pub async fn compact_files(&self, only_new: bool) -> Result<()> {
        info!("Checking for files to compact...");

        if self.config.bucket_store.is_none() {
            warn!("Bucket store not configured. Skipping compaction.");
            return Ok(());
        }

        let indexes = self.get_indexes(only_new)?;
        debug!(
            "Found {} {}indexes to process: {:?}",
            indexes.len(),
            if only_new { "new " } else { "" },
            indexes
        );

        let mut conn = if let Some(client) = &self.redis_client {
            Some(client.get_connection()?)
        } else {
            if self.config.local_only {
                info!("Local-only mode enabled, proceeding without Redis connection.");
                None
            } else {
                warn!("No Redis client configured, skipping compaction.");
                return Ok(());
            }
        };
        for index in indexes {
            self.compact_index_files(only_new, conn.as_mut(), index.as_str())
                .await?;
        }
        if let Some(client) = &self.redis_client {
            let mut attempts = 0;
            let max_attempts = 3;
            while attempts < max_attempts
                && !only_new
                && client.count_indexes_for_later_compaction()? > 0
            {
                // sleep some seconds
                debug!(
                    "Sleeping 15 seconds before processing re-queued indexes [attempt={}/{}]",
                    attempts + 1,
                    max_attempts
                );
                sleep_chunks(Duration::from_secs(15), &self.running, None).await;
                while let Some(index) = client.pop_index_for_later_compaction()? {
                    debug!("Processing re-queued index {} for compaction", index);
                    self.compact_index_files(only_new, conn.as_mut(), index.as_str())
                        .await?;
                }
                attempts += 1;
            }
        }
        Ok(())
    }

    async fn compact_index_files(
        &self,
        only_new: bool,
        conn: Option<&mut redis::Connection>,
        index: &str,
    ) -> Result<(), anyhow::Error> {
        if !self.running.load(Ordering::Relaxed) {
            return Ok(());
        }

        // If we have a connection, use the rwlock mechanism
        if let Some(conn) = conn {
            Ok(
                match writer_try_lock(
                    conn,
                    index,
                    15_000,
                    180_000,
                    Duration::from_secs(5),
                    Duration::from_millis(100),
                )? {
                    LockOutcome::Acquired { token } => {
                        debug!("Acquired writer lock for index {}", index);
                        let start_time = std::time::Instant::now();
                        self.compact_files_in_index(index, only_new).await?;
                        let elapsed = start_time.elapsed();
                        debug!(
                            "{}ompaction for index {} completed in {:?}",
                            if only_new { "New c" } else { "C" },
                            index,
                            elapsed
                        );
                        writer_unlock(conn, index, &token)?;
                    }
                    LockOutcome::Skipped | LockOutcome::Deferred => {
                        warn!("Skipping compaction for index {} - another writer is active or readers did not drain in time.", index);
                        if !only_new {
                            debug!("Re-queuing index {} for later compaction", index);
                            if let Err(e) = self.requeue_index_later(index) {
                                warn!(
                                    "Failed to requeue index {} for later compaction: {}",
                                    index, e
                                );
                            }
                        }
                    }
                },
            )
        } else {
            // Local-only mode: proceed without locking
            debug!("Local-only mode: compacting index {} without rwlock", index);
            let start_time = std::time::Instant::now();
            self.compact_files_in_index(index, only_new).await?;
            let elapsed = start_time.elapsed();
            debug!(
                "{}ompaction for index {} completed in {:?}",
                if only_new { "New c" } else { "C" },
                index,
                elapsed
            );
            Ok(())
        }
    }

    fn requeue_index_later(&self, index: &str) -> Result<()> {
        if let Some(client) = &self.redis_client {
            client.add_index_for_later_compaction(index)?;
        }
        Ok(())
    }

    pub fn validate_file_in_bucket(&self, file_path: &str) -> Result<PathBuf> {
        let bucket_store = self
            .config
            .bucket_store
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Bucket store not configured"))?;

        let bucket_canon = std::fs::canonicalize(bucket_store)?;

        let file_path_str = file_path.to_string();
        let bucket_store_str = bucket_store.to_string_lossy().to_string();

        #[allow(clippy::manual_strip)]
        let normalized_file_path = if file_path_str.starts_with("./")
            && (bucket_store_str.starts_with("./") || bucket_store_str == ".")
        {
            let stripped = &file_path[2..];
            if bucket_store_str.starts_with("./") {
                let prefix_to_strip = &bucket_store_str[1..];
                if stripped.starts_with(prefix_to_strip) {
                    &stripped[prefix_to_strip.len()..]
                } else {
                    stripped
                }
            } else {
                stripped
            }
        } else {
            file_path
        };

        let candidate = bucket_canon.join(normalized_file_path);

        let candidate_canon = std::fs::canonicalize(&candidate)?;

        if !candidate_canon.starts_with(&bucket_canon) {
            return Err(anyhow::anyhow!("Path traversal detected"));
        }

        Ok(candidate_canon)
    }

    async fn compact_files_in_index(&self, index: &str, only_new: bool) -> Result<()> {
        info!(
            "Checking for {}files to compact in {}...",
            if only_new { "new " } else { "" },
            index
        );
        let parquet_files = self.get_bucket_files(index, only_new)?;

        // Print the number of files found
        info!(
            "Found {} {}files in index {}.",
            parquet_files.len(),
            if only_new { "new " } else { "" },
            index
        );

        if parquet_files.is_empty() {
            debug!(
                "No {}files to compact in index {}.",
                if only_new { "new " } else { "" },
                index
            );
            return Ok(());
        }

        // Group files by date
        let files_by_date = self.group_files_by_date(&parquet_files)?;

        for (date, files) in files_by_date {
            // Filter out files that are too large or don't exist
            let valid_files = self.filter_mergeable_files(files);

            if valid_files.len() < 2 {
                trace!(
                    "Skipping {}:{}, only {} {}files found.",
                    index,
                    date,
                    valid_files.len(),
                    if only_new { "new " } else { "" }
                );
                continue;
            }

            let file_partitions = self.partition_files(&valid_files).await?;
            info!(
                "Found {} {}partitions for {}:{}",
                file_partitions.len(),
                if only_new { "new " } else { "" },
                index,
                date
            );

            // Process each partition
            for (partition_idx, partition_files) in file_partitions.into_iter().enumerate() {
                if partition_files.len() < 2 {
                    debug!(
                        "Skipping {}partition {} for {}:{}, only {} {}files found.",
                        if only_new { "new " } else { "" },
                        partition_idx + 1,
                        index,
                        date,
                        partition_files.len(),
                        if only_new { "new " } else { "" }
                    );
                    continue;
                }

                info!(
                    "Compacting {}partition {} with {} {}files for {}:{}...",
                    if only_new { "new " } else { "" },
                    partition_idx + 1,
                    partition_files.len(),
                    if only_new { "new " } else { "" },
                    index,
                    date
                );
                // Print files being merged
                info!(
                    "{}iles being merged: {}",
                    if only_new { "New f" } else { "F" },
                    partition_files.join(", ")
                );

                match self
                    .launch_compaction_process(&partition_files, &date)
                    .await
                {
                    Ok(it) => it,
                    Err(err) => {
                        warn!(
                            "Failed to compact {}files for {}:{} - {}.",
                            if only_new { "new " } else { "" },
                            index,
                            date,
                            err
                        );
                        continue;
                    }
                };

                if !self.running.load(Ordering::Relaxed) {
                    info!(
                        "Stopping {}compaction due to shutdown.",
                        if only_new { "new " } else { "" }
                    );
                    return Ok(());
                }
            }
        }

        Ok(())
    }

    pub fn filter_mergeable_files(&self, files: Vec<String>) -> Vec<String> {
        let mut valid_files = Vec::new();
        for file in files {
            if std::fs::metadata(&file).is_ok() {
                match get_parquet_file_size(&file) {
                    Ok(size) if size < self.config.compaction_threshold => {
                        valid_files.push(file);
                    }
                    Ok(size) => {
                        let bytes = human_bytes(size);
                        let human_threshold = human_bytes(self.config.compaction_threshold);
                        trace!(
                            "Skipping large file: {} ({} > {})",
                            file,
                            bytes,
                            human_threshold
                        );
                    }
                    Err(e) => {
                        debug!("Error getting file size for {}: {}", file, e);
                    }
                }
            } else {
                debug!("File does not exist: {}", file);
            }
        }
        valid_files
    }

    pub async fn partition_files(&self, files: &[String]) -> Result<Vec<Vec<String>>> {
        let mut file_partitions: Vec<Vec<String>> = Vec::new();
        let mut current_partition: Vec<String> = Vec::new();
        let mut current_size_bytes: u64 = 0;

        for file_path in files {
            match get_parquet_file_size(file_path) {
                Ok(file_uncompressed_size) => {
                    // Check if adding this file would exceed our partition size or count limit
                    if current_size_bytes + file_uncompressed_size > self.config.max_bucket_size
                        || current_partition.len() >= self.config.compaction_file_limit
                    {
                        file_partitions.push(current_partition);
                        current_partition = Vec::new();
                        current_size_bytes = 0;
                    }

                    // Add file to current partition
                    current_partition.push(file_path.clone());
                    current_size_bytes += file_uncompressed_size;

                    debug!("Adding {} to current partition, size: {} bytes, total size: {} bytes, max: {} bytes, files in partition: {}", 
                           file_path, file_uncompressed_size, current_size_bytes, self.config.max_bucket_size, current_partition.len());
                }
                Err(e) => {
                    warn!(
                        "Error reading metadata for {}: {}, moving to broken",
                        file_path, e
                    );
                    if let Err(move_err) = move_to_broken(file_path) {
                        warn!("Failed to move file to broken: {}", move_err);
                    }
                    continue;
                }
            }
        }

        // Add the last partition if it's not empty
        if !current_partition.is_empty() {
            file_partitions.push(current_partition);
        }

        info!(
            "Merge {} files into {} partitions, respecting max {} files and {} bytes per partition",
            files.len(),
            file_partitions.len(),
            self.config.compaction_file_limit,
            self.config.max_bucket_size
        );

        Ok(file_partitions)
    }

    pub fn group_files_by_date(
        &self,
        parquet_files: &[String],
    ) -> Result<HashMap<String, Vec<String>>> {
        let mut files_by_date = HashMap::new();

        for file in parquet_files {
            match extract_timestamp(file) {
                Ok(timestamp) => {
                    let date_key = format_date_key(&timestamp, &self.config.date_format);
                    files_by_date
                        .entry(date_key)
                        .or_insert_with(Vec::new)
                        .push(file.clone());
                }
                Err(e) => {
                    warn!("Failed to extract timestamp from {}: {}", file, e);
                    continue;
                }
            }
        }

        Ok(files_by_date)
    }

    pub fn get_times_from_bucket_id(bucket_id: &str) -> Result<(String, String)> {
        // Extract start and end times from a bucket ID formatted as 'start_time-end_time_seq'.
        // The times are expected to be in the format 'YYYYMMDDHHMMSS'.

        let parts: Vec<&str> = bucket_id.split('-').collect();
        if parts.len() != 2 {
            return Err(anyhow::anyhow!("Invalid bucket ID format: {}", bucket_id));
        }

        let start_time_str = parts[0];
        let end_time_seq = parts[1];

        // Remove any sequence part after underscore
        let end_time_str = end_time_seq.split('_').next().ok_or_else(|| {
            anyhow::anyhow!("Invalid end time format in bucket ID: {}", bucket_id)
        })?;

        let start_time =
            DateTime::parse_from_str(&format!("{start_time_str} +0000"), "%Y%m%d%H%M%S %z")?
                .with_timezone(&Utc)
                .to_rfc3339();

        let end_time =
            DateTime::parse_from_str(&format!("{end_time_str} +0000"), "%Y%m%d%H%M%S %z")?
                .with_timezone(&Utc)
                .to_rfc3339();

        Ok((start_time, end_time))
    }

    async fn launch_compaction_process(&self, files: &[String], date: &str) -> Result<()> {
        info!(
            "Starting compaction process for {} files on date {}",
            files.len(),
            date
        );

        // Validate all file paths are within bucket store.
        let mut validated_files: Vec<String> = Vec::new();
        for validated_file in files {
            self.validate_file_in_bucket(validated_file)?;
            validated_files.push(validated_file.clone());
        }

        // Create the compacted filename
        let timestamps: Result<Vec<DateTime<Utc>>, _> = validated_files
            .iter()
            .map(|f| extract_timestamp(f))
            .collect();

        let timestamps = timestamps?;
        let min_time = timestamps.iter().min().unwrap();
        let max_time = timestamps.iter().max().unwrap();

        let bucket_dir = Path::new(&validated_files[0])
            .parent()
            .ok_or_else(|| anyhow::anyhow!("No parent directory"))?;

        let compacted_filename = format!(
            "{}/{}-{}_packed_{}.parquet",
            bucket_dir.display(),
            min_time.format("%Y%m%d%H%M%S"),
            max_time.format("%Y%m%d%H%M%S"),
            Utc::now().format("%Y%m%d%H%M%S")
        );

        let tmp_compacted_filename = format!("{compacted_filename}.tmp");

        // Get stats before compaction
        let total_stats = self.get_files_stats(&validated_files)?;
        info!("Files to compress: {:?}, Total Size: {:.2} MB, Total raw size: {:.2} MB, Total number of records: {}", 
              validated_files, total_stats.size as f64 / (1024.0 * 1024.0),
              total_stats.raw_size as f64 / (1024.0 * 1024.0), total_stats.rows);

        // Perform the actual compaction
        let start_time = std::time::Instant::now();

        match merge_parquet_files(
            &validated_files,
            &tmp_compacted_filename,
            self.config.read_batch_size,
            self.config.write_batch_size,
            Some(self.config.row_group_size),
            &total_stats,
        )
        .await
        {
            Ok(_) => {
                info!(
                    "Successfully merged {} files into {}",
                    validated_files.len(),
                    tmp_compacted_filename
                );
            }
            Err(e) => {
                warn!("Failed to merge parquet files: {}", e);
                // Clean up temporary file if it exists
                if Path::new(&tmp_compacted_filename).exists() {
                    if let Err(cleanup_err) = std::fs::remove_file(&tmp_compacted_filename) {
                        warn!(
                            "Failed to clean up temporary file {}: {}",
                            tmp_compacted_filename, cleanup_err
                        );
                    }
                }
                return Err(e);
            }
        }

        let elapsed = start_time.elapsed();

        // Get stats after compaction
        let compacted_stats = get_parquet_file_info(&tmp_compacted_filename)?;
        info!("Compaction completed in {:?} for file {}, Total Size: {:.2} MB, Total raw size: {:.2} MB, Total number of records: {}", 
              elapsed, compacted_filename,
              compacted_stats.size as f64 / (1024.0 * 1024.0),
              compacted_stats.raw_size as f64 / (1024.0 * 1024.0),
              compacted_stats.rows);

        if !self.running.load(Ordering::Relaxed) {
            info!("Stopping compaction due to shutdown.");
            return Ok(());
        }

        // Rename the compacted file to the final name
        std::fs::rename(&tmp_compacted_filename, &compacted_filename)?;
        info!(
            "Renamed {} to {}",
            tmp_compacted_filename, compacted_filename
        );

        let bucket_id = bucket_id_from_filename(&compacted_filename)?;

        let (start_time, end_time) = Self::get_times_from_bucket_id(&bucket_id)?;

        // Update Redis/storage with new file info
        if let Some(index) = self.extract_index_from_path(&validated_files[0]) {
            let bucket_info: BucketInfo = BucketInfo {
                index: index.to_lowercase(),
                bucket_id: bucket_id.clone(),
                start_time: DateTime::parse_from_rfc3339(&start_time)?.with_timezone(&Utc),
                end_time: DateTime::parse_from_rfc3339(&end_time)?.with_timezone(&Utc),
                uncompressed_file_size: compacted_stats.raw_size,
                record_count: compacted_stats.rows,
                file_location: compacted_filename.clone(),
                cpu_usage: total_stats.cpu_usage,
                last_event_reception_time: total_stats.last_event_reception_time,
            };

            // Cache the schema of the newly compacted bucket in Redis (if available)
            if let Some(client) = &self.redis_client {
                match crate::parquet_utils::read_parquet_schema_map(&compacted_filename) {
                    Ok(schema_map) => {
                        if let Err(e) = client.cache_bucket_schema(
                            &bucket_info.index,
                            &bucket_info.bucket_id,
                            &schema_map,
                        ) {
                            warn!(
                                "Failed to cache bucket schema for {}:{} - {}",
                                &bucket_info.index, &bucket_info.bucket_id, e
                            );
                        }
                    }
                    Err(e) => {
                        warn!("Failed to read schema for {}: {}", compacted_filename, e);
                    }
                }
            }

            self.add_bucket_info(bucket_info)?;

            // Mark old files for removal and remove from Redis
            for validated_file in &validated_files {
                let old_filename = format!("{validated_file}.old");
                if Path::new(validated_file).exists() {
                    std::fs::rename(validated_file, &old_filename)?;
                    debug!("Renamed {} to {}", validated_file, old_filename);
                }

                if let Ok(bucket_id) = bucket_id_from_filename(validated_file) {
                    // Ensure schema is removed via dedicated API when using Redis
                    if let Some(client) = &self.redis_client {
                        if let Err(e) = client.delete_bucket_schema(&index, &bucket_id) {
                            warn!(
                                "Failed to delete bucket schema for {}:{} - {}",
                                &index, &bucket_id, e
                            );
                        }
                    }
                    self.remove_bucket_file(&index, &bucket_id)?;
                }
            }
            Ok(())
        } else {
            Err(anyhow::anyhow!(
                "Failed to extract index from file path: {}",
                validated_files[0]
            ))?
        }
    }

    fn get_files_stats(&self, files: &[String]) -> Result<ParquetFileInfo> {
        let mut total_rows = 0;
        let mut total_size = 0;
        let mut total_raw_size = 0;
        let mut total_cpu_usage = 0.0;
        let mut max_last_event_reception_time: Option<DateTime<Utc>> = None;

        for file in files {
            if !self.running.load(Ordering::Relaxed) {
                break;
            }

            match get_parquet_file_info(file) {
                Ok(stats) => {
                    total_rows += stats.rows;
                    total_size += stats.size;
                    total_raw_size += stats.raw_size;
                    total_cpu_usage += stats.cpu_usage;
                    if let Some(t) = stats.last_event_reception_time {
                        match max_last_event_reception_time {
                            Some(current_max) => {
                                if t > current_max {
                                    max_last_event_reception_time = Some(t);
                                }
                            }
                            None => {
                                max_last_event_reception_time = Some(t);
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!("Error processing {}: {}", file, e);
                }
            }
        }

        Ok(ParquetFileInfo {
            file: "total".to_string(),
            rows: total_rows,
            size: total_size,
            raw_size: total_raw_size,
            cpu_usage: total_cpu_usage,
            last_event_reception_time: max_last_event_reception_time,
        })
    }

    pub fn extract_index_from_path(&self, file_path: &str) -> Option<String> {
        if let Some(bucket_store) = &self.config.bucket_store {
            let path = Path::new(file_path);
            let bucket_path = bucket_store.as_path();

            // Strategy 1: Direct strip
            if let Ok(relative_path) = path.strip_prefix(bucket_path) {
                if let Some(first_component) = relative_path.components().next() {
                    return Some(first_component.as_os_str().to_string_lossy().to_string());
                }
            }

            // Strategy 2: Handle "./" prefix in bucket_store
            if bucket_path.starts_with(".") {
                if let Ok(stripped_bucket_path) = bucket_path.strip_prefix(".") {
                    // Try stripping the stripped bucket path (e.g. "data" from "data/_audit/...")
                    if let Ok(relative_path) = path.strip_prefix(stripped_bucket_path) {
                        if let Some(first_component) = relative_path.components().next() {
                            return Some(first_component.as_os_str().to_string_lossy().to_string());
                        }
                    }

                    // Strategy 3: Handle absolute file path with relative bucket_store
                    if let Ok(cwd) = std::env::current_dir() {
                        let abs_bucket_path = cwd.join(stripped_bucket_path);
                        if let Ok(relative_path) = path.strip_prefix(&abs_bucket_path) {
                            if let Some(first_component) = relative_path.components().next() {
                                return Some(
                                    first_component.as_os_str().to_string_lossy().to_string(),
                                );
                            }
                        }
                    }
                }
            }
        }
        None
    }

    pub fn get_indexes(&self, only_new: bool) -> Result<Vec<String>> {
        if let Some(client) = &self.redis_client {
            info!(
                "Fetching {}indexes from Redis...",
                if only_new { "new " } else { "" }
            );
            let indexes = if only_new {
                client.get_new_indexes()?
            } else {
                client.get_indexes()?
            };
            if !only_new && indexes.is_empty() && self.local_file_scanner.is_some() {
                self.local_file_scanner.as_ref().unwrap().get_indexes()
            } else {
                Ok(indexes)
            }
        } else if let Some(client) = &self.local_file_scanner {
            info!("Fetching indexes from local scanner...");
            client.get_indexes()
        } else {
            warn!("No Redis or local scanner configured, returning empty index list.");
            Ok(Vec::new())
        }
    }

    pub fn get_bucket_files(&self, index: &str, only_new: bool) -> Result<Vec<String>> {
        if let Some(client) = &self.redis_client {
            debug!("Fetching files from Redis for index: {}", index);
            // Fetch files from Redis, falling back to local scanner if empty
            let files = client.get_bucket_files(index, only_new)?;
            if only_new && files.is_empty() {
                debug!("Removing new index from list: {}", index);
                client.remove_new_index(index)?;
            }
            if !only_new && files.is_empty() && self.local_file_scanner.is_some() {
                debug!(
                    "No files found in Redis, falling back to local scanner for index: {}",
                    index
                );
                self.local_file_scanner
                    .as_ref()
                    .unwrap()
                    .get_bucket_files(index)
            } else {
                Ok(files)
            }
        } else if let Some(client) = &self.local_file_scanner {
            debug!("Fetching files from local scanner for index: {}", index);
            client.get_bucket_files(index)
        } else {
            debug!(
                "No Redis or local scanner configured, returning empty file list for index: {}",
                index
            );
            Ok(Vec::new())
        }
    }

    fn remove_bucket_file(&self, index: &str, bucket_id: &str) -> Result<()> {
        if let Some(client) = &self.redis_client {
            client.remove_bucket_file(index, bucket_id)
        } else if let Some(client) = &self.local_file_scanner {
            client.remove_bucket_file(index, bucket_id)
        } else {
            Ok(())
        }
    }

    fn add_bucket_info(&self, bucket_info: BucketInfo) -> Result<()> {
        if let Some(client) = &self.redis_client {
            client.add_bucket_info(&bucket_info)
        } else if let Some(client) = &self.local_file_scanner {
            client.add_bucket_info(&bucket_info)
        } else {
            Ok(())
        }
    }
}

fn bucket_id_from_filename(filepath: &String) -> Result<String, anyhow::Error> {
    let basename = Path::new(filepath)
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Failed to get basename from compacted filename: {}",
                filepath
            )
        })?
        .to_string();
    let bucket_id = Path::new(&basename)
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "Failed to extract bucket ID from compacted filename: {}",
                filepath
            )
        })?
        .to_string();
    Ok(bucket_id)
}
