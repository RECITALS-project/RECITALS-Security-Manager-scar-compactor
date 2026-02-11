use anyhow::Result;
use chrono::Utc;
use redis::cmd;
use redis::{Client, Commands, Connection};
use std::collections::{HashMap, HashSet};
use tracing::{debug, warn};

use crate::model::{index_meta, BucketInfo};

pub struct RedisClient {
    client: Client,
    host_id: String,
}

impl RedisClient {
    pub fn new(redis_url: &str) -> Result<Self> {
        let client = Client::open(redis_url)?;

        // Test the connection and log HOST_ID from environment
        let host_id = std::env::var("HOST_ID").unwrap_or_else(|_| "unknown".to_string());

        Ok(Self { client, host_id })
    }

    pub fn get_connection(&self) -> Result<Connection> {
        Ok(self.client.get_connection()?)
    }

    pub fn build_bucket_ids_key(&self, index: &str) -> String {
        format!("bucket_ids:{}:{}", self.host_id, index)
    }

    pub fn build_bucket_key(&self, index: &str, bucket_id: &str) -> String {
        format!("buckets:{}:{}:{}", self.host_id, index, bucket_id)
    }

    pub fn build_index_list_key(&self) -> String {
        format!("index:{}", self.host_id)
    }

    pub fn build_buckets_new_key(&self, index: &str) -> String {
        format!("buckets_new:{}:{}", self.host_id, index)
    }

    pub fn build_index_new_key(&self) -> String {
        format!("index_new:{}", self.host_id)
    }

    pub fn build_index_meta_key(&self, index: &str) -> String {
        format!("index_metadata:{}:{}", self.host_id, index)
    }

    pub fn build_schema_key(&self, index: &str, bucket_id: &str) -> String {
        format!("schema:{}:{}:{}", self.host_id, index, bucket_id)
    }

    pub fn cache_bucket_schema(
        &self,
        index: &str,
        bucket_id: &str,
        schema: &std::collections::HashMap<String, String>,
    ) -> Result<()> {
        let mut conn = self.get_connection()?;
        let key = self.build_schema_key(index, bucket_id);
        let items: Vec<(String, String)> =
            schema.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        // Store the schema hash WITHOUT expiry (infinite TTL)
        let _: () = conn.hset_multiple(&key, &items)?;
        Ok(())
    }

    /* Avoid warning on unused function ...
       pub fn get_bucket_schema(&self, index: &str, bucket_id: &str) -> Result<std::collections::HashMap<String, String>> {
           let mut conn = self.get_connection()?;
           let key = self.build_schema_key(index, bucket_id);
           let schema_map: std::collections::HashMap<String, String> = conn.hgetall(&key)?;
           Ok(schema_map)
       }
    */
    pub fn delete_bucket_schema(&self, index: &str, bucket_id: &str) -> Result<()> {
        let mut conn = self.get_connection()?;
        let key = self.build_schema_key(index, bucket_id);
        let _: i32 = conn.del(&key)?;
        Ok(())
    }

    pub fn get_new_indexes(&self) -> Result<Vec<String>> {
        let mut conn = self.get_connection()?;
        let key = self.build_index_new_key();

        debug!("Fetching new indexes from Redis with key: {}", key);
        // use sscan to get all keys that match the pattern
        let indexes: Vec<String> = conn.smembers(&key)?;

        Ok(indexes)
    }

    pub fn get_indexes(&self) -> Result<Vec<String>> {
        let mut conn = self.get_connection()?;
        let key = self.build_index_list_key();

        debug!("Fetching indexes from Redis with key: {}", key);
        // use sscan to get all keys that match the pattern
        let indexes: Vec<String> = conn.smembers(&key)?;

        Ok(indexes)
    }

    pub fn get_new_bucket_ids(&self, index: &str) -> Result<Vec<String>> {
        let mut conn = self.get_connection()?;
        let key = self.build_buckets_new_key(index);
        debug!(
            "Fetching new bucket IDs for index: {} with key: {}",
            index, key
        );
        let bucket_ids: Vec<String> = conn.smembers(&key)?;
        Ok(bucket_ids)
    }

    pub fn get_bucket_ids(&self, index: &str) -> Result<Vec<String>> {
        let mut conn = self.get_connection()?;
        let key = self.build_bucket_ids_key(index);
        debug!("Fetching bucket IDs for index: {} with key: {}", index, key);
        let bucket_ids: Vec<String> = conn.smembers(&key)?;
        Ok(bucket_ids)
    }

    /// Get all bucket keys for the host from Redis
    pub fn get_host_bucket_keys(&self) -> Result<HashSet<String>> {
        let indexes = self.get_indexes()?;
        let mut bucket_keys = HashSet::new();

        for index in indexes {
            let bucket_ids = self.get_bucket_ids(&index)?;
            for bucket_id in bucket_ids {
                bucket_keys.insert(self.build_bucket_key(&index, &bucket_id));
            }
        }

        Ok(bucket_keys)
    }

    /// Get all bucket hash keys for the host using SCAN on buckets:<host_id>:*
    /// This includes keys that may be orphaned from index/bucket_ids sets.
    pub fn get_host_bucket_hash_keys(&self) -> Result<HashSet<String>> {
        let mut conn = self.get_connection()?;
        let mut cursor: u64 = 0;
        let mut keys = HashSet::new();
        let pattern = format!("buckets:{}:*", self.host_id);

        loop {
            let (next_cursor, batch): (u64, Vec<String>) = cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(1000)
                .query(&mut conn)?;

            for key in batch {
                keys.insert(key);
            }

            if next_cursor == 0 {
                break;
            }
            cursor = next_cursor;
        }

        Ok(keys)
    }

    pub fn get_bucket_files(&self, index: &str, only_new: bool) -> Result<Vec<String>> {
        let mut conn = self.get_connection()?;

        let bucket_ids = if only_new {
            self.get_new_bucket_ids(index)?
        } else {
            self.get_bucket_ids(index)?
        };
        if bucket_ids.is_empty() {
            return Ok(Vec::new());
        }

        debug!(
            "Fetching file locations for {} buckets on index: {} using pipeline",
            bucket_ids.len(),
            index
        );

        // Build a pipeline of HGETs for the "file_location" field
        let mut pipe = redis::pipe();
        for bucket_id in &bucket_ids {
            let bucket_key = self.build_bucket_key(index, bucket_id);
            pipe.hget(bucket_key, "file_location");
        }

        // Execute once and collect only present values
        let results: Vec<Option<String>> = pipe.query(&mut conn)?;
        let files: Vec<String> = results.into_iter().flatten().collect();

        Ok(files)
    }

    pub fn get_bucket_info(&self, index: &str, bucket_id: &str) -> Result<Option<BucketInfo>> {
        let mut conn = self.get_connection()?;
        let key = self.build_bucket_key(index, bucket_id);

        // Fetch the bucket info from Redis
        let bucket_info_map: HashMap<String, String> = conn.hgetall(&key)?;

        if bucket_info_map.is_empty() {
            return Ok(None);
        }

        Ok(BucketInfo::from_redis_map(&bucket_info_map))
    }

    pub fn remove_bucket_file(&self, index: &str, bucket_id: &str) -> Result<()> {
        let mut conn = self.get_connection()?;
        let key = self.build_bucket_key(index, bucket_id);

        // Remove the index from the index set if it has no more files
        // 1) Remove key from bucket_ids:<host_id>:<index>
        let index_key = self.build_bucket_ids_key(index);
        let _: () = conn.srem(index_key, bucket_id)?;

        // Remove the bucket key from the new bucket list
        let new_bucket_list_key = self.build_buckets_new_key(index);
        let _: () = conn.srem(new_bucket_list_key, bucket_id)?;

        // Retrive bucket info before deletion
        let bucket_info: Option<BucketInfo> = self.get_bucket_info(index, bucket_id)?;
        if bucket_info.is_none() {
            warn!(
                "Bucket file not found for index: {}, bucket_id: {}",
                index, bucket_id
            );
        }
        // 2) Remove the key buckets:<host_id>:<index>:<bucket_id>
        let deleted_count: i32 = conn.del(&key)?;
        if deleted_count == 0 {
            warn!(
                "Failed to delete bucket file for index: {}, bucket_id: {}",
                index, bucket_id
            );
        }

        // 3) Remove cached schema for this bucket if present
        let schema_key = self.build_schema_key(index, bucket_id);
        let _: i32 = conn.del(&schema_key)?;

        // Update metadata in index_metadata
        let index_meta_key = self.build_index_meta_key(index);
        let current_index_meta_hash: HashMap<String, String> = conn.hgetall(&index_meta_key)?;
        let current = index_meta::IndexMeta::from_map(&current_index_meta_hash);

        // if bucket start_time is equal to current start_time, or none, force update index metadata
        // if bucket end_time is equal to current end_time, or none, force update index metadata
        if current.start_time.is_none()
            || bucket_info.is_none()
            || bucket_info.as_ref().unwrap().start_time <= current.start_time.unwrap()
            || current.end_time.is_none()
            || bucket_info.as_ref().unwrap().end_time >= current.end_time.unwrap()
        {
            // 3) Update the index metadata in Redis index_metadata:<host_id>:<index>
            let bucket_len = self.update_index_metadata(index)?;

            if bucket_len == 0 {
                // If there are no bucket infos, we can set start_time and end_time to None
                let index_metadata_key = self.build_index_meta_key(index);
                let mut conn = self.get_connection()?;

                // delete index metadata
                // 1) Remove the index metadata from Redis key index_metadata:<host_id>:<index>
                let _: () = conn.del(index_metadata_key)?;

                // 2) remove index from index list key index:<host_id>
                let index_list_key = self.build_index_list_key();
                let _: () = conn.srem(index_list_key, index)?;

                // Remove the index from the new index list key index_new:<host_id>
                let index_new_key = self.build_index_new_key();
                let _: () = conn.srem(index_new_key, index)?;

                return Ok(());
            }
        }

        Ok(())
    }

    pub fn remove_new_index(&self, index: &str) -> Result<()> {
        let mut conn = self.get_connection()?;
        // 1) Remove the index key from the new bucket list
        let new_bucket_list_key = self.build_buckets_new_key(index);
        let _: () = conn.del(new_bucket_list_key)?;

        // 2) Remove the index from the list of indexes with new buckets
        let index_new_key = self.build_index_new_key();
        let _: () = conn.srem(index_new_key, index)?;
        Ok(())
    }

    /// Check if a bucket exists in Redis
    pub fn bucket_exists(&self, index: &str, bucket_id: &str) -> Result<bool> {
        let mut conn = self.get_connection()?;
        let key = self.build_bucket_key(index, bucket_id);
        let exists: bool = conn.exists(&key)?;
        Ok(exists)
    }

    /// Add a bucket info to Redis
    pub fn add_bucket_info(&self, bucket_info: &BucketInfo) -> Result<()> {
        let bucket_map = bucket_info.to_redis_map();
        let mut conn = self.get_connection()?;

        // 1) Add bucket info to buckets:<host_id>:<index>:<bucket_id>
        let key = self.build_bucket_key(&bucket_info.index, &bucket_info.bucket_id);
        let items: Vec<(String, String)> = bucket_map.into_iter().collect();
        let _: () = conn.hset_multiple(key, &items)?;

        // 2) Add the bucket_id to the index set bucket_ids:<host_id>:<index>
        let index_key = self.build_bucket_ids_key(&bucket_info.index);
        let _: () = conn.sadd(index_key, &bucket_info.bucket_id)?;

        // 3) Also add to index set to index:<host_id>
        let _: () = conn.sadd(self.build_index_list_key(), &bucket_info.index)?;

        // update index metadata
        let index_meta_key = self.build_index_meta_key(&bucket_info.index);
        let current_index_meta_hash: HashMap<String, String> = conn.hgetall(&index_meta_key)?;
        let mut current = index_meta::IndexMeta::from_map(&current_index_meta_hash);
        let mut changed = false;

        // check if the bucket_info start_time is earlier than the current start_time
        if current.start_time.is_none() || bucket_info.start_time < current.start_time.unwrap() {
            current.start_time = Some(bucket_info.start_time);
            changed = true;
        }

        // check if the bucket_info end_time is later than the current end_time
        if current.end_time.is_none() || bucket_info.end_time > current.end_time.unwrap() {
            current.end_time = Some(bucket_info.end_time);
            changed = true;
        }

        if changed {
            // 4) update the index metadata in Redis index_metadata:<host_id>:<index>
            let items = current.to_vec();
            let _: () = conn.hset_multiple(&index_meta_key, &items)?;
        }

        Ok(())
    }

    pub fn get_bucket_infos(&self, index: &str) -> Result<Vec<BucketInfo>> {
        let bucket_ids = self.get_bucket_ids(index)?;
        let mut bucket_infos = Vec::new();

        for bucket_id in bucket_ids {
            if let Some(bucket_info) = self.get_bucket_info(index, &bucket_id)? {
                bucket_infos.push(bucket_info);
            }
        }

        Ok(bucket_infos)
    }
    /// Update the index metadata in Redis based on the bucket infos
    /// This will calculate the new start_time and end_time based on the bucket infos
    /// If there are no bucket infos, it will delete the index metadata
    /// Return the number of buckets that remained after the update
    fn update_index_metadata(&self, index: &str) -> Result<usize> {
        let bucket_infos = self.get_bucket_infos(index)?;

        if bucket_infos.is_empty() {
            return Ok(0);
        }

        // calculate the new start_time and end_time
        let mut start_time = None;
        let mut end_time = None;

        for bucket_info in &bucket_infos {
            if start_time.is_none() || bucket_info.start_time < start_time.unwrap() {
                start_time = Some(bucket_info.start_time);
            }
            if end_time.is_none() || bucket_info.end_time > end_time.unwrap() {
                end_time = Some(bucket_info.end_time);
            }
        }

        let index_metadata_key = self.build_index_meta_key(index);
        let mut conn = self.get_connection()?;
        // create a tuple with start_time and end_time as hashmap
        let index_meta = index_meta::IndexMeta {
            start_time,
            end_time,
        };

        let _: () = conn.hset_multiple(index_metadata_key, &index_meta.to_vec())?;

        Ok(bucket_infos.len())
    }

    pub fn add_index_for_later_compaction(&self, index: &str) -> Result<()> {
        let index_key = "compact_later_indexes";
        let mut conn = self.get_connection()?;
        let _: () = conn.sadd(index_key, index)?;
        Ok(())
    }

    pub fn pop_index_for_later_compaction(&self) -> Result<Option<String>> {
        let index_key = "compact_later_indexes";
        let mut conn = self.get_connection()?;
        let result: Option<String> = conn.spop(index_key)?;
        Ok(result)
    }

    pub fn count_indexes_for_later_compaction(&self) -> Result<usize> {
        let index_key = "compact_later_indexes";
        let mut conn = self.get_connection()?;
        let count: usize = conn.scard(index_key)?;
        Ok(count)
    }

    // === Metadata Synchronization Methods ===

    /// Get all bucket keys for a specific index and host
    #[allow(dead_code)]
    pub fn get_bucket_keys(&self, index: &str) -> Result<Vec<String>> {
        let bucket_ids = self.get_bucket_ids(index)?;
        let mut bucket_keys = Vec::new();

        for bucket_id in bucket_ids {
            bucket_keys.push(self.build_bucket_key(index, &bucket_id));
        }

        Ok(bucket_keys)
    }

    /// Get all bucket IDs for a host (across all indexes)
    #[allow(dead_code)]
    pub fn get_all_bucket_ids(&self, index: &str) -> Result<HashSet<String>> {
        let bucket_ids = self.get_bucket_ids(index)?;
        Ok(bucket_ids.into_iter().collect())
    }

    /// Delete bucket metadata from Redis
    #[allow(dead_code)]
    pub fn delete_bucket_metadata(&self, redis_key: &str) -> Result<()> {
        let mut conn = self.get_connection()?;

        // Extract index and bucket_id from the key
        let parts: Vec<&str> = redis_key.split(':').collect();
        if parts.len() < 4 || parts[0] != "buckets" {
            return Err(anyhow::anyhow!("Invalid Redis key format: {}", redis_key));
        }

        let host_id = parts[1];
        let index = parts[2];
        let bucket_id = parts[3..].join(":");

        // Verify this matches our host_id
        if host_id != self.host_id {
            return Err(anyhow::anyhow!(
                "Host ID mismatch: {} != {}",
                host_id,
                self.host_id
            ));
        }

        // Remove from bucket_ids set
        let bucket_ids_key = self.build_bucket_ids_key(index);
        let _: () = conn.srem(&bucket_ids_key, &bucket_id)?;

        // Remove from new buckets set if present
        let new_buckets_key = self.build_buckets_new_key(index);
        let _: () = conn.srem(&new_buckets_key, &bucket_id)?;

        // Delete the bucket metadata
        let deleted_count: i32 = conn.del(redis_key)?;
        if deleted_count == 0 {
            warn!("Failed to delete bucket metadata: {}", redis_key);
        }

        // Delete cached schema if present
        let schema_key = self.build_schema_key(index, &bucket_id);
        let _: () = conn.del(&schema_key)?;

        // Update index metadata
        let remaining_count = self.update_index_metadata(index)?;

        // If no buckets remain, clean up index metadata
        if remaining_count == 0 {
            let index_meta_key = self.build_index_meta_key(index);
            let _: () = conn.del(&index_meta_key)?;

            let index_list_key = self.build_index_list_key();
            let _: () = conn.srem(&index_list_key, index)?;

            let index_new_key = self.build_index_new_key();
            let _: () = conn.srem(&index_new_key, index)?;
        }

        Ok(())
    }

    /// Update file location in bucket metadata
    #[allow(dead_code)]
    pub fn update_file_location(&self, redis_key: &str, new_path: &str) -> Result<()> {
        let mut conn = self.get_connection()?;
        let _: () = conn.hset(redis_key, "file_location", new_path)?;
        Ok(())
    }

    /// Create bucket metadata for a new file
    #[allow(dead_code)]
    pub fn create_bucket_metadata(
        &self,
        _redis_key: &str,
        bucket_id: &str,
        index: &str,
        file_path: &str,
        metadata: &crate::model::ParquetMetadata,
    ) -> Result<()> {
        // Create bucket info
        let bucket_info = BucketInfo {
            bucket_id: bucket_id.to_string(),
            index: index.to_string(),
            file_location: file_path.to_string(),
            record_count: metadata.record_count as usize,
            start_time: metadata
                .start_time
                .as_deref()
                .and_then(|s| s.parse::<chrono::DateTime<Utc>>().ok())
                .unwrap_or_else(|| chrono::Utc::now()),
            end_time: metadata
                .end_time
                .as_deref()
                .and_then(|s| s.parse::<chrono::DateTime<Utc>>().ok())
                .unwrap_or_else(|| chrono::Utc::now()),
            uncompressed_file_size: metadata.uncompressed_size,
            cpu_usage: 0.0,
            last_event_reception_time: None,
        };

        // Add bucket info using existing method
        self.add_bucket_info(&bucket_info)?;

        Ok(())
    }

    /// Check if a Redis key exists
    #[allow(dead_code)]
    pub fn exists(&self, key: &str) -> Result<bool> {
        let mut conn = self.get_connection()?;
        let exists: bool = conn.exists(key)?;
        Ok(exists)
    }

    /// Get file location from Redis key
    #[allow(dead_code)]
    pub fn get_file_location(&self, redis_key: &str) -> Result<String> {
        let mut conn = self.get_connection()?;
        let location: String = conn.hget(redis_key, "file_location")?;
        Ok(location)
    }
}

// Mock implementation for when Redis is not available
pub struct LocalFileScanner {
    base_path: std::path::PathBuf,
}

impl LocalFileScanner {
    pub fn new(base_path: std::path::PathBuf) -> Self {
        Self { base_path }
    }

    pub fn get_indexes(&self) -> Result<Vec<String>> {
        let mut indexes = HashSet::new();

        if self.base_path.exists() {
            for entry in std::fs::read_dir(&self.base_path)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    if let Some(dir_name) = entry.file_name().to_str() {
                        indexes.insert(dir_name.to_string());
                    }
                }
            }
        }

        Ok(indexes.into_iter().collect())
    }

    pub fn get_bucket_files(&self, index: &str) -> Result<Vec<String>> {
        let index_path = self.base_path.join(index);
        let mut files = Vec::new();

        // log the path being scanned
        debug!(
            "Scanning local path for index {}: {}",
            index,
            index_path.display()
        );
        if index_path.exists() {
            // go inside the buckets directory
            let index_path = index_path.join("buckets");
            if !index_path.exists() {
                warn!("Buckets path does not exist: {}", index_path.display());
                return Ok(files);
            }
            for entry in std::fs::read_dir(&index_path)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    if let Some(file_name) = entry.file_name().to_str() {
                        if file_name.ends_with(".parquet") {
                            files.push(entry.path().to_string_lossy().to_string());
                        }
                    }
                }
            }
        } else {
            warn!("Index path does not exist: {}", index_path.display());
        }

        Ok(files)
    }

    pub fn remove_bucket_file(&self, _index: &str, _file_path: &str) -> Result<()> {
        // For mock implementation, we don't need to do anything
        // as we're reading directly from filesystem
        Ok(())
    }

    pub fn add_bucket_info(&self, _bucket_info: &BucketInfo) -> Result<()> {
        // For mock implementation, we don't need to do anything
        // as we're reading directly from filesystem
        Ok(())
    }
}
