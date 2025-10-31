use std::collections::HashMap;

use chrono::{DateTime, Utc};

/// Information about a bucket file that will be stored in Redis
#[derive(Debug, Clone)]
pub struct BucketInfo {
    pub index: String,
    pub bucket_id: String,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
    pub uncompressed_file_size: u64,
    pub record_count: usize,
    pub file_location: String,
}

impl BucketInfo {
    /// Create a HashMap suitable for Redis storage
    pub fn to_redis_map(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();
        map.insert("index".to_string(), self.index.clone());
        map.insert("bucket_id".to_string(), self.bucket_id.clone());
        map.insert("start_time".to_string(), self.start_time.to_rfc3339());
        map.insert("end_time".to_string(), self.end_time.to_rfc3339());
        map.insert("uncompressed_file_size".to_string(), self.uncompressed_file_size.to_string());
        map.insert("record_count".to_string(), self.record_count.to_string());
        map.insert("file_location".to_string(), self.file_location.clone());
        map
    }

    pub fn from_redis_map(map: &HashMap<String, String>) -> Option<Self> {
        Some(Self {
            index: map.get("index")?.to_string(),
            bucket_id: map.get("bucket_id")?.to_string(),
            start_time: DateTime::parse_from_rfc3339(map.get("start_time")?).ok()?.with_timezone(&Utc),
            end_time: DateTime::parse_from_rfc3339(map.get("end_time")?).ok()?.with_timezone(&Utc),
            uncompressed_file_size: map.get("uncompressed_file_size")?.parse().ok()?,
            record_count: map.get("record_count")?.parse().ok()?,
            file_location: map.get("file_location")?.to_string(),
        })
    }   
}
