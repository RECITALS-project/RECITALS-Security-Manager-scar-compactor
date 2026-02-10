use std::collections::HashMap;

use chrono::{DateTime, Utc};

/// Metadata extracted from parquet files for synchronization
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ParquetMetadata {
    pub record_count: u64,
    pub start_time: Option<String>,
    pub end_time: Option<String>,
    pub uncompressed_size: u64,
}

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
    pub cpu_usage: f64,
    pub last_event_reception_time: Option<DateTime<Utc>>,
}

impl BucketInfo {
    /// Create a HashMap suitable for Redis storage
    pub fn to_redis_map(&self) -> HashMap<String, String> {
        let mut map = HashMap::new();
        map.insert("index".to_string(), self.index.clone());
        map.insert("bucket_id".to_string(), self.bucket_id.clone());
        map.insert("start_time".to_string(), self.start_time.to_rfc3339());
        map.insert("end_time".to_string(), self.end_time.to_rfc3339());
        map.insert(
            "uncompressed_file_size".to_string(),
            self.uncompressed_file_size.to_string(),
        );
        map.insert("record_count".to_string(), self.record_count.to_string());
        map.insert("file_location".to_string(), self.file_location.clone());
        map.insert("cpu_usage".to_string(), self.cpu_usage.to_string());
        if let Some(t) = self.last_event_reception_time {
            map.insert("last_event_reception_time".to_string(), t.to_rfc3339());
        }
        map
    }

    pub fn from_redis_map(map: &HashMap<String, String>) -> Option<Self> {
        Some(Self {
            index: map.get("index")?.to_string(),
            bucket_id: map.get("bucket_id")?.to_string(),
            start_time: DateTime::parse_from_rfc3339(map.get("start_time")?)
                .ok()?
                .with_timezone(&Utc),
            end_time: DateTime::parse_from_rfc3339(map.get("end_time")?)
                .ok()?
                .with_timezone(&Utc),
            uncompressed_file_size: map.get("uncompressed_file_size")?.parse().ok()?,
            record_count: map.get("record_count")?.parse().ok()?,
            file_location: map.get("file_location")?.to_string(),
            cpu_usage: map
                .get("cpu_usage")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0),
            last_event_reception_time: map
                .get("last_event_reception_time")
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|dt| dt.with_timezone(&Utc)),
        })
    }
}
