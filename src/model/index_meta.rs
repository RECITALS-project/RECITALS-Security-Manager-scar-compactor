use std::collections::HashMap;

use chrono::{DateTime, Utc};

/// Metadata for an index stored in Redis at `index_metadata:<host_id>:<index>`.
///
/// The collector reads these aggregate fields (`buckets`, `record_count`,
/// `size_in_bytes`) to serve `/schemas` without scanning every bucket hash.
/// The compactor must keep them in sync whenever it adds or removes buckets.
#[derive(Debug, Clone)]
pub struct IndexMeta {
    pub start_time: Option<DateTime<Utc>>,
    pub end_time: Option<DateTime<Utc>>,
    pub record_count: u64,
    pub size_in_bytes: u64,
    pub buckets: u64,
}

impl IndexMeta {
    /// Create an IndexMeta from a HashMap (as read from Redis HGETALL).
    /// Missing aggregate fields default to 0, matching the collector's
    /// `get_all_host_index_metadata` behaviour.
    pub fn from_map(map: &HashMap<String, String>) -> IndexMeta {
        let start_time = map
            .get("start_time")
            .and_then(|s| s.parse::<DateTime<Utc>>().ok());
        let end_time = map
            .get("end_time")
            .and_then(|s| s.parse::<DateTime<Utc>>().ok());
        let record_count = map
            .get("record_count")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let size_in_bytes = map
            .get("size_in_bytes")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let buckets = map
            .get("buckets")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        Self {
            start_time,
            end_time,
            record_count,
            size_in_bytes,
            buckets,
        }
    }

    pub(crate) fn to_vec(&self) -> [(String, String); 5] {
        [
            (
                "start_time".to_string(),
                self.start_time.map(|t| t.to_rfc3339()).unwrap_or_default(),
            ),
            (
                "end_time".to_string(),
                self.end_time.map(|t| t.to_rfc3339()).unwrap_or_default(),
            ),
            ("record_count".to_string(), self.record_count.to_string()),
            ("size_in_bytes".to_string(), self.size_in_bytes.to_string()),
            ("buckets".to_string(), self.buckets.to_string()),
        ]
    }
}
