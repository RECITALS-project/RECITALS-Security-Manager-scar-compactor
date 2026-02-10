use std::collections::HashMap;

use chrono::{DateTime, Utc};

/// Information about a bucket file that will be stored in Redis
#[derive(Debug, Clone)]
pub struct IndexMeta {
    pub start_time: Option<DateTime<Utc>>,
    pub end_time: Option<DateTime<Utc>>,
}

impl IndexMeta {
    /// Create an IndexMeta from a HashMap
    pub fn from_map(map: &HashMap<String, String>) -> IndexMeta {
        let start_time = map
            .get("start_time")
            .and_then(|s| s.parse::<DateTime<Utc>>().ok());
        let end_time = map
            .get("end_time")
            .and_then(|s| s.parse::<DateTime<Utc>>().ok());
        Self {
            start_time,
            end_time,
        }
    }

    pub(crate) fn to_vec(&self) -> [(String, String); 2] {
        [
            (
                "start_time".to_string(),
                self.start_time.map(|t| t.to_rfc3339()).unwrap_or_default(),
            ),
            (
                "end_time".to_string(),
                self.end_time.map(|t| t.to_rfc3339()).unwrap_or_default(),
            ),
        ]
    }
}
