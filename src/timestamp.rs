use anyhow::Result;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use std::path::Path;

/// Parse a timestamp string with optional format
/// If format is None, tries common formats automatically
pub fn smart_strptime(timestamp_str: &str, format: Option<&str>) -> Result<DateTime<Utc>> {
    if let Some(fmt) = format {
        // Use specific format
        let naive_dt = NaiveDateTime::parse_from_str(timestamp_str, fmt).map_err(|e| {
            anyhow::anyhow!(
                "Failed to parse timestamp '{}' with format '{}': {}",
                timestamp_str,
                fmt,
                e
            )
        })?;
        Ok(DateTime::from_naive_utc_and_offset(naive_dt, Utc))
    } else {
        // Try common formats
        let formats = [
            "%Y%m%d%H%M%S",          // 20231001123456
            "%Y-%m-%d %H:%M:%S",     // 2023-10-01 12:34:56
            "%Y-%m-%dT%H:%M:%S",     // 2023-10-01T12:34:56
            "%Y-%m-%dT%H:%M:%SZ",    // 2023-10-01T12:34:56Z
            "%Y-%m-%dT%H:%M:%S%.f",  // 2023-10-01T12:34:56.123
            "%Y-%m-%dT%H:%M:%S%.fZ", // 2023-10-01T12:34:56.123Z
        ];

        for fmt in &formats {
            if let Ok(naive_dt) = NaiveDateTime::parse_from_str(timestamp_str, fmt) {
                return Ok(DateTime::from_naive_utc_and_offset(naive_dt, Utc));
            }
        }

        // Try parsing as RFC3339 (ISO 8601) directly
        if let Ok(dt) = DateTime::parse_from_rfc3339(timestamp_str) {
            return Ok(dt.with_timezone(&Utc));
        }

        Err(anyhow::anyhow!(
            "Failed to parse timestamp: {}",
            timestamp_str
        ))
    }
}

// Files are already validated by the caller.
pub fn extract_timestamp(validated_file: &str) -> Result<DateTime<Utc>> {
    let file_stem = Path::new(validated_file)
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow::anyhow!("Invalid filename: {}", validated_file))?;

    let timestamp_part = file_stem
        .split('-')
        .next()
        .ok_or_else(|| anyhow::anyhow!("No timestamp found in filename: {}", validated_file))?;

    // Parse YYYYMMDDHHMMSS format
    if timestamp_part.len() == 14 {
        let year: i32 = timestamp_part[0..4].parse()?;
        let month: u32 = timestamp_part[4..6].parse()?;
        let day: u32 = timestamp_part[6..8].parse()?;
        let hour: u32 = timestamp_part[8..10].parse()?;
        let minute: u32 = timestamp_part[10..12].parse()?;
        let second: u32 = timestamp_part[12..14].parse()?;

        let naive_dt = NaiveDate::from_ymd_opt(year, month, day)
            .and_then(|d| d.and_hms_opt(hour, minute, second))
            .ok_or_else(|| anyhow::anyhow!("Invalid date/time in filename: {}", validated_file))?;

        Ok(DateTime::from_naive_utc_and_offset(naive_dt, Utc))
    } else {
        Err(anyhow::anyhow!(
            "Invalid timestamp format in filename: {}",
            validated_file
        ))
    }
}

pub fn format_date_key(dt: &DateTime<Utc>, format: &str) -> String {
    dt.format(format).to_string()
}
