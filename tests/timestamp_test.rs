use chrono::{DateTime, Datelike, Timelike, Utc};
use compactor::timestamp::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_timestamp() {
        let timestamp =
            extract_timestamp("20241201120000-20241201130000_bucket_001.parquet").unwrap();
        assert_eq!(timestamp.year(), 2024);
        assert_eq!(timestamp.month(), 12);
        assert_eq!(timestamp.day(), 1);
        assert_eq!(timestamp.hour(), 12);
        assert_eq!(timestamp.minute(), 0);
        assert_eq!(timestamp.second(), 0);
    }

    #[test]
    fn test_format_date_key() {
        let dt = DateTime::parse_from_rfc3339("2024-12-01T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(format_date_key(&dt, "%Y%m%d"), "20241201");
    }

    #[test]
    fn test_format_date_key_custom_formats() {
        let dt = DateTime::parse_from_rfc3339("2024-12-01T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);

        // Test different formats
        assert_eq!(format_date_key(&dt, "%Y-%m-%d"), "2024-12-01");
        assert_eq!(format_date_key(&dt, "%Y%m"), "202412");
        assert_eq!(format_date_key(&dt, "%Y"), "2024");
        assert_eq!(format_date_key(&dt, "%Y%m%d_%H"), "20241201_12");
    }

    #[test]
    fn test_extract_timestamp_edge_cases() {
        // Test different valid timestamps
        let timestamp =
            extract_timestamp("20230315093045-20230315094045_bucket_002.parquet").unwrap();
        assert_eq!(timestamp.year(), 2023);
        assert_eq!(timestamp.month(), 3);
        assert_eq!(timestamp.day(), 15);
        assert_eq!(timestamp.hour(), 9);
        assert_eq!(timestamp.minute(), 30);
        assert_eq!(timestamp.second(), 45);

        // Test leap year
        let timestamp =
            extract_timestamp("20240229120000-20240229130000_bucket_001.parquet").unwrap();
        assert_eq!(timestamp.year(), 2024);
        assert_eq!(timestamp.month(), 2);
        assert_eq!(timestamp.day(), 29);
    }

    #[test]
    fn test_extract_timestamp_invalid_cases() {
        // Invalid format - too short
        let result = extract_timestamp("2024120112-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid timestamp format"));

        // Invalid format - too long
        let result = extract_timestamp("202412011200001-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid timestamp format"));

        // Invalid month
        let result = extract_timestamp("20241301120000-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid date/time"));

        // Invalid day
        let result = extract_timestamp("20241232120000-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid date/time"));

        // Invalid hour
        let result = extract_timestamp("20241201250000-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid date/time"));

        // Invalid minute
        let result = extract_timestamp("20241201126000-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid date/time"));

        // Invalid second
        let result = extract_timestamp("20241201120060-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid date/time"));

        // No timestamp
        let result = extract_timestamp("bucket_001.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid timestamp format"));

        // Empty filename
        let result = extract_timestamp("");
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Invalid filename"));

        // Non-numeric timestamp
        let result = extract_timestamp("abcdefghijklmn-20241201130000_bucket_001.parquet");
        assert!(result.is_err());
    }

    #[test]
    fn test_extract_timestamp_without_extension() {
        let timestamp = extract_timestamp("20241201120000-20241201130000_bucket_001").unwrap();
        assert_eq!(timestamp.year(), 2024);
        assert_eq!(timestamp.month(), 12);
        assert_eq!(timestamp.day(), 1);
        assert_eq!(timestamp.hour(), 12);
        assert_eq!(timestamp.minute(), 0);
        assert_eq!(timestamp.second(), 0);
    }
}
