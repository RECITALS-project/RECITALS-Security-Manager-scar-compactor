use anyhow::Result;
use arrow::array::{Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use compactor::parquet_utils::*;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::fs::File;
use std::io::Write;
use std::sync::Arc;
use tempfile::{tempdir, NamedTempFile};

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    fn create_test_parquet_file(path: &str, num_rows: usize) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let id_array = Int32Array::from((0..num_rows as i32).collect::<Vec<i32>>());
        let name_array = StringArray::from(
            (0..num_rows)
                .map(|i| format!("name_{}", i))
                .collect::<Vec<String>>(),
        );

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(id_array), Arc::new(name_array)],
        )?;

        let file = File::create(path)?;
        let mut writer =
            ArrowWriter::try_new(file, schema, Some(WriterProperties::builder().build()))?;
        writer.write(&batch)?;
        writer.close()?;

        Ok(())
    }

    fn create_dummy_file_info() -> ParquetFileInfo {
        ParquetFileInfo {
            file: "dummy.parquet".to_string(),
            rows: 0,
            size: 0,
            raw_size: 0,
            cpu_usage: 0.0,
            last_event_reception_time: None,
        }
    }

    #[test]
    fn test_get_parquet_file_info_valid_file() {
        let temp_file = NamedTempFile::new().unwrap();
        let file_path = temp_file.path().to_str().unwrap();

        // Create a test parquet file with 100 rows
        create_test_parquet_file(file_path, 100).unwrap();

        let info = get_parquet_file_info(file_path).unwrap();

        assert_eq!(info.rows, 100);
        assert!(info.size > 0);
        assert!(info.raw_size > 0);
    }

    #[test]
    fn test_get_parquet_file_info_nonexistent_file() {
        let result = get_parquet_file_info("/nonexistent/file.parquet");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("File does not exist"));
    }

    #[test]
    fn test_get_parquet_file_info_invalid_file() {
        let mut temp_file = NamedTempFile::new().unwrap();
        temp_file.write_all(b"not a parquet file").unwrap();
        let file_path = temp_file.path().to_str().unwrap();

        let result = get_parquet_file_info(file_path);
        assert!(result.is_err());
    }

    #[test]
    fn test_get_parquet_file_size_valid_file() {
        let temp_file = NamedTempFile::new().unwrap();
        let file_path = temp_file.path().to_str().unwrap();

        create_test_parquet_file(file_path, 50).unwrap();

        let size = get_parquet_file_size(file_path).unwrap();
        assert!(size > 0);
    }

    #[test]
    fn test_get_parquet_file_size_nonexistent_file() {
        let result = get_parquet_file_size("/nonexistent/file.parquet");
        assert!(result.is_err());
    }

    #[test]
    fn test_move_to_broken() {
        let temp_dir = tempdir().unwrap();
        let temp_dir_path = temp_dir.path();

        // Create a test file
        let test_file_path = temp_dir_path.join("test.parquet");
        create_test_parquet_file(test_file_path.to_str().unwrap(), 10).unwrap();

        // Move to broken
        move_to_broken(test_file_path.to_str().unwrap()).unwrap();

        // Original file should no longer exist
        assert!(!test_file_path.exists());

        // Broken file should exist
        let broken_dir = temp_dir_path.join("broken");
        let broken_file = broken_dir.join("test.parquet");
        assert!(broken_file.exists());
    }

    #[test]
    fn test_move_to_broken_nonexistent_file() {
        let result = move_to_broken("/nonexistent/file.parquet");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_merge_parquet_files_valid_files() {
        let temp_dir = tempdir().unwrap();
        let temp_dir_path = temp_dir.path();

        // Create two test parquet files
        let file1_path = temp_dir_path.join("file1.parquet");
        let file2_path = temp_dir_path.join("file2.parquet");
        let output_path = temp_dir_path.join("merged.parquet");

        create_test_parquet_file(file1_path.to_str().unwrap(), 50).unwrap();
        create_test_parquet_file(file2_path.to_str().unwrap(), 30).unwrap();

        let input_files = vec![
            file1_path.to_str().unwrap().to_string(),
            file2_path.to_str().unwrap().to_string(),
        ];

        // Merge the files
        let dummy_info = create_dummy_file_info();
        merge_parquet_files(
            &input_files,
            output_path.to_str().unwrap(),
            1024,
            1024,
            Some(1024),
            &dummy_info,
        )
        .await
        .unwrap();

        // Check that output file exists and has correct number of rows
        assert!(output_path.exists());
        let merged_info = get_parquet_file_info(output_path.to_str().unwrap()).unwrap();
        assert_eq!(merged_info.rows, 80); // 50 + 30
    }

    #[tokio::test]
    async fn test_merge_parquet_files_single_file() {
        let temp_dir = tempdir().unwrap();
        let temp_dir_path = temp_dir.path();

        let file1_path = temp_dir_path.join("file1.parquet");
        let output_path = temp_dir_path.join("merged.parquet");

        create_test_parquet_file(file1_path.to_str().unwrap(), 25).unwrap();

        let input_files = vec![file1_path.to_str().unwrap().to_string()];
        let dummy_info = create_dummy_file_info();
        merge_parquet_files(
            &input_files,
            output_path.to_str().unwrap(),
            1024,
            1024,
            Some(1024),
            &dummy_info,
        )
        .await
        .unwrap();

        assert!(output_path.exists());
        assert!(output_path.exists());
        let merged_info = get_parquet_file_info(output_path.to_str().unwrap()).unwrap();
        assert_eq!(merged_info.rows, 25);
    }

    #[tokio::test]
    async fn test_merge_parquet_files_empty_input() {
        let temp_dir = tempdir().unwrap();
        let output_path = temp_dir.path().join("merged.parquet");

        let input_files: Vec<String> = vec![];

        let dummy_info = create_dummy_file_info();
        let result = merge_parquet_files(
            &input_files,
            output_path.to_str().unwrap(),
            1024,
            1024,
            Some(1024),
            &dummy_info,
        )
        .await;

        assert!(result.is_err());

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_merge_parquet_files_nonexistent_input() {
        let temp_dir = tempdir().unwrap();
        let output_path = temp_dir.path().join("merged.parquet");

        let input_files = vec!["/nonexistent/file.parquet".to_string()];

        let dummy_info = create_dummy_file_info();
        let result = merge_parquet_files(
            &input_files,
            output_path.to_str().unwrap(),
            1024,
            1024,
            Some(1024),
            &dummy_info,
        )
        .await;

        assert!(result.is_err());
    }

    #[test]
    fn test_parquet_file_info_clone() {
        let info = ParquetFileInfo {
            file: "test.parquet".to_string(),
            rows: 100,
            size: 1024,
            raw_size: 2048,
            cpu_usage: 0.34,
            last_event_reception_time: Some(
                chrono::Utc.with_ymd_and_hms(2024, 6, 1, 12, 0, 0).unwrap(),
            ),
        };

        let cloned_info = info.clone();
        assert_eq!(info.file, cloned_info.file);
        assert_eq!(info.rows, cloned_info.rows);
        assert_eq!(info.size, cloned_info.size);
        assert_eq!(info.raw_size, cloned_info.raw_size);
        assert_eq!(info.cpu_usage, cloned_info.cpu_usage);
        assert_eq!(
            info.last_event_reception_time,
            cloned_info.last_event_reception_time
        );
    }

    #[test]
    fn test_parquet_file_info_debug() {
        let info = ParquetFileInfo {
            file: "test.parquet".to_string(),
            rows: 100,
            size: 1024,
            raw_size: 2048,
            cpu_usage: 0.53,
            last_event_reception_time: Some(
                chrono::Utc.with_ymd_and_hms(2025, 5, 1, 12, 56, 0).unwrap(),
            ),
        };

        let debug_string = format!("{:?}", info);
        assert!(debug_string.contains("ParquetFileInfo"));
        assert!(debug_string.contains("test.parquet"));
        assert!(debug_string.contains("100"));
        assert!(debug_string.contains("1024"));
        assert!(debug_string.contains("2048"));
        assert!(debug_string.contains("0.53"));
        assert!(debug_string.contains("2025-05-01T12:56:00Z"));
    }

    #[test]
    fn test_type_promotion_numeric() {
        // Test integer promotions
        assert_eq!(
            promote_types(&DataType::Int8, &DataType::Int16),
            DataType::Int16
        );
        assert_eq!(
            promote_types(&DataType::Int16, &DataType::Int32),
            DataType::Int32
        );
        assert_eq!(
            promote_types(&DataType::Int32, &DataType::Int64),
            DataType::Int64
        );

        // Test integer to float promotions
        assert_eq!(
            promote_types(&DataType::Int8, &DataType::Float32),
            DataType::Float32
        );
        assert_eq!(
            promote_types(&DataType::Int32, &DataType::Float64),
            DataType::Float64
        );
        assert_eq!(
            promote_types(&DataType::Int64, &DataType::Float32),
            DataType::Float64
        );

        // Test float promotions
        assert_eq!(
            promote_types(&DataType::Float32, &DataType::Float64),
            DataType::Float64
        );
    }

    #[test]
    fn test_type_promotion_unsigned() {
        // Test unsigned integer promotions
        assert_eq!(
            promote_types(&DataType::UInt8, &DataType::UInt16),
            DataType::UInt16
        );
        assert_eq!(
            promote_types(&DataType::UInt16, &DataType::UInt32),
            DataType::UInt32
        );
        assert_eq!(
            promote_types(&DataType::UInt32, &DataType::UInt64),
            DataType::UInt64
        );

        // Test unsigned to float promotions
        assert_eq!(
            promote_types(&DataType::UInt16, &DataType::Float32),
            DataType::Float32
        );
        assert_eq!(
            promote_types(&DataType::UInt32, &DataType::Float64),
            DataType::Float64
        );
        assert_eq!(
            promote_types(&DataType::UInt64, &DataType::Float32),
            DataType::Float64
        );
    }

    #[test]
    fn test_type_promotion_strings() {
        // Test string type promotions
        assert_eq!(
            promote_types(&DataType::Utf8, &DataType::LargeUtf8),
            DataType::LargeUtf8
        );
        assert_eq!(
            promote_types(&DataType::LargeUtf8, &DataType::Utf8),
            DataType::LargeUtf8
        );
    }

    #[test]
    fn test_type_compatibility_check() {
        // Test compatible types
        assert!(can_promote_types(&DataType::Int8, &DataType::Int16));
        assert!(can_promote_types(&DataType::Float32, &DataType::Float64));
        assert!(can_promote_types(&DataType::Utf8, &DataType::LargeUtf8));

        // Test same types
        assert!(can_promote_types(&DataType::Int32, &DataType::Int32));
        assert!(can_promote_types(&DataType::Utf8, &DataType::Utf8));
    }

    #[test]
    fn test_type_promotion_fallback() {
        // Test incompatible types fall back to Utf8
        assert_eq!(
            promote_types(&DataType::Boolean, &DataType::Int32),
            DataType::Utf8
        );
        assert_eq!(
            promote_types(&DataType::Date32, &DataType::Float64),
            DataType::Utf8
        );
    }

    #[test]
    fn test_same_type_promotion() {
        // Test that same types return the same type
        assert_eq!(
            promote_types(&DataType::Int32, &DataType::Int32),
            DataType::Int32
        );
        assert_eq!(
            promote_types(&DataType::Float64, &DataType::Float64),
            DataType::Float64
        );
        assert_eq!(
            promote_types(&DataType::Utf8, &DataType::Utf8),
            DataType::Utf8
        );
    }

    #[test]
    fn test_schema_merging_with_type_promotion() {
        // Create first schema with int8 and float32 fields
        let field1 = Arc::new(Field::new("id", DataType::Int8, false));
        let field2 = Arc::new(Field::new("value", DataType::Float32, false));
        let schema1 = Schema::new(vec![field1, field2]);

        // Create second schema with int32 and float64 fields (should promote)
        let field3 = Arc::new(Field::new("id", DataType::Int32, false));
        let field4 = Arc::new(Field::new("value", DataType::Float64, false));
        let field5 = Arc::new(Field::new("name", DataType::Utf8, true)); // new field
        let schema2 = Schema::new(vec![field3, field4, field5]);

        let merged_schema = merge_schemas(&schema1, &schema2).unwrap();

        // Check that types were promoted correctly
        let id_field = merged_schema.field_with_name("id").unwrap();
        let value_field = merged_schema.field_with_name("value").unwrap();
        let name_field = merged_schema.field_with_name("name").unwrap();

        assert_eq!(id_field.data_type(), &DataType::Int32); // promoted from int8 to int32
        assert_eq!(value_field.data_type(), &DataType::Float64); // promoted from float32 to float64
        assert_eq!(name_field.data_type(), &DataType::Utf8); // new field added

        // All fields should be nullable after merging due to type differences/new fields
        assert!(id_field.is_nullable());
        assert!(value_field.is_nullable());
        assert!(name_field.is_nullable());
    }
}
