use anyhow::Result;
use arrow::array::{ArrayRef, RecordBatchReader};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReader, ArrowWriter};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Arc;
use tracing::{debug, info, warn};
// Casting support for aligning arrays to target schema types
use arrow_cast::cast::cast as arrow_cast;

#[derive(Debug, Clone)]
pub struct ParquetFileInfo {
    #[allow(dead_code)]
    pub file: String,
    pub rows: usize,
    pub size: u64,
    pub raw_size: u64,
    pub cpu_usage: f64,
    pub last_event_reception_time: Option<DateTime<Utc>>,
}

pub fn get_parquet_file_info(validated_file: &str) -> Result<ParquetFileInfo> {
    let path = Path::new(validated_file);

    if !path.exists() {
        return Err(anyhow::anyhow!("File does not exist: {}", validated_file));
    }

    // Get file size on disk (in Bytes)
    let file_size = std::fs::metadata(path)?.len();

    // Read the Parquet file metadata
    let file = File::open(path)?;
    let reader = SerializedFileReader::new(file)?;
    let metadata = reader.metadata();
    let num_records = metadata.file_metadata().num_rows() as usize;

    // Get uncompressed size (in Bytes) and other metadata
    let (uncompressed_size, cpu_usage, last_event_reception_time) =
        if let Some(kv_metadata) = metadata.file_metadata().key_value_metadata() {
            let mut table_bytes_found = false;
            let mut size = 0u64;
            let mut cpu = 0.0;
            let mut last_event = None;

            for kv in kv_metadata {
                if kv.key == "table_bytes" {
                    table_bytes_found = true;
                    if let Some(value) = &kv.value {
                        if let Ok(parsed_size) = value.parse::<u64>() {
                            size = parsed_size;
                        } else {
                            info!(
                                "Invalid 'table_bytes' metadata found in {} - will estimate size",
                                validated_file
                            );
                            // We can't easily call get_parquet_file_size here because of the ? operator and return type mismatch if we were inside a closure,
                            // but we are in a loop. We'll handle the fallback after the loop if needed, or just do it here.
                            // Since get_parquet_file_size returns Result, we can use it.
                            if let Ok(s) = get_parquet_file_size(validated_file) {
                                size = s;
                            }
                        }
                    }
                } else if kv.key == "cpu_usage" {
                    if let Some(value) = &kv.value {
                        if let Ok(parsed_cpu) = value.parse::<f64>() {
                            cpu = parsed_cpu;
                        }
                    }
                } else if kv.key == "last_event_reception_time" {
                    if let Some(value) = &kv.value {
                        // Try parsing as RFC3339 first
                        if let Ok(parsed_time) = DateTime::parse_from_rfc3339(value) {
                            last_event = Some(parsed_time.with_timezone(&Utc));
                        }
                    }
                }
            }

            if !table_bytes_found {
                info!(
                    "No 'table_bytes' metadata found in {} - estimated size",
                    validated_file
                );
                size = get_parquet_file_size(validated_file)?;
            }
            (size, cpu, last_event)
        } else {
            info!(
                "No metadata found for Parquet file: {} - estimated size",
                validated_file
            );
            (get_parquet_file_size(validated_file)?, 0.0, None)
        };

    Ok(ParquetFileInfo {
        file: validated_file.to_string(),
        rows: num_records,
        size: file_size,
        raw_size: uncompressed_size,
        cpu_usage,
        last_event_reception_time,
    })
}

/// Estimates the average row size in bytes based on the schema
fn estimate_actual_row_size_from_files(validated_files: &[String]) -> Result<usize> {
    // Sample data from the first few files to get a real average row size
    let sample_files = validated_files.iter().take(3); // Sample up to 3 files
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;

    for validated_file in sample_files {
        match get_parquet_file_info(validated_file) {
            Ok(info) => {
                total_bytes += info.raw_size;
                total_rows += info.rows as u64;
            }
            Err(e) => {
                warn!("Failed to get file info for {}: {}", validated_file, e);
                continue;
            }
        }
    }

    if total_rows > 0 {
        let avg_row_size = (total_bytes / total_rows) as usize;
        info!(
            "Estimated row size from actual data: {} bytes per row (sampled {} rows from {} files)",
            avg_row_size,
            total_rows,
            validated_files.len().min(3)
        );
        Ok(avg_row_size.max(1))
    } else {
        warn!("Could not sample data from input files, using default row size estimate");
        Ok(100) // Conservative default
    }
}

pub fn get_parquet_file_size(validated_file: &str) -> Result<u64> {
    let file = File::open(validated_file)?;
    let reader = SerializedFileReader::new(file)?;
    let metadata = reader.metadata();

    // First try to get the table_bytes from metadata
    if let Some(kv_metadata) = metadata.file_metadata().key_value_metadata() {
        for kv in kv_metadata {
            if kv.key == "table_bytes" {
                if let Some(value) = &kv.value {
                    if let Ok(size) = value.parse::<u64>() {
                        return Ok(size);
                    }
                }
            }
        }
    }

    // If table_bytes isn't present, prefer Parquet column chunk uncompressed sizes
    let mut uncompressed_total = 0u64;
    for row_group in metadata.row_groups() {
        for column in row_group.columns() {
            let size = column.uncompressed_size();
            if size > 0 {
                uncompressed_total = uncompressed_total.saturating_add(size as u64);
            }
        }
    }
    if uncompressed_total > 0 {
        debug!(
            "Calculated uncompressed size from column metadata for {}: {} bytes",
            validated_file, uncompressed_total
        );
        return Ok(uncompressed_total);
    }

    // If metadata doesn't include uncompressed sizes, estimate the table size
    let num_rows = metadata.file_metadata().num_rows();
    if num_rows == 0 {
        debug!(
            "Parquet file {} has no rows, returning size 0.",
            validated_file
        );
        return Ok(0);
    }

    let schema = metadata.file_metadata().schema_descr();
    let mut estimated_bytes = 0u64;

    for column in schema.columns() {
        let physical_type = column.physical_type();

        // Estimate bytes per value based on physical type
        let bytes_per_value = match physical_type {
            parquet::basic::Type::INT64 => 8,
            parquet::basic::Type::INT32 => 4,
            parquet::basic::Type::DOUBLE => 8,
            parquet::basic::Type::FLOAT => 4,
            parquet::basic::Type::BYTE_ARRAY => 8, // rough estimate for strings
            parquet::basic::Type::BOOLEAN => 1,    // simplified, actually 1 bit per value
            parquet::basic::Type::FIXED_LEN_BYTE_ARRAY => column.type_length() as u64,
            parquet::basic::Type::INT96 => 12, // timestamp
        };

        estimated_bytes += num_rows as u64 * bytes_per_value;
    }

    debug!(
        "Estimated uncompressed size for {} based on schema: {} bytes",
        validated_file, estimated_bytes
    );
    Ok(estimated_bytes)
}

/// Read Parquet file schema and return a simple map of column name -> physical type string
pub fn read_parquet_schema_map(validated_file: &str) -> Result<HashMap<String, String>> {
    // Use the Arrow schema (logical types) like PyArrow's `pf.schema_arrow`
    let file = File::open(validated_file)?;
    let arrow_reader = ParquetRecordBatchReader::try_new(file, 1)?;
    let schema = arrow_reader.schema();

    let mut map = HashMap::new();
    for field in schema.fields() {
        let name = field.name().to_string();
        // Prefer a human-friendly string representation of the Arrow DataType
        let typ = field.data_type().to_string();
        map.insert(name, typ);
    }
    Ok(map)
}

pub async fn merge_parquet_files(
    input_files: &[String],
    output_file: &str,
    read_batch_size: usize,
    write_batch_size: usize,
    row_group_size: Option<usize>,
    metadata_stats: &ParquetFileInfo,
) -> Result<()> {
    // Files are already validated by the caller (launch_compaction_process).
    let mut validated_files: Vec<String> = Vec::new();
    for validated_file in input_files {
        validated_files.push(validated_file.clone());
    }
    let validated_output_file = output_file.to_string();

    if validated_files.is_empty() {
        return Err(anyhow::anyhow!("No input files provided"));
    }

    info!(
        "Merging {} files into {}",
        validated_files.len(),
        validated_output_file
    );

    // Read the first file to get initial schema
    let first_file = File::open(&validated_files[0])?;
    let arrow_reader = ParquetRecordBatchReader::try_new(first_file, read_batch_size)?;
    let mut merged_schema = arrow_reader.schema().as_ref().clone();

    // First pass: merge all schemas to determine the final schema
    for validated_file in validated_files.iter().skip(1) {
        let file = File::open(validated_file)?;
        let arrow_reader = ParquetRecordBatchReader::try_new(file, read_batch_size)?;
        let file_schema = arrow_reader.schema();

        if !schemas_compatible(&merged_schema, &file_schema) {
            info!("Merging schema from file: {}", validated_file);
            merged_schema = merge_schemas(&merged_schema, &file_schema)?;
        }
    }

    info!(
        "Final merged schema has {} fields:",
        merged_schema.fields().len()
    );
    for (index, field) in merged_schema.fields().iter().enumerate() {
        info!(
            "  {:>6}: {} - {:?} (nullable: {})",
            index,
            field.name(),
            field.data_type(),
            field.is_nullable()
        );
    }

    // Create output file
    let output_path = Path::new(&validated_output_file);
    if let Some(parent) = output_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let output_file_handle = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(output_path)?;

    // Create writer properties with the specified batch size and add initial metadata
    let mut metadata = vec![
        KeyValue {
            key: "table_bytes".to_string(),
            value: Some(metadata_stats.raw_size.to_string()),
        },
        KeyValue {
            key: "cpu_usage".to_string(),
            value: Some(metadata_stats.cpu_usage.to_string()),
        },
    ];

    if let Some(t) = metadata_stats.last_event_reception_time {
        metadata.push(KeyValue {
            key: "last_event_reception_time".to_string(),
            value: Some(t.to_rfc3339()),
        });
    }

    let target_row_group_size = 256 * 1024 * 1024; // 256 MB

    let row_group_size_bytes = row_group_size.unwrap_or(target_row_group_size);

    // Estimate average row size from actual data in the input files
    let estimated_uncompressed_row_size = estimate_actual_row_size_from_files(&validated_files)?;

    // Account for SNAPPY compression - empirically tuned based on observed results
    // Previous tests: 10x ratio got us ~128MB, so we need ~20x to get 256MB
    let compression_ratio = 20;
    let target_uncompressed_bytes_per_group = row_group_size_bytes * compression_ratio;

    let target_rows_per_group = if estimated_uncompressed_row_size > 0 {
        (target_uncompressed_bytes_per_group / estimated_uncompressed_row_size).max(1)
    } else {
        64000 // Conservative default
    };

    info!("Configuring parquet writer with {}MB row groups (estimated {} bytes per row uncompressed, {}x compression, {} rows per group)", 
          row_group_size_bytes / (1024 * 1024), estimated_uncompressed_row_size, compression_ratio, target_rows_per_group);

    let writer_props = WriterProperties::builder()
        .set_write_batch_size(write_batch_size)
        .set_max_row_group_row_count(Some(target_rows_per_group)) // Row group size in NUMBER OF ROWS
        .set_compression(parquet::basic::Compression::SNAPPY)
        .set_key_value_metadata(Some(metadata))
        .build();

    let mut writer = ArrowWriter::try_new(
        output_file_handle,
        Arc::new(merged_schema.clone()),
        Some(writer_props),
    )?;

    // Buffer to accumulate batches before writing
    let mut batch_buffer: Vec<RecordBatch> = Vec::new();
    let mut buffer_rows = 0;
    let target_buffer_rows = target_rows_per_group.min(write_batch_size.saturating_mul(4));

    // Second pass: process all files with the merged schema
    for (i, validated_file) in validated_files.iter().enumerate() {
        debug!(
            "Processing file {}/{}: {}",
            i + 1,
            validated_files.len(),
            validated_file
        );

        let file = File::open(validated_file)?;
        let arrow_reader = ParquetRecordBatchReader::try_new(file, read_batch_size)?;

        // Read and write record batches, aligning them to the merged schema
        for batch_result in arrow_reader {
            let batch = batch_result?;
            let aligned_batch = if schemas_compatible(batch.schema().as_ref(), &merged_schema) {
                batch
            } else {
                match align_record_batch_to_schema(&batch, &merged_schema) {
                    std::result::Result::Ok(aligned) => aligned,
                    std::result::Result::Err(e) => {
                        // Clean up partially written file and abort
                        drop(writer); // Close the writer first
                        if let Err(cleanup_err) = std::fs::remove_file(output_path) {
                            warn!(
                                "Failed to clean up partially written file {}: {}",
                                validated_output_file, cleanup_err
                            );
                        }
                        return Err(e);
                    }
                }
            };

            // Add to buffer
            buffer_rows += aligned_batch.num_rows();
            batch_buffer.push(aligned_batch);

            // Write when buffer reaches target size
            if buffer_rows >= target_buffer_rows {
                let combined_batch =
                    concat_batches(&Arc::new(merged_schema.clone()), &batch_buffer)?;
                writer.write(&combined_batch)?;
                batch_buffer.clear();
                buffer_rows = 0;
            }
        }

        // Force a yield to allow other tasks to run and potentially trigger cleanup
        if i % 10 == 0 {
            // Every 10 files, give runtime a chance to cleanup
            tokio::task::yield_now().await;
        }
    }

    // Write any remaining batches in the buffer
    if !batch_buffer.is_empty() {
        let combined_batch = concat_batches(&Arc::new(merged_schema.clone()), &batch_buffer)?;
        writer.write(&combined_batch)?;
    }

    // Finalize the writer
    let writer_metadata = writer.close()?;

    // Log actual row group information for debugging
    let actual_row_groups = writer_metadata.num_row_groups();
    let total_rows = writer_metadata.file_metadata().num_rows();
    if actual_row_groups > 0 {
        let avg_rows_per_rg = total_rows / actual_row_groups as i64;
        info!("Created {} row groups with {} total rows (avg {} rows per RG, target was {} rows per RG)", 
              actual_row_groups, total_rows, avg_rows_per_rg, target_rows_per_group);
    }

    info!(
        "Successfully merged {} files into {}",
        validated_files.len(),
        validated_output_file
    );

    Ok(())
}

pub fn schemas_compatible(schema1: &Schema, schema2: &Schema) -> bool {
    // Simple schema compatibility check - in a real implementation,
    // you might want more sophisticated schema merging
    schema1.fields().len() == schema2.fields().len()
        && schema1
            .fields()
            .iter()
            .zip(schema2.fields().iter())
            .all(|(f1, f2)| f1.name() == f2.name() && f1.data_type() == f2.data_type())
}

/// Determines if two Arrow data types can be promoted to a common type
pub fn can_promote_types(type1: &DataType, type2: &DataType) -> bool {
    match (type1, type2) {
        // Same types are always compatible
        (a, b) if a == b => true,

        // Numeric type promotions
        (
            DataType::Int8,
            DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64,
        ) => true,
        (
            DataType::Int16,
            DataType::Int8
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64,
        ) => true,
        (
            DataType::Int32,
            DataType::Int8
            | DataType::Int16
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64,
        ) => true,
        (
            DataType::Int64,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Float64,
        ) => true,
        (
            DataType::Float32,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Float64,
        ) => true,
        (
            DataType::Float64,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32,
        ) => true,

        // Unsigned integer promotions
        (
            DataType::UInt8,
            DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64,
        ) => true,
        (
            DataType::UInt16,
            DataType::UInt8
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64,
        ) => true,
        (
            DataType::UInt32,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt64 | DataType::Float64,
        ) => true,
        (
            DataType::UInt64,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::Float64,
        ) => true,

        // String types
        (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => true,

        // Binary types
        (DataType::Binary, DataType::LargeBinary) | (DataType::LargeBinary, DataType::Binary) => {
            true
        }

        // List types (simplified - could be more sophisticated)
        (DataType::List(_), DataType::LargeList(_))
        | (DataType::LargeList(_), DataType::List(_)) => true,

        // Everything else can be converted to string as a fallback
        _ => true,
    }
}

/// Promotes two Arrow data types to their most general common type
pub fn promote_types(type1: &DataType, type2: &DataType) -> DataType {
    match (type1, type2) {
        // Same types
        (a, b) if a == b => a.clone(),

        // Numeric promotions - follow typical promotion rules
        (DataType::Int8, DataType::Int16) | (DataType::Int16, DataType::Int8) => DataType::Int16,
        (DataType::Int8, DataType::Int32) | (DataType::Int32, DataType::Int8) => DataType::Int32,
        (DataType::Int8, DataType::Int64) | (DataType::Int64, DataType::Int8) => DataType::Int64,
        (DataType::Int16, DataType::Int32) | (DataType::Int32, DataType::Int16) => DataType::Int32,
        (DataType::Int16, DataType::Int64) | (DataType::Int64, DataType::Int16) => DataType::Int64,
        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => DataType::Int64,

        // Integer to float promotions
        (DataType::Int8 | DataType::Int16, DataType::Float32)
        | (DataType::Float32, DataType::Int8 | DataType::Int16) => DataType::Float32,
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Float64)
        | (DataType::Float64, DataType::Int8 | DataType::Int16 | DataType::Int32) => {
            DataType::Float64
        }
        (DataType::Int64, DataType::Float32) | (DataType::Float32, DataType::Int64) => {
            DataType::Float64
        }
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            DataType::Float64
        }
        (DataType::Float32, DataType::Float64) | (DataType::Float64, DataType::Float32) => {
            DataType::Float64
        }

        // Unsigned integer promotions
        (DataType::UInt8, DataType::UInt16) | (DataType::UInt16, DataType::UInt8) => {
            DataType::UInt16
        }
        (DataType::UInt8, DataType::UInt32) | (DataType::UInt32, DataType::UInt8) => {
            DataType::UInt32
        }
        (DataType::UInt8, DataType::UInt64) | (DataType::UInt64, DataType::UInt8) => {
            DataType::UInt64
        }
        (DataType::UInt16, DataType::UInt32) | (DataType::UInt32, DataType::UInt16) => {
            DataType::UInt32
        }
        (DataType::UInt16, DataType::UInt64) | (DataType::UInt64, DataType::UInt16) => {
            DataType::UInt64
        }
        (DataType::UInt32, DataType::UInt64) | (DataType::UInt64, DataType::UInt32) => {
            DataType::UInt64
        }

        // Unsigned to float promotions
        (DataType::UInt8 | DataType::UInt16, DataType::Float32)
        | (DataType::Float32, DataType::UInt8 | DataType::UInt16) => DataType::Float32,
        (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, DataType::Float64)
        | (DataType::Float64, DataType::UInt8 | DataType::UInt16 | DataType::UInt32) => {
            DataType::Float64
        }
        (DataType::UInt64, DataType::Float32) | (DataType::Float32, DataType::UInt64) => {
            DataType::Float64
        }
        (DataType::UInt64, DataType::Float64) | (DataType::Float64, DataType::UInt64) => {
            DataType::Float64
        }

        // String type promotions
        (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => {
            DataType::LargeUtf8
        }

        // Binary type promotions
        (DataType::Binary, DataType::LargeBinary) | (DataType::LargeBinary, DataType::Binary) => {
            DataType::LargeBinary
        }

        // List type promotions (simplified)
        (DataType::List(field1), DataType::LargeList(field2))
        | (DataType::LargeList(field2), DataType::List(field1)) => {
            // Use the promoted inner type
            let promoted_inner = promote_types(field1.data_type(), field2.data_type());
            DataType::LargeList(Arc::new(Field::new("item", promoted_inner, true)))
        }

        // Fallback: convert incompatible types to string
        _ => {
            warn!(
                "Converting incompatible types {:?} and {:?} to Utf8",
                type1, type2
            );
            DataType::Utf8
        }
    }
}

pub fn merge_schemas(schema1: &Schema, schema2: &Schema) -> Result<Schema> {
    // Create a map of field names to fields from the first schema
    let mut fields_map: std::collections::HashMap<String, Arc<Field>> = schema1
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.clone()))
        .collect();

    // Add fields from the second schema that don't exist in the first
    for field in schema2.fields() {
        let field_name = field.name();
        if let Some(existing_field) = fields_map.get(field_name) {
            // Check if the field types are compatible and promote if needed
            if existing_field.data_type() != field.data_type() {
                if can_promote_types(existing_field.data_type(), field.data_type()) {
                    let promoted_type =
                        promote_types(existing_field.data_type(), field.data_type());
                    info!(
                        "Promoting field {} from {:?} and {:?} to {:?}",
                        field_name,
                        existing_field.data_type(),
                        field.data_type(),
                        promoted_type
                    );

                    // Create a new field with the promoted type, making it nullable since types differ
                    let promoted_field = Arc::new(Field::new(field_name, promoted_type, true));
                    fields_map.insert(field_name.clone(), promoted_field);
                } else {
                    warn!(
                        "Field {} has incompatible types: {:?} vs {:?}, converting to Utf8",
                        field_name,
                        existing_field.data_type(),
                        field.data_type()
                    );

                    // Fallback to string type for incompatible types
                    let string_field = Arc::new(Field::new(field_name, DataType::Utf8, true));
                    fields_map.insert(field_name.clone(), string_field);
                }
            }
        } else {
            // Add new field, making it nullable since it won't exist in all files
            let nullable_field = Arc::new(Field::new(field_name, field.data_type().clone(), true));
            fields_map.insert(field_name.clone(), nullable_field);
            info!("Adding new field {} to merged schema", field_name);
        }
    }

    // Create the merged schema
    let merged_fields: Vec<Arc<Field>> = fields_map.into_values().collect();
    Ok(Schema::new(merged_fields))
}

pub fn align_record_batch_to_schema(
    batch: &RecordBatch,
    target_schema: &Schema,
) -> Result<RecordBatch> {
    let mut columns = Vec::new();

    for target_field in target_schema.fields() {
        let field_name = target_field.name();

        if let Some(column_index) = batch.schema().column_with_name(field_name) {
            // Field exists in the batch
            let column = batch.column(column_index.0).clone();
            // If types differ, try to cast to the target type
            let aligned_col: ArrayRef = if column.data_type() != target_field.data_type() {
                match arrow_cast(&column, target_field.data_type()) {
                    Ok(casted) => casted,
                    Err(e) => {
                        warn!(
                            "Failed to cast column '{}' from {:?} to {:?}: {}. Filling with nulls.",
                            field_name,
                            column.data_type(),
                            target_field.data_type(),
                            e
                        );
                        arrow::array::new_null_array(target_field.data_type(), batch.num_rows())
                    }
                }
            } else {
                column
            };
            columns.push(aligned_col);
        } else {
            // Field doesn't exist in the batch, create a null array with the target type

            let null_array: ArrayRef = match target_field.data_type() {
                DataType::Utf8 => Arc::new(arrow::array::StringArray::new_null(batch.num_rows())),
                DataType::LargeUtf8 => {
                    Arc::new(arrow::array::LargeStringArray::new_null(batch.num_rows()))
                }
                DataType::Int32 => Arc::new(arrow::array::Int32Array::new_null(batch.num_rows())),
                DataType::Int64 => Arc::new(arrow::array::Int64Array::new_null(batch.num_rows())),
                DataType::Float32 => {
                    Arc::new(arrow::array::Float32Array::new_null(batch.num_rows()))
                }
                DataType::Float64 => {
                    Arc::new(arrow::array::Float64Array::new_null(batch.num_rows()))
                }
                DataType::Boolean => {
                    Arc::new(arrow::array::BooleanArray::new_null(batch.num_rows()))
                }
                DataType::Binary => Arc::new(arrow::array::BinaryArray::new_null(batch.num_rows())),
                DataType::LargeBinary => {
                    Arc::new(arrow::array::LargeBinaryArray::new_null(batch.num_rows()))
                }
                // For other types, fall back to creating a properly typed null array
                _ => arrow::array::new_null_array(target_field.data_type(), batch.num_rows()),
            };
            columns.push(null_array);
        }
    }

    RecordBatch::try_new(Arc::new(target_schema.clone()), columns)
        .map_err(|e| anyhow::anyhow!("Failed to create aligned record batch: {}", e))
}

pub fn move_to_broken(validated_file: &str) -> Result<()> {
    let path = Path::new(validated_file);
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("No parent directory"))?;
    let broken_dir = parent.join("broken");

    std::fs::create_dir_all(&broken_dir)?;

    let file_name = path
        .file_name()
        .ok_or_else(|| anyhow::anyhow!("No filename"))?;
    let broken_path = broken_dir.join(file_name);

    std::fs::rename(path, &broken_path)?;
    warn!("Moved {} to {:?}", validated_file, broken_path);

    Ok(())
}
