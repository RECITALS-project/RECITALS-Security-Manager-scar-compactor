use anyhow::Result;
use arrow::array::{Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use compactor::parquet_utils::*;
use std::sync::Arc;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_can_promote_types() {
        // Same types
        assert!(can_promote_types(&DataType::Int32, &DataType::Int32));

        // Numeric promotions
        assert!(can_promote_types(&DataType::Int8, &DataType::Int16));
        assert!(can_promote_types(&DataType::Int32, &DataType::Float64));
        assert!(can_promote_types(&DataType::UInt32, &DataType::Float64));

        // String types
        assert!(can_promote_types(&DataType::Utf8, &DataType::LargeUtf8));

        // Fallback - everything can be converted to string
        assert!(can_promote_types(
            &DataType::Boolean,
            &DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None)
        ));
    }

    #[test]
    fn test_promote_types() {
        // Same types
        assert_eq!(
            promote_types(&DataType::Int32, &DataType::Int32),
            DataType::Int32
        );

        // Numeric promotions
        assert_eq!(
            promote_types(&DataType::Int8, &DataType::Int16),
            DataType::Int16
        );
        assert_eq!(
            promote_types(&DataType::Int32, &DataType::Int64),
            DataType::Int64
        );
        assert_eq!(
            promote_types(&DataType::Int32, &DataType::Float64),
            DataType::Float64
        );
        assert_eq!(
            promote_types(&DataType::Float32, &DataType::Float64),
            DataType::Float64
        );

        // String promotions
        assert_eq!(
            promote_types(&DataType::Utf8, &DataType::LargeUtf8),
            DataType::LargeUtf8
        );

        // Fallback to Utf8
        assert_eq!(
            promote_types(&DataType::Boolean, &DataType::Date32),
            DataType::Utf8
        );
    }

    #[test]
    fn test_schemas_compatible() {
        let schema1 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ]);

        let schema2 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ]);

        let schema3 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int64, false)), // Different type
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ]);

        assert!(schemas_compatible(&schema1, &schema2));
        assert!(!schemas_compatible(&schema1, &schema3));
    }

    #[test]
    fn test_merge_schemas() -> Result<()> {
        let schema1 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ]);

        let schema2 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int64, false)), // Promotable type
            Arc::new(Field::new("age", DataType::Int32, true)), // New field
        ]);

        let merged = merge_schemas(&schema1, &schema2)?;

        // Should have 3 fields
        assert_eq!(merged.fields().len(), 3);

        // id should be promoted to Int64
        let id_field = merged.column_with_name("id").unwrap();
        assert_eq!(merged.field(id_field.0).data_type(), &DataType::Int64);

        // name should remain Utf8
        let name_field = merged.column_with_name("name").unwrap();
        assert_eq!(merged.field(name_field.0).data_type(), &DataType::Utf8);

        // age should be added as nullable
        let age_field = merged.column_with_name("age").unwrap();
        assert_eq!(merged.field(age_field.0).data_type(), &DataType::Int32);
        assert!(merged.field(age_field.0).is_nullable());

        Ok(())
    }

    #[test]
    fn test_align_record_batch_to_schema() -> Result<()> {
        // Create a record batch with some fields
        let batch_schema = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ]);

        let id_array = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let name_array = Arc::new(StringArray::from(vec!["Alice", "Bob", "Charlie"]));

        let batch = RecordBatch::try_new(Arc::new(batch_schema), vec![id_array, name_array])?;

        // Create target schema with additional field
        let target_schema = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
            Arc::new(Field::new("age", DataType::Int32, true)), // New field
        ]);

        let aligned = align_record_batch_to_schema(&batch, &target_schema)?;

        // Should have 3 columns now
        assert_eq!(aligned.num_columns(), 3);
        assert_eq!(aligned.num_rows(), 3);

        // Age column should be all nulls
        let age_column = aligned.column(2);
        assert_eq!(age_column.null_count(), 3);

        Ok(())
    }

    #[test]
    fn test_merge_schemas_incompatible_types() -> Result<()> {
        let schema1 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("flag", DataType::Boolean, false)),
        ]);

        let schema2 = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Utf8, false)), // Incompatible with Int32
            Arc::new(Field::new("flag", DataType::Date32, false)), // Incompatible with Boolean
        ]);

        let merged = merge_schemas(&schema1, &schema2)?;

        // Both fields should be converted to Utf8 due to incompatibility
        let id_field = merged.column_with_name("id").unwrap();
        assert_eq!(merged.field(id_field.0).data_type(), &DataType::Utf8);

        let flag_field = merged.column_with_name("flag").unwrap();
        assert_eq!(merged.field(flag_field.0).data_type(), &DataType::Utf8);

        Ok(())
    }

    #[test]
    fn test_align_record_batch_missing_fields() -> Result<()> {
        // Create target schema with more fields than batch has
        let target_schema = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
            Arc::new(Field::new("score", DataType::Float64, true)),
            Arc::new(Field::new("active", DataType::Boolean, true)),
        ]);

        // Create batch with only some fields
        let batch_schema = Schema::new(vec![
            Arc::new(Field::new("id", DataType::Int32, false)),
            Arc::new(Field::new("name", DataType::Utf8, true)),
        ]);

        let id_array = Arc::new(Int32Array::from(vec![1, 2]));
        let name_array = Arc::new(StringArray::from(vec!["Alice", "Bob"]));

        let batch = RecordBatch::try_new(Arc::new(batch_schema), vec![id_array, name_array])?;

        let aligned = align_record_batch_to_schema(&batch, &target_schema)?;

        // Should have all target fields
        assert_eq!(aligned.num_columns(), 4);
        assert_eq!(aligned.num_rows(), 2);

        // Missing fields should be null arrays
        let score_column = aligned.column(2);
        assert_eq!(score_column.null_count(), 2);

        let active_column = aligned.column(3);
        assert_eq!(active_column.null_count(), 2);

        Ok(())
    }
}
