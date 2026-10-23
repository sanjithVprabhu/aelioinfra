use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{new_null_array, RecordBatch};
use arrow::datatypes::{Field, Schema};
use infra_model::STORAGE_SCHEMA;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::error::StoreError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaVersion {
    Missing,
    Invalid,
    Value(u16),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MigrationPlan {
    Current,
    Copy { added: Vec<String> },
    Rejected { reason: String },
}

pub struct ParquetInspection {
    pub schema: Schema,
    pub storage_schema: SchemaVersion,
}

pub fn inspect_parquet(path: &Path) -> Result<ParquetInspection, StoreError> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|err| StoreError::Corrupt(err.to_string()))?;
    let storage_schema = match builder.metadata().file_metadata().key_value_metadata() {
        Some(pairs) => match pairs.iter().find(|pair| pair.key == "aelio.storage_schema") {
            Some(pair) => match pair.value.as_deref() {
                Some(text) => match text.parse::<u16>() {
                    Ok(value) => SchemaVersion::Value(value),
                    Err(_) => SchemaVersion::Invalid,
                },
                None => SchemaVersion::Missing,
            },
            None => SchemaVersion::Missing,
        },
        None => SchemaVersion::Missing,
    };
    Ok(ParquetInspection {
        schema: builder.schema().as_ref().clone(),
        storage_schema,
    })
}

pub fn plan_schema(
    file_schema: &Schema,
    reader_schema: &Schema,
    file_version: &SchemaVersion,
    reader_version: u16,
) -> MigrationPlan {
    let version = match file_version {
        SchemaVersion::Missing => {
            return MigrationPlan::Rejected {
                reason: "storage schema metadata missing".into(),
            };
        }
        SchemaVersion::Invalid => {
            return MigrationPlan::Rejected {
                reason: "storage schema metadata invalid".into(),
            };
        }
        SchemaVersion::Value(value) => *value,
    };
    if version > reader_version {
        return MigrationPlan::Rejected {
            reason: format!("newer storage schema {version}"),
        };
    }
    let mut added = Vec::new();
    for field in reader_schema.fields() {
        match file_schema.field_with_name(field.name()) {
            Ok(file_field) => {
                if let Some(reason) = type_conflict(field.name(), file_field, field) {
                    return MigrationPlan::Rejected { reason };
                }
            }
            Err(_) if field.is_nullable() && version < reader_version => {
                added.push(field.name().clone());
            }
            Err(_) => {
                return MigrationPlan::Rejected {
                    reason: format!("required column missing {}", field.name()),
                };
            }
        }
    }
    for field in file_schema.fields() {
        if reader_schema.field_with_name(field.name()).is_err() {
            return MigrationPlan::Rejected {
                reason: format!("unknown column {}", field.name()),
            };
        }
    }
    if version == reader_version && !added.is_empty() {
        return MigrationPlan::Rejected {
            reason: "storage schema shape does not match".into(),
        };
    }
    if added.is_empty() {
        MigrationPlan::Current
    } else {
        MigrationPlan::Copy { added }
    }
}

fn type_conflict(name: &str, file_field: &Field, reader_field: &Field) -> Option<String> {
    if file_field.data_type() != reader_field.data_type() {
        return Some(format!("incompatible type {name}"));
    }
    if file_field.is_nullable() && !reader_field.is_nullable() {
        return Some(format!("nullable column cannot fill required {name}"));
    }
    None
}

pub fn project_batch(batch: &RecordBatch, reader_schema: &Schema) -> Result<RecordBatch, StoreError> {
    let mut columns = Vec::with_capacity(reader_schema.fields().len());
    for field in reader_schema.fields() {
        match batch.schema().index_of(field.name()) {
            Ok(index) => {
                let column = batch.column(index);
                if column.data_type() != field.data_type() {
                    return Err(StoreError::Integrity(format!(
                        "incompatible type {}",
                        field.name()
                    )));
                }
                columns.push(column.clone());
            }
            Err(_) if field.is_nullable() => {
                columns.push(new_null_array(field.data_type(), batch.num_rows()));
            }
            Err(_) => {
                return Err(StoreError::Integrity(format!(
                    "required column missing {}",
                    field.name()
                )));
            }
        }
    }
    RecordBatch::try_new(Arc::new(reader_schema.clone()), columns)
        .map_err(|err| StoreError::Integrity(err.to_string()))
}

pub fn note_quarantine(root: &Path, name: &str, reason: &str) -> Result<(), StoreError> {
    let path = root.join("quarantine").join(name);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let staging = path.with_extension("tmp");
    std::fs::write(&staging, reason)?;
    let file = File::options().write(true).open(&staging)?;
    file.sync_all()?;
    std::fs::rename(&staging, &path)?;
    Ok(())
}

pub fn clear_quarantine(root: &Path, name: &str) -> Result<(), StoreError> {
    let path = root.join("quarantine").join(name);
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

pub fn quarantine_name(object_key: &str) -> String {
    Path::new(object_key)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("unknown")
        .to_string()
}

pub fn reader_version() -> u16 {
    STORAGE_SCHEMA
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::DataType;

    fn schema(fields: Vec<Field>) -> Schema {
        Schema::new(fields)
    }

    #[test]
    fn an_older_file_copies_only_nullable_additions() {
        let reader = schema(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, true),
        ]);
        let file = schema(vec![Field::new("id", DataType::Utf8, false)]);
        let plan = plan_schema(&file, &reader, &SchemaVersion::Value(0), 1);
        assert_eq!(
            plan,
            MigrationPlan::Copy {
                added: vec!["note".into()]
            }
        );
        let source = RecordBatch::try_new(
            Arc::new(file.clone()),
            vec![Arc::new(StringArray::from(vec!["a"]))],
        )
        .unwrap();
        let projected = project_batch(&source, &reader).unwrap();
        assert_eq!(source.num_columns(), 1);
        assert!(projected.column(1).is_null(0));
        assert_eq!(
            plan_schema(
                &schema(vec![Field::new("id", DataType::Int64, false)]),
                &reader,
                &SchemaVersion::Value(0),
                1
            ),
            MigrationPlan::Rejected {
                reason: "incompatible type id".into()
            }
        );
        assert_eq!(
            plan_schema(&file, &reader, &SchemaVersion::Value(2), 1),
            MigrationPlan::Rejected {
                reason: "newer storage schema 2".into()
            }
        );
        assert_eq!(
            plan_schema(&file, &reader, &SchemaVersion::Value(1), 1),
            MigrationPlan::Rejected {
                reason: "required column missing note".into()
            }
        );
    }
}
