use crate::error::DeltaQuadsStorageError;
use crate::log::{COL_OPERATION, DeltaStorageLogOperation};
use deltalake::kernel::Add;
use deltalake::protocol::ColumnValueStat;

/// Marks a Parquet file in the operations log that is associated with a table version.
pub struct OperationLogFile {
    version: u64,
    file: Add,
}

impl OperationLogFile {
    /// Creates a new [`OperationLogFile`]
    pub fn new(version: u64, file: Add) -> Self {
        Self { version, file }
    }

    /// Returns the version that this file belongs to.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Returns a reference to the underlying Delta Lake file.
    pub fn inner(&self) -> &Add {
        &self.file
    }

    /// Returns whether this file only contains [`DeltaStorageLogOperation::InsertQuad`] operations.
    ///
    /// Returns [`None`], if this cannot be determined (e.g., missing statistics) or an error if the
    /// statistics are invalid.
    pub fn only_contains_quad_insertions(
        &self,
    ) -> Result<Option<bool>, DeltaQuadsStorageError> {
        let parsed_stats = self.file.get_stats().map_err(|e| {
            DeltaQuadsStorageError::Other(format!("Failed to parse stats: {e}"))
        })?;

        if let Some(stats) = parsed_stats {
            if stats.num_records == 0 {
                return Ok(None);
            }

            let min_op = stats.min_values.get(COL_OPERATION);
            let max_op = stats.max_values.get(COL_OPERATION);

            match (min_op, max_op) {
                (Some(min), Some(max)) => {
                    let insertion = DeltaStorageLogOperation::InsertQuad;
                    Ok(Some(
                        parse_operation(min)? == insertion
                            && parse_operation(max)? == insertion,
                    ))
                }
                _ => Ok(None),
            }
        } else {
            Ok(None)
        }
    }
}

/// Parses the minimum or maximum of the operation column.
fn parse_operation(
    stat: &ColumnValueStat,
) -> Result<DeltaStorageLogOperation, DeltaQuadsStorageError> {
    let value = stat
        .as_value()
        .and_then(|value| i8::try_from(value.as_i64()?).ok())
        .ok_or_else(|| {
            DeltaQuadsStorageError::Corruption(format!(
                "Invalid statistics for the operations in the log: {stat:?}"
            ))
        })?;
    DeltaStorageLogOperation::try_from_stored(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_files_with_only_insertions() {
        assert_eq!(
            only_contains_quad_insertions("21", "21").unwrap(),
            Some(true)
        );
        assert_eq!(
            only_contains_quad_insertions("20", "21").unwrap(),
            Some(false)
        );
    }

    #[test]
    fn rejects_invalid_operations() {
        for operation in ["99", "1000", "\"insert\""] {
            let error = only_contains_quad_insertions(operation, "21").unwrap_err();
            assert!(matches!(error, DeltaQuadsStorageError::Corruption(_)));
        }
    }

    /// Checks a file with the given minimum and maximum (as JSON) of the operation column.
    fn only_contains_quad_insertions(
        min: &str,
        max: &str,
    ) -> Result<Option<bool>, DeltaQuadsStorageError> {
        let stats = format!(
            r#"{{
                "numRecords": 2,
                "minValues": {{"operation": {min}}},
                "maxValues": {{"operation": {max}}},
                "nullCount": {{"operation": 0}}
            }}"#
        );
        let file = Add {
            stats: Some(stats),
            ..Add::default()
        };
        OperationLogFile::new(1, file).only_contains_quad_insertions()
    }
}
