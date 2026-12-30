use crate::error::DeltaQuadsStorageError;
use datafusion::arrow::compute::SortOptions;
use deltalake::DeltaTable;
use deltalake::table::config::TablePropertiesExt;
use rdf_fusion_common::config::DeltaStorageOptions;

/// Delta table property storing the compaction-time deleted-row ratio threshold.
pub const PROP_COMPACTION_MAX_DELETED_ROWS_RATIO: &str =
    "rdf_fusion.compaction.maxDeletedRowsRatio";

/// Factor between consecutive auto-derived size tiers.
pub const DEFAULT_TIER_RATIO: u64 = 16;

/// Minimum upper bound for an auto-derived size tier (256 KiB).
pub const MIN_AUTO_TIER_SIZE: u64 = 256 * 1024;

/// Default fan-in threshold ($k$) before triggering a minor compaction in a tier.
pub const DEFAULT_MIN_FILES_PER_TIER: usize = 4;

/// Configuration for schema-agnostic sorted-table compaction.
#[derive(Debug, Clone, PartialEq)]
pub struct SortedCompactionConfig {
    /// Columns defining the lexicographical sort order of the table.
    ///
    /// Every column is ordered ascending with `nulls_first = true`.
    sort_columns: Vec<String>,
    /// Exponential size-tier upper bounds (in bytes) for minor compaction, always sorted and
    /// ending at `target_file_size`.
    size_tiers: Vec<u64>,
    /// Minimum number of files in a tier (fan-in $k$) required to trigger a minor compaction.
    min_files_per_tier: usize,
    /// Rollover threshold (in bytes) for major compaction and lower bound for top-tier files.
    target_file_size: u64,
    /// Deleted-row ratio threshold in `[0.0, 1.0]` at or above which a disjoint file with a
    /// deletion vector is rewritten during major compaction.
    max_deleted_rows_ratio: f64,
}

impl SortedCompactionConfig {
    /// Creates a new configuration for a table sorted by `sort_columns` with the given
    /// `target_file_size`.
    ///
    /// Derives exponential minor-compaction `size_tiers` from `target_file_size` by dividing by
    /// [`DEFAULT_TIER_RATIO`] down to [`MIN_AUTO_TIER_SIZE`] and uses
    /// [`DEFAULT_MIN_FILES_PER_TIER`].
    pub fn new(
        sort_columns: impl IntoIterator<Item = impl Into<String>>,
        target_file_size: u64,
    ) -> Result<Self, DeltaQuadsStorageError> {
        let sort_columns: Vec<String> =
            sort_columns.into_iter().map(Into::into).collect();
        if sort_columns.is_empty() {
            return Err(DeltaQuadsStorageError::InvalidArguments(
                "SortedCompactionConfig requires at least one sort column".to_string(),
            ));
        }
        if target_file_size == 0 {
            return Err(DeltaQuadsStorageError::InvalidArguments(
                "target_file_size must be greater than zero".to_string(),
            ));
        }

        Ok(Self {
            sort_columns,
            size_tiers: derive_size_tiers(target_file_size),
            min_files_per_tier: DEFAULT_MIN_FILES_PER_TIER,
            target_file_size,
            max_deleted_rows_ratio:
                DeltaStorageOptions::DEFAULT_COMPACTION_MAX_DELETED_ROWS_RATIO,
        })
    }

    /// Creates a new configuration using `table`'s `delta.targetFileSize` and
    /// [`PROP_COMPACTION_MAX_DELETED_ROWS_RATIO`] properties.
    pub fn for_table(
        table: &DeltaTable,
        sort_columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DeltaQuadsStorageError> {
        let snapshot = table.snapshot()?;
        let target_file_size = u64::from(snapshot.table_config().target_file_size());
        let mut config = Self::new(sort_columns, target_file_size)?;
        if let Some(raw) = snapshot
            .snapshot()
            .table_properties()
            .unknown_properties
            .get(PROP_COMPACTION_MAX_DELETED_ROWS_RATIO)
        {
            let ratio: f64 = raw.parse().map_err(|e| {
                DeltaQuadsStorageError::Corruption(format!(
                    "Invalid {PROP_COMPACTION_MAX_DELETED_ROWS_RATIO} property '{raw}': {e}"
                ))
            })?;
            config = config.with_max_deleted_rows_ratio(ratio)?;
        }
        Ok(config)
    }

    /// Overrides the derived size-tier upper bounds (in bytes).
    ///
    /// Bounds are sorted, deduplicated, clamped to `< target_file_size`, and terminated with
    /// `target_file_size`. Zero-byte bounds are rejected.
    pub fn with_size_tiers(
        mut self,
        mut size_tiers: Vec<u64>,
    ) -> Result<Self, DeltaQuadsStorageError> {
        if size_tiers.contains(&0) {
            return Err(DeltaQuadsStorageError::InvalidArguments(
                "Size tier bounds must be greater than zero".to_string(),
            ));
        }
        size_tiers.retain(|&b| b < self.target_file_size);
        size_tiers.push(self.target_file_size);
        size_tiers.sort_unstable();
        size_tiers.dedup();
        self.size_tiers = size_tiers;
        Ok(self)
    }

    /// Sets the fan-in threshold ($k$) for triggering a minor compaction in a tier.
    pub fn with_min_files_per_tier(
        mut self,
        min_files_per_tier: usize,
    ) -> Result<Self, DeltaQuadsStorageError> {
        if min_files_per_tier < 2 {
            return Err(DeltaQuadsStorageError::InvalidArguments(
                "min_files_per_tier must be at least 2".to_string(),
            ));
        }
        self.min_files_per_tier = min_files_per_tier;
        Ok(self)
    }

    /// Sets the deleted-row ratio threshold in `[0.0, 1.0]` at or above which a disjoint file
    /// with a deletion vector is rewritten during major compaction.
    pub fn with_max_deleted_rows_ratio(
        mut self,
        max_deleted_rows_ratio: f64,
    ) -> Result<Self, DeltaQuadsStorageError> {
        if !max_deleted_rows_ratio.is_finite()
            || !(0.0..=1.0).contains(&max_deleted_rows_ratio)
        {
            return Err(DeltaQuadsStorageError::InvalidArguments(format!(
                "max_deleted_rows_ratio must be in [0.0, 1.0], got {max_deleted_rows_ratio}"
            )));
        }
        self.max_deleted_rows_ratio = max_deleted_rows_ratio;
        Ok(self)
    }

    /// Returns the configured sort columns.
    pub fn sort_columns(&self) -> &[String] {
        &self.sort_columns
    }

    /// Returns the Arrow [`SortOptions`] used for every sort column (ascending, `nulls_first: true`).
    pub fn sort_options(&self) -> SortOptions {
        SortOptions {
            descending: false,
            nulls_first: true,
        }
    }

    /// Returns the upper bounds of all sub-target minor tiers, in ascending order ending with
    /// `target_file_size`.
    pub fn size_tiers(&self) -> &[u64] {
        &self.size_tiers
    }

    /// Returns the fan-in threshold ($k$) for minor compaction.
    pub fn min_files_per_tier(&self) -> usize {
        self.min_files_per_tier
    }

    /// Returns the target file size (in bytes).
    pub fn target_file_size(&self) -> u64 {
        self.target_file_size
    }

    /// Returns the compaction-time deleted-row ratio threshold in `[0.0, 1.0]`.
    pub fn max_deleted_rows_ratio(&self) -> f64 {
        self.max_deleted_rows_ratio
    }
}

/// Derives exponential minor-compaction tier upper bounds from `target_file_size`.
fn derive_size_tiers(target_file_size: u64) -> Vec<u64> {
    let mut bounds = vec![target_file_size];
    let mut current = target_file_size / DEFAULT_TIER_RATIO;
    while current >= MIN_AUTO_TIER_SIZE {
        bounds.push(current);
        current /= DEFAULT_TIER_RATIO;
    }
    bounds.reverse();
    bounds
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::test_utils::{GIB, KIB, MIB};

    #[test]
    fn config_derives_size_tiers_from_target_file_size() {
        let tiers_for = |target: u64| {
            SortedCompactionConfig::new(["k"], target)
                .unwrap()
                .size_tiers()
                .to_vec()
        };

        assert_eq!(tiers_for(64 * MIB), vec![256 * KIB, 4 * MIB, 64 * MIB]);
        assert_eq!(tiers_for(128 * MIB), vec![512 * KIB, 8 * MIB, 128 * MIB]);
        assert_eq!(tiers_for(256 * MIB), vec![MIB, 16 * MIB, 256 * MIB]);
        assert_eq!(tiers_for(GIB), vec![256 * KIB, 4 * MIB, 64 * MIB, GIB]);
        assert_eq!(tiers_for(MIB), vec![MIB]);
    }

    #[test]
    fn config_validation_rejects_invalid_inputs() {
        assert!(matches!(
            SortedCompactionConfig::new(Vec::<String>::new(), 128 * MIB),
            Err(DeltaQuadsStorageError::InvalidArguments(_))
        ));
        assert!(matches!(
            SortedCompactionConfig::new(["a"], 0),
            Err(DeltaQuadsStorageError::InvalidArguments(_))
        ));
        assert!(matches!(
            SortedCompactionConfig::new(["a"], 128 * MIB)
                .unwrap()
                .with_size_tiers(vec![0, MIB]),
            Err(DeltaQuadsStorageError::InvalidArguments(_))
        ));
        assert!(matches!(
            SortedCompactionConfig::new(["a"], 128 * MIB)
                .unwrap()
                .with_min_files_per_tier(1),
            Err(DeltaQuadsStorageError::InvalidArguments(_))
        ));
    }
}
