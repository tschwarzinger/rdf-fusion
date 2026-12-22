use crate::error::DeltaQuadsStorageError;
use datafusion::arrow::compute::SortOptions;
use deltalake::DeltaTable;
use deltalake::table::config::TablePropertiesExt;

/// 1 KiB in bytes.
pub const KIB: u64 = 1024;
/// 1 MiB in bytes.
pub const MIB: u64 = 1024 * KIB;
/// 1 GiB in bytes.
pub const GIB: u64 = 1024 * MIB;

/// Factor between consecutive auto-derived size tiers.
pub const DEFAULT_TIER_RATIO: u64 = 16;

/// Minimum upper bound for an auto-derived size tier (256 KiB).
pub const MIN_AUTO_TIER_SIZE: u64 = 256 * KIB;

/// Default fan-in threshold ($k$) before triggering a minor compaction in a tier.
pub const DEFAULT_MIN_FILES_PER_TIER: usize = 4;

/// Configuration for schema-agnostic sorted-table compaction.
#[derive(Debug, Clone, PartialEq, Eq)]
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
        })
    }

    /// Creates a new configuration using `table`'s `delta.targetFileSize` property.
    pub fn for_table(
        table: &DeltaTable,
        sort_columns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DeltaQuadsStorageError> {
        let target_file_size =
            u64::from(table.snapshot()?.table_config().target_file_size());
        Self::new(sort_columns, target_file_size)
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
