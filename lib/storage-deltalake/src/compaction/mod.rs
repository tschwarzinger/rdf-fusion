//! Schema-agnostic compaction planning for fully sorted Delta Lake Parquet tables.

mod config;
mod key_range;
mod planner;
mod snapshot;
#[cfg(test)]
mod tests;

pub use config::{
    DEFAULT_MIN_FILES_PER_TIER, DEFAULT_TIER_RATIO, GIB, KIB, MIB, MIN_AUTO_TIER_SIZE,
    SortedCompactionConfig,
};
pub use key_range::{KeyRange, KeyTuple};
pub use planner::{CompactionMode, CompactionPlan, CompactionTask, plan_compaction};
pub use snapshot::{CompactionFile, extract_compaction_files};
