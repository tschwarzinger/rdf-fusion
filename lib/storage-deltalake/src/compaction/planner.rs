use crate::compaction::config::SortedCompactionConfig;
use crate::compaction::key_range::{KeyRange, KeyTuple};
use crate::compaction::snapshot::CompactionFile;
use std::fmt;
use std::ops::RangeInclusive;

/// Controls which compaction strategy [`plan_compaction`] plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionMode {
    /// Size-tiered minor compaction on sub-target files (`size < target_file_size`).
    ///
    /// Bounded in cost and never rewrites top-tier files. Cascades bottom-up so adjacent tiers
    /// coalesce into a single merge pass when a lower tier graduates into a higher tier that now
    /// triggers.
    Minor,
    /// Disjoint-leveling major compaction across all active files regardless of size.
    ///
    /// Merges connected components of overlapping key ranges and rolls over every
    /// `target_file_size`, guaranteeing strictly disjoint output key ranges while leaving
    /// non-overlapping files untouched.
    Major,
    /// Full compaction across all active files (when at least 2 files exist).
    ///
    /// Merges every file—including small non-overlapping files—and rolls over every
    /// `target_file_size`, producing the minimum number of strictly disjoint, well-packed files.
    Full,
}

/// A single planned compaction unit of work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompactionTask {
    /// Size-tiered minor compaction: $k$-way merge of files within one or more adjacent
    /// sub-target tiers into a single sorted file in the next tier.
    Minor {
        /// Inclusive zero-based tier range covered by this task (e.g., `0..=0` for a single tier,
        /// `0..=1` when tier 0 cascaded into tier 1).
        tiers: RangeInclusive<usize>,
        /// Inclusive lower bound (in bytes) of the lowest tier in `tiers`.
        tier_min_bytes: u64,
        /// Exclusive upper bound (in bytes) of the highest tier in `tiers`.
        tier_max_bytes: u64,
        /// Input files to merge, ordered deterministically.
        files: Vec<CompactionFile>,
    },
    /// Disjoint-leveling major compaction: merge a connected component of overlapping files and
    /// roll over to a new output file every `target_file_size`, guaranteeing strictly disjoint
    /// output key ranges.
    Major {
        /// Input files in the overlapping connected component, ordered deterministically.
        files: Vec<CompactionFile>,
        /// Target rollover size (in bytes) for output files.
        target_file_size: u64,
    },
}

impl CompactionTask {
    /// Returns the input files for this task.
    pub fn files(&self) -> &[CompactionFile] {
        match self {
            Self::Minor { files, .. } | Self::Major { files, .. } => files,
        }
    }

    /// Returns the total input byte size of this task.
    pub fn total_bytes(&self) -> u64 {
        self.files().iter().map(|f| f.size).sum()
    }

    /// Returns the combined [`KeyRange`] across all files in this task.
    pub fn combined_key_range(&self) -> Option<KeyRange> {
        let mut iter = self.files().iter();
        let mut combined = iter.next()?.key_range.clone();
        for file in iter {
            combined = combined.union(&file.key_range);
        }
        Some(combined)
    }
}

/// A deterministic plan of independent compaction tasks.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompactionPlan {
    tasks: Vec<CompactionTask>,
}

impl CompactionPlan {
    /// Creates a new [`CompactionPlan`] from a list of tasks.
    pub fn new(tasks: Vec<CompactionTask>) -> Self {
        Self { tasks }
    }

    /// Returns the planned tasks.
    pub fn tasks(&self) -> &[CompactionTask] {
        &self.tasks
    }

    /// Returns `true` if no compaction is needed.
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Returns the total number of input files across all planned tasks.
    pub fn total_files(&self) -> usize {
        self.tasks.iter().map(|t| t.files().len()).sum()
    }

    /// Returns the total input bytes across all planned tasks.
    pub fn total_bytes(&self) -> u64 {
        self.tasks.iter().map(CompactionTask::total_bytes).sum()
    }
}

/// Plans minor and/or major compaction tasks for `files` under `config` and `mode`.
///
/// This function is pure, deterministic, and performs no I/O.
pub fn plan_compaction(
    files: &[CompactionFile],
    config: &SortedCompactionConfig,
    mode: CompactionMode,
) -> CompactionPlan {
    let tasks = match mode {
        CompactionMode::Minor => {
            let sub_target: Vec<_> = files
                .iter()
                .filter(|f| f.size < config.target_file_size())
                .cloned()
                .collect();
            plan_minor_compaction(sub_target, config)
        }
        CompactionMode::Major => plan_major_compaction(
            files.to_vec(),
            config.target_file_size(),
            config.max_deleted_rows_ratio(),
        ),
        CompactionMode::Full => {
            if files.len() < 2 && !files.iter().any(|f| f.deleted_rows > 0) {
                Vec::new()
            } else {
                let mut all_files = files.to_vec();
                sort_files_deterministically(&mut all_files);
                vec![CompactionTask::Major {
                    files: all_files,
                    target_file_size: config.target_file_size(),
                }]
            }
        }
    };

    CompactionPlan::new(tasks)
}

/// A triggered lower-tier merge carried upward to check whether its output triggers a higher tier.
struct PendingMinorGroup {
    min_tier: usize,
    max_tier: usize,
    files: Vec<CompactionFile>,
    estimated_size: u64,
}

impl PendingMinorGroup {
    fn into_task(mut self, upper_bounds: &[u64]) -> CompactionTask {
        sort_files_deterministically(&mut self.files);
        let tier_min_bytes = if self.min_tier == 0 {
            0
        } else {
            upper_bounds[self.min_tier - 1]
        };
        let tier_max_bytes = upper_bounds[self.max_tier];
        CompactionTask::Minor {
            tiers: self.min_tier..=self.max_tier,
            tier_min_bytes,
            tier_max_bytes,
            files: self.files,
        }
    }
}

fn plan_minor_compaction(
    sub_target_files: Vec<CompactionFile>,
    config: &SortedCompactionConfig,
) -> Vec<CompactionTask> {
    let upper_bounds = config.size_tiers();
    let num_tiers = upper_bounds.len();
    let mut buckets: Vec<Vec<CompactionFile>> = vec![Vec::new(); num_tiers];
    let mut pending: Vec<Vec<PendingMinorGroup>> =
        (0..num_tiers).map(|_| Vec::new()).collect();

    for file in sub_target_files {
        let tier_idx = upper_bounds
            .iter()
            .position(|&upper| file.size < upper)
            .expect("sub_target_files are all strictly smaller than target_file_size");
        buckets[tier_idx].push(file);
    }

    let mut tasks = Vec::new();
    for tier in 0..num_tiers {
        let tier_files = std::mem::take(&mut buckets[tier]);
        let tier_pending = std::mem::take(&mut pending[tier]);
        let tier_max_bytes = upper_bounds[tier];

        let effective_count = tier_files.len() + tier_pending.len();
        let combined_size: u64 = tier_files.iter().map(|f| f.size).sum::<u64>()
            + tier_pending.iter().map(|g| g.estimated_size).sum::<u64>();

        let triggers = effective_count >= 2
            && (effective_count >= config.min_files_per_tier()
                || combined_size >= tier_max_bytes);

        if !triggers {
            // Tier does not trigger: emit any pending lower-tier merges that landed here,
            // leaving this tier's real files untouched.
            for group in tier_pending {
                tasks.push(group.into_task(upper_bounds));
            }
            continue;
        }

        // Coalesce this tier's files and all pending groups that landed here into one merge pass.
        let min_tier = tier_pending
            .iter()
            .map(|g| g.min_tier)
            .min()
            .unwrap_or(tier);
        let mut coalesced_files = tier_files;
        for group in tier_pending {
            coalesced_files.extend(group.files);
        }

        let group = PendingMinorGroup {
            min_tier,
            max_tier: tier,
            files: coalesced_files,
            estimated_size: combined_size,
        };

        // If the merged output graduates into a higher sub-target tier, carry it upward so it can
        // coalesce if that destination tier now triggers too.
        let destination_tier = if combined_size >= tier_max_bytes {
            ((tier + 1)..num_tiers).find(|&t| combined_size < upper_bounds[t])
        } else {
            None
        };

        match destination_tier {
            Some(dest) => pending[dest].push(group),
            None => tasks.push(group.into_task(upper_bounds)),
        }
    }

    tasks
}

fn plan_major_compaction(
    mut files: Vec<CompactionFile>,
    target_file_size: u64,
    max_deleted_rows_ratio: f64,
) -> Vec<CompactionTask> {
    if files.is_empty() {
        return Vec::new();
    }

    sort_files_deterministically(&mut files);

    let should_emit = |group: &[CompactionFile]| {
        group.len() >= 2
            || (group.len() == 1
                && exceeds_deleted_rows_ratio(&group[0], max_deleted_rows_ratio))
    };

    let mut tasks = Vec::new();
    let mut current_group: Vec<CompactionFile> = Vec::new();
    let mut current_max: Option<KeyTuple> = None;

    for file in files {
        match &current_max {
            Some(group_max) if file.key_range.min() <= group_max => {
                if file.key_range.max() > group_max {
                    current_max = Some(file.key_range.max().clone());
                }
                current_group.push(file);
            }
            _ => {
                if should_emit(&current_group) {
                    tasks.push(CompactionTask::Major {
                        files: std::mem::take(&mut current_group),
                        target_file_size,
                    });
                } else {
                    current_group.clear();
                }
                current_max = Some(file.key_range.max().clone());
                current_group.push(file);
            }
        }
    }

    if should_emit(&current_group) {
        tasks.push(CompactionTask::Major {
            files: current_group,
            target_file_size,
        });
    }

    tasks
}

fn exceeds_deleted_rows_ratio(file: &CompactionFile, threshold: f64) -> bool {
    file.deleted_rows > 0 && file.deleted_rows_ratio() >= threshold
}

fn sort_files_deterministically(files: &mut [CompactionFile]) {
    files.sort_by(|a, b| {
        a.key_range
            .min()
            .cmp(b.key_range.min())
            .then_with(|| a.key_range.max().cmp(b.key_range.max()))
            .then_with(|| a.path.cmp(&b.path))
            .then_with(|| a.size.cmp(&b.size))
    });
}

impl fmt::Display for CompactionPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.tasks.is_empty() {
            return write!(f, "CompactionPlan (no tasks)");
        }

        let task_word = if self.tasks.len() == 1 {
            "task"
        } else {
            "tasks"
        };
        writeln!(
            f,
            "CompactionPlan ({} {task_word}, {} files, {} total)",
            self.tasks.len(),
            self.total_files(),
            format_bytes(self.total_bytes()),
        )?;

        for (idx, task) in self.tasks.iter().enumerate() {
            write!(f, "  [{}] ", idx + 1)?;
            fmt_task(task, f)?;
            if idx + 1 < self.tasks.len() {
                writeln!(f)?;
            }
        }

        Ok(())
    }
}

fn fmt_task(task: &CompactionTask, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match task {
        CompactionTask::Minor {
            tiers,
            tier_min_bytes,
            tier_max_bytes,
            files,
        } => {
            let tier_id = if tiers.start() == tiers.end() {
                format!("tier {}", tiers.start())
            } else {
                format!("tiers {}..={}", tiers.start(), tiers.end())
            };
            let tier_label = if *tier_min_bytes == 0 {
                format!("< {}", format_bytes(*tier_max_bytes))
            } else {
                format!(
                    "{}..{}",
                    format_bytes(*tier_min_bytes),
                    format_bytes(*tier_max_bytes)
                )
            };
            writeln!(
                f,
                "Minor ({tier_id}: {tier_label}, {} files, {})",
                files.len(),
                format_bytes(task.total_bytes()),
            )?;
            fmt_file_list(files, f)
        }
        CompactionTask::Major {
            files,
            target_file_size,
        } => {
            let range = task
                .combined_key_range()
                .expect("Major task always has at least one file");
            writeln!(
                f,
                "Major ({} files, {}, rollover {}, range {range})",
                files.len(),
                format_bytes(task.total_bytes()),
                format_bytes(*target_file_size),
            )?;
            fmt_file_list(files, f)
        }
    }
}

fn fmt_file_list(files: &[CompactionFile], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    for (idx, file) in files.iter().enumerate() {
        write!(
            f,
            "        - {} ({}) {}",
            file.path,
            format_bytes(file.size),
            file.key_range
        )?;
        if idx + 1 < files.len() {
            writeln!(f)?;
        }
    }
    Ok(())
}

fn format_bytes(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;

    if bytes >= GIB {
        format_scaled(bytes, GIB, "GiB")
    } else if bytes >= MIB {
        format_scaled(bytes, MIB, "MiB")
    } else if bytes >= KIB {
        format_scaled(bytes, KIB, "KiB")
    } else {
        format!("{bytes} B")
    }
}

fn format_scaled(bytes: u64, unit: u64, suffix: &str) -> String {
    if bytes.is_multiple_of(unit) {
        format!("{} {suffix}", bytes / unit)
    } else {
        format!("{:.1} {suffix}", bytes as f64 / unit as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::test_utils::{KIB, MIB, composite_file, default_config, file};
    use datafusion::scalar::ScalarValue;
    use insta::assert_snapshot;

    #[test]
    fn no_compaction_when_below_thresholds_and_disjoint() {
        let files = vec![
            // 3 files in tier 0 (< 1 MiB), combined 600 KiB (< 1 MiB), count < 4
            file("small_1.parquet", 200 * KIB, 0, 10),
            file("small_2.parquet", 200 * KIB, 20, 30),
            file("small_3.parquet", 200 * KIB, 40, 50),
            // 2 disjoint top-tier files (>= 256 MiB)
            file("big_1.parquet", 256 * MIB, 60, 100),
            file("big_2.parquet", 300 * MIB, 110, 200),
        ];

        let minor_plan =
            plan_compaction(&files, &default_config(), CompactionMode::Minor);
        assert!(minor_plan.is_empty());
        assert_snapshot!(minor_plan, @"CompactionPlan (no tasks)");

        let major_plan =
            plan_compaction(&files, &default_config(), CompactionMode::Major);
        assert!(major_plan.is_empty());
        assert_snapshot!(major_plan, @"CompactionPlan (no tasks)");
    }

    #[test]
    fn minor_compaction_triggers_by_file_count() {
        let files = vec![
            file("t0_1.parquet", 100 * KIB, 0, 10),
            file("t0_2.parquet", 100 * KIB, 20, 30),
            file("t0_3.parquet", 100 * KIB, 40, 50),
            file("t0_4.parquet", 100 * KIB, 60, 70),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Minor);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 4 files, 400 KiB total)
          [1] Minor (tier 0: < 1 MiB, 4 files, 400 KiB)
                - t0_1.parquet (100 KiB) [0..10]
                - t0_2.parquet (100 KiB) [20..30]
                - t0_3.parquet (100 KiB) [40..50]
                - t0_4.parquet (100 KiB) [60..70]
        ");
    }

    #[test]
    fn minor_compaction_triggers_when_combined_size_reaches_next_tier() {
        // Only 2 files (< k=4), but 600 KiB + 600 KiB = 1.2 MiB >= 1 MiB (next tier threshold).
        let files = vec![
            file("t0_a.parquet", 600 * KIB, 0, 50),
            file("t0_b.parquet", 600 * KIB, 60, 100),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Minor);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 2 files, 1.2 MiB total)
          [1] Minor (tier 0: < 1 MiB, 2 files, 1.2 MiB)
                - t0_a.parquet (600 KiB) [0..50]
                - t0_b.parquet (600 KiB) [60..100]
        ");
    }

    #[test]
    fn minor_compaction_handles_multiple_independent_tiers_and_ignores_top_tier() {
        let files = vec![
            // Tier 0 (< 1 MiB): 4 files -> triggers by count
            file("t0_1.parquet", 128 * KIB, 0, 10),
            file("t0_2.parquet", 128 * KIB, 20, 30),
            file("t0_3.parquet", 128 * KIB, 40, 50),
            file("t0_4.parquet", 128 * KIB, 60, 70),
            // Tier 1 (1..16 MiB): 2 files, 6 MiB total -> stays untouched
            file("t1_1.parquet", 3 * MIB, 0, 50),
            file("t1_2.parquet", 3 * MIB, 60, 100),
            // Tier 2 (16..256 MiB): 2 files, 280 MiB total >= 256 MiB -> triggers by size
            file("t2_1.parquet", 140 * MIB, 0, 40),
            file("t2_2.parquet", 140 * MIB, 50, 100),
            // Top tier (>= 256 MiB): overlapping, but ignored by Minor compaction
            file("big_1.parquet", 260 * MIB, 0, 60),
            file("big_2.parquet", 260 * MIB, 40, 100),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Minor);
        assert_snapshot!(plan, @r"
        CompactionPlan (2 tasks, 6 files, 280.5 MiB total)
          [1] Minor (tier 0: < 1 MiB, 4 files, 512 KiB)
                - t0_1.parquet (128 KiB) [0..10]
                - t0_2.parquet (128 KiB) [20..30]
                - t0_3.parquet (128 KiB) [40..50]
                - t0_4.parquet (128 KiB) [60..70]
          [2] Minor (tier 2: 16 MiB..256 MiB, 2 files, 280 MiB)
                - t2_1.parquet (140 MiB) [0..40]
                - t2_2.parquet (140 MiB) [50..100]
        ");
    }

    #[test]
    fn major_compaction_groups_transitive_overlaps_and_skips_disjoint_files() {
        let files = vec![
            // Connected component 1: [10..30], [25..50], [45..60] (transitive overlap)
            file("c1_a.parquet", 256 * MIB, 10, 30),
            file("c1_b.parquet", 256 * MIB, 25, 50),
            file("c1_c.parquet", 256 * MIB, 45, 60),
            // Isolated disjoint file: [70..90] -> untouched
            file("solo.parquet", 256 * MIB, 70, 90),
            // Connected component 2: inclusive boundary touch [100..200] & [200..300]
            file("c2_a.parquet", 256 * MIB, 100, 200),
            file("c2_b.parquet", 300 * MIB, 200, 300),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Major);
        assert_snapshot!(plan, @r"
        CompactionPlan (2 tasks, 5 files, 1.3 GiB total)
          [1] Major (3 files, 768 MiB, rollover 256 MiB, range [10..60])
                - c1_a.parquet (256 MiB) [10..30]
                - c1_b.parquet (256 MiB) [25..50]
                - c1_c.parquet (256 MiB) [45..60]
          [2] Major (2 files, 556 MiB, rollover 256 MiB, range [100..300])
                - c2_a.parquet (256 MiB) [100..200]
                - c2_b.parquet (300 MiB) [200..300]
        ");
    }

    #[test]
    fn major_compaction_folds_small_overlapping_files_into_large_ones() {
        let files = vec![
            // Small delta file overlapping a large base file
            file("base_1.parquet", 256 * MIB, 0, 50),
            file("delta_1.parquet", 512 * KIB, 10, 25),
            // Disjoint large file -> untouched
            file("base_2.parquet", 256 * MIB, 60, 100),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Major);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 2 files, 256.5 MiB total)
          [1] Major (2 files, 256.5 MiB, rollover 256 MiB, range [0..50])
                - base_1.parquet (256 MiB) [0..50]
                - delta_1.parquet (512 KiB) [10..25]
        ");
    }

    #[test]
    fn minor_compaction_cascades_into_nearly_full_next_tier() {
        let files = vec![
            // Tier 0 (< 1 MiB): 4 files totaling 1.2 MiB -> graduates into Tier 1 (1..16 MiB)
            file("t0_1.parquet", 300 * KIB, 0, 10),
            file("t0_2.parquet", 300 * KIB, 20, 30),
            file("t0_3.parquet", 300 * KIB, 40, 50),
            file("t0_4.parquet", 300 * KIB, 60, 70),
            // Tier 1 (1..16 MiB): already has 3 files (< k=4); with tier 0's output it hits 4!
            file("t1_1.parquet", 2 * MIB, 0, 35),
            file("t1_2.parquet", 2 * MIB, 45, 75),
            file("t1_3.parquet", 2 * MIB, 80, 100),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Minor);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 7 files, 7.2 MiB total)
          [1] Minor (tiers 0..=1: < 16 MiB, 7 files, 7.2 MiB)
                - t0_1.parquet (300 KiB) [0..10]
                - t1_1.parquet (2 MiB) [0..35]
                - t0_2.parquet (300 KiB) [20..30]
                - t0_3.parquet (300 KiB) [40..50]
                - t1_2.parquet (2 MiB) [45..75]
                - t0_4.parquet (300 KiB) [60..70]
                - t1_3.parquet (2 MiB) [80..100]
        ");
    }

    #[test]
    fn minor_compaction_coalesces_simultaneously_triggering_adjacent_tiers() {
        let files = vec![
            // Tier 0 (< 1 MiB): 4 files totaling 1.2 MiB -> graduates into Tier 1
            file("t0_1.parquet", 300 * KIB, 0, 10),
            file("t0_2.parquet", 300 * KIB, 20, 30),
            file("t0_3.parquet", 300 * KIB, 40, 50),
            file("t0_4.parquet", 300 * KIB, 60, 70),
            // Tier 1 (1..16 MiB): 4 files totaling 20 MiB -> also triggers and graduates into Tier 2
            file("t1_1.parquet", 5 * MIB, 0, 25),
            file("t1_2.parquet", 5 * MIB, 35, 55),
            file("t1_3.parquet", 5 * MIB, 65, 80),
            file("t1_4.parquet", 5 * MIB, 85, 100),
            // Tier 2 (16..256 MiB): 1 file (20 MiB) -> 1 + 1 = 2 < k and 41.2 MiB < 256 MiB -> untouched!
            file("t2_1.parquet", 20 * MIB, 0, 100),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Minor);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 8 files, 21.2 MiB total)
          [1] Minor (tiers 0..=1: < 16 MiB, 8 files, 21.2 MiB)
                - t0_1.parquet (300 KiB) [0..10]
                - t1_1.parquet (5 MiB) [0..25]
                - t0_2.parquet (300 KiB) [20..30]
                - t1_2.parquet (5 MiB) [35..55]
                - t0_3.parquet (300 KiB) [40..50]
                - t0_4.parquet (300 KiB) [60..70]
                - t1_3.parquet (5 MiB) [65..80]
                - t1_4.parquet (5 MiB) [85..100]
        ");
    }

    #[test]
    fn full_compaction_merges_all_files_including_small_disjoint_ones() {
        let files = vec![
            file("small_1.parquet", 100 * KIB, 0, 10),
            file("small_2.parquet", 100 * KIB, 20, 30),
            file("big_1.parquet", 256 * MIB, 40, 70),
            file("big_2.parquet", 256 * MIB, 80, 100),
        ];

        let plan = plan_compaction(&files, &default_config(), CompactionMode::Full);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 4 files, 512.2 MiB total)
          [1] Major (4 files, 512.2 MiB, rollover 256 MiB, range [0..100])
                - small_1.parquet (100 KiB) [0..10]
                - small_2.parquet (100 KiB) [20..30]
                - big_1.parquet (256 MiB) [40..70]
                - big_2.parquet (256 MiB) [80..100]
        ");

        // Single file is already fully compacted.
        let single_plan =
            plan_compaction(&files[..1], &default_config(), CompactionMode::Full);
        assert!(single_plan.is_empty());
    }

    #[test]
    fn composite_keys_and_nulls_first_ordering() {
        let config = SortedCompactionConfig::new(["col_a", "col_b"], 256 * MIB).unwrap();

        let files = vec![
            // (NULL, 1)..(NULL, 50) overlaps (NULL, 40)..(1, 10)
            composite_file(
                "f1.parquet",
                256 * MIB,
                vec![ScalarValue::Int64(None), ScalarValue::from(1i64)],
                vec![ScalarValue::Int64(None), ScalarValue::from(50i64)],
            ),
            composite_file(
                "f2.parquet",
                256 * MIB,
                vec![ScalarValue::Int64(None), ScalarValue::from(40i64)],
                vec![ScalarValue::from(1i64), ScalarValue::from(10i64)],
            ),
            // (1, 11)..(1, 99) is strictly after (1, 10) -> disjoint!
            composite_file(
                "f3.parquet",
                256 * MIB,
                vec![ScalarValue::from(1i64), ScalarValue::from(11i64)],
                vec![ScalarValue::from(1i64), ScalarValue::from(99i64)],
            ),
        ];

        let plan = plan_compaction(&files, &config, CompactionMode::Major);
        assert_snapshot!(plan, @r"
        CompactionPlan (1 task, 2 files, 512 MiB total)
          [1] Major (2 files, 512 MiB, rollover 256 MiB, range [(NULL, 1)..(1, 10)])
                - f1.parquet (256 MiB) [(NULL, 1)..(NULL, 50)]
                - f2.parquet (256 MiB) [(NULL, 40)..(1, 10)]
        ");
    }

    #[test]
    fn planner_is_deterministic_regardless_of_input_order() {
        let files_a = vec![
            file("f3.parquet", 256 * MIB, 20, 40),
            file("f1.parquet", 256 * MIB, 1, 25),
            file("f2.parquet", 256 * MIB, 50, 60),
            file("s4.parquet", 100 * KIB, 9, 10),
            file("s1.parquet", 100 * KIB, 1, 2),
            file("s3.parquet", 100 * KIB, 5, 6),
            file("s2.parquet", 100 * KIB, 3, 4),
        ];
        let mut files_b = files_a.clone();
        files_b.reverse();

        for mode in [
            CompactionMode::Minor,
            CompactionMode::Major,
            CompactionMode::Full,
        ] {
            let plan_a = plan_compaction(&files_a, &default_config(), mode);
            let plan_b = plan_compaction(&files_b, &default_config(), mode);
            assert_eq!(plan_a, plan_b);
            assert_eq!(plan_a.to_string(), plan_b.to_string());
        }
    }
}
