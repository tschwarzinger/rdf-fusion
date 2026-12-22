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
        CompactionMode::Major => {
            plan_major_compaction(files.to_vec(), config.target_file_size())
        }
        CompactionMode::Full => {
            if files.len() < 2 {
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
) -> Vec<CompactionTask> {
    if files.len() < 2 {
        return Vec::new();
    }

    sort_files_deterministically(&mut files);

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
                if current_group.len() >= 2 {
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

    if current_group.len() >= 2 {
        tasks.push(CompactionTask::Major {
            files: current_group,
            target_file_size,
        });
    }

    tasks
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
                .expect("Major task always has at least two files");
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
