use super::*;
use datafusion::arrow::array::{BinaryArray, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::AsyncArrowWriter;
use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
use datafusion::scalar::ScalarValue;
use deltalake::kernel::engine::arrow_conversion::TryFromArrow;
use deltalake::kernel::transaction::CommitBuilder;
use deltalake::kernel::{Action, Add, StructField};
use deltalake::operations::create::CreateBuilder;
use deltalake::protocol::{DeltaOperation, SaveMode};
use insta::assert_snapshot;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStoreExt, PutPayload};
use std::sync::Arc;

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

    let minor_plan = plan_compaction(&files, &default_config(), CompactionMode::Minor);
    assert!(minor_plan.is_empty());
    assert_snapshot!(minor_plan, @"CompactionPlan (no tasks)");

    let major_plan = plan_compaction(&files, &default_config(), CompactionMode::Major);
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
    use crate::error::DeltaQuadsStorageError;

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

#[tokio::test]
async fn extracts_key_ranges_from_delta_stats_with_nulls() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]));
    let delta_fields: Vec<StructField> = schema
        .fields()
        .iter()
        .map(|f| StructField::try_from_arrow(f.as_ref()).unwrap())
        .collect();

    let batch_1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![None, Some("alpha")])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
    )
    .unwrap();
    let batch_2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![Some("beta"), Some("gamma")])),
            Arc::new(Int64Array::from(vec![30, 40])),
        ],
    )
    .unwrap();

    let table = CreateBuilder::new()
        .with_location("memory://")
        .with_columns(delta_fields)
        .await
        .unwrap()
        .write(vec![batch_1])
        .await
        .unwrap()
        .write(vec![batch_2])
        .await
        .unwrap();

    let config = SortedCompactionConfig::for_table(&table, ["grp", "id"]).unwrap();
    let mut files = extract_compaction_files(&table, &config).await.unwrap();
    files.sort_by(|a, b| a.key_range.min().cmp(b.key_range.min()));

    assert_eq!(files.len(), 2);
    assert_eq!(
        files[0].key_range.to_string(),
        r#"[(NULL, 10)..("alpha", 20)]"#
    );
    assert_eq!(
        files[1].key_range.to_string(),
        r#"[("beta", 30)..("gamma", 40)]"#
    );
}

#[tokio::test]
async fn falls_back_to_parquet_footer_when_delta_stats_missing_or_truncated() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("iri", DataType::Utf8, false),
        Field::new("payload", DataType::Binary, false),
    ]));
    let delta_fields: Vec<StructField> = schema
        .fields()
        .iter()
        .map(|f| StructField::try_from_arrow(f.as_ref()).unwrap())
        .collect();

    let table = CreateBuilder::new()
        .with_location("memory://")
        .with_columns(delta_fields)
        .await
        .unwrap();

    // Long shared prefix (> 32 chars) that Delta's default string prefix truncation would clip,
    // plus a binary column and missing Delta stats (`stats: None`).
    let long_a = "https://example.org/very/long/namespace/prefix/resource_001";
    let long_b = "https://example.org/very/long/namespace/prefix/resource_009";
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![long_a, long_b])),
            Arc::new(BinaryArray::from_vec(vec![b"\x01\x02", b"\x03\x04"])),
        ],
    )
    .unwrap();

    // Write a Parquet file directly into `table.object_store()` with full stats enabled.
    let mut buf = Vec::new();
    let props = WriterProperties::builder()
        .set_statistics_truncate_length(None)
        .build();
    let mut writer =
        AsyncArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).unwrap();
    writer.write(&batch).await.unwrap();
    writer.close().await.unwrap();

    let file_path = "part-missing-stats.parquet";
    let file_size = buf.len() as i64;
    table
        .object_store()
        .put(&ObjectPath::from(file_path), PutPayload::from(buf))
        .await
        .unwrap();

    // Commit an Add action with `stats: None` to force Parquet footer fallback.
    let add = Add {
        path: file_path.to_string(),
        size: file_size,
        modification_time: 1_700_000_000_000,
        data_change: true,
        stats: None,
        ..Add::default()
    };
    let snapshot = table.snapshot().unwrap();
    CommitBuilder::default()
        .with_actions(vec![Action::Add(add)])
        .build(
            Some(snapshot),
            table.log_store(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        )
        .await
        .unwrap();

    let mut reloaded = table.clone();
    reloaded.load().await.unwrap();

    let config =
        SortedCompactionConfig::for_table(&reloaded, ["iri", "payload"]).unwrap();
    let files = extract_compaction_files(&reloaded, &config).await.unwrap();

    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, file_path);
    assert_eq!(files[0].size, file_size as u64);
    assert_eq!(
        files[0].key_range.to_string(),
        format!(r#"[({long_a:?}, 0x0102)..({long_b:?}, 0x0304)]"#)
    );
}

#[tokio::test]
async fn errors_when_non_empty_file_has_no_statistics() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let delta_fields: Vec<StructField> = schema
        .fields()
        .iter()
        .map(|f| StructField::try_from_arrow(f.as_ref()).unwrap())
        .collect();

    let table = CreateBuilder::new()
        .with_location("memory://")
        .with_columns(delta_fields)
        .await
        .unwrap();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();

    let mut buf = Vec::new();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    let mut writer =
        AsyncArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props)).unwrap();
    writer.write(&batch).await.unwrap();
    writer.close().await.unwrap();

    let file_path = "part-no-stats.parquet";
    let file_size = buf.len() as i64;
    table
        .object_store()
        .put(&ObjectPath::from(file_path), PutPayload::from(buf))
        .await
        .unwrap();

    let add = Add {
        path: file_path.to_string(),
        size: file_size,
        modification_time: 1_700_000_000_000,
        data_change: true,
        stats: None,
        ..Add::default()
    };
    let snapshot = table.snapshot().unwrap();
    CommitBuilder::default()
        .with_actions(vec![Action::Add(add)])
        .build(
            Some(snapshot),
            table.log_store(),
            DeltaOperation::Write {
                mode: SaveMode::Append,
                partition_by: None,
                predicate: None,
            },
        )
        .await
        .unwrap();

    let mut reloaded = table.clone();
    reloaded.load().await.unwrap();

    let config = SortedCompactionConfig::for_table(&reloaded, ["k"]).unwrap();
    let err = extract_compaction_files(&reloaded, &config)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("part-no-stats.parquet"),
        "unexpected error: {err}"
    );
}

/// Default test config: target = 256 MiB (auto-derived tiers: 1 MiB, 16 MiB, 256 MiB), fan-in k = 4.
fn default_config() -> SortedCompactionConfig {
    SortedCompactionConfig::new(["k"], 256 * MIB).unwrap()
}

fn file(path: &str, size: u64, min: i64, max: i64) -> CompactionFile {
    CompactionFile::new(
        path,
        size,
        KeyRange::new(
            KeyTuple::new(vec![ScalarValue::from(min)]),
            KeyTuple::new(vec![ScalarValue::from(max)]),
        ),
    )
}

fn composite_file(
    path: &str,
    size: u64,
    min: Vec<ScalarValue>,
    max: Vec<ScalarValue>,
) -> CompactionFile {
    CompactionFile::new(
        path,
        size,
        KeyRange::new(KeyTuple::new(min), KeyTuple::new(max)),
    )
}
