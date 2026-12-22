//! High-level "transcript" snapshot tests for Parquet pruning and scan execution.
//!
//! Each test runs a SPARQL query against a deterministic Parquet dataset backed by a
//! [`RecordingObjectStore`] (with the block cache disabled so every Parquet byte-range request
//! is visible) and captures a human-readable transcript of:
//! - Planning I/O: every `ObjectStore` request mapped back to its Parquet region (footer,
//!   page index, Bloom filter, or column data pages).
//! - Resulting scan plan: remaining pushed predicate, estimated row count, and per-row-group
//!   [`ParquetAccessPlan`] (`Skip` / `Scan` / `Selection`).
//! - Execution I/O: every `ObjectStore` request issued while streaming results.
//! - Result verification against an in-memory reference store.

use async_trait::async_trait;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::physical_plan::parquet::{ParquetAccessPlan, RowGroupAccess};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, StatisticsContext};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use futures::stream::BoxStream;
use insta::assert_snapshot;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use rdf_fusion_common::config::{ParquetStorageOptions, RdfFusionOptions};
use rdf_fusion_common::{Dataset, GraphName, RdfInput, RdfSortOrder};
use rdf_fusion_encoding::QuadStorageEncodingName;
use rdf_fusion_execution::results::QueryResults;
use rdf_fusion_execution::sparql::QueryOptions;
use rdf_fusion_execution::{RdfFusionContext, RdfFusionContextBuilder};
use rdf_fusion_sparql_parser::ParserOptions;
use rdf_fusion_storage::memory::MemoryQuadStorage;
use rdf_fusion_storage_parquet::{
    ParquetQuadScanExec, ParquetQuadStorage, RdfParquetLoader,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt::{Display, Formatter, Write};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tokio_util::bytes::Bytes;
use url::Url;

#[tokio::test]
async fn transcript_prefix_single_page() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let transcript = env
        .run_transcript("SELECT ?s ?o WHERE { ?s <http://example.org/p1> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/p1> ?o }

    === Planning I/O (4 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=0: predicate[dict+p0])

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(3)
      file: gpos/part_0.parquet
        RG 0: Selection([0..3]) (3/8 rows)
        RG 1: Skip
        RG 2: Skip
        RG 3: Skip
        RG 4: Skip

    === Execution I/O (1 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=0: object[p0], subject[p0])

    result_rows: 3
    ");
}

#[tokio::test]
async fn transcript_prefix_spanning_middle_row_groups() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let transcript = env
        .run_transcript("SELECT ?s ?o WHERE { ?s <http://example.org/p2> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/p2> ?o }

    === Planning I/O (6 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=0: predicate[dict+p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=2: predicate[dict+p0..=p1])

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(20)
      file: gpos/part_0.parquet
        RG 0: Selection([3..8]) (5/8 rows)
        RG 1: Scan (8/8 rows)
        RG 2: Selection([0..7]) (7/8 rows)
        RG 3: Skip
        RG 4: Skip

    === Execution I/O (3 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=0: object[p0..=p1], subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=1: object[p0..=p1], subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=2: object[p0..=p1], subject[p0..=p1])

    result_rows: 20
    ");
}

#[tokio::test]
async fn transcript_prefix_empty_gap() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let transcript = env
        .run_transcript("SELECT ?s ?o WHERE { ?s <http://example.org/p3> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/p3> ?o }

    === Planning I/O (5 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=2: predicate[dict+p1])

    === Scan Plan ===
      predicate: graph@0 IS NULL AND predicate@2 = <http://example.org/p3>
      estimated_rows: Exact(0)
      files: (all pruned)

    === Execution I/O (0 requests) ===

    result_rows: 0
    ");
}

#[tokio::test]
async fn transcript_prefix_with_residual_subject_filter() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let transcript = env
        .run_transcript(
            "SELECT ?o WHERE { <http://example.org/s05> <http://example.org/p2> ?o }",
        )
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?o WHERE { <http://example.org/s05> <http://example.org/p2> ?o }

    === Planning I/O (5 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=1: subject)
      GET_RANGE  gpos/part_0.parquet  bloom(rg=2: subject)
      GET_RANGE  gpos/part_0.parquet  page_index

    === Scan Plan ===
      predicate: subject@1 = <http://example.org/s05>
      estimated_rows: Inexact(4)
      file: gpos/part_0.parquet
        RG 0: Skip
        RG 1: Selection([0..4]) (4/8 rows)
        RG 2: Skip
        RG 3: Skip
        RG 4: Skip

    === Execution I/O (2 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=1: subject[p0])
      GET_RANGES gpos/part_0.parquet  data(rg=1: object[p0])

    result_rows: 1
    ");
}

#[tokio::test]
async fn transcript_truncated_long_iri() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let query = format!("SELECT ?s ?o WHERE {{ ?s <{LONG_PREDICATE}> ?o }}");
    let transcript = env.run_transcript(&query).await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/very/long/predicate/iri/that/exceeds/parquet/sixty/four/byte/truncation/limit/v1> ?o }

    === Planning I/O (5 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=3: graph[dict+p0..=p1], predicate[dict+p0..=p1])

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(4)
      file: gpos/part_0.parquet
        RG 0: Skip
        RG 1: Skip
        RG 2: Skip
        RG 3: Selection([3..7]) (4/8 rows)
        RG 4: Skip

    === Execution I/O (1 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=3: object[p0..=p1], subject[p0..=p1])

    result_rows: 4
    ");
}

#[tokio::test]
async fn transcript_in_list_named_graphs() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let transcript = env
        .run_transcript(
            "SELECT ?g ?s ?o FROM NAMED <http://example.org/g1> FROM NAMED <http://example.org/g2> WHERE { GRAPH ?g { ?s <http://example.org/p1> ?o } }",
        )
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?g ?s ?o FROM NAMED <http://example.org/g1> FROM NAMED <http://example.org/g2> WHERE { GRAPH ?g { ?s <http://example.org/p1> ?o } }

    === Planning I/O (7 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  gpos/part_0.parquet  bloom(rg=4: predicate)
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=3: graph[dict+p1], predicate[dict+p1])
      GET_RANGES gpos/part_0.parquet  data(rg=4: graph[dict+p0], predicate[dict+p0])

    === Scan Plan ===
      predicate: graph@0 = <http://example.org/g1> OR graph@0 = <http://example.org/g2>
      estimated_rows: Inexact(4)
      file: gpos/part_0.parquet
        RG 0: Skip
        RG 1: Skip
        RG 2: Skip
        RG 3: Selection([7..8]) (1/8 rows)
        RG 4: Selection([0..3]) (3/7 rows)

    === Execution I/O (4 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=3: graph[dict+p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=3: object[p1], subject[p1])
      GET_RANGES gpos/part_0.parquet  data(rg=4: graph[dict+p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=4: object[p0], subject[p0])

    result_rows: 4
    ");
}

#[tokio::test]
async fn transcript_range_filter_on_object() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000).await;
    let transcript = env
        .run_transcript(
            "SELECT ?s ?o WHERE { ?s <http://example.org/p2> ?o . FILTER(STR(?o) >= \"http://example.org/o05\" && STR(?o) <= \"http://example.org/o08\") }",
        )
        .await;
    assert_snapshot!(transcript, @r#"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/p2> ?o . FILTER(STR(?o) >= "http://example.org/o05" && STR(?o) <= "http://example.org/o08") }

    === Planning I/O (6 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=0: predicate[dict+p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=2: predicate[dict+p0..=p1])

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(20)
      file: gpos/part_0.parquet
        RG 0: Selection([3..8]) (5/8 rows)
        RG 1: Scan (8/8 rows)
        RG 2: Selection([0..7]) (7/8 rows)
        RG 3: Skip
        RG 4: Skip

    === Execution I/O (3 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=0: object[p0..=p1], subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=1: object[p0..=p1], subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=2: object[p0..=p1], subject[p0..=p1])

    result_rows: 4
    "#);
}

#[tokio::test]
async fn transcript_sparql_order_file() {
    let env = TranscriptEnv::new(&["GPOS"], false, 1000).await;
    let transcript = env
        .run_transcript("SELECT ?s ?o WHERE { ?s <http://example.org/p2> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/p2> ?o }

    === Planning I/O (7 requests) ===
      GET_RANGES sparql-gpos/part_0.parquet  footer
      GET_RANGES sparql-gpos/part_0.parquet  footer
      GET_RANGE  sparql-gpos/part_0.parquet  bloom(rg=0: predicate)
      GET_RANGE  sparql-gpos/part_0.parquet  bloom(rg=1: predicate)
      GET_RANGE  sparql-gpos/part_0.parquet  bloom(rg=2: predicate)
      GET_RANGE  sparql-gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  sparql-gpos/part_0.parquet  page_index

    === Scan Plan ===
      predicate: graph@0 IS NULL AND predicate@2 = <http://example.org/p2>
      estimated_rows: Inexact(24)
      file: sparql-gpos/part_0.parquet
        RG 0: Scan (8/8 rows)
        RG 1: Scan (8/8 rows)
        RG 2: Scan (8/8 rows)
        RG 3: Skip
        RG 4: Skip

    === Execution I/O (9 requests) ===
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=0: graph[dict+p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=0: predicate[dict+p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=0: object[p0..=p1], subject[p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=1: graph[dict+p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=1: predicate[dict+p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=1: object[p0..=p1], subject[p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=2: graph[dict+p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=2: predicate[dict+p0..=p1])
      GET_RANGES sparql-gpos/part_0.parquet  data(rg=2: object[p0..=p1], subject[p0..=p1])

    result_rows: 20
    ");
}

#[tokio::test]
async fn transcript_multi_file_dataset() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 12).await;
    let transcript = env
        .run_transcript("SELECT ?s ?o WHERE { ?s <http://example.org/p4> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT ?s ?o WHERE { ?s <http://example.org/p4> ?o }

    === Planning I/O (9 requests) ===
      GET_RANGES gpos/part_1.parquet  footer
      GET_RANGES gpos/part_1.parquet  footer
      GET_RANGE  gpos/part_1.parquet  page_index
      GET_RANGES gpos/part_1.parquet  data(rg=1: predicate[dict+p0])
      GET_RANGES gpos/part_2.parquet  footer
      GET_RANGES gpos/part_2.parquet  footer
      GET_RANGE  gpos/part_2.parquet  bloom(rg=0: predicate)
      GET_RANGE  gpos/part_2.parquet  page_index
      GET_RANGES gpos/part_2.parquet  data(rg=0: graph[dict+p0..=p1], predicate[dict+p0..=p1])

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(4)
      file: gpos/part_1.parquet
        RG 0: Skip
        RG 1: Selection([3..4]) (1/4 rows)
      file: gpos/part_2.parquet
        RG 0: Selection([0..3]) (3/8 rows)
        RG 1: Skip

    === Execution I/O (2 requests) ===
      GET_RANGES gpos/part_1.parquet  data(rg=1: object[p0], subject[p0])
      GET_RANGES gpos/part_2.parquet  data(rg=0: object[p0], subject[p0])

    result_rows: 4
    ");
}

/// The 20 matching rows span 3 adjacent row groups. Each partition should read whole matching
/// row groups (without cutting inside a row group), instead of an equal share of the file.
#[tokio::test]
async fn transcript_multiple_partitions_split_matching_row_groups() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 1000)
        .await
        .with_target_partitions(4);
    let transcript = env
        .run_transcript("SELECT DISTINCT ?s WHERE { ?s <http://example.org/p2> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT DISTINCT ?s WHERE { ?s <http://example.org/p2> ?o }

    === Planning I/O (6 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  bloom(rg=3: predicate)
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=0: predicate[dict+p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=2: predicate[dict+p0..=p1])

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(20)
      partition 0:
      file: gpos/part_0.parquet
        RG 0: Selection([3..8]) (5/8 rows)
        RG 1: Skip
        RG 2: Skip
        RG 3: Skip
        RG 4: Skip
      partition 1:
      file: gpos/part_0.parquet
        RG 0: Skip
        RG 1: Scan (8/8 rows)
        RG 2: Skip
        RG 3: Skip
        RG 4: Skip
      partition 2:
      file: gpos/part_0.parquet
        RG 0: Skip
        RG 1: Skip
        RG 2: Selection([0..7]) (7/8 rows)
        RG 3: Skip
        RG 4: Skip

    === Execution I/O (3 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=0: subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=1: subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=2: subject[p0..=p1])

    result_rows: 20
    ");
}

/// With multiple remaining files and more target partitions than files, the scan splits the
/// matching row groups across all files rather than falling back to byte-range splitting.
#[tokio::test]
async fn transcript_multiple_partitions_split_multi_file_row_groups() {
    let env = TranscriptEnv::new(&["Native(GPOS)"], false, 12)
        .await
        .with_target_partitions(4);
    let transcript = env
        .run_transcript("SELECT DISTINCT ?s WHERE { ?s <http://example.org/p2> ?o }")
        .await;
    assert_snapshot!(transcript, @"
    === Query ===
    SELECT DISTINCT ?s WHERE { ?s <http://example.org/p2> ?o }

    === Planning I/O (11 requests) ===
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGES gpos/part_0.parquet  footer
      GET_RANGE  gpos/part_0.parquet  page_index
      GET_RANGES gpos/part_0.parquet  data(rg=0: predicate[dict+p0..=p1])
      GET_RANGES gpos/part_1.parquet  footer
      GET_RANGES gpos/part_1.parquet  footer
      GET_RANGE  gpos/part_1.parquet  page_index
      GET_RANGES gpos/part_1.parquet  data(rg=1: predicate[dict+p0])
      GET_RANGES gpos/part_2.parquet  footer
      GET_RANGES gpos/part_2.parquet  footer
      GET_RANGE  gpos/part_2.parquet  bloom(rg=0: predicate)

    === Scan Plan ===
      predicate: none
      estimated_rows: Exact(20)
      partition 0:
      file: gpos/part_0.parquet
        RG 0: Selection([3..8]) (5/8 rows)
        RG 1: Skip
      partition 1:
      file: gpos/part_0.parquet
        RG 0: Skip
        RG 1: Scan (4/4 rows)
      partition 2:
      file: gpos/part_1.parquet
        RG 0: Scan (8/8 rows)
        RG 1: Skip
      partition 3:
      file: gpos/part_1.parquet
        RG 0: Skip
        RG 1: Selection([0..3]) (3/4 rows)

    === Execution I/O (4 requests) ===
      GET_RANGES gpos/part_0.parquet  data(rg=0: subject[p0..=p1])
      GET_RANGES gpos/part_0.parquet  data(rg=1: subject[p0])
      GET_RANGES gpos/part_1.parquet  data(rg=0: subject[p0..=p1])
      GET_RANGES gpos/part_1.parquet  data(rg=1: subject[p0])

    result_rows: 20
    ");
}

/// An I/O request recorded by [`RecordingObjectStore`].
#[derive(Debug, Clone)]
enum IoOp {
    GetRange {
        path: String,
        range: Range<u64>,
    },
    GetRanges {
        path: String,
        ranges: Vec<Range<u64>>,
    },
}

impl IoOp {
    /// The file and the offset of the first requested byte.
    fn start(&self) -> (&str, Option<u64>) {
        match self {
            IoOp::GetRange { path, range } => (path, Some(range.start)),
            IoOp::GetRanges { path, ranges } => {
                (path, ranges.iter().map(|r| r.start).min())
            }
        }
    }
}

/// An [`ObjectStore`] wrapper that records every non-HEAD read request.
#[derive(Debug)]
struct RecordingObjectStore {
    inner: Arc<dyn ObjectStore>,
    events: Mutex<Vec<IoOp>>,
}

impl RecordingObjectStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            events: Mutex::new(Vec::new()),
        }
    }

    fn take_events(&self) -> Vec<IoOp> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }
}

impl Display for RecordingObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "RecordingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for RecordingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(location, options).await?;
        if !head {
            self.events.lock().unwrap().push(IoOp::GetRange {
                path: location.to_string(),
                range: result.range.clone(),
            });
        }
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        let result = self.inner.get_ranges(location, ranges).await?;
        self.events.lock().unwrap().push(IoOp::GetRanges {
            path: location.to_string(),
            ranges: ranges.to_vec(),
        });
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Semantic kind of a byte range inside a Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum RegionKind {
    DataPage { rg: usize, col: String, page: usize },
    Dictionary { rg: usize, col: String },
    BloomFilter { rg: usize, col: String },
    ColumnIndex,
    OffsetIndex,
    Footer,
}

/// Maps byte ranges of a Parquet file back to human-readable regions.
struct ParquetFileMap {
    regions: Vec<(Range<u64>, RegionKind)>,
    row_group_rows: Vec<usize>,
}

impl ParquetFileMap {
    fn from_bytes(bytes: &Bytes) -> Self {
        use datafusion::parquet::file::metadata::{
            PageIndexPolicy, ParquetMetaDataReader,
        };

        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(bytes)
            .expect("valid parquet file");

        let file_len = bytes.len() as u64;
        let footer_len = u32::from_le_bytes(
            bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap(),
        ) as u64;
        let footer_start = file_len - 8 - footer_len;

        let mut regions = Vec::new();
        regions.push((footer_start..file_len, RegionKind::Footer));

        let schema_descr = meta.file_metadata().schema_descr();
        let offset_index = meta.offset_index();
        let mut row_group_rows = Vec::with_capacity(meta.num_row_groups());

        for (rg_idx, rg) in meta.row_groups().iter().enumerate() {
            row_group_rows.push(usize::try_from(rg.num_rows()).unwrap_or(0));
            for (col_idx, col) in rg.columns().iter().enumerate() {
                let col_name = schema_descr.column(col_idx).path().string();

                if let Some(dict_offset) = col.dictionary_page_offset() {
                    let dict_start = dict_offset as u64;
                    let dict_end = col.data_page_offset() as u64;
                    if dict_end > dict_start {
                        regions.push((
                            dict_start..dict_end,
                            RegionKind::Dictionary {
                                rg: rg_idx,
                                col: col_name.clone(),
                            },
                        ));
                    }
                }

                if let Some(pages) = offset_index
                    .and_then(|oi| oi.get(rg_idx))
                    .and_then(|oi| oi.get(col_idx))
                {
                    for (page_idx, loc) in pages.page_locations().iter().enumerate() {
                        let start = loc.offset as u64;
                        let end = start + loc.compressed_page_size as u64;
                        regions.push((
                            start..end,
                            RegionKind::DataPage {
                                rg: rg_idx,
                                col: col_name.clone(),
                                page: page_idx,
                            },
                        ));
                    }
                } else {
                    let (start, len) = col.byte_range();
                    regions.push((
                        start..start + len,
                        RegionKind::DataPage {
                            rg: rg_idx,
                            col: col_name.clone(),
                            page: 0,
                        },
                    ));
                }

                if let (Some(offset), Some(len)) =
                    (col.bloom_filter_offset(), col.bloom_filter_length())
                {
                    let start = offset as u64;
                    regions.push((
                        start..start + len as u64,
                        RegionKind::BloomFilter {
                            rg: rg_idx,
                            col: col_name.clone(),
                        },
                    ));
                }

                if let (Some(offset), Some(len)) =
                    (col.column_index_offset(), col.column_index_length())
                {
                    let start = offset as u64;
                    regions.push((start..start + len as u64, RegionKind::ColumnIndex));
                }

                if let (Some(offset), Some(len)) =
                    (col.offset_index_offset(), col.offset_index_length())
                {
                    let start = offset as u64;
                    regions.push((start..start + len as u64, RegionKind::OffsetIndex));
                }
            }
        }

        Self {
            regions,
            row_group_rows,
        }
    }

    fn describe_ranges(&self, ranges: &[Range<u64>]) -> String {
        let mut has_footer = false;
        let mut has_col_idx = false;
        let mut has_off_idx = false;
        let mut blooms: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        let mut dicts: BTreeMap<(usize, String), ()> = BTreeMap::new();
        let mut pages: BTreeMap<(usize, String), Vec<usize>> = BTreeMap::new();

        for req in ranges {
            for (reg_range, kind) in &self.regions {
                if req.start < reg_range.end && reg_range.start < req.end {
                    match kind {
                        RegionKind::Footer => has_footer = true,
                        RegionKind::ColumnIndex => has_col_idx = true,
                        RegionKind::OffsetIndex => has_off_idx = true,
                        RegionKind::BloomFilter { rg, col } => {
                            let entry = blooms.entry(*rg).or_default();
                            if !entry.contains(col) {
                                entry.push(col.clone());
                            }
                        }
                        RegionKind::Dictionary { rg, col } => {
                            dicts.insert((*rg, col.clone()), ());
                        }
                        RegionKind::DataPage { rg, col, page } => {
                            let entry = pages.entry((*rg, col.clone())).or_default();
                            if !entry.contains(page) {
                                entry.push(*page);
                            }
                        }
                    }
                }
            }
        }

        let mut parts = Vec::new();
        if has_footer {
            parts.push("footer".to_owned());
        }
        match (has_col_idx, has_off_idx) {
            (true, true) => parts.push("page_index".to_owned()),
            (true, false) => parts.push("column_index".to_owned()),
            (false, true) => parts.push("offset_index".to_owned()),
            (false, false) => {}
        }
        for (rg, cols) in blooms {
            parts.push(format!("bloom(rg={rg}: {})", cols.join(", ")));
        }

        let mut rg_cols: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        let mut all_rg_cols: BTreeMap<(usize, String), (bool, Vec<usize>)> =
            BTreeMap::new();
        for (rg, col) in dicts.keys() {
            all_rg_cols
                .entry((*rg, col.clone()))
                .or_insert_with(|| (false, Vec::new()))
                .0 = true;
        }
        for ((rg, col), mut ps) in pages {
            ps.sort_unstable();
            all_rg_cols
                .entry((rg, col))
                .or_insert_with(|| (false, Vec::new()))
                .1 = ps;
        }
        for ((rg, col), (has_dict, ps)) in all_rg_cols {
            let mut label = col;
            if has_dict && !ps.is_empty() {
                label.push_str(&format!("[dict+{}]", format_pages(&ps)));
            } else if has_dict {
                label.push_str("[dict]");
            } else if !ps.is_empty() {
                label.push_str(&format!("[{}]", format_pages(&ps)));
            }
            rg_cols.entry(rg).or_default().push(label);
        }
        for (rg, cols) in rg_cols {
            parts.push(format!("data(rg={rg}: {})", cols.join(", ")));
        }

        if parts.is_empty() {
            "other".to_owned()
        } else {
            parts.join(" + ")
        }
    }
}

fn format_pages(pages: &[usize]) -> String {
    let mut ranges = Vec::new();
    let mut i = 0;
    while i < pages.len() {
        let start = pages[i];
        let mut end = start;
        while i + 1 < pages.len() && pages[i + 1] == end + 1 {
            i += 1;
            end = pages[i];
        }
        if start == end {
            ranges.push(format!("p{start}"));
        } else {
            ranges.push(format!("p{start}..=p{end}"));
        }
        i += 1;
    }
    ranges.join(",")
}

/// Deterministic test dataset with:
/// - Default graph quads spanning RGs 0..3:
///   - `p1`: 3 quads (fits in 1 page of RG 0)
///   - `p2`: 20 quads (starts in RG 0, spans all of RG 1 and RG 2, ends in RG 3)
///   - gap at `p3` (0 quads)
///   - `p4`: 4 quads (in RG 3)
///   - `p_long` (> 80 chars, exceeds 64-byte statistics truncation): 4 quads
/// - Named graph quads (`g1`, `g2`) in the final row group(s), so `graph IS NULL` is non-trivial.
const LONG_PREDICATE: &str = "http://example.org/very/long/predicate/iri/that/exceeds/parquet/sixty/four/byte/truncation/limit/v1";

fn build_fixture_nquads() -> String {
    let mut out = String::new();
    // p1: 3 quads
    for i in 0..3 {
        writeln!(
            out,
            "<http://example.org/s{i:02}> <http://example.org/p1> <http://example.org/o{i:02}> ."
        )
        .unwrap();
    }
    // p2: 20 quads (spans multiple row groups with max_row_group_size = 8)
    for i in 0..20 {
        writeln!(
            out,
            "<http://example.org/s{i:02}> <http://example.org/p2> <http://example.org/o{i:02}> ."
        )
        .unwrap();
    }
    // p4: 4 quads (p3 is intentionally absent -> gap test)
    for i in 0..4 {
        writeln!(
            out,
            "<http://example.org/s{i:02}> <http://example.org/p4> <http://example.org/o{i:02}> ."
        )
        .unwrap();
    }
    // long predicate (> 64 bytes -> truncated stats)
    for i in 0..4 {
        writeln!(
            out,
            "<http://example.org/s{i:02}> <{LONG_PREDICATE}> <http://example.org/o{i:02}> ."
        )
        .unwrap();
    }
    // Named graphs g1 and g2
    for i in 0..4 {
        writeln!(
            out,
            "<http://example.org/s{i:02}> <http://example.org/p1> <http://example.org/o{i:02}> <http://example.org/g1> ."
        )
        .unwrap();
    }
    for i in 0..4 {
        writeln!(
            out,
            "<http://example.org/s{i:02}> <http://example.org/p2> <http://example.org/o{i:02}> <http://example.org/g2> ."
        )
        .unwrap();
    }
    out
}

struct TranscriptEnv {
    recording_store: Arc<RecordingObjectStore>,
    file_maps: HashMap<String, ParquetFileMap>,
    parquet_url: Url,
    reference_nquads: String,
    target_partitions: usize,
}

impl TranscriptEnv {
    async fn new(
        sort_orders: &[&str],
        single_file: bool,
        max_rows_per_file: usize,
    ) -> Self {
        let inner = Arc::new(InMemory::new());
        let recording_store = Arc::new(RecordingObjectStore::new(inner));

        let nquads = build_fixture_nquads();
        recording_store
            .put(&Path::from("input.nq"), PutPayload::from(nquads.clone()))
            .await
            .unwrap();

        let mut config = SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(4)
            .with_option_extension(RdfFusionOptions::default());
        config
            .options_mut()
            .set(
                "datafusion.execution.soft_max_rows_per_output_file",
                &max_rows_per_file.to_string(),
            )
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.max_row_group_size", "8")
            .unwrap();
        config
            .options_mut()
            .set(
                "datafusion.execution.parquet.data_page_row_count_limit",
                "4",
            )
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.write_batch_size", "2")
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.bloom_filter_on_write", "true")
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.bloom_filter_on_read", "true")
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.enable_page_index", "true")
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.pushdown_filters", "true")
            .unwrap();
        // Keep metadata_size_hint tiny so footer reads on small test files don't swallow the whole file.
        config
            .options_mut()
            .set("datafusion.execution.parquet.metadata_size_hint", "8")
            .unwrap();

        let dummy_rdf = RdfFusionContextBuilder::new()
            .with_storage(Arc::new(MemoryQuadStorage::new()))
            .with_session_config(Some(config))
            .build()
            .unwrap();
        let loader_ctx = dummy_rdf.session_context().clone();
        loader_ctx.register_object_store(
            &Url::parse("memory:///").unwrap(),
            Arc::clone(&recording_store) as Arc<dyn ObjectStore>,
        );
        let sort_orders = sort_orders
            .iter()
            .map(|s| s.parse::<RdfSortOrder>().unwrap())
            .collect::<Vec<_>>();
        let loader = RdfParquetLoader::try_new(
            loader_ctx,
            dummy_rdf.create_view(),
            QuadStorageEncodingName::String,
            sort_orders,
        )
        .unwrap();

        let parquet_url = if single_file {
            Url::parse("memory:///dataset.parquet").unwrap()
        } else {
            Url::parse("memory:///dataset/").unwrap()
        };
        loader
            .load(
                RdfInput::try_new(
                    Url::parse("memory:///input.nq").unwrap(),
                    GraphName::DefaultGraph,
                )
                .unwrap(),
                parquet_url.clone(),
            )
            .await
            .unwrap();

        // Build ParquetFileMap for every written Parquet file.
        let mut file_maps = HashMap::new();
        let mut list = recording_store.list(None);
        while let Some(meta) = list.next().await {
            let meta = meta.unwrap();
            let path = meta.location.to_string();
            if path.ends_with(".parquet") {
                let bytes = recording_store
                    .get(&meta.location)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap();
                file_maps.insert(path, ParquetFileMap::from_bytes(&bytes));
            }
        }
        recording_store.take_events();

        Self {
            recording_store,
            file_maps,
            parquet_url,
            reference_nquads: nquads,
            target_partitions: 1,
        }
    }

    /// Sets the number of partitions that the queries are executed with.
    fn with_target_partitions(mut self, target_partitions: usize) -> Self {
        self.target_partitions = target_partitions;
        self
    }

    async fn open_fresh_context(&self) -> RdfFusionContext {
        let mut config = SessionConfig::new()
            .with_target_partitions(self.target_partitions)
            .with_option_extension(RdfFusionOptions::default());
        if self.target_partitions > 1 {
            // DataFusion does not split scans that read few bytes or less than a batch.
            config = config.with_repartition_file_min_size(1).with_batch_size(4);
        }
        config
            .options_mut()
            .set("datafusion.execution.parquet.bloom_filter_on_read", "true")
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.enable_page_index", "true")
            .unwrap();
        config
            .options_mut()
            .set("datafusion.execution.parquet.pushdown_filters", "true")
            .unwrap();
        // Keep metadata_size_hint tiny so footer reads on small test files don't swallow the whole file.
        config
            .options_mut()
            .set("datafusion.execution.parquet.metadata_size_hint", "8")
            .unwrap();

        let session = SessionContext::new_with_config(config.clone());
        session.register_object_store(
            &Url::parse("memory:///").unwrap(),
            Arc::clone(&self.recording_store) as Arc<dyn ObjectStore>,
        );

        let options = ParquetStorageOptions {
            data_cache_enabled: false,
            ..ParquetStorageOptions::default()
        };
        let storage = ParquetQuadStorage::builder(self.parquet_url.clone())
            .with_encoding(QuadStorageEncodingName::String)
            .with_options(options)
            .build(&session.state())
            .await
            .unwrap();

        RdfFusionContextBuilder::new()
            .with_storage(Arc::new(storage))
            .with_session_config(Some(config))
            .with_runtime_env(Some(session.runtime_env()))
            .build()
            .unwrap()
    }

    async fn reference_row_count(&self, sparql: &str) -> usize {
        let mut dataset = Dataset::new();
        for quad in oxrdfio::RdfParser::from_format(oxrdfio::RdfFormat::NQuads)
            .for_slice(self.reference_nquads.as_bytes())
        {
            dataset.insert(&quad.unwrap());
        }
        let mem = Arc::new(MemoryQuadStorage::from_dataset(dataset));
        let ctx = RdfFusionContextBuilder::new()
            .with_storage(mem)
            .with_single_partition_session_config()
            .build()
            .unwrap();
        let query = rdf_fusion_sparql_parser::parse_query(
            &ctx.create_view(),
            sparql,
            &ParserOptions::default(),
        )
        .unwrap();
        let (results, _) = ctx
            .execute_query(&query, QueryOptions::default())
            .await
            .unwrap();
        count_results(results).await
    }

    /// Runs `sparql` on a cold context (fresh metadata cache, no block cache), verifies the
    /// row count against the in-memory reference store, and returns a human-readable transcript.
    async fn run_transcript(&self, sparql: &str) -> String {
        let ctx = self.open_fresh_context().await;
        // Clear any I/O performed while opening storage (e.g., reading dataset.ttl or single-file footer).
        self.recording_store.take_events();

        let query = rdf_fusion_sparql_parser::parse_query(
            &ctx.create_view(),
            sparql,
            &ParserOptions::default(),
        )
        .unwrap();
        let (results, explanation) = ctx
            .execute_query(&query, QueryOptions::default())
            .await
            .unwrap();
        let planning_events = self.recording_store.take_events();

        let result_rows = count_results(results).await;
        let mut execution_events = self.recording_store.take_events();
        if self.target_partitions > 1 {
            // The partitions are executed concurrently.
            execution_events.sort_by(|a, b| a.start().cmp(&b.start()));
        }

        let expected_rows = self.reference_row_count(sparql).await;
        assert_eq!(
            result_rows, expected_rows,
            "Parquet result row count mismatch for query:\n{sparql}"
        );

        let mut out = String::new();
        writeln!(out, "=== Query ===").unwrap();
        writeln!(out, "{sparql}").unwrap();
        writeln!(out).unwrap();

        self.write_io_section(&mut out, "Planning I/O", &planning_events);
        writeln!(out).unwrap();

        writeln!(out, "=== Scan Plan ===").unwrap();
        self.write_scan_plans(&mut out, &explanation.execution_plan);
        writeln!(out).unwrap();

        self.write_io_section(&mut out, "Execution I/O", &execution_events);
        writeln!(out).unwrap();
        writeln!(out, "result_rows: {result_rows}").unwrap();
        out
    }

    fn write_io_section(&self, out: &mut String, title: &str, events: &[IoOp]) {
        writeln!(out, "=== {title} ({} requests) ===", events.len()).unwrap();
        for op in events {
            match op {
                IoOp::GetRange { path, range } => {
                    let desc = self
                        .file_maps
                        .get(path)
                        .map(|m| m.describe_ranges(std::slice::from_ref(range)))
                        .unwrap_or_else(|| "file".to_owned());
                    writeln!(out, "  GET_RANGE  {}  {}", short_path(path), desc).unwrap();
                }
                IoOp::GetRanges { path, ranges } => {
                    let desc = self
                        .file_maps
                        .get(path)
                        .map(|m| m.describe_ranges(ranges))
                        .unwrap_or_else(|| "file".to_owned());
                    writeln!(out, "  GET_RANGES {}  {}", short_path(path), desc).unwrap();
                }
            }
        }
    }

    fn write_scan_plans(&self, out: &mut String, plan: &Arc<dyn ExecutionPlan>) {
        let data_source = plan
            .downcast_ref::<ParquetQuadScanExec>()
            .map(|scan| scan.inner_scan().as_ref())
            .or_else(|| plan.downcast_ref::<DataSourceExec>());
        if let Some(ds) = data_source
            && let Some(config) = ds.data_source().downcast_ref::<FileScanConfig>()
        {
            let predicate = config
                .file_source()
                .filter()
                .map(|p| p.to_string())
                .unwrap_or_else(|| "none".to_owned());
            let stats = StatisticsContext::new()
                .compute(plan.as_ref(), &StatisticsArgs::new())
                .ok();
            let est_rows = stats
                .map(|s| format!("{:?}", s.num_rows))
                .unwrap_or_else(|| "Unknown".to_owned());
            writeln!(out, "  predicate: {predicate}").unwrap();
            writeln!(out, "  estimated_rows: {est_rows}").unwrap();

            let mut any_file = false;
            for (partition, group) in config.file_groups.iter().enumerate() {
                if config.file_groups.len() > 1 {
                    writeln!(out, "  partition {partition}:").unwrap();
                }
                for file in group.iter() {
                    any_file = true;
                    let path = file.object_meta.location.to_string();
                    writeln!(out, "  file: {}", short_path(&path)).unwrap();
                    if let Some(access_plan) = file.extensions.get::<ParquetAccessPlan>()
                    {
                        let rg_rows = self
                            .file_maps
                            .get(&path)
                            .map(|m| m.row_group_rows.as_slice());
                        for (rg_idx, access) in access_plan.inner().iter().enumerate() {
                            let total =
                                rg_rows.and_then(|r| r.get(rg_idx).copied()).unwrap_or(0);
                            match access {
                                RowGroupAccess::Skip => {
                                    writeln!(out, "    RG {rg_idx}: Skip").unwrap();
                                }
                                RowGroupAccess::Scan => {
                                    writeln!(
                                        out,
                                        "    RG {rg_idx}: Scan ({total}/{total} rows)"
                                    )
                                    .unwrap();
                                }
                                RowGroupAccess::Selection(sel) => {
                                    let ranges = selection_ranges(sel);
                                    let selected: usize =
                                        ranges.iter().map(|r| r.end - r.start).sum();
                                    let formatted = ranges
                                        .iter()
                                        .map(|r| format!("{}..{}", r.start, r.end))
                                        .collect::<Vec<_>>()
                                        .join(", ");
                                    writeln!(
                                        out,
                                        "    RG {rg_idx}: Selection([{formatted}]) ({selected}/{total} rows)"
                                    )
                                    .unwrap();
                                }
                            }
                        }
                    } else {
                        writeln!(out, "    (no ParquetAccessPlan)").unwrap();
                    }
                }
            }
            if !any_file {
                writeln!(out, "  files: (all pruned)").unwrap();
            }
        }
        for child in plan.children() {
            self.write_scan_plans(out, child);
        }
    }
}

fn short_path(path: &str) -> String {
    // Strip random write-id prefix inside quad table directories (e.g. `dataset/gpos/<id>_0.parquet` -> `gpos/part_0.parquet`)
    let trimmed = path.strip_prefix("dataset/").unwrap_or(path);
    if let Some((dir, file)) = trimmed.rsplit_once('/')
        && let Some((_, suffix)) = file.rsplit_once('_')
    {
        return format!("{dir}/part_{suffix}");
    }
    trimmed.to_owned()
}

fn selection_ranges(
    sel: &datafusion::parquet::arrow::arrow_reader::RowSelection,
) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut offset = 0;
    for s in sel.iter() {
        if !s.skip {
            ranges.push(offset..offset + s.row_count);
        }
        offset += s.row_count;
    }
    ranges
}

async fn count_results(results: QueryResults) -> usize {
    match results {
        QueryResults::Solutions(mut solutions) => {
            let mut count = 0;
            while let Some(row) = solutions.next().await {
                row.unwrap();
                count += 1;
            }
            count
        }
        _ => panic!("expected Solutions"),
    }
}
