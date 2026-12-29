use crate::storage::delta::{
    create_context, create_test_log_store, create_test_session_context, populate_storage,
};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionConfig;
use datafusion::prelude::SessionContext;
use deltalake::logstore::{StorageConfig, logstore_with};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use rdf_fusion_common::NamedNodeRef;
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_common::quads::{COL_GRAPH, COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_encoding::EncodingArray;
use rdf_fusion_encoding::QuadStorageEncodingName;
use rdf_fusion_encoding::plain_term::{PlainTermArrayElementBuilder, PlainTermEncoding};
use rdf_fusion_extensions::storage::{OptimizeMode, QuadStorage};
use rdf_fusion_storage::quad_tables::QuadTableName;
use rdf_fusion_storage_deltalake::DeltaQuadsStorage;
use rdf_fusion_storage_deltalake::{DeltaQuadsStorageBuilder, LoadMode};
use std::sync::Arc;
use url::Url;

#[tokio::test]
async fn test_reload_storage_object_id() {
    let log_store = create_test_log_store();

    // 1. Create and populate storage
    {
        let storage = Arc::new(
            DeltaQuadsStorageBuilder::new()
                .with_log_store(Arc::clone(&log_store))
                .with_encoding(QuadStorageEncodingName::ObjectId)
                .build()
                .await
                .unwrap(),
        );
        populate_storage(Arc::clone(&storage), "http://example.org/s1").await;
    }

    // 2. Reload and verify
    {
        let ctx = create_test_session_context(&log_store);

        let storage = DeltaQuadsStorage::try_load(&ctx.state(), Arc::clone(&log_store))
            .await
            .unwrap();

        let mapping = storage
            .delta_object_id_mapping()
            .expect("Should have an object id mapping");
        assert_eq!(
            mapping
                .dictionary()
                .snapshot()
                .await
                .unwrap()
                .len()
                .await
                .unwrap(),
            3
        );
        assert_eq!(storage.log().version().await, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_reload_storage_plain_term() {
    let log_store = create_test_log_store();
    let session = SessionStateBuilder::new().build();

    // 1. Create and populate storage
    {
        let storage = Arc::new(
            DeltaQuadsStorageBuilder::new()
                .with_log_store(Arc::clone(&log_store))
                .with_encoding(QuadStorageEncodingName::PlainTerm)
                .build()
                .await
                .unwrap(),
        );

        populate_storage(storage, "http://example.org/s1").await;
    }

    // 2. Reload and verify
    {
        let storage = DeltaQuadsStorage::try_load(&session, Arc::clone(&log_store))
            .await
            .unwrap();

        assert_eq!(storage.log().version().await, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_reload_storage_with_quad_table_and_optimize() {
    let log_store = create_test_log_store();
    let session = SessionStateBuilder::new().build();

    // 1. Create storage with quad tables
    {
        let storage = Arc::new(
            DeltaQuadsStorageBuilder::new()
                .with_log_store(Arc::clone(&log_store))
                .with_encoding(QuadStorageEncodingName::PlainTerm)
                .with_quad_tables(vec![QuadTableName::GSPO])
                .build()
                .await
                .unwrap(),
        );

        populate_storage(Arc::clone(&storage), "http://example.org/s1").await;

        let ctx = create_context(
            Arc::clone(&storage) as Arc<dyn QuadStorage>,
            Arc::clone(&log_store),
        );
        storage
            .optimize(&ctx.state(), OptimizeMode::Auto)
            .await
            .unwrap();
    }

    // 2. Reload, add more data, and optimize again
    {
        let storage = Arc::new(
            DeltaQuadsStorage::try_load(&session, Arc::clone(&log_store))
                .await
                .unwrap(),
        );

        populate_storage(Arc::clone(&storage), "http://example.org/s2").await;

        let ctx = create_context(
            Arc::clone(&storage) as Arc<dyn QuadStorage>,
            Arc::clone(&log_store),
        );
        storage
            .optimize(&ctx.state(), OptimizeMode::Auto)
            .await
            .unwrap();
        assert_eq!(storage.log().version().await, 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_load_storage_object_id() {
    let log_store = create_test_log_store();

    // 1. Create and populate storage
    {
        let storage = Arc::new(
            DeltaQuadsStorageBuilder::new()
                .with_log_store(Arc::clone(&log_store))
                .with_encoding(QuadStorageEncodingName::ObjectId)
                .build()
                .await
                .unwrap(),
        );

        populate_storage(Arc::clone(&storage), "http://example.org/s1").await;
    }

    // 2. Reload and verify
    {
        let ctx = create_test_session_context(&log_store);

        let storage = DeltaQuadsStorage::try_load(&ctx.state(), Arc::clone(&log_store))
            .await
            .unwrap();

        assert!(storage.delta_object_id_mapping().is_some());
        assert_eq!(storage.log().version().await, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::disallowed_methods)]
async fn test_concurrent_dictionary_inserts() {
    let object_store = Arc::new(InMemory::new());
    let base_url = Url::parse("memory:///").unwrap();

    // 1. Initialize first instance to create the delta tables
    let log_store_1 = logstore_with(
        Arc::clone(&object_store) as Arc<dyn ObjectStore>,
        &base_url,
        StorageConfig::default(),
    )
    .unwrap();
    let storage_1 = Arc::new(
        DeltaQuadsStorageBuilder::new()
            .with_log_store(log_store_1)
            .with_encoding(QuadStorageEncodingName::ObjectId)
            .build()
            .await
            .unwrap(),
    );
    // Drop to ensure no lingering locks
    drop(storage_1);

    // 2. Now spawn 10 concurrent tasks that each have their own separated LocalObjectIdDictionary trait
    let num_tasks = 10;
    let mut handles = Vec::new();

    for task_id in 0..num_tasks {
        let os_clone = Arc::clone(&object_store);
        let url_clone = base_url.clone();

        handles.push(tokio::spawn(async move {
            let log_store = logstore_with(
                os_clone as Arc<dyn ObjectStore>,
                &url_clone,
                StorageConfig::default(),
            )
            .unwrap();
            let ctx = create_test_session_context(&log_store);
            let storage = Arc::new(
                DeltaQuadsStorage::try_load(&ctx.state(), Arc::clone(&log_store))
                    .await
                    .unwrap(),
            );

            for batch_idx in 0..5 {
                let context = create_context(
                    Arc::clone(&storage) as Arc<dyn QuadStorage>,
                    Arc::clone(&log_store),
                );
                let transaction =
                    storage.begin_transaction(&context.state()).await.unwrap();
                let df = create_bulk_quads(&context, task_id, batch_idx);
                transaction.insert(df).await.unwrap();
                transaction.commit().await.unwrap();
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    // 3. Verify the results
    let log_store = logstore_with(
        Arc::clone(&object_store) as Arc<dyn ObjectStore>,
        &base_url,
        StorageConfig::default(),
    )
    .unwrap();
    let ctx = create_test_session_context(&log_store);
    let storage = DeltaQuadsStorage::try_load(&ctx.state(), log_store)
        .await
        .unwrap();

    let mapping = storage.delta_object_id_mapping().unwrap();
    let local_dict = mapping.dictionary().snapshot().await.unwrap();

    // 10 overlapping_subj, 1 predicate, 500 unique objects (10 tasks * 5 batches * 10 objects)
    let expected_unique_terms = 10 + 1 + 500;

    assert_eq!(
        local_dict.len().await.unwrap(),
        expected_unique_terms as u64
    );
    assert_eq!(local_dict.read_claimed_object_ids().await.unwrap(), None);
}

fn create_bulk_quads(
    ctx: &SessionContext,
    task_id: usize,
    batch_idx: usize,
) -> datafusion::dataframe::DataFrame {
    let data_type = PlainTermEncoding::data_type().clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new(COL_GRAPH, data_type.clone(), true),
        Field::new(COL_SUBJECT, data_type.clone(), true),
        Field::new(COL_PREDICATE, data_type.clone(), true),
        Field::new(COL_OBJECT, data_type, true),
    ]));
    let mut graph_builder = PlainTermArrayElementBuilder::new();
    let mut subject_builder = PlainTermArrayElementBuilder::new();
    let mut predicate_builder = PlainTermArrayElementBuilder::new();
    let mut object_builder = PlainTermArrayElementBuilder::new();

    for i in 0..10 {
        graph_builder.append_null();
        let overlapping_subj = format!("http://example.org/overlapping_subj_{i}");
        let unique_obj =
            format!("http://example.org/task_{task_id}_batch_{batch_idx}_obj_{i}");
        subject_builder.append_named_node(NamedNodeRef::new_unchecked(&overlapping_subj));
        predicate_builder
            .append_named_node(NamedNodeRef::new_unchecked("http://example.org/p"));
        object_builder.append_named_node(NamedNodeRef::new_unchecked(&unique_obj));
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(graph_builder.finish().into_array_ref()),
            Arc::new(subject_builder.finish().into_array_ref()),
            Arc::new(predicate_builder.finish().into_array_ref()),
            Arc::new(object_builder.finish().into_array_ref()),
        ],
    )
    .unwrap();

    ctx.read_batch(batch).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_parallel_encoding_streams() {
    let object_store = Arc::new(InMemory::new());
    let base_url = Url::parse("memory:///").unwrap();

    let log_store = logstore_with(
        Arc::clone(&object_store) as Arc<dyn ObjectStore>,
        &base_url,
        StorageConfig::default(),
    )
    .unwrap();
    let storage = Arc::new(
        DeltaQuadsStorageBuilder::new()
            .with_log_store(Arc::clone(&log_store))
            .with_encoding(QuadStorageEncodingName::ObjectId)
            .build()
            .await
            .unwrap(),
    );

    // Create a context and register planners
    let ctx = create_context(
        Arc::clone(&storage) as Arc<dyn QuadStorage>,
        Arc::clone(&log_store),
    );

    let transaction = storage.begin_transaction(&ctx.state()).await.unwrap();

    // Generate 10,000 quads, enough to distribute across partitions
    let mut graph_builder = PlainTermArrayElementBuilder::new();
    let mut subject_builder = PlainTermArrayElementBuilder::new();
    let mut predicate_builder = PlainTermArrayElementBuilder::new();
    let mut object_builder = PlainTermArrayElementBuilder::new();

    for i in 0..10_000 {
        graph_builder.append_null();
        subject_builder.append_named_node(NamedNodeRef::new_unchecked(&format!(
            "http://example.org/s_{}",
            i % 100
        )));
        predicate_builder
            .append_named_node(NamedNodeRef::new_unchecked("http://example.org/p"));
        object_builder.append_named_node(NamedNodeRef::new_unchecked(&format!(
            "http://example.org/o_{i}",
        )));
    }

    let data_type = PlainTermEncoding::data_type().clone();
    let schema = Arc::new(Schema::new(vec![
        Field::new(COL_GRAPH, data_type.clone(), true),
        Field::new(COL_SUBJECT, data_type.clone(), true),
        Field::new(COL_PREDICATE, data_type.clone(), true),
        Field::new(COL_OBJECT, data_type, true),
    ]));

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(graph_builder.finish().into_array_ref()),
            Arc::new(subject_builder.finish().into_array_ref()),
            Arc::new(predicate_builder.finish().into_array_ref()),
            Arc::new(object_builder.finish().into_array_ref()),
        ],
    )
    .unwrap();

    // We repartition the dataframe so we have 4 partitions
    let df = ctx
        .read_batch(batch)
        .unwrap()
        .repartition(datafusion::logical_expr::Partitioning::RoundRobinBatch(4))
        .unwrap();

    transaction.insert(df).await.unwrap();
    transaction.commit().await.unwrap();

    let mapping = storage.delta_object_id_mapping().unwrap();
    let snapshot = storage.snapshot().await.unwrap();
    let quads_len = snapshot.len(&ctx.state()).await.unwrap();
    assert_eq!(quads_len, 10_000, "Quads table should have 10_000 rows");

    let local_dict = mapping.dictionary().snapshot().await.unwrap();

    // 100 unique subjects + 1 predicate + 10_000 objects = 10101
    assert_eq!(local_dict.len().await.unwrap(), 10101);
}

/// Creates a [`SessionContext`] whose local object id dictionaries are stored in `work_dir`.
fn create_session_with_work_dir(work_dir: &std::path::Path) -> SessionContext {
    let mut options = RdfFusionOptions::default();
    options.local.work_dir = Some(work_dir.to_string_lossy().into_owned());
    SessionContext::new_with_config(SessionConfig::new().with_option_extension(options))
}

/// Creates or loads a Delta storage with object ids in `directory` on the local file system.
async fn create_local_storage(
    directory: &std::path::Path,
    session: &SessionContext,
) -> Arc<DeltaQuadsStorage> {
    Arc::new(try_create_local_storage(directory, session).await.unwrap())
}

async fn try_create_local_storage(
    directory: &std::path::Path,
    session: &SessionContext,
) -> Result<DeltaQuadsStorage, String> {
    std::fs::create_dir_all(directory).unwrap();
    let url = Url::from_directory_path(directory).unwrap();
    let log_store = logstore_with(
        Arc::new(LocalFileSystem::new()) as Arc<dyn ObjectStore>,
        &url,
        StorageConfig::default(),
    )
    .unwrap();
    DeltaQuadsStorageBuilder::new()
        .with_log_store(log_store)
        .with_encoding(QuadStorageEncodingName::ObjectId)
        .with_load_mode(LoadMode::Load(Box::new(session.state())))
        .build()
        .await
        .map_err(|error| error.to_string())
}

async fn local_dictionary_len(storage: &DeltaQuadsStorage) -> u64 {
    storage
        .delta_object_id_mapping()
        .expect("Should have an object id mapping")
        .dictionary()
        .snapshot()
        .await
        .unwrap()
        .len()
        .await
        .unwrap()
}

fn count_local_dictionaries(work_dir: &std::path::Path) -> usize {
    std::fs::read_dir(work_dir.join("dictionaries"))
        .unwrap()
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_dictionary_is_not_reused_for_recreated_storage() {
    let work_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let store_dir = data_dir.path().join("store");
    let session = create_session_with_work_dir(work_dir.path());

    let storage = create_local_storage(&store_dir, &session).await;
    populate_storage(Arc::clone(&storage), "http://example.org/s1").await;
    assert_eq!(local_dictionary_len(&storage).await, 3);
    drop(storage);
    assert_eq!(count_local_dictionaries(work_dir.path()), 1);

    // A new storage at the same location must not see the terms of the deleted one.
    std::fs::remove_dir_all(&store_dir).unwrap();
    let storage = create_local_storage(&store_dir, &session).await;
    assert_eq!(local_dictionary_len(&storage).await, 0);
    populate_storage(Arc::clone(&storage), "http://example.org/s2").await;
    drop(storage);
    assert_eq!(count_local_dictionaries(work_dir.path()), 2);

    let storage = create_local_storage(&store_dir, &session).await;
    assert_eq!(local_dictionary_len(&storage).await, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_local_dictionary_in_use_is_an_error() {
    let work_dir = tempfile::tempdir().unwrap();
    let data_dir = tempfile::tempdir().unwrap();
    let store_dir = data_dir.path().join("store");
    let session = create_session_with_work_dir(work_dir.path());

    let storage = create_local_storage(&store_dir, &session).await;
    populate_storage(Arc::clone(&storage), "http://example.org/s1").await;

    // The first storage still uses the local dictionary on disk.
    let error = try_create_local_storage(&store_dir, &session)
        .await
        .err()
        .expect("opening the storage should fail");
    assert!(
        error.contains("Cannot open the local dictionary"),
        "{error}"
    );
}

#[tokio::test]
async fn test_builder_encoding_detection_and_mismatch() {
    let session = SessionStateBuilder::new().build();

    // 1. A new store without an explicit encoding defaults to ObjectId.
    let default_log_store = create_test_log_store();
    let default_storage = DeltaQuadsStorageBuilder::new()
        .with_log_store(Arc::clone(&default_log_store))
        .with_load_mode(LoadMode::Load(Box::new(session.clone())))
        .build()
        .await
        .unwrap();
    assert_eq!(
        default_storage.storage_encoding().name(),
        QuadStorageEncodingName::ObjectId
    );
    drop(default_storage);

    // Opening the existing ObjectId store without specifying an encoding succeeds.
    let reloaded = DeltaQuadsStorageBuilder::new()
        .with_log_store(Arc::clone(&default_log_store))
        .with_load_mode(LoadMode::Load(Box::new(session.clone())))
        .build()
        .await
        .unwrap();
    assert_eq!(
        reloaded.storage_encoding().name(),
        QuadStorageEncodingName::ObjectId
    );
    drop(reloaded);

    // Opening the existing ObjectId store with a mismatched encoding fails.
    let err = DeltaQuadsStorageBuilder::new()
        .with_log_store(Arc::clone(&default_log_store))
        .with_load_mode(LoadMode::Load(Box::new(session.clone())))
        .with_encoding(QuadStorageEncodingName::String)
        .build()
        .await
        .err()
        .expect("mismatched encoding should fail");
    assert!(err.to_string().contains("ObjectId"), "{err}");

    // 2. An existing String store is detected automatically when no encoding is provided.
    let string_log_store = create_test_log_store();
    let string_storage = DeltaQuadsStorageBuilder::new()
        .with_log_store(Arc::clone(&string_log_store))
        .with_encoding(QuadStorageEncodingName::String)
        .build()
        .await
        .unwrap();
    assert_eq!(
        string_storage.storage_encoding().name(),
        QuadStorageEncodingName::String
    );
    drop(string_storage);

    let detected = DeltaQuadsStorageBuilder::new()
        .with_log_store(Arc::clone(&string_log_store))
        .with_load_mode(LoadMode::Load(Box::new(session.clone())))
        .build()
        .await
        .unwrap();
    assert_eq!(
        detected.storage_encoding().name(),
        QuadStorageEncodingName::String
    );

    // Opening the existing String store with a mismatched encoding fails.
    let err = DeltaQuadsStorageBuilder::new()
        .with_log_store(Arc::clone(&string_log_store))
        .with_load_mode(LoadMode::Load(Box::new(session)))
        .with_encoding(QuadStorageEncodingName::ObjectId)
        .build()
        .await
        .err()
        .expect("mismatched encoding should fail");
    assert!(err.to_string().contains("String"), "{err}");
}
