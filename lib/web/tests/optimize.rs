//! Tests for the repository optimize endpoint and the `optimize` flag on the data endpoint.

use async_trait::async_trait;
use axum::http::StatusCode;
use axum_test::TestServer;
use datafusion::execution::SessionState;
use rdf_fusion::common::StorageError;
use rdf_fusion::encoding::QuadStorageEncoding;
use rdf_fusion::encoding::object_id::ObjectIdDictionary;
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::extensions::storage::{
    OptimizeMode, QuadStorage, QuadStorageSnapshot, QuadStorageTransaction,
};
use rdf_fusion::storage::memory::MemoryQuadStorage;
use rdf_fusion::store::Store;
use rdf_fusion_web::{AppState, create_router};
use std::sync::{Arc, Mutex};

const OPTIMIZE_PATH: &str = "/repositories/default/optimize";
const DATA_PATH: &str = "/repositories/default/data";
const SAMPLE_TURTLE: &str = r#"<http://example.org/s> <http://example.org/p> "hello" ."#;

/// Wrapper around [`MemoryQuadStorage`] that records every [`QuadStorage::optimize`] call and can
/// optionally simulate a storage error on optimize.
#[derive(Clone)]
struct RecordingQuadStorage {
    inner: MemoryQuadStorage,
    optimize_calls: Arc<Mutex<Vec<OptimizeMode>>>,
    fail_optimize: bool,
}

impl RecordingQuadStorage {
    fn new(fail_optimize: bool) -> (Self, Arc<Mutex<Vec<OptimizeMode>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let storage = Self {
            inner: MemoryQuadStorage::new(),
            optimize_calls: Arc::clone(&calls),
            fail_optimize,
        };
        (storage, calls)
    }
}

#[async_trait]
impl QuadStorage for RecordingQuadStorage {
    fn encoding(&self) -> QuadStorageEncoding {
        self.inner.encoding()
    }

    fn object_id_mapping(&self) -> Option<Arc<dyn ObjectIdDictionary>> {
        self.inner.object_id_mapping()
    }

    async fn snapshot(&self) -> Result<Arc<dyn QuadStorageSnapshot>, StorageError> {
        self.inner.snapshot().await
    }

    async fn begin_transaction(
        &self,
        session: &SessionState,
    ) -> Result<Box<dyn QuadStorageTransaction>, StorageError> {
        self.inner.begin_transaction(session).await
    }

    async fn optimize(
        &self,
        state: &SessionState,
        mode: OptimizeMode,
    ) -> Result<(), StorageError> {
        self.optimize_calls.lock().unwrap().push(mode);
        if self.fail_optimize {
            return Err(StorageError::Other("simulated optimize failure".into()));
        }
        self.inner.optimize(state, mode).await
    }

    async fn validate(&self, state: &SessionState) -> Result<(), StorageError> {
        self.inner.validate(state).await
    }
}

fn create_recording_server(
    read_only: bool,
    fail_optimize: bool,
) -> (TestServer, Arc<Store>, Arc<Mutex<Vec<OptimizeMode>>>) {
    let (storage, calls) = RecordingQuadStorage::new(fail_optimize);
    let store: Store = RdfFusionContextBuilder::default()
        .with_storage(Arc::new(storage))
        .try_into()
        .expect("building store with RecordingQuadStorage should succeed");
    let store = Arc::new(store);
    let server = TestServer::new(create_router(AppState {
        store: Arc::clone(&store),
        read_only,
        union_default_graph: false,
    }));
    (server, store, calls)
}

#[tokio::test]
async fn test_optimize_default_mode_is_auto() {
    let (server, _, calls) = create_recording_server(false, false);

    let response = server.post(OPTIMIZE_PATH).await;

    response.assert_status(StatusCode::NO_CONTENT);
    assert!(response.text().is_empty());
    assert_eq!(*calls.lock().unwrap(), vec![OptimizeMode::Auto]);
}

#[tokio::test]
async fn test_optimize_explicit_auto_and_full() {
    let (server, _, calls) = create_recording_server(false, false);

    let response = server
        .post(OPTIMIZE_PATH)
        .add_query_param("mode", "auto")
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    let response = server
        .post(OPTIMIZE_PATH)
        .add_query_param("mode", "full")
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    assert_eq!(
        *calls.lock().unwrap(),
        vec![OptimizeMode::Auto, OptimizeMode::Full]
    );
}

#[tokio::test]
async fn test_optimize_invalid_mode_is_bad_request() {
    let (server, _, calls) = create_recording_server(false, false);

    for invalid in ["none", "minor", "AUTO", "invalid"] {
        let response = server
            .post(OPTIMIZE_PATH)
            .add_query_param("mode", invalid)
            .expect_failure()
            .await;
        response.assert_status(StatusCode::BAD_REQUEST);
    }

    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_optimize_read_only_is_forbidden() {
    let (server, _, calls) = create_recording_server(true, false);

    let response = server.post(OPTIMIZE_PATH).expect_failure().await;

    response.assert_status(StatusCode::FORBIDDEN);
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_optimize_storage_error_is_internal_server_error() {
    let (server, _, calls) = create_recording_server(false, true);

    let response = server
        .post(OPTIMIZE_PATH)
        .add_query_param("mode", "full")
        .expect_failure()
        .await;

    response.assert_status(StatusCode::INTERNAL_SERVER_ERROR);
    response.assert_text_contains("Could not optimize the store");
    assert_eq!(*calls.lock().unwrap(), vec![OptimizeMode::Full]);
}

#[tokio::test]
async fn test_data_post_optimize_default_is_auto() {
    let (server, store, calls) = create_recording_server(false, false);

    let response = server
        .post(DATA_PATH)
        .content_type("text/turtle")
        .bytes(SAMPLE_TURTLE.into())
        .await;

    response.assert_status(StatusCode::NO_CONTENT);
    assert_eq!(store.len().await.unwrap(), 1);
    assert_eq!(*calls.lock().unwrap(), vec![OptimizeMode::Auto]);
}

#[tokio::test]
async fn test_data_post_optimize_none_skips_optimize() {
    let (server, store, calls) = create_recording_server(false, false);

    let response = server
        .post(DATA_PATH)
        .add_query_param("optimize", "none")
        .content_type("text/turtle")
        .bytes(SAMPLE_TURTLE.into())
        .await;

    response.assert_status(StatusCode::NO_CONTENT);
    assert_eq!(store.len().await.unwrap(), 1);
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_data_post_optimize_auto_and_full() {
    let (server, store, calls) = create_recording_server(false, false);

    let response = server
        .post(DATA_PATH)
        .add_query_param("optimize", "auto")
        .content_type("text/turtle")
        .bytes(SAMPLE_TURTLE.into())
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    let response = server
        .post(DATA_PATH)
        .add_query_param("optimize", "full")
        .content_type("text/turtle")
        .bytes(r#"<http://example.org/s2> <http://example.org/p> "world" ."#.into())
        .await;
    response.assert_status(StatusCode::NO_CONTENT);

    assert_eq!(store.len().await.unwrap(), 2);
    assert_eq!(
        *calls.lock().unwrap(),
        vec![OptimizeMode::Auto, OptimizeMode::Full]
    );
}

#[tokio::test]
async fn test_data_post_invalid_optimize_param_is_bad_request() {
    let (server, store, calls) = create_recording_server(false, false);

    let response = server
        .post(DATA_PATH)
        .add_query_param("optimize", "invalid")
        .content_type("text/turtle")
        .bytes(SAMPLE_TURTLE.into())
        .expect_failure()
        .await;

    response.assert_status(StatusCode::BAD_REQUEST);
    assert_eq!(store.len().await.unwrap(), 0);
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn test_data_post_read_only_is_forbidden() {
    let (server, store, calls) = create_recording_server(true, false);

    let response = server
        .post(DATA_PATH)
        .add_query_param("optimize", "none")
        .content_type("text/turtle")
        .bytes(SAMPLE_TURTLE.into())
        .expect_failure()
        .await;

    response.assert_status(StatusCode::FORBIDDEN);
    assert_eq!(store.len().await.unwrap(), 0);
    assert!(calls.lock().unwrap().is_empty());
}
