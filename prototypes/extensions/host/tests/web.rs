//! Web applications and APIs of extensions.

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
use common::{Mode, Setup};
use futures::StreamExt;
use futures::stream;
use rdf_fusion_ext_host::web::create_router;
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_usecases::web;
use rdf_fusion_web::AppState;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tower::ServiceExt;

const DATA: &str = "
    PREFIX ex: <http://example.org/>
    ex:a a ex:Person . ex:b a ex:Person . ex:c a ex:City .
";

fn router(engine: &Engine) -> axum::Router {
    let state = AppState {
        store: Arc::new(engine.store().clone()),
        read_only: true,
        union_default_graph: false,
    };
    create_router(engine, state)
}

async fn send(router: &axum::Router, request: Request<Body>) -> (StatusCode, String) {
    let response = router.clone().oneshot(request).await.expect("Infallible");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
    let body = body.expect("Is complete").to_vec();
    (status, String::from_utf8(body).expect("Is text"))
}

async fn get(router: &axum::Router, path: &str) -> (StatusCode, String) {
    let request = Request::get(path).body(Body::empty());
    send(router, request.expect("Valid request")).await
}

async fn statistics(mode: Mode) -> axum::Router {
    let setup = Setup::new(mode, "ext_web", web::register).with_data(DATA);
    router(&setup.build().await)
}

#[tokio::test(flavor = "multi_thread")]
async fn api_queries_the_host() {
    for mode in Mode::ALL {
        let router = statistics(mode).await;
        let (status, body) = get(&router, "/extensions/statistics/classes").await;
        assert_eq!(status, StatusCode::OK, "{mode:?}: {body}");
        let expected = "[{\"class\":\"http://example.org/Person\",\"count\":2},\
            {\"class\":\"http://example.org/City\",\"count\":1}]";
        assert_eq!(body, expected, "{mode:?}");

        let (status, body) = get(&router, "/extensions/statistics/export").await;
        assert_eq!(status, StatusCode::OK, "{mode:?}");
        assert_eq!(body.lines().count(), 3, "{mode:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_and_panics_do_not_affect_the_host() {
    for mode in [Mode::Dynamic] {
        let router = statistics(mode).await;
        let (status, body) = get(&router, "/extensions/statistics/panic").await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body, "");
        let (status, _) = get(&router, "/extensions/statistics/missing").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = get(&router, "/extensions/missing/").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = get(&router, "/extensions/statistics").await;
        assert_eq!(status, StatusCode::TEMPORARY_REDIRECT);
        let (status, _) = get(&router, "/extensions/statistics/classes").await;
        assert_eq!(status, StatusCode::OK);
    }
}

/// The body is neither collected by the host nor by the extension, and dropping the response stops
/// reading the request.
#[tokio::test(flavor = "multi_thread")]
async fn bodies_are_streamed_and_cancelled() {
    for mode in Mode::ALL {
        let router = statistics(mode).await;
        let produced = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&produced);
        let infinite = stream::repeat_with(move || {
            counter.fetch_add(1, Ordering::Relaxed);
            Ok::<_, std::convert::Infallible>(Bytes::from_static(b"chunk"))
        });
        let request = Request::post("/extensions/statistics/echo?a=b")
            .body(Body::from_stream(infinite))
            .expect("Valid request");
        let response = router.clone().oneshot(request).await.expect("Infallible");
        let mut body = response.into_body().into_data_stream();
        for _ in 0..3 {
            let chunk = body.next().await.expect("Is infinite").expect("Is valid");
            assert_eq!(chunk, Bytes::from_static(b"chunk"));
        }
        assert_eq!(produced.load(Ordering::Relaxed), 3, "{mode:?}");
        drop(body);
        assert_eq!(Arc::strong_count(&produced), 1, "{mode:?}");
    }
}

#[tokio::test]
async fn two_handlers_with_the_same_name() {
    let builder = EngineBuilder::new().expect("Valid environment");
    let builder = builder
        .with_static("first", web::register)
        .with_static("second", web::register);
    let Err(error) = builder.build().await else {
        panic!("The name is ambiguous");
    };
    assert!(error.to_string().contains("used twice"), "{error}");
}

/// The extension in `outside/yasgui`. It must be built with `npm ci && cargo build --release`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "Requires npm and a separate build"]
async fn yasgui() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../outside/yasgui/target/release/libext_yasgui.so");
    let engine = Setup::new(Mode::Static, "", |_, _| Ok(()))
        .with(|builder| builder.with_library(path))
        .with_data(DATA)
        .build()
        .await;
    let router = router(&engine);

    let request = Request::get("/extensions/yasgui/").body(Body::empty());
    let response = router
        .clone()
        .oneshot(request.expect("Valid request"))
        .await;
    let response = response.expect("Infallible");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .contains_key(header::CONTENT_SECURITY_POLICY)
    );

    let complete = "/extensions/yasgui/complete/class";
    let (_, body) = get(&router, &format!("{complete}?text=%3CPER")).await;
    assert_eq!(body, "[\"http://example.org/Person\"]");
    // The text cannot change the query.
    let text = "%22)%20%7C%7C%20CONTAINS(%22a%22,%22a%5C";
    let (status, body) = get(&router, &format!("{complete}?text={text}")).await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "[]"));
}
