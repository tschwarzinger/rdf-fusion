//! Custom functions, aggregates, and datatypes, compiled in and loaded at runtime.

mod common;

use common::{Mode, Setup};
use rdf_fusion_ext_sdk::functions::CallMode;

const DATA: &str = r#"
@prefix ex: <http://example.org/> .
@prefix geo: <http://www.opengis.net/ont/geosparql#> .
ex:a ex:name "Spiderman" ; ex:age 1 ; ex:at "POINT(0 0)"^^geo:wktLiteral .
ex:b ex:name "spider man" ; ex:age 10.5 ; ex:at "POINT(3 4)"^^geo:wktLiteral .
ex:c ex:name "Batman"@en ; ex:age 3 ; ex:at "POINT(-1 0)"^^geo:wktLiteral .
ex:d ex:name 5 .
"#;

fn setup(mode: Mode) -> Setup {
    Setup::new(mode, "ext_functions", |registrar, services| {
        rdf_fusion_ext_usecases::functions::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::geo::register(registrar, services)
    })
    .with_data(DATA)
}

async fn assert_all(query: &str, expected: &str) {
    for mode in Mode::ALL {
        for call_mode in [CallMode::DataFusionFfi, CallMode::Kernel] {
            let result = setup(mode).with_call_mode(call_mode).query(query).await;
            assert_eq!(result.trim(), expected.trim(), "{mode:?} {call_mode:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn similarity_of_columns_and_constants() {
    assert_all(
        "PREFIX ex: <http://example.org/>
        SELECT ?name (<http://example.org/ext/similarity>(?name, \"Spiderman\") AS ?s) {
            ?x ex:name ?name
        } ORDER BY ?x",
        "name,s\nSpiderman,1\nspider man,0.8235294117647058\nBatman,0.3076923076923077\n5,",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn median_with_and_without_groups() {
    assert_all(
        "PREFIX ex: <http://example.org/>
        SELECT (<http://example.org/ext/median>(?age) AS ?m) { ?x ex:age ?age }",
        "m\n3",
    )
    .await;
    assert_all(
        "PREFIX ex: <http://example.org/>
        SELECT ?p (<http://example.org/ext/median>(?o) AS ?m) { ?x ?p ?o }
        GROUP BY ?p ORDER BY ?p",
        "p,m\nhttp://example.org/age,3\nhttp://example.org/at,\nhttp://example.org/name,5",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn custom_datatype() {
    // Covers the conversion from and to plain terms, comparisons, sorting, and a function on the
    // custom family.
    assert_all(
        "PREFIX ex: <http://example.org/>
        SELECT ?at (<http://example.org/ext/distance>(?at, ?other) AS ?d) {
            ?x ex:at ?at . ex:a ex:at ?other
        } ORDER BY ?at",
        "at,d\nPOINT(-1 0),1\nPOINT(0 0),0\nPOINT(3 4),5",
    )
    .await;
    assert_all(
        "PREFIX ex: <http://example.org/>
        PREFIX geo: <http://www.opengis.net/ont/geosparql#>
        SELECT ?x { ?x ex:at ?at FILTER(?at = \"POINT(3.0 4.0)\"^^geo:wktLiteral) }",
        "x\nhttp://example.org/b",
    )
    .await;
}
