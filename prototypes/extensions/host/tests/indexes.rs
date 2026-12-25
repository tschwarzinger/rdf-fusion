//! Index tables, materialized views, and search, compiled in and loaded at runtime.

mod common;

use common::{Mode, Setup, csv};
use datafusion::physical_plan::displayable;
use rdf_fusion_ext_host::Engine;
use rdf_fusion_ext_host::storage::{Maintenance, RefreshOutcome};

const DATA: &str = r#"
@prefix ex: <http://example.org/> .
@prefix geo: <http://www.opengis.net/ont/geosparql#> .
ex:a ex:name "Alice Smith" ; ex:age 30 ; ex:knows ex:b , ex:c ; ex:at "POINT(0 0)"^^geo:wktLiteral .
ex:b ex:name "Bob Smith" ; ex:age 40 ; ex:knows ex:c ; ex:at "POINT(3 4)"^^geo:wktLiteral .
ex:c ex:name "Carol" , "Caroline" ; ex:age 50 ; ex:at "POINT(10 10)"^^geo:wktLiteral .
ex:d ex:name "No Age" ; ex:at "invalid"^^geo:wktLiteral .
"#;

const PREFIX: &str = "PREFIX ex: <http://example.org/>
    PREFIX ext: <http://example.org/ext/>
    PREFIX geo: <http://www.opengis.net/ont/geosparql#> ";

fn setup(mode: Mode) -> Setup {
    let setup = Setup::new(mode, "ext_indexes", |registrar, services| {
        rdf_fusion_ext_usecases::property_table::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::geometry_index::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::search::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::view::register(registrar, services)
    });
    let functions = match mode {
        Mode::Static => setup.with(|builder| {
            builder.with_static("functions", |registrar, services| {
                rdf_fusion_ext_usecases::functions::register(
                    registrar,
                    services.clone(),
                )?;
                rdf_fusion_ext_usecases::geo::register(registrar, services)
            })
        }),
        Mode::Dynamic => {
            setup.with(|builder| builder.with_library(common::library("ext_functions")))
        }
    };
    functions.with_data(DATA).with(|builder| {
        builder
            .with_index(
                "property-table",
                "http://example.org/name http://example.org/age",
            )
            .with_index("geometry-index", "http://example.org/at")
            .with_index("text-index", "http://example.org/name")
            .with_index(
                "path-view",
                "http://example.org/knows http://example.org/name",
            )
    })
}

async fn plan(engine: &Engine, query: &str) -> String {
    let (_, plan) = engine.explain(query).await.expect("Valid query");
    displayable(plan.as_ref()).indent(false).to_string()
}

/// Checks the result, and whether the plan contains the scan of an index.
async fn check(engine: &Engine, query: &str, scan: &str, expected: &str) {
    let query = format!("{PREFIX} {query}");
    let plan = plan(engine, &query).await;
    assert!(plan.contains(scan), "{scan} is missing in\n{plan}");
    assert_eq!(csv(engine, &query).await.trim(), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn property_table_answers_stars() {
    for mode in Mode::ALL {
        let engine = setup(mode).build().await;
        // Without a selective condition, with all combinations of multiple values.
        check(
            &engine,
            "SELECT ?x ?name ?age { ?x ex:name ?name ; ex:age ?age } ORDER BY ?name",
            "PropertyTable",
            "x,name,age\nhttp://example.org/a,Alice Smith,30\n\
             http://example.org/b,Bob Smith,40\nhttp://example.org/c,Carol,50\n\
             http://example.org/c,Caroline,50",
        )
        .await;
        // Together with patterns and filters that the table does not know.
        check(
            &engine,
            "SELECT ?name { ex:a ex:knows ?x . ?x ex:name ?name ; ex:age ?age FILTER(?age > 45) }
             ORDER BY ?name",
            "PropertyTable",
            "name\nCarol\nCaroline",
        )
        .await;
        check(
            &engine,
            "SELECT ?name ?age { ex:b ex:name ?name ; ex:age ?age }",
            "PropertyTable",
            "name,age\nBob Smith,40",
        )
        .await;
        check(
            &engine,
            "SELECT ?name ?age { ex:unknown ex:name ?name ; ex:age ?age }",
            "PropertyTable",
            "name,age",
        )
        .await;
        // In an optional part, the table must not remove rows.
        check(
            &engine,
            "SELECT ?x ?name { ?x ex:at ?at OPTIONAL { ?x ex:name ?name ; ex:age ?age } }
             ORDER BY ?x ?name",
            "PropertyTable",
            "x,name\nhttp://example.org/a,Alice Smith\nhttp://example.org/b,Bob Smith\n\
             http://example.org/c,Carol\nhttp://example.org/c,Caroline\nhttp://example.org/d,",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn geometry_index_and_search() {
    for mode in Mode::ALL {
        let engine = setup(mode).build().await;
        check(
            &engine,
            "SELECT ?x { ?x ex:at ?at
             FILTER(ext:distance(?at, \"POINT(0 0)\"^^geo:wktLiteral) < 6.0) } ORDER BY ?x",
            "GeometryTable",
            "x\nhttp://example.org/a\nhttp://example.org/b",
        )
        .await;
        check(
            &engine,
            "SELECT ?name { ?x ext:nearest \"9 9 2\" . ?x ex:name ?name } ORDER BY ?name",
            "GeometryTable",
            "name\nBob Smith\nCarol\nCaroline",
        )
        .await;
        check(
            &engine,
            "SELECT ?x ?age { ?x ext:search \"smith\" . ?x ex:age ?age } ORDER BY ?age",
            "TextIndex",
            "x,age\nhttp://example.org/a,30\nhttp://example.org/b,40",
        )
        .await;
        check(
            &engine,
            "SELECT ?a ?name { ?a ex:knows ?b . ?b ex:name ?name } ORDER BY ?a ?name",
            "PathView",
            "a,name\nhttp://example.org/a,Bob Smith\nhttp://example.org/a,Carol\n\
             http://example.org/a,Caroline\nhttp://example.org/b,Carol\n\
             http://example.org/b,Caroline",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn updates_are_visible() {
    for mode in Mode::ALL {
        let engine = setup(mode).build().await;
        let update = format!(
            "{PREFIX} DELETE DATA {{ ex:b ex:name \"Bob Smith\" }} ;
             INSERT DATA {{ ex:b ex:name \"Bob Jones\" . ex:e ex:name \"Eve Smith\" ; ex:age 1 }}"
        );
        engine.store().update(&update).await.expect("Valid update");
        check(
            &engine,
            "SELECT ?name ?age { ?x ex:name ?name ; ex:age ?age } ORDER BY ?age ?name",
            "PropertyTable",
            "name,age\nEve Smith,1\nAlice Smith,30\nBob Jones,40\nCarol,50\nCaroline,50",
        )
        .await;
        check(
            &engine,
            "SELECT ?x { ?x ext:search \"smith\" } ORDER BY ?x",
            "TextIndex",
            "x\nhttp://example.org/a\nhttp://example.org/e",
        )
        .await;
        check(
            &engine,
            "SELECT ?name { ex:a ex:knows ?b . ?b ex:name ?name } ORDER BY ?name",
            "",
            "name\nBob Jones\nCarol\nCaroline",
        )
        .await;
        // Requires a rebuild.
        engine
            .store()
            .update("CLEAR DEFAULT")
            .await
            .expect("Valid update");
        check(
            &engine,
            "SELECT ?name ?age { ?x ex:name ?name ; ex:age ?age }",
            "PropertyTable",
            "name,age",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_indexes_are_not_used() {
    let query = format!(
        "{PREFIX} SELECT ?name ?age {{ ?x ex:name ?name ; ex:age ?age }}
        ORDER BY ?age ?name"
    );
    for mode in Mode::ALL {
        let setup = setup(mode).with(|b| b.with_maintenance(Maintenance::Manual));
        let engine = setup.build().await;
        // The data was loaded after the indexes were created.
        assert!(!plan(&engine, &query).await.contains("PropertyTable"));
        let expected = "name,age\nAlice Smith,30\nBob Smith,40\nCarol,50\nCaroline,50";
        assert_eq!(csv(&engine, &query).await.trim(), expected);

        let outcomes = engine.refresh_indexes().await.expect("Valid indexes");
        let expected_outcomes = [
            ("property-table".to_owned(), RefreshOutcome::Applied(1)),
            ("geometry-index".to_owned(), RefreshOutcome::Applied(1)),
            ("text-index".to_owned(), RefreshOutcome::Applied(1)),
            ("path-view".to_owned(), RefreshOutcome::Rebuilt),
        ];
        assert_eq!(outcomes, expected_outcomes);
        assert!(plan(&engine, &query).await.contains("PropertyTable"));
        assert_eq!(csv(&engine, &query).await.trim(), expected);

        // A search has no other plan, so it must fail instead of returning wrong results.
        let insert = format!("{PREFIX} INSERT DATA {{ ex:f ex:name \"F Smith\" }}");
        engine.store().update(&insert).await.expect("Valid update");
        let search = format!("{PREFIX} SELECT ?x {{ ?x ext:search \"smith\" }}");
        let result = common::try_csv(&engine, &search).await;
        let error = result.expect_err("The index is stale").to_string();
        assert!(
            error.contains("'text-index' cannot answer the query"),
            "{error}"
        );
    }
}
