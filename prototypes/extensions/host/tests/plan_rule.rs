//! A logical optimizer rule that transfers the entire plan as protobuf.
//!
//! The rule is configured by an environment variable, so this file contains only one test.

mod common;

use common::{Mode, Setup, csv};
use datafusion::physical_plan::displayable;

const DATA: &str = r#"
@prefix ex: <http://example.org/> .
ex:a ex:name "Alice" ; ex:knows ex:b , ex:c .
ex:b ex:name "Bob" ; ex:knows ex:c .
ex:c ex:name "Carol" .
"#;

#[tokio::test(flavor = "multi_thread")]
async fn view_with_plan_rule() {
    let predicates = "http://example.org/knows http://example.org/name";
    // SAFETY: This is the only test in this process, and no other thread reads the variables.
    unsafe { std::env::set_var("RDF_FUSION_EXT_VIEW", predicates) };
    for mode in Mode::ALL {
        let setup = Setup::new(mode, "ext_indexes", |registrar, services| {
            rdf_fusion_ext_usecases::view::register(registrar, services)
        });
        let setup = setup.with(|builder| builder.with_index("path-view", predicates));
        let engine = setup.with_data(DATA).build().await;
        for (query, expected) in [
            (
                "SELECT ?a ?name { ?a ex:knows ?b . ?b ex:name ?name } ORDER BY ?a ?name",
                "a,name\nhttp://example.org/a,Bob\nhttp://example.org/a,Carol\n\
                 http://example.org/b,Carol",
            ),
            // Other nodes must survive the round trip.
            (
                "SELECT ?own (COUNT(?name) AS ?c) {
                   ?a ex:name ?own OPTIONAL { ?a ex:knows ?b . ?b ex:name ?name
                     FILTER(REGEX(?name, \"^C\") && ?own != \"Bob\") } }
                 GROUP BY ?own ORDER BY ?own",
                "own,c\nAlice,1\nBob,0\nCarol,0",
            ),
        ] {
            let query = format!("PREFIX ex: <http://example.org/> {query}");
            let (_, plan) = engine.explain(&query).await.expect("Valid query");
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            assert!(plan.contains("PathView"), "{mode:?}\n{plan}");
            assert_eq!(csv(&engine, &query).await.trim(), expected, "{mode:?}");
        }
        for query in ["ASK { ?s ?p ?o }", "CONSTRUCT WHERE { ?s ?p ?o }"] {
            engine.query(query).await.expect("Valid query");
        }
    }
}
