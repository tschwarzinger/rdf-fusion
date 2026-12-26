//! Physical optimizer rules, planners, query languages, and validators, compiled in and loaded at
//! runtime.

mod common;

use common::{Mode, Setup, csv};
use datafusion::physical_plan::displayable;
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::rules::PhysicalRuleMode;

const DATA: &str = r#"
@prefix ex: <http://example.org/> .
ex:a a ex:Person ; ex:name "Alice" ; ex:age 30 ; ex:knows ex:b , ex:c .
ex:b a ex:Person ; ex:name "Bob" ; ex:age 40 ; ex:knows ex:c .
ex:c a ex:Person ; ex:name "Carol" ; ex:age 50 .
"#;

const JOIN: &str = "PREFIX ex: <http://example.org/>
    SELECT ?a ?name { ?a ex:knows ?b . ?b ex:name ?name } ";
const JOIN_RESULT: &str = "a,name\nhttp://example.org/a,Bob\nhttp://example.org/a,Carol\n\
    http://example.org/b,Carol";

fn planning(mode: Mode) -> Setup {
    Setup::new(mode, "ext_planning", |registrar, services| {
        rdf_fusion_ext_usecases::tracing::register(registrar, services.clone())?;
        rdf_fusion_ext_usecases::cypher::register(registrar, services)
    })
    .with_data(DATA)
}

fn sorted(csv: &str) -> String {
    let mut lines = csv.trim().lines().collect::<Vec<_>>();
    lines[1..].sort_unstable();
    lines.join("\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn physical_rule() {
    for mode in Mode::ALL {
        for physical_rules in [PhysicalRuleMode::Protobuf, PhysicalRuleMode::Opaque] {
            let options = ImportOptions {
                physical_rules,
                ..ImportOptions::default()
            };
            let setup = planning(mode).with(|b| b.with_import_options(options));
            let engine = setup.build().await;
            let (results, plan) = engine.explain(JOIN).await.expect("Valid query");
            common::to_csv(results).await.expect("Valid query");
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            println!("{mode:?} {physical_rules:?}\n{plan}");
            // The plan contains the node, and the host still knows its own nodes with protobuf.
            if (mode, physical_rules) != (Mode::Dynamic, PhysicalRuleMode::Opaque) {
                assert_eq!(plan.matches("trace").count(), 2, "{plan}");
                assert!(plan.contains("HashJoinExec"), "{plan}");
            }
            // The rule must not disconnect the filters of joins from the scans.
            assert!(plan.contains("DynamicFilter"), "{plan}");
            assert!(!plan.contains("DynamicFilter [ empty ]"), "{plan}");
            assert_eq!(sorted(&csv(&engine, JOIN).await), JOIN_RESULT);
            let order = format!("{JOIN} ORDER BY DESC(?name) ?a LIMIT 1 OFFSET 1");
            let result = csv(&engine, &order).await;
            assert_eq!(result.trim(), "a,name\nhttp://example.org/b,Carol");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn query_language() {
    for mode in Mode::ALL {
        let engine = planning(mode).build().await;
        let query =
            "MATCH (a:Person)-[:knows]->(b) WHERE b.age > 45 RETURN a.name, b.name";
        let sparql = engine.translate("cypher", query).expect("Valid query");
        assert_eq!(
            sorted(&csv(&engine, &sparql).await),
            "a_name,b_name\nAlice,Carol\nBob,Carol"
        );
        let error = engine
            .translate("cypher", "CREATE (a)")
            .expect_err("Is invalid");
        assert!(
            error.to_string().contains("Only MATCH is supported"),
            "{error}"
        );
        let error = engine.translate("gql", "").expect_err("Is unknown");
        assert!(error.to_string().contains("'gql'"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn physical_planner_with_fallback() {
    for mode in Mode::ALL {
        let setup = Setup::new(
            mode,
            "ext_planner",
            rdf_fusion_ext_usecases::planner::register,
        );
        let engine = setup.with_data(DATA).build().await;
        let (_, plan) = engine.explain(JOIN).await.expect("Valid query");
        println!("{}", displayable(plan.as_ref()).indent(false));
        assert_eq!(sorted(&csv(&engine, JOIN).await), JOIN_RESULT);
        // The planner does not support filters, updates, or other forms of queries.
        let filter = "PREFIX ex: <http://example.org/>
            SELECT ?name { ?x ex:name ?name ; ex:age ?age FILTER(?age < 35) }";
        assert_eq!(csv(&engine, filter).await.trim(), "name\nAlice");
        let result = engine.query("ASK { ?s ?p ?o }").await.expect("Valid query");
        assert!(matches!(
            result,
            rdf_fusion_execution::results::QueryResults::Boolean(true)
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_validator() {
    for mode in Mode::ALL {
        let register = rdf_fusion_ext_usecases::validator::register;
        let setup = Setup::new(mode, "ext_validator", register);
        let engine = setup.with_data(DATA).build().await;
        let store = engine.store();
        let insert = |subject: &str| {
            format!(
                "INSERT DATA {{ <http://example.org/{subject}> <http://example.org/age> 7 }}"
            )
        };
        let error = store.update(&insert("a")).await.expect_err("Is rejected");
        assert!(
            error.to_string().contains("rejected by 'max-count'"),
            "{error}"
        );
        store.update(&insert("new")).await.expect("Is valid");
        let query = "SELECT (COUNT(*) AS ?c) { ?x <http://example.org/age> ?age }";
        assert_eq!(csv(&engine, query).await.trim(), "c\n4");
    }
}
