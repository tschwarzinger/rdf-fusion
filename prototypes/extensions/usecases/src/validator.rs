//! Use case 11: a constraint similar to `sh:maxCount 1` that is checked before a commit.

use async_trait::async_trait;
use datafusion::common::exec_err;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::execute_stream;
use futures::TryStreamExt;
use rdf_fusion_common::{
    ActiveGraph, BlankNodeMatchingMode, DFResult, NamedNode, NamedNodePattern,
    QuadPattern, TermPattern, TriplePattern, Variable,
};
use rdf_fusion_encoding::QuadStorageEncoding;
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::object::from_storage_error;
use rdf_fusion_ext_sdk::storage::CommitValidator;
use rdf_fusion_extensions::storage::QuadStorageSnapshot;
use std::collections::HashSet;
use std::sync::Arc;

use crate::index::Terms;

/// Each subject has at most one value for this predicate.
const FUNCTIONAL_PROPERTY: &str = "http://example.org/age";

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar.commit_validators.push((
        "max-count".to_owned(),
        Arc::new(|context| {
            Ok(Arc::new(MaxCount {
                environment: context.environment.clone(),
            }))
        }),
    ));
    Ok(())
}

struct MaxCount {
    environment: Environment,
}

#[async_trait]
impl CommitValidator for MaxCount {
    async fn validate(
        &self,
        after: Arc<dyn QuadStorageSnapshot>,
        encoding: QuadStorageEncoding,
        _: SendableRecordBatchStream,
    ) -> DFResult<()> {
        let pattern = QuadPattern::new(
            ActiveGraph::DefaultGraph,
            None,
            TriplePattern {
                subject: TermPattern::Variable(Variable::new_unchecked("s")),
                predicate: NamedNodePattern::NamedNode(NamedNode::new_unchecked(
                    FUNCTIONAL_PROPERTY,
                )),
                object: TermPattern::Variable(Variable::new_unchecked("o")),
            },
            BlankNodeMatchingMode::Variable,
        );
        let state = self.environment.session_state();
        let plan = after
            .scan_quad_pattern(&pattern, None, &state)
            .await
            .map_err(from_storage_error)?;
        let mut stream = execute_stream(plan, state.task_ctx())?;
        let terms = Terms::try_new(encoding)?;
        let mut subjects = HashSet::new();
        while let Some(batch) = stream.try_next().await? {
            for subject in terms.rows(batch.column(0))? {
                if !subjects.insert(subject) {
                    return exec_err!(
                        "A subject has more than one value for <{FUNCTIONAL_PROPERTY}>"
                    );
                }
            }
        }
        Ok(())
    }
}
