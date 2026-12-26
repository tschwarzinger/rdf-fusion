//! Use case 3: a physical optimizer rule that inserts a node above each scan. The node counts the
//! rows and logs them.

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use rdf_fusion_common::DFResult;
use rdf_fusion_ext_sdk::context::HostServices;
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::physical_codec::{Operator, OperatorExec};
use std::sync::Arc;

pub fn register(
    registrar: &mut Registrar,
    services: Arc<dyn HostServices>,
) -> DFResult<()> {
    let operator: Arc<dyn Operator> = Arc::new(TraceOperator { services });
    registrar
        .operators
        .push(("trace".to_owned(), Arc::clone(&operator)));
    registrar.physical_rules.push((
        "trace".to_owned(),
        Arc::new(move |_| {
            Ok(Arc::new(TraceRule {
                operator: Arc::clone(&operator),
            }))
        }),
    ));
    Ok(())
}

#[derive(Debug)]
struct TraceRule {
    operator: Arc<dyn Operator>,
}

impl PhysicalOptimizerRule for TraceRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let plan = plan.transform_up(|plan| {
            if !plan.children().is_empty() {
                return Ok(Transformed::no(plan));
            }
            Ok(Transformed::yes(Arc::new(OperatorExec {
                name: "trace".to_owned(),
                payload: plan.name().as_bytes().to_vec(),
                forwards_filters: true,
                input: plan,
                operator: Some(Arc::clone(&self.operator)),
            }) as _))
        })?;
        Ok(plan.data)
    }

    fn name(&self) -> &str {
        "trace"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct TraceOperator {
    services: Arc<dyn HostServices>,
}

/// Logs when the stream is dropped, i.e., also if it is cancelled.
struct Counter {
    services: Arc<dyn HostServices>,
    name: String,
    rows: usize,
}

impl Counter {
    /// A method, as a closure would otherwise only capture a copy of the field.
    fn add(&mut self, rows: usize) {
        self.rows += rows;
    }
}

impl Drop for Counter {
    fn drop(&mut self) {
        let message = format!("{} returned {} rows", self.name, self.rows);
        self.services.log(2, "trace", &message);
    }
}

impl Operator for TraceOperator {
    fn execute(
        &self,
        payload: &[u8],
        partition: usize,
        input: SendableRecordBatchStream,
    ) -> DFResult<SendableRecordBatchStream> {
        let mut counter = Counter {
            services: Arc::clone(&self.services),
            name: format!("{}[{partition}]", String::from_utf8_lossy(payload)),
            rows: 0,
        };
        let schema = input.schema();
        let stream = input.inspect(move |batch| {
            if let Ok(batch) = batch {
                counter.add(batch.num_rows());
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
