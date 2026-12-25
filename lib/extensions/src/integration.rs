use std::sync::Arc;

use datafusion::logical_expr::{AggregateUDF, ScalarUDF};
use rdf_fusion_encoding::RdfFusionEncodings;

/// The type signature for building a custom scalar function.
pub type FnScalarUDF = Box<dyn Fn(RdfFusionEncodings) -> Arc<ScalarUDF> + Send + Sync>;

/// The type signature for building a custom aggregate function.
pub type FnAggregateUDF =
    Box<dyn Fn(RdfFusionEncodings) -> Arc<AggregateUDF> + Send + Sync>;
