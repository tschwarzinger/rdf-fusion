use crate::planner::RdfFusionPlanner;
use crate::results::QueryResults;
use crate::sparql::QueryEvaluationError;
use crate::sparql::{
    QueryExplanation, QueryOptions, RdfFusionQuery, RdfFusionUpdate, UpdateExplanation,
    UpdateOptions, create_optimizer_rules, create_physical_optimizer_rules,
    evaluate_query, evaluate_update, explain_update,
};
use datafusion::dataframe::DataFrame;
use datafusion::error::DataFusionError;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::functions_aggregate::first_last::FirstValue;
use datafusion::logical_expr::AggregateUDF;
use datafusion::logical_expr::registry::{
    ExtensionTypeRegistry, MemoryExtensionTypeRegistry,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use rdf_fusion_common::config::{RdfFusionOptions, RdfFusionSessionConfigExt};
use rdf_fusion_common::{DFResult, NamedOrBlankNodeRef};
use rdf_fusion_common::{GraphName, GraphNameRef, NamedNodeRef, QuadRef, TermRef};
use rdf_fusion_encoding::plain_term::PLAIN_TERM_ENCODING;
use rdf_fusion_encoding::string::STRING_ENCODING;
use rdf_fusion_encoding::typed_family::TypedFamilyEncodingRef;
use rdf_fusion_encoding::{EncodingName, RdfFusionEncodings, rdf_term_extension_types};
use rdf_fusion_extensions::RdfFusionContextView;
use rdf_fusion_extensions::functions::{
    RdfFusionFunctionRegistry, RdfFusionFunctionRegistryRef,
};
use rdf_fusion_extensions::storage::QuadStorage;
use rdf_fusion_functions::registry::DefaultRdfFusionFunctionRegistry;
use rdf_fusion_logical::{
    ActiveGraph, RdfFusionLogicalPlanBuilder, RdfFusionLogicalPlanBuilderContext,
};
use std::sync::Arc;

/// Represents a connection to an instance of an RDF Fusion engine.
///
/// An RDF Fusion instance consists of:
/// - A [`SessionContext`]. This is the primary interaction point with DataFusion.
/// - An [`RdfFusionFunctionRegistry`] that holds the currently registered RDF Fusion built-ins.
/// - A [`RdfFusionEncodings`] that defines the used encodings.
/// - A reference to a [`QuadStorage`].
#[derive(Clone)]
pub struct RdfFusionContext {
    /// The DataFusion [SessionContext].
    ctx: SessionContext,
    /// Holds references to the registered built-in functions.
    functions: RdfFusionFunctionRegistryRef,
    /// Encoding configurations
    encodings: RdfFusionEncodings,
    /// The storage that backs this instance.
    storage: Arc<dyn QuadStorage>,
}

impl RdfFusionContext {
    /// Creates a new [RdfFusionContext] with the default configuration and the given `storage`.
    pub fn new(
        config: SessionConfig,
        runtime_env: Arc<RuntimeEnv>,
        storage: Arc<dyn QuadStorage>,
        typed_family_encoding: TypedFamilyEncodingRef,
    ) -> Self {
        let storage_properties = storage.properties();
        let object_id_encoding =
            storage_properties.encoding().object_id_encoding().cloned();
        let encodings = RdfFusionEncodings::new(
            Arc::clone(&PLAIN_TERM_ENCODING),
            typed_family_encoding,
            object_id_encoding,
            Arc::clone(&STRING_ENCODING),
        );

        let registry: Arc<dyn RdfFusionFunctionRegistry> =
            Arc::new(DefaultRdfFusionFunctionRegistry::new(encodings.clone()));

        let context_view = RdfFusionContextView::new(
            Arc::clone(&registry),
            encodings.clone(),
            storage_properties.encoding().clone(),
        );

        let optimization_level = config
            .rdf_fusion_options()
            .map(|options| options.execution.optimization_level)
            .unwrap_or_default();
        let optimizer_rules =
            create_optimizer_rules(context_view.clone(), optimization_level);
        let physical_optimizer_rules =
            create_physical_optimizer_rules(optimization_level);

        // Register the extension types of the RDF term encodings. This validates their storage
        // types and customizes how RDF terms are pretty-printed.
        let extension_types =
            MemoryExtensionTypeRegistry::new_with_canonical_extension_types();
        extension_types
            .extend(&rdf_term_extension_types(&encodings))
            .expect("MemoryExtensionTypeRegistry is not read-only.");

        let state = SessionStateBuilder::new()
            .with_extension_type_registry(Arc::new(extension_types))
            .with_query_planner(Arc::new(RdfFusionPlanner::new(
                context_view,
                Arc::clone(&storage),
            )))
            .with_aggregate_functions(vec![AggregateUDF::from(FirstValue::new()).into()])
            .with_optimizer_rules(optimizer_rules)
            .with_physical_optimizer_rules(physical_optimizer_rules)
            .with_runtime_env(runtime_env)
            .with_config(config)
            .with_scalar_functions(registry.udfs())
            .build();

        let session_context = SessionContext::from(state);
        Self {
            ctx: session_context,
            functions: registry,
            encodings,
            storage,
        }
    }

    /// Creates a new [RdfFusionContextView] on this context. The resulting view should be passed
    /// around in the RDF Fusion ecosystem to access the current configuration without directly
    /// depending on the [RdfFusionContext].
    pub fn create_view(&self) -> RdfFusionContextView {
        RdfFusionContextView::new(
            Arc::clone(&self.functions),
            self.encodings.clone(),
            self.storage.properties().encoding().clone(),
        )
    }

    /// Provides a reference to the [SessionContext].
    pub fn session_context(&self) -> &SessionContext {
        &self.ctx
    }

    /// Returns a reference to the used [RdfFusionFunctionRegistry].
    pub fn functions(&self) -> &RdfFusionFunctionRegistryRef {
        &self.functions
    }

    /// Returns a reference to the used [RdfFusionEncodings].
    pub fn encodings(&self) -> &RdfFusionEncodings {
        &self.encodings
    }

    /// Provides access to the [QuadStorage] of this instance for writing operations.
    pub fn storage(&self) -> &Arc<dyn QuadStorage> {
        &self.storage
    }

    /// Returns the configuration options of this context.
    pub fn options(&self) -> RdfFusionOptions {
        self.ctx
            .state_ref()
            .read()
            .config()
            .rdf_fusion_options_or_default()
    }

    //
    // Querying
    //

    /// Checks whether `quad` is contained in the instance.
    pub async fn contains(&self, quad: &QuadRef<'_>) -> DFResult<bool> {
        let active_graph_info = graph_name_to_active_graph(Some(quad.graph_name));
        let pattern_plan = self.plan_builder_context().create_matching_quads(
            active_graph_info,
            Some(quad.subject.into_owned()),
            Some(quad.predicate.into_owned()),
            Some(quad.object.into_owned()),
        );

        let count = DataFrame::new(self.ctx.state(), pattern_plan.build()?)
            .count()
            .await?;

        Ok(count > 0)
    }

    /// Used for obtaining a [RdfFusionLogicalPlanBuilderContext] for this RDF Fusion instance.
    fn plan_builder_context(&self) -> RdfFusionLogicalPlanBuilderContext {
        RdfFusionLogicalPlanBuilderContext::new(self.create_view())
    }

    /// Returns the number of quads in the instance.
    pub async fn len(&self) -> DFResult<usize> {
        self.storage
            .snapshot()
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))?
            .len(&self.ctx.state())
            .await
            .map_err(|err| DataFusionError::External(Box::new(err)))
    }

    /// Returns a builder for obtaining all quads that match the given pattern.
    pub fn quads_for_pattern_as_builder(
        &self,
        graph_name: Option<GraphNameRef<'_>>,
        subject: Option<NamedOrBlankNodeRef<'_>>,
        predicate: Option<NamedNodeRef<'_>>,
        object: Option<TermRef<'_>>,
    ) -> RdfFusionLogicalPlanBuilder {
        let active_graph_info = graph_name_to_active_graph(graph_name);
        self.plan_builder_context().create_matching_quads(
            active_graph_info,
            subject.map(NamedOrBlankNodeRef::into_owned),
            predicate.map(NamedNodeRef::into_owned),
            object.map(TermRef::into_owned),
        )
    }

    /// Returns a stream of all quads that match the given pattern.
    ///
    /// If `encoding` is [None], the quads are returned in the native storage encoding.
    pub async fn quads_for_pattern(
        &self,
        graph_name: Option<GraphNameRef<'_>>,
        subject: Option<NamedOrBlankNodeRef<'_>>,
        predicate: Option<NamedNodeRef<'_>>,
        object: Option<TermRef<'_>>,
        encoding: Option<EncodingName>,
    ) -> DFResult<DataFrame> {
        let mut builder =
            self.quads_for_pattern_as_builder(graph_name, subject, predicate, object);

        if let Some(encoding) = encoding {
            builder = builder.with_encoding(encoding)?;
        }

        Ok(DataFrame::new(self.ctx.state(), builder.build()?))
    }

    /// Evaluates a SPARQL [RdfFusionQuery] over the instance.
    pub async fn execute_query(
        &self,
        query: &RdfFusionQuery,
        options: QueryOptions,
    ) -> Result<(QueryResults, QueryExplanation), QueryEvaluationError> {
        Box::pin(evaluate_query(self, query, options)).await
    }

    /// Evaluates a SPARQL [`RdfFusionUpdate`] over the instance.
    pub async fn execute_update(
        &self,
        update: &RdfFusionUpdate,
        options: UpdateOptions,
    ) -> Result<UpdateExplanation, QueryEvaluationError> {
        Box::pin(evaluate_update(self, update, options)).await
    }

    /// Explains a SPARQL [`RdfFusionUpdate`] over the instance without executing it.
    pub async fn explain_update(
        &self,
        update: &RdfFusionUpdate,
        options: UpdateOptions,
    ) -> Result<UpdateExplanation, QueryEvaluationError> {
        Box::pin(explain_update(self, update, options)).await
    }
}

fn graph_name_to_active_graph(graph_name: Option<GraphNameRef<'_>>) -> ActiveGraph {
    let Some(graph_name) = graph_name else {
        return ActiveGraph::AllGraphs;
    };

    match graph_name {
        GraphNameRef::NamedNode(nn) => {
            ActiveGraph::Union(vec![GraphName::NamedNode(nn.into_owned())])
        }
        GraphNameRef::BlankNode(bnode) => {
            ActiveGraph::Union(vec![GraphName::BlankNode(bnode.into_owned())])
        }
        GraphNameRef::DefaultGraph => ActiveGraph::DefaultGraph,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::catalog::Session;
    use rdf_fusion_encoding::{ObjectIdExtensionType, TermEncoding};
    use rdf_fusion_storage::memory::MemoryQuadStorage;

    #[test]
    fn test_session_registers_rdf_term_extension_types() {
        let storage: Arc<dyn QuadStorage> = Arc::new(MemoryQuadStorage::new());
        let ctx = RdfFusionContext::new(
            SessionConfig::new(),
            Arc::new(RuntimeEnv::default()),
            storage,
            Arc::new(rdf_fusion_encoding::typed_family::TypedFamilyEncoding::default()),
        );
        let state = ctx.session_context().state();
        let registry = state.extension_type_registry();

        let fields = [
            Field::new("oid", DataType::Int64, true)
                .with_extension_type(ObjectIdExtensionType),
            ctx.encodings().plain_term().field("pt", true),
            ctx.encodings().typed_family().field("tf", true),
            ctx.encodings()
                .try_with_extension_type(
                    Field::new("str_view", DataType::Utf8View, true),
                    EncodingName::String,
                )
                .unwrap(),
        ];

        for field in &fields {
            assert!(
                registry
                    .create_extension_type_for_field(field)
                    .unwrap()
                    .is_some(),
                "Expected registered extension type for field '{}'",
                field.name()
            );
        }
    }
}
