//! Creates an [`RdfFusionContext`] with extensions. This is the Rust API.

use crate::loader::{ExtensionInfo, LoadError, Policy, load};
use crate::planner::plan_with_extension;
use crate::rules::{HostBgpRules, HostPlanRule};
use crate::storage::{Maintenance, RefreshOutcome, VersionedStorage};
use crate::web::is_valid_name;
use datafusion::common::{DataFusionError, plan_datafusion_err};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionConfig;
use object_store::ObjectStore;
use rdf_fusion::common::DFResult;
use rdf_fusion::store::Store;
use rdf_fusion_common::config::RdfFusionOptions;
use rdf_fusion_execution::results::{QueryResults, QuerySolutionStream};
use rdf_fusion_execution::sparql::{
    QueryOptions, QueryVariant, RdfFusionQuery, create_optimizer_rules,
};
use rdf_fusion_execution::{
    RdfFusionContextBuilder, default_runtime_env_builder,
    session_config_from_env_for_rdf_fusion,
};
use rdf_fusion_ext_sdk::context::{Environment, HostServices, PlanContext};
use rdf_fusion_ext_sdk::extension::{ImportOptions, RegisterFn, Registrar};
use rdf_fusion_ext_sdk::http::HttpHandler;
use rdf_fusion_ext_sdk::rules::{
    BgpReplacement, BgpRule, BgpView, QueryPlannerExtension,
};
use rdf_fusion_ext_sdk::scan_exec::ScanOptions;
use rdf_fusion_ext_sdk::storage::ScanTransport;
use rdf_fusion_extensions::storage::QuadStorage;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use url::Url;

/// The services of the host for its extensions.
#[derive(Debug)]
pub struct EngineServices {
    pub config: SessionConfig,
    pub runtime_env: Arc<RuntimeEnv>,
}

impl HostServices for EngineServices {
    fn config_entries(&self) -> Vec<(String, String)> {
        self.config
            .options()
            .entries()
            .into_iter()
            .filter_map(|entry| Some((entry.key, entry.value?)))
            .collect()
    }

    fn memory_pool(&self) -> Arc<dyn MemoryPool> {
        Arc::clone(&self.runtime_env.memory_pool)
    }

    fn object_store(&self, url: &Url) -> DFResult<Arc<dyn ObjectStore>> {
        self.runtime_env.object_store_registry.get_store(url)
    }

    fn log(&self, level: u32, target: &str, message: &str) {
        match level {
            0 => tracing::error!(extension = target, "{message}"),
            1 => tracing::warn!(extension = target, "{message}"),
            2 => tracing::info!(extension = target, "{message}"),
            _ => tracing::debug!(extension = target, "{message}"),
        }
    }
}

enum StorageSpec {
    Memory,
    Instance(Arc<dyn QuadStorage>),
    Extension { name: String, url: String },
}

struct ObjectStoreSpec {
    url: Url,
    name: String,
    config: String,
    inner: Url,
}

enum ExtensionSpec {
    Static(String, RegisterFn),
    Library(PathBuf),
}

/// Extensions can only be added before the engine is built. There is deliberately no way to load an
/// extension afterward.
pub struct EngineBuilder {
    config: SessionConfig,
    runtime_env: Arc<RuntimeEnv>,
    extensions: Vec<ExtensionSpec>,
    policy: Policy,
    options: ImportOptions,
    scan_options: ScanOptions,
    maintenance: Maintenance,
    storage: StorageSpec,
    object_stores: Vec<ObjectStoreSpec>,
    indexes: Vec<(String, String)>,
}

/// The environment variable with the paths of extensions, separated like `PATH`.
pub const EXTENSIONS_VARIABLE: &str = "RDF_FUSION_EXTENSIONS";

impl EngineBuilder {
    pub fn new() -> DFResult<Self> {
        Ok(Self {
            config: session_config_from_env_for_rdf_fusion()?,
            runtime_env: default_runtime_env_builder().build_arc()?,
            extensions: Vec::new(),
            policy: Policy::default(),
            options: ImportOptions::default(),
            scan_options: ScanOptions::default(),
            maintenance: Maintenance::default(),
            storage: StorageSpec::Memory,
            object_stores: Vec::new(),
            indexes: Vec::new(),
        })
    }

    /// Adds the extensions of the environment variable [`EXTENSIONS_VARIABLE`].
    pub fn with_extensions_from_env(mut self) -> Self {
        if let Some(paths) = std::env::var_os(EXTENSIONS_VARIABLE) {
            let paths = std::env::split_paths(&paths)
                .filter(|path| !path.as_os_str().is_empty())
                .map(ExtensionSpec::Library);
            self.extensions.extend(paths);
        }
        self
    }

    /// Loads the extension from a native library.
    pub fn with_library(mut self, path: impl Into<PathBuf>) -> Self {
        self.extensions.push(ExtensionSpec::Library(path.into()));
        self
    }

    /// Adds an extension that is compiled in.
    pub fn with_static(mut self, name: &str, register: RegisterFn) -> Self {
        self.extensions
            .push(ExtensionSpec::Static(name.to_owned(), register));
        self
    }

    pub fn with_config(mut self, config: SessionConfig) -> Self {
        self.config = config;
        self
    }

    pub fn config_mut(&mut self) -> &mut SessionConfig {
        &mut self.config
    }

    pub fn with_runtime_env(mut self, runtime_env: Arc<RuntimeEnv>) -> Self {
        self.runtime_env = runtime_env;
        self
    }

    pub fn with_policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_import_options(mut self, options: ImportOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets how the scans of extensions are integrated.
    pub fn with_scan_options(mut self, options: ScanOptions) -> Self {
        self.scan_options = options;
        self.options.transport = ScanTransport::Scan(options);
        self
    }

    pub fn with_maintenance(mut self, maintenance: Maintenance) -> Self {
        self.maintenance = maintenance;
        self
    }

    pub fn with_storage(mut self, storage: Arc<dyn QuadStorage>) -> Self {
        self.storage = StorageSpec::Instance(storage);
        self
    }

    /// Uses the storage `name` of an extension.
    pub fn with_extension_storage(mut self, name: &str, url: &str) -> Self {
        self.storage = StorageSpec::Extension {
            name: name.to_owned(),
            url: url.to_owned(),
        };
        self
    }

    /// Registers the object store `name` of an extension for all URLs with the scheme and host of
    /// `url`. It can access the existing object store for `inner`.
    pub fn with_object_store(
        mut self,
        url: Url,
        name: &str,
        config: &str,
        inner: Url,
    ) -> Self {
        self.object_stores.push(ObjectStoreSpec {
            url,
            name: name.to_owned(),
            config: config.to_owned(),
            inner,
        });
        self
    }

    /// Creates the index `name` of an extension.
    pub fn with_index(mut self, name: &str, config: &str) -> Self {
        self.indexes.push((name.to_owned(), config.to_owned()));
        self
    }

    pub async fn build(self) -> Result<Engine, LoadError> {
        Box::pin(self.build_inner()).await
    }

    async fn build_inner(mut self) -> Result<Engine, LoadError> {
        let error = LoadError::Registration;
        if self
            .config
            .options()
            .extensions
            .get::<RdfFusionOptions>()
            .is_none()
        {
            let options = RdfFusionOptions::from_env().map_err(error)?;
            self.config.options_mut().extensions.insert(options);
        }
        let services: Arc<dyn HostServices> = Arc::new(EngineServices {
            config: self.config.clone(),
            runtime_env: Arc::clone(&self.runtime_env),
        });
        let environment = Environment {
            services: Arc::clone(&services),
            config: self.config.clone(),
            runtime_env: Arc::clone(&self.runtime_env),
        };

        let mut registrar = Registrar::default();
        let mut infos = Vec::new();
        // The same library may be part of the environment and the command line.
        let mut paths = HashSet::new();
        for extension in &self.extensions {
            if let ExtensionSpec::Library(path) = extension
                && !paths.insert(path.canonicalize().unwrap_or_else(|_| path.clone()))
            {
                continue;
            }
            infos.push(match extension {
                ExtensionSpec::Library(path) => load(
                    path,
                    self.policy,
                    self.options,
                    Arc::clone(&services),
                    &mut registrar,
                )?,
                ExtensionSpec::Static(name, register) => {
                    register(&mut registrar, Arc::clone(&services)).map_err(error)?;
                    ExtensionInfo {
                        name: name.clone(),
                        version: "static".to_owned(),
                        path: PathBuf::new(),
                    }
                }
            });
        }

        let mut names = HashSet::new();
        for (name, _) in &registrar.http_handlers {
            if !is_valid_name(name) || !names.insert(name) {
                return Err(error(plan_datafusion_err!(
                    "The name '{name}' of an HTTP handler is invalid or used twice"
                )));
            }
        }

        for spec in &self.object_stores {
            let factory = find(&registrar.object_stores, "object store", &spec.name)?;
            let registry = &self.runtime_env.object_store_registry;
            let inner = registry.get_store(&spec.inner).map_err(error)?;
            let store = factory
                .create(environment.clone(), &spec.config, inner)
                .await
                .map_err(error)?;
            self.runtime_env.register_object_store(&spec.url, store);
        }

        let storage = match self.storage {
            StorageSpec::Memory => {
                Arc::new(rdf_fusion_storage::memory::MemoryQuadStorage::new())
            }
            StorageSpec::Instance(storage) => storage,
            StorageSpec::Extension { name, url } => {
                let factory = find(&registrar.storages, "storage", &name)?;
                factory
                    .create(environment.clone(), &url)
                    .await
                    .map_err(error)?
            }
        };

        let mut sources: HashMap<_, _> = registrar.scan_sources.iter().cloned().collect();
        let mut bgp_rules = registrar.bgp_rules.clone();
        let mut maintainers = Vec::new();
        for (name, config) in &self.indexes {
            let index = find(&registrar.indexes, "index", name)?
                .create(environment.clone(), storage.encoding(), config)
                .await
                .map_err(error)?;
            maintainers.push((name.clone(), index.maintainer));
            sources.insert(name.clone(), index.source);
            let rule = Arc::new(IndexRule {
                source: name.clone(),
                rule: index.rule,
            });
            bgp_rules.push((name.clone(), rule));
        }

        let is_extended = !sources.is_empty()
            || !maintainers.is_empty()
            || !registrar.commit_validators.is_empty();
        let versioned = VersionedStorage::new(
            Arc::clone(&storage),
            maintainers,
            Arc::new(sources),
            self.scan_options,
            self.maintenance,
        );
        // Without such extensions, the storage is used directly and causes no overhead.
        let storage: Arc<dyn QuadStorage> = match is_extended {
            true => Arc::new(versioned.clone()),
            false => storage,
        };

        let context = RdfFusionContextBuilder::new()
            .with_session_config(Some(self.config))
            .with_runtime_env(Some(self.runtime_env))
            .with_storage(storage)
            .with_typed_families(registrar.typed_families.clone())
            .build()
            .map_err(error)?;

        let mut plan_context = PlanContext::new(context.create_view(), environment);
        for (name, factory) in &registrar.scalar_functions {
            let udf = factory(&plan_context).map_err(error)?;
            if udf.name() != name {
                let udf = udf.name();
                return Err(error(plan_datafusion_err!(
                    "The function {udf} is registered as {name}"
                )));
            }
            context.functions().register_udf(udf).map_err(error)?;
        }
        for (_, factory) in &registrar.aggregate_functions {
            let udaf = factory(&plan_context).map_err(error)?;
            context.functions().register_udaf(udaf).map_err(error)?;
        }
        plan_context = PlanContext::new(context.create_view(), plan_context.environment);

        let mut plan_rules = Vec::new();
        for (name, factory) in &registrar.plan_rules {
            let rule = factory(&plan_context).map_err(error)?;
            plan_rules.push((name.clone(), rule));
        }
        let mut physical_rules = Vec::new();
        for (_, factory) in &registrar.physical_rules {
            physical_rules.push(factory(&plan_context).map_err(error)?);
        }
        let mut planner = None;
        for (_, factory) in &registrar.physical_planners {
            planner = Some(factory(&plan_context).map_err(error)?);
        }
        for (name, factory) in &registrar.commit_validators {
            let validator = factory(&plan_context).map_err(error)?;
            let validators = &versioned.shared().validators;
            validators
                .lock()
                .expect("Not poisoned")
                .push((name.clone(), validator));
        }

        if !bgp_rules.is_empty() || !plan_rules.is_empty() || !physical_rules.is_empty() {
            let state = context.session_context().state();
            let level = context.options().execution.optimization_level;
            let mut rules = create_optimizer_rules(context.create_view(), level);
            if !bgp_rules.is_empty() {
                rules.push(Arc::new(HostBgpRules {
                    rules: bgp_rules,
                    encodings: context.encodings().clone(),
                }));
            }
            for (name, rule) in plan_rules {
                rules.push(Arc::new(HostPlanRule { name, rule }));
            }
            let mut physical: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> =
                state.physical_optimizers().to_vec();
            // The last rule checks whether the plan is valid, and the one before connects the
            // dynamic filters of joins with scans.
            let position = match self.options.physical_rules {
                // Proxies do not forward filters, so they are inserted afterwards.
                rdf_fusion_ext_sdk::rules::PhysicalRuleMode::Opaque => {
                    physical.len().saturating_sub(1)
                }
                // Decoding a plan creates new joins with new filters, but the scans are references
                // and would retain their old filters, which are never set.
                rdf_fusion_ext_sdk::rules::PhysicalRuleMode::Protobuf => {
                    physical.len().saturating_sub(2)
                }
            };
            for rule in physical_rules.into_iter().rev() {
                physical.insert(position, rule);
            }
            let state = SessionStateBuilder::new_from_existing(state)
                .with_optimizer_rules(rules)
                .with_physical_optimizer_rules(physical)
                .build();
            *context.session_context().state_ref().write() = state;
        }

        let engine = Engine {
            store: Store::new(context),
            versioned: is_extended.then_some(versioned),
            planner,
            plan_context,
            registrar,
            extensions: infos,
        };
        engine.refresh_indexes().await.map_err(|error| {
            LoadError::Registration(DataFusionError::External(error.into()))
        })?;
        Ok(engine)
    }
}

fn find<'a, T: ?Sized>(
    items: &'a [(String, Arc<T>)],
    kind: &str,
    name: &str,
) -> Result<&'a Arc<T>, LoadError> {
    items
        .iter()
        .find(|(item, _)| item == name)
        .map(|(_, item)| item)
        .ok_or_else(|| {
            LoadError::Registration(plan_datafusion_err!(
                "No loaded extension provides the {kind} '{name}'. Load the extension with \
                 '--extension <path>' or {EXTENSIONS_VARIABLE}."
            ))
        })
}

/// Directs the replacements of the rule of an index to this index.
#[derive(Debug)]
struct IndexRule {
    source: String,
    rule: Arc<dyn BgpRule>,
}

impl BgpRule for IndexRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let mut replacements = self.rule.rewrite(bgp)?;
        for replacement in &mut replacements {
            replacement.source.clone_from(&self.source);
        }
        Ok(replacements)
    }
}

/// A [`Store`] with extensions.
pub struct Engine {
    store: Store,
    versioned: Option<VersionedStorage>,
    planner: Option<Arc<dyn QueryPlannerExtension>>,
    plan_context: PlanContext,
    registrar: Registrar,
    extensions: Vec<ExtensionInfo>,
}

impl Engine {
    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn extensions(&self) -> &[ExtensionInfo] {
        &self.extensions
    }

    pub fn http_handlers(&self) -> &[(String, Arc<dyn HttpHandler>)] {
        &self.registrar.http_handlers
    }

    pub fn plan_context(&self) -> &PlanContext {
        &self.plan_context
    }

    pub async fn refresh_indexes(
        &self,
    ) -> Result<Vec<(String, RefreshOutcome)>, rdf_fusion_common::StorageError> {
        match &self.versioned {
            None => Ok(Vec::new()),
            Some(storage) => {
                let state = self.store.context().session_context().state();
                storage.refresh(&state).await
            }
        }
    }

    /// Translates a query in the language of an extension to SPARQL.
    pub fn translate(&self, language: &str, query: &str) -> anyhow::Result<String> {
        let language = find(&self.registrar.query_languages, "query language", language)?;
        Ok(language.translate(query)?)
    }

    pub async fn query(&self, query: &str) -> anyhow::Result<QueryResults> {
        Ok(self.explain(query).await?.0)
    }

    /// Executes the query and returns its physical plan.
    pub async fn explain(
        &self,
        query: &str,
    ) -> anyhow::Result<(QueryResults, Arc<dyn ExecutionPlan>)> {
        if let Some(planner) = &self.planner
            && let Some(result) =
                Box::pin(self.plan_query(planner.as_ref(), query)).await?
        {
            return Ok(result);
        }
        let options = QueryOptions::default();
        let (results, explanation) = self.store.explain_query_opt(query, options).await?;
        Ok((results, explanation.execution_plan))
    }

    /// `evaluate_query` always uses the planner of RDF Fusion. This method repeats its steps with
    /// the planner of an extension. The core should instead take the planner from the context.
    async fn plan_query(
        &self,
        planner: &dyn QueryPlannerExtension,
        query: &str,
    ) -> anyhow::Result<Option<(QueryResults, Arc<dyn ExecutionPlan>)>> {
        let context = self.store.context();
        let config = rdf_fusion::sparql_parser::ParserOptions::default();
        let query: RdfFusionQuery = rdf_fusion::sparql_parser::parse_query(
            &context.create_view(),
            query,
            &config,
        )?;
        let QueryVariant::Select = query.variant() else {
            return Ok(None);
        };
        let state = context.session_context().state();
        let mut plan = query.logical_plan().clone();
        if let Some(encoding) = context.encodings().object_id() {
            plan = rdf_fusion_logical::encoding::object_id::resolve_object_id_constants(
                plan, encoding,
            )
            .await?;
        }
        let plan = state.optimizer().optimize(plan, &state, |_, _| {})?;
        let snapshot = context.storage().snapshot().await?;
        let physical = plan_with_extension(
            planner,
            &self.plan_context,
            &plan,
            snapshot.as_ref(),
            &state,
        )
        .await?;
        let Some(physical) = physical else {
            return Ok(None);
        };
        let stream: SendableRecordBatchStream =
            execute_stream(Arc::clone(&physical), state.task_ctx())?;
        let variables = stream
            .schema()
            .fields()
            .iter()
            .map(|field| rdf_fusion_common::Variable::new_unchecked(field.name()))
            .collect::<Vec<_>>();
        let stream = QuerySolutionStream::try_new(variables.into(), stream)?;
        Ok(Some((QueryResults::Solutions(stream), physical)))
    }
}
