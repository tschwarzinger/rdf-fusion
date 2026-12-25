//! Planning extensions: rewrites of basic graph patterns, optimizer rules, planners, and query
//! languages.

use crate::codec::{PatternMessage, RdfFusionLogicalCodec, decode};
use crate::context::{FfiPlanContext, PlanContext};
use crate::data::FfiOption;
use crate::ffi_object;
use crate::functions::WithFamilies;
use crate::object::{FfiResult, export_future};
use crate::physical_codec::RdfFusionPhysicalCodec;
use async_ffi::FfiFuture;
use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_ffi::physical_optimizer::FFI_PhysicalOptimizerRule;
use prost::Message;
use rdf_fusion_common::{DFResult, QuadPattern};
use rdf_fusion_encoding::typed_family::TypedFamilyRef;
use rdf_fusion_encoding::{EncodingName, RdfFusionEncodings, TermEncoding};
use rdf_fusion_logical::bgp::BgpNode;
use rdf_fusion_logical::quad_pattern::QuadPatternNode;
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

//
// The narrow interface
//

/// A basic graph pattern without any types of DataFusion.
#[derive(Clone, PartialEq, Message)]
pub struct BgpView {
    /// The patterns of the BGP. An entry is `None` if another rule has already replaced it.
    #[prost(message, repeated, tag = "1")]
    pub patterns: Vec<PatternView>,
    /// The conjuncts of the filters on the BGP.
    #[prost(message, repeated, tag = "2")]
    pub filters: Vec<FilterView>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PatternView {
    #[prost(message, optional, tag = "1")]
    pub pattern: Option<PatternMessage>,
}

/// A filter without the conversions between the encodings.
#[derive(Clone, PartialEq, Message)]
pub struct FilterView {
    #[prost(oneof = "FilterKind", tags = "1, 2, 3, 4")]
    pub kind: Option<FilterKind>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum FilterKind {
    #[prost(string, tag = "1")]
    Variable(String),
    /// A term in N-Triples syntax.
    #[prost(string, tag = "2")]
    Term(String),
    #[prost(message, tag = "3")]
    Call(CallView),
    /// An expression that the view does not support. The filter must not be replaced.
    #[prost(string, tag = "4")]
    Opaque(String),
}

/// A call of a function, which is either a SPARQL built-in (e.g., `CONTAINS`) or an IRI.
#[derive(Clone, PartialEq, Message)]
pub struct CallView {
    #[prost(string, tag = "1")]
    pub function: String,
    #[prost(message, repeated, tag = "2")]
    pub args: Vec<FilterView>,
}

/// Replaces parts of a BGP by a scan.
#[derive(Clone, PartialEq, Message)]
pub struct BgpReplacement {
    /// The indices of the patterns that the scan answers.
    #[prost(uint32, repeated, tag = "1")]
    pub patterns: Vec<u32>,
    /// The indices of the filters that the scan evaluates. They are removed from the plan, unless
    /// the host uses the original patterns.
    #[prost(uint32, repeated, tag = "2")]
    pub filters: Vec<u32>,
    #[prost(string, tag = "3")]
    pub source: String,
    #[prost(bytes = "vec", tag = "4")]
    pub payload: Vec<u8>,
    /// The variables that the scan returns, in the encoding of the storage.
    #[prost(string, repeated, tag = "5")]
    pub variables: Vec<String>,
    /// The patterns only have a meaning for this scan (e.g., a search with a special predicate).
    /// The query fails if the scan is not available, instead of matching the patterns with the
    /// quads and silently returning nothing.
    #[prost(bool, tag = "6")]
    pub required: bool,
}

#[derive(Clone, PartialEq, Message)]
struct ReplacementsMessage {
    #[prost(message, repeated, tag = "1")]
    replacements: Vec<BgpReplacement>,
}

pub trait BgpRule: Debug + Send + Sync {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>>;
}

ffi_object! {
    FfiBgpRule for Arc<dyn BgpRule> {
        fn rewrite(this, bgp: SVec<u8>) -> FfiResult<SVec<u8>> {
            let rewrite = || {
                let replacements = this.rewrite(&decode(bgp.as_slice())?)?;
                let message = ReplacementsMessage { replacements };
                Ok(SVec::from(message.encode_to_vec().as_slice()))
            };
            rewrite().into()
        }
    }
}

#[derive(Debug)]
pub struct ForeignBgpRule(pub FfiBgpRule);

impl BgpRule for ForeignBgpRule {
    fn rewrite(&self, bgp: &BgpView) -> DFResult<Vec<BgpReplacement>> {
        let bgp = bgp.encode_to_vec();
        let result = unsafe { (self.0.rewrite)(&self.0, bgp.as_slice().into()) };
        let message: ReplacementsMessage = decode(result.into_result()?.as_slice())?;
        Ok(message.replacements)
    }
}

impl BgpView {
    /// Returns the view and the conjuncts of the filters in the same order.
    pub fn from_node(
        node: &BgpNode,
        encodings: &RdfFusionEncodings,
    ) -> (Self, Vec<Expr>) {
        let patterns = node
            .patterns
            .iter()
            .map(|pattern| PatternView {
                pattern: as_quad_pattern(pattern)
                    .map(|node| PatternMessage::from(node.quad_pattern())),
            })
            .collect();
        let conjuncts = node
            .filters
            .iter()
            .flat_map(|filter| split_conjunction(filter))
            .cloned()
            .collect::<Vec<_>>();
        let filters = conjuncts
            .iter()
            .map(|filter| filter_view(filter, encodings))
            .collect();
        (Self { patterns, filters }, conjuncts)
    }

    pub fn quad_patterns(&self) -> DFResult<Vec<Option<QuadPattern>>> {
        self.patterns
            .iter()
            .map(|view| view.pattern.as_ref().map(QuadPattern::try_from).transpose())
            .collect()
    }
}

pub fn as_quad_pattern(plan: &LogicalPlan) -> Option<&QuadPatternNode> {
    match plan {
        LogicalPlan::Extension(extension) => extension.node.as_any().downcast_ref(),
        _ => None,
    }
}

/// Functions that do not change the term for the purpose of the view.
const CONVERSIONS: [&str; 5] = ["EBV", "ENC_PT", "ENC_TF", "ENC_STR", "DECODE_PT"];

fn filter_view(expr: &Expr, encodings: &RdfFusionEncodings) -> FilterView {
    let call = |function: &str, args: &[&Expr]| {
        FilterKind::Call(CallView {
            function: function.to_owned(),
            args: args.iter().map(|arg| filter_view(arg, encodings)).collect(),
        })
    };
    let opaque = || FilterKind::Opaque(expr.to_string());
    let kind = match expr {
        Expr::Column(column) => FilterKind::Variable(column.name.clone()),
        Expr::Alias(alias) => return filter_view(&alias.expr, encodings),
        Expr::Literal(value, _) => decode_literal(value, encodings)
            .map(FilterKind::Term)
            .unwrap_or_else(opaque),
        Expr::ScalarFunction(function) => {
            let name = function.func.name();
            let args = function.args.iter().collect::<Vec<_>>();
            if args.len() == 1 && CONVERSIONS.contains(&name) {
                return filter_view(args[0], encodings);
            }
            call(name, &args)
        }
        Expr::BinaryExpr(binary) => {
            call(&binary.op.to_string(), &[&binary.left, &binary.right])
        }
        _ => opaque(),
    };
    FilterView { kind: Some(kind) }
}

fn decode_literal(value: &ScalarValue, encodings: &RdfFusionEncodings) -> Option<String> {
    if let ScalarValue::Boolean(Some(value)) = value {
        return Some(value.to_string());
    }
    let array = value.to_array().ok()?;
    let data_type: &DataType = array.data_type();
    let terms = match encodings.try_get_encoding_name(data_type)? {
        EncodingName::PlainTerm => encodings.plain_term().try_new_array(array).ok()?,
        EncodingName::TypedFamily => {
            let array = encodings.typed_family().try_new_array(array).ok()?;
            array.as_plain_term_array().ok()?
        }
        EncodingName::String => {
            let array = encodings.string_encoding().try_new_array(array).ok()?;
            array.as_plain_term_array().ok()?
        }
        EncodingName::ObjectId => return None,
    };
    let term = terms.get(0)?;
    term.as_term().ok().map(|term| term.to_string())
}

//
// Optimizer rules on entire plans
//

/// Rewrites the optimized logical plan. Only sees the nodes after the lowering.
pub trait PlanRule: Debug + Send + Sync {
    fn rewrite(&self, plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>>;
}

pub type PlanRuleFactory =
    Arc<dyn Fn(&PlanContext) -> DFResult<Arc<dyn PlanRule>> + Send + Sync>;

type PlanRuleWithCodec = Arc<(Arc<dyn PlanRule>, RdfFusionLogicalCodec)>;

ffi_object! {
    FfiPlanRuleFactory for WithFamilies<PlanRuleFactory> {
        fn create(this, context: FfiPlanContext) -> FfiResult<FfiPlanRule> {
            context
                .import(&this.families)
                .and_then(|context| {
                    let rule = (this.inner)(&context)?;
                    let codec = RdfFusionLogicalCodec::new(context);
                    Ok(FfiPlanRule::new(Arc::new((rule, codec))))
                })
                .into()
        }
    }
}

ffi_object! {
    FfiPlanRule for PlanRuleWithCodec {
        fn rewrite(this, plan: SVec<u8>) -> FfiResult<FfiOption<SVec<u8>>> {
            let (rule, codec) = this.as_ref();
            let rewrite = || {
                let result = rule.rewrite(codec.decode_plan(plan.as_slice())?)?;
                if !result.transformed {
                    return Ok(FfiOption::None);
                }
                let plan = codec.encode_plan(&result.data)?;
                Ok(FfiOption::Some(plan.as_slice().into()))
            };
            rewrite().into()
        }
    }
}

#[derive(Debug)]
pub struct ForeignPlanRule {
    inner: FfiPlanRule,
    codec: RdfFusionLogicalCodec,
}

impl ForeignPlanRule {
    pub fn try_new(
        factory: &FfiPlanRuleFactory,
        context: &PlanContext,
        families: &[TypedFamilyRef],
    ) -> DFResult<Self> {
        let ffi = FfiPlanContext::new(context, families);
        Ok(Self {
            inner: unsafe { (factory.create)(factory, ffi) }.into_result()?,
            codec: RdfFusionLogicalCodec::new(context.clone()),
        })
    }
}

impl PlanRule for ForeignPlanRule {
    fn rewrite(&self, plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>> {
        // Some plans contain nodes that the codec does not know (e.g., those for loading files). The
        // rule is only an optimization, so they are not changed.
        let bytes = match self.codec.encode_plan(&plan) {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::debug!("Skipped a rule of an extension: {error}");
                return Ok(Transformed::no(plan));
            }
        };
        let result =
            unsafe { (self.inner.rewrite)(&self.inner, bytes.as_slice().into()) };
        match result.into_result()? {
            FfiOption::None => Ok(Transformed::no(plan)),
            FfiOption::Some(bytes) => {
                Ok(Transformed::yes(self.codec.decode_plan(bytes.as_slice())?))
            }
        }
    }
}

pub type PhysicalRule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// How the physical plan is passed to a rule of an extension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhysicalRuleMode {
    /// Each node is a proxy (`FFI_PhysicalOptimizerRule`).
    Opaque,
    /// The plan is serialized. Unknown nodes are opaque references.
    Protobuf,
}

type RuleWithFamilies = WithFamilies<crate::extension::PhysicalRuleFactory>;

ffi_object! {
    FfiPhysicalRule for RuleWithFamilies {
        fn opaque(this, context: FfiPlanContext) -> FfiResult<FFI_PhysicalOptimizerRule> {
            context
                .import(&this.families)
                .and_then(|context| (this.inner)(&context))
                .map(|rule| {
                    let runtime = Some(crate::object::runtime().clone());
                    FFI_PhysicalOptimizerRule::new(rule, runtime)
                })
                .into()
        }
        fn create(this, context: FfiPlanContext) -> FfiResult<FfiSerializedRule> {
            context
                .import(&this.families)
                .and_then(|context| {
                    let rule = (this.inner)(&context)?;
                    Ok(FfiSerializedRule::new(Arc::new((rule, context))))
                })
                .into()
        }
    }
}

type PreparedRule = Arc<(PhysicalRule, PlanContext)>;

ffi_object! {
    FfiSerializedRule for PreparedRule {
        fn optimize(this, plan: SVec<u8>) -> FfiResult<SVec<u8>> {
            let (rule, context) = this.as_ref();
            let optimize = || {
                let config = context.environment.config.options();
                let codec = RdfFusionPhysicalCodec::new(context.clone(), HashMap::new());
                let plan = codec.decode_plan(plan.as_slice())?;
                let plan = rule.optimize(plan, config)?;
                Ok(SVec::from(codec.encode_plan(plan)?.as_slice()))
            };
            optimize().into()
        }
    }
}

#[derive(Debug)]
pub struct ForeignPhysicalRule {
    pub inner: FfiSerializedRule,
    pub context: PlanContext,
    pub operators: HashMap<String, Arc<dyn crate::physical_codec::Operator>>,
}

impl PhysicalOptimizerRule for ForeignPhysicalRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let codec =
            RdfFusionPhysicalCodec::new(self.context.clone(), self.operators.clone());
        let bytes = codec.encode_plan(plan)?;
        let result =
            unsafe { (self.inner.optimize)(&self.inner, bytes.as_slice().into()) };
        codec.decode_plan(result.into_result()?.as_slice())
    }

    fn name(&self) -> &str {
        "ForeignPhysicalRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

//
// Physical planner
//

/// Plans an entire query. Quad patterns are planned by the host (see
/// [`QuadPatternRefExec`](crate::physical_codec::QuadPatternRefExec)).
#[async_trait]
pub trait QueryPlannerExtension: Debug + Send + Sync {
    /// Returns `None` if the planner of the host should be used.
    async fn plan(
        &self,
        context: &PlanContext,
        plan: &LogicalPlan,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>>;
}

type SharedPlanner = WithFamilies<crate::extension::PlannerFactory>;
type PreparedPlanner = Arc<(Arc<dyn QueryPlannerExtension>, PlanContext)>;

ffi_object! {
    FfiPlannerFactory for SharedPlanner {
        fn create(this, context: FfiPlanContext) -> FfiResult<FfiPlanner> {
            context
                .import(&this.families)
                .and_then(|context| {
                    let planner = (this.inner)(&context)?;
                    Ok(FfiPlanner::new(Arc::new((planner, context))))
                })
                .into()
        }
    }
}

ffi_object! {
    FfiPlanner for PreparedPlanner {
        fn plan(this, plan: SVec<u8>) -> FfiFuture<FfiResult<FfiOption<SVec<u8>>>> {
            let this = Arc::clone(this);
            export_future(async move {
                let (planner, context) = this.as_ref();
                let plan = RdfFusionLogicalCodec::new(context.clone())
                    .decode_plan(plan.as_slice())?;
                let Some(plan) = planner.plan(context, &plan).await? else {
                    return Ok(FfiOption::None);
                };
                let codec = RdfFusionPhysicalCodec::new(context.clone(), HashMap::new());
                Ok(FfiOption::Some(codec.encode_plan(plan)?.as_slice().into()))
            })
        }
    }
}

#[derive(Debug)]
pub struct ForeignPlanner(pub FfiPlanner);

impl ForeignPlanner {
    pub fn try_new(
        factory: &FfiPlannerFactory,
        context: &PlanContext,
        families: &[TypedFamilyRef],
    ) -> DFResult<Self> {
        let context = FfiPlanContext::new(context, families);
        let planner = unsafe { (factory.create)(factory, context) }.into_result()?;
        Ok(Self(planner))
    }
}

#[async_trait]
impl QueryPlannerExtension for ForeignPlanner {
    async fn plan(
        &self,
        context: &PlanContext,
        plan: &LogicalPlan,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let bytes = RdfFusionLogicalCodec::new(context.clone()).encode_plan(plan)?;
        let future = unsafe { (self.0.plan)(&self.0, bytes.as_slice().into()) };
        let result: Option<SVec<u8>> = future.await.into_result()?.into();
        let codec = RdfFusionPhysicalCodec::new(context.clone(), HashMap::new());
        result
            .map(|bytes| codec.decode_plan(bytes.as_slice()))
            .transpose()
    }
}

//
// Query languages
//

/// Translates another query language to SPARQL.
///
/// The host then checks and plans the result like any other query. A language that cannot be
/// expressed in SPARQL can return a logical plan via the codec instead, but then depends on
/// DataFusion.
pub trait QueryLanguage: Debug + Send + Sync {
    fn translate(&self, query: &str) -> DFResult<String>;
}

ffi_object! {
    FfiQueryLanguage for Arc<dyn QueryLanguage> {
        fn translate(this, query: SString) -> FfiResult<SString> {
            this.translate(query.as_ref())
                .map(|query| SString::from(query.as_str()))
                .into()
        }
    }
}

#[derive(Debug)]
pub struct ForeignQueryLanguage(pub FfiQueryLanguage);

impl QueryLanguage for ForeignQueryLanguage {
    fn translate(&self, query: &str) -> DFResult<String> {
        let result = unsafe { (self.0.translate)(&self.0, query.into()) };
        Ok(result.into_result()?.to_string())
    }
}
