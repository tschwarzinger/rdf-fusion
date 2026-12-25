//! Shows how to fuzz an extension with additional literals and functions.

use datafusion::arrow::array::BooleanArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::exec_err;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use oxigraph::model::{Literal, NamedNode, Term};
use rdf_fusion::common::DFResult;
use rdf_fusion::encoding::typed_family::{BooleanFamilyArray, DowncastTypedFamilyArray};
use rdf_fusion::encoding::{
    DowncastEncodingArgs, EncodingArray, RdfFusionEncodings, TermEncoding,
};
use rdf_fusion::execution::RdfFusionContextBuilder;
use rdf_fusion::extensions::functions::FunctionName;
use rdf_fusion::functions::scalar::args::ScalarSparqlFunctionArgs;
use rdf_fusion::functions::scalar::signature::SparqlUDFTypeSignatureBuilder;
use rdf_fusion_fuzz::case::{Case, Target};
use rdf_fusion_fuzz::extension::{
    Extensions, FunctionSpec, FuzzExtension, Kind, ReferenceFunction,
};
use rdf_fusion_fuzz::minimize::MinimizeOptions;
use rdf_fusion_fuzz::rng::case_seed;
use rdf_fusion_fuzz::runner::Runner;
use std::sync::Arc;

const POINT: &str = "http://example.org/geo#point";
const IS_ORIGIN: &str = "http://example.org/geo#isOrigin";

/// An extension with a datatype for points and a function for them.
#[derive(Debug)]
struct PointExtension;

impl FuzzExtension for PointExtension {
    fn literals(&self) -> Vec<(Kind, String)> {
        ["0 0", "1 2", "invalid"]
            .iter()
            .map(|point| (Kind::Custom("point"), format!("\"{point}\"^^<{POINT}>")))
            .collect()
    }

    fn functions(&self) -> Vec<FunctionSpec> {
        vec![FunctionSpec {
            iri: IS_ORIGIN,
            arguments: vec![Kind::Custom("point")],
            result: Kind::Boolean,
        }]
    }

    fn configure(&self, builder: RdfFusionContextBuilder) -> RdfFusionContextBuilder {
        builder.with_scalar_functions(vec![Box::new(|encodings| {
            Arc::new(ScalarUDF::new_from_impl(IsOriginUDF::new(encodings)))
        })])
    }

    fn reference_functions(&self) -> Vec<(NamedNode, ReferenceFunction)> {
        let function = |arguments: &[Term]| match arguments {
            [Term::Literal(point)] if point.datatype().as_str() == POINT => {
                Some(Literal::from(point.value() == "0 0").into())
            }
            _ => None,
        };
        vec![(NamedNode::new_unchecked(IS_ORIGIN), Arc::new(function))]
    }
}

#[test]
fn extension_is_fuzzed() {
    let extensions = Extensions(vec![Arc::new(PointExtension)]);
    let runner = Runner::new(extensions).expect("Can create a runner");
    let mut findings = Vec::new();
    let mut uses = 0;
    for target in [Target::Query, Target::Metamorphic] {
        for i in 0..200 {
            let seed = case_seed(1, i);
            let text = match runner.generate(target, seed) {
                Case::Query(case) => case.query,
                Case::Metamorphic(case) => case.parts.join(" "),
                _ => unreachable!("The other targets are not used"),
            };
            if !text.contains(IS_ORIGIN) {
                continue;
            }
            uses += 1;
            let finding = runner.fuzz(target, seed, MinimizeOptions::default(), |_| {});
            findings.extend(finding.filter(|finding| finding.known_issue.is_none()));
        }
    }
    drop(runner);
    let findings = findings.iter().map(ToString::to_string).collect::<Vec<_>>();
    assert!(findings.is_empty(), "{}", findings.join("\n\n"));
    assert!(uses > 10, "The function was only used {uses} times");
}

/// Returns whether a point is the origin. The result for all other terms is an error.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct IsOriginUDF {
    encodings: RdfFusionEncodings,
    name: String,
    signature: Signature,
}

impl IsOriginUDF {
    fn new(encodings: RdfFusionEncodings) -> Self {
        let type_signature = SparqlUDFTypeSignatureBuilder::new()
            .with_supported_encoding(encodings.typed_family().as_ref())
            .with_unary_arity()
            .build();
        Self {
            encodings,
            name: FunctionName::Custom(NamedNode::new_unchecked(IS_ORIGIN)).to_string(),
            signature: Signature::new(type_signature, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for IsOriginUDF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.encodings.typed_family().data_type().clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let args = ScalarSparqlFunctionArgs::try_from_args(&args, &self.encodings)?;
        let Some(DowncastEncodingArgs::TypedFamily(args)) = args.downcast_arrays() else {
            return exec_err!("The encoding is not supported");
        };
        let encoding = self.encodings.typed_family();
        let result =
            args.map_children_tf_unary(|child| match child.as_downcast_array() {
                DowncastTypedFamilyArray::Unknown(array) => {
                    let result = array
                        .values()
                        .iter()
                        .zip(array.data_types())
                        .map(|(value, datatype)| {
                            (datatype == Some(POINT)).then_some(value == Some("0 0"))
                        })
                        .collect::<BooleanArray>();
                    encoding.create_array_from_family(BooleanFamilyArray::new(result))
                }
                _ => encoding.create_null_array(child.to_array().len()),
            })?;
        Ok(ColumnarValue::Array(result.into_array_ref()))
    }
}
