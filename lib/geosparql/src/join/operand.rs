//! Functions that compute the inputs of spatial joins from decoded RDF terms.

use crate::crs::{resolve_all, to_lon_lat};
use crate::family::{GeometryFamily, GeometryFamilyArray};
use crate::functions::{to_doubles, to_units};
use crate::metric::{angular_distance_bounds, distance_bounds};
use crate::relation::{prepare_operand, replace_empty_geometries};
use crate::sedona::geometry_field;
use crate::units::Unit;
use datafusion::arrow::array::{Array, ArrayRef, BinaryArray, new_null_array};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::exec_err;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use rdf_fusion_common::{AResult, DFResult};
use rdf_fusion_encoding::typed_family::{FamilyArray, TypedFamily, TypedFamilyChild};
use rdf_fusion_encoding::{DowncastEncodingArgs, RdfFusionEncodings, TermEncoding};
use rdf_fusion_functions::scalar::args::ScalarSparqlFunctionArgs;
use std::sync::Arc;

/// Computes an input of a spatial join. The result is null if the term is not a geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinOperand {
    /// The geometry (as WKB) in the same form that is used for evaluating relations.
    Geometry {
        /// Whether geometry collections are allowed.
        allow_collections: bool,
    },
    /// The geometry (as WKB) for [`Relation::SfEquals`](crate::relation::Relation::SfEquals),
    /// which also holds for two empty geometries.
    GeometryForEquality,
    /// A geometry (as WKB) that intersects all geometries within a distance. The arguments are the
    /// geometry, the distance, and the unit.
    DistanceBounds,
}

impl JoinOperand {
    /// Creates a function that computes this operand.
    pub fn into_udf(self, encodings: RdfFusionEncodings) -> ScalarUDF {
        let data_type = encodings.typed_family().data_type().clone();
        let (name, arity) = match self {
            JoinOperand::Geometry { .. } => ("geosparql_geometry", 1),
            JoinOperand::GeometryForEquality => ("geosparql_geometry_for_equality", 1),
            JoinOperand::DistanceBounds => ("geosparql_distance_bounds", 3),
        };
        ScalarUDF::new_from_impl(JoinOperandUdf {
            operand: self,
            name,
            encodings,
            signature: Signature::exact(vec![data_type; arity], Volatility::Immutable),
        })
    }

    fn evaluate(self, children: &[TypedFamilyChild]) -> AResult<ArrayRef> {
        let num_rows = children[0].number_rows();
        if children[0].family().family_id() != GeometryFamily::FAMILY_ID {
            return Ok(new_null_array(&DataType::Binary, num_rows));
        }
        let geometries =
            GeometryFamilyArray::from_array_unchecked(children[0].to_array());
        // All geometries are transformed to the same coordinates, such that they can be compared.
        let geometries = to_lon_lat(geometries.wkb(), &resolve_all(geometries.crs())?)?;
        Ok(match self {
            JoinOperand::Geometry { allow_collections } => {
                Arc::new(prepare_operand(&geometries, allow_collections)?)
            }
            JoinOperand::GeometryForEquality => Arc::new(replace_empty_geometries(
                &prepare_operand(&geometries, false)?,
            )?),
            JoinOperand::DistanceBounds => Arc::new(bounds(&geometries, children)?),
        })
    }
}

fn bounds(
    geometries: &BinaryArray,
    children: &[TypedFamilyChild],
) -> AResult<BinaryArray> {
    let num_rows = children[0].number_rows();
    let (Some(distances), Some(units)) =
        (to_doubles(&children[1])?, to_units(&children[2]))
    else {
        return Ok(BinaryArray::new_null(num_rows));
    };
    let bounds = (0..num_rows)
        .map(|row| {
            let distance = distances.is_valid(row).then(|| distances.value(row));
            let unit = units.value(row).and_then(Unit::from_iri);
            let (Some(distance), Some(unit)) = (distance, unit) else {
                return Ok(None);
            };
            if geometries.is_null(row) {
                return Ok(None);
            }
            let wkb = geometries.value(row);
            match unit {
                Unit::Length(metres) => distance_bounds(wkb, distance * metres),
                Unit::Angle(degrees) => angular_distance_bounds(wkb, distance * degrees),
            }
        })
        .collect::<AResult<Vec<_>>>()?;
    Ok(bounds.iter().map(Option::as_deref).collect())
}

/// Implements [`JoinOperand`] for the typed family encoding.
#[derive(Debug, PartialEq, Eq, Hash)]
struct JoinOperandUdf {
    operand: JoinOperand,
    name: &'static str,
    encodings: RdfFusionEncodings,
    signature: Signature,
}

impl ScalarUDFImpl for JoinOperandUdf {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Binary)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> DFResult<FieldRef> {
        // SedonaDB requires the metadata of the field.
        Ok(Arc::new(geometry_field(self.name)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let args = ScalarSparqlFunctionArgs::try_from_args(&args, &self.encodings)?;
        let Some(DowncastEncodingArgs::TypedFamily(args)) = args.downcast_arrays() else {
            return exec_err!("{} was called with an unsupported encoding", self.name);
        };
        let result = args.map_children(
            |children| self.operand.evaluate(children),
            &DataType::Binary,
        )?;
        Ok(ColumnarValue::Array(result))
    }
}
