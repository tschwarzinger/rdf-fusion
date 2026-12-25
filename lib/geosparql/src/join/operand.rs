//! Functions that compute the inputs of spatial joins from decoded RDF terms.

use crate::crs::{Crs, resolve_all, transform};
use crate::family::{GeometryFamily, GeometryFamilyArray};
use crate::functions::{to_doubles, to_units};
use crate::join::candidate::{Original, candidate_rect, encode_inexact, is_exact, world};
use crate::metric::{angular_distance_bounds, distance_bounds};
use crate::relation::{
    Relation, is_empty_operand, prepare_operand, replace_empty_geometries,
};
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
use std::borrow::Cow;
use std::sync::Arc;

/// Computes an input of a spatial join, which is either a geometry with longitude/latitude coordinates
/// or a geometry collection that contains the original geometry and a rectangle for the index. The
/// result is null if the term is not a (valid) geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinOperand {
    /// An argument of a relation that is evaluated by the join.
    Relation {
        /// The relation.
        relation: Relation,
        /// Whether this is the first argument.
        is_first: bool,
    },
    /// An argument of a relation or distance that is evaluated after the join. The join only determines
    /// candidates.
    Candidate {
        /// Whether geometry collections are allowed.
        allow_collections: bool,
    },
    /// The first argument of a distance whose bounds are computed for the second argument. The distance
    /// is only symmetric if the first geometry does not have a projected CRS. Otherwise, the operand is
    /// a candidate for all geometries.
    FirstOfDistance,
    /// Contains all geometries within a distance. The arguments are the geometry, the distance, and the
    /// unit.
    DistanceBounds {
        /// Whether this is the first argument.
        is_first: bool,
    },
}

impl JoinOperand {
    /// Creates a function that computes this operand.
    pub fn into_udf(self, encodings: RdfFusionEncodings) -> ScalarUDF {
        let data_type = encodings.typed_family().data_type().clone();
        let (name, arity) = match self {
            JoinOperand::Relation { .. } => ("geosparql_geometry", 1),
            JoinOperand::Candidate { .. } | JoinOperand::FirstOfDistance => {
                ("geosparql_candidate", 1)
            }
            JoinOperand::DistanceBounds { .. } => ("geosparql_distance_bounds", 3),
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
        let crs = resolve_all(geometries.crs())?;
        Ok(match self {
            JoinOperand::Relation { relation, is_first } => {
                let mut wkb =
                    prepare_operand(geometries.wkb(), relation.supports_collections())?;
                if relation == Relation::SfEquals {
                    wkb = replace_empty_geometries(&wkb)?;
                }
                let is_first = Some(is_first);
                Arc::new(mark_inexact_geometries(&wkb, &crs, is_first)?)
            }
            JoinOperand::Candidate { allow_collections } => {
                let wkb = prepare_operand(geometries.wkb(), allow_collections)?;
                Arc::new(mark_inexact_geometries(&wkb, &crs, None)?)
            }
            JoinOperand::FirstOfDistance => {
                let wkb = prepare_operand(geometries.wkb(), true)?;
                let wkb = mark_inexact_geometries(&wkb, &crs, None)?;
                if crs.iter().all(|crs| crs.metres_per_unit().is_none()) {
                    return Ok(Arc::new(wkb));
                }
                let world = encode_inexact(world(), None);
                let wkb = wkb.iter().zip(&crs).map(|(wkb, crs)| {
                    wkb.map(|wkb| match crs.metres_per_unit() {
                        Some(_) => world.as_slice(),
                        None => wkb,
                    })
                });
                Arc::new(wkb.collect::<BinaryArray>())
            }
            JoinOperand::DistanceBounds { is_first } => {
                Arc::new(bounds(geometries.wkb(), &crs, is_first, children)?)
            }
        })
    }
}

/// Encodes geometries that cannot be compared directly. The original geometries are only required if
/// the join evaluates the relation (i.e., if `is_first` is given).
fn mark_inexact_geometries(
    geometries: &BinaryArray,
    crs: &[Crs],
    is_first: Option<bool>,
) -> AResult<BinaryArray> {
    let mut is_all_exact = true;
    let mut result = Vec::with_capacity(geometries.len());
    for (wkb, crs) in geometries.iter().zip(crs) {
        let Some(wkb) = wkb else {
            result.push(None);
            continue;
        };
        // Empty geometries do not have a position in any CRS.
        if is_exact(wkb, *crs)? || is_empty_operand(wkb)? {
            result.push(Some(Cow::Borrowed(wkb)));
            continue;
        }
        is_all_exact = false;
        let original = is_first.map(|is_first| Original {
            wkb,
            crs: *crs,
            is_first,
        });
        result.push(
            candidate_rect(wkb, *crs, 0.0)?
                .map(|rect| Cow::Owned(encode_inexact(rect, original))),
        );
    }
    if is_all_exact {
        return Ok(geometries.clone());
    }
    Ok(result.iter().map(Option::as_deref).collect())
}

fn bounds(
    geometries: &BinaryArray,
    crs: &[Crs],
    is_first: bool,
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
            if distance.is_nan() || distance < 0.0 || is_empty_operand(wkb)? {
                return Ok(None);
            }
            if is_first
                && let (Unit::Length(metres), Some(metres_per_unit)) =
                    (unit, crs[row].metres_per_unit())
            {
                // The distance is measured in the projected CRS. The factor and the constant account
                // for rounding.
                let distance = distance * metres / metres_per_unit * (1.0 + 1e-9) + 1e-6;
                let rect = candidate_rect(wkb, crs[row], distance)?;
                return Ok(rect.map(|rect| encode_inexact(rect, None)));
            }
            let wkb = transform(wkb, crs[row], Crs::LonLat)?;
            let bounds = match (unit, &wkb) {
                (_, None) => None,
                (Unit::Length(metres), Some(wkb)) => {
                    distance_bounds(wkb, distance * metres)?
                }
                (Unit::Angle(degrees), Some(wkb)) => {
                    angular_distance_bounds(wkb, distance * degrees)?
                }
            };
            // Without valid longitudes and latitudes, there can still be a distance in the CRS of the
            // first geometry.
            Ok(bounds.or_else(|| (!is_first).then(|| encode_inexact(world(), None))))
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
