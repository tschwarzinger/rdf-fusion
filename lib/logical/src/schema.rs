//! Utilities for logical schemas.

use datafusion::arrow::datatypes::Schema;
use datafusion::common::DFSchema;
use datafusion::logical_expr::LogicalPlan;
use std::sync::Arc;

/// Merges `other` into `schema`, exactly like [`DFSchema::merge`].
///
/// [`DFSchema::merge`] detects duplicate fields by hashing every field of `schema`, including its
/// data type. Hashing the (large) union types of RDF Fusion's encodings dominates the cost of
/// creating some of RDF Fusion's logical nodes (e.g., a BGP). As schemas are small, this function
/// instead compares the fields of `other` with every field of `schema`, which only compares the
/// data types of fields with the same name.
pub fn merge_schema(schema: &mut DFSchema, other: &DFSchema) {
    if other.fields().is_empty() {
        return;
    }

    let mut new_fields = Vec::new();
    for (qualifier, field) in other.iter() {
        // Same rules as `DFSchema::merge`: qualified fields are duplicates if the qualifier and
        // the field match, unqualified fields if any field has the same name.
        let duplicate =
            schema
                .iter()
                .any(|(existing_qualifier, existing_field)| match qualifier {
                    Some(qualifier) => {
                        existing_qualifier == Some(qualifier) && existing_field == field
                    }
                    None => existing_field.name() == field.name(),
                });
        if !duplicate {
            new_fields.push((qualifier.cloned(), Arc::clone(field)));
        }
    }

    let mut metadata = schema.metadata().clone();
    metadata.extend(other.metadata().clone());
    let mut qualifiers = schema
        .iter()
        .map(|(qualifier, _)| qualifier.cloned())
        .collect::<Vec<_>>();
    let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    for (qualifier, field) in new_fields {
        qualifiers.push(qualifier);
        fields.push(field);
    }

    let inner = Arc::new(Schema::new_with_metadata(fields, metadata));
    let merged = DFSchema::from_field_specific_qualified_schema(qualifiers, &inner)
        .and_then(|merged| {
            merged.with_functional_dependencies(schema.functional_dependencies().clone())
        });
    match merged {
        Ok(merged) => *schema = merged,
        // `DFSchema::merge` does not validate the names of the merged schema.
        Err(_) => schema.merge(other),
    }
}

/// Merges all `schemas` into a single [`DFSchema`], producing the same result as folding
/// [`DFSchema::merge`] from left to right, without building intermediate schemas or hashing
/// every field's data type.
pub fn merge_schemas<'a>(schemas: impl IntoIterator<Item = &'a DFSchema>) -> DFSchema {
    let mut iter = schemas.into_iter();
    let Some(first) = iter.next() else {
        return DFSchema::empty();
    };
    let Some(second) = iter.next() else {
        return first.clone();
    };

    let mut qualifiers = first
        .iter()
        .map(|(qualifier, _)| qualifier.cloned())
        .collect::<Vec<_>>();
    let mut fields = first.fields().iter().cloned().collect::<Vec<_>>();
    let mut metadata = first.metadata().clone();

    let mut append_schema = |other: &DFSchema| {
        if other.fields().is_empty() {
            return;
        }
        for (qualifier, field) in other.iter() {
            let duplicate = qualifiers.iter().zip(fields.iter()).any(
                |(existing_qualifier, existing_field)| match qualifier {
                    Some(qualifier) => {
                        existing_qualifier.as_ref() == Some(qualifier)
                            && existing_field == field
                    }
                    None => existing_field.name() == field.name(),
                },
            );
            if !duplicate {
                qualifiers.push(qualifier.cloned());
                fields.push(Arc::clone(field));
            }
        }
        metadata.extend(other.metadata().clone());
    };

    append_schema(second);
    let mut rest = Vec::new();
    for other in iter {
        append_schema(other);
        rest.push(other);
    }

    let inner = Arc::new(Schema::new_with_metadata(fields, metadata));
    let merged = DFSchema::from_field_specific_qualified_schema(qualifiers, &inner)
        .and_then(|merged| {
            merged.with_functional_dependencies(first.functional_dependencies().clone())
        });
    match merged {
        Ok(merged) => merged,
        // `DFSchema::merge` does not validate the names of the merged schema.
        Err(_) => {
            let mut fallback = first.clone();
            fallback.merge(second);
            for other in rest {
                fallback.merge(other);
            }
            fallback
        }
    }
}

/// Merges the schemas of `inputs`, exactly like DataFusion's
/// [`merge_schema`](datafusion::logical_expr::utils::merge_schema) (see [`merge_schema`]).
pub fn merge_input_schemas(inputs: &[&LogicalPlan]) -> DFSchema {
    merge_schemas(inputs.iter().map(|input| input.schema().as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::TableReference;

    fn schema(fields: &[(Option<&str>, &str, DataType)]) -> DFSchema {
        DFSchema::new_with_metadata(
            fields
                .iter()
                .map(|(qualifier, name, data_type)| {
                    (
                        qualifier.map(TableReference::bare),
                        Arc::new(Field::new(*name, data_type.clone(), true)),
                    )
                })
                .collect(),
            Default::default(),
        )
        .unwrap()
    }

    #[test]
    fn merge_schema_equals_df_schema_merge() {
        let schemas = [
            schema(&[(None, "a", DataType::Int32), (None, "b", DataType::Utf8)]),
            schema(&[(None, "b", DataType::Int32), (None, "c", DataType::Utf8)]),
            schema(&[
                (Some("t"), "a", DataType::Int32),
                (Some("t"), "d", DataType::Utf8),
            ]),
            schema(&[
                (Some("t"), "a", DataType::Int64),
                (Some("u"), "a", DataType::Int32),
            ]),
            schema(&[]),
        ];
        for lhs in &schemas {
            for rhs in &schemas {
                let mut expected = lhs.clone();
                expected.merge(rhs);
                let mut actual = lhs.clone();
                merge_schema(&mut actual, rhs);
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn merge_schemas_equals_fold_df_schema_merge() {
        let schemas = [
            schema(&[(None, "a", DataType::Int32), (None, "b", DataType::Utf8)]),
            schema(&[(None, "b", DataType::Int32), (None, "c", DataType::Utf8)]),
            schema(&[
                (Some("t"), "a", DataType::Int32),
                (Some("t"), "d", DataType::Utf8),
            ]),
            schema(&[
                (Some("t"), "a", DataType::Int64),
                (Some("u"), "a", DataType::Int32),
            ]),
            schema(&[]),
        ];
        let expected = schemas.iter().fold(DFSchema::empty(), |mut acc, s| {
            acc.merge(s);
            acc
        });
        let actual = merge_schemas(schemas.iter());
        assert_eq!(actual, expected);
    }
}
