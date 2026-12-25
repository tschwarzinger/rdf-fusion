use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArrayType};
use datafusion::arrow::datatypes::{DataType, Int8Type, Int64Type};
use datafusion::common::cast::as_struct_array;
use datafusion::common::{Result as DFResult, ScalarValue, exec_err};
use twox_hash::XxHash64;

/// A hash of an encoded RDF term. The hash is part of the storage format and must not change.
pub type TermHash = u64;

/// The hash of `null`, which represents the default graph.
pub const DEFAULT_GRAPH_HASH: TermHash = 0;

const SEED: u64 = 0;

/// Computes the [`TermHash`]es of the encoded terms in `array`.
///
/// Supports the encodings of the quad storages (object ids, strings, and plain terms).
pub fn hash_terms(array: &dyn Array) -> DFResult<Vec<TermHash>> {
    let mut hashes = Vec::with_capacity(array.len());
    match array.data_type() {
        DataType::Int64 => {
            let array = array.as_primitive::<Int64Type>();
            if array.null_count() == 0 {
                hashes.extend(array.values().iter().copied().map(hash_i64));
            } else {
                hashes
                    .extend(array.iter().map(|v| v.map_or(DEFAULT_GRAPH_HASH, hash_i64)));
            }
        }
        DataType::Utf8 => hash_strings(array.as_string::<i32>(), &mut hashes),
        DataType::LargeUtf8 => hash_strings(array.as_string::<i64>(), &mut hashes),
        DataType::Utf8View => hash_strings(array.as_string_view(), &mut hashes),
        DataType::Int8 => hashes.extend(
            array
                .as_primitive::<Int8Type>()
                .iter()
                .map(|v| v.map_or(DEFAULT_GRAPH_HASH, |v| hash_i64(i64::from(v)))),
        ),
        DataType::Struct(_) => {
            let array = as_struct_array(array)?;
            hashes.resize(array.len(), DEFAULT_GRAPH_HASH);
            for column in array.columns() {
                for (hash, column_hash) in hashes.iter_mut().zip(hash_terms(column)?) {
                    *hash = mix(hash.rotate_left(5) ^ column_hash);
                }
            }
            for (row, hash) in hashes.iter_mut().enumerate() {
                if array.is_null(row) {
                    *hash = DEFAULT_GRAPH_HASH;
                }
            }
        }
        other => return exec_err!("Cannot hash terms of type {other}."),
    }
    Ok(hashes)
}

/// Computes the [`TermHash`] of an encoded term.
pub fn hash_term(term: &ScalarValue) -> DFResult<TermHash> {
    let array: ArrayRef = term.to_array()?;
    Ok(hash_terms(array.as_ref())?[0])
}

fn hash_strings<'a>(array: impl StringArrayType<'a>, hashes: &mut Vec<TermHash>) {
    // Consecutive terms are often equal, as quads are sorted.
    let mut previous = None;
    for value in array.iter() {
        let hash = match (value, previous) {
            (None, _) => DEFAULT_GRAPH_HASH,
            (Some(value), Some((previous, hash))) if value == previous => hash,
            (Some(value), _) => {
                let hash = XxHash64::oneshot(SEED, value.as_bytes());
                previous = Some((value, hash));
                hash
            }
        };
        hashes.push(hash);
    }
}

pub(super) fn hash_i64(value: i64) -> TermHash {
    // The offset ensures that the object id 0 does not collide with the default graph.
    mix((value as u64).wrapping_add(0x9E37_79B9_7F4A_7C15))
}

/// The finalizer of SplitMix64.
fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray, StringViewArray};

    /// The hashes are stored in files.
    #[test]
    fn hashes_are_stable() {
        let ids = Int64Array::from(vec![Some(0), Some(42), None]);
        assert_eq!(
            hash_terms(&ids).unwrap(),
            vec![16294208416658607535, hash_i64(42), DEFAULT_GRAPH_HASH]
        );
        let strings = StringArray::from(vec![Some(""), Some(""), None]);
        assert_eq!(
            hash_terms(&strings).unwrap(),
            vec![
                17241709254077376921,
                17241709254077376921,
                DEFAULT_GRAPH_HASH
            ]
        );
    }

    #[test]
    fn string_types_have_equal_hashes() {
        let values = vec![Some("<http://example.com/a>"), Some("\"b\""), None];
        assert_eq!(
            hash_terms(&StringArray::from(values.clone())).unwrap(),
            hash_terms(&StringViewArray::from(values)).unwrap()
        );
    }
}
