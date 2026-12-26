//! A cheaper transfer of typed family arrays.
//!
//! The typed family encoding is a dense union with many children, and usually only one or two of them
//! contain values. The conversion to the C data interface allocates memory for each child, including
//! the empty ones, and this dominates the cost of calling a function with a small batch. Hence, only
//! the children with values are transferred. The receiver adds the others.

use crate::data::FfiArray;
use arrow::array::{Array, ArrayData, ArrayRef, UnionArray, make_array, new_empty_array};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType, UnionFields, UnionMode};
use rdf_fusion_common::DFResult;
use std::sync::Arc;

/// All children are present.
const ALL: u64 = u64::MAX;

#[repr(C)]
#[derive(Debug)]
pub struct FfiCompactArray {
    array: FfiArray,
    /// The positions of the children that are present as a bit set, or [`ALL`].
    children: u64,
}

impl FfiCompactArray {
    pub fn new(array: &ArrayRef) -> Self {
        Self::try_compact(array).unwrap_or_else(|| Self {
            array: FfiArray::new(array),
            children: ALL,
        })
    }

    fn try_compact(array: &ArrayRef) -> Option<Self> {
        let union = array.as_any().downcast_ref::<UnionArray>()?;
        let DataType::Union(fields, UnionMode::Dense) = union.data_type() else {
            return None;
        };
        let offsets = union.offsets()?;
        if fields.len() >= 64 {
            return None;
        }
        let mut present = 0;
        let mut children = Vec::new();
        for (position, (type_id, _)) in fields.iter().enumerate() {
            let child = union.child(type_id);
            if !child.is_empty() {
                present |= 1 << position;
                children.push(child.to_data());
            }
        }
        let data_type = DataType::Union(UnionFields::empty(), UnionMode::Dense);
        let data = ArrayData::builder(data_type)
            .len(union.len())
            .add_buffer(union.type_ids().inner().clone())
            .add_buffer(offsets.inner().clone())
            .child_data(children);
        // The type is not transferred.
        let data = unsafe { data.build_unchecked() };
        Some(Self {
            array: FfiArray::from_data(&data),
            children: present,
        })
    }

    pub fn into_array(self, template: &ArrayTemplate) -> DFResult<ArrayRef> {
        let ArrayTemplate { data_type, empty } = template;
        let DataType::Union(fields, mode) = data_type else {
            return self.array.into_array(data_type);
        };
        if self.children == ALL {
            return self.array.into_array(data_type);
        }
        let is_present = |position: usize| self.children & (1 << position) != 0;
        let transferred = fields
            .iter()
            .enumerate()
            .filter(|(position, _)| is_present(*position))
            .map(|(_, (type_id, field))| (type_id, Arc::clone(field)))
            .collect::<UnionFields>();
        let data = self.array.into_data(&DataType::Union(transferred, *mode))?;
        let len = data.len();
        let type_ids = ScalarBuffer::new(data.buffers()[0].clone(), data.offset(), len);
        let offsets = ScalarBuffer::new(data.buffers()[1].clone(), data.offset(), len);
        let mut transferred = data.child_data().iter();
        let children = empty
            .iter()
            .enumerate()
            .map(|(position, empty)| match is_present(position) {
                true => make_array(transferred.next().expect("Same length").clone()),
                false => Arc::clone(empty),
            })
            .collect();
        // SAFETY: The sender had a valid array, and the children without values are not referenced.
        Ok(Arc::new(unsafe {
            UnionArray::new_unchecked(fields.clone(), type_ids, Some(offsets), children)
        }))
    }
}

/// The type of an array and its children without values.
#[derive(Clone, Debug)]
pub struct ArrayTemplate {
    data_type: DataType,
    empty: Vec<ArrayRef>,
}

impl ArrayTemplate {
    pub fn new(data_type: &DataType) -> Self {
        let empty = match data_type {
            DataType::Union(fields, UnionMode::Dense) => fields
                .iter()
                .map(|(_, field)| new_empty_array(field.data_type()))
                .collect(),
            _ => Vec::new(),
        };
        Self {
            data_type: data_type.clone(),
            empty,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::Field;

    fn array() -> ArrayRef {
        let fields = [
            (3, Arc::new(Field::new("a", DataType::Utf8, true))),
            (5, Arc::new(Field::new("b", DataType::Boolean, true))),
            (7, Arc::new(Field::new("c", DataType::Int32, true))),
        ];
        let array = UnionArray::try_new(
            fields.into_iter().collect(),
            vec![7, 3, 7, 3].into(),
            Some(vec![0, 0, 1, 1].into()),
            vec![
                Arc::new(StringArray::from(vec![Some("x"), None])),
                new_empty_array(&DataType::Boolean),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        );
        Arc::new(array.expect("Is valid"))
    }

    #[test]
    fn round_trip() {
        let array = array();
        for (offset, len) in [(0, 4), (1, 2), (2, 0)] {
            let slice = array.slice(offset, len);
            let ffi = FfiCompactArray::new(&slice);
            assert_eq!(ffi.children, 0b101);
            let result = ffi.into_array(&ArrayTemplate::new(array.data_type()));
            let result = result.expect("Is valid");
            result.to_data().validate_full().expect("Is valid");
            assert_eq!(&result, &slice);
        }
    }

    #[test]
    fn other_types() {
        let array: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let ffi = FfiCompactArray::new(&array);
        let result = ffi.into_array(&ArrayTemplate::new(array.data_type()));
        assert_eq!(&result.expect("Is valid"), &array);
    }
}
