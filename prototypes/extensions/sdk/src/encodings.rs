//! Access to the RDF encodings of the host.
//!
//! An extension creates its own [`RdfFusionEncodings`] that match the encodings of the host. The
//! layout of the default encodings is guaranteed by the [`fingerprint`]. Only the configurable
//! parts are transferred: the typed families of extensions and the object id dictionary.

use crate::data::{FfiArray, FfiOption, FfiTypedArray};
use crate::ffi_object;
use crate::object::{FfiError, FfiResult, export_future};
use arrow::array::{Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Int32Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Int32Type};
use arrow::error::ArrowError;
use async_ffi::FfiFuture;
use async_trait::async_trait;
use datafusion::common::{DataFusionError, ScalarValue, exec_datafusion_err};
use rdf_fusion_common::{AResult, DFResult, NamedNode};
use rdf_fusion_encoding::object_id::{
    ObjectIdDataType, ObjectIdDictionary, ObjectIdDictionaryError, ObjectIdEncoding,
};
use rdf_fusion_encoding::plain_term::{
    PLAIN_TERM_ENCODING, PlainTermArray, PlainTermEncoding, PlainTermScalar,
};
use rdf_fusion_encoding::string::{STRING_ENCODING, StringEncoding};
use rdf_fusion_encoding::typed_family::{
    FamilyArray, FamilyComparator, TypeClaim, TypedFamily, TypedFamilyArray,
    TypedFamilyEncoding, TypedFamilyEncodingRef, TypedFamilyId, TypedFamilyRef,
};
use rdf_fusion_encoding::{
    EncodingArray, EncodingScalar, RdfFusionEncodings, TermEncoding,
};
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use std::cmp::Ordering;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, OnceLock, RwLock};

/// A hash of the Arrow types of all default encodings.
///
/// The encodings are not versioned in RDF Fusion, so the prototype derives the version from the
/// types. This does not detect changes in the meaning of a value (e.g., a new term type), which
/// requires an explicit version constant.
pub fn fingerprint() -> u64 {
    // `DefaultHasher` without random keys is deterministic, but its algorithm may change between
    // Rust versions. The hash of the string is therefore computed with FNV-1a.
    let families = TypedFamilyEncoding::new();
    let description = format!(
        "{:?}|{:?}|{:?}",
        PlainTermEncoding::data_type(),
        StringEncoding.data_type(),
        families.data_type()
    );
    fnv(description.as_bytes())
}

pub fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

//
// Object ids
//

/// The operations of a dictionary that are not implied by the encoding.
#[repr(u32)]
#[derive(Clone, Copy)]
enum IdType {
    Int32 = 0,
    Int64 = 1,
    FixedSizeBinary = 2,
}

ffi_object! {
    /// See [`ObjectIdDictionary`]. Terms are exchanged with the plain term encoding.
    FfiDictionary for Arc<dyn ObjectIdDictionary> {
        fn id_type(this) -> u64 {
            let (kind, size) = match this.object_id_data_type() {
                ObjectIdDataType::Int32 => (IdType::Int32, 0),
                ObjectIdDataType::Int64 => (IdType::Int64, 0),
                ObjectIdDataType::FixedSizeBinary(size) => {
                    (IdType::FixedSizeBinary, size as u64)
                }
            };
            kind as u64 | (size << 32)
        }
        fn get_id(this, term: FfiArray) -> FfiFuture<FfiResult<FfiOption<FfiTypedArray>>> {
            let this = Arc::clone(this);
            export_future(async move {
                let term = term.into_array(&PlainTermEncoding::data_type())?;
                let term = PLAIN_TERM_ENCODING.try_new_array(term)?.try_as_scalar(0)?;
                let id = this.try_get_object_id(&term).await?;
                let id = id.map(|id| FfiTypedArray::try_from_scalar(&id)).transpose()?;
                Ok(id.into())
            })
        }
        fn decode(this, ids: FfiArray) -> FfiFuture<FfiResult<FfiArray>> {
            let this = Arc::clone(this);
            export_future(async move {
                let ids = ids.into_array(&this.object_id_data_type().into())?;
                let terms = this.decode_array(&ids).await?;
                Ok(FfiArray::new(&terms.into_array_ref()))
            })
        }
    }
}

/// A dictionary that is implemented in another library.
#[derive(Debug)]
pub struct ForeignDictionary {
    inner: FfiDictionary,
    data_type: ObjectIdDataType,
}

impl ForeignDictionary {
    pub fn new(inner: FfiDictionary) -> Self {
        let id_type = unsafe { (inner.id_type)(&inner) };
        let data_type = match id_type & 0xffff_ffff {
            0 => ObjectIdDataType::Int32,
            1 => ObjectIdDataType::Int64,
            _ => ObjectIdDataType::FixedSizeBinary((id_type >> 32) as i32),
        };
        Self { inner, data_type }
    }
}

#[async_trait]
impl ObjectIdDictionary for ForeignDictionary {
    fn object_id_data_type(&self) -> ObjectIdDataType {
        self.data_type
    }

    async fn try_get_object_id(
        &self,
        term: &PlainTermScalar,
    ) -> Result<Option<ScalarValue>, ObjectIdDictionaryError> {
        let array = FfiArray::new(&term.scalar_value().to_array()?);
        let future = unsafe { (self.inner.get_id)(&self.inner, array) };
        let id: Option<FfiTypedArray> = future.await.into_result()?.into();
        Ok(id.map(FfiTypedArray::into_scalar).transpose()?)
    }

    async fn decode_array(
        &self,
        array: &ArrayRef,
    ) -> Result<PlainTermArray, ObjectIdDictionaryError> {
        let future = unsafe { (self.inner.decode)(&self.inner, FfiArray::new(array)) };
        let terms = future
            .await
            .into_result()?
            .into_array(&PlainTermEncoding::data_type())?;
        Ok(PLAIN_TERM_ENCODING.try_new_array(terms)?)
    }

    async fn decode_array_to_typed_family(
        &self,
        encoding: &TypedFamilyEncodingRef,
        array: &ArrayRef,
    ) -> Result<TypedFamilyArray, ObjectIdDictionaryError> {
        // The layout of the typed families is only known by the library that calls this method.
        let terms = self.decode_array(array).await?;
        Ok(encoding.cast_from_plain_term_array(&terms)?)
    }
}

//
// Typed families
//

/// Selects the operation of a [`FfiFamily`].
///
/// All operations map one array (or two for comparisons) to one array. A single function keeps the
/// interface small. Comparisons are vectorized, as a call per comparison would be too expensive.
#[repr(u32)]
#[derive(Clone, Copy, Debug)]
pub enum FamilyOperation {
    FromPlainTerm = 0,
    ToPlainTerm = 1,
    PrettyPrint = 2,
    EffectiveBooleanValue = 3,
    LiteralDataTypes = 4,
    SortableBytes = 5,
    /// Returns the rank of each value in a total order, or an error if values are not comparable.
    Ranks = 6,
}

ffi_object! {
    /// A custom datatype. See [`TypedFamily`].
    FfiFamily for TypedFamilyRef {
        fn id(this) -> FfiResult<SString> {
            FfiResult::Ok(this.family_id().as_str().into())
        }
        fn data_type(this) -> FfiResult<crate::data::FfiSchema> {
            crate::data::FfiSchema::try_from_type(this.data_type()).into()
        }
        fn literal_types(this) -> FfiResult<SVec<SString>> {
            match this.claim() {
                TypeClaim::Literal(types) => FfiResult::Ok(
                    types.iter().map(|name| SString::from(name.as_str())).collect(),
                ),
                _ => FfiResult::Err(FfiError::new(
                    crate::object::ErrorKind::NotImplemented,
                    "Extensions can only define families for literals.",
                )),
            }
        }
        fn call(this, operation: u32, input: FfiArray) -> FfiResult<FfiArray> {
            call_family(this, operation, input).into()
        }
    }
}

fn call_family(
    family: &TypedFamilyRef,
    operation: u32,
    input: FfiArray,
) -> DFResult<FfiArray> {
    if operation == FamilyOperation::FromPlainTerm as u32 {
        let input = input.into_array(&PlainTermEncoding::data_type())?;
        let input = PLAIN_TERM_ENCODING.try_new_array(input)?;
        return Ok(FfiArray::new(&family.cast_from_plain_term_array(&input)?));
    }

    let input = input.into_array(family.data_type())?;
    let result: ArrayRef = match operation {
        1 => family.cast_to_plain_term_array(input)?.into_array_ref(),
        2 => Arc::new(family.pretty_print(input)?),
        3 => Arc::new(family.effective_boolean_value(input)?),
        4 => Arc::new(family.literal_data_types(input)?),
        5 => Arc::new(family.cast_to_sortable_array(input)?),
        6 => Arc::new(ranks(family, input)?),
        _ => return Err(exec_datafusion_err!("Unknown operation {operation}")),
    };
    Ok(FfiArray::new(&result))
}

/// Computes the rank of each value. Values for which the comparator returns `None` have no rank.
fn ranks(family: &TypedFamilyRef, input: ArrayRef) -> DFResult<Int32Array> {
    let len = input.len();
    let Some(comparator) = family.comparator(Arc::clone(&input), input) else {
        return Ok(Int32Array::new_null(len));
    };
    let mut order = (0..len).collect::<Vec<_>>();
    order.sort_by(|lhs, rhs| comparator(*lhs, *rhs).unwrap_or(Ordering::Equal));
    let mut ranks = vec![None; len];
    let mut rank = 0;
    for (position, row) in order.iter().enumerate() {
        if position > 0 && comparator(order[position - 1], *row) != Some(Ordering::Equal)
        {
            rank += 1;
        }
        if comparator(*row, *row).is_some() {
            ranks[*row] = Some(rank);
        }
    }
    Ok(ranks.into_iter().collect())
}

/// The families of other libraries.
///
/// [`TypedFamily`] is a static trait (the id, the data type, and the claim have no `self`), and its
/// type-erased version is private. The prototype therefore provides a fixed number of types whose
/// static state is filled at runtime. Making the erased trait public removes this workaround.
static SLOTS: RwLock<Vec<&'static Slot>> = RwLock::new(Vec::new());

struct Slot {
    id: &'static str,
    data_type: DataType,
    claim: TypeClaim,
    inner: RwLock<FfiFamily>,
}

const MAX_FOREIGN_FAMILIES: usize = 4;

#[derive(Debug)]
pub struct ForeignFamily<const N: usize>;

fn slot<const N: usize>() -> &'static Slot {
    static CACHE: [OnceLock<&'static Slot>; MAX_FOREIGN_FAMILIES] =
        [const { OnceLock::new() }; MAX_FOREIGN_FAMILIES];
    CACHE[N].get_or_init(|| SLOTS.read().expect("Not poisoned")[N])
}

fn call_slot<const N: usize>(
    operation: FamilyOperation,
    input: &ArrayRef,
    result_type: &DataType,
) -> AResult<ArrayRef> {
    let inner = slot::<N>().inner.read().expect("Not poisoned");
    unsafe { (inner.call)(&inner, operation as u32, FfiArray::new(input)) }
        .into_result()
        .and_then(|array| array.into_array(result_type))
        .map_err(|error| ArrowError::ExternalError(Box::new(error)))
}

impl<const N: usize> TypedFamily for ForeignFamily<N> {
    type Array = ForeignFamilyArray<N>;

    // The const cannot depend on the runtime. The id is only used for comparing families, so an id
    // per slot is sufficient.
    const FAMILY_ID: TypedFamilyId = TypedFamilyId::extension(match N {
        0 => "foreign-family-0",
        1 => "foreign-family-1",
        2 => "foreign-family-2",
        _ => "foreign-family-3",
    });

    fn data_type() -> &'static DataType {
        &slot::<N>().data_type
    }

    fn claim() -> &'static TypeClaim {
        &slot::<N>().claim
    }

    fn create_array_from_plain_term(array: &PlainTermArray) -> AResult<Self::Array> {
        let array = call_slot::<N>(
            FamilyOperation::FromPlainTerm,
            array.inner(),
            Self::data_type(),
        )?;
        Ok(ForeignFamilyArray(array))
    }
}

#[derive(Clone, Debug)]
pub struct ForeignFamilyArray<const N: usize>(ArrayRef);

impl<const N: usize> FamilyArray for ForeignFamilyArray<N> {
    type Family = ForeignFamily<N>;

    fn from_array_unchecked(array: ArrayRef) -> Self {
        Self(array)
    }

    fn inner_ref(&self) -> &ArrayRef {
        &self.0
    }

    fn into_array_ref(self) -> ArrayRef {
        self.0
    }

    fn comparator(&self, other: &Self) -> Option<FamilyComparator> {
        let split = self.0.len();
        let all = arrow::compute::concat(&[&self.0, &other.0]).ok()?;
        let ranks =
            call_slot::<N>(FamilyOperation::Ranks, &all, &DataType::Int32).ok()?;
        let ranks = ranks.as_primitive::<Int32Type>().clone();
        let rank = move |row| ranks.is_valid(row).then(|| ranks.value(row));
        Some(Box::new(move |lhs, rhs| {
            Some(rank(lhs)?.cmp(&rank(split + rhs)?))
        }))
    }

    fn pretty_print(&self) -> AResult<arrow::array::StringArray> {
        let result =
            call_slot::<N>(FamilyOperation::PrettyPrint, &self.0, &DataType::Utf8)?;
        Ok(result.as_string::<i32>().clone())
    }

    fn effective_boolean_value(&self) -> AResult<BooleanArray> {
        let operation = FamilyOperation::EffectiveBooleanValue;
        let result = call_slot::<N>(operation, &self.0, &DataType::Boolean)?;
        Ok(result.as_boolean().clone())
    }

    fn literal_data_types(&self) -> AResult<arrow::array::StringArray> {
        let operation = FamilyOperation::LiteralDataTypes;
        let result = call_slot::<N>(operation, &self.0, &DataType::Utf8)?;
        Ok(result.as_string::<i32>().clone())
    }

    fn cast_to_plain_term_array(&self) -> AResult<PlainTermArray> {
        let result = call_slot::<N>(
            FamilyOperation::ToPlainTerm,
            &self.0,
            &PlainTermEncoding::data_type(),
        )?;
        PLAIN_TERM_ENCODING
            .try_new_array(result)
            .map_err(|error| ArrowError::ExternalError(Box::new(error)))
    }

    fn cast_to_sortable_bytes(&self) -> AResult<BinaryArray> {
        let result =
            call_slot::<N>(FamilyOperation::SortableBytes, &self.0, &DataType::Binary)?;
        Ok(result.as_binary::<i32>().clone())
    }

    fn null_buffer(&self) -> NullBuffer {
        self.0
            .logical_nulls()
            .unwrap_or_else(|| NullBuffer::new_valid(self.0.len()))
    }
}

/// Imports a family of another library. The slots are never freed (as libraries are never
/// unloaded), but a family that is registered again (e.g., for a second context) reuses its slot.
pub fn import_family(inner: FfiFamily) -> DFResult<TypedFamilyRef> {
    let id = unsafe { (inner.id)(&inner) }.into_result()?.to_string();
    let data_type = unsafe { (inner.data_type)(&inner) }
        .into_result()?
        .to_type()?;
    let types = unsafe { (inner.literal_types)(&inner) }.into_result()?;
    let claim = TypeClaim::Literal(
        types
            .iter()
            .map(|name| NamedNode::new_unchecked(name.to_string()))
            .collect(),
    );

    let mut slots = SLOTS.write().expect("Not poisoned");
    let existing = slots.iter().position(|slot| slot.id == id);
    let index = match existing {
        Some(index) if slots[index].data_type == data_type => {
            *slots[index].inner.write().expect("Not poisoned") = inner;
            index
        }
        Some(_) => {
            return Err(exec_datafusion_err!(
                "The family '{id}' is already registered with another type."
            ));
        }
        None if slots.len() == MAX_FOREIGN_FAMILIES => {
            return Err(exec_datafusion_err!(
                "The prototype only supports {MAX_FOREIGN_FAMILIES} foreign families."
            ));
        }
        None => {
            slots.push(Box::leak(Box::new(Slot {
                id: Box::leak(id.into_boxed_str()),
                data_type,
                claim,
                inner: RwLock::new(inner),
            })));
            slots.len() - 1
        }
    };
    Ok(match index {
        0 => TypedFamilyRef::new::<ForeignFamily<0>>(),
        1 => TypedFamilyRef::new::<ForeignFamily<1>>(),
        2 => TypedFamilyRef::new::<ForeignFamily<2>>(),
        _ => TypedFamilyRef::new::<ForeignFamily<3>>(),
    })
}

//
// All encodings
//

/// The configurable parts of the [`RdfFusionEncodings`] of the host.
#[repr(C)]
pub struct FfiEncodings {
    /// The families of all extensions in their order. The order determines the type ids.
    families: SVec<FfiFamily>,
    object_ids: FfiOption<FfiDictionary>,
}

impl FfiEncodings {
    pub fn new(families: &[TypedFamilyRef], encodings: &RdfFusionEncodings) -> Self {
        let object_ids = encodings
            .object_id()
            .map(|encoding| FfiDictionary::new(Arc::clone(encoding.mapping())));
        Self {
            families: families
                .iter()
                .map(|family| FfiFamily::new(family.clone()))
                .collect(),
            object_ids: object_ids.into(),
        }
    }

    /// Creates the encodings for the extension.
    ///
    /// `own_families` are the families that this extension defines. They are used directly instead
    /// of via the host, such that the extension can downcast their arrays.
    pub fn import(self, own_families: &[TypedFamilyRef]) -> DFResult<RdfFusionEncodings> {
        let mut families = TypedFamilyEncoding::default_families();
        let unknown = families.pop().expect("The default families are not empty");
        for family in self.families.iter() {
            // Families of this extension took the way extension -> host -> extension.
            let types = unsafe { (family.literal_types)(family) }.into_result()?;
            let own = own_families.iter().find(|own| {
                types
                    .iter()
                    .all(|name| own.claim().is_responsible_for_datatype(name.as_ref()))
            });
            families.push(match own {
                Some(own) => own.clone(),
                None => import_family(family.clone())?,
            });
        }
        families.push(unknown);

        let object_ids =
            Option::<FfiDictionary>::from(self.object_ids).map(|dictionary| {
                let dictionary = ForeignDictionary::new(dictionary);
                Arc::new(ObjectIdEncoding::new(Arc::new(dictionary)))
            });
        Ok(RdfFusionEncodings::new(
            Arc::clone(&PLAIN_TERM_ENCODING),
            Arc::new(TypedFamilyEncoding::new_with_families(families)?),
            object_ids,
            Arc::clone(&STRING_ENCODING),
        ))
    }
}

/// Used by the tests to compare arrays that crossed the boundary.
pub fn hash_type(data_type: &DataType) -> u64 {
    let mut hasher = DefaultHasher::new();
    data_type.hash(&mut hasher);
    hasher.finish()
}

pub fn arrow_error(error: DataFusionError) -> ArrowError {
    ArrowError::ExternalError(Box::new(error))
}
