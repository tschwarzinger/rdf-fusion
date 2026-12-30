//! Arrow and DataFusion extension types that mark columns holding RDF terms.
//!
//! Every [`TermEncoding`] has an associated Arrow [`ExtensionType`] and DataFusion
//! [`DFExtensionType`]:
//! - [`ObjectIdExtensionType`] / [`DFObjectIdExtensionType`] (`rdf-fusion.encoding.object-id`)
//! - [`PlainTermExtensionType`] / [`DFPlainTermExtensionType`] (`rdf-fusion.encoding.plain-term`)
//! - [`TypedFamilyExtensionType`] / [`DFTypedFamilyExtensionType`]
//!   (`rdf-fusion.encoding.typed-family`)
//! - [`StringExtensionType`] / [`DFStringExtensionType`] (`rdf-fusion.encoding.string`)
//!
//! Following DataFusion's own canonical extension type design (e.g., `Json` vs. `DFJson`), the
//! Arrow [`ExtensionType`] types are lightweight unit structs for reading, writing, and validating
//! `ARROW:extension:name` metadata on [`Field`]s, while the `DF*` types bind a concrete storage
//! type (or [`TypedFamilyEncodingRef`]) and implement [`DFExtensionType`] for DataFusion session
//! registration and N-Triples pretty-printing.

use crate::object_id::is_object_id_data_type;
use crate::plain_term::{PlainTermEncodingField, PlainTermType};
use crate::typed_family::{
    TypedFamily, TypedFamilyArray, TypedFamilyEncoding, TypedFamilyEncodingRef,
    TypedFamilyId, UnknownFamily,
};
use crate::{EncodingArray, EncodingName, RdfFusionEncodings, TermEncoding};
pub use arrow_schema::extension::ExtensionType;
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::array::{
    Array, AsArray, Int8Array, LargeStringArray, StringArray, StringViewArray,
    StructArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, UnionMode};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::util::display::{
    ArrayFormatter, DisplayIndex, FormatError, FormatOptions, FormatResult,
};
use datafusion::common::types::{DFExtensionType, DFExtensionTypeRef};
use datafusion::common::{exec_err, plan_err};
use datafusion::logical_expr::registry::{
    ExtensionTypeRegistration, ExtensionTypeRegistrationRef,
};
use rdf_fusion_common::{BlankNodeRef, DFResult, LiteralRef, NamedNodeRef, TermRef};
use std::fmt::Write;
use std::sync::Arc;

/// The name of the extension type of the [Object ID encoding](crate::object_id::ObjectIdEncoding).
pub const OBJECT_ID_EXTENSION_TYPE_NAME: &str = "rdf-fusion.encoding.object-id";
/// The name of the extension type of the [Plain Term encoding](crate::plain_term::PlainTermEncoding).
pub const PLAIN_TERM_EXTENSION_TYPE_NAME: &str = "rdf-fusion.encoding.plain-term";
/// The name of the extension type of the [Typed Family encoding](crate::typed_family::TypedFamilyEncoding).
pub const TYPED_FAMILY_EXTENSION_TYPE_NAME: &str = "rdf-fusion.encoding.typed-family";
/// The name of the extension type of the [String encoding](crate::string::StringEncoding).
pub const STRING_EXTENSION_TYPE_NAME: &str = "rdf-fusion.encoding.string";

impl EncodingName {
    /// All encoding names.
    pub const ALL: [EncodingName; 4] = [
        EncodingName::ObjectId,
        EncodingName::PlainTerm,
        EncodingName::TypedFamily,
        EncodingName::String,
    ];

    /// Returns the name of the Arrow extension type that marks fields of this encoding.
    pub fn extension_type_name(self) -> &'static str {
        match self {
            EncodingName::ObjectId => OBJECT_ID_EXTENSION_TYPE_NAME,
            EncodingName::PlainTerm => PLAIN_TERM_EXTENSION_TYPE_NAME,
            EncodingName::TypedFamily => TYPED_FAMILY_EXTENSION_TYPE_NAME,
            EncodingName::String => STRING_EXTENSION_TYPE_NAME,
        }
    }

    /// Tries to obtain an [`EncodingName`] from an Arrow extension type name.
    pub fn try_from_extension_type_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|encoding| encoding.extension_type_name() == name)
    }

    /// Reads the [`EncodingName`] from the extension type metadata of `field`.
    ///
    /// Returns `None` if the field has no RDF Fusion extension type. Note that this function does
    /// not validate whether the data type of the field matches the encoding.
    pub fn try_from_field(field: &Field) -> Option<Self> {
        field
            .extension_type_name()
            .and_then(Self::try_from_extension_type_name)
    }
}

/// Removes the RDF Fusion extension type (and its extension metadata, if any) from `field`.
/// Other metadata and non-RDF extension types are retained.
///
/// RDF Fusion does not persist the extension types in files. Storage layers use this function to
/// obtain the schema of the stored data.
pub fn without_rdf_term_extension_type(field: Field) -> Field {
    if EncodingName::try_from_field(&field).is_none() {
        return field;
    }
    let mut metadata = field.metadata().clone();
    metadata.remove(EXTENSION_TYPE_NAME_KEY);
    metadata.remove(EXTENSION_TYPE_METADATA_KEY);
    field.with_metadata(metadata)
}

/// Removes the RDF Fusion extension types from all fields of `schema`.
///
/// See [`without_rdf_term_extension_type`].
pub fn without_rdf_term_extension_types(schema: &Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|f| without_rdf_term_extension_type(f.as_ref().clone()))
        .collect::<Vec<_>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

// --- Object ID ---

/// Arrow [`ExtensionType`] for the [Object ID encoding](crate::object_id::ObjectIdEncoding).
///
/// Accepts `Int32`, `Int64`, and `FixedSizeBinary(_)` as storage types.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ObjectIdExtensionType;

impl ExtensionType for ObjectIdExtensionType {
    const NAME: &'static str = OBJECT_ID_EXTENSION_TYPE_NAME;

    type Metadata = ();

    fn metadata(&self) -> &Self::Metadata {
        &()
    }

    fn serialize_metadata(&self) -> Option<String> {
        None
    }

    fn deserialize_metadata(
        metadata: Option<&str>,
    ) -> Result<Self::Metadata, ArrowError> {
        validate_empty_metadata(Self::NAME, metadata)
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        if is_object_id_data_type(data_type) {
            Ok(())
        } else {
            Err(ArrowError::InvalidArgumentError(format!(
                "Invalid storage type for extension type '{}': expected Int32, Int64, or FixedSizeBinary, got {data_type}",
                Self::NAME
            )))
        }
    }

    fn try_new(
        data_type: &DataType,
        _metadata: Self::Metadata,
    ) -> Result<Self, ArrowError> {
        Self.supports_data_type(data_type).map(|()| Self)
    }
}

/// DataFusion [`DFExtensionType`] for the [Object ID encoding](crate::object_id::ObjectIdEncoding).
///
/// Uses Arrow's default display formatting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DFObjectIdExtensionType {
    storage_type: DataType,
}

impl DFObjectIdExtensionType {
    /// Creates a new [`DFObjectIdExtensionType`], validating `storage_type` and `metadata`.
    pub fn try_new(storage_type: &DataType, metadata: Option<&str>) -> DFResult<Self> {
        ObjectIdExtensionType::deserialize_metadata(metadata)?;
        ObjectIdExtensionType::try_new(storage_type, ())?;
        Ok(Self {
            storage_type: storage_type.clone(),
        })
    }

    /// Returns the DataFusion [`ExtensionTypeRegistration`] for this extension type.
    pub fn registration() -> ExtensionTypeRegistrationRef {
        ExtensionTypeRegistration::new_arc(
            ObjectIdExtensionType::NAME,
            |storage_type: &DataType,
             metadata: Option<&str>|
             -> DFResult<DFExtensionTypeRef> {
                Ok(Arc::new(Self::try_new(storage_type, metadata)?))
            },
        )
    }
}

impl DFExtensionType for DFObjectIdExtensionType {
    fn storage_type(&self) -> DataType {
        self.storage_type.clone()
    }

    fn serialize_metadata(&self) -> Option<String> {
        ObjectIdExtensionType.serialize_metadata()
    }

    fn create_array_formatter<'fmt>(
        &self,
        _array: &'fmt dyn Array,
        _options: &FormatOptions<'fmt>,
    ) -> DFResult<Option<ArrayFormatter<'fmt>>> {
        Ok(None)
    }
}

// --- Plain Term ---

/// Arrow [`ExtensionType`] for the [Plain Term encoding](crate::plain_term::PlainTermEncoding).
///
/// Accepts a 4-field `Struct` whose fields match [`PlainTermEncodingField`], with `term_type` as
/// `Int8` and `value`, `data_type`, and `language_tag` as `Utf8`, `LargeUtf8`, or `Utf8View`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PlainTermExtensionType;

impl ExtensionType for PlainTermExtensionType {
    const NAME: &'static str = PLAIN_TERM_EXTENSION_TYPE_NAME;

    type Metadata = ();

    fn metadata(&self) -> &Self::Metadata {
        &()
    }

    fn serialize_metadata(&self) -> Option<String> {
        None
    }

    fn deserialize_metadata(
        metadata: Option<&str>,
    ) -> Result<Self::Metadata, ArrowError> {
        validate_empty_metadata(Self::NAME, metadata)
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        if is_valid_plain_term_storage_type(data_type) {
            Ok(())
        } else {
            Err(ArrowError::InvalidArgumentError(format!(
                "Invalid storage type for extension type '{}': {data_type}",
                Self::NAME
            )))
        }
    }

    fn try_new(
        data_type: &DataType,
        _metadata: Self::Metadata,
    ) -> Result<Self, ArrowError> {
        Self.supports_data_type(data_type).map(|()| Self)
    }
}

/// DataFusion [`DFExtensionType`] for the
/// [Plain Term encoding](crate::plain_term::PlainTermEncoding).
///
/// Pretty-prints terms in N-Triples syntax for `Utf8`, `LargeUtf8`, and `Utf8View` plain-term
/// struct arrays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DFPlainTermExtensionType {
    storage_type: DataType,
}

impl DFPlainTermExtensionType {
    /// Creates a new [`DFPlainTermExtensionType`], validating `storage_type` and `metadata`.
    pub fn try_new(storage_type: &DataType, metadata: Option<&str>) -> DFResult<Self> {
        PlainTermExtensionType::deserialize_metadata(metadata)?;
        PlainTermExtensionType::try_new(storage_type, ())?;
        Ok(Self {
            storage_type: storage_type.clone(),
        })
    }

    /// Returns the DataFusion [`ExtensionTypeRegistration`] for this extension type.
    pub fn registration() -> ExtensionTypeRegistrationRef {
        ExtensionTypeRegistration::new_arc(
            PlainTermExtensionType::NAME,
            |storage_type: &DataType,
             metadata: Option<&str>|
             -> DFResult<DFExtensionTypeRef> {
                Ok(Arc::new(Self::try_new(storage_type, metadata)?))
            },
        )
    }
}

impl DFExtensionType for DFPlainTermExtensionType {
    fn storage_type(&self) -> DataType {
        self.storage_type.clone()
    }

    fn serialize_metadata(&self) -> Option<String> {
        PlainTermExtensionType.serialize_metadata()
    }

    fn create_array_formatter<'fmt>(
        &self,
        array: &'fmt dyn Array,
        options: &FormatOptions<'fmt>,
    ) -> DFResult<Option<ArrayFormatter<'fmt>>> {
        if *array.data_type() != self.storage_type {
            return exec_err!(
                "Unexpected data type for plain term array: expected {}, got {}",
                self.storage_type,
                array.data_type()
            );
        }
        let struct_array = array.as_struct().clone();
        let display_index = PlainTermDisplayIndex::try_new(struct_array, options.null())?;
        Ok(Some(ArrayFormatter::new(
            Box::new(display_index),
            options.safe(),
        )))
    }
}

// --- Typed Family ---

/// Arrow [`ExtensionType`] for the [`TypedFamilyEncoding`].
///
/// Validates the structural dense-union invariants required by [`TypedFamilyEncoding`] (`Null` at
/// 0, `BlankNode` at 1, `Iri` at 2, and `Unknown` last), supporting both the default and custom
/// typed families.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TypedFamilyExtensionType;

impl ExtensionType for TypedFamilyExtensionType {
    const NAME: &'static str = TYPED_FAMILY_EXTENSION_TYPE_NAME;

    type Metadata = ();

    fn metadata(&self) -> &Self::Metadata {
        &()
    }

    fn serialize_metadata(&self) -> Option<String> {
        None
    }

    fn deserialize_metadata(
        metadata: Option<&str>,
    ) -> Result<Self::Metadata, ArrowError> {
        validate_empty_metadata(Self::NAME, metadata)
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        if is_valid_typed_family_storage_type(data_type) {
            Ok(())
        } else {
            Err(ArrowError::InvalidArgumentError(format!(
                "Invalid storage type for extension type '{}': {data_type}",
                Self::NAME
            )))
        }
    }

    fn try_new(
        data_type: &DataType,
        _metadata: Self::Metadata,
    ) -> Result<Self, ArrowError> {
        Self.supports_data_type(data_type).map(|()| Self)
    }
}

/// DataFusion [`DFExtensionType`] for the [`TypedFamilyEncoding`].
///
/// Always bound to a concrete [`TypedFamilyEncodingRef`], validates that the storage type matches
/// that encoding, and pretty-prints terms in N-Triples syntax via
/// [`TypedFamilyArray::as_plain_term_array`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DFTypedFamilyExtensionType {
    encoding: TypedFamilyEncodingRef,
}

impl DFTypedFamilyExtensionType {
    /// Creates a new [`DFTypedFamilyExtensionType`], validating `storage_type` against `encoding`
    /// and checking `metadata`.
    pub fn try_new(
        encoding: TypedFamilyEncodingRef,
        storage_type: &DataType,
        metadata: Option<&str>,
    ) -> DFResult<Self> {
        TypedFamilyExtensionType::deserialize_metadata(metadata)?;
        if storage_type != encoding.data_type() {
            return plan_err!(
                "Invalid storage type for extension type '{}': expected {}, got {storage_type}",
                TypedFamilyExtensionType::NAME,
                encoding.data_type()
            );
        }
        Ok(Self { encoding })
    }

    /// Returns the [`TypedFamilyEncodingRef`] associated with this extension type.
    pub fn encoding(&self) -> &TypedFamilyEncodingRef {
        &self.encoding
    }

    /// Returns the DataFusion [`ExtensionTypeRegistration`] for this extension type using the
    /// given `encoding`.
    pub fn registration(
        encoding: TypedFamilyEncodingRef,
    ) -> ExtensionTypeRegistrationRef {
        ExtensionTypeRegistration::new_arc(
            TypedFamilyExtensionType::NAME,
            move |storage_type: &DataType,
                  metadata: Option<&str>|
                  -> DFResult<DFExtensionTypeRef> {
                Ok(Arc::new(Self::try_new(
                    Arc::clone(&encoding),
                    storage_type,
                    metadata,
                )?))
            },
        )
    }
}

impl DFExtensionType for DFTypedFamilyExtensionType {
    fn storage_type(&self) -> DataType {
        self.encoding.data_type().clone()
    }

    fn serialize_metadata(&self) -> Option<String> {
        TypedFamilyExtensionType.serialize_metadata()
    }

    fn create_array_formatter<'fmt>(
        &self,
        array: &'fmt dyn Array,
        options: &FormatOptions<'fmt>,
    ) -> DFResult<Option<ArrayFormatter<'fmt>>> {
        let tf_array = TypedFamilyArray::try_new(
            Arc::clone(&self.encoding),
            array.slice(0, array.len()),
        )?;
        let plain_terms = tf_array.as_plain_term_array()?;
        let struct_array = plain_terms.inner().as_struct().clone();
        let display_index = PlainTermDisplayIndex::try_new(struct_array, options.null())?;
        Ok(Some(ArrayFormatter::new(
            Box::new(display_index),
            options.safe(),
        )))
    }
}

// --- String ---

/// Arrow [`ExtensionType`] for the [String encoding](crate::string::StringEncoding).
///
/// Accepts `Utf8`, `LargeUtf8`, and `Utf8View` as storage types.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StringExtensionType;

impl ExtensionType for StringExtensionType {
    const NAME: &'static str = STRING_EXTENSION_TYPE_NAME;

    type Metadata = ();

    fn metadata(&self) -> &Self::Metadata {
        &()
    }

    fn serialize_metadata(&self) -> Option<String> {
        None
    }

    fn deserialize_metadata(
        metadata: Option<&str>,
    ) -> Result<Self::Metadata, ArrowError> {
        validate_empty_metadata(Self::NAME, metadata)
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        if is_string_data_type(data_type) {
            Ok(())
        } else {
            Err(ArrowError::InvalidArgumentError(format!(
                "Invalid storage type for extension type '{}': expected Utf8, LargeUtf8, or Utf8View, got {data_type}",
                Self::NAME
            )))
        }
    }

    fn try_new(
        data_type: &DataType,
        _metadata: Self::Metadata,
    ) -> Result<Self, ArrowError> {
        Self.supports_data_type(data_type).map(|()| Self)
    }
}

/// DataFusion [`DFExtensionType`] for the [String encoding](crate::string::StringEncoding).
///
/// Values are already stored in Turtle/N-Triples syntax, so Arrow's default string formatting is
/// used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DFStringExtensionType {
    storage_type: DataType,
}

impl DFStringExtensionType {
    /// Creates a new [`DFStringExtensionType`], validating `storage_type` and `metadata`.
    pub fn try_new(storage_type: &DataType, metadata: Option<&str>) -> DFResult<Self> {
        StringExtensionType::deserialize_metadata(metadata)?;
        StringExtensionType::try_new(storage_type, ())?;
        Ok(Self {
            storage_type: storage_type.clone(),
        })
    }

    /// Returns the DataFusion [`ExtensionTypeRegistration`] for this extension type.
    pub fn registration() -> ExtensionTypeRegistrationRef {
        ExtensionTypeRegistration::new_arc(
            StringExtensionType::NAME,
            |storage_type: &DataType,
             metadata: Option<&str>|
             -> DFResult<DFExtensionTypeRef> {
                Ok(Arc::new(Self::try_new(storage_type, metadata)?))
            },
        )
    }
}

impl DFExtensionType for DFStringExtensionType {
    fn storage_type(&self) -> DataType {
        self.storage_type.clone()
    }

    fn serialize_metadata(&self) -> Option<String> {
        StringExtensionType.serialize_metadata()
    }

    fn create_array_formatter<'fmt>(
        &self,
        _array: &'fmt dyn Array,
        _options: &FormatOptions<'fmt>,
    ) -> DFResult<Option<ArrayFormatter<'fmt>>> {
        Ok(None)
    }
}

/// Returns the [`ExtensionTypeRegistration`]s for all four RDF Fusion encodings.
///
/// These can be registered in a DataFusion session (e.g., via
/// [`SessionStateBuilder::with_extension_type_registry`](datafusion::execution::SessionStateBuilder::with_extension_type_registry)).
pub fn rdf_term_extension_types(
    encodings: &RdfFusionEncodings,
) -> Vec<ExtensionTypeRegistrationRef> {
    vec![
        DFObjectIdExtensionType::registration(),
        DFPlainTermExtensionType::registration(),
        DFTypedFamilyExtensionType::registration(Arc::clone(encodings.typed_family())),
        DFStringExtensionType::registration(),
    ]
}

/// Returns whether `data_type` is one of Arrow's UTF-8 string types.
fn is_string_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Returns whether `data_type` is a valid storage type for plain terms.
fn is_valid_plain_term_storage_type(data_type: &DataType) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    if fields.len() != 4 {
        return false;
    }

    let term_type = &fields[PlainTermEncodingField::TermType.index()];
    let value = &fields[PlainTermEncodingField::Value.index()];
    let literal_data_type = &fields[PlainTermEncodingField::DataType.index()];
    let language_tag = &fields[PlainTermEncodingField::LanguageTag.index()];

    term_type.name() == PlainTermEncodingField::TermType.name()
        && *term_type.data_type() == DataType::Int8
        && value.name() == PlainTermEncodingField::Value.name()
        && is_string_data_type(value.data_type())
        && literal_data_type.name() == PlainTermEncodingField::DataType.name()
        && is_string_data_type(literal_data_type.data_type())
        && language_tag.name() == PlainTermEncodingField::LanguageTag.name()
        && is_string_data_type(language_tag.data_type())
}

/// Returns whether `data_type` satisfies the structural dense-union invariants of a
/// [`TypedFamilyEncoding`] (`Null` at 0, `BlankNode` at 1, `Iri` at 2, and `Unknown` last).
fn is_valid_typed_family_storage_type(data_type: &DataType) -> bool {
    let DataType::Union(fields, UnionMode::Dense) = data_type else {
        return false;
    };
    let len = fields.len();
    if len < 4 {
        return false;
    }

    let Ok(unknown_type_id) = i8::try_from(len - 1) else {
        return false;
    };

    let mut iter = fields.iter();
    let is_expected_field = |entry: Option<(i8, &Arc<Field>)>,
                             expected_id: i8,
                             expected_family: TypedFamilyId,
                             expected_type: &DataType| {
        entry.is_some_and(|(id, field)| {
            id == expected_id
                && field.name() == expected_family.as_str()
                && field.data_type() == expected_type
        })
    };

    let has_null = is_expected_field(
        iter.next(),
        TypedFamilyEncoding::NULL_TYPE_ID,
        TypedFamilyId::Null,
        &DataType::Null,
    );
    let has_blank = is_expected_field(
        iter.next(),
        TypedFamilyEncoding::BLANK_TYPE_ID,
        TypedFamilyId::BlankNode,
        &DataType::Utf8,
    );
    let has_iri = is_expected_field(
        iter.next(),
        TypedFamilyEncoding::IRI_TYPE_ID,
        TypedFamilyId::Iri,
        &DataType::Utf8,
    );
    let has_unknown = is_expected_field(
        fields.iter().last(),
        unknown_type_id,
        TypedFamilyId::Unknown,
        UnknownFamily::data_type(),
    );

    has_null && has_blank && has_iri && has_unknown
}

/// Rejects unexpected non-empty extension metadata for RDF Fusion extension types.
fn validate_empty_metadata(name: &str, metadata: Option<&str>) -> Result<(), ArrowError> {
    if let Some(metadata) = metadata
        && !metadata.is_empty()
    {
        return Err(ArrowError::InvalidArgumentError(format!(
            "Extension type '{name}' does not accept metadata, got '{metadata}'"
        )));
    }
    Ok(())
}

/// Owned handle to a `Utf8`, `LargeUtf8`, or `Utf8View` Arrow string array.
enum AnyStringArray {
    Utf8(StringArray),
    LargeUtf8(LargeStringArray),
    Utf8View(StringViewArray),
}

impl AnyStringArray {
    fn try_from_array(array: &dyn Array) -> DFResult<Self> {
        match array.data_type() {
            DataType::Utf8 => Ok(Self::Utf8(array.as_string::<i32>().clone())),
            DataType::LargeUtf8 => Ok(Self::LargeUtf8(array.as_string::<i64>().clone())),
            DataType::Utf8View => Ok(Self::Utf8View(array.as_string_view().clone())),
            dt => exec_err!("Expected Utf8, LargeUtf8, or Utf8View array, got {dt}"),
        }
    }

    fn is_valid(&self, idx: usize) -> bool {
        match self {
            Self::Utf8(arr) => arr.is_valid(idx),
            Self::LargeUtf8(arr) => arr.is_valid(idx),
            Self::Utf8View(arr) => arr.is_valid(idx),
        }
    }

    fn value(&self, idx: usize) -> &str {
        match self {
            Self::Utf8(arr) => arr.value(idx),
            Self::LargeUtf8(arr) => arr.value(idx),
            Self::Utf8View(arr) => arr.value(idx),
        }
    }
}

/// Streaming N-Triples pretty printer for plain term struct arrays (supporting `Utf8`, `LargeUtf8`,
/// and `Utf8View` string columns).
struct PlainTermDisplayIndex<'a> {
    struct_array: StructArray,
    term_type: Int8Array,
    value: AnyStringArray,
    data_type: AnyStringArray,
    language_tag: AnyStringArray,
    null_str: &'a str,
}

impl<'a> PlainTermDisplayIndex<'a> {
    fn try_new(struct_array: StructArray, null_str: &'a str) -> DFResult<Self> {
        let term_type = struct_array
            .column(PlainTermEncodingField::TermType.index())
            .as_primitive()
            .clone();
        let value = AnyStringArray::try_from_array(
            struct_array
                .column(PlainTermEncodingField::Value.index())
                .as_ref(),
        )?;
        let data_type = AnyStringArray::try_from_array(
            struct_array
                .column(PlainTermEncodingField::DataType.index())
                .as_ref(),
        )?;
        let language_tag = AnyStringArray::try_from_array(
            struct_array
                .column(PlainTermEncodingField::LanguageTag.index())
                .as_ref(),
        )?;
        Ok(Self {
            struct_array,
            term_type,
            value,
            data_type,
            language_tag,
            null_str,
        })
    }
}

impl DisplayIndex for PlainTermDisplayIndex<'_> {
    fn write(&self, idx: usize, f: &mut dyn Write) -> FormatResult {
        if self.struct_array.is_null(idx) {
            f.write_str(self.null_str)?;
            return Ok(());
        }

        if self.term_type.is_null(idx) || !self.value.is_valid(idx) {
            return Err(FormatError::Arrow(ArrowError::InvalidArgumentError(
                format!("Invalid plain term at index {idx}: missing term_type or value"),
            )));
        }

        let term_type =
            PlainTermType::try_from(self.term_type.value(idx)).map_err(|_| {
                FormatError::Arrow(ArrowError::InvalidArgumentError(format!(
                    "Unknown plain term type id {} at index {idx}",
                    self.term_type.value(idx)
                )))
            })?;
        let value = self.value.value(idx);

        let term = match term_type {
            PlainTermType::NamedNode => {
                TermRef::NamedNode(NamedNodeRef::new_unchecked(value))
            }
            PlainTermType::BlankNode => {
                TermRef::BlankNode(BlankNodeRef::new_unchecked(value))
            }
            PlainTermType::Literal => {
                if self.language_tag.is_valid(idx) {
                    TermRef::Literal(LiteralRef::new_language_tagged_literal_unchecked(
                        value,
                        self.language_tag.value(idx),
                    ))
                } else if self.data_type.is_valid(idx) {
                    TermRef::Literal(LiteralRef::new_typed_literal(
                        value,
                        NamedNodeRef::new_unchecked(self.data_type.value(idx)),
                    ))
                } else {
                    return Err(FormatError::Arrow(ArrowError::InvalidArgumentError(
                        format!(
                            "Invalid plain term literal at index {idx}: missing data_type and language_tag"
                        ),
                    )));
                }
            }
        };

        write!(f, "{term}")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EncodingScalar;
    use crate::plain_term::{
        PLAIN_TERM_ENCODING, PlainTermArrayElementBuilder, PlainTermEncoding,
    };
    use crate::string::STRING_ENCODING;
    use datafusion::arrow::array::{
        ArrayRef, Int64Array, LargeStringArray, StringViewArray,
    };
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::datatypes::{Fields, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::util::pretty::pretty_format_batches_with_options;
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::extension_types::DFArrayFormatterFactory;
    use datafusion::logical_expr::registry::{
        ExtensionTypeRegistry, MemoryExtensionTypeRegistry,
    };
    use insta::assert_snapshot;
    use rdf_fusion_common::vocab::xsd;
    use rdf_fusion_common::{BlankNodeRef, LiteralRef, NamedNodeRef, TermRef};
    use std::collections::HashMap;

    #[test]
    fn test_encoding_name_round_trip() {
        for encoding in EncodingName::ALL {
            let ext_name = encoding.extension_type_name();
            assert_eq!(
                EncodingName::try_from_extension_type_name(ext_name),
                Some(encoding)
            );
        }
        assert_eq!(
            EncodingName::try_from_extension_type_name("other.ext"),
            None
        );
    }

    #[test]
    fn test_term_encoding_field_and_lit_helpers() {
        let encodings = test_encodings();

        // Field creation & Arrow ExtensionType round-trip.
        let pt_field = PLAIN_TERM_ENCODING.field("s", true);
        assert_eq!(
            EncodingName::try_from_field(&pt_field),
            Some(EncodingName::PlainTerm)
        );
        assert!(pt_field.has_valid_extension_type::<PlainTermExtensionType>());
        assert_eq!(
            pt_field
                .try_extension_type::<PlainTermExtensionType>()
                .unwrap(),
            PlainTermExtensionType
        );

        // `try_with_extension_type` validates storage types (including Utf8View for String).
        let str_view_field = encodings
            .try_with_extension_type(
                Field::new("o", DataType::Utf8View, true),
                EncodingName::String,
            )
            .unwrap();
        assert!(str_view_field.has_valid_extension_type::<StringExtensionType>());
        assert!(
            encodings
                .try_with_extension_type(
                    Field::new("bad", DataType::Int64, true),
                    EncodingName::String,
                )
                .is_err()
        );
        assert!(
            encodings
                .try_with_extension_type(
                    Field::new("oid", DataType::Int64, true),
                    EncodingName::ObjectId,
                )
                .is_err()
        );

        // Preserves unrelated metadata when attaching extension type.
        let custom_field = Field::new("o", DataType::Utf8, true)
            .with_metadata(HashMap::from([("custom".to_owned(), "keep".to_owned())]));
        let annotated = STRING_ENCODING
            .try_with_extension_type(custom_field)
            .unwrap();
        assert_eq!(
            annotated.metadata().get("custom").map(String::as_str),
            Some("keep")
        );

        // Literal helpers (`EncodingScalar::into_lit` and `RdfFusionEncodings::try_lit`).
        let scalar = PLAIN_TERM_ENCODING
            .encode_term(Ok(TermRef::NamedNode(NamedNodeRef::new_unchecked(
                "http://example.org/a",
            ))))
            .unwrap();
        let Expr::Literal(_, Some(lit_meta)) = scalar.into_lit() else {
            panic!("expected annotated literal");
        };
        assert_eq!(
            lit_meta
                .inner()
                .get(EXTENSION_TYPE_NAME_KEY)
                .map(String::as_str),
            Some(PLAIN_TERM_EXTENSION_TYPE_NAME)
        );
        assert!(
            encodings
                .try_lit(
                    EncodingName::String,
                    ScalarValue::Utf8View(Some("<http://example.org/a>".to_owned())),
                )
                .is_ok()
        );
        assert!(
            encodings
                .try_lit(EncodingName::String, ScalarValue::Int64(Some(1)))
                .is_err()
        );
    }

    #[test]
    fn test_without_rdf_term_extension_types() {
        let mut metadata = HashMap::from([
            ("custom".to_owned(), "keep".to_owned()),
            (EXTENSION_TYPE_METADATA_KEY.to_owned(), String::new()),
        ]);
        metadata.extend(PLAIN_TERM_ENCODING.field("s", true).metadata().clone());
        let field =
            Field::new("s", PlainTermEncoding::data_type(), true).with_metadata(metadata);

        let stripped = without_rdf_term_extension_type(field);
        assert_eq!(EncodingName::try_from_field(&stripped), None);
        assert_eq!(stripped.extension_type_metadata(), None);
        assert_eq!(
            stripped.metadata().get("custom").map(String::as_str),
            Some("keep")
        );

        // Non-RDF extension types are left untouched.
        let other =
            Field::new("x", DataType::Utf8, true).with_metadata(HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.to_owned(),
                "arrow.json".to_owned(),
            )]));
        assert_eq!(without_rdf_term_extension_type(other.clone()), other);

        // Schema-level stripping.
        let schema =
            Schema::new(vec![PLAIN_TERM_ENCODING.field("s", false), other.clone()]);
        let stripped_schema = without_rdf_term_extension_types(&schema);
        assert_eq!(EncodingName::try_from_field(stripped_schema.field(0)), None);
        assert_eq!(stripped_schema.field(1), &other);
    }

    #[test]
    fn test_object_id_extension_type_validation() {
        assert!(DFObjectIdExtensionType::try_new(&DataType::Int32, None).is_ok());
        assert!(DFObjectIdExtensionType::try_new(&DataType::Int64, Some("")).is_ok());
        assert!(
            DFObjectIdExtensionType::try_new(&DataType::FixedSizeBinary(16), None)
                .is_ok()
        );
        assert!(DFObjectIdExtensionType::try_new(&DataType::Utf8, None).is_err());
        assert!(
            DFObjectIdExtensionType::try_new(&DataType::Int64, Some("extra")).is_err()
        );

        let field = Field::new("oid", DataType::Int64, true)
            .with_extension_type(ObjectIdExtensionType);
        assert!(field.has_valid_extension_type::<ObjectIdExtensionType>());
    }

    #[test]
    fn test_string_extension_type_validation() {
        assert!(DFStringExtensionType::try_new(&DataType::Utf8, None).is_ok());
        assert!(DFStringExtensionType::try_new(&DataType::LargeUtf8, None).is_ok());
        assert!(DFStringExtensionType::try_new(&DataType::Utf8View, Some("")).is_ok());
        assert!(DFStringExtensionType::try_new(&DataType::Int64, None).is_err());
        assert!(DFStringExtensionType::try_new(&DataType::Utf8, Some("extra")).is_err());

        let field = Field::new("s", DataType::Utf8View, true)
            .with_extension_type(StringExtensionType);
        assert!(field.has_valid_extension_type::<StringExtensionType>());
    }

    #[test]
    fn test_plain_term_extension_type_validation() {
        assert!(
            DFPlainTermExtensionType::try_new(&PlainTermEncoding::data_type(), None)
                .is_ok()
        );
        assert!(
            DFPlainTermExtensionType::try_new(
                &DataType::Struct(plain_term_struct_fields(DataType::LargeUtf8)),
                None,
            )
            .is_ok()
        );
        assert!(
            DFPlainTermExtensionType::try_new(
                &DataType::Struct(plain_term_struct_fields(DataType::Utf8View)),
                None,
            )
            .is_ok()
        );
        assert!(DFPlainTermExtensionType::try_new(&DataType::Utf8, None).is_err());

        let bad_fields = Fields::from(vec![
            Field::new("term_type", DataType::Int64, false),
            Field::new("value", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, true),
            Field::new("language_tag", DataType::Utf8, true),
        ]);
        assert!(
            DFPlainTermExtensionType::try_new(&DataType::Struct(bad_fields), None)
                .is_err()
        );
        assert!(
            DFPlainTermExtensionType::try_new(
                &PlainTermEncoding::data_type(),
                Some("extra"),
            )
            .is_err()
        );
    }

    #[test]
    fn test_typed_family_extension_type_validation() {
        let tf = Arc::new(TypedFamilyEncoding::default());
        assert!(
            DFTypedFamilyExtensionType::try_new(Arc::clone(&tf), tf.data_type(), None)
                .is_ok()
        );
        assert!(
            DFTypedFamilyExtensionType::try_new(Arc::clone(&tf), &DataType::Utf8, None)
                .is_err()
        );
        assert!(
            DFTypedFamilyExtensionType::try_new(
                Arc::clone(&tf),
                tf.data_type(),
                Some("extra"),
            )
            .is_err()
        );

        let tf_field = tf.field("tf", true);
        assert!(tf_field.has_valid_extension_type::<TypedFamilyExtensionType>());
        assert_eq!(
            tf_field
                .try_extension_type::<TypedFamilyExtensionType>()
                .unwrap(),
            TypedFamilyExtensionType
        );
    }

    #[test]
    fn test_display_plain_term_utf8_large_utf8_and_utf8_view() {
        let encodings = test_encodings();
        let registry = test_registry(&encodings);

        let utf8_struct = sample_plain_term_struct(DataType::Utf8);
        let large_utf8_struct = sample_plain_term_struct(DataType::LargeUtf8);
        let utf8_view_struct = sample_plain_term_struct(DataType::Utf8View);

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("pt_utf8", utf8_struct.data_type().clone(), true)
                .with_extension_type(PlainTermExtensionType),
            Field::new("pt_large", large_utf8_struct.data_type().clone(), true)
                .with_extension_type(PlainTermExtensionType),
            Field::new("pt_view", utf8_view_struct.data_type().clone(), true)
                .with_extension_type(PlainTermExtensionType),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(utf8_struct),
                Arc::new(large_utf8_struct),
                Arc::new(utf8_view_struct),
            ],
        )
        .unwrap();

        assert_snapshot!(format_batch(&registry, &batch), @r#"
        +--------------------------------------------------+--------------------------------------------------+--------------------------------------------------+
        | pt_utf8                                          | pt_large                                         | pt_view                                          |
        +--------------------------------------------------+--------------------------------------------------+--------------------------------------------------+
        | <http://example.org/s>                           | <http://example.org/s>                           | <http://example.org/s>                           |
        | _:b0                                             | _:b0                                             | _:b0                                             |
        | "hello"                                          | "hello"                                          | "hello"                                          |
        | "bonjour"@fr                                     | "bonjour"@fr                                     | "bonjour"@fr                                     |
        | "42"^^<http://www.w3.org/2001/XMLSchema#integer> | "42"^^<http://www.w3.org/2001/XMLSchema#integer> | "42"^^<http://www.w3.org/2001/XMLSchema#integer> |
        |                                                  |                                                  |                                                  |
        +--------------------------------------------------+--------------------------------------------------+--------------------------------------------------+
        "#);
    }

    #[test]
    fn test_display_typed_family() {
        let encodings = test_encodings();
        let registry = test_registry(&encodings);

        let typed_family = sample_typed_family_array(encodings.typed_family());
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            encodings.typed_family().field("tf", true),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![typed_family.into_array_ref()]).unwrap();

        assert_snapshot!(format_batch(&registry, &batch), @r#"
        +----------------------------------------------------+
        | tf                                                 |
        +----------------------------------------------------+
        | <http://example.org/s>                             |
        | _:b0                                               |
        | "hello"                                            |
        | "bonjour"@fr                                       |
        | "42"^^<http://www.w3.org/2001/XMLSchema#integer>   |
        | "true"^^<http://www.w3.org/2001/XMLSchema#boolean> |
        |                                                    |
        +----------------------------------------------------+
        "#);
    }

    #[test]
    fn test_display_typed_family_empty_and_custom_null() {
        let encodings = test_encodings();
        let registry = test_registry(&encodings);
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            encodings.typed_family().field("tf", true),
        ]));

        let empty_tf = TypedFamilyArray::new_empty(Arc::clone(encodings.typed_family()));
        let empty_batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![empty_tf.into_array_ref()])
                .unwrap();
        assert_snapshot!(format_batch(&registry, &empty_batch), @"
        +----+
        | tf |
        +----+
        +----+
        ");

        let null_tf = encodings.typed_family().create_null_array(1).unwrap();
        let null_batch =
            RecordBatch::try_new(schema, vec![null_tf.into_array_ref()]).unwrap();
        let factory = DFArrayFormatterFactory::new(registry);
        let options = FormatOptions::default()
            .with_null("NULL")
            .with_formatter_factory(Some(&factory));
        let formatted = pretty_format_batches_with_options(&[null_batch], &options)
            .unwrap()
            .to_string();
        assert!(formatted.contains("NULL"), "Got: {formatted}");
    }

    #[test]
    fn test_display_string_and_object_id() {
        let encodings = test_encodings();
        let registry = test_registry(&encodings);

        let string_terms =
            vec![Some("<http://example.org/s>"), Some("\"hello\"@en"), None];
        let utf8: ArrayRef = Arc::new(StringArray::from(string_terms.clone()));
        let large_utf8: ArrayRef = Arc::new(LargeStringArray::from(string_terms.clone()));
        let utf8_view: ArrayRef = Arc::new(StringViewArray::from(string_terms));
        let oid: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            STRING_ENCODING.field("str_utf8", true),
            Field::new("str_large", DataType::LargeUtf8, true)
                .with_extension_type(StringExtensionType),
            Field::new("str_view", DataType::Utf8View, true)
                .with_extension_type(StringExtensionType),
            Field::new("oid", DataType::Int64, true)
                .with_extension_type(ObjectIdExtensionType),
        ]));
        let batch =
            RecordBatch::try_new(schema, vec![utf8, large_utf8, utf8_view, oid]).unwrap();

        assert_snapshot!(format_batch(&registry, &batch), @r#"
        +------------------------+------------------------+------------------------+-----+
        | str_utf8               | str_large              | str_view               | oid |
        +------------------------+------------------------+------------------------+-----+
        | <http://example.org/s> | <http://example.org/s> | <http://example.org/s> | 1   |
        | "hello"@en             | "hello"@en             | "hello"@en             | 2   |
        |                        |                        |                        |     |
        +------------------------+------------------------+------------------------+-----+
        "#);
    }

    // --- Test helpers ---

    fn test_encodings() -> RdfFusionEncodings {
        RdfFusionEncodings::new(
            Arc::clone(&PLAIN_TERM_ENCODING),
            Arc::new(TypedFamilyEncoding::default()),
            None,
            Arc::clone(&STRING_ENCODING),
        )
    }

    fn test_registry(encodings: &RdfFusionEncodings) -> Arc<dyn ExtensionTypeRegistry> {
        let registry = MemoryExtensionTypeRegistry::new_with_canonical_extension_types();
        registry
            .extend(&rdf_term_extension_types(encodings))
            .expect("registry is writable");
        Arc::new(registry)
    }

    fn format_batch(
        registry: &Arc<dyn ExtensionTypeRegistry>,
        batch: &RecordBatch,
    ) -> String {
        let factory = DFArrayFormatterFactory::new(Arc::clone(registry));
        let options = FormatOptions::default().with_formatter_factory(Some(&factory));
        pretty_format_batches_with_options(std::slice::from_ref(batch), &options)
            .unwrap()
            .to_string()
    }

    fn plain_term_struct_fields(string_type: DataType) -> Fields {
        Fields::from(vec![
            Field::new(
                PlainTermEncodingField::TermType.name(),
                DataType::Int8,
                false,
            ),
            Field::new(
                PlainTermEncodingField::Value.name(),
                string_type.clone(),
                false,
            ),
            Field::new(
                PlainTermEncodingField::DataType.name(),
                string_type.clone(),
                true,
            ),
            Field::new(
                PlainTermEncodingField::LanguageTag.name(),
                string_type,
                true,
            ),
        ])
    }

    fn make_string_array(
        string_type: &DataType,
        values: Vec<Option<&'static str>>,
    ) -> ArrayRef {
        match string_type {
            DataType::Utf8 => Arc::new(StringArray::from(values)),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from(values)),
            DataType::Utf8View => Arc::new(StringViewArray::from(values)),
            dt => panic!("unsupported string type: {dt}"),
        }
    }

    fn sample_plain_term_struct(string_type: DataType) -> StructArray {
        let term_types = Int8Array::from(vec![
            i8::from(PlainTermType::NamedNode),
            i8::from(PlainTermType::BlankNode),
            i8::from(PlainTermType::Literal),
            i8::from(PlainTermType::Literal),
            i8::from(PlainTermType::Literal),
            0,
        ]);
        let values = vec![
            Some("http://example.org/s"),
            Some("b0"),
            Some("hello"),
            Some("bonjour"),
            Some("42"),
            Some(""),
        ];
        let data_types = vec![
            None,
            None,
            Some(xsd::STRING.as_str()),
            Some(rdf_fusion_common::vocab::rdf::LANG_STRING.as_str()),
            Some(xsd::INTEGER.as_str()),
            None,
        ];
        let language_tags = vec![None, None, None, Some("fr"), None, None];
        let nulls = NullBuffer::from(vec![true, true, true, true, true, false]);

        StructArray::try_new(
            plain_term_struct_fields(string_type.clone()),
            vec![
                Arc::new(term_types) as ArrayRef,
                make_string_array(&string_type, values),
                make_string_array(&string_type, data_types),
                make_string_array(&string_type, language_tags),
            ],
            Some(nulls),
        )
        .unwrap()
    }

    fn sample_typed_family_array(encoding: &TypedFamilyEncodingRef) -> TypedFamilyArray {
        let mut builder = PlainTermArrayElementBuilder::new();
        builder.append_named_node(NamedNodeRef::new_unchecked("http://example.org/s"));
        builder.append_blank_node(BlankNodeRef::new_unchecked("b0"));
        builder.append_literal(LiteralRef::new_simple_literal("hello"));
        builder.append_literal(LiteralRef::new_language_tagged_literal_unchecked(
            "bonjour", "fr",
        ));
        builder.append_literal(LiteralRef::new_typed_literal("42", xsd::INTEGER));
        builder.append_literal(LiteralRef::new_typed_literal("true", xsd::BOOLEAN));
        builder.append_null();

        encoding
            .cast_from_plain_term_array(&builder.finish())
            .unwrap()
    }
}
