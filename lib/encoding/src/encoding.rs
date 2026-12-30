use crate::EncodingName;
use arrow_schema::extension::ExtensionType;
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{ScalarValue, exec_err, plan_err};
use datafusion::logical_expr::{ColumnarValue, Expr, lit_with_metadata};
use rdf_fusion_common::DFResult;
use rdf_fusion_common::ThinResult;
use std::fmt::Debug;
use std::sync::Arc;

/// Represents an Arrow [Array] with a specific [TermEncoding].
///
/// The constructors of types that implement [EncodingArray] are meant to ensure that the
/// [ArrayRef] upholds all invariants of the encoding.
pub trait EncodingArray: Clone {
    /// The encoding used by this array.
    type Encoding: TermEncoding;

    /// Obtains the encoding instance for this array.
    fn encoding(&self) -> &Arc<Self::Encoding>;

    /// Returns a reference to the inner array.
    fn inner(&self) -> &ArrayRef;

    /// Consumes `self` and returns the inner array.
    fn into_array_ref(self) -> ArrayRef;

    /// Extracts a scalar from this array at `quad_table`.
    ///
    /// Returns an error if the `quad_table` is out of bounds.
    fn try_as_scalar(
        &self,
        index: usize,
    ) -> DFResult<<Self::Encoding as TermEncoding>::Scalar> {
        let scalar = ScalarValue::try_from_array(self.inner(), index)?;
        self.encoding().try_new_scalar(scalar)
    }
}

/// Represents an Arrow [ScalarValue] with a specific [TermEncoding].
///
/// The constructors of types that implement [EncodingScalar] are meant to ensure that the
/// [ScalarValue] upholds all invariants of the encoding.
pub trait EncodingScalar: Clone {
    /// The encoding used by this scalar.
    type Encoding: TermEncoding;

    /// Obtains the encoding instance for this scalar.
    fn encoding(&self) -> &Arc<Self::Encoding>;

    /// Returns a reference to the inner scalar value.
    fn scalar_value(&self) -> &ScalarValue;

    /// Consumes `self` and returns the inner scalar value.
    fn into_scalar_value(self) -> ScalarValue;

    /// Consumes `self` and returns a literal [`Expr`] that is annotated with the extension type of
    /// the encoding.
    ///
    /// Always prefer this over `lit(scalar.into_scalar_value())`, as the latter loses the
    /// information that the literal is an RDF term.
    fn into_lit(self) -> Expr {
        let encoding = Arc::clone(self.encoding());
        encoding
            .try_lit(self.into_scalar_value())
            .expect("EncodingScalar always has a valid data type for its encoding")
    }

    /// Produces a new array with `number_of_rows`.
    fn to_array(
        &self,
        number_of_rows: usize,
    ) -> DFResult<<Self::Encoding as TermEncoding>::Array> {
        let array = self.scalar_value().to_array_of_size(number_of_rows)?;
        self.encoding().try_new_array(array)
    }
}

/// A term encoding defines how RDF terms are represented in Arrow arrays.
///
/// Each encoding defines a [DataType] that is uses for encoding RDF terms, while also having a
/// wrapper [Self::Array] and [Self::Scalar] for Arrow arrays and scalars.
///
/// Different term encodings usually have different purposes and may only be valid for certain
/// operations. For example, the [`TypedFamilyEncoding`] cannot be used to perform arbitrary join
/// operations as it does not retain the lexical value of the RDF literals. On the other hand,
/// the [`TypedFamilyEncoding`] will outperform the [`PlainTermEncoding`] for nested numerical
/// operations as the parsing and validation of numeric literals is only done once. It is up to the
/// user to ensure the correct use.
///
/// # Invariants
///
/// RDF Fusion assumes some invariants on any encoding:
/// - Regular equality (with null being equal to nothing) implements [sameTerm](https://www.w3.org/TR/sparql11-query/#func-sameTerm).
///
/// [`TypedFamilyEncoding`]: crate::typed_family::TypedFamilyEncoding
/// [`PlainTermEncoding`]: crate::plain_term::PlainTermEncoding
pub trait TermEncoding: Debug + Send + Sync {
    /// Represents a wrapper for Arrow arrays of this encoding. This can be used in
    /// conjunction with [TermDecoder] to obtain the values from an Arrow array.
    type Array: EncodingArray<Encoding = Self>;
    /// Represents a wrapper for Arrow scalars of this encoding. This can be used in
    /// conjunction with [TermDecoder] to obtain the values from an Arrow scalar.
    type Scalar: EncodingScalar<Encoding = Self>;
    /// The Arrow [`ExtensionType`] marking fields of this encoding.
    type ExtensionType: ExtensionType;

    /// Returns the name of the encoding.
    fn name(&self) -> EncodingName;

    /// Returns the [DataType] that is used for this encoding.
    ///
    /// This function depends on the instance of an encoding, as some encodings can be configured
    /// such that the data type changes (at least in the future). Some encodings also expose a
    /// statically known data type (e.g., [PlainTermEncoding::data_type](crate::plain_term::PlainTermEncoding::data_type)).
    fn data_type(&self) -> &DataType;

    /// Returns the Arrow [`ExtensionType`] marking fields of this encoding.
    fn extension_type(&self) -> Self::ExtensionType;

    /// Returns whether `data_type` is a valid Arrow storage type for this encoding instance.
    ///
    /// By default, `data_type` must equal [`Self::data_type`]. Encodings that accept multiple
    /// Arrow storage types (such as `Utf8`, `LargeUtf8`, and `Utf8View`) override this method.
    fn supports_data_type(&self, data_type: &DataType) -> bool {
        data_type == self.data_type()
    }

    /// Creates a new [`Field`] called `name` for RDF terms in this encoding, annotated with the
    /// encoding's Arrow extension type.
    fn field(&self, name: impl Into<String>, nullable: bool) -> Field {
        Field::new(name, self.data_type().clone(), nullable)
            .with_extension_type(self.extension_type())
    }

    /// Creates a new [`FieldRef`] called `name` for RDF terms in this encoding, annotated with the
    /// encoding's Arrow extension type.
    fn field_ref(&self, name: impl Into<String>, nullable: bool) -> FieldRef {
        Arc::new(self.field(name, nullable))
    }

    /// Annotates `field` with this encoding's Arrow extension type after validating that its
    /// [`DataType`] is compatible with this encoding.
    fn try_with_extension_type(&self, mut field: Field) -> DFResult<Field> {
        if !self.supports_data_type(field.data_type()) {
            return plan_err!(
                "Data type {} is not compatible with {} encoding",
                field.data_type(),
                self.name()
            );
        }
        field.try_with_extension_type(self.extension_type())?;
        Ok(field)
    }

    /// Creates a literal [`Expr`] for `value` annotated with this encoding's Arrow extension type,
    /// after validating that `value`'s [`DataType`] is compatible with this encoding.
    fn try_lit(&self, value: ScalarValue) -> DFResult<Expr> {
        let field =
            self.try_with_extension_type(Field::new("", value.data_type(), true))?;
        let metadata = FieldMetadata::new_from_field(&field);
        Ok(lit_with_metadata(value, Some(metadata)))
    }

    /// Checks whether `array` contains a value with the correct encoding (i.e., type and possibly
    /// metadata checks). If yes, returns an instance of [Self::Array]. Otherwise, an error is
    /// returned.
    fn try_new_array(self: &Arc<Self>, array: ArrayRef) -> DFResult<Self::Array>;

    /// Checks whether `scalar` contains a value with the correct encoding (i.e., type and possibly
    /// metadata checks). If yes, returns an instance of [Self::Scalar]. Otherwise, an error is
    /// returned.
    fn try_new_scalar(self: &Arc<Self>, scalar: ScalarValue) -> DFResult<Self::Scalar>;

    /// Checks whether `value` contains a value with the correct encoding (i.e., type and possibly
    /// metadata checks). If yes, returns a datum that either wraps an array or a scalar. Otherwise,
    /// an error is returned.
    fn try_new_datum(
        self: &Arc<Self>,
        value: ColumnarValue,
        number_rows: usize,
    ) -> DFResult<EncodingDatum<Self>> {
        let datum = match value {
            ColumnarValue::Array(array) => {
                if array.len() != number_rows {
                    return exec_err!(
                        "Unexpected array size. Expected {number_rows}, Actual: {}",
                        array.len()
                    );
                }
                EncodingDatum::Array(self.try_new_array(array)?)
            }
            ColumnarValue::Scalar(scalar) => {
                EncodingDatum::Scalar(self.try_new_scalar(scalar)?)
            }
        };
        Ok(datum)
    }
}

/// Allows extracting an iterator of a type from an [EncodingArray].
///
/// This allows uesrs to access the inner values of an RDF term array. It allows one to
/// obtain a typed iterator over the RDF terms in the array. A decoder is specialized for one
/// encoding and one value type ([Self::Term]).
///
/// ### Compatibility
///
/// Decoders are allowed to only support a subset of the encoded RDF terms. For example, a decoder
/// for boolean values may produce an error if it encounters a literal with a different type.
/// However, it is recommended that there is one decoder per [TermEncoding] that allows users to
/// extract all RDF terms.
///
/// ### Performance
///
/// Using a [TermDecoder] for accessing the array, performing an operation on [Self::Term], and then
/// re-encoding the resulting value using a [TermEncoder] may incur a performance penalty. However,
/// we hope that this impact can be mitigated by compiler optimizations. We have yet to benchmark
/// this impact to make a founded recommendation of when to use decoders and encoders. Users are
/// free to directly work on the Arrow arrays to side-step the typed Encoding/Decoding machinery.
pub trait TermDecoder<TEncoding: TermEncoding + ?Sized>: Debug + Sync + Send {
    /// The resulting value type of decoding an RDF term.
    type Term<'data>;

    /// Allows extracting an iterator over all RDF terms in `array` that are _compatible_ with this
    /// decoder (see [TermDecoder] for more information).
    ///
    /// The creation of the iterator cannot fail by itself, as the invariants of the encodings
    /// should have been checked while creating `array`. However, the iterator may return an error
    /// on every new value. This could be due to the value being incompatible with the decoder.
    fn decode_terms(
        array: &TEncoding::Array,
    ) -> impl Iterator<Item = ThinResult<Self::Term<'_>>>;

    /// Allows extracting an iterator over all RDF terms in `array` that are _compatible_ with this
    /// decoder (see [TermDecoder] for more information).
    ///
    /// The creation of the value can fail if the value stored in the `scalar` is incompatible with
    /// this decoder.
    fn decode_term(scalar: &TEncoding::Scalar) -> ThinResult<Self::Term<'_>>;
}

/// Allows encoding an iterator of a type into an [EncodingArray].
///
/// This allows users to encode values in an RDF term array. An encoder is specialized for
/// one encoding and one value type ([Self::Term]). The value type may only represent a subset of
/// all valid RDF terms (e.g., only Boolean values). However, it is recommended that there is
/// one decoder per [TermEncoding] that allows users to encode all RDF terms.
///
/// ### Performance
///
/// Using a [TermDecoder] for accessing the array, performing an operation on [Self::Term], and then
/// re-encoding the resulting value using a [TermEncoder] may incur a performance penalty. However,
/// we hope that this impact can be mitigated by compiler optimizations. We have yet to benchmark
/// this impact to make a founded recommendation of when to use decoders and encoders. Users are
/// free to directly work on the Arrow arrays to side-step the typed Encoding/Decoding machinery.
pub trait TermEncoder<TEncoding: TermEncoding + ?Sized>: Debug + Sync + Send {
    /// The value type that is being encoded.
    type Term<'data>;

    /// Allows encoding an iterator over RDF terms in an Arrow array.
    fn encode_terms<'data>(
        &self,
        terms: impl IntoIterator<Item = ThinResult<Self::Term<'data>>>,
    ) -> DFResult<TEncoding::Array>;

    /// Allows encoding a scalar RDF term in an Arrow scalar.
    fn encode_term(
        &self,
        term: ThinResult<Self::Term<'_>>,
    ) -> DFResult<TEncoding::Scalar>;
}

/// Represents either an array or a scalar for a given encoding.
#[derive(Clone)]
pub enum EncodingDatum<TEncoding: TermEncoding + ?Sized> {
    /// An array underlies this datum.
    Array(TEncoding::Array),
    /// A scalar underlies this datum.
    Scalar(TEncoding::Scalar),
}

impl<TEncoding: TermEncoding + ?Sized> EncodingDatum<TEncoding> {
    /// Returns the encoding of this datum.
    pub fn encoding(&self) -> &Arc<TEncoding> {
        match self {
            EncodingDatum::Array(array) => array.encoding(),
            EncodingDatum::Scalar(scalar) => scalar.encoding(),
        }
    }

    /// Creates an array for this datum.
    pub fn to_array(&self, number_rows: usize) -> TEncoding::Array {
        match self {
            EncodingDatum::Array(array) => array.clone(),
            EncodingDatum::Scalar(scalar) => scalar.to_array(number_rows).unwrap(),
        }
    }
}
