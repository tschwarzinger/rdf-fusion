use crate::RdfFusionExprBuilderContext;
use crate::encoding::object_id::encode_object_id_constant;
use crate::expr::scalars::try_extract_scalar_term;
use crate::expr::{expr_data_type, expr_data_type_and_nullable};
use crate::expr_builder_context::decide_input_encoding;
use datafusion::common::{ScalarValue, plan_datafusion_err, plan_err};
use datafusion::functions_aggregate::first_last::first_value;
use datafusion::logical_expr::{Expr, lit};
use rdf_fusion_common::DFResult;
use rdf_fusion_common::{Iri, LiteralRef, TermRef, ThinError};
use rdf_fusion_encoding::compute::with_string_encoding_from_plain_term;
use rdf_fusion_encoding::plain_term::{
    PLAIN_TERM_ENCODING, PlainTermArrayElementBuilder,
};
use rdf_fusion_encoding::{
    EncodingArray, EncodingDatum, EncodingName, EncodingScalar, RdfFusionEncodings,
    TermEncoding,
};
use rdf_fusion_extensions::functions::{BuiltinName, FunctionName};
use std::ops::Not;

/// A builder for expressions that make use of RDF Fusion built-ins.
///
/// Users of RDF Fusion can override all built-ins with custom implementations. As a result,
/// constructing expressions requires access to some `state` that holds the set of registered
/// built-ins. This struct provides an abstraction over using this `registry`.
#[derive(Debug, Clone)]
pub struct RdfFusionExprBuilder<'root> {
    /// Holds a reference to the factory that created this builder.
    context: RdfFusionExprBuilderContext<'root>,
    /// The expression that is being built
    expr: Expr,
    /// The encoding of [`Self::expr`].
    ///
    /// Inferring the encoding requires inferring the data type of the entire expression, which
    /// recomputes the return types of all nested functions. Caching the encoding avoids doing
    /// this for every step of the builder.
    encoding: EncodingName,
}

impl<'root> RdfFusionExprBuilder<'root> {
    /// Creates a new expression builder.
    ///
    /// Returns an `Err` if the expression does not evaluate to an RDF term.
    pub fn try_new_from_context(
        root: RdfFusionExprBuilderContext<'root>,
        expr: Expr,
    ) -> DFResult<Self> {
        let encoding = Self::infer_encoding(&root, &expr)?;
        Ok(Self {
            context: root,
            expr,
            encoding,
        })
    }

    /// Creates a new expression builder for an `expr` with a known `encoding`.
    ///
    /// Debug builds verify that `encoding` is the encoding of `expr`.
    pub(crate) fn new_with_encoding(
        root: RdfFusionExprBuilderContext<'root>,
        expr: Expr,
        encoding: EncodingName,
    ) -> Self {
        debug_assert_eq!(
            Self::infer_encoding(&root, &expr).ok(),
            Some(encoding),
            "Wrong encoding for expression {expr}"
        );
        Self {
            context: root,
            expr,
            encoding,
        }
    }

    /// Returns the schema of the input data.
    pub fn context(&self) -> &RdfFusionExprBuilderContext<'root> {
        &self.context
    }

    //
    // Functional Forms
    //

    /// Creates an expression that checks if a variable is bound.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - BOUND](https://www.w3.org/TR/sparql11-query/#func-bound)
    pub fn bound(self) -> DFResult<Self> {
        let name = BuiltinName::Bound;
        self.apply_builtin(name, Vec::new())
    }

    /// Returns an expression that evaluates to either the value of `if_true´ or `if_false`
    /// depending on the effective boolean value of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 IF](https://www.w3.org/TR/sparql11-query/#func-if)
    pub fn sparql_if(self, if_true: Expr, if_false: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::If, vec![if_true, if_false])
    }

    /// Creates a new expression that evaluates to the first argument that does not produce an
    /// error.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Coalesce](https://www.w3.org/TR/sparql11-query/#func-coalesce)
    pub fn coalesce(self, args: Vec<Expr>) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Coalesce, args)
    }

    /// Creates an expression that checks for RDF term equality.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - RDFterm-equal](https://www.w3.org/TR/sparql11-query/#func-RDFterm-equal)
    pub fn rdf_term_equal(self, rhs: Expr) -> DFResult<Self> {
        self.equal(rhs)
    }

    // TODO In/Not in

    //
    // Functions on RDF Terms
    //

    /// Creates an expression that checks if the inner expression is an IRI.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - isIRI](https://www.w3.org/TR/sparql11-query/#func-isIRI)
    #[allow(clippy::wrong_self_convention)]
    pub fn is_iri(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::IsIri, vec![])
    }

    /// Creates an expression that checks if the inner expression is a blank node.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - isBlank](https://www.w3.org/TR/sparql11-query/#func-isBlank)
    #[allow(clippy::wrong_self_convention)]
    pub fn is_blank(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::IsBlank, vec![])
    }

    /// Creates an expression that checks if the inner expression is a literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - isLiteral](https://www.w3.org/TR/sparql11-query/#func-isLiteral)
    #[allow(clippy::wrong_self_convention)]
    pub fn is_literal(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::IsLiteral, vec![])
    }

    /// Creates an expression that checks if the inner expression is a numeric value.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - isNumeric](https://www.w3.org/TR/sparql11-query/#func-isNumeric)
    #[allow(clippy::wrong_self_convention)]
    pub fn is_numeric(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::IsNumeric, vec![])
    }

    /// Creates an expression that returns the string representation of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STR](https://www.w3.org/TR/sparql11-query/#func-str)
    pub fn str(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Str, vec![])
    }

    /// Creates an expression that returns the language tag of a literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - LANG](https://www.w3.org/TR/sparql11-query/#func-lang)
    pub fn lang(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Lang, vec![])
    }

    /// Creates an expression that returns the datatype of a literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - DATATYPE](https://www.w3.org/TR/sparql11-query/#func-datatype)
    pub fn datatype(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Datatype, vec![])
    }

    /// Creates an expression that constructs an IRI from a string.
    ///
    /// An optional `base_iri` can be provided to resolve relative IRIs. If no `base_iri` is
    /// provided, relative IRIs will produce an error.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - IRI](https://www.w3.org/TR/sparql11-query/#func-iri)
    pub fn iri(self, base_iri: Option<&Iri<String>>) -> DFResult<Self> {
        let typed_family_encoding = self.context.encodings().typed_family();

        let term_res = match base_iri {
            None => ThinError::expected(),
            Some(value) => Ok(TermRef::Literal(LiteralRef::new_simple_literal(
                value.as_str(),
            ))),
        };

        let mut pt_builder = PlainTermArrayElementBuilder::new();
        match term_res {
            Ok(term) => pt_builder.append_term(term),
            Err(_) => pt_builder.append_null(),
        }
        let pt_array = pt_builder.finish();
        let tf_array = typed_family_encoding.cast_from_plain_term_array(&pt_array)?;
        let arg = tf_array.try_as_scalar(0)?;

        self.apply_builtin_with_args(BuiltinName::Iri, vec![lit(arg.into_scalar_value())])
    }

    /// Creates an expression that constructs a blank node from a string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - BNODE](https://www.w3.org/TR/sparql11-query/#func-bnode)
    pub fn bnode_from(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::BNode, vec![])
    }

    /// Creates a literal with a specified datatype from a simple literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRDT](https://www.w3.org/TR/sparql11-query/#func-strdt)
    pub fn strdt(self, datatype_iri: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrDt, vec![datatype_iri])
    }

    /// Creates a literal with a specified language tag from a simple literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRLANG](https://www.w3.org/TR/sparql11-query/#func-strlang)
    pub fn strlang(self, lang_tag: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrLang, vec![lang_tag])
    }

    //
    // Functions on Strings
    //

    /// Creates an expression that returns the length of a string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRLEN](https://www.w3.org/TR/sparql11-query/#func-strlen)
    pub fn strlen(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrLen, Vec::new())
    }

    /// Creates an expression that returns a substring of a string, starting at a given location.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - SUBSTR](https://www.w3.org/TR/sparql11-query/#func-substr)
    pub fn substr(self, starting_loc: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::SubStr, vec![starting_loc])
    }

    /// Creates an expression that returns a substring of a string, with a given length.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - SUBSTR](https://www.w3.org/TR/sparql11-query/#func-substr)
    pub fn substr_with_length(self, starting_loc: Expr, length: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::SubStr, vec![starting_loc, length])
    }

    /// Creates an expression that converts a string to uppercase.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - UCASE](https://www.w3.org/TR/sparql11-query/#func-ucase)
    pub fn ucase(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::UCase, vec![])
    }

    /// Creates an expression that converts a string to lowercase.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - LCASE](https://www.w3.org/TR/sparql11-query/#func-lcase)
    pub fn lcase(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::LCase, vec![])
    }

    /// Creates an expression that checks if a string starts with another string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRSTARTS](https://www.w3.org/TR/sparql11-query/#func-strstarts)
    pub fn str_starts(self, arg2: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrStarts, vec![arg2])
    }

    /// Creates an expression that checks if a string ends with another string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRENDS](https://www.w3.org/TR/sparql11-query/#func-strends)
    pub fn str_ends(self, arg2: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrEnds, vec![arg2])
    }

    /// Creates an expression that checks if a string contains another string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - CONTAINS](https://www.w3.org/TR/sparql11-query/#func-contains)
    pub fn contains(self, arg2: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Contains, vec![arg2])
    }

    /// Creates an expression that returns the part of a string before the first occurrence of
    /// another string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRBEFORE](https://www.w3.org/TR/sparql11-query/#func-strbefore)
    pub fn str_before(self, arg2: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrBefore, vec![arg2])
    }

    /// Creates an expression that returns the part of a string after the first occurrence
    /// of another string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - STRAFTER](https://www.w3.org/TR/sparql11-query/#func-strafter)
    pub fn str_after(self, arg2: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::StrAfter, vec![arg2])
    }

    /// Creates an expression that encodes a string for use in a URI.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - ENCODE_FOR_URI](https://www.w3.org/TR/sparql11-query/#func-encode)
    pub fn encode_for_uri(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::EncodeForUri, vec![])
    }

    /// Creates an expression that concatenates multiple strings.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - CONCAT](https://www.w3.org/TR/sparql11-query/#func-concat)
    pub fn concat(self, args: Vec<Expr>) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Concat, args)
    }

    /// Creates an expression that checks if a language tag matches a language range.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - LANGMATCHES](https://www.w3.org/TR/sparql11-query/#func-langMatches)
    pub fn lang_matches(self, language_range: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::LangMatches, vec![language_range])
    }

    /// Creates an expression that applies a regular expression to a string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - REGEX](https://www.w3.org/TR/sparql11-query/#func-regex)
    pub fn regex(self, pattern: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Regex, vec![pattern])
    }

    /// Creates an expression that applies a regular expression to a string, with flags.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - REGEX](https://www.w3.org/TR/sparql11-query/#func-regex)
    pub fn regex_with_flags(self, pattern: Expr, flags: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Regex, vec![pattern, flags])
    }

    /// Replaces all occurrences of a pattern with a given replacement.
    ///
    /// If more control about the matching behavior is required, use the [Self::replace_with_flags]
    /// operation.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Replace](https://www.w3.org/TR/sparql11-query/#func-replace)
    pub fn replace(self, pattern: Expr, replacement: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Replace, vec![pattern, replacement])
    }

    /// Replaces all occurrences of a pattern with a given replacement.
    ///
    /// In addition to the regular [Self::replace] functions, this allows providing flags used for
    /// the regex matching process.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Replace](https://www.w3.org/TR/sparql11-query/#func-replace)
    pub fn replace_with_flags(
        self,
        pattern: Expr,
        replacement: Expr,
        flags: Expr,
    ) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Replace, vec![pattern, replacement, flags])
    }

    //
    // Numeric
    //

    /// Compute the absolute value of a numeric literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Abs](https://www.w3.org/TR/sparql11-query/#func-abs)
    pub fn abs(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Abs, vec![])
    }

    /// Rounds the inner expression to the nearest integer.
    ///
    /// If the value is exactly between two integers, the integer closer to positive infinity is
    /// used (e.g., 0.5 -> 1).
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Round](https://www.w3.org/TR/sparql11-query/#func-round)
    pub fn round(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Round, vec![])
    }

    /// Computes the ceiling of a numeric literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - CEIL](https://www.w3.org/TR/sparql11-query/#func-ceil)
    pub fn ceil(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Ceil, vec![])
    }

    /// Computes the floor of a numeric literal.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - FLOOR](https://www.w3.org/TR/sparql11-query/#func-floor)
    pub fn floor(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Floor, vec![])
    }

    //
    // Dates & Times
    //

    /// Creates a new expression that returns the year component of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Year](https://www.w3.org/TR/sparql11-query/#func-year)
    pub fn year(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Year, vec![])
    }

    /// Creates a new expression that returns the month component of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Month](https://www.w3.org/TR/sparql11-query/#func-month)
    pub fn month(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Month, vec![])
    }

    /// Creates a new expression that returns the day component of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Day](https://www.w3.org/TR/sparql11-query/#func-day)
    pub fn day(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Day, vec![])
    }

    /// Creates a new expression that returns the hours component of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Hours](https://www.w3.org/TR/sparql11-query/#func-hours)
    pub fn hours(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Hours, vec![])
    }

    /// Creates a new expression that returns the minutes component of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Minutes](https://www.w3.org/TR/sparql11-query/#func-minutes)
    pub fn minutes(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Minutes, vec![])
    }

    /// Creates a new expression that returns the seconds component of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Seconds](https://www.w3.org/TR/sparql11-query/#func-seconds)
    pub fn seconds(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Seconds, vec![])
    }

    /// Creates a new expression that returns the timezone of the inner expression.
    ///
    /// This returns the timezone as an `xsd:dayTimeDuration`. For a simple string representation
    /// see [Self::tz].
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Timezone](https://www.w3.org/TR/sparql11-query/#func-timezone)
    pub fn timezone(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Timezone, vec![])
    }

    /// Creates a new expression that returns the timezone of the inner expression.
    ///
    /// This returns the timezone as a simple literal. For a representation as a duration
    /// see [Self::timezone].
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Timezone](https://www.w3.org/TR/sparql11-query/#func-timezone)
    pub fn tz(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Tz, vec![])
    }

    //
    // Hash Functions
    //

    /// Creates a new expression that computes the MD5 checksum of the inner expression.
    ///
    /// The checksum is encoded as a hexadecimal string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - MD5](https://www.w3.org/TR/sparql11-query/#func-md5)
    pub fn md5(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Md5, vec![])
    }

    /// Creates a new expression that computes the SHA1 checksum of the inner expression.
    ///
    /// The checksum is encoded as a hexadecimal string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - SHA1](https://www.w3.org/TR/sparql11-query/#func-sha1)
    pub fn sha1(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Sha1, vec![])
    }

    /// Creates a new expression that computes the SHA256 checksum of the inner expression.
    ///
    /// The checksum is encoded as a hexadecimal string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - SHA256](https://www.w3.org/TR/sparql11-query/#func-sha256)
    pub fn sha256(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Sha256, vec![])
    }

    /// Creates a new expression that computes the SHA384 checksum of the inner expression.
    ///
    /// The checksum is encoded as a hexadecimal string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - SHA384](https://www.w3.org/TR/sparql11-query/#func-sha384)
    pub fn sha384(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Sha384, vec![])
    }

    /// Creates a new expression that computes the SHA512 checksum of the inner expression.
    ///
    /// The checksum is encoded as a hexadecimal string.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - SHA512](https://www.w3.org/TR/sparql11-query/#func-sha512)
    pub fn sha512(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Sha512, vec![])
    }

    //
    // Constructor Functions
    //

    /// Casts the inner expression to an `xsd:string`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_string(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastString, vec![])
    }

    /// Casts the inner expression to an `xsd:dateTime`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_date_time(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastDateTime, vec![])
    }

    /// Casts the inner expression to an `xsd:decimal`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_decimal(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastDecimal, vec![])
    }

    /// Casts the inner expression to an `xsd:double`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_double(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastDouble, vec![])
    }

    /// Casts the inner expression to an `xsd:float`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_float(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastFloat, vec![])
    }

    /// Casts the inner expression to an `xsd:integer`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_integer(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastInteger, vec![])
    }

    /// Casts the inner expression to an `xsd:int`.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_int(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastInt, vec![])
    }

    /// Casts the inner expression to an `xsd:boolean`.
    ///
    /// Note that this does _not_ encode the result as a native boolean array. Use
    /// [Self::build_effective_boolean_value] for this purpose
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - XPath Constructor Functions](https://www.w3.org/TR/sparql11-query/#FunctionMapping)
    pub fn cast_boolean(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::CastBoolean, vec![])
    }

    //
    // Operators
    //

    /// Creates an expression for the unary plus operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn unary_plus(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::UnaryPlus, vec![])
    }

    /// Creates an expression for the unary minus operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn unary_minus(self) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::UnaryMinus, vec![])
    }

    /// Creates an expression for the addition operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    #[allow(clippy::should_implement_trait)]
    pub fn add(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Add, vec![rhs])
    }

    /// Creates an expression for the subtraction operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    #[allow(clippy::should_implement_trait)]
    pub fn sub(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Sub, vec![rhs])
    }

    /// Creates an expression for the multiplication operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    #[allow(clippy::should_implement_trait)]
    pub fn mul(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Mul, vec![rhs])
    }

    /// Creates an expression for the division operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    #[allow(clippy::should_implement_trait)]
    pub fn div(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::Div, vec![rhs])
    }

    //
    // Comparison Operators
    //

    /// Creates an expression for the equality operator.
    ///
    /// When comparing a `PlainTerm` or `String` expression against a constant IRI or blank node,
    /// this emits a direct equality check wrapped in `BOOLEAN_AS_TERM` instead of `EQ(ENC_TF(..))`,
    /// avoiding a rewrite in [`SimplifySparqlExpressionsRule`](crate::expr::SimplifySparqlExpressionsRule).
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn equal(self, rhs: Expr) -> DFResult<Self> {
        let encodings = self.context.encodings();
        let lhs_term = try_extract_scalar_term(encodings, &self.expr);
        let rhs_term = try_extract_scalar_term(encodings, &rhs);

        let rewrite = match (lhs_term, rhs_term) {
            (Some(term), None) if term.is_named_node() || term.is_blank_node() => {
                let other_encoding = Self::infer_encoding(&self.context, &rhs)?;
                matches!(
                    other_encoding,
                    EncodingName::PlainTerm
                        | EncodingName::String
                        | EncodingName::ObjectId
                )
                .then_some((term, true, other_encoding))
            }
            (None, Some(term)) if term.is_named_node() || term.is_blank_node() => {
                matches!(
                    self.encoding,
                    EncodingName::PlainTerm
                        | EncodingName::String
                        | EncodingName::ObjectId
                )
                .then_some((term, false, self.encoding))
            }
            _ => None,
        };

        if let Some((term, lhs_is_literal, other_encoding)) = rewrite {
            let other_expr = if lhs_is_literal { rhs } else { self.expr };
            let rhs_expr = match other_encoding {
                EncodingName::PlainTerm => lit(encodings
                    .plain_term()
                    .encode_term(Ok(term.as_ref()))?
                    .into_scalar_value()),
                EncodingName::String => lit(encodings
                    .string_encoding()
                    .encode_term(Ok(term.as_ref()))?
                    .into_scalar_value()),
                EncodingName::ObjectId => {
                    let oid_type = encodings
                        .object_id()
                        .ok_or_else(|| {
                            plan_datafusion_err!("ObjectId encoding not configured")
                        })?
                        .data_type()
                        .clone();
                    let pt_scalar = encodings
                        .plain_term()
                        .encode_term(Ok(term.as_ref()))?
                        .into_scalar_value();
                    encode_object_id_constant(oid_type, pt_scalar)
                }
                EncodingName::TypedFamily => {
                    unreachable!("Filtered above")
                }
            };
            return self
                .context
                .wrap_native_boolean_as_term(other_expr.eq(rhs_expr));
        }

        self.apply_builtin(BuiltinName::Equal, vec![rhs])
    }

    /// Creates an expression for the greater than operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn greater_than(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::GreaterThan, vec![rhs])
    }

    /// Creates an expression for the greater than or equal operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn greater_or_equal(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::GreaterOrEqual, vec![rhs])
    }

    /// Creates an expression for the less than operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn less_than(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::LessThan, vec![rhs])
    }

    /// Creates an expression for the less than or equal operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    pub fn less_or_equal(self, rhs: Expr) -> DFResult<Self> {
        self.apply_builtin(BuiltinName::LessOrEqual, vec![rhs])
    }

    /// Creates an expression for the logical not operator.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Operator Mappings](https://www.w3.org/TR/sparql11-query/#OperatorMapping)
    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> DFResult<Self> {
        let context = self.context;
        let expr = self.build_effective_boolean_value()?.not();
        context.native_boolean_as_term(expr)
    }

    //
    // Aggregate Functions
    //

    /// Creates a new aggregate expression that computes the average of the inner expression.
    ///
    /// If `distinct` is true, only distinct values are considered.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Avg](https://www.w3.org/TR/sparql11-query/#defn_aggAvg)
    pub fn avg(self, distinct: bool) -> DFResult<Self> {
        self.context.apply_udaf(
            FunctionName::Builtin(BuiltinName::Avg),
            vec![self.expr],
            distinct,
        )
    }

    /// Creates a new aggregate expression that computes the average of the inner expression.
    ///
    /// If `distinct` is true, only distinct values are considered.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Count](https://www.w3.org/TR/sparql11-query/#defn_aggCount)
    pub fn count(self, distinct: bool) -> DFResult<Self> {
        self.context.apply_udaf(
            FunctionName::Builtin(BuiltinName::Count),
            vec![self.expr],
            distinct,
        )
    }

    /// Creates a new aggregate expression that computes the maximum of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Max](https://www.w3.org/TR/sparql11-query/#defn_aggMax)
    pub fn max(self) -> DFResult<Self> {
        self.context.apply_udaf(
            FunctionName::Builtin(BuiltinName::Max),
            vec![self.expr],
            false,
        )
    }

    /// Creates a new aggregate expression that computes the minimum of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Min](https://www.w3.org/TR/sparql11-query/#defn_aggMin)
    pub fn min(self) -> DFResult<Self> {
        self.context.apply_udaf(
            FunctionName::Builtin(BuiltinName::Min),
            vec![self.expr],
            false,
        )
    }

    /// Creates a new aggregate expression that returns any value of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Sample](https://www.w3.org/TR/sparql11-query/#defn_aggSample)
    #[allow(
        clippy::unnecessary_wraps,
        reason = "Consistent API, Maybe Sample becomes registerable"
    )]
    pub fn sample(self) -> DFResult<Self> {
        Ok(Self {
            expr: first_value(self.expr, Vec::new()),
            ..self
        })
    }

    /// Creates a new aggregate expression that computes the sum of the inner expression.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - Sum](https://www.w3.org/TR/sparql11-query/#defn_aggSum)
    pub fn sum(self, distinct: bool) -> DFResult<Self> {
        self.context.apply_udaf(
            FunctionName::Builtin(BuiltinName::Sum),
            vec![self.expr],
            distinct,
        )
    }

    /// Creates a new aggregate expression that computes the concatenation of the inner expression.
    ///
    /// The `separator` parameter can be used to use a custom separator for combining strings.
    ///
    /// If `distinct` is true, only distinct values are considered.
    ///
    /// # Relevant Resources
    /// - [SPARQL 1.1 - GroupConcat](https://www.w3.org/TR/sparql11-query/#defn_aggGroupConcat)
    pub fn group_concat(self, distinct: bool, separator: Option<&str>) -> DFResult<Self> {
        let typed_family_encoding = self.context.encodings().typed_family();

        let mut pt_builder = PlainTermArrayElementBuilder::new();
        let sep = separator.unwrap_or(" ");
        pt_builder.append_literal(LiteralRef::new_simple_literal(sep));

        let pt_array = pt_builder.finish();
        let tf_array = typed_family_encoding.cast_from_plain_term_array(&pt_array)?;
        let arg = tf_array.try_as_scalar(0)?;

        self.context.apply_udaf(
            FunctionName::Builtin(BuiltinName::GroupConcat),
            vec![self.expr, lit(arg.into_scalar_value())],
            distinct,
        )
    }

    //
    // Encodings
    //

    /// Returns the encoding of the expression.
    pub fn encoding(&self) -> EncodingName {
        self.encoding
    }

    /// Infers the encoding of `expr` from its data type.
    fn infer_encoding(
        context: &RdfFusionExprBuilderContext<'_>,
        expr: &Expr,
    ) -> DFResult<EncodingName> {
        let data_type = expr_data_type(expr, context.schema())?;
        context
            .encodings()
            .try_get_encoding_name(&data_type)
            .ok_or_else(|| {
                plan_datafusion_err!(
                    "Expression does not have a valid RDF term encoding. Data Type: {}, Expression: {}.",
                    data_type,
                    expr
                )
            })
    }

    /// Equivalent to calling [Self::with_any_encoding] with a `&[target_encoding]`.
    pub fn with_encoding(self, target_encoding: EncodingName) -> DFResult<Self> {
        self.with_any_encoding(&[target_encoding])
    }

    /// Ensures that the expression is one of the given `target_encodings`.
    ///
    /// Generally one of the following things happens:
    /// - The expression already in a target encoding and the builder itself is returns.
    /// - The expression is in another encoding and the builder tries to cast the expression to the
    ///   first encoding in `target_encodings`.
    /// - The expression is not an RDF term and an error is returned.
    pub fn with_any_encoding(self, target_encodings: &[EncodingName]) -> DFResult<Self> {
        let source_encoding = self.encoding;
        if target_encodings.contains(&source_encoding) {
            return Ok(self);
        }

        let (functions_to_apply, target_encoding) =
            Self::functions_for_encoding_change(source_encoding, target_encodings)?;

        if let Expr::Literal(scalar, metadata) = &self.expr {
            let converted = convert_scalar_encoding(
                self.context.encodings(),
                scalar,
                source_encoding,
                target_encoding,
            )?;
            return Ok(Self::new_with_encoding(
                self.context,
                Expr::Literal(converted, metadata.clone()),
                target_encoding,
            ));
        }

        let mut expr = self.expr;
        for function in functions_to_apply {
            let udf = self.context.create_builtin_udf(function)?;
            expr = udf.call(vec![expr]);
        }

        Ok(Self::new_with_encoding(self.context, expr, target_encoding))
    }

    fn functions_for_encoding_change(
        source_encoding: EncodingName,
        target_encodings: &[EncodingName],
    ) -> DFResult<(Vec<BuiltinName>, EncodingName)> {
        if source_encoding == EncodingName::ObjectId {
            return plan_err!("The decoding of object ids should be planned separately.");
        }

        for target_encoding in target_encodings
            .iter()
            .filter(|e| **e != EncodingName::ObjectId)
        {
            let functions_to_apply = match (source_encoding, target_encoding) {
                (
                    EncodingName::TypedFamily | EncodingName::String,
                    EncodingName::PlainTerm,
                ) => {
                    vec![BuiltinName::WithPlainTermEncoding]
                }
                (EncodingName::PlainTerm, EncodingName::TypedFamily) => {
                    vec![BuiltinName::WithTypedFamilyEncoding]
                }
                (EncodingName::String, EncodingName::TypedFamily) => vec![
                    BuiltinName::WithPlainTermEncoding,
                    BuiltinName::WithTypedFamilyEncoding,
                ],
                (EncodingName::PlainTerm, EncodingName::String) => {
                    vec![BuiltinName::WithStringEncoding]
                }
                (EncodingName::TypedFamily, EncodingName::String) => vec![
                    BuiltinName::WithPlainTermEncoding,
                    BuiltinName::WithStringEncoding,
                ],
                _ => continue,
            };
            return Ok((functions_to_apply, *target_encoding));
        }

        plan_err!(
            "Transformation from '{source_encoding:?}' to '{target_encodings:?}' is not supported."
        )
    }

    /// Applies a built-in or user-defined SPARQL aggregate function to a list of arguments.
    pub fn apply_udaf(
        &self,
        name: FunctionName,
        args: Vec<Expr>,
        distinct: bool,
    ) -> DFResult<Self> {
        self.context.apply_udaf(name, args, distinct)
    }

    //
    // Built-Ins
    //

    /// Applies a built-in function to the current expression.
    fn apply_builtin(self, name: BuiltinName, further_args: Vec<Expr>) -> DFResult<Self> {
        self.apply_builtin_with_args(name, further_args)
    }

    /// Applies a built-in function with additional arguments to the current expression.
    fn apply_builtin_with_args(
        self,
        name: BuiltinName,
        further_args: Vec<Expr>,
    ) -> DFResult<Self> {
        let mut encodings = Vec::with_capacity(1 + further_args.len());
        encodings.push(self.encoding);
        for arg in &further_args {
            encodings.push(Self::infer_encoding(&self.context, arg)?);
        }

        let mut args = Vec::with_capacity(1 + further_args.len());
        args.push(self.expr);
        args.extend(further_args);
        self.context
            .apply_builtin_with_known_encodings(name, args, encodings)
    }

    //
    // Building
    //

    /// Returns the expression that has been build and checks whether it evaluates to an RDF term.
    pub fn build(self) -> DFResult<Expr> {
        // The encoding has been checked when creating the builder.
        Ok(self.build_any())
    }

    /// Returns the expression that has been build without any validation.
    pub fn build_any(self) -> Expr {
        self.expr
    }

    /// Builds an expression that checks for SPARQL `sameTerm` equality.
    ///
    /// This is a terminating builder function as it no longer produces an RDF term as output.
    pub fn build_same_term(self, rhs: Expr) -> DFResult<Expr> {
        let rhs = self.context.try_create_builder(rhs)?;
        let encodings = [self.encoding, rhs.encoding];

        // The typed families are not supported. They represent errors and unbound values as a value
        // that is not null for DataFusion.
        let supported_encodings = &[
            EncodingName::PlainTerm,
            EncodingName::String,
            EncodingName::ObjectId,
        ];
        let input_encoding =
            decide_input_encoding(supported_encodings.as_slice(), &encodings)?;

        let lhs = self.with_encoding(input_encoding)?.build()?;
        let rhs = rhs.with_encoding(input_encoding)?.build()?;

        Ok(lhs.eq(rhs))
    }

    /// Builds an expression that computes the effective boolean value of the inner expression.
    ///
    /// Unwraps `BOOLEAN_AS_TERM(x)` directly to `x` to avoid an unnecessary round-trip.
    ///
    /// This is a terminating builder function as it no longer produces an RDF term as output.
    pub fn build_effective_boolean_value(self) -> DFResult<Expr> {
        let expr = match self.expr {
            Expr::ScalarFunction(mut sf)
                if sf.func.name().eq_ignore_ascii_case("BOOLEAN_AS_TERM")
                    && sf.args.len() == 1 =>
            {
                return Ok(sf.args.swap_remove(0));
            }
            other => other,
        };
        let builder = Self::new_with_encoding(self.context, expr, self.encoding);
        let udf = builder
            .context
            .create_builtin_udf(BuiltinName::EffectiveBooleanValue)?;
        let arg = builder.with_encoding(EncodingName::TypedFamily)?.build()?;
        Ok(udf.call(vec![arg]))
    }

    /// Builds an expression that checks if two terms are compatible for a join.
    ///
    /// Emits `=` directly when both arguments are known to be non-nullable.
    ///
    /// This is a terminating builder function as it no longer produces an RDF term as output.
    pub fn build_is_compatible(self, rhs: Expr) -> DFResult<Expr> {
        let rhs_encoding = Self::infer_encoding(&self.context, &rhs)?;
        let (udf, mut args, _) = self.context.prepare_udf_call(
            &FunctionName::Builtin(BuiltinName::IsCompatible),
            vec![self.expr, rhs],
            vec![self.encoding, rhs_encoding],
        )?;
        let schema = self.context.schema();
        let lhs_nullable = expr_data_type_and_nullable(&args[0], schema)?.1;
        let rhs_nullable = expr_data_type_and_nullable(&args[1], schema)?.1;
        if !lhs_nullable && !rhs_nullable {
            let rhs = args.pop().expect("two args");
            let lhs = args.pop().expect("two args");
            return Ok(lhs.eq(rhs));
        }
        Ok(udf.call(args))
    }

    /// Builds an expression that checks for `sameTerm` equality with a scalar value.
    ///
    /// This is a terminating builder function as it no longer produces an RDF term as output.
    pub fn build_same_term_scalar(self, scalar: TermRef<'_>) -> DFResult<Expr> {
        let encoding_name = self.encoding;
        let literal = match encoding_name {
            EncodingName::PlainTerm => PLAIN_TERM_ENCODING
                .encode_term(Ok(scalar))?
                .into_scalar_value(),
            EncodingName::TypedFamily => {
                let typed_family_encoding = self.context.encodings().typed_family();
                let mut pt_builder = PlainTermArrayElementBuilder::new();
                pt_builder.append_term(scalar);
                let pt_array = pt_builder.finish();
                let tf_array =
                    typed_family_encoding.cast_from_plain_term_array(&pt_array)?;
                let arg = tf_array.try_as_scalar(0)?;
                arg.into_scalar_value()
            }
            EncodingName::ObjectId => {
                plan_err!("Object id columns not supported in build_same_term_scalar.")?
            }
            EncodingName::String => {
                let turtle = scalar.to_string(); // This should ideally be proper Turtle
                ScalarValue::Utf8(Some(turtle))
            }
        };
        self.build_same_term(lit(literal))
    }

    /// Builds an expression that returns a byte array that can be used to sort on the inner
    /// expression.
    pub fn build_as_sortable_bytes(self) -> DFResult<Expr> {
        let typed_family = self.with_encoding(EncodingName::TypedFamily)?;
        let udf = typed_family
            .context
            .rdf_fusion_context()
            .functions()
            .udf(&FunctionName::Builtin(BuiltinName::AsSortableBytes))?;
        Ok(udf.call(vec![typed_family.expr]))
    }
}

/// Converts a constant `scalar` from `source_encoding` directly into `target_encoding`,
/// avoiding an `ENC_TF(...)` / `ENC_PT(...)` / `ENC_STR(...)` wrapper that DataFusion's
/// `SimplifyExpressions` rule would otherwise have to constant-fold later.
fn convert_scalar_encoding(
    encodings: &RdfFusionEncodings,
    scalar: &ScalarValue,
    source_encoding: EncodingName,
    target_encoding: EncodingName,
) -> DFResult<ScalarValue> {
    let to_plain_term = |sv: &ScalarValue, from: EncodingName| -> DFResult<ScalarValue> {
        match from {
            EncodingName::PlainTerm => Ok(sv.clone()),
            EncodingName::TypedFamily => {
                let tf_scalar = encodings.typed_family().try_new_scalar(sv.clone())?;
                tf_scalar.as_plain_term_scalar()
            }
            EncodingName::String => {
                let str_scalar =
                    encodings.string_encoding().try_new_scalar(sv.clone())?;
                let pt_array = str_scalar.to_array(1)?.as_plain_term_array()?;
                ScalarValue::try_from_array(pt_array.inner(), 0)
            }
            EncodingName::ObjectId => {
                plan_err!("Cannot convert constant scalar from ObjectId encoding")
            }
        }
    };

    let pt_scalar = to_plain_term(scalar, source_encoding)?;
    match target_encoding {
        EncodingName::PlainTerm => Ok(pt_scalar),
        EncodingName::TypedFamily => {
            let pt_scalar = encodings.plain_term().try_new_scalar(pt_scalar)?;
            let pt_array = pt_scalar.to_array(1)?;
            let tf_array = encodings
                .typed_family()
                .cast_from_plain_term_array(&pt_array)?;
            ScalarValue::try_from_array(tf_array.inner(), 0)
        }
        EncodingName::String => {
            let pt_scalar = encodings.plain_term().try_new_scalar(pt_scalar)?;
            let pt_array = pt_scalar.to_array(1)?;
            let str_array =
                with_string_encoding_from_plain_term(&EncodingDatum::Array(pt_array))?;
            ScalarValue::try_from_array(&str_array.into_array_ref(), 0)
        }
        EncodingName::ObjectId => {
            plan_err!("Cannot convert constant scalar to ObjectId encoding")
        }
    }
}
