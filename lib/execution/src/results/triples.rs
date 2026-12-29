use crate::sparql::QueryEvaluationError;
use datafusion::arrow::array::{Array, ArrayRef, Int8Array, RecordBatch, StringArray};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::common::exec_err;
use datafusion::execution::SendableRecordBatchStream;
use futures::future::poll_fn;
use futures::stream::Fuse;
use futures::{Stream, StreamExt};
use rdf_fusion_common::quads::{COL_OBJECT, COL_PREDICATE, COL_SUBJECT};
use rdf_fusion_common::{
    BlankNodeRef, DFResult, Graph, LiteralRef, NamedNodeRef, NamedOrBlankNodeRef,
    TermRef, Triple, TripleRef,
};
use rdf_fusion_encoding::TermEncoding;
use rdf_fusion_encoding::plain_term::{
    PLAIN_TERM_ENCODING, PlainTermEncoding, PlainTermType,
};
use rdf_fusion_encoding::string::{STRING_ENCODING, StringEncoding};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

/// A stream over the triples that compose a graph solution.
///
/// The triples are created by the query plan, which is also responsible for removing duplicates.
///
/// Use [`QueryTripleStream::next_ref`] to iterate over [`TripleRef`]s borrowing directly from the
/// current Arrow [`RecordBatch`] without allocating owned [`Triple`]s. The [`Stream`]
/// implementation yields owned [`Triple`]s lazily one row at a time.
pub struct QueryTripleStream {
    /// The underlying record batches with the columns `subject`, `predicate`, and `object`.
    inner: Fuse<SendableRecordBatchStream>,
    /// The current batch of plain-term columns, decoded lazily row by row.
    current: Option<Box<TripleBatch>>,
    /// The next row index to read from `current`.
    next_row: usize,
}

impl QueryTripleStream {
    /// Creates a new [`QueryTripleStream`] from a stream with the columns `subject`, `predicate`,
    /// and `object` encoded as plain terms or strings.
    ///
    /// Rows that are not valid RDF triples (e.g., because the subject is a literal) are ignored.
    ///
    /// # Errors
    ///
    /// Returns an error if `inner` has unexpected columns or unsupported data types.
    pub fn try_new(inner: SendableRecordBatchStream) -> DFResult<Self> {
        let schema = inner.schema();
        let fields = schema.fields();
        let valid_names = fields.iter().map(|field| field.name().as_str()).eq([
            COL_SUBJECT,
            COL_PREDICATE,
            COL_OBJECT,
        ]);
        if !valid_names {
            return exec_err!("Unexpected schema for a stream of triples: {schema}");
        }

        for field in fields {
            let is_supported_datatype = &PlainTermEncoding::data_type()
                == field.data_type()
                || &StringEncoding::data_type() == field.data_type();
            if !is_supported_datatype {
                return exec_err!(
                    "Field '{}' has unsupported type '{}' for triple stream.",
                    field.name(),
                    field.data_type()
                );
            }
        }

        Ok(Self {
            inner: inner.fuse(),
            current: None,
            next_row: 0,
        })
    }

    /// Returns the next valid triple in the stream without allocating owned terms.
    ///
    /// The returned [`TripleRef`] borrows directly from the current Arrow batch held by this
    /// stream.
    pub async fn next_ref(
        &mut self,
    ) -> Option<Result<TripleRef<'_>, QueryEvaluationError>> {
        let row = match poll_fn(|cx| self.poll_next_row(cx)).await? {
            Ok(row) => row,
            Err(err) => return Some(Err(err)),
        };
        let batch = self
            .current
            .as_ref()
            .expect("current batch is populated by poll_next_row");
        Some(Ok(batch
            .get(row)
            .expect("row was validated by poll_next_row")))
    }

    /// Collects all remaining triples from the stream into an [`Graph`].
    pub async fn collect_as_graph(&mut self) -> Result<Graph, QueryEvaluationError> {
        let mut graph = Graph::new();
        while let Some(triple) = self.next_ref().await {
            graph.insert(triple?);
        }
        Ok(graph)
    }

    /// Advances `self.next_row` (fetching new batches as needed) to the next valid RDF triple row
    /// and returns its index in `self.current`.
    fn poll_next_row(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<usize, QueryEvaluationError>>> {
        loop {
            if let Some(batch) = &self.current {
                while self.next_row < batch.len {
                    let row = self.next_row;
                    self.next_row += 1;
                    if batch.is_valid_triple(row) {
                        return Poll::Ready(Some(Ok(row)));
                    }
                }
                self.current = None;
            }

            match ready!(self.inner.poll_next_unpin(cx)) {
                None => return Poll::Ready(None),
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    match TripleBatch::try_from_record_batch(&batch) {
                        Ok(triple_batch) => {
                            self.current = Some(Box::new(triple_batch));
                            self.next_row = 0;
                        }
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    }
                }
                Some(Err(err)) => return Poll::Ready(Some(Err(err.into()))),
            }
        }
    }
}

impl Stream for QueryTripleStream {
    type Item = Result<Triple, QueryEvaluationError>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        match ready!(self.poll_next_row(cx)) {
            None => Poll::Ready(None),
            Some(Err(err)) => Poll::Ready(Some(Err(err))),
            Some(Ok(row)) => {
                let triple = self
                    .current
                    .as_ref()
                    .expect("current batch is populated by poll_next_row")
                    .get(row)
                    .expect("row was validated by poll_next_row")
                    .into_owned();
                Poll::Ready(Some(Ok(triple)))
            }
        }
    }
}

/// Decoded plain-term columns for a single [`RecordBatch`] of `(subject, predicate, object)`.
struct TripleBatch {
    len: usize,
    subjects: PlainTermColumns,
    predicates: PlainTermColumns,
    objects: PlainTermColumns,
}

impl TripleBatch {
    fn try_from_record_batch(batch: &RecordBatch) -> Result<Self, QueryEvaluationError> {
        Ok(Self {
            len: batch.num_rows(),
            subjects: PlainTermColumns::try_from_array(batch.column(0))?,
            predicates: PlainTermColumns::try_from_array(batch.column(1))?,
            objects: PlainTermColumns::try_from_array(batch.column(2))?,
        })
    }

    #[inline]
    fn is_valid_triple(&self, idx: usize) -> bool {
        matches!(
            self.subjects.term_type(idx),
            Some(PlainTermType::NamedNode | PlainTermType::BlankNode)
        ) && self.predicates.term_type(idx) == Some(PlainTermType::NamedNode)
            && self.objects.is_valid(idx)
    }

    #[inline]
    fn get(&self, idx: usize) -> Option<TripleRef<'_>> {
        Some(TripleRef::new(
            self.subjects.get_subject(idx)?,
            self.predicates.get_predicate(idx)?,
            self.objects.get_object(idx)?,
        ))
    }
}

/// Child arrays of a [`PlainTermArray`](rdf_fusion_encoding::plain_term::PlainTermArray), cached
/// once per batch so individual rows can be decoded into [`TermRef`]s without downcasting or
/// allocating.
struct PlainTermColumns {
    nulls: Option<NullBuffer>,
    term_type: Int8Array,
    value: StringArray,
    data_type: StringArray,
    language_tag: StringArray,
}

impl PlainTermColumns {
    fn try_from_array(column: &ArrayRef) -> Result<Self, QueryEvaluationError> {
        let plain_term_array = if column.data_type() == &PlainTermEncoding::data_type() {
            PLAIN_TERM_ENCODING
                .try_new_array(Arc::clone(column))
                .map_err(|e| {
                    QueryEvaluationError::InternalError(format!(
                        "Failed to convert column to PlainTermEncoding: {e}"
                    ))
                })?
        } else {
            STRING_ENCODING
                .try_new_array(Arc::clone(column))
                .map_err(|e| {
                    QueryEvaluationError::InternalError(format!(
                        "Failed to convert column to StringEncoding: {e}"
                    ))
                })?
                .as_plain_term_array()
                .map_err(|e| {
                    QueryEvaluationError::InternalError(format!(
                        "Failed to convert string array to plain term array: {e}"
                    ))
                })?
        };
        let parts = plain_term_array.as_parts();
        Ok(Self {
            nulls: parts.struct_array.nulls().cloned(),
            term_type: parts.term_type.clone(),
            value: parts.value.clone(),
            data_type: parts.data_type.clone(),
            language_tag: parts.language_tag.clone(),
        })
    }

    #[inline]
    fn is_valid(&self, idx: usize) -> bool {
        self.nulls.as_ref().is_none_or(|nulls| nulls.is_valid(idx))
    }

    #[inline]
    fn term_type(&self, idx: usize) -> Option<PlainTermType> {
        self.is_valid(idx).then(|| {
            PlainTermType::try_from(self.term_type.value(idx)).expect(
                "Unexpected term type encoding. Should be ensured by the wrapping type.",
            )
        })
    }

    #[inline]
    fn get_subject(&self, idx: usize) -> Option<NamedOrBlankNodeRef<'_>> {
        match self.term_type(idx)? {
            PlainTermType::NamedNode => Some(NamedOrBlankNodeRef::NamedNode(
                NamedNodeRef::new_unchecked(self.value.value(idx)),
            )),
            PlainTermType::BlankNode => Some(NamedOrBlankNodeRef::BlankNode(
                BlankNodeRef::new_unchecked(self.value.value(idx)),
            )),
            PlainTermType::Literal => None,
        }
    }

    #[inline]
    fn get_predicate(&self, idx: usize) -> Option<NamedNodeRef<'_>> {
        match self.term_type(idx)? {
            PlainTermType::NamedNode => {
                Some(NamedNodeRef::new_unchecked(self.value.value(idx)))
            }
            PlainTermType::BlankNode | PlainTermType::Literal => None,
        }
    }

    #[inline]
    fn get_object(&self, idx: usize) -> Option<TermRef<'_>> {
        let term_type = self.term_type(idx)?;
        Some(match term_type {
            PlainTermType::NamedNode => {
                TermRef::NamedNode(NamedNodeRef::new_unchecked(self.value.value(idx)))
            }
            PlainTermType::BlankNode => {
                TermRef::BlankNode(BlankNodeRef::new_unchecked(self.value.value(idx)))
            }
            PlainTermType::Literal => {
                if self.language_tag.is_valid(idx) {
                    TermRef::Literal(LiteralRef::new_language_tagged_literal_unchecked(
                        self.value.value(idx),
                        self.language_tag.value(idx),
                    ))
                } else {
                    TermRef::Literal(LiteralRef::new_typed_literal(
                        self.value.value(idx),
                        NamedNodeRef::new_unchecked(self.data_type.value(idx)),
                    ))
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::stream;
    use rdf_fusion_common::vocab::xsd;
    use rdf_fusion_encoding::EncodingArray;
    use rdf_fusion_encoding::plain_term::PlainTermArrayElementBuilder;

    fn plain_term_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new(COL_SUBJECT, PlainTermEncoding::data_type(), true),
            Field::new(COL_PREDICATE, PlainTermEncoding::data_type(), true),
            Field::new(COL_OBJECT, PlainTermEncoding::data_type(), true),
        ]))
    }

    #[tokio::test]
    async fn next_ref_yields_valid_triples_and_filters_invalid() {
        let mut s = PlainTermArrayElementBuilder::new();
        let mut p = PlainTermArrayElementBuilder::new();
        let mut o = PlainTermArrayElementBuilder::new();

        // Row 0: valid IRI triple with language-tagged literal
        s.append_named_node(NamedNodeRef::new_unchecked("http://example.org/s"));
        p.append_named_node(NamedNodeRef::new_unchecked("http://example.org/p"));
        o.append_literal(LiteralRef::new_language_tagged_literal_unchecked(
            "hi", "en",
        ));

        // Row 1: invalid subject (literal) -> skipped
        s.append_literal(LiteralRef::new_simple_literal("bad"));
        p.append_named_node(NamedNodeRef::new_unchecked("http://example.org/p"));
        o.append_named_node(NamedNodeRef::new_unchecked("http://example.org/o"));

        // Row 2: invalid predicate (blank node) -> skipped
        s.append_named_node(NamedNodeRef::new_unchecked("http://example.org/s"));
        p.append_blank_node(BlankNodeRef::new_unchecked("b1"));
        o.append_named_node(NamedNodeRef::new_unchecked("http://example.org/o"));

        // Row 3: null object -> skipped
        s.append_named_node(NamedNodeRef::new_unchecked("http://example.org/s"));
        p.append_named_node(NamedNodeRef::new_unchecked("http://example.org/p"));
        o.append_null();

        // Row 4: valid blank-node subject with typed literal
        s.append_blank_node(BlankNodeRef::new_unchecked("b2"));
        p.append_named_node(NamedNodeRef::new_unchecked("http://example.org/p"));
        o.append_literal(LiteralRef::new_typed_literal("42", xsd::INTEGER));

        let schema = plain_term_schema();
        let empty = RecordBatch::new_empty(Arc::clone(&schema));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                s.finish().into_array_ref(),
                p.finish().into_array_ref(),
                o.finish().into_array_ref(),
            ],
        )
        .unwrap();

        let inner = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream::iter([Ok(empty), Ok(batch)]),
        ));
        let mut triples = QueryTripleStream::try_new(inner).unwrap();

        let mut rendered = Vec::new();
        while let Some(triple) = triples.next_ref().await {
            rendered.push(triple.unwrap().to_string());
        }
        assert_eq!(
            rendered,
            vec![
                "<http://example.org/s> <http://example.org/p> \"hi\"@en",
                "_:b2 <http://example.org/p> \"42\"^^<http://www.w3.org/2001/XMLSchema#integer>",
            ]
        );
    }

    #[tokio::test]
    async fn next_ref_supports_string_encoding() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(COL_SUBJECT, StringEncoding::data_type(), true),
            Field::new(COL_PREDICATE, StringEncoding::data_type(), true),
            Field::new(COL_OBJECT, StringEncoding::data_type(), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("<http://example.org/s>")])),
                Arc::new(StringArray::from(vec![Some("<http://example.org/p>")])),
                Arc::new(StringArray::from(vec![Some("\"hello\"")])),
            ],
        )
        .unwrap();

        let inner = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream::iter([Ok(batch)]),
        ));
        let mut triples = QueryTripleStream::try_new(inner).unwrap();
        let first = triples.next_ref().await.unwrap().unwrap().to_string();
        assert_eq!(
            first,
            "<http://example.org/s> <http://example.org/p> \"hello\""
        );
        assert!(triples.next_ref().await.is_none());
    }

    #[test]
    fn try_new_rejects_invalid_schema() {
        let bad_type_schema = Arc::new(Schema::new(vec![
            Field::new(COL_SUBJECT, DataType::Int32, true),
            Field::new(COL_PREDICATE, PlainTermEncoding::data_type(), true),
            Field::new(COL_OBJECT, PlainTermEncoding::data_type(), true),
        ]));
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            bad_type_schema,
            stream::empty(),
        ));
        assert!(QueryTripleStream::try_new(inner).is_err());
    }
}
