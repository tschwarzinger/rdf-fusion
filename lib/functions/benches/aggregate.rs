//! Benchmarks aggregates without `GROUP BY`.

use criterion::{Criterion, criterion_group, criterion_main};
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::logical_expr::AggregateUDF;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::col;
use rdf_fusion_common::{Literal, TermRef};
use rdf_fusion_encoding::plain_term::{
    PLAIN_TERM_ENCODING, PlainTermArrayElementBuilder,
};
use rdf_fusion_encoding::string::STRING_ENCODING;
use rdf_fusion_encoding::typed_family::TypedFamilyEncoding;
use rdf_fusion_encoding::{EncodingArray, RdfFusionEncodings};
use rdf_fusion_functions::aggregates::{
    max_typed_family, min_typed_family, sparql_avg, sparql_sum,
};
use std::hint::black_box;
use std::sync::Arc;

const NUM_BATCHES: i64 = 16;
const BATCH_SIZE: i64 = 8192;

fn bench_all(c: &mut Criterion) {
    let encodings = RdfFusionEncodings::new(
        Arc::clone(&PLAIN_TERM_ENCODING),
        Arc::new(TypedFamilyEncoding::default()),
        None,
        Arc::clone(&STRING_ENCODING),
    );
    let integer = |i: i64| Literal::from(i);
    let double = |i: i64| Literal::from(i as f64);
    let mixed_numerics = |i: i64| if i % 2 == 0 { integer(i) } else { double(i) };
    let string = |i: i64| Literal::new_simple_literal(format!("String number {i}"));
    let mixed = |i: i64| if i % 2 == 0 { integer(i) } else { string(i) };

    for (input, is_numeric, literal) in [
        ("Integers", true, &integer as &dyn Fn(i64) -> Literal),
        ("Doubles", true, &double),
        ("MixedNumerics", true, &mixed_numerics),
        ("Strings", false, &string),
        ("Mixed", false, &mixed),
    ] {
        // The values are ascending. Thus, every batch has a new maximum, but not a new minimum.
        let batches = (0..NUM_BATCHES)
            .map(|batch| {
                let values = (0..BATCH_SIZE).map(|row| batch * BATCH_SIZE + row);
                create_batch(&encodings, values.map(literal))
            })
            .collect::<Vec<_>>();
        let encoding = encodings.typed_family();
        bench_ungrouped(c, input, min_typed_family(Arc::clone(encoding)), &batches);
        bench_ungrouped(c, input, max_typed_family(Arc::clone(encoding)), &batches);
        if is_numeric {
            bench_ungrouped(c, input, sparql_sum(Arc::clone(encoding)), &batches);
            bench_ungrouped(c, input, sparql_avg(Arc::clone(encoding)), &batches);
        }
    }
}

fn create_batch(
    encodings: &RdfFusionEncodings,
    literals: impl Iterator<Item = Literal>,
) -> ArrayRef {
    let mut builder = PlainTermArrayElementBuilder::with_capacity(BATCH_SIZE as usize);
    for literal in literals {
        builder.append_term(TermRef::from(&literal));
    }
    encodings
        .typed_family()
        .cast_from_plain_term_array(&builder.finish())
        .unwrap()
        .into_array_ref()
}

fn bench_ungrouped(
    c: &mut Criterion,
    input: &str,
    udf: AggregateUDF,
    batches: &[ArrayRef],
) {
    let name = format!("{}/{input}", udf.name());
    let data_type = batches[0].data_type().clone();
    let schema = Arc::new(Schema::new(vec![Field::new("a", data_type, true)]));
    let aggregate =
        AggregateExprBuilder::new(Arc::new(udf), vec![col("a", &schema).unwrap()])
            .schema(schema)
            .alias("result")
            .build()
            .unwrap();

    c.bench_function(&name, |b| {
        b.iter(|| {
            let mut accumulator = aggregate.create_accumulator().unwrap();
            for batch in batches {
                accumulator
                    .update_batch(std::slice::from_ref(black_box(batch)))
                    .unwrap();
            }
            accumulator.evaluate().unwrap()
        });
    });
}

criterion_group!(benches, bench_all);
criterion_main!(benches);
