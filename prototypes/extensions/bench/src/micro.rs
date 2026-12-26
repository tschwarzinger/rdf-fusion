//! The cost of single calls.

use crate::{Mode, add, build, median};
use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::common::instant::Instant;
use datafusion::config::ConfigNonZeroUsize;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF};
use datafusion::physical_expr::expressions::{
    Column, DynamicFilterPhysicalExpr, InListExpr,
};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr, execute_stream};
use futures::StreamExt;
use rdf_fusion::common::RdfFormat;
use rdf_fusion_common::ActiveGraph;
use rdf_fusion_encoding::EncodingArray;
use rdf_fusion_encoding::plain_term::PlainTermArrayElementBuilder;
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_sdk::extension::ImportOptions;
use rdf_fusion_ext_sdk::filter::{
    FfiFilterSnapshot, FfiLiveFilter, FilterFormat, LiveFilter,
};
use rdf_fusion_ext_sdk::functions::CallMode;
use rdf_fusion_ext_sdk::storage::ScanTransport;
use rdf_fusion_storage::rdf_files::RdfFileScanOptions;
use std::fmt::Write;
use std::hint::black_box;
use std::sync::Arc;

const BATCH_SIZES: [usize; 6] = [1, 8, 64, 512, 2048, 8192];

/// Returns the median of multiple samples in nanoseconds per call.
fn measure(mut f: impl FnMut()) -> f64 {
    let started = Instant::now();
    f();
    let once = started.elapsed().as_nanos().max(1);
    // Each sample takes at least 3 ms.
    let calls = (3_000_000 / once).clamp(1, 100_000) as usize;
    let mut samples = (0..15)
        .map(|_| {
            let started = Instant::now();
            for _ in 0..calls {
                f();
            }
            started.elapsed().as_nanos() as f64 / calls as f64
        })
        .collect::<Vec<_>>();
    median(&mut samples).0
}

fn function(engine: &Engine, name: &str) -> Arc<ScalarUDF> {
    let name = rdf_fusion_ext_usecases::functions::function_name(name);
    let udfs = engine.store().context().functions().udfs();
    let udf = udfs.into_iter().find(|udf| udf.name() == name);
    udf.expect("The function is registered")
}

pub async fn functions() -> anyhow::Result<()> {
    let variants = [
        ("compiled in", Mode::Static, CallMode::Kernel),
        ("ForeignScalarUDF", Mode::Dynamic, CallMode::DataFusionFfi),
        ("bound kernel", Mode::Dynamic, CallMode::Kernel),
    ];
    let mut engines = Vec::new();
    for (name, mode, call_mode) in variants {
        let builder = EngineBuilder::new()?.with_import_options(ImportOptions {
            call_mode,
            ..ImportOptions::default()
        });
        engines.push((name, build(add(builder, mode, "functions")).await?));
    }

    println!(
        "| Function | Batch size | Variant | ns per call | ns per row | Overhead per call |"
    );
    println!("| --- | --: | --- | --: | --: | --: |");
    for (name, scalar) in [
        ("identity", false),
        ("similarity", true),
        ("distance", false),
    ] {
        for size in BATCH_SIZES {
            let mut baseline = None;
            for (variant, engine) in &engines {
                let encodings = engine.store().context().encodings();
                let mut terms = PlainTermArrayElementBuilder::with_capacity(size);
                for row in 0..size {
                    let literal = match name {
                        "distance" => rdf_fusion_common::Literal::new_typed_literal(
                            format!("POINT({row} {})", row % 7),
                            rdf_fusion_common::NamedNode::new_unchecked(
                                "http://www.opengis.net/ont/geosparql#wktLiteral",
                            ),
                        ),
                        _ => rdf_fusion_common::Literal::new_simple_literal(format!(
                            "some product name {row}"
                        )),
                    };
                    terms.append_term(literal.as_ref().into());
                }
                let encoding = encodings.typed_family();
                let terms = encoding.cast_from_plain_term_array(&terms.finish())?;
                let array = terms.into_array_ref();
                let field = Arc::new(Field::new("arg", array.data_type().clone(), true));
                let mut args = vec![ColumnarValue::Array(Arc::clone(&array))];
                if name != "identity" {
                    args.push(match scalar {
                        true => {
                            ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
                        }
                        false => ColumnarValue::Array(array),
                    });
                }
                let udf = function(engine, name);
                let state = engine.store().context().session_context().state();
                let config = Arc::clone(state.config().options());
                let arg_fields = vec![Arc::clone(&field); args.len()];
                let time = measure(|| {
                    let args = ScalarFunctionArgs {
                        args: args.clone(),
                        arg_fields: arg_fields.clone(),
                        number_rows: size,
                        return_field: Arc::clone(&field),
                        config_options: Arc::clone(&config),
                    };
                    black_box(udf.invoke_with_args(args).expect("Is valid"));
                });
                let baseline = *baseline.get_or_insert(time);
                println!(
                    "| {name} | {size} | {variant} | {time:.0} | {:.1} | {:+.0} ns ({:+.0}%) |",
                    time / size as f64,
                    time - baseline,
                    (time / baseline - 1.0) * 100.0
                );
            }
        }
    }
    Ok(())
}

pub async fn streams() -> anyhow::Result<()> {
    const ROWS: usize = 100_000;
    let mut data = String::new();
    for row in 0..ROWS {
        writeln!(
            data,
            "<http://example.org/s{row}> <http://example.org/p> \"value {row}\" ."
        )?;
    }
    let variants = [
        ("compiled in", Mode::Static, ScanTransport::default()),
        (
            "FFI_ExecutionPlan",
            Mode::Dynamic,
            ScanTransport::DataFusionFfi,
        ),
        ("wrapper", Mode::Dynamic, ScanTransport::default()),
    ];
    println!(
        "| Rows | Batch size | Variant | Batches | Total [us] | Overhead per batch |"
    );
    println!("| --: | --: | --- | --: | --: | --: |");
    for (rows, size) in [(0, 8192), (1, 8192)]
        .into_iter()
        .chain(BATCH_SIZES.map(|size| (ROWS, size)))
    {
        if size == 1 {
            // Too slow for this number of rows. The result for eight rows is representative.
            continue;
        }
        let mut baseline = None;
        for (name, mode, transport) in variants {
            let mut builder = EngineBuilder::new()?.with_import_options(ImportOptions {
                transport,
                ..ImportOptions::default()
            });
            builder.config_mut().options_mut().execution.batch_size =
                ConfigNonZeroUsize::try_new(size)?;
            builder
                .config_mut()
                .options_mut()
                .execution
                .target_partitions = 1;
            let builder =
                add(builder, mode, "storage").with_extension_storage("memory", "");
            let engine = build(builder).await?;
            let options = RdfFileScanOptions::with_format(RdfFormat::NTriples);
            let content = data.lines().take(rows).collect::<Vec<_>>().join("\n");
            let store = engine.store();
            store
                .load_from_reader(std::io::Cursor::new(content), options)
                .await?;
            let context = store.context();
            let snapshot = context.storage().snapshot().await?;
            let state = context.session_context().state();
            let node = rdf_fusion::logical::quad_pattern::QuadPatternNode::new_all_quads(
                context.storage().encoding(),
                ActiveGraph::DefaultGraph,
            );
            let mut samples = Vec::new();
            let mut batches = 0;
            for _ in 0..30 {
                let plan = snapshot
                    .scan_quad_pattern(node.quad_pattern(), None, &state)
                    .await?;
                let started = Instant::now();
                batches = drain(plan, state.task_ctx()).await?;
                samples.push(started.elapsed().as_secs_f64() * 1e6);
            }
            let (time, _) = median(&mut samples);
            let baseline = *baseline.get_or_insert(time);
            println!(
                "| {rows} | {size} | {name} | {batches} | {time:.0} | {:+.2} us |",
                (time - baseline) / batches.max(1) as f64
            );
        }
    }
    Ok(())
}

async fn drain(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> anyhow::Result<usize> {
    let mut stream = execute_stream(plan, context)?;
    let mut batches = 0;
    while let Some(batch) = stream.next().await {
        black_box(batch?);
        batches += 1;
    }
    Ok(batches)
}

/// Both formats include the conversion in the extension.
pub fn filters() -> anyhow::Result<()> {
    println!("| Values | Type | Format | Size [kB] | Export [us] | Import [us] |");
    println!("| --: | --- | --- | --: | --: | --: |");
    let mut check = 0.0;
    for size in [1_i32, 10, 150, 1_000, 10_000, 100_000] {
        for (name, values) in [
            (
                "utf8",
                Arc::new(StringArray::from_iter_values((0..size).map(|value| {
                    format!("<http://example.org/instances/Product{value}>")
                }))) as ArrayRef,
            ),
            (
                "int32",
                Arc::new(arrow::array::Int32Array::from_iter_values(0..size)),
            ),
        ] {
            let data_type: DataType = values.data_type().clone();
            let field = Field::new("x", data_type, true);
            let schema = Arc::new(Schema::new(vec![field]));
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("x", 0));
            let list = InListExpr::try_new_from_array(
                Arc::clone(&column),
                values,
                false,
                &schema,
            )?;
            let filter: Arc<dyn PhysicalExpr> =
                Arc::new(DynamicFilterPhysicalExpr::new(vec![column], Arc::new(list)));
            for format in [FilterFormat::Protobuf, FilterFormat::Columns] {
                let export =
                    || FfiFilterSnapshot::try_new(&filter, format).expect("Is supported");
                let bytes = match export() {
                    FfiFilterSnapshot::Protobuf(bytes) => bytes.len(),
                    columns => {
                        columns.into_columns()?.map_or(0, |filters| filters.size())
                    }
                };
                let export_time = measure(|| drop(black_box(export())));
                let both = measure(|| {
                    drop(black_box(export().into_expr(&schema).expect("Is valid")));
                });
                println!(
                    "| {size} | {name} | {format:?} | {:.1} | {:.1} | {:.1} |",
                    bytes as f64 / 1e3,
                    export_time / 1e3,
                    (both - export_time) / 1e3
                );
            }
            if size == 1 {
                let live = LiveFilter::new(filter, FilterFormat::Columns);
                let live = FfiLiveFilter::new(Arc::new(live));
                check = measure(|| {
                    black_box(unsafe { (live.generation)(&live) });
                });
            }
        }
    }
    println!("\nChecking whether a filter has changed takes {check:.0} ns.");
    Ok(())
}

pub async fn load() -> anyhow::Result<()> {
    println!(
        "| Extension | Variant | First engine [ms] | Further engines [ms] | Library [MB] |"
    );
    println!("| --- | --- | --: | --: | --: |");
    build(EngineBuilder::new()?).await?;
    let names = ["none", "functions", "indexes", "storage", "planning"];
    for name in names {
        for mode in [Mode::Static, Mode::Dynamic] {
            let mut samples = Vec::new();
            for _ in 0..21 {
                let started = Instant::now();
                let mut builder = EngineBuilder::new()?;
                if name != "none" {
                    builder = add(builder, mode, name);
                }
                black_box(build(builder).await?);
                samples.push(started.elapsed().as_secs_f64() * 1000.0);
            }
            let first = samples.remove(0);
            let size = match (name, mode) {
                ("none", _) | (_, Mode::Static) => 0.0,
                _ => std::fs::metadata(crate::library(name))?.len() as f64 / 1e6,
            };
            let (further, _) = median(&mut samples);
            println!("| {name} | {mode:?} | {first:.1} | {further:.2} | {size:.0} |");
        }
    }
    Ok(())
}
