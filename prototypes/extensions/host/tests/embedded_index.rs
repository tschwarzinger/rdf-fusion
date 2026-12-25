//! An index in the metadata of Parquet files, compiled in and loaded at runtime.
//!
//! The directory is passed as an environment variable, so this file contains only one test.

mod common;

use common::{Mode, Setup, csv, write_parquet};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::physical_plan::displayable;
use rdf_fusion_ext_host::{Engine, EngineBuilder};
use rdf_fusion_ext_usecases::ngram;
use std::fmt::Write;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use url::Url;

const QUERY: &str = "SELECT ?x ?n { ?x <http://example.org/name> ?n
    FILTER(CONTAINS(?n, \"needle\")) }";

async fn engine(mode: Mode, url: &Url) -> Engine {
    let setup = Setup::new(mode, "ext_storage", |registrar, services| {
        rdf_fusion_ext_usecases::parquet_storage::register(registrar, services.clone())?;
        ngram::register(registrar, services)
    });
    let url = format!("{url}#string");
    setup
        .with(|b| b.with_extension_storage("parquet", &url))
        .build()
        .await
}

/// Checks the result, and which row groups are read in each mode.
async fn check(url: &Url, scan: &str) {
    for mode in Mode::ALL {
        let engine = engine(mode, url).await;
        let (_, plan) = engine.explain(QUERY).await.expect("Valid query");
        let plan = displayable(plan.as_ref()).indent(false).to_string();
        assert!(plan.contains(scan), "{scan} is missing in\n{plan}");
        // The bitmaps are only used for pruning.
        assert!(plan.contains("CONTAINS"), "{plan}");
        let result = csv(&engine, QUERY).await;
        assert_eq!(
            result.trim(),
            "x,n\nhttp://example.org/s4200,a needle",
            "{mode:?}"
        );
    }
}

fn parquet_file(directory: &Path) -> PathBuf {
    let mut files = std::fs::read_dir(directory)
        .expect("Exists")
        .map(|entry| entry.expect("Is readable").path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "parquet")
        });
    let file = files.next().expect("Has a file");
    assert_eq!(files.next(), None);
    file
}

/// Replaces a file of the dataset, whose description contains the size of the file.
///
/// Indexes must therefore be embedded before the files are committed. The same applies to Delta.
fn replace(file: &Path, write: impl FnOnce(&Path)) {
    let new = file.with_extension("tmp");
    write(&new);
    let size = |path| std::fs::metadata(path).expect("Exists").len().to_string();
    let (old_size, new_size) = (size(file), size(&new));
    let dataset = file
        .parent()
        .and_then(Path::parent)
        .expect("Is in a dataset");
    let description = dataset.join("dataset.ttl");
    let mut content = String::new();
    File::open(&description)
        .and_then(|mut file| file.read_to_string(&mut content))
        .expect("Is readable");
    assert_eq!(content.matches(&old_size).count(), 1, "{content}");
    let content = content.replace(&old_size, &new_size);
    std::fs::write(description, content).expect("Writable");
    std::fs::rename(new, file).expect("Writable");
}

#[tokio::test(flavor = "multi_thread")]
async fn trigram_index() {
    let mut data = String::new();
    for row in 0..5_000 {
        let name = if row == 4_200 {
            "a needle".to_owned()
        } else {
            format!("hay {row}")
        };
        writeln!(
            data,
            "<http://example.org/s{row}> <http://example.org/name> \"{name}\" ."
        )
        .expect("Is infallible");
    }
    let directory = tempfile::tempdir().expect("Writable");
    let url = Url::from_directory_path(directory.path()).expect("Is absolute");
    let mut builder = EngineBuilder::new().expect("Valid environment");
    let config = builder.config_mut().options_mut();
    config.execution.parquet.max_row_group_size = 1_000;
    config.execution.target_partitions = 1;
    write_parquet(builder, &data, &url, "string", &["GSPO"]).await;
    let table = std::fs::read_dir(directory.path())
        .expect("Exists")
        .map(|entry| entry.expect("Is readable").path())
        .find(|path| path.is_dir())
        .expect("Has a quad table");
    // SAFETY: This is the only test in this process, and no other thread reads the variables.
    unsafe { std::env::set_var(ngram::DIRECTORY_VARIABLE, &table) };
    let file = parquet_file(&table);

    // Without an index, all row groups are read.
    check(&url, "row_groups=5/5, files_without_index=1").await;

    replace(&file, |new| {
        ngram::write_index(&file, new).expect("Is valid")
    });
    check(&url, "row_groups=1/5, files_without_index=0").await;

    // Other readers ignore the index.
    let reader = File::open(&file).expect("Exists");
    let reader = ParquetRecordBatchReaderBuilder::try_new(reader).expect("Is valid");
    assert_eq!(reader.metadata().file_metadata().num_rows(), 5_000);
    let engine = EngineBuilder::new().expect("Valid environment");
    let engine = engine.with_static("storage", |registrar, services| {
        rdf_fusion_ext_usecases::parquet_storage::register(registrar, services)
    });
    let engine = engine.with_extension_storage("parquet", &format!("{url}#string"));
    let engine = engine
        .build()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(csv(&engine, QUERY).await.lines().count(), 2);

    // A compaction by a writer that does not know the index: the index is lost, but not wrong.
    let schema = reader.schema().clone();
    let batches = reader.build().expect("Is valid").collect::<Vec<_>>();
    replace(&file, |new| {
        let new = File::create(new).expect("Writable");
        let mut writer = ArrowWriter::try_new(new, schema, None).expect("Is valid");
        for batch in batches {
            writer.write(&batch.expect("Is valid")).expect("Is valid");
        }
        writer.close().expect("Is valid");
    });
    check(&url, "row_groups=1/1, files_without_index=1").await;

    // Indexes in other formats have another key.
    replace(&file, |new| {
        ngram::write_index(&file, new).expect("Is valid")
    });
    check(&url, "files_without_index=0").await;
    let mut content = tokio::fs::read(&file).await.expect("Exists");
    let key = b"example.trigram-index.v1";
    let position = content.windows(key.len()).rposition(|window| window == key);
    content[position.expect("Has a key") + key.len() - 1] = b'2';
    std::fs::write(&file, content).expect("Writable");
    check(&url, "files_without_index=1").await;
}
