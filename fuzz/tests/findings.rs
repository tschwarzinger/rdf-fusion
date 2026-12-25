//! Replays the findings in `tests/findings`.
//!
//! Prefer a test case in the test suite. This is for findings that require the fuzzer (e.g., damaged
//! storage files).

use rdf_fusion_fuzz::extension::Extensions;
use rdf_fusion_fuzz::runner::{Finding, Runner};
use std::path::Path;

#[test]
fn findings_are_fixed() {
    let runner = Runner::new(Extensions::default()).expect("Can create a runner");
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/findings");
    let mut failures = Vec::new();
    for entry in dir.read_dir().expect("The directory exists") {
        let path = entry.expect("Can read the directory").path();
        let file = std::fs::File::open(&path).expect("Can open the finding");
        let finding: Finding =
            serde_json::from_reader(file).expect("The file contains a finding");
        if let Some(failure) = runner.run(&finding.case) {
            failures.push(format!("{}: {failure}", path.display()));
        }
    }
    drop(runner);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}
