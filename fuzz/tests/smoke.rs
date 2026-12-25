//! A short run of the fuzzer with fixed seeds.

use rdf_fusion_fuzz::case::Target;
use rdf_fusion_fuzz::extension::Extensions;
use rdf_fusion_fuzz::minimize::MinimizeOptions;
use rdf_fusion_fuzz::rng::case_seed;
use rdf_fusion_fuzz::runner::Runner;
use std::time::Duration;

#[test]
fn smoke_run_has_no_findings() {
    let runner = Runner::new(Extensions::default()).expect("Can create a runner");
    let options = MinimizeOptions {
        max_attempts: 200,
        max_duration: Duration::from_secs(20),
    };
    let mut findings = Vec::new();
    for (target, cases) in [
        (Target::Parser, 200),
        (Target::Query, 40),
        (Target::Metamorphic, 20),
        (Target::Update, 6),
        (Target::Rdf, 40),
        (Target::Http, 30),
        (Target::Corruption, 6),
    ] {
        for i in 0..cases {
            let finding = runner.fuzz(target, case_seed(0, i), options, |_| {});
            findings.extend(finding.filter(|finding| finding.known_issue.is_none()));
        }
    }
    drop(runner);
    let findings = findings.iter().map(ToString::to_string).collect::<Vec<_>>();
    assert!(findings.is_empty(), "{}", findings.join("\n\n"));
}
