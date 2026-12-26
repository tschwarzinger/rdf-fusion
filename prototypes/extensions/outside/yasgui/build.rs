//! Checks that the web application has been downloaded.

fn main() {
    let build = "node_modules/@zazuko/yasgui/build";
    println!("cargo:rerun-if-changed={build}");
    assert!(
        std::path::Path::new(build).exists(),
        "YASGUI is missing. Run `npm ci` in {}.",
        env!("CARGO_MANIFEST_DIR")
    );
}
