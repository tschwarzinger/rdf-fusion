//! Records the compiler version and the target, which are part of the manifest of an extension.
#![allow(clippy::disallowed_methods, reason = "There is no async runtime")]

use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_owned());
    let version = Command::new(rustc)
        .arg("--version")
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=RF_RUSTC_VERSION={}", version.trim());
    // The SDK of a real release has the same version as RDF Fusion.
    println!("cargo:rerun-if-changed=../../../Cargo.toml");
    let manifest = std::fs::read_to_string("../../../Cargo.toml").unwrap_or_default();
    let version = manifest
        .lines()
        .find_map(|line| line.strip_prefix("version = "))
        .unwrap_or("unknown")
        .trim_matches('"');
    println!("cargo:rustc-env=RF_RDF_FUSION_VERSION={version}");
    let target = std::env::var("TARGET").unwrap_or_else(|_| "unknown".to_owned());
    println!("cargo:rustc-env=RF_TARGET={target}");
}
