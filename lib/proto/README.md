RDF Fusion Proto
======

[RDF Fusion][rdf-fusion] is an extensible query execution framework, written in Rust, that is based
on [Apache DataFusion][df].

This crate is a submodule of RDF Fusion that serializes logical and physical plans to protobuf. It builds on
[`datafusion-proto`][df-proto].

Most projects should use the [`rdf-fusion`] crate directly, which re-exports this module. If you are already using the
[`rdf-fusion`] crate, there is no reason to use this crate directly in your project as well.

[df]: https://crates.io/crates/datafusion

[df-proto]: https://crates.io/crates/datafusion-proto

[rdf-fusion]: https://crates.io/crates/rdf-fusion

[`rdf-fusion`]: https://crates.io/crates/rdf-fusion
