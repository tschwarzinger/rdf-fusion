//! Records panics.

use std::backtrace::Backtrace;
use std::sync::{Arc, Mutex, PoisonError};

/// The functions in which RDF Fusion catches the panics of its dependencies.
const CAUGHT_IN: &[&str] = &[
    "fetch_metadata",
    "validate_footer",
    "stream::catch_unwind::CatchUnwind",
    "future::future::catch_unwind",
];

/// Records the panics of all threads.
///
/// DataFusion runs parts of a query in separate tasks and turns their panics into errors. Hence,
/// catching panics is not sufficient.
#[derive(Debug, Clone, Default)]
pub struct PanicRecorder {
    first: Arc<Mutex<Option<String>>>,
    /// The last panic that should have been caught by RDF Fusion.
    caught: Arc<Mutex<Option<String>>>,
}

impl PanicRecorder {
    /// Installs a panic hook that records panics instead of printing them.
    pub fn install() -> Self {
        let recorder = Self::default();
        let first = Arc::clone(&recorder.first);
        let caught = Arc::clone(&recorder.caught);
        std::panic::set_hook(Box::new(move |info| {
            let message = info
                .payload_as_str()
                .unwrap_or("panic without message")
                .replace('\n', " ");
            let location = info.location().map(ToString::to_string).unwrap_or_default();
            // Panics in the standard library (e.g., `unwrap`) already have the location of the
            // caller. For dependencies, the frames of RDF Fusion are more helpful.
            let backtrace = Backtrace::force_capture().to_string();
            if std::env::var_os("RUST_BACKTRACE").is_some() {
                eprintln!("{message}\n{backtrace}");
            }
            // The fuzzer also catches panics. Its frames do not tell anything about the engine.
            let backtrace = backtrace
                .lines()
                .take_while(|line| !line.contains("rdf_fusion_fuzz::"))
                .collect::<Vec<_>>()
                .join("\n");
            // Catches the panics of the parquet crate for corrupt files.
            if CAUGHT_IN
                .iter()
                .any(|function| backtrace.contains(function))
            {
                *caught.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(format!("{message} (at {location})"));
                return;
            }
            let frames = backtrace
                .lines()
                .map(str::trim)
                .filter(|line| {
                    line.contains("rdf_fusion") && !line.contains("rdf_fusion_fuzz")
                })
                .take(6)
                .collect::<Vec<_>>()
                .join("\n");
            // The innermost frame of an engine tells which one panicked.
            let innermost = backtrace
                .lines()
                .filter(|line| !line.contains("rdf_fusion_fuzz"))
                .find(|line| line.contains("spareval::") || line.contains("rdf_fusion"));
            let is_oxigraph = innermost.is_some_and(|line| line.contains("spareval::"));
            let origin = if is_oxigraph { " in Oxigraph" } else { "" };
            first
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(format!("{message} (at {location}{origin})\n{frames}"));
        }));
        recorder
    }

    /// Returns and clears the last panic that should have been caught by RDF Fusion.
    pub fn take_caught(&self) -> Option<String> {
        self.caught
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    /// Returns and clears the first recorded panic.
    pub fn take(&self) -> Option<String> {
        self.first
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}
