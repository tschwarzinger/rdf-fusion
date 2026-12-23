//! Schema-agnostic pruning for fully sorted Parquet tables.
//!
//! The core pruning types ([`SortedTablePruner`], [`SortedPruningConfig`], and
//! [`SortedRowSelection`]) operate on arbitrary Arrow schemas and Parquet files without assuming
//! any domain-specific layout. Callers (such as quad tables) supply a [`GlobalSortColumns`]
//! callback that identifies files guaranteed to be sorted as a whole.

mod cache;
mod config;
mod pruner;
mod selection;

pub use cache::{DEFAULT_MAX_EDGE_PAGE_CACHE_BYTES, EdgePageCache};
pub use config::SortedPruningConfig;
pub use pruner::{GlobalSortColumns, PrunedFile, SortedTablePruner};
pub use selection::{EdgePages, RowGroupEdges, SimpleFilter, SortedRowSelection};
