//! Index tables that are derived from the quads, e.g., property tables or tables with parsed
//! geometries.
//!
//! An index consists of three parts. The interface does not depend on how the quads are stored:
//! - [`IndexMaintainer`] keeps the index up to date with the changes between two versions.
//! - [`BgpRule`] decides which patterns the index can answer.
//! - [`ScanSource`] answers them for a version of the quads, or refuses if the index is stale.

use crate::context::{Environment, FfiHostServices, ForeignHostServices};
use crate::data::{FfiOption, FfiStream};
use crate::ffi_object;
use crate::object::{FfiResult, export_future};
use crate::rules::{BgpRule, FfiBgpRule, ForeignBgpRule};
use crate::scan::{FfiScanSource, ForeignScanSource, ScanSource};
use crate::storage::FfiStorageEncoding;
use async_ffi::FfiFuture;
use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use rdf_fusion_common::DFResult;
use rdf_fusion_encoding::QuadStorageEncoding;
use stabby::string::String as SString;
use std::fmt::Debug;
use std::sync::Arc;

#[async_trait]
pub trait IndexMaintainer: Debug + Send + Sync {
    /// The version of the quads that the index reflects. `None` if it has never been built.
    fn version(&self) -> Option<u64>;

    /// Applies the changes between [`Self::version`] and `version`: first `removed`, then
    /// `inserted`.
    ///
    /// The changes may contain quads that did not change (e.g., quads that were already present), so
    /// the index must treat them as sets. The schema of a stream tells its encoding, which is either the
    /// one of the storage or the plain term encoding.
    /// Returns `false` if the index cannot apply the changes. The host then rebuilds it.
    async fn apply(
        &self,
        version: u64,
        removed: SendableRecordBatchStream,
        inserted: SendableRecordBatchStream,
    ) -> DFResult<bool>;

    /// Replaces the content of the index.
    async fn rebuild(
        &self,
        version: u64,
        quads: SendableRecordBatchStream,
    ) -> DFResult<()>;
}

#[derive(Clone, Debug)]
pub struct Index {
    pub maintainer: Arc<dyn IndexMaintainer>,
    pub source: Arc<dyn ScanSource>,
    pub rule: Arc<dyn BgpRule>,
}

#[async_trait]
pub trait IndexFactory: Send + Sync {
    /// The `config` is specific to the index, e.g., the predicates of a property table.
    async fn create(
        &self,
        environment: Environment,
        encoding: QuadStorageEncoding,
        config: &str,
    ) -> DFResult<Index>;
}

ffi_object! {
    FfiMaintainer for Arc<dyn IndexMaintainer> {
        fn version(this) -> FfiResult<FfiOption<u64>> {
            FfiResult::Ok(this.version().into())
        }
        fn apply(
            this,
            version: u64,
            removed: FfiStream,
            inserted: FfiStream,
        ) -> FfiFuture<FfiResult<bool>> {
            let this = Arc::clone(this);
            export_future(async move {
                this.apply(version, removed.import()?, inserted.import()?).await
            })
        }
        fn rebuild(this, version: u64, quads: FfiStream) -> FfiFuture<FfiResult<()>> {
            let this = Arc::clone(this);
            export_future(async move { this.rebuild(version, quads.import()?).await })
        }
    }
}

#[derive(Debug)]
struct ForeignMaintainer(FfiMaintainer);

#[async_trait]
impl IndexMaintainer for ForeignMaintainer {
    fn version(&self) -> Option<u64> {
        let version = unsafe { (self.0.version)(&self.0) };
        version.into_result().ok()?.into()
    }

    async fn apply(
        &self,
        version: u64,
        removed: SendableRecordBatchStream,
        inserted: SendableRecordBatchStream,
    ) -> DFResult<bool> {
        let removed = FfiStream::export(removed);
        let inserted = FfiStream::export(inserted);
        let future = unsafe { (self.0.apply)(&self.0, version, removed, inserted) };
        future.await.into_result()
    }

    async fn rebuild(
        &self,
        version: u64,
        quads: SendableRecordBatchStream,
    ) -> DFResult<()> {
        let quads = FfiStream::export(quads);
        let future = unsafe { (self.0.rebuild)(&self.0, version, quads) };
        future.await.into_result()
    }
}

#[repr(C)]
pub struct FfiIndex {
    maintainer: FfiMaintainer,
    source: FfiScanSource,
    rule: FfiBgpRule,
}

ffi_object! {
    FfiIndexFactory for Arc<dyn IndexFactory> {
        fn create(
            this,
            services: FfiHostServices,
            encoding: FfiStorageEncoding,
            config: SString,
        ) -> FfiFuture<FfiResult<FfiIndex>> {
            let this = Arc::clone(this);
            export_future(async move {
                let services = Arc::new(ForeignHostServices(services));
                let environment = Environment::try_new(services)?;
                let index = this.create(environment, encoding.import()?, config.as_ref()).await?;
                Ok(FfiIndex {
                    maintainer: FfiMaintainer::new(index.maintainer),
                    source: FfiScanSource::new(index.source),
                    rule: FfiBgpRule::new(index.rule),
                })
            })
        }
    }
}

pub struct ForeignIndexFactory(pub FfiIndexFactory);

#[async_trait]
impl IndexFactory for ForeignIndexFactory {
    async fn create(
        &self,
        environment: Environment,
        encoding: QuadStorageEncoding,
        config: &str,
    ) -> DFResult<Index> {
        let services = FfiHostServices::new(environment.services);
        let encoding = FfiStorageEncoding::new(&encoding);
        let future =
            unsafe { (self.0.create)(&self.0, services, encoding, config.into()) };
        let index = future.await.into_result()?;
        Ok(Index {
            maintainer: Arc::new(ForeignMaintainer(index.maintainer)),
            source: Arc::new(ForeignScanSource(index.source)),
            rule: Arc::new(ForeignBgpRule(index.rule)),
        })
    }
}
