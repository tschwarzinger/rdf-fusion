//! Use case 7: an object store that encrypts all files.
//!
//! Each file starts with a random nonce, followed by the content encrypted with ChaCha20. A stream
//! cipher allows reading ranges. The files are not authenticated, so this is only a demonstration.

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use chacha20::cipher::{KeyIvInit, StreamCipher, StreamCipherSeek};
use chacha20::{ChaCha20, Key, Nonce};
use datafusion::common::plan_datafusion_err;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use rdf_fusion_common::DFResult;
use rdf_fusion_ext_sdk::context::{Environment, HostServices};
use rdf_fusion_ext_sdk::extension::Registrar;
use rdf_fusion_ext_sdk::object_store::ObjectStoreFactory;
use std::fmt::{Display, Formatter};
use std::ops::Range;
use std::sync::Arc;

const HEADER: u64 = 12;

pub fn register(registrar: &mut Registrar, _: Arc<dyn HostServices>) -> DFResult<()> {
    registrar
        .object_stores
        .push(("encrypting".to_owned(), Arc::new(EncryptingFactory)));
    Ok(())
}

struct EncryptingFactory;

#[async_trait]
impl ObjectStoreFactory for EncryptingFactory {
    /// The configuration is the key with 64 hexadecimal digits.
    async fn create(
        &self,
        _: Environment,
        config: &str,
        inner: Arc<dyn ObjectStore>,
    ) -> DFResult<Arc<dyn ObjectStore>> {
        let invalid = || plan_datafusion_err!("The key must have 64 hexadecimal digits");
        let digits = config
            .chars()
            .map(|digit| digit.to_digit(16).map(|digit| digit as u8))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)?;
        let key = digits
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| pair[0] << 4 | pair[1])
            .collect::<Vec<_>>();
        let key: [u8; 32] = key.try_into().map_err(|_| invalid())?;
        Ok(Arc::new(EncryptingStore { inner, key }))
    }
}

#[derive(Debug)]
struct EncryptingStore {
    inner: Arc<dyn ObjectStore>,
    key: [u8; 32],
}

impl Display for EncryptingStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Encrypting({})", self.inner)
    }
}

/// Encrypts or decrypts `data`, which starts at `offset` of the plain text.
fn apply(key: [u8; 32], nonce: [u8; 12], offset: u64, data: &[u8]) -> Bytes {
    let mut cipher = ChaCha20::new(&Key::from(key), &Nonce::from(nonce));
    cipher.seek(offset);
    let mut data = BytesMut::from(data);
    cipher.apply_keystream(&mut data);
    data.freeze()
}

fn new_nonce() -> Result<[u8; 12]> {
    let mut nonce = [0; 12];
    getrandom::fill(&mut nonce).map_err(|error| object_store::Error::Generic {
        store: "Encrypting",
        source: Box::new(error),
    })?;
    Ok(nonce)
}

fn plain_meta(mut meta: ObjectMeta) -> ObjectMeta {
    meta.size = meta.size.saturating_sub(HEADER);
    meta
}

#[async_trait]
impl ObjectStore for EncryptingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let nonce = new_nonce()?;
        let data = apply(self.key, nonce, 0, &Bytes::from(payload));
        let payload = PutPayload::from_iter([Bytes::copy_from_slice(&nonce), data]);
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(EncryptingUpload {
            inner: self.inner.put_multipart_opts(location, options).await?,
            key: self.key,
            nonce: new_nonce()?,
            offset: 0,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            let mut result = self.inner.get_opts(location, options).await?;
            result.meta = plain_meta(result.meta);
            result.range = 0..0;
            return Ok(result);
        }
        // The nonce is required for decrypting any range.
        let header = self.inner.get_range(location, 0..HEADER).await?;
        let nonce: [u8; 12] =
            header
                .as_ref()
                .try_into()
                .map_err(|_| object_store::Error::Generic {
                    store: "Encrypting",
                    source: "The file has no header".into(),
                })?;
        let range = match options.range {
            None => GetRange::Offset(HEADER),
            Some(GetRange::Bounded(range)) => {
                GetRange::Bounded(range.start + HEADER..range.end + HEADER)
            }
            Some(GetRange::Offset(offset)) => GetRange::Offset(offset + HEADER),
            Some(GetRange::Suffix(suffix)) => {
                // Must not include the header.
                let size = self.inner.head(location).await?.size - HEADER;
                GetRange::Offset(HEADER + size.saturating_sub(suffix))
            }
        };
        let options = GetOptions {
            range: Some(range),
            ..options
        };
        let result = self.inner.get_opts(location, options).await?;
        let range = result.range.start - HEADER..result.range.end - HEADER;
        let (meta, attributes) =
            (plain_meta(result.meta.clone()), result.attributes.clone());
        let (key, mut offset) = (self.key, range.start);
        let stream = result.into_stream().map(move |chunk| {
            let chunk = chunk?;
            let data = apply(key, nonce, offset, &chunk);
            offset += chunk.len() as u64;
            Ok(data)
        });
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream.boxed()),
            meta,
            range,
            attributes,
        })
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        // One request instead of one for each range and its nonce.
        let shifted = std::iter::once(0..HEADER)
            .chain(ranges.iter().map(|r| r.start + HEADER..r.end + HEADER))
            .collect::<Vec<_>>();
        let mut parts = self.inner.get_ranges(path, &shifted).await?.into_iter();
        let header = parts.next().unwrap_or_default();
        let nonce: [u8; 12] =
            header
                .as_ref()
                .try_into()
                .map_err(|_| object_store::Error::Generic {
                    store: "Encrypting",
                    source: "The file has no header".into(),
                })?;
        Ok(parts
            .zip(ranges)
            .map(|(part, range)| apply(self.key, nonce, range.start, &part))
            .collect())
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner
            .list(prefix)
            .map(|meta| meta.map(plain_meta))
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let mut result = self.inner.list_with_delimiter(prefix).await?;
        result.objects = result.objects.into_iter().map(plain_meta).collect();
        Ok(result)
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[derive(Debug)]
struct EncryptingUpload {
    inner: Box<dyn MultipartUpload>,
    key: [u8; 32],
    nonce: [u8; 12],
    offset: u64,
}

#[async_trait]
impl MultipartUpload for EncryptingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let data = Bytes::from(data);
        let encrypted = apply(self.key, self.nonce, self.offset, &data);
        let payload = match self.offset {
            0 => PutPayload::from_iter([Bytes::copy_from_slice(&self.nonce), encrypted]),
            _ => encrypted.into(),
        };
        self.offset += data.len() as u64;
        self.inner.put_part(payload)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}
