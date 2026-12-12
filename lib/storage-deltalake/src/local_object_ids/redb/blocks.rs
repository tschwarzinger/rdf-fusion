//! The compressed blocks that store the encoded terms.
//!
//! A block stores the encoded terms of up to [`MAX_SLOTS`] consecutive slots. Uncompressed, it
//! has the following layout (all integers are little-endian `u32`):
//!
//! ```text
//! [slot count n][offset 0]...[offset n][data]
//! ```
//!
//! Slot `i` is `data[offset i..offset i+1]`, so a slot can be accessed in O(1) once the block is
//! decompressed. In the block storage, a block is stored as its uncompressed length (`u32`)
//! followed by the LZ4-compressed block.

use crate::local_object_ids::LocalObjectIdError;
use crate::local_object_ids::redb::TermLocation;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::RwLock;

/// The default size of the uncompressed slot data of a block. A block is closed before adding a
/// term would exceed this size.
pub const DEFAULT_TARGET_BLOCK_SIZE: usize = 4096;

/// The maximum number of slots in a block, as slots are addressed by a `u16`.
const MAX_SLOTS: usize = u16::MAX as usize + 1;

/// The `(offset, compressed length)` of a block in the [`BlockStorage`].
pub(crate) type BlockDirectoryEntry = (u64, u32);

/// The stored representation of new blocks and their `(block id, directory entry)`.
pub(crate) type FinishedBlocks = (Vec<u8>, Vec<(u32, BlockDirectoryEntry)>);

/// Stores the compressed blocks: in a file for on-disk dictionaries, or in a buffer for in-memory
/// dictionaries.
///
/// The storage is append-only. Its committed length is tracked by the redb database. Data beyond
/// the committed length belongs to transactions that did not commit and is overwritten by the next
/// write.
#[derive(Debug)]
pub(crate) enum BlockStorage {
    File(File),
    Memory(RwLock<Vec<u8>>),
}

impl BlockStorage {
    /// Opens (or creates) the block file and truncates it to `committed_len`.
    pub fn open_file(
        path: &Path,
        committed_len: u64,
    ) -> Result<Self, LocalObjectIdError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io_error)?;

        let len = file.metadata().map_err(io_error)?.len();
        if len < committed_len {
            return Err(LocalObjectIdError::Corruption(format!(
                "The term file '{}' has {len} bytes, but {committed_len} bytes were committed.",
                path.display()
            )));
        }
        if len > committed_len {
            file.set_len(committed_len).map_err(io_error)?;
            file.sync_all().map_err(io_error)?;
        }

        Ok(Self::File(file))
    }

    /// Creates an empty in-memory block storage.
    pub fn memory() -> Self {
        Self::Memory(RwLock::new(Vec::new()))
    }

    /// Writes `data` at `offset`, which must be the committed length of the storage.
    pub fn write_at(&self, offset: u64, data: &[u8]) -> Result<(), LocalObjectIdError> {
        match self {
            Self::File(file) => write_all_at(file, data, offset).map_err(io_error),
            Self::Memory(buffer) => {
                let mut buffer = buffer.write().expect("poisoned");
                let offset = usize::try_from(offset).map_err(|_| {
                    LocalObjectIdError::Storage("Block offset too large".to_owned())
                })?;
                if buffer.len() < offset {
                    return Err(LocalObjectIdError::Corruption(
                        "Writing beyond the end of the in-memory term blocks".to_owned(),
                    ));
                }
                buffer.truncate(offset);
                buffer.extend_from_slice(data);
                Ok(())
            }
        }
    }

    /// Makes the written blocks durable.
    pub fn sync(&self) -> Result<(), LocalObjectIdError> {
        match self {
            Self::File(file) => file.sync_data().map_err(io_error),
            Self::Memory(_) => Ok(()),
        }
    }

    /// Calls `f` with the stored bytes of a block. `scratch` is used as a read buffer, if needed.
    pub fn with_block<R>(
        &self,
        (offset, len): BlockDirectoryEntry,
        scratch: &mut Vec<u8>,
        f: impl FnOnce(&[u8]) -> Result<R, LocalObjectIdError>,
    ) -> Result<R, LocalObjectIdError> {
        match self {
            Self::File(file) => {
                scratch.clear();
                scratch.resize(len as usize, 0);
                read_exact_at(file, scratch, offset).map_err(io_error)?;
                f(scratch)
            }
            Self::Memory(buffer) => {
                let buffer = buffer.read().expect("poisoned");
                let block = usize::try_from(offset)
                    .ok()
                    .and_then(|start| buffer.get(start..start + len as usize))
                    .ok_or_else(|| {
                        LocalObjectIdError::Corruption(format!(
                            "Block at offset {offset} is out of bounds"
                        ))
                    })?;
                f(block)
            }
        }
    }
}

/// Packs encoded terms into compressed blocks.
pub(crate) struct BlockBuilder {
    /// The target size of the uncompressed slot data of a block.
    target_block_size: usize,
    /// The id of the block that is currently built.
    next_block_id: u32,
    /// The storage offset at which `output` will be written.
    base_offset: u64,
    /// The stored representation of all finished blocks.
    output: Vec<u8>,
    /// The directory entries of all finished blocks.
    entries: Vec<(u32, BlockDirectoryEntry)>,
    /// The slot data of the current block.
    data: Vec<u8>,
    /// The start offsets of the slots of the current block within `data`.
    offsets: Vec<u32>,
    /// A scratch buffer for the uncompressed current block.
    raw: Vec<u8>,
}

impl BlockBuilder {
    /// Creates a new builder whose first block has the id `next_block_id` and whose output will
    /// be written at `base_offset`.
    pub fn new(next_block_id: u32, base_offset: u64, target_block_size: usize) -> Self {
        Self {
            target_block_size,
            next_block_id,
            base_offset,
            output: Vec::new(),
            entries: Vec::new(),
            data: Vec::with_capacity(target_block_size * 2),
            offsets: Vec::new(),
            raw: Vec::with_capacity(target_block_size * 2),
        }
    }

    /// Adds an encoded term and returns its location.
    pub fn push(&mut self, term: &[u8]) -> Result<TermLocation, LocalObjectIdError> {
        if !self.offsets.is_empty()
            && (self.data.len() + term.len() > self.target_block_size
                || self.offsets.len() == MAX_SLOTS)
        {
            self.finish_block()?;
        }

        let slot = self.offsets.len() as u16;
        self.offsets.push(to_u32(self.data.len())?);
        self.data.extend_from_slice(term);
        Ok(TermLocation {
            block_id: self.next_block_id,
            slot,
        })
    }

    /// Returns the stored representation of all blocks and their directory entries.
    pub fn finish(mut self) -> Result<FinishedBlocks, LocalObjectIdError> {
        self.finish_block()?;
        Ok((self.output, self.entries))
    }

    fn finish_block(&mut self) -> Result<(), LocalObjectIdError> {
        if self.offsets.is_empty() {
            return Ok(());
        }

        self.raw.clear();
        self.raw
            .extend_from_slice(&to_u32(self.offsets.len())?.to_le_bytes());
        for offset in &self.offsets {
            self.raw.extend_from_slice(&offset.to_le_bytes());
        }
        self.raw
            .extend_from_slice(&to_u32(self.data.len())?.to_le_bytes());
        self.raw.extend_from_slice(&self.data);

        let start = self.output.len();
        self.output
            .extend_from_slice(&to_u32(self.raw.len())?.to_le_bytes());
        let max_len = lz4_flex::block::get_maximum_output_size(self.raw.len());
        self.output.resize(start + 4 + max_len, 0);
        let compressed_len =
            lz4_flex::block::compress_into(&self.raw, &mut self.output[start + 4..])
                .map_err(|e| LocalObjectIdError::Storage(e.to_string()))?;
        self.output.truncate(start + 4 + compressed_len);

        self.entries.push((
            self.next_block_id,
            (self.base_offset + start as u64, to_u32(4 + compressed_len)?),
        ));
        self.next_block_id = self.next_block_id.checked_add(1).ok_or_else(|| {
            LocalObjectIdError::Storage("Too many term blocks".to_owned())
        })?;
        self.data.clear();
        self.offsets.clear();
        Ok(())
    }
}

/// Decompresses a stored block into `output`.
pub(crate) fn decompress_block(
    stored: &[u8],
    output: &mut Vec<u8>,
) -> Result<(), LocalObjectIdError> {
    let (len, compressed) = stored.split_first_chunk::<4>().ok_or_else(|| {
        LocalObjectIdError::Corruption("Truncated term block".to_owned())
    })?;
    let len = u32::from_le_bytes(*len) as usize;

    output.clear();
    output.resize(len, 0);
    let actual = lz4_flex::block::decompress_into(compressed, output).map_err(|e| {
        LocalObjectIdError::Corruption(format!("Invalid term block: {e}"))
    })?;
    if actual != len {
        return Err(LocalObjectIdError::Corruption(
            "Term block has an unexpected length".to_owned(),
        ));
    }
    Ok(())
}

/// Returns the encoded term in `slot` of a decompressed block.
pub(crate) fn block_slot(block: &[u8], slot: u16) -> Result<&[u8], LocalObjectIdError> {
    let read_u32 = |index: usize| {
        block
            .get(index * 4..index * 4 + 4)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()) as usize)
    };
    let corruption =
        || LocalObjectIdError::Corruption(format!("Invalid slot {slot} in term block"));

    let count = read_u32(0).ok_or_else(corruption)?;
    let slot = usize::from(slot);
    if slot >= count {
        return Err(corruption());
    }
    let data_start = 4 * (count + 2);
    let start = read_u32(slot + 1).ok_or_else(corruption)?;
    let end = read_u32(slot + 2).ok_or_else(corruption)?;
    block
        .get(data_start + start..data_start + end)
        .ok_or_else(corruption)
}

fn to_u32(value: usize) -> Result<u32, LocalObjectIdError> {
    u32::try_from(value)
        .map_err(|_| LocalObjectIdError::Storage("Term block too large".to_owned()))
}

fn io_error(error: std::io::Error) -> LocalObjectIdError {
    LocalObjectIdError::Storage(error.to_string())
}

#[cfg(unix)]
fn write_all_at(file: &File, buf: &[u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, buf, offset)
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn write_all_at(file: &File, mut buf: &[u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_write(buf, offset)? {
            0 => return Err(std::io::ErrorKind::WriteZero.into()),
            n => {
                buf = &buf[n..];
                offset += n as u64;
            }
        }
    }
    Ok(())
}

#[cfg(windows)]
fn read_exact_at(
    file: &File,
    mut buf: &mut [u8],
    mut offset: u64,
) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset)? {
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            n => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_all(
        storage: &BlockStorage,
        entries: &[(u32, BlockDirectoryEntry)],
        locations: &[TermLocation],
    ) -> Vec<Vec<u8>> {
        let mut scratch = Vec::new();
        let mut block = Vec::new();
        locations
            .iter()
            .map(|location| {
                let (_, entry) = entries[location.block_id as usize];
                storage
                    .with_block(entry, &mut scratch, |stored| {
                        decompress_block(stored, &mut block)
                    })
                    .unwrap();
                block_slot(&block, location.slot).unwrap().to_vec()
            })
            .collect()
    }

    #[test]
    fn blocks_roundtrip() {
        let terms = (0..10_000)
            .map(|i| format!("http://example.com/{i}").repeat(i % 7).into_bytes())
            .chain([vec![b'x'; 3 * DEFAULT_TARGET_BLOCK_SIZE], Vec::new()])
            .collect::<Vec<_>>();

        let mut builder = BlockBuilder::new(0, 0, DEFAULT_TARGET_BLOCK_SIZE);
        let locations = terms
            .iter()
            .map(|t| builder.push(t).unwrap())
            .collect::<Vec<_>>();
        let (data, entries) = builder.finish().unwrap();
        assert!(entries.len() > 1);

        let dir = tempfile::tempdir().unwrap();
        let file = BlockStorage::open_file(&dir.path().join("terms.dat"), 0).unwrap();
        let memory = BlockStorage::memory();
        for storage in [file, memory] {
            storage.write_at(0, &data).unwrap();
            assert_eq!(read_all(&storage, &entries, &locations), terms);
        }
    }

    #[test]
    fn open_file_truncates_uncommitted_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("terms.dat");
        std::fs::write(&path, [1, 2, 3, 4]).unwrap();

        BlockStorage::open_file(&path, 2).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 2);
        assert!(BlockStorage::open_file(&path, 3).is_err());
    }
}
