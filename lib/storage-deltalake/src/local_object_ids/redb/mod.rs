//! A local object id dictionary that stores its indices in redb and the terms in compressed
//! blocks.
//!
//! # Layout
//!
//! - `dictionary.redb` holds fixed-width tables, which maximizes the B-tree fanout and minimizes
//!   copy-on-write amplification:
//!   - [`ID_TO_TERM_TABLE`]: object id -> [`TermLocation`] (block id and slot within the block).
//!   - [`TERM_TO_ID_TABLE`]: 128-bit hash of the encoded term ([`TermHash`]) -> object id.
//!   - [`BLOCKS_TABLE`]: block id -> (offset, compressed length) in the block storage. This table
//!     is also kept in memory.
//!   - [`METADATA_TABLE`]: the synced version, the object id claim, the format version, and the
//!     committed length of the block storage.
//! - `terms.dat` is an append-only file of LZ4-compressed blocks, each holding a few KiB of
//!   encoded terms (see [`blocks`]). In-memory dictionaries keep the blocks in a buffer instead.
//!
//! # Crash Recovery
//!
//! New blocks are written (and synced) to `terms.dat` before the redb transaction that references
//! them is committed. When opening the dictionary, `terms.dat` is truncated to the committed length
//! stored in redb, which removes blocks of transactions that did not commit.

mod blocks;
mod builder;
mod cache;
mod dictionary;
mod term;

pub use blocks::DEFAULT_TARGET_BLOCK_SIZE;
pub use builder::{
    DEFAULT_REDB_CACHE_SIZE, DICTIONARY_DB_FILE, LocalDictionaryBuilder, TERMS_FILE,
};
pub use cache::RedbObjectIdCache;
pub use dictionary::{
    RedbLocalObjectIdDictionary, RedbObjectIdDictionarySnapshot,
    RedbObjectIdDictionaryTransaction,
};

use crate::local_object_ids::error::LocalObjectIdError;
use redb::{Key, ReadableTable, TableDefinition, TypeName, Value, WriteTransaction};
use std::cmp::Ordering;
use term::RedbTerm;

/// The redb table that maps object ids to the packed [`TermLocation`] of their term.
const ID_TO_TERM_TABLE: TableDefinition<i64, u64> = TableDefinition::new("id_to_term");

/// The redb table that maps the [`TermHash`] of a term to its object id.
const TERM_TO_ID_TABLE: TableDefinition<TermHash, i64> =
    TableDefinition::new("term_to_id");

/// The redb table that maps a block id to the `(offset, compressed length)` of the block.
const BLOCKS_TABLE: TableDefinition<u32, (u64, u32)> = TableDefinition::new("blocks");

/// The redb table name that stores the metadata.
const METADATA_TABLE: TableDefinition<&str, &str> = TableDefinition::new("metadata");

/// The name of the synced version key in the metadata table.
const SYNCED_VERSION_KEY: &str = "synced_version";

/// The name of the next free id key in the metadata table.
const NEXT_FREE_ID_KEY: &str = "next_free_id";

/// The name of the last free id key in the metadata table.
const LAST_FREE_ID_KEY: &str = "last_free_id";

/// The name of the key that stores the committed length (in bytes) of the block storage.
const TERMS_LEN_KEY: &str = "terms_len";

/// The name of the key that stores the version of the storage format.
const FORMAT_VERSION_KEY: &str = "format_version";

/// The current version of the storage format.
const FORMAT_VERSION: &str = "2";

/// The location of a term: the id of its block and its slot within that block.
///
/// Packed into a `u64` such that every `id_to_term` entry is 16 bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TermLocation {
    pub block_id: u32,
    pub slot: u16,
}

impl TermLocation {
    pub fn pack(self) -> u64 {
        (u64::from(self.block_id) << 16) | u64::from(self.slot)
    }

    pub fn unpack(value: u64) -> Self {
        Self {
            block_id: (value >> 16) as u32,
            slot: value as u16,
        }
    }
}

/// A 128-bit hash (XXH3) of an encoded term, used as the fixed-width key of `term_to_id`.
///
/// The bytes are big-endian, such that comparing the raw bytes is equivalent to comparing the
/// hashes as numbers. The probability of a collision is negligible (about 10^-23 for 10^8 terms),
/// so distinct terms are assumed to have distinct hashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct TermHash([u8; 16]);

impl TermHash {
    /// Computes the hash of an encoded term (see [`RedbTerm::encode_into`]).
    pub fn of_encoded(encoded: &[u8]) -> Self {
        Self(twox_hash::XxHash3_128::oneshot(encoded).to_be_bytes())
    }

    /// Encodes `term` into `scratch` and computes its hash.
    pub fn of_term(term: &RedbTerm<'_>, scratch: &mut Vec<u8>) -> Self {
        scratch.clear();
        term.encode_into(scratch);
        Self::of_encoded(scratch)
    }
}

impl Value for TermHash {
    type SelfType<'a> = TermHash;
    type AsBytes<'a> = [u8; 16];

    fn fixed_width() -> Option<usize> {
        Some(16)
    }

    fn from_bytes<'a>(data: &'a [u8]) -> TermHash
    where
        Self: 'a,
    {
        TermHash(data.try_into().expect("TermHash is 16 bytes"))
    }

    fn as_bytes<'a, 'b: 'a>(value: &'a TermHash) -> [u8; 16]
    where
        Self: 'b,
    {
        value.0
    }

    fn type_name() -> TypeName {
        TypeName::new("rdf_fusion_storage::TermHash128")
    }
}

impl Key for TermHash {
    fn compare(data1: &[u8], data2: &[u8]) -> Ordering {
        data1.cmp(data2)
    }
}

/// Reads an integer from the metadata table.
fn read_metadata_number<T: std::str::FromStr>(
    table: &impl ReadableTable<&'static str, &'static str>,
    key: &str,
) -> Result<Option<T>, LocalObjectIdError>
where
    T::Err: std::fmt::Display,
{
    match table.get(key)? {
        None => Ok(None),
        Some(value) => value.value().parse::<T>().map(Some).map_err(|err| {
            LocalObjectIdError::Corruption(format!(
                "Invalid value for '{key}' in the local object id dictionary: {err}"
            ))
        }),
    }
}

/// Tries to extract the initial claim from the metadata table.
fn try_load_initial_claim_redb(
    write_txn: &WriteTransaction,
) -> Result<Option<(i64, i64)>, LocalObjectIdError> {
    let metadata_table = write_txn.open_table(METADATA_TABLE)?;
    let next_free_id = read_metadata_number(&metadata_table, NEXT_FREE_ID_KEY)?;
    let last_free_id = read_metadata_number(&metadata_table, LAST_FREE_ID_KEY)?;
    super::validate_initial_claim(next_free_id, last_free_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn term_location_roundtrip() {
        for (block_id, slot) in [(0, 0), (1, 2), (u32::MAX, u16::MAX), (12345, 678)] {
            let location = TermLocation { block_id, slot };
            assert_eq!(TermLocation::unpack(location.pack()), location);
        }
    }

    #[test]
    fn term_hash_byte_order_matches_numeric_order() {
        let a = TermHash(1u128.to_be_bytes());
        let b = TermHash(256u128.to_be_bytes());
        assert_eq!(TermHash::compare(&a.0, &b.0), a.cmp(&b));
        assert_eq!(a.cmp(&b), Ordering::Less);
    }
}
