use crate::local_object_ids::LocalDictionaryTerm;
use quick_cache::Equivalent;
use redb::{TypeName, Value};
use std::sync::Arc;

impl<'a> From<&'a LocalDictionaryTerm> for RedbTerm<'a> {
    fn from(value: &'a LocalDictionaryTerm) -> Self {
        RedbTerm {
            term_type: value.term_type,
            value: &value.value,
            data_type: value.data_type.as_deref(),
            language: value.language.as_deref(),
        }
    }
}

/// A borrowed representation of [`LocalDictionaryTerm`] used for zero-copy redb key/value storage
/// and cache lookups without triggering unnecessary String allocations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RedbTerm<'a> {
    pub term_type: i8,
    pub value: &'a str,
    pub data_type: Option<&'a str>,
    pub language: Option<&'a str>,
}

impl<'a> RedbTerm<'a> {
    /// The length of the encoding of this term.
    pub fn encoded_len(&self) -> usize {
        13 + self.value.len()
            + self.data_type.map_or(0, str::len)
            + self.language.map_or(0, str::len)
    }

    /// Appends the encoding of this term to `buf`. This encoding is stored in the term blocks and
    /// is the input of the term hash.
    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.reserve(self.encoded_len());
        buf.push(self.term_type as u8);
        buf.extend_from_slice(&(self.value.len() as u32).to_le_bytes());
        for part in [self.data_type, self.language] {
            match part {
                Some(s) => buf.extend_from_slice(&(s.len() as i32).to_le_bytes()),
                None => buf.extend_from_slice(&(-1i32).to_le_bytes()),
            }
        }
        buf.extend_from_slice(self.value.as_bytes());
        if let Some(s) = self.data_type {
            buf.extend_from_slice(s.as_bytes());
        }
        if let Some(s) = self.language {
            buf.extend_from_slice(s.as_bytes());
        }
    }

    /// Creates a [`LocalDictionaryTerm`] based on this redb term.
    pub fn as_local_dictionary_term(&self) -> LocalDictionaryTerm {
        LocalDictionaryTerm {
            term_type: self.term_type,
            value: self.value.to_string(),
            data_type: self.data_type.map(|s| s.to_string()),
            language: self.language.map(|s| s.to_string()),
        }
    }
}

impl<'a> Equivalent<LocalDictionaryTerm> for RedbTerm<'a> {
    fn equivalent(&self, key: &LocalDictionaryTerm) -> bool {
        self.term_type == key.term_type
            && self.value == key.value
            && self.data_type == key.data_type.as_deref()
            && self.language == key.language.as_deref()
    }
}

impl<'a> Equivalent<Arc<LocalDictionaryTerm>> for RedbTerm<'a> {
    fn equivalent(&self, key: &Arc<LocalDictionaryTerm>) -> bool {
        self.term_type == key.term_type
            && self.value == key.value
            && self.data_type == key.data_type.as_deref()
            && self.language == key.language.as_deref()
    }
}

impl Value for RedbTerm<'_> {
    type SelfType<'a>
        = RedbTerm<'a>
    where
        Self: 'a;

    type AsBytes<'a>
        = Vec<u8>
    where
        Self: 'a;

    fn fixed_width() -> Option<usize> {
        None
    }

    fn from_bytes<'a>(data: &'a [u8]) -> Self::SelfType<'a>
    where
        Self: 'a,
    {
        let term_type = data[0] as i8;
        let val_len = u32::from_le_bytes(data[1..5].try_into().unwrap()) as usize;
        let dt_len = i32::from_le_bytes(data[5..9].try_into().unwrap());
        let lang_len = i32::from_le_bytes(data[9..13].try_into().unwrap());

        let mut offset = 13;
        let value = core::str::from_utf8(&data[offset..offset + val_len]).unwrap();
        offset += val_len;

        let data_type = if dt_len >= 0 {
            let len = dt_len as usize;
            let s = core::str::from_utf8(&data[offset..offset + len]).unwrap();
            offset += len;
            Some(s)
        } else {
            None
        };

        let language = if lang_len >= 0 {
            let len = lang_len as usize;
            let s = core::str::from_utf8(&data[offset..offset + len]).unwrap();
            Some(s)
        } else {
            None
        };

        RedbTerm {
            term_type,
            value,
            data_type,
            language,
        }
    }

    fn as_bytes<'a, 'b: 'a>(value: &'a Self::SelfType<'b>) -> Self::AsBytes<'a>
    where
        Self: 'b,
    {
        let mut buf = Vec::with_capacity(value.encoded_len());
        value.encode_into(&mut buf);
        buf
    }

    fn type_name() -> TypeName {
        TypeName::new("rdf_fusion_storage::RedbTerm")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redb_term_serialization_roundtrip() {
        let cases = [
            RedbTerm {
                term_type: 0,
                value: "http://example.org/subject",
                data_type: None,
                language: None,
            },
            RedbTerm {
                term_type: 1,
                value: "hello world",
                data_type: None,
                language: None,
            },
            RedbTerm {
                term_type: 1,
                value: "12345",
                data_type: Some("http://www.w3.org/2001/XMLSchema#integer"),
                language: None,
            },
            RedbTerm {
                term_type: 1,
                value: "bonjour",
                data_type: None,
                language: Some("fr"),
            },
            RedbTerm {
                term_type: 1,
                value: "custom",
                data_type: Some("http://example.org/datatype"),
                language: Some("en-US"),
            },
            RedbTerm {
                term_type: 0,
                value: "",
                data_type: Some(""),
                language: Some(""),
            },
            RedbTerm {
                term_type: 2,
                value: "🦀 Unicode: ñoño 🚀",
                data_type: Some("http://example.org/dt#ümlaut"),
                language: Some("es-ES"),
            },
        ];

        for original in cases {
            let bytes = RedbTerm::as_bytes(&original);
            let deserialized = RedbTerm::from_bytes(&bytes);

            assert_eq!(original, deserialized);
            assert_eq!(original.term_type, deserialized.term_type);
            assert_eq!(original.value, deserialized.value);
            assert_eq!(original.data_type, deserialized.data_type);
            assert_eq!(original.language, deserialized.language);
        }
    }

    #[test]
    fn test_redb_term_zero_copy_deserialization() {
        let original = RedbTerm {
            term_type: 1,
            value: "borrowed string slice",
            data_type: Some("http://www.w3.org/2001/XMLSchema#string"),
            language: Some("en"),
        };

        let bytes = RedbTerm::as_bytes(&original);
        let deserialized = RedbTerm::from_bytes(&bytes);

        // Verify pointers into the `bytes` buffer for zero-copy guarantee
        let buffer_start = bytes.as_ptr() as usize;
        let buffer_end = buffer_start + bytes.len();

        let val_ptr = deserialized.value.as_ptr() as usize;
        assert!(
            val_ptr >= buffer_start && val_ptr + deserialized.value.len() <= buffer_end
        );

        let dt = deserialized.data_type.unwrap();
        let dt_ptr = dt.as_ptr() as usize;
        assert!(dt_ptr >= buffer_start && dt_ptr + dt.len() <= buffer_end);

        let lang = deserialized.language.unwrap();
        let lang_ptr = lang.as_ptr() as usize;
        assert!(lang_ptr >= buffer_start && lang_ptr + lang.len() <= buffer_end);
    }

    #[test]
    fn test_redb_term_equivalent() {
        let redb_term = RedbTerm {
            term_type: 1,
            value: "test",
            data_type: Some("http://example.org/dt"),
            language: Some("en"),
        };

        let owned_term = redb_term.as_local_dictionary_term();
        let arc_term = Arc::new(owned_term.clone());

        assert!(redb_term.equivalent(&owned_term));
        assert!(redb_term.equivalent(&arc_term));

        let different_term = LocalDictionaryTerm {
            term_type: 1,
            value: "different".to_owned(),
            data_type: Some("http://example.org/dt".to_owned()),
            language: Some("en".to_owned()),
        };
        assert!(!redb_term.equivalent(&different_term));
    }
}
