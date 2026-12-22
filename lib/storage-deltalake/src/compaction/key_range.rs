use datafusion::scalar::ScalarValue;
use std::cmp::Ordering;
use std::fmt;

/// A lexicographically ordered tuple of [`ScalarValue`]s over a table's `sort_columns`.
///
/// Ordering matches Arrow's ascending sort with `nulls_first = true`: any null scalar (typed or
/// untyped) orders before all non-null values.
#[derive(Debug, Clone)]
pub struct KeyTuple(Vec<ScalarValue>);

impl KeyTuple {
    /// Creates a new [`KeyTuple`] from its component [`ScalarValue`]s.
    pub fn new(values: Vec<ScalarValue>) -> Self {
        Self(values)
    }

    /// Returns the component [`ScalarValue`]s of this tuple.
    pub fn values(&self) -> &[ScalarValue] {
        &self.0
    }
}

impl PartialEq for KeyTuple {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for KeyTuple {}

impl PartialOrd for KeyTuple {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for KeyTuple {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.0.iter().zip(other.0.iter()) {
            let ord = cmp_scalar_nulls_first(a, b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

fn cmp_scalar_nulls_first(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        (false, false) => a
            .partial_cmp(b)
            .unwrap_or_else(|| a.data_type().to_string().cmp(&b.data_type().to_string())),
    }
}

impl fmt::Display for KeyTuple {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.len() == 1 {
            fmt_scalar(&self.0[0], f)
        } else {
            write!(f, "(")?;
            for (idx, value) in self.0.iter().enumerate() {
                if idx > 0 {
                    write!(f, ", ")?;
                }
                fmt_scalar(value, f)?;
            }
            write!(f, ")")
        }
    }
}

fn fmt_scalar(value: &ScalarValue, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if value.is_null() {
        return write!(f, "NULL");
    }

    match value {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => write!(f, "{s:?}"),
        ScalarValue::Binary(Some(bytes))
        | ScalarValue::LargeBinary(Some(bytes))
        | ScalarValue::BinaryView(Some(bytes))
        | ScalarValue::FixedSizeBinary(_, Some(bytes)) => {
            write!(f, "0x")?;
            for byte in bytes {
                write!(f, "{byte:02x}")?;
            }
            Ok(())
        }
        other => write!(f, "{other}"),
    }
}

/// Conservative inclusive lexicographical key range `[min, max]` for a sorted data file.
///
/// When derived from per-column Delta/Parquet statistics over multiple sort columns, the first
/// sort column's bounds are exact, while secondary columns may overestimate the true first/last
/// row tuple. This guarantees zero false negatives for overlap detection and pruning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    min: KeyTuple,
    max: KeyTuple,
}

impl KeyRange {
    /// Creates a new inclusive [`KeyRange`].
    ///
    /// Panics in debug builds if `min > max`.
    pub fn new(min: KeyTuple, max: KeyTuple) -> Self {
        debug_assert!(
            min <= max,
            "KeyRange min ({min}) must not exceed max ({max})"
        );
        Self { min, max }
    }

    /// Returns the inclusive minimum tuple of this range.
    pub fn min(&self) -> &KeyTuple {
        &self.min
    }

    /// Returns the inclusive maximum tuple of this range.
    pub fn max(&self) -> &KeyTuple {
        &self.max
    }

    /// Returns `true` if this inclusive range overlaps with `other`.
    pub fn overlaps(&self, other: &Self) -> bool {
        self.min <= other.max && other.min <= self.max
    }

    /// Returns the smallest [`KeyRange`] covering both `self` and `other`.
    pub fn union(&self, other: &Self) -> Self {
        Self {
            min: self.min.clone().min(other.min.clone()),
            max: self.max.clone().max(other.max.clone()),
        }
    }
}

impl fmt::Display for KeyRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}..{}]", self.min, self.max)
    }
}
