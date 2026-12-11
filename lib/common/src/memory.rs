//! Sizing of default caches based on the memory of the system.

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::sync::OnceLock;

/// Returns the memory available to this process in bytes.
///
/// If the process runs in a cgroup with a memory limit (e.g., a container), the limit of the
/// cgroup is used instead of the system's memory. Returns [`None`] if the memory cannot be
/// determined (e.g., on WebAssembly).
pub fn available_memory() -> Option<usize> {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    {
        static MEMORY: OnceLock<Option<usize>> = OnceLock::new();
        *MEMORY.get_or_init(|| {
            let mut system = sysinfo::System::new();
            system.refresh_memory();
            let system_memory = system.total_memory();
            let total_memory = system
                .cgroup_limits()
                .map(|limits| limits.total_memory)
                .filter(|&memory| memory > 0)
                .map_or(system_memory, |memory| memory.min(system_memory));
            (total_memory > 0)
                .then(|| usize::try_from(total_memory).unwrap_or(usize::MAX))
        })
    }
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    {
        None
    }
}

/// Returns `bytes` as [`usize`], saturating on platforms where it does not fit (e.g., 32-bit
/// WebAssembly).
pub const fn saturating_bytes(bytes: u64) -> usize {
    if bytes > usize::MAX as u64 {
        usize::MAX
    } else {
        #[allow(clippy::cast_possible_truncation)]
        let bytes = bytes as usize;
        bytes
    }
}

/// A default size that is a fraction of the [`available_memory`], within the bounds `min` and
/// `max`. If the memory cannot be determined, `min` is used.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemoryFraction {
    /// The fraction of the available memory.
    pub fraction: f64,
    /// The lower bound (in bytes).
    pub min: usize,
    /// The upper bound (in bytes).
    pub max: usize,
}

impl MemoryFraction {
    /// Returns the size in bytes for the [`available_memory`].
    pub fn bytes(&self) -> usize {
        self.bytes_for(available_memory())
    }

    /// Returns the size in bytes for the given `memory`.
    pub fn bytes_for(&self, memory: Option<usize>) -> usize {
        let Some(memory) = memory else {
            return self.min;
        };
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let bytes = (memory as f64 * self.fraction) as usize;
        bytes.clamp(self.min, self.max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: usize = 1024 * 1024 * 1024;

    #[test]
    fn memory_fraction_is_bounded() {
        let fraction = MemoryFraction {
            fraction: 0.05,
            min: GIB / 16,
            max: 8 * GIB,
        };
        assert_eq!(fraction.bytes_for(None), GIB / 16);
        assert_eq!(fraction.bytes_for(Some(GIB)), GIB / 16);
        assert_eq!(fraction.bytes_for(Some(20 * GIB)), GIB);
        assert_eq!(fraction.bytes_for(Some(1024 * GIB)), 8 * GIB);
    }
}
