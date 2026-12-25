/// The maximum size of the stack that is required for converting a plan.
///
/// The recursion while deserializing is limited, as protobuf messages can only have a nesting level
/// of 100. The frames of DataFusion's conversion functions can be larger than 100 KiB in debug
/// builds.
const REQUIRED_STACK_SIZE: usize = 16 * 1024 * 1024;

/// Runs `f` with a sufficiently large stack for converting a plan.
///
/// The default stack of a Tokio worker (2 MiB) is not sufficient for complex queries. The memory of
/// the stack is only committed once it is used.
pub(crate) fn with_large_stack<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(REQUIRED_STACK_SIZE, 2 * REQUIRED_STACK_SIZE, f)
}
