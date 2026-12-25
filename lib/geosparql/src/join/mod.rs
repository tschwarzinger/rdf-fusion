//! Evaluates spatial filters between two groups of patterns with SedonaDB's spatial join.

mod extraction;
mod operand;

pub use extraction::SpatialJoinExtraction;
pub use operand::JoinOperand;
