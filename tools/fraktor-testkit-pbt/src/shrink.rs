// SPDX-License-Identifier: Apache-2.0

//! Deterministic shrinking strategies for values and operation sequences.

mod sequence_shrinker;
mod shrink_budget;
mod shrink_report;
mod shrinkable;
mod value_shrinker;

pub use sequence_shrinker::SequenceShrinker;
pub use shrink_budget::ShrinkBudget;
pub use shrink_report::ShrinkReport;
pub use shrinkable::Shrinkable;
pub use value_shrinker::ValueShrinker;
