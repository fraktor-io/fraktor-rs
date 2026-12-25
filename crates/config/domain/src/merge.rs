// SPDX-License-Identifier: Apache-2.0

//! HOCON `with_fallback` value kinds and merge decisions (#1011).

mod merge_decision;
mod value_kind;

pub use merge_decision::MergeDecision;
pub use value_kind::ValueKind;
