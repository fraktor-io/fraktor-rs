// SPDX-License-Identifier: Apache-2.0

//! HOCON `with_fallback` decisions for values and object origins.

mod merge_decision;
mod origin_decision;
mod value_kind;

pub use merge_decision::MergeDecision;
pub use origin_decision::OriginDecision;
pub use value_kind::ValueKind;
