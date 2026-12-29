// SPDX-License-Identifier: Apache-2.0

//! HOCON `with_fallback` decisions for values and object origins.

mod fallback_rule;
mod merge_decision;
mod operand_join;
mod origin_decision;
mod value_kind;

pub use fallback_rule::FallbackRule;
pub use merge_decision::MergeDecision;
pub use operand_join::OperandJoin;
pub use origin_decision::OriginDecision;
pub use value_kind::ValueKind;
