// SPDX-License-Identifier: Apache-2.0

//! HOCON literal token decisions: JSON number shapes, string escape decoding, keyword prefixes,
//! unquoted string boundaries, and field / key-value separators.

mod escape_decoding;
mod field_separator;
mod keyword_prefix;
mod number_shape;
mod unquoted_rule;

pub use escape_decoding::EscapeDecoding;
pub use field_separator::FieldSeparator;
pub use keyword_prefix::KeywordPrefix;
pub use number_shape::NumberShape;
pub use unquoted_rule::UnquotedRule;
