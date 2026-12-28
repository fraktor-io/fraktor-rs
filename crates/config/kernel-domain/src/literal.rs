// SPDX-License-Identifier: Apache-2.0

//! HOCON literal token decisions: JSON number shapes, string escape decoding, keyword prefixes,
//! unquoted string boundaries, field / key-value separators, and boolean words.

mod bool_word;
mod escape_decoding;
mod field_separator;
mod keyword_prefix;
mod number_shape;
mod unquoted_rule;

pub use bool_word::BoolWord;
pub use escape_decoding::EscapeDecoding;
pub use field_separator::FieldSeparator;
pub use keyword_prefix::KeywordPrefix;
pub use number_shape::NumberShape;
pub use unquoted_rule::UnquotedRule;
