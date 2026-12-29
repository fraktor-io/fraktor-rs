// SPDX-License-Identifier: Apache-2.0

//! Whether rendered text needs quotes to read back as itself, per `HOCON.md` "Unquoted strings" and
//! "Path expressions".

use crate::literal::UnquotedRule;

/// Zero-allocation decision between a quoted and an unquoted spelling of a string or a path segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuoteDecision;

impl QuoteDecision {
  /// Returns `true` when a string value must be quoted.
  ///
  /// Text that needs no quotes reads back as one unquoted token wherever a separator or a closing bracket
  /// follows it.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn needs_quotes(text: &[u8]) -> bool {
    text.len() == 0 || UnquotedRule::scan(text) != text.len()
  }

  /// Returns `true` when a segment of a path expression must be quoted.
  ///
  /// Every segment is a string, so it may start with a digit or a keyword, but a dot would split it.
  #[expect(clippy::len_zero, reason = "Aeneas extracts len() == 0 without core::slice::Slice::is_empty")]
  pub fn segment_needs_quotes(text: &[u8]) -> bool {
    let mut idx: usize = 0;
    while idx < text.len() {
      if text[idx] == b'.' || UnquotedRule::is_stop_at(text, idx) {
        return true;
      }
      idx += 1;
    }
    text.len() == 0
  }
}
