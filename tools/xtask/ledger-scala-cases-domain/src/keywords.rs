// SPDX-License-Identifier: Apache-2.0
//! The ScalaTest keywords that make a string literal a declaration.

use crate::chars::{skip_space, starts, word_ends};

pub(crate) const HEADING_KEYWORDS: [&str; 4] = ["must", "should", "when", "can"];

/// `(must|should|when|can)\s*\{` at `i`.
fn heading_block(s: &[char], i: usize) -> bool {
  HEADING_KEYWORDS.iter().any(|kw| starts(s, i, kw) && s.get(skip_space(s, i + kw.len())) == Some(&'{'))
}

/// `taggedAs\b|(in|ignore)\b|(must|should|when|can)\s*\{` at `i`: what may follow a case name.
pub(crate) fn after_triple(s: &[char], i: usize) -> bool {
  ["taggedAs", "in", "ignore"].iter().any(|w| starts(s, i, w) && word_ends(s, i + w.len())) || heading_block(s, i)
}
