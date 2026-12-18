// SPDX-License-Identifier: Apache-2.0
//! The ScalaTest declarations on each line of a Pekko Scala original, as the ledger reads them
//! (#1183).
//!
//! Comments are removed, string literals are blanked and triple-quoted strings are replaced
//! before a line is scanned. The scan of a line stops once it has examined more than
//! `STEPS_PER_CHARACTER` characters per character of the line, so the work on a file is linear in
//! its length whatever the input.
#![no_std]

extern crate alloc;

mod bound;
mod chars;
mod declarations;
mod keywords;
mod lexer;
mod python_alnum;
mod triple;

use alloc::{string::String, vec::Vec};

pub use bound::{within_bound, STEPS_PER_CHARACTER};
use chars::{split_lines, strip};
pub use declarations::{count_declarations, LineDeclarations};

/// The declarations of every line of the Scala source `text` (line breaks already `\n`), or why
/// the source cannot be read (a triple-quoted string that is not closed, opens inside an
/// interpolated expression, or names a case or heading).
pub fn declaration_lines(text: &str) -> Result<Vec<LineDeclarations>, String> {
  let source: Vec<char> = text.chars().collect();
  let blanked = triple::blank_triple_quoted(&source)?;
  let mut in_block = false;
  let mut lines = Vec::new();
  for raw in split_lines(&blanked) {
    let (code, still_in_block) = lexer::strip_line(raw, in_block);
    in_block = still_in_block;
    let rest: String = strip(&lexer::blank_strings(&code)).iter().collect();
    lines.push(count_declarations(&rest));
  }
  Ok(lines)
}
