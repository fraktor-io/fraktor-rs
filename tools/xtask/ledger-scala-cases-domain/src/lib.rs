// SPDX-License-Identifier: Apache-2.0
//! The ScalaTest declarations on each line of a Pekko Scala original, as the ledger reads them
//! (#1183).
//!
//! Triple-quoted strings are replaced across the file, then each line has its comments removed
//! and its string literals blanked before it is scanned. The triple-quote pass and the scan of
//! each line stop once they have examined more than eight characters per character of their
//! input, and the other passes read each character once, so the work on a file is linear in its
//! length whatever the input.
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

use chars::{split_lines, strip};
use declarations::count_declarations;
pub use declarations::LineDeclarations;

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
