// SPDX-License-Identifier: Apache-2.0
//! What each line of a Pekko Scala original declares, as the ledger reads it (#1183).
//!
//! Triple-quoted strings are replaced across the file, then each line has its comments removed
//! and its string literals blanked before it is scanned and matched. The triple-quote pass, the
//! declaration scan of each line and each matcher of the grammar on a line stop once they have
//! examined more characters per character of their input than a `StepsPerCharacter` bound allows,
//! and the reading then stops. The other passes read each character once, so the work on a file
//! is linear in its length whatever the input.
#![no_std]

extern crate alloc;

mod bound;
mod chars;
mod decision;
mod declarations;
mod grammar;
mod keywords;
mod lexer;
mod lines;
mod python_alnum;
mod triple;

use alloc::{string::String, vec::Vec};

pub use bound::StepsPerCharacter;
use chars::{split_lines, strip};
use declarations::count_declarations;
pub use declarations::LineDeclarations;
pub use lines::{line_verdicts, LineKind, LineVerdict, Lines};

/// The declarations of every line of the Scala source `text` (line breaks already `\n`), read
/// within `bound`, or why the source cannot be read (a triple-quoted string that is not closed,
/// opens inside an interpolated expression, or names a case or heading, or the triple-quote pass
/// would pass the bound).
pub fn declaration_lines(text: &str, bound: StepsPerCharacter) -> Result<Vec<LineDeclarations>, String> {
  let source: Vec<char> = text.chars().collect();
  let blanked = triple::blank_triple_quoted(&source, bound)?;
  let mut in_block = false;
  let mut lines = Vec::new();
  for raw in split_lines(&blanked.text) {
    let (code, still_in_block) = lexer::strip_line(raw, in_block);
    in_block = still_in_block;
    let rest: String = strip(&lexer::blank_strings(&code)).iter().collect();
    lines.push(count_declarations(&rest, bound));
  }
  Ok(lines)
}
