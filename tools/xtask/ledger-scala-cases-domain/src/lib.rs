// SPDX-License-Identifier: Apache-2.0
//! The ScalaTest cases of a Pekko Scala original, as the ledger reads them (#1183).
//!
//! Triple-quoted strings are replaced across the file, then each line has its comments removed
//! and its string literals blanked before it is scanned and matched (`line_verdicts`), and the
//! line verdicts are folded into the cases (`read_scala_cases`). The triple-quote pass, the
//! declaration scan of each line and each matcher of the grammar on a line stop once they have
//! examined more characters per character of their input than a `StepsPerCharacter` bound allows,
//! and the file is then unreadable. The other passes read each character once and a heading looks
//! each of its names up once, so the work on a file is linear in its length, up to the logarithm
//! of the number of bindings in scope, whatever the input.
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
mod read;
mod triple;

use alloc::{collections::BTreeSet, string::String, vec::Vec};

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

/// The cases of a Scala original. Each heading is held once, and a case names its heading by
/// its index in `headings`, so a long heading over many cases is not copied for each of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadCases {
  /// `<text> must` or `<text> should`, once each.
  pub headings: Vec<String>,
  /// The index of the case's heading block's heading, or `None` outside a heading block, and the
  /// case's name.
  pub cases:    BTreeSet<(Option<usize>, String)>,
}

/// The cases of a Scala original, or why the file cannot be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScalaCases {
  Read(ReadCases),
  Unreadable(String),
}

/// Read the cases of the Scala source `text` (line breaks already `\n`) within `bound`.
///
/// The source is unreadable when any declaration uses a grammar this reader does not cover
/// (triple-quoted or interpolated names, a heading other than `must` or `should`, a case body
/// other than `in {`, `in within(...) {` or `in assertAllStagesStopped {`, a declaration over
/// several lines or beside another one, helpers with `in {` or `should {`, a nested heading, a
/// duplicate case), when a pass would examine more characters than `bound` allows, when no case is
/// declared at all (the cases are inherited or generated), and with `require_heading` when a case
/// lies outside a heading block.
pub fn read_scala_cases(text: &str, require_heading: bool, bound: StepsPerCharacter) -> ScalaCases {
  read::read(text, require_heading, bound)
}
