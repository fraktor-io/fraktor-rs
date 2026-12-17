//! Suppression comments are forbidden (#1044).
//!
//! The checker has no way to turn a rule off. A comment that asks for it,
//! such as `// syn-check: allow(<rule>) -- <reason>`, suppresses nothing and
//! is itself a violation, whatever rule or reason it names. A finding is
//! fixed by changing the structure the rule is about.

use crate::{position::Position, source_file::SourceFile};

/// The rule id under which a suppression comment is reported. It runs on
/// every file whatever rules are selected.
pub(crate) const SUPPRESSION_RULE: &str = "suppression";

const MARKER: &str = "syn-check:";

/// The comment openers a marker may follow, longest first.
const OPENERS: [&str; 6] = ["///", "//!", "//", "/**", "/*!", "/*"];

pub(crate) const MESSAGE: &str = "syn-check の抑制コメントは使えない（#1044）。抑制は効かない。規則の目的に合う構造（モジュールの置き方、名前、参照の仕方）に直すこと";

pub(crate) const HELP: &str = "Delete the `syn-check:` suppression comment and fix the underlying structural violation reported by the rule directly.";

/// Where `file` asks the checker to turn a rule off: every comment, line or
/// block, doc or plain, own line or trailing, whose text starts with
/// `syn-check:` in any letter case. A line of a block comment that spans
/// several lines has no opener in front of it, so a line whose text, after
/// spaces and an optional leading `*`, starts with the marker counts too.
pub(crate) fn find(file: &SourceFile) -> Vec<Position> {
  let mut found = Vec::new();
  for (index, line) in file.text().lines().enumerate() {
    let lowered = line.to_ascii_lowercase();
    if let Some(column) = block_line_marker(&lowered) {
      found.push(Position::new(index + 1, line[..column].chars().count() + 1));
      continue;
    }
    let mut from = 0;
    while let Some(offset) = lowered[from..].find(MARKER) {
      let at = from + offset;
      let before = lowered[..at].trim_end();
      if let Some(opener) = OPENERS.iter().find(|opener| before.ends_with(**opener)) {
        let opener_start = before.len() - opener.len();
        found.push(Position::new(index + 1, line[..opener_start].chars().count() + 1));
        break;
      }
      from = at + MARKER.len();
    }
  }
  found
}

/// The byte offset of the line's text when that text, after spaces and an
/// optional leading `*`, starts with the marker: a line inside a block
/// comment that spans several lines.
fn block_line_marker(lowered: &str) -> Option<usize> {
  let text = lowered.trim_start();
  let body = text.strip_prefix('*').map_or(text, str::trim_start);
  body.starts_with(MARKER).then(|| lowered.len() - text.len())
}
