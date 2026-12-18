// SPDX-License-Identifier: Apache-2.0
//! Comments and string literals of one line, removed or blanked before the line is scanned.

use alloc::vec::Vec;

use crate::chars::{find, starts};

/// The code of one line: `//` and `/* */` comments removed, string literals kept.
/// Returns the code and whether a block comment is still open at the end of the line.
pub(crate) fn strip_line(line: &[char], mut in_block: bool) -> (Vec<char>, bool) {
  let (mut out, mut i, mut in_string) = (Vec::new(), 0, false);
  while i < line.len() {
    if in_block {
      match find(line, "*/", i) {
        | None => return (out, true),
        | Some(end) => {
          i = end + 2;
          in_block = false;
          continue;
        },
      }
    }
    let ch = line[i];
    if in_string {
      if ch == '\\' && i + 1 < line.len() {
        out.extend_from_slice(&line[i..i + 2]);
        i += 2;
        continue;
      }
      in_string = ch != '"';
      out.push(ch);
      i += 1;
    } else if ch == '"' {
      in_string = true;
      out.push(ch);
      i += 1;
    } else if starts(line, i, "/*") {
      in_block = true;
      i += 2;
    } else if starts(line, i, "//") {
      break;
    } else {
      out.push(ch);
      i += 1;
    }
  }
  (out, in_block)
}

/// The text with the contents of every string literal removed (`"abc"` becomes `""`).
pub(crate) fn blank_strings(text: &[char]) -> Vec<char> {
  let (mut out, mut in_string, mut i) = (Vec::new(), false, 0);
  while i < text.len() {
    let ch = text[i];
    if in_string {
      if ch == '\\' {
        i += 2;
        continue;
      }
      if ch == '"' {
        in_string = false;
        out.push('"');
      }
    } else {
      if ch == '"' {
        in_string = true;
      }
      out.push(ch);
    }
    i += 1;
  }
  out
}
