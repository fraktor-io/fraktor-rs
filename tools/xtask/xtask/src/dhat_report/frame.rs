// SPDX-License-Identifier: Apache-2.0
//! The frames of a call stack as the summary shows them.

/// Symbols of the allocator and the standard library, in builds without line numbers.
const PLUMBING_SYMBOLS: [&str; 9] =
  ["__rust", "alloc::", "core::", "std::", "dhat::", "<alloc::", "<core::", "<std::", "<dhat::"];

/// Source files of the same, in builds with line numbers. dhat keeps the last components only.
const PLUMBING_FILES: [&str; 9] = [
  "dhat-",
  "alloc/src/",
  "core/src/",
  "std/src/",
  "src/raw_vec/",
  "src/vec/",
  "collections/vec_deque/",
  "collections/btree/",
  "src/ops/",
];

/// The longest symbol to show, in characters.
const SYMBOL_LIMIT: usize = 160;

/// Splits `0x1046: name (dir/file.rs:1:2)` into the name and the location. dhat writes `???` for an
/// unknown file.
fn split(frame: &str) -> (&str, Option<&str>) {
  let named = match frame.split_once(": ") {
    | Some((address, rest)) if address.starts_with("0x") => rest,
    | _ => frame,
  };
  match named.strip_suffix(')').and_then(|named| named.rsplit_once(" (")) {
    | Some((symbol, location)) if location.starts_with("???") => (symbol, None),
    | Some((symbol, location)) => (symbol, Some(location)),
    | None => (named, None),
  }
}

fn is_plumbing(frame: &str) -> bool {
  let (symbol, location) = split(frame);
  PLUMBING_SYMBOLS.iter().any(|prefix| symbol.starts_with(prefix))
    || location.is_some_and(|location| PLUMBING_FILES.iter().any(|prefix| location.starts_with(prefix)))
}

/// `tell<Work>` or `tell::<Work>` without its type arguments. A symbol that starts with a type,
/// such as `<T>::new`, is kept as it is.
fn without_arguments(symbol: &str) -> &str {
  symbol.find('<').filter(|start| *start > 0).map_or(symbol, |start| symbol[..start].trim_end_matches("::"))
}

/// A frame as code in a cell of a Markdown table.
fn cell(frame: &str) -> String {
  let (symbol, location) = split(frame);
  let symbol = without_arguments(symbol);
  let mut text: String = symbol.chars().take(SYMBOL_LIMIT).collect();
  if text.len() < symbol.len() {
    text.push('…');
  }
  if let Some(location) = location {
    text = format!("{text} ({location})");
  }
  format!("`{}`", text.replace('`', "'").replace('|', "\\|"))
}

/// The `limit` innermost frames below the allocator, or of the whole stack when it has no others.
pub(super) fn shown(frames: &[String], limit: usize) -> Vec<String> {
  let start = frames.iter().position(|frame| !is_plumbing(frame)).unwrap_or(0);
  frames[start..].iter().take(limit).map(|frame| cell(frame)).collect()
}
