// SPDX-License-Identifier: Apache-2.0
//! The module files that a Rust file declares with `mod <name>;`, and what `Cargo.toml` says of the
//! integration tests.

use alloc::{string::String, vec::Vec};

use super::{
  cfg::{blank_disabled_code, mods},
  text::{
    attribute_bracket, attributes_start, mask, matching, skip_space, starts, string, top_level_items, AttributeForm,
  },
};

/// A `mod <name>;`, with the inline modules around it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChildModule {
  /// The outermost inline module has a `#[path]`, which starts at the directory of the file.
  /// Without one the way starts at the directory for the modules of the file.
  pub from_file_directory: bool,
  /// What the inline modules add to the way: a `#[path]` or a name for each.
  pub directories:         Vec<String>,
  pub name:                String,
}

/// What `Cargo.toml` says of the integration tests.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TestTargets {
  pub autotests: bool,
  /// The `path` of each `[[test]]`.
  pub paths:     Vec<String>,
}

fn escaped(rest: &[char]) -> Option<(Option<char>, usize)> {
  let digits =
    |start: usize, most: usize| rest[start..].iter().take(most).take_while(|c| c.is_ascii_hexdigit()).count();
  let code =
    |start: usize, end: usize| u32::from_str_radix(&string(&rest[start..end]), 16).ok().and_then(char::from_u32);
  match rest.first()? {
    | 'x' if digits(1, 2) == 2 => Some((code(1, 3), 3)),
    | 'u' if starts(rest, 1, "{") => {
      let end = 2 + digits(2, 6);
      starts(rest, end, "}").then(|| (code(2, end), end + 1))
    },
    | '\n' => Some((None, skip_space(rest, 1))),
    | 'n' => Some((Some('\n'), 1)),
    | 't' => Some((Some('\t'), 1)),
    | 'r' => Some((Some('\r'), 1)),
    | '0' => Some((Some('\0'), 1)),
    | c @ ('\\' | '\'' | '"') => Some((Some(*c), 1)),
    | _ => None,
  }
}

fn unescape(text: &[char]) -> String {
  let (mut value, mut at) = (String::new(), 0);
  while at < text.len() {
    let escape = if text[at] == '\\' { escaped(&text[at + 1..]) } else { None };
    let (c, length) = escape.map_or((Some(text[at]), 1), |(c, length)| (c, length + 1));
    value.extend(c);
    at += length;
  }
  value
}

/// The string literal that starts at `start`, and the place after it.
fn string_literal(source: &[char], start: usize) -> Option<(String, usize)> {
  if starts(source, start, "r") {
    let hashes = source[start + 1..].iter().take_while(|c| **c == '#').count();
    let open = start + 1 + hashes;
    if !starts(source, open, "\"") {
      return None;
    }
    let closes =
      |at: &usize| source[*at] == '"' && source[at + 1..].iter().take_while(|c| **c == '#').count() >= hashes;
    let close = (open + 1..source.len()).find(closes)?;
    return Some((string(&source[open + 1..close]), close + 1 + hashes));
  }
  if !starts(source, start, "\"") {
    return None;
  }
  let mut end = start + 1;
  while *source.get(end)? != '"' {
    end += if source[end] == '\\' { 2 } else { 1 };
  }
  Some((unescape(&source[start + 1..end]), end + 1))
}

/// The value of the first `#[path = ".."]` between `start` and `end`.
fn path_attribute(masked: &[char], source: &[char], start: usize, end: usize) -> Option<String> {
  let value = (start..end).find_map(|at| {
    let name = skip_space(masked, attribute_bracket(masked, at, AttributeForm::Outer)? + 1);
    let equals = starts(masked, name, "path").then(|| skip_space(masked, name + 4))?;
    (equals < end && starts(masked, equals, "=")).then(|| skip_space(source, equals + 1))
  })?;
  let (path, after) = string_literal(source, value)?;
  starts(source, skip_space(source, after), "]").then_some(path)
}

fn collect(masked: &[char], source: &[char], span: (usize, usize), outer: &ChildModule, found: &mut Vec<ChildModule>) {
  let (start, end) = span;
  for (item_start, item_end) in top_level_items(&masked[start..end]) {
    let (item_start, item_end) = (start + item_start, start + item_end);
    for head in mods(&masked[item_start..end.min(item_end + 1)]) {
      let name = string(&masked[item_start + head.name.0..item_start + head.name.1]);
      let open = item_start + head.open;
      if masked[open] == ';' {
        found.push(ChildModule { name, ..outer.clone() });
        continue;
      }
      let path = path_attribute(masked, source, attributes_start(masked, item_start + head.start), open);
      let mut inner = outer.clone();
      inner.from_file_directory |= outer.directories.is_empty() && path.is_some();
      inner.directories.push(path.unwrap_or(name));
      collect(masked, source, (open + 1, matching(masked, open)), &inner, found);
    }
  }
}

/// The module files that the source of a Rust file declares, without those that no build has.
pub fn child_modules(source: &[char]) -> Vec<ChildModule> {
  let masked = blank_disabled_code(mask(source));
  let file =
    ChildModule { from_file_directory: false, directories: Vec::new(), name: String::new() };
  let mut found = Vec::new();
  collect(&masked, source, (0, masked.len()), &file, &mut found);
  found
}

/// The value of `<key> = <value>` on a line.
fn setting<'a>(line: &'a str, key: &str) -> Option<&'a str> {
  line.trim().strip_prefix(key)?.trim_start().strip_prefix('=').map(str::trim_start)
}

fn quoted_path(line: &str) -> Option<&str> {
  let path = setting(line, "path")?.strip_prefix('"')?.strip_suffix('"')?;
  (!path.is_empty() && !path.contains('"')).then_some(path)
}

fn turns_autotests_off(line: &str) -> bool {
  let rest = setting(line, "autotests").and_then(|value| value.strip_prefix("false")).map(str::trim_start);
  rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('#'))
}

pub fn test_targets(manifest: &str) -> TestTargets {
  let mut targets = TestTargets { autotests: true, paths: Vec::new() };
  let mut section = "";
  for line in manifest.lines() {
    if line.trim().starts_with('[') {
      section = line.trim();
    } else if section == "[package]" && turns_autotests_off(line) {
      targets.autotests = false;
    } else if section == "[[test]]" {
      targets.paths.extend(quoted_path(line).map(String::from));
    }
  }
  targets
}
