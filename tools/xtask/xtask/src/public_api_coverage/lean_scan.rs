// SPDX-License-Identifier: Apache-2.0
//! Lean 4 proof source scanner and `tools/lean/targets/*.json` validator.
//!
//! Mirrors `scripts/lean_proof_source.py` and `scripts/lean_verify_ci.py::load_targets`.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
};

use serde_json::Value;

pub(super) const TARGETS_DIR: &str = "tools/lean/targets";
const TARGET_KEYS: [&str; 9] =
  ["rust_paths", "lean_paths", "axioms_file", "depends_on", "extract", "src_dir", "roots", "default_target", "group"];
const INTERPOLATED_PREFIXES: [&str; 6] = ["s!", "m!", "f!", "println!", "dbg_trace", "throwError"];
const AMBIGUOUS_INTERPOLATION: &str = "ambiguous string interpolation";

#[derive(Clone, Debug)]
pub(super) struct LeanProofs {
  pub(super) theorems: BTreeSet<String>,
  pub(super) forbidden: Vec<String>,
}

fn is_lean_letter(ch: char) -> bool {
  let u = ch as u32;
  ch.is_ascii_alphabetic()
    || ch == '_'
    || (0x0391..=0x039f).contains(&u)
    || (0x03a1..=0x03a2).contains(&u)
    || (0x03a4..=0x03a9).contains(&u)
    || (0x03b1..=0x03ba).contains(&u)
    || (0x03bc..=0x03fb).contains(&u)
    || (0x1f00..=0x1ffe).contains(&u)
    || (0x2100..=0x214f).contains(&u)
    || (0x1d49c..=0x1d59f).contains(&u)
    || (0x00c0..=0x00d6).contains(&u)
    || (0x00d8..=0x00f6).contains(&u)
    || (0x00f8..=0x017f).contains(&u)
}

fn is_lean_continuation(ch: char) -> bool {
  let u = ch as u32;
  is_lean_letter(ch)
    || ch.is_ascii_digit()
    || matches!(ch, '\'' | '!' | '?')
    || (0x2080..=0x2089).contains(&u)
    || (0x2090..=0x209c).contains(&u)
    || (0x1d62..=0x1d6a).contains(&u)
    || u == 0x2c7c
}

fn scan_name_part(chars: &[char], start: usize) -> Option<usize> {
  if start >= chars.len() {
    return None;
  }
  if chars[start] == '«' {
    let mut i = start + 1;
    while i < chars.len() && chars[i] != '»' {
      i += 1;
    }
    return (i < chars.len()).then_some(i + 1);
  }
  if is_lean_letter(chars[start]) {
    let mut i = start + 1;
    while i < chars.len() && is_lean_continuation(chars[i]) {
      i += 1;
    }
    return Some(i);
  }
  None
}

fn scan_name(chars: &[char], start: usize, allow_backtick: bool) -> Option<usize> {
  let pos = if allow_backtick && chars.get(start) == Some(&'`') { start + 1 } else { start };
  let mut end = scan_name_part(chars, pos)?;
  while chars.get(end) == Some(&'.') {
    let Some(next_end) = scan_name_part(chars, end + 1) else { break };
    end = next_end;
  }
  Some(end)
}

fn blank_chars(code: &mut [char], start: usize, end: usize) {
  for ch in &mut code[start..end] {
    if *ch != '\n' {
      *ch = ' ';
    }
  }
}

fn block_end(chars: &[char], start: usize) -> usize {
  let mut depth = 1usize;
  let mut i = start;
  while i < chars.len() && depth > 0 {
    if i + 1 < chars.len() && chars[i] == '/' && chars[i + 1] == '-' {
      depth += 1;
      i += 2;
    } else if i + 1 < chars.len() && chars[i] == '-' && chars[i + 1] == '/' {
      depth -= 1;
      i += 2;
    } else {
      i += 1;
    }
  }
  i
}

fn has_possible_proof_keyword(slice: &[char]) -> bool {
  let keywords = ["sorryAx", "sorry", "admit", "axiom"];
  for i in 0..slice.len() {
    if i > 0 && is_lean_continuation(slice[i - 1]) {
      continue;
    }
    for kw in keywords {
      let klen = kw.len();
      if i + klen <= slice.len()
        && slice[i..i + klen].iter().zip(kw.chars()).all(|(a, b)| *a == b)
        && (i + klen == slice.len() || !is_lean_continuation(slice[i + klen]))
      {
        return true;
      }
    }
  }
  false
}

fn mask_string(
  chars: &[char],
  code: &mut [char],
  markers: &mut BTreeSet<String>,
  start: usize,
  interpolated: bool,
) -> usize {
  let mut i = start;
  let mut segment = start;
  let mut brace_start = start;
  let mut braces = 0usize;
  while i < chars.len() && chars[i] != '"' {
    if chars[i] == '\\' {
      i = (i + 2).min(chars.len());
      continue;
    }
    if chars[i] == '{' {
      if interpolated {
        blank_chars(code, segment, i);
        i = mask_code(chars, code, markers, i + 1, true);
        segment = i;
        continue;
      }
      if braces == 0 {
        brace_start = i + 1;
      }
      braces += 1;
    } else if chars[i] == '}' && braces > 0 {
      braces -= 1;
      if braces == 0 && has_possible_proof_keyword(&chars[brace_start..i]) {
        markers.insert(AMBIGUOUS_INTERPOLATION.to_owned());
      }
    }
    i += 1;
  }
  if braces > 0 {
    markers.insert(AMBIGUOUS_INTERPOLATION.to_owned());
  }
  blank_chars(code, segment, i.min(chars.len()));
  (i + 1).min(chars.len())
}

fn scan_char_literal(chars: &[char], start: usize) -> Option<usize> {
  if chars.get(start) != Some(&'\'') {
    return None;
  }
  if chars.get(start + 1) == Some(&'\\') {
    if chars.get(start + 2) == Some(&'x')
      && chars.get(start + 3).is_some_and(char::is_ascii_hexdigit)
      && chars.get(start + 4).is_some_and(char::is_ascii_hexdigit)
      && chars.get(start + 5) == Some(&'\'')
    {
      return Some(start + 6);
    }
    if chars.get(start + 2).is_some_and(|c| *c != '\n') && chars.get(start + 3) == Some(&'\'') {
      return Some(start + 4);
    }
    return None;
  }
  if let Some(&c) = chars.get(start + 1) {
    if c != '\\' && c != '\'' && c != '\n' && chars.get(start + 2) == Some(&'\'') {
      return Some(start + 3);
    }
  }
  None
}

fn scan_raw_string_prefix(chars: &[char], start: usize) -> Option<(usize, usize)> {
  if chars.get(start) != Some(&'r') {
    return None;
  }
  let mut i = start + 1;
  while chars.get(i) == Some(&'#') {
    i += 1;
  }
  (chars.get(i) == Some(&'"')).then_some((i - start - 1, i + 1))
}

fn mask_code(chars: &[char], code: &mut [char], markers: &mut BTreeSet<String>, mut i: usize, in_hole: bool) -> usize {
  let mut depth = 0usize;
  let mut prev_token: Option<(String, usize)> = None;
  while i < chars.len() {
    if i + 1 < chars.len() && chars[i] == '-' && chars[i + 1] == '-' {
      let start = i;
      i += 2;
      while i < chars.len() && chars[i] != '\n' {
        i += 1;
      }
      blank_chars(code, start, i);
      continue;
    }
    if i + 1 < chars.len() && chars[i] == '/' && chars[i + 1] == '-' {
      let start = i;
      i = block_end(chars, i + 2);
      blank_chars(code, start, i);
      continue;
    }
    if let Some((hashes, body_start)) = scan_raw_string_prefix(chars, i) {
      let mut close = body_start;
      let mut found = None;
      while close < chars.len() {
        if chars[close] == '"' && close + hashes < chars.len() && (0..hashes).all(|k| chars[close + 1 + k] == '#') {
          found = Some(close);
          break;
        }
        close += 1;
      }
      let end_blank = found.unwrap_or(chars.len());
      blank_chars(code, body_start, end_blank);
      i = found.map_or(chars.len(), |pos| pos + 1 + hashes);
      prev_token = None;
      continue;
    }
    if chars[i] == '"' {
      let start = i;
      let interpolated = prev_token.as_ref().is_some_and(|(tok, end)| {
        INTERPOLATED_PREFIXES.contains(&tok.as_str()) && code[*end..start].iter().all(|c| c.is_whitespace())
      });
      i = mask_string(chars, code, markers, start + 1, interpolated);
      prev_token = None;
      continue;
    }
    if let Some(end) = scan_char_literal(chars, i) {
      blank_chars(code, i + 1, end - 1);
      prev_token = None;
      i = end;
      continue;
    }
    if let Some(end) = scan_name(chars, i, true) {
      let tok: String = chars[i..end].iter().collect();
      if tok.contains('«') {
        for ch in &mut code[i..end] {
          if *ch == '\n' {
            *ch = ' ';
          }
        }
      }
      prev_token = Some((tok, end));
      i = end;
      continue;
    }
    if in_hole && matches!(chars[i], '{' | '}') {
      if chars[i] == '}' && depth == 0 {
        return i + 1;
      }
      if chars[i] == '{' {
        depth += 1;
      } else {
        depth -= 1;
      }
      prev_token = None;
      i += 1;
      continue;
    }
    i += 1;
  }
  chars.len()
}

fn name_parts(name: &str) -> Vec<String> {
  let chars: Vec<char> = name.chars().collect();
  let mut parts = Vec::new();
  let mut i = 0;
  while i < chars.len() {
    if let Some(end) = scan_name_part(&chars, i) {
      parts.push(chars[i..end].iter().collect());
      i = end;
    } else {
      i += 1;
    }
  }
  parts
}

fn matches_axiom_signature(chars: &[char], pos: usize) -> bool {
  let mut i = pos;
  if i >= chars.len() || !chars[i].is_whitespace() {
    return false;
  }
  while i < chars.len() && chars[i].is_whitespace() {
    i += 1;
  }
  let Some(name_end) = scan_name(chars, i, false) else { return false };
  let mut j = name_end;
  while j < chars.len() && chars[j].is_whitespace() {
    j += 1;
  }
  match chars.get(j) {
    | Some(':' | '(' | '[' | '{' | '⦃') => true,
    | Some('.') => chars.get(j + 1) == Some(&'{'),
    | _ => false,
  }
}

fn add_forbidden_markers(code: &[char], markers: &mut BTreeSet<String>) {
  let mut i = 0;
  while i < code.len() {
    if let Some(end) = scan_name(code, i, true) {
      let name: String = code[i..end].iter().collect();
      if name.contains("sorryAx") && name_parts(&name).iter().any(|p| p == "sorryAx" || p == "«sorryAx»") {
        markers.insert("sorryAx".to_owned());
      } else if name == "sorry"
        || name == "admit"
        || (name == "axiom" && (i == 0 || code[i - 1] != '.') && matches_axiom_signature(code, end))
      {
        markers.insert(name);
      }
      i = end;
    } else {
      i += 1;
    }
  }
}

fn extract_theorems(code: &str) -> BTreeSet<String> {
  let mut theorems = BTreeSet::new();
  let modifiers = ["public", "private", "protected", "noncomputable", "nonrec"];
  let chars: Vec<char> = code.chars().collect();
  let mut line_start = 0;
  while line_start < chars.len() {
    let mut line_end = line_start;
    while line_end < chars.len() && chars[line_end] != '\n' {
      line_end += 1;
    }
    let mut i = line_start;
    while i < line_end && matches!(chars[i], ' ' | '\t') {
      i += 1;
    }
    // Skip zero or more `@[...]` attributes (which may span whitespace, including newlines, after `]`).
    while i + 1 < chars.len() && chars[i] == '@' && chars[i + 1] == '[' {
      i += 2;
      while i < chars.len() && chars[i] != ']' {
        i += 1;
      }
      if i < chars.len() {
        i += 1;
      }
      while i < chars.len() && chars[i].is_whitespace() {
        i += 1;
      }
    }
    // Skip modifiers.
    while let Some(word_end) = scan_name_part(&chars, i) {
      let word: String = chars[i..word_end].iter().collect();
      if modifiers.contains(&word.as_str()) && word_end < chars.len() && chars[word_end].is_whitespace() {
        i = word_end;
        while i < chars.len() && chars[i].is_whitespace() {
          i += 1;
        }
      } else {
        break;
      }
    }
    if let Some(kw_end) = scan_name_part(&chars, i) {
      let kw: String = chars[i..kw_end].iter().collect();
      if (kw == "theorem" || kw == "lemma") && kw_end < chars.len() && chars[kw_end].is_whitespace() {
        let mut j = kw_end;
        while j < chars.len() && chars[j].is_whitespace() {
          j += 1;
        }
        if let Some(name_end) = scan_name(&chars, j, false) {
          theorems.insert(chars[j..name_end].iter().collect());
        }
      }
    }
    line_start = (line_end + 1).min(chars.len());
  }
  theorems
}

fn mask_source(text: &str) -> (Vec<char>, BTreeSet<String>) {
  let chars: Vec<char> = text.chars().collect();
  let mut masked = chars.clone();
  let mut markers = BTreeSet::new();
  mask_code(&chars, &mut masked, &mut markers, 0, false);
  (masked, markers)
}

/// Returns the 1-based line of each name token of `text` that is exactly `wanted`, outside comments
/// and literals. `Foo.omega` and `omega'` are other names than `omega`.
pub(crate) fn lines_of_name(text: &str, wanted: &str) -> Vec<usize> {
  let (code, _) = mask_source(text);
  let mut lines = Vec::new();
  let mut line = 1;
  let mut i = 0;
  while i < code.len() {
    let end = scan_name(&code, i, true).unwrap_or(i + 1);
    if code[i..end].iter().copied().eq(wanted.chars()) {
      lines.push(line);
    }
    line += code[i..end].iter().filter(|c| **c == '\n').count();
    i = end;
  }
  lines
}

pub(super) fn read_lean_proofs(path: &Path) -> Result<LeanProofs, String> {
  let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
  let (masked, mut markers) = mask_source(&text);
  add_forbidden_markers(&masked, &mut markers);
  let code: String = masked.into_iter().collect();
  Ok(LeanProofs { theorems: extract_theorems(&code), forbidden: markers.into_iter().collect() })
}

pub(super) fn load_lean_patterns(root: &Path) -> Result<Vec<String>, String> {
  let dir = root.join(TARGETS_DIR);
  if !dir.is_dir() {
    return Err(format!("missing {}", dir.display()));
  }
  let mut files = Vec::new();
  for entry in fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
    let path = entry.map_err(|e| e.to_string())?.path();
    if path.extension().is_some_and(|e| e == "json") {
      files.push(path);
    }
  }
  files.sort();
  if files.is_empty() {
    return Err(format!("{}: no target files", dir.display()));
  }

  let mut targets: BTreeMap<String, (Vec<String>, Vec<String>)> = BTreeMap::new();
  for path in files {
    let rel_display = path.strip_prefix(root).unwrap_or(&path).to_string_lossy().replace('\\', "/");
    let text = fs::read_to_string(&path).map_err(|e| format!("failed to read {rel_display}: {e}"))?;
    let value: Value = serde_json::from_str(&text).map_err(|e| format!("failed to read {rel_display}: {e}"))?;
    let Some(map) = value.as_object() else {
      return Err(format!("{rel_display}: root must be a JSON object"));
    };
    let mut unknown: Vec<String> = map.keys().filter(|k| !TARGET_KEYS.contains(&k.as_str())).cloned().collect();
    unknown.sort();
    if !unknown.is_empty() {
      let formatted = unknown.iter().map(|k| format!("'{k}'")).collect::<Vec<_>>().join(", ");
      return Err(format!("{rel_display}: unknown keys [{formatted}]; the target name is the file name"));
    }
    let name = path.file_stem().and_then(|s| s.to_str()).unwrap_or("").to_owned();
    let check_str_list =
      |key: &str, default: Option<Vec<String>>, require_non_empty: bool| -> Result<Vec<String>, String> {
        let Some(val) = map.get(key) else {
          return default.ok_or_else(|| format!("{rel_display}: {key} must be a list of non-empty strings"));
        };
        let Some(arr) = val.as_array() else {
          return Err(format!("{rel_display}: {key} must be a list of non-empty strings"));
        };
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
          let Some(s) = item.as_str().filter(|s| !s.is_empty()) else {
            return Err(format!("{rel_display}: {key} must be a list of non-empty strings"));
          };
          out.push(s.to_owned());
        }
        if require_non_empty && out.is_empty() {
          return Err(format!("{rel_display}: {key} must be a list of non-empty strings"));
        }
        Ok(out)
      };
    let _rust_paths = check_str_list("rust_paths", None, false)?;
    let lean_paths = check_str_list("lean_paths", None, false)?;
    let depends_on = check_str_list("depends_on", Some(Vec::new()), false)?;
    let _roots = check_str_list("roots", Some(vec![name.clone()]), true)?;
    if map.get("src_dir").is_some_and(|v| !v.is_string()) || map.get("default_target").is_some_and(|v| !v.is_boolean())
    {
      return Err(format!("{rel_display}: src_dir must be a string and default_target a boolean"));
    }
    targets.insert(name, (lean_paths, depends_on));
  }
  for (name, (_, deps)) in &targets {
    for dep in deps {
      if dep == name || !targets.contains_key(dep) {
        return Err(format!("{TARGETS_DIR}/{name}.json: invalid depends_on '{dep}'"));
      }
    }
  }
  Ok(targets.into_values().flat_map(|(paths, _)| paths).collect())
}

pub(super) fn fnmatch_case(text: &str, pattern: &str) -> bool {
  let txt: Vec<char> = text.chars().collect();
  let pat: Vec<char> = pattern.chars().collect();
  fnmatch_slice(&txt, &pat)
}

fn fnmatch_slice(txt: &[char], pat: &[char]) -> bool {
  let (mut ti, mut pi) = (0, 0);
  while pi < pat.len() {
    match pat[pi] {
      | '*' => {
        while pi < pat.len() && pat[pi] == '*' {
          pi += 1;
        }
        if pi == pat.len() {
          return true;
        }
        for k in ti..=txt.len() {
          if fnmatch_slice(&txt[k..], &pat[pi..]) {
            return true;
          }
        }
        return false;
      },
      | '?' => {
        if ti >= txt.len() {
          return false;
        }
        ti += 1;
        pi += 1;
      },
      | '[' => {
        if ti >= txt.len() {
          return false;
        }
        let mut j = pi + 1;
        let negate = j < pat.len() && matches!(pat[j], '!' | '^');
        if negate {
          j += 1;
        }
        if j < pat.len() && pat[j] == ']' {
          j += 1;
        }
        while j < pat.len() && pat[j] != ']' {
          j += 1;
        }
        if j >= pat.len() {
          if txt[ti] != '[' {
            return false;
          }
          ti += 1;
          pi += 1;
        } else {
          let class = &pat[pi + 1 + usize::from(negate)..j];
          let matched = match_char_class(txt[ti], class);
          if matched == negate {
            return false;
          }
          ti += 1;
          pi = j + 1;
        }
      },
      | c => {
        if ti >= txt.len() || txt[ti] != c {
          return false;
        }
        ti += 1;
        pi += 1;
      },
    }
  }
  ti == txt.len()
}

fn match_char_class(ch: char, class: &[char]) -> bool {
  let mut i = 0;
  while i < class.len() {
    if i + 2 < class.len() && class[i + 1] == '-' {
      if ch >= class[i] && ch <= class[i + 2] {
        return true;
      }
      i += 3;
    } else {
      if ch == class[i] {
        return true;
      }
      i += 1;
    }
  }
  false
}
