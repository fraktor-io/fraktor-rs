// SPDX-License-Identifier: Apache-2.0
//! Quint `.qnt` declaration scanner and `quint-verify/*.json` registry loader.
use std::{collections::BTreeSet, fs, path::Path};

use serde_json::Value;

pub(super) fn strip_qnt_comments(text: &str) -> String {
  let bytes = text.as_bytes();
  let mut out = String::with_capacity(text.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
      let start = i;
      i += 2;
      while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
        i += 1;
      }
      if i + 1 < bytes.len() {
        i += 2;
      } else {
        i = bytes.len();
      }
      let newlines = bytes[start..i].iter().filter(|&&b| b == b'\n').count();
      if newlines > 0 {
        for _ in 0..newlines {
          out.push('\n');
        }
      } else {
        out.push(' ');
      }
    } else if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
      while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
      }
    } else {
      let ch = text[i..].chars().next().unwrap();
      out.push(ch);
      i += ch.len_utf8();
    }
  }
  out
}

pub(super) fn extract_qnt_symbols(path: &Path) -> Result<BTreeSet<String>, String> {
  let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
  let cleaned = strip_qnt_comments(&text);
  let mut symbols = BTreeSet::new();
  let line_starts = std::iter::once(0).chain(cleaned.match_indices('\n').map(|(i, _)| i + 1));
  for line_start in line_starts {
    let mut rest = cleaned[line_start..].trim_start_matches(|c: char| c.is_whitespace() && c != '\n');
    if let Some(after_pure) = rest.strip_prefix("pure") {
      if after_pure.starts_with(char::is_whitespace) {
        rest = after_pure.trim_start();
      }
    }
    let after_kw = ["val", "action", "def", "run"]
      .iter()
      .find_map(|kw| rest.strip_prefix(kw).filter(|r| r.starts_with(char::is_whitespace)));
    let Some(after_kw) = after_kw else { continue };
    let ident_start = after_kw.trim_start();
    let mut chars = ident_start.chars();
    let Some(first) = chars.next() else { continue };
    if !(first.is_ascii_alphabetic() || first == '_') {
      continue;
    }
    let len = first.len_utf8()
      + chars.take_while(|c| c.is_ascii_alphanumeric() || *c == '_').map(char::len_utf8).sum::<usize>();
    if ident_start[len..].chars().next().is_some_and(|c| c.is_alphanumeric() || c == '_') {
      continue;
    }
    symbols.insert(ident_start[..len].to_owned());
  }
  Ok(symbols)
}

pub(super) fn load_quint_specs(root: &Path) -> Result<BTreeSet<String>, String> {
  let dir = root.join("quint-verify");
  let mut specs = BTreeSet::new();
  if !dir.is_dir() {
    return Ok(specs);
  }
  let mut entries = Vec::new();
  for entry in fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
    let path = entry.map_err(|e| e.to_string())?.path();
    if path.extension().is_some_and(|e| e == "json") {
      entries.push(path);
    }
  }
  entries.sort();
  for path in entries {
    let text = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    let value: Value = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
    let Some(map) = value.as_object() else {
      return Err(format!("{}: expected a JSON object", path.display()));
    };
    let Some(spec) = map.get("spec").and_then(Value::as_str) else {
      return Err(format!("{}: expected a spec path", path.display()));
    };
    specs.insert(spec.to_owned());
  }
  Ok(specs)
}
