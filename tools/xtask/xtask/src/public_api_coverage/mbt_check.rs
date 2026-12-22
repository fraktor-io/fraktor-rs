// SPDX-License-Identifier: Apache-2.0
//! Per-registration MBT schema, layer, file-existence, and source-quality checks.
//!
//! Mirrors `scripts/check_mbt_gate.py` and `scripts/check_mbt_gate_scan.py` for the MBT axis.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
};

use serde_json::Value;
use unicode_normalization::UnicodeNormalization;

use crate::workspace_crates::{find_crate_for_path, WorkspaceCrate};

use super::rust_scan::{closing_index, has_fn_decl, lex_rust};

const VALID_LAYERS: [&str; 3] = ["domain", "io-adaptor", "runtime"];
const VALID_ROLES: [&str; 2] = ["negative", "positive"];
const VALID_MODES: [&str; 2] = ["fixture", "quint-connect"];
const REQUIRED_STR_FIELDS: [&str; 6] = ["spec", "source", "target", "test", "job", "step"];

#[derive(Clone, Debug)]
pub(super) struct ReplayEntry {
  pub(super) path: String,
  pub(super) data: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug)]
pub(super) struct Violation {
  pub(super) code: &'static str,
  pub(super) path: String,
  pub(super) detail: String,
}

#[derive(Clone, Debug)]
pub(super) struct CachedSourceQuality {
  pub(super) clean: String,
  pub(super) swallowed_matches: Vec<String>,
  pub(super) has_step_check: bool,
}

fn fail(violations: &mut Vec<Violation>, code: &'static str, path: &str, detail: impl Into<String>) {
  violations.push(Violation { code, path: path.to_owned(), detail: detail.into() });
}

fn non_empty_str<'a>(map: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
  map.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn py_repr_str(text: &str) -> String {
  let quote = if text.contains('\'') && !text.contains('"') { '"' } else { '\'' };
  let mut out = String::with_capacity(text.len() + 2);
  out.push(quote);
  for ch in text.chars() {
    match ch {
      | '\\' => out.push_str("\\\\"),
      | '\n' => out.push_str("\\n"),
      | '\r' => out.push_str("\\r"),
      | '\t' => out.push_str("\\t"),
      | c if c == quote => {
        out.push('\\');
        out.push(quote);
      },
      | c if (c as u32) < 0x20 || c as u32 == 0x7f => {
        out.push_str(&format!("\\x{:02x}", c as u32));
      },
      | c => out.push(c),
    }
  }
  out.push(quote);
  out
}

fn py_repr_value(value: &Value) -> String {
  match value {
    | Value::Null => "None".to_owned(),
    | Value::Bool(true) => "True".to_owned(),
    | Value::Bool(false) => "False".to_owned(),
    | Value::Number(n) => n.to_string(),
    | Value::String(s) => py_repr_str(s),
    | Value::Array(items) => {
      let inner = items.iter().map(py_repr_value).collect::<Vec<_>>().join(", ");
      format!("[{inner}]")
    },
    | Value::Object(map) => {
      let inner =
        map.iter().map(|(k, v)| format!("{}: {}", py_repr_str(k), py_repr_value(v))).collect::<Vec<_>>().join(", ");
      format!("{{{inner}}}")
    },
  }
}

fn py_repr_opt(value: Option<&Value>) -> String {
  value.map_or_else(|| "None".to_owned(), py_repr_value)
}

fn py_str_value(value: &Value) -> String {
  match value {
    | Value::String(s) => s.clone(),
    | other => py_repr_value(other),
  }
}

fn py_repr_str_list(items: &[&str]) -> String {
  let inner = items.iter().map(|s| py_repr_str(s)).collect::<Vec<_>>().join(", ");
  format!("[{inner}]")
}

pub(super) fn check_required_schema(entry: &ReplayEntry, violations: &mut Vec<Violation>) {
  let data = &entry.data;
  for field in REQUIRED_STR_FIELDS {
    if !data.get(field).and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty()) {
      fail(violations, "INVALID_SCHEMA", &entry.path, format!("missing or empty required field `{field}`"));
    }
  }
  let role = data.get("role");
  if !role.and_then(Value::as_str).is_some_and(|r| VALID_ROLES.contains(&r)) {
    fail(
      violations,
      "INVALID_SCHEMA",
      &entry.path,
      format!("`role` must be one of {}, got {}", py_repr_str_list(&VALID_ROLES), py_repr_opt(role)),
    );
  }
  let mode = data.get("mode");
  if !mode.and_then(Value::as_str).is_some_and(|m| VALID_MODES.contains(&m)) {
    fail(
      violations,
      "INVALID_SCHEMA",
      &entry.path,
      format!("`mode` must be one of {}, got {}", py_repr_str_list(&VALID_MODES), py_repr_opt(mode)),
    );
  }
  let has_pkg = data.get("package").and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty());
  let has_manifest = data.get("manifest").and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty());
  let invalid_unit = ["package", "manifest"].iter().any(|f| data.get(*f).is_some_and(|v| !v.is_string()));
  if has_pkg == has_manifest || invalid_unit {
    fail(violations, "INVALID_SCHEMA", &entry.path, "exactly one non-empty `package` or `manifest` is required");
  }
}

pub(super) fn check_layer_crate(entry: &ReplayEntry, violations: &mut Vec<Violation>) {
  let data = &entry.data;
  let Some(layer) = data.get("layer").and_then(Value::as_str).filter(|l| VALID_LAYERS.contains(l)) else {
    let raw = data.get("layer");
    fail(
      violations,
      "INVALID_LAYER",
      &entry.path,
      format!("`layer` must be one of {}, got {}", py_repr_str_list(&VALID_LAYERS), py_repr_opt(raw)),
    );
    return;
  };
  let Some(target_crate) = non_empty_str(data, "target_crate") else {
    let raw = data.get("target_crate");
    fail(violations, "LAYER_CRATE_MISMATCH", &entry.path, format!("unknown `target_crate`: {}", py_repr_opt(raw)));
    return;
  };
  let is_domain = target_crate.ends_with("-domain");
  let is_io = target_crate.starts_with("fraktor-actor-adaptor-");
  if layer == "domain" && !is_domain {
    fail(
      violations,
      "LAYER_CRATE_MISMATCH",
      &entry.path,
      format!("`layer: domain` requires `*-domain`, got {}", py_repr_str(target_crate)),
    );
  } else if layer == "io-adaptor" && !is_io {
    fail(
      violations,
      "LAYER_CRATE_MISMATCH",
      &entry.path,
      format!("`layer: io-adaptor` requires `fraktor-actor-adaptor-*`, got {}", py_repr_str(target_crate)),
    );
  } else if layer == "runtime" && (is_domain || is_io) {
    fail(
      violations,
      "LAYER_CRATE_MISMATCH",
      &entry.path,
      format!("`layer: runtime` cannot target {}", py_repr_str(target_crate)),
    );
  }
}

pub(super) fn check_negative_controls(
  entry: &ReplayEntry,
  replays: &BTreeMap<String, ReplayEntry>,
  violations: &mut Vec<Violation>,
) {
  if entry.data.get("role").and_then(Value::as_str) == Some("negative") {
    return;
  }
  let Some(controls) = entry.data.get("negative_controls").and_then(Value::as_array).filter(|c| !c.is_empty()) else {
    fail(
      violations,
      "MISSING_NEGATIVE_CONTROL",
      &entry.path,
      "`role: positive` requires non-empty `negative_controls`",
    );
    return;
  };
  let spec = entry.data.get("spec");
  for item in controls {
    let Some(ref_id) = item.as_str() else {
      fail(
        violations,
        "INVALID_NEGATIVE_CONTROL_REF",
        &entry.path,
        format!("negative control `{}` does not exist", py_str_value(item)),
      );
      continue;
    };
    let Some(target) = replays.get(ref_id) else {
      fail(
        violations,
        "INVALID_NEGATIVE_CONTROL_REF",
        &entry.path,
        format!("negative control `{ref_id}` does not exist"),
      );
      continue;
    };
    if target.data.get("role").and_then(Value::as_str) != Some("negative") {
      fail(
        violations,
        "INVALID_NEGATIVE_CONTROL_REF",
        &entry.path,
        format!("negative control `{ref_id}` must have `role: negative`"),
      );
    } else if target.data.get("spec") != spec {
      fail(
        violations,
        "INVALID_NEGATIVE_CONTROL_REF",
        &entry.path,
        format!("negative control `{ref_id}` targets different spec"),
      );
    }
  }
}

fn check_fixture_and_targets(entry: &ReplayEntry, root: &Path, violations: &mut Vec<Violation>) {
  let data = &entry.data;
  let fixture = data.get("fixture");
  let fixtures = data.get("fixtures");
  let generator = data.get("generator");
  if data.get("mode").and_then(Value::as_str) == Some("fixture") {
    let has_single = fixture.and_then(Value::as_str).is_some_and(|s| !s.is_empty());
    let has_multi = fixtures
      .and_then(Value::as_array)
      .is_some_and(|arr| !arr.is_empty() && arr.iter().all(|v| v.as_str().is_some_and(|s| !s.is_empty())));
    if !(has_single || has_multi) {
      fail(violations, "DEAD_REGISTRATION", &entry.path, "`mode: fixture` requires `fixture` or `fixtures`");
    }
    if !generator.and_then(Value::as_str).is_some_and(|s| !s.is_empty()) {
      fail(violations, "DEAD_REGISTRATION", &entry.path, "`mode: fixture` requires `generator`");
    }
  }
  if let Some(f) = fixture.and_then(Value::as_str).filter(|s| !s.is_empty()) {
    if !root.join(f).is_file() {
      fail(violations, "DEAD_REGISTRATION", &entry.path, format!("fixture does not exist: {}", py_repr_str(f)));
    }
  }
  if let Some(arr) = fixtures.and_then(Value::as_array) {
    for item in arr {
      let valid = item.as_str().filter(|s| !s.is_empty()).is_some_and(|s| root.join(s).is_file());
      if !valid {
        fail(violations, "DEAD_REGISTRATION", &entry.path, format!("fixture does not exist: {}", py_repr_value(item)));
      }
    }
  }
  if let Some(g) = generator.and_then(Value::as_str).filter(|s| !s.is_empty()) {
    if !root.join(g).is_file() {
      fail(violations, "DEAD_REGISTRATION", &entry.path, format!("generator does not exist: {}", py_repr_str(g)));
    }
  }
  if let Some(arr) = data.get("target_files").and_then(Value::as_array) {
    for item in arr {
      let valid = item.as_str().filter(|s| !s.is_empty()).is_some_and(|s| root.join(s).is_file());
      if !valid {
        fail(
          violations,
          "DEAD_REGISTRATION",
          &entry.path,
          format!("target_file does not exist: {}", py_repr_value(item)),
        );
      }
    }
  }
}

pub(super) fn check_replay_files_exist(
  entry: &ReplayEntry,
  root: &Path,
  raw_sources: &mut BTreeMap<String, String>,
  violations: &mut Vec<Violation>,
) {
  let data = &entry.data;
  match non_empty_str(data, "spec") {
    | Some(spec) if root.join(spec).is_file() => {},
    | _ => fail(
      violations,
      "DEAD_REGISTRATION",
      &entry.path,
      format!("spec does not exist: {}", py_repr_opt(data.get("spec"))),
    ),
  }
  match non_empty_str(data, "source") {
    | Some(source) if root.join(source).is_file() => {
      if data.get("role").and_then(Value::as_str) != Some("negative") {
        if let Some(test_name) = non_empty_str(data, "test") {
          let raw_leaf = test_name.rsplit("::").next().unwrap_or(test_name);
          let leaf: String = raw_leaf.strip_prefix("r#").unwrap_or(raw_leaf).nfc().collect();
          let src_text = raw_sources
            .entry(source.to_owned())
            .or_insert_with(|| fs::read_to_string(root.join(source)).unwrap_or_default().nfc().collect());
          if !has_fn_decl(src_text, &leaf) {
            fail(
              violations,
              "DEAD_REGISTRATION",
              &entry.path,
              format!("test function `{leaf}` not found in `{source}`"),
            );
          }
        }
      }
    },
    | _ => {
      fail(
        violations,
        "DEAD_REGISTRATION",
        &entry.path,
        format!("source does not exist: {}", py_repr_opt(data.get("source"))),
      );
    },
  }
  check_fixture_and_targets(entry, root, violations);
}

fn is_ident_byte(b: u8) -> bool {
  b.is_ascii_alphanumeric() || b == b'_'
}

fn contains_word_colon2(clean: &str, ident: &str) -> bool {
  let bytes = clean.as_bytes();
  let needle = ident.as_bytes();
  let mut i = 0;
  while i + needle.len() + 2 <= bytes.len() {
    if &bytes[i..i + needle.len()] == needle
      && (i == 0 || !is_ident_byte(bytes[i - 1]))
      && &bytes[i + needle.len()..i + needle.len() + 2] == b"::"
    {
      return true;
    }
    i += 1;
  }
  false
}

fn imports_target_crate(
  rel_source: &str,
  target_crate: Option<&str>,
  product_crates: &[WorkspaceCrate],
  clean: &str,
) -> bool {
  let Some(target) = target_crate.filter(|s| !s.is_empty()) else {
    return contains_word_colon2(clean, "crate") || clean.contains("fraktor_");
  };
  let crate_ident = target.replace('-', "_");
  if contains_word_colon2(clean, &crate_ident) {
    return true;
  }
  let in_same = find_crate_for_path(product_crates, rel_source).is_some_and(|(krate, _)| krate.name == target)
    || rel_source.starts_with(&format!("tools/{target}/"));
  in_same && contains_word_colon2(clean, "crate")
}

fn has_driver_impl(masked: &str) -> bool {
  let bytes = masked.as_bytes();
  let mut i = 0;
  while i + 4 < bytes.len() {
    if &bytes[i..i + 4] == b"impl" && (i == 0 || !is_ident_byte(bytes[i - 1])) && !is_ident_byte(bytes[i + 4]) {
      let mut j = i + 4;
      while j < bytes.len() && bytes[j] != b'{' {
        if j + 6 <= bytes.len()
          && &bytes[j..j + 6] == b"Driver"
          && !is_ident_byte(bytes[j - 1])
          && (j + 6 == bytes.len() || !is_ident_byte(bytes[j + 6]))
        {
          return true;
        }
        j += 1;
      }
      i = j;
    } else {
      i += 1;
    }
  }
  false
}

fn has_step_check_in_body(body: &str) -> bool {
  let bytes = body.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'?' && bytes.get(i + 1) == Some(&b';') {
      return true;
    }
    if (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') && (i == 0 || !is_ident_byte(bytes[i - 1])) {
      let start = i;
      while i < bytes.len() && is_ident_byte(bytes[i]) {
        i += 1;
      }
      let word = &body[start..i];
      if word == "Diverged" {
        return true;
      }
      if bytes.get(i) == Some(&b'!') && (word.starts_with("assert") || word == "panic" || word == "bail") {
        return true;
      }
      if word == "Err" {
        let mut j = i;
        while j < bytes.len() && bytes[j].is_ascii_whitespace() {
          j += 1;
        }
        if bytes.get(j) == Some(&b'(') {
          return true;
        }
      }
    } else {
      i += 1;
    }
  }
  false
}

fn has_verified_step_loop(masked: &str) -> bool {
  let bytes = masked.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    if (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') && (i == 0 || !is_ident_byte(bytes[i - 1])) {
      let start = i;
      while i < bytes.len() && is_ident_byte(bytes[i]) {
        i += 1;
      }
      let word = &masked[start..i];
      if matches!(word, "for" | "while") && bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
        let mut j = i;
        while j < bytes.len() && bytes[j] != b'{' && bytes[j] != b';' {
          j += 1;
        }
        if bytes.get(j) == Some(&b'{') {
          let end = closing_index(masked, j + 1, b'{', b'}');
          if has_step_check_in_body(&masked[j + 1..end]) {
            return true;
          }
        }
      }
    } else {
      i += 1;
    }
  }
  false
}

fn is_action_scrutinee(scrutinee: &str) -> bool {
  let lower = scrutinee.to_ascii_lowercase();
  let bytes = lower.as_bytes();
  let targets = ["action", "action_taken", "action_name", "step_action", "quint_action", "step"];
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
      let start = i;
      while i < bytes.len() && is_ident_byte(bytes[i]) {
        i += 1;
      }
      if targets.contains(&&lower[start..i]) {
        return true;
      }
    } else {
      i += 1;
    }
  }
  false
}

fn has_string_arm(body: &str) -> bool {
  let bytes = body.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'"' {
      let start = i + 1;
      i = start;
      while i < bytes.len() && bytes[i] != b'"' {
        i += 1;
      }
      if i > start && i < bytes.len() {
        let mut j = i + 1;
        while j < bytes.len() && bytes[j].is_ascii_whitespace() {
          j += 1;
        }
        if bytes.get(j..j + 2) == Some(b"=>") {
          return true;
        }
      }
    }
    i += 1;
  }
  false
}

fn has_swallowed_wildcard(body: &str) -> bool {
  let bytes = body.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'_'
      && (i == 0 || matches!(bytes[i - 1], b'|' | b',' | b'{' | b'\n') || bytes[i - 1].is_ascii_whitespace())
    {
      let mut j = i + 1;
      while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
      }
      if bytes.get(j..j + 2) == Some(b"=>") {
        let mut k = j + 2;
        while k < bytes.len() && bytes[k].is_ascii_whitespace() {
          k += 1;
        }
        let rest = &body[k..];
        let matched = if let Some(inner) = rest.strip_prefix('{') {
          let trimmed = inner.trim_start();
          let after_inner = if let Some(after) = trimmed.strip_prefix("continue") {
            after.trim_start().strip_prefix(';').unwrap_or(after).trim_start()
          } else if let Some(after_ok) = trimmed.strip_prefix("Ok(") {
            let t = after_ok.trim_start();
            if let Some(a1) = t.strip_prefix('(') {
              let a2 = a1.trim_start().strip_prefix(')').map(str::trim_start);
              let a3 = a2.and_then(|s| s.strip_prefix(')')).map(str::trim_start);
              a3.map(|s| s.strip_prefix(';').unwrap_or(s).trim_start()).unwrap_or("!")
            } else {
              "!"
            }
          } else {
            trimmed
          };
          after_inner.strip_prefix('}').is_some_and(|tail| {
            let t = tail.trim_start();
            t.is_empty() || t.starts_with(',') || t.starts_with('}')
          })
        } else if let Some(after) = rest.strip_prefix("continue") {
          let t = after.trim_start();
          t.is_empty() || t.starts_with(',') || t.starts_with('}')
        } else if let Some(after_ok) = rest.strip_prefix("Ok(") {
          let t = after_ok.trim_start();
          t.strip_prefix('(')
            .and_then(|s| s.trim_start().strip_prefix(')'))
            .and_then(|s| s.trim_start().strip_prefix(')'))
            .is_some_and(|tail| {
              let t2 = tail.trim_start();
              t2.is_empty() || t2.starts_with(',') || t2.starts_with('}')
            })
        } else {
          false
        };
        if matched {
          return true;
        }
      }
    }
    i += 1;
  }
  false
}

fn find_swallowed_action_wildcards(clean: &str, masked: &str) -> Vec<String> {
  let bytes = masked.as_bytes();
  let mut hits = Vec::new();
  let mut i = 0;
  while i + 5 < bytes.len() {
    if &bytes[i..i + 5] == b"match" && (i == 0 || !is_ident_byte(bytes[i - 1])) && bytes[i + 5].is_ascii_whitespace() {
      let mut j = i + 5;
      while j < bytes.len() && bytes[j] != b'{' && bytes[j] != b';' {
        j += 1;
      }
      if bytes.get(j) == Some(&b'{') {
        let scrutinee = clean[i + 5..j].trim();
        let end = closing_index(masked, j + 1, b'{', b'}');
        let body_clean = &clean[j + 1..end];
        let body_masked = &masked[j + 1..end];
        if (is_action_scrutinee(scrutinee) || has_string_arm(body_clean)) && has_swallowed_wildcard(body_masked) {
          hits.push(scrutinee.to_owned());
        }
      }
      i = j;
    } else {
      i += 1;
    }
  }
  hits
}

pub(super) fn check_mbt_source_quality(
  root: &Path,
  product_crates: &[WorkspaceCrate],
  replays: &[ReplayEntry],
  cache: &mut BTreeMap<String, CachedSourceQuality>,
  violations: &mut Vec<Violation>,
) {
  let mut checked_quality = BTreeSet::new();
  let mut checked_pairs = BTreeSet::new();
  for entry in replays {
    let Some(rel) = non_empty_str(&entry.data, "source") else { continue };
    let src_path = root.join(rel);
    if !src_path.is_file() {
      continue;
    }
    let quality = cache.entry(rel.to_owned()).or_insert_with(|| {
      let raw = fs::read_to_string(&src_path).unwrap_or_default();
      let (clean, masked) = lex_rust(&raw);
      let swallowed_matches = find_swallowed_action_wildcards(&clean, &masked);
      let has_step_check = has_driver_impl(&masked) || has_verified_step_loop(&masked);
      CachedSourceQuality { clean, swallowed_matches, has_step_check }
    });
    let target_crate = entry.data.get("target_crate").and_then(Value::as_str);
    let pair = (rel.to_owned(), target_crate.unwrap_or("").to_owned());
    if checked_pairs.insert(pair) && !imports_target_crate(rel, target_crate, product_crates, &quality.clean) {
      fail(
        violations,
        "NO_PRODUCTION_CRATE_IMPORT",
        rel,
        format!("MBT source does not import target crate `{}`", target_crate.unwrap_or("None")),
      );
    }
    if !checked_quality.insert(rel.to_owned()) {
      continue;
    }
    for scrutinee in &quality.swallowed_matches {
      fail(
        violations,
        "SWALLOWED_ACTION_WILDCARD",
        rel,
        format!("action match `{scrutinee}` swallows unknown arm with `_ =>`"),
      );
    }
    if !quality.has_step_check {
      fail(
        violations,
        "MISSING_STEP_VERIFICATION",
        rel,
        "MBT source has neither `Driver` impl nor per-step check in loop",
      );
    }
  }
}
