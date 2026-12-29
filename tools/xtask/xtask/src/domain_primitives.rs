// SPDX-License-Identifier: Apache-2.0
//! `xtask domain-primitives check`: checks every entry under `ledger/domain-primitives/`
//! against tracked Rust types, Lean predicates/theorems, Lean Verify target registration,
//! and `Axioms.lean` coverage (#1375, #1379).
//! The pure decisions live in `domain_primitives_domain`.
pub(super) mod lean_targets;

#[cfg(test)]
#[path = "domain_primitives_test.rs"]
mod tests;

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::Path,
  process::{self, Command},
};

use crate::workspace_crates::load_product_crates;

use domain_primitives_domain::{
  catalogue_verdict, ident, lean_symbol, rust_type_path, verdict, Catalogue, Entry, Verdict,
};
use lean_targets::{axioms_file_covers_theorem, find_built_theorem_target, load_lean_targets, LeanTarget};
use serde_json::{Map, Value};
use syn::Item;

const CATALOGUE_DIR: &str = "ledger/domain-primitives/";
const LEAN_DIR: &str = "tools/lean/";

struct RawEntry {
  name: String,
  constraint: String,
  rust_file: String,
  rust_type: String,
  predicate_file: String,
  predicate_symbol: String,
  theorem_file: String,
  theorem_symbol: String,
}

struct CheckedEntry {
  file: String,
  name: String,
  verdict: Verdict,
  duplicate: bool,
}

enum LeanScope {
  Namespace(Vec<String>),
  Section(Option<String>),
}

struct CheckContext<'a> {
  root: &'a Path,
  files: &'a BTreeSet<String>,
  targets: &'a BTreeMap<String, LeanTarget>,
  product_crates: &'a BTreeMap<String, String>,
  lean_cache: BTreeMap<String, LeanDecls>,
  axioms_cache: BTreeMap<String, BTreeSet<String>>,
  seen_names: BTreeSet<String>,
}

struct LeanDecls {
  predicates: BTreeSet<String>,
  theorems: BTreeSet<String>,
}

pub(super) fn tree() -> Result<BTreeSet<String>, String> {
  tree_at(Path::new("."))
}

/// The files below `root` that git tracks or would track, without the deleted ones.
pub(super) fn tree_at(root: &Path) -> Result<BTreeSet<String>, String> {
  let output = Command::new("git")
    .current_dir(root)
    .args(["ls-files", "-z", "--cached", "--others", "--exclude-standard"])
    .output()
    .map_err(|e| format!("git ls-files: {e}"))?;
  if !output.status.success() {
    return Err(format!("git ls-files: {}", String::from_utf8_lossy(&output.stderr)));
  }
  let listed = String::from_utf8(output.stdout).map_err(|e| format!("git ls-files: {e}"))?;
  let mut files = BTreeSet::new();
  for path in listed.split('\0').filter(|p| !p.is_empty()) {
    match fs::symlink_metadata(root.join(path)) {
      | Ok(_) => {
        files.insert(path.to_string());
      },
      | Err(e) if e.kind() == ErrorKind::NotFound => {},
      | Err(e) => return Err(format!("{path}: {e}")),
    }
  }
  Ok(files)
}

fn safe_rel_path(path: &str) -> bool {
  !path.is_empty()
    && !path.starts_with('/')
    && !path.contains('\\')
    && path.split('/').all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

fn expect_keys<'a>(file: &str, label: &str, value: &'a Value, keys: &[&str]) -> Result<&'a Map<String, Value>, String> {
  let map = value.as_object().ok_or_else(|| format!("{file}: `{label}` must be a JSON object"))?;
  if map.len() != keys.len() || !keys.iter().all(|key| map.contains_key(*key)) {
    return Err(format!("{file}: `{label}` must have exact keys {}", keys.join(", ")));
  }
  Ok(map)
}

fn expect_str(file: &str, label: &str, map: &Map<String, Value>, key: &str) -> Result<String, String> {
  map
    .get(key)
    .and_then(Value::as_str)
    .map(str::to_string)
    .ok_or_else(|| format!("{file}: `{label}.{key}` must be a string"))
}

fn parse_entry(file: &str, doc: &Value) -> Result<RawEntry, String> {
  let root =
    expect_keys(file, "root", doc, &["name", "rust", "constraint", "lean_predicate", "correspondence_theorem"])?;
  let rust = expect_keys(file, "rust", &root["rust"], &["file", "type"])?;
  let pred = expect_keys(file, "lean_predicate", &root["lean_predicate"], &["file", "symbol"])?;
  let thm = expect_keys(file, "correspondence_theorem", &root["correspondence_theorem"], &["file", "symbol"])?;
  Ok(RawEntry {
    name: expect_str(file, "root", root, "name")?,
    constraint: expect_str(file, "root", root, "constraint")?,
    rust_file: expect_str(file, "rust", rust, "file")?,
    rust_type: expect_str(file, "rust", rust, "type")?,
    predicate_file: expect_str(file, "lean_predicate", pred, "file")?,
    predicate_symbol: expect_str(file, "lean_predicate", pred, "symbol")?,
    theorem_file: expect_str(file, "correspondence_theorem", thm, "file")?,
    theorem_symbol: expect_str(file, "correspondence_theorem", thm, "symbol")?,
  })
}

fn rust_file_tracked(path: &str, files: &BTreeSet<String>) -> bool {
  safe_rel_path(path)
    && (path.starts_with("crates/") || path.starts_with("tools/"))
    && path.ends_with(".rs")
    && files.contains(path)
}

fn parse_package_name(toml_text: &str, label: &str) -> Result<String, String> {
  let value: toml::Value = toml::from_str(toml_text).map_err(|err| format!("{label}: {err}"))?;
  value
    .get("package")
    .and_then(|pkg| pkg.get("name"))
    .and_then(toml::Value::as_str)
    .map(str::trim)
    .filter(|name| !name.is_empty())
    .map(str::to_owned)
    .ok_or_else(|| format!("{label}: missing non-empty `[package].name`"))
}

fn resolve_tool_crate_name(root: &Path, crate_prefix: &str, file: &str) -> Result<String, String> {
  let mut cursor = Some(Path::new(crate_prefix));
  while let Some(rel_dir) = cursor {
    if rel_dir == Path::new("tools") || rel_dir.as_os_str().is_empty() {
      break;
    }
    let manifest = root.join(rel_dir).join("Cargo.toml");
    if manifest.is_file() {
      let text = fs::read_to_string(&manifest).map_err(|e| format!("{}: {e}", manifest.display()))?;
      return parse_package_name(&text, &manifest.display().to_string());
    }
    cursor = rel_dir.parent();
  }
  Err(format!("{file}: cannot resolve crate package name (no Cargo.toml found under `{crate_prefix}`)"))
}

fn resolve_crate_name(root: &Path, file: &str, product_crates: &BTreeMap<String, String>) -> Result<String, String> {
  let Some((crate_prefix, _)) = file.split_once("/src/") else {
    return Err(format!("{file}: cannot resolve crate directory (missing `/src/`)"));
  };
  if file.starts_with("crates/") {
    return product_crates
      .get(crate_prefix)
      .cloned()
      .ok_or_else(|| format!("{file}: crate directory `{crate_prefix}` not found in workspace crates"));
  }
  if file.starts_with("tools/") {
    return resolve_tool_crate_name(root, crate_prefix, file);
  }
  Err(format!("{file}: cannot resolve crate package name outside `crates/` and `tools/`"))
}

fn rust_path_matches_file(file: &str, type_path: &str, crate_name: &str) -> bool {
  if !rust_type_path(type_path) {
    return false;
  }
  let Some((_, rel_rs)) = file.split_once("/src/") else {
    return false;
  };
  let Some(rel) = rel_rs.strip_suffix(".rs") else {
    return false;
  };
  let segments: Vec<&str> = type_path.split("::").collect();
  if segments[0] != crate_name.replace('-', "_") {
    return false;
  }
  let mod_segments = &segments[1..segments.len() - 1];
  if rel == "lib" || rel == "main" {
    return mod_segments.is_empty();
  }
  let parts: Vec<&str> = rel.split('/').collect();
  if parts.last() == Some(&"mod") {
    return mod_segments == &parts[..parts.len() - 1];
  }
  mod_segments == parts.as_slice() || mod_segments == &parts[..parts.len() - 1]
}

fn rust_declares_type(
  root: &Path,
  file: &str,
  type_path: &str,
  product_crates: &BTreeMap<String, String>,
) -> Result<bool, String> {
  let crate_name = resolve_crate_name(root, file, product_crates)?;
  if !rust_path_matches_file(file, type_path, &crate_name) {
    return Ok(false);
  }
  let type_ident = type_path.rsplit("::").next().unwrap_or_default();
  let source = fs::read_to_string(root.join(file)).map_err(|e| format!("{file}: {e}"))?;
  let parsed = syn::parse_file(&source).map_err(|e| format!("{file}: {e}"))?;
  Ok(parsed.items.iter().any(|item| match item {
    | Item::Struct(item) => item.ident == type_ident,
    | Item::Enum(item) => item.ident == type_ident,
    | Item::Type(item) => item.ident == type_ident,
    | _ => false,
  }))
}

fn lean_file_tracked(path: &str, files: &BTreeSet<String>) -> bool {
  safe_rel_path(path) && path.starts_with(LEAN_DIR) && path.ends_with(".lean") && files.contains(path)
}

fn mask_lean_source(source: &str) -> String {
  let mut chars = source.chars().peekable();
  let mut out = String::with_capacity(source.len());
  let mut block_depth = 0usize;
  while let Some(ch) = chars.next() {
    if block_depth > 0 {
      if ch == '/' && chars.peek() == Some(&'-') {
        chars.next();
        block_depth += 1;
        out.push_str("  ");
      } else if ch == '-' && chars.peek() == Some(&'/') {
        chars.next();
        block_depth -= 1;
        out.push_str("  ");
      } else {
        out.push(if ch == '\n' { '\n' } else { ' ' });
      }
      continue;
    }
    if ch == '-' && chars.peek() == Some(&'-') {
      out.push(' ');
      for next in chars.by_ref() {
        if next == '\n' {
          out.push('\n');
          break;
        }
        out.push(' ');
      }
      continue;
    }
    if ch == '/' && chars.peek() == Some(&'-') {
      chars.next();
      block_depth = 1;
      out.push_str("  ");
      continue;
    }
    if ch == '"' {
      out.push(' ');
      while let Some(next) = chars.next() {
        if next == '\\' {
          out.push(' ');
          if let Some(escaped) = chars.next() {
            out.push(if escaped == '\n' { '\n' } else { ' ' });
          }
          continue;
        }
        out.push(if next == '\n' { '\n' } else { ' ' });
        if next == '"' {
          break;
        }
      }
      continue;
    }
    out.push(ch);
  }
  out
}

fn strip_lean_attributes(mut line: &str) -> &str {
  loop {
    let trimmed = line.trim_start();
    let Some(rest) = trimmed.strip_prefix("@[") else {
      return trimmed;
    };
    let Some(close) = rest.find(']') else {
      return "";
    };
    line = &rest[close + 1..];
  }
}

fn extract_lean_name(token: &str) -> &str {
  let end =
    token.find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' || ch == '\'')).unwrap_or(token.len());
  &token[..end]
}

fn close_lean_scope(scopes: &mut Vec<LeanScope>, name: Option<&str>) {
  let Some(target) = name else {
    scopes.pop();
    return;
  };
  let mut remaining: Vec<&str> = target.split('.').collect();
  while !remaining.is_empty() {
    match scopes.last_mut() {
      | Some(LeanScope::Namespace(parts)) => {
        while let (Some(last_part), Some(last_rem)) = (parts.last(), remaining.last()) {
          if last_part == last_rem {
            parts.pop();
            remaining.pop();
          } else {
            break;
          }
        }
        if parts.is_empty() {
          scopes.pop();
        } else {
          break;
        }
      },
      | Some(LeanScope::Section(Some(sec))) if remaining.len() == 1 && sec == remaining[0] => {
        scopes.pop();
        remaining.pop();
      },
      | _ => break,
    }
  }
}

fn qualify_lean_name(scopes: &[LeanScope], raw: &str) -> String {
  let mut prefix = Vec::new();
  for scope in scopes {
    if let LeanScope::Namespace(parts) = scope {
      prefix.extend(parts.iter().cloned());
    }
  }
  if prefix.is_empty() {
    raw.to_string()
  } else {
    format!("{}.{raw}", prefix.join("."))
  }
}

fn scan_lean_declarations(source: &str) -> LeanDecls {
  let masked = mask_lean_source(source);
  let mut scopes = Vec::new();
  let mut decls = LeanDecls { predicates: BTreeSet::new(), theorems: BTreeSet::new() };
  for line in masked.lines() {
    let trimmed = strip_lean_attributes(line);
    if trimmed.is_empty() {
      continue;
    }
    let mut words = trimmed.split_whitespace();
    let Some(first) = words.next() else {
      continue;
    };
    match first {
      | "namespace" => {
        if let Some(name) = words.next().map(extract_lean_name).filter(|s| !s.is_empty()) {
          scopes.push(LeanScope::Namespace(name.split('.').map(str::to_string).collect()));
        }
        continue;
      },
      | "section" => {
        let name = words.next().map(extract_lean_name).filter(|s| !s.is_empty()).map(str::to_string);
        scopes.push(LeanScope::Section(name));
        continue;
      },
      | "end" => {
        let name = words.next().map(extract_lean_name).filter(|s| !s.is_empty());
        close_lean_scope(&mut scopes, name);
        continue;
      },
      | _ => {},
    }
    let mut is_private = false;
    let mut keyword = first;
    while matches!(
      keyword,
      "public" | "private" | "protected" | "noncomputable" | "partial" | "unsafe" | "nonrec" | "scoped" | "local"
    ) {
      if keyword == "private" {
        is_private = true;
      }
      let Some(next) = words.next() else {
        keyword = "";
        break;
      };
      keyword = next;
    }
    if is_private {
      continue;
    }
    let Some(raw_name) = words.next().map(extract_lean_name).filter(|s| !s.is_empty()) else {
      continue;
    };
    let full = qualify_lean_name(&scopes, raw_name);
    match keyword {
      | "def" | "abbrev" | "inductive" | "structure" => {
        decls.predicates.insert(full);
      },
      | "theorem" | "lemma" => {
        decls.theorems.insert(full);
      },
      | _ => {},
    }
  }
  decls
}

fn load_lean_decls<'a>(cache: &'a mut BTreeMap<String, LeanDecls>, file: &str) -> Result<&'a LeanDecls, String> {
  if !cache.contains_key(file) {
    let source = fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    cache.insert(file.to_string(), scan_lean_declarations(&source));
  }
  Ok(&cache[file])
}

fn evaluate_entry(file: &str, raw: &RawEntry, ctx: &mut CheckContext<'_>) -> Result<CheckedEntry, String> {
  let metadata = ident(raw.name.as_bytes()) && !raw.constraint.trim().is_empty();
  let duplicate = ident(raw.name.as_bytes()) && !ctx.seen_names.insert(raw.name.clone());
  let rust_file = rust_file_tracked(&raw.rust_file, ctx.files);
  let rust_type =
    if rust_file { rust_declares_type(ctx.root, &raw.rust_file, &raw.rust_type, ctx.product_crates)? } else { false };
  let predicate_file = lean_file_tracked(&raw.predicate_file, ctx.files);
  let predicate_decl = if predicate_file && lean_symbol(&raw.predicate_symbol) {
    load_lean_decls(&mut ctx.lean_cache, &raw.predicate_file)?.predicates.contains(&raw.predicate_symbol)
  } else {
    false
  };
  let theorem_file = lean_file_tracked(&raw.theorem_file, ctx.files);
  let theorem_decl = if theorem_file && lean_symbol(&raw.theorem_symbol) {
    load_lean_decls(&mut ctx.lean_cache, &raw.theorem_file)?.theorems.contains(&raw.theorem_symbol)
  } else {
    false
  };
  let built_target = if theorem_file && rust_file {
    find_built_theorem_target(&raw.theorem_file, &raw.rust_file, ctx.files, ctx.targets)
  } else {
    None
  };
  let theorem_target = built_target.is_some();
  let theorem_axiom_audit = match built_target {
    | Some(target) if lean_symbol(&raw.theorem_symbol) => {
      axioms_file_covers_theorem(target, &raw.theorem_symbol, ctx.files, &mut ctx.axioms_cache)?
    },
    | _ => false,
  };
  let facts = Entry {
    metadata,
    rust_file,
    rust_type,
    predicate_file,
    predicate_decl,
    theorem_file,
    theorem_decl,
    theorem_target,
    theorem_axiom_audit,
  };
  Ok(CheckedEntry { file: file.to_string(), name: raw.name.clone(), verdict: verdict(facts), duplicate })
}

fn check() -> Result<(), String> {
  let root = Path::new(".");
  let files = tree()?;
  let targets = load_lean_targets(&files)?;
  let product_crates: BTreeMap<String, String> =
    load_product_crates(root)?.into_iter().map(|item| (item.rel_dir, item.name)).collect();
  let is_entry =
    |p: &&String| p.strip_prefix(CATALOGUE_DIR).is_some_and(|name| name.ends_with(".json") && !name.contains('/'));
  let mut ctx = CheckContext {
    root,
    files: &files,
    targets: &targets,
    product_crates: &product_crates,
    lean_cache: BTreeMap::new(),
    axioms_cache: BTreeMap::new(),
    seen_names: BTreeSet::new(),
  };
  let mut checked = Vec::new();
  for file in files.iter().filter(is_entry) {
    let text = fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    let doc: Value = serde_json::from_str(&text).map_err(|e| format!("{file}: {e}"))?;
    let raw = parse_entry(file, &doc)?;
    checked.push(evaluate_entry(file, &raw, &mut ctx)?);
  }
  let summary = Catalogue {
    non_empty: !checked.is_empty(),
    unique_names: checked.iter().all(|entry| !entry.duplicate),
    all_valid: checked.iter().all(|entry| entry.verdict.accepted()),
  };
  for entry in &checked {
    if entry.duplicate {
      eprintln!("{}: duplicate-name ({})", entry.file, entry.name);
    }
    if entry.verdict.accepted() {
      println!("{}: {}", entry.file, entry.verdict.code());
    } else {
      eprintln!("{}: {}", entry.file, entry.verdict.code());
    }
  }
  let overall = catalogue_verdict(summary);
  if !overall.accepted() {
    if !summary.non_empty {
      eprintln!("{CATALOGUE_DIR}: {}", overall.code());
    }
    return Err(format!("domain-primitives: {} (#1375)", overall.code()));
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [mode] if mode == "check" => check(),
    | _ => Err("expected domain-primitives check".into()),
  };
  if let Err(error) = result {
    eprintln!("{error}");
    process::exit(1);
  }
}
