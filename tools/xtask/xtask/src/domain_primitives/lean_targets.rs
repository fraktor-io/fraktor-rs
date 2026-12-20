// SPDX-License-Identifier: Apache-2.0
//! Lean Verify target registration and `Axioms.lean` coverage lookup for
//! `xtask domain-primitives check` (#1379).
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
};

use serde_json::{Map, Value};

use super::{close_lean_scope, extract_lean_name, mask_lean_source, safe_rel_path, LeanScope, LEAN_DIR};

const LEAN_TARGETS_DIR: &str = "tools/lean/targets/";

pub(super) struct LeanTarget {
  name: String,
  src_dir: String,
  roots: Vec<String>,
  default_target: bool,
  rust_paths: Vec<String>,
  lean_paths: Vec<String>,
  depends_on: Vec<String>,
  axioms_file: Option<String>,
}

fn string_list(map: &Map<String, Value>, key: &str) -> Vec<String> {
  map
    .get(key)
    .and_then(Value::as_array)
    .map(|items| items.iter().filter_map(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string).collect())
    .unwrap_or_default()
}

pub(super) fn load_lean_targets(files: &BTreeSet<String>) -> Result<BTreeMap<String, LeanTarget>, String> {
  let mut targets = BTreeMap::new();
  for file in files {
    let Some(filename) = file.strip_prefix(LEAN_TARGETS_DIR) else {
      continue;
    };
    let Some(name) = filename.strip_suffix(".json") else {
      continue;
    };
    if name.is_empty() || name.contains('/') {
      continue;
    }
    let text = fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    let doc: Value = serde_json::from_str(&text).map_err(|e| format!("{file}: {e}"))?;
    let map = doc.as_object().ok_or_else(|| format!("{file}: target must be a JSON object"))?;
    let src_dir = map.get("src_dir").and_then(Value::as_str).unwrap_or("").to_string();
    let parsed_roots = string_list(map, "roots");
    let roots = if parsed_roots.is_empty() { vec![name.to_string()] } else { parsed_roots };
    let default_target = map.get("default_target").and_then(Value::as_bool).unwrap_or(true);
    let rust_paths = string_list(map, "rust_paths");
    let lean_paths = string_list(map, "lean_paths");
    let depends_on = string_list(map, "depends_on");
    let axioms_file = map.get("axioms_file").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string);
    targets.insert(
      name.to_string(),
      LeanTarget { name: name.to_string(), src_dir, roots, default_target, rust_paths, lean_paths, depends_on, axioms_file },
    );
  }
  Ok(targets)
}

fn glob_matches(pattern: &str, text: &str) -> bool {
  let pat: Vec<char> = pattern.chars().collect();
  let txt: Vec<char> = text.chars().collect();
  let (mut pi, mut ti) = (0usize, 0usize);
  let (mut star, mut backtrack) = (None, 0usize);
  while ti < txt.len() {
    if pi < pat.len() && (pat[pi] == '?' || pat[pi] == txt[ti]) {
      pi += 1;
      ti += 1;
    } else if pi < pat.len() && pat[pi] == '*' {
      star = Some(pi);
      pi += 1;
      backtrack = ti;
    } else if let Some(star_pos) = star {
      pi = star_pos + 1;
      backtrack += 1;
      ti = backtrack;
    } else {
      return false;
    }
  }
  while pi < pat.len() && pat[pi] == '*' {
    pi += 1;
  }
  pi == pat.len()
}

fn lean_rel_path(src_dir: &str, tail: &str) -> String {
  let trimmed = src_dir.trim_matches('/');
  let prefix = if trimmed.is_empty() || trimmed == "." {
    LEAN_DIR.trim_end_matches('/').to_string()
  } else {
    format!("{LEAN_DIR}{trimmed}")
  };
  if tail.is_empty() { prefix } else { format!("{prefix}/{tail}") }
}

fn target_roots_tracked(target: &LeanTarget, files: &BTreeSet<String>) -> bool {
  !target.roots.is_empty()
    && target.roots.iter().all(|module| {
      let rel = lean_rel_path(&target.src_dir, &format!("{}.lean", module.replace('.', "/")));
      files.contains(&rel)
    })
}

fn target_owns_lean_file(target: &LeanTarget, rel_path: &str) -> bool {
  let mut own_prefixes = Vec::with_capacity(1 + target.roots.len());
  let trimmed = target.src_dir.trim_matches('/');
  if trimmed.is_empty() || trimmed == "." {
    own_prefixes.push(format!("{LEAN_DIR}{}", target.name));
  } else {
    own_prefixes.push(format!("{LEAN_DIR}{trimmed}"));
  }
  for module in &target.roots {
    own_prefixes.push(lean_rel_path(&target.src_dir, &module.replace('.', "/")));
  }
  target
    .lean_paths
    .iter()
    .filter(|pattern| own_prefixes.iter().any(|prefix| pattern.starts_with(prefix.as_str())))
    .any(|pattern| glob_matches(pattern, rel_path))
}

fn target_triggers_on_rust_file(name: &str, rust_file: &str, targets: &BTreeMap<String, LeanTarget>) -> bool {
  let mut visited = BTreeSet::new();
  let mut stack = vec![name];
  while let Some(current) = stack.pop() {
    if !visited.insert(current) {
      continue;
    }
    let Some(target) = targets.get(current) else {
      continue;
    };
    if target.rust_paths.iter().any(|pattern| glob_matches(pattern, rust_file)) {
      return true;
    }
    for dep in &target.depends_on {
      stack.push(dep.as_str());
    }
  }
  false
}

pub(super) fn find_built_theorem_target<'a>(
  theorem_file: &str,
  rust_file: &str,
  files: &BTreeSet<String>,
  targets: &'a BTreeMap<String, LeanTarget>,
) -> Option<&'a LeanTarget> {
  targets.values().find(|target| {
    target.default_target
      && target_roots_tracked(target, files)
      && target_owns_lean_file(target, theorem_file)
      && target_triggers_on_rust_file(&target.name, rust_file, targets)
  })
}

fn record_printed_axiom(sym: &str, scopes: &[LeanScope], opens: &[(usize, String)], printed: &mut BTreeSet<String>) {
  if let Some(root) = sym.strip_prefix("_root_.") {
    printed.insert(root.to_string());
    return;
  }
  printed.insert(sym.to_string());
  let mut ns_parts = Vec::new();
  for scope in scopes {
    if let LeanScope::Namespace(parts) = scope {
      ns_parts.extend(parts.iter().map(String::as_str));
    }
  }
  for prefix_len in 1..=ns_parts.len() {
    printed.insert(format!("{}.{sym}", ns_parts[..prefix_len].join(".")));
  }
  for (_, opened) in opens {
    printed.insert(format!("{opened}.{sym}"));
  }
}

fn scan_lean_printed_axioms(source: &str) -> BTreeSet<String> {
  let masked = mask_lean_source(source);
  let mut scopes = Vec::new();
  let mut opens: Vec<(usize, String)> = Vec::new();
  let mut printed = BTreeSet::new();
  for line in masked.lines() {
    let trimmed = line.trim_start();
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
      },
      | "section" => {
        let name = words.next().map(extract_lean_name).filter(|s| !s.is_empty()).map(str::to_string);
        scopes.push(LeanScope::Section(name));
      },
      | "end" => {
        let name = words.next().map(extract_lean_name).filter(|s| !s.is_empty());
        close_lean_scope(&mut scopes, name);
        let depth = scopes.len();
        opens.retain(|(d, _)| *d <= depth);
      },
      | "open" => {
        let depth = scopes.len();
        for tok in words {
          if matches!(tok, "in" | "scoped" | "hiding" | "renaming") || tok.starts_with('(') {
            break;
          }
          let cleaned = extract_lean_name(tok);
          if !cleaned.is_empty() {
            opens.push((depth, cleaned.to_string()));
          }
        }
      },
      | "#print" => {
        if words.next() == Some("axioms") {
          if let Some(sym) = words.next().map(extract_lean_name).filter(|s| !s.is_empty()) {
            record_printed_axiom(sym, &scopes, &opens, &mut printed);
          }
        }
      },
      | _ => {},
    }
  }
  printed
}

pub(super) fn axioms_file_covers_theorem(
  target: &LeanTarget,
  theorem_symbol: &str,
  files: &BTreeSet<String>,
  cache: &mut BTreeMap<String, BTreeSet<String>>,
) -> Result<bool, String> {
  let Some(rel) = target.axioms_file.as_deref() else {
    return Ok(false);
  };
  if !safe_rel_path(rel) {
    return Ok(false);
  }
  let full = format!("{LEAN_DIR}{rel}");
  if !files.contains(&full) {
    return Ok(false);
  }
  if !cache.contains_key(&full) {
    let source = fs::read_to_string(&full).map_err(|e| format!("{full}: {e}"))?;
    cache.insert(full.clone(), scan_lean_printed_axioms(&source));
  }
  Ok(cache[&full].contains(theorem_symbol))
}
