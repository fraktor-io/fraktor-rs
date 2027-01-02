// SPDX-License-Identifier: Apache-2.0
//! Lean Verify target registration and `Axioms.lean` coverage lookup for
//! `xtask domain-primitives check` (#1379).
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  ops::RangeInclusive,
};

use serde_json::{Map, Value};

use super::{close_lean_scope, extract_lean_name, mask_lean_source, safe_rel_path, LeanScope, LEAN_DIR};

const LEAN_TARGETS_DIR: &str = "tools/lean/targets/";

pub(crate) struct LeanTarget {
  name: String,
  pub(crate) src_dir: String,
  roots: Vec<String>,
  default_target: bool,
  pub(crate) rust_paths: Vec<String>,
  lean_paths: Vec<String>,
  depends_on: Vec<String>,
  axioms_file: Option<String>,
  pub(crate) group: Option<String>,
}

fn string_list(map: &Map<String, Value>, key: &str) -> Vec<String> {
  map
    .get(key)
    .and_then(Value::as_array)
    .map(|items| items.iter().filter_map(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string).collect())
    .unwrap_or_default()
}

pub(crate) fn parse_lean_target(file: &str, name: &str, text: &str) -> Result<LeanTarget, String> {
  let doc: Value = serde_json::from_str(text).map_err(|e| format!("{file}: {e}"))?;
  let map = doc.as_object().ok_or_else(|| format!("{file}: target must be a JSON object"))?;
  let roots = string_list(map, "roots");
  Ok(LeanTarget {
    name: name.to_string(),
    src_dir: map.get("src_dir").and_then(Value::as_str).unwrap_or("").to_string(),
    roots: if roots.is_empty() { vec![name.to_string()] } else { roots },
    default_target: map.get("default_target").and_then(Value::as_bool).unwrap_or(true),
    rust_paths: string_list(map, "rust_paths"),
    lean_paths: string_list(map, "lean_paths"),
    depends_on: string_list(map, "depends_on"),
    axioms_file: map.get("axioms_file").and_then(Value::as_str).filter(|s| !s.is_empty()).map(str::to_string),
    group: map.get("group").map(|value| value.as_str().unwrap_or_default().to_string()),
  })
}

pub(crate) fn load_lean_targets(files: &BTreeSet<String>) -> Result<BTreeMap<String, LeanTarget>, String> {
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
    targets.insert(name.to_string(), parse_lean_target(file, name, &text)?);
  }
  Ok(targets)
}

enum GlobPart {
  Star,
  AnyChar,
  Literal(char),
  Class { negated: bool, ranges: Vec<RangeInclusive<char>> },
}

impl GlobPart {
  fn matches(&self, c: char) -> bool {
    match self {
      | Self::Star | Self::AnyChar => true,
      | Self::Literal(literal) => *literal == c,
      | Self::Class { negated, ranges } => ranges.iter().any(|range| range.contains(&c)) != *negated,
    }
  }
}

/// Splits the text after a `[` into its class and the rest. Without a closing `]`, the `[` stands
/// for itself. A `]` at the start of the class is one of its characters.
fn split_glob_class(text: &[char]) -> Option<(GlobPart, &[char])> {
  let (negated, text) = match text {
    | ['!', rest @ ..] => (true, rest),
    | _ => (false, text),
  };
  let end = 1 + text.get(1..)?.iter().position(|c| *c == ']')?;
  let mut ranges = Vec::new();
  let mut class = &text[..end];
  while let [first, rest @ ..] = class {
    let (last, rest) = match rest {
      | ['-', last, rest @ ..] => (last, rest),
      | _ => (first, rest),
    };
    ranges.push(*first..=*last);
    class = rest;
  }
  Some((GlobPart::Class { negated, ranges }, &text[end + 1..]))
}

fn glob_parts(pattern: &str) -> Vec<GlobPart> {
  let pattern: Vec<char> = pattern.chars().collect();
  let mut parts = Vec::new();
  let mut rest = &pattern[..];
  while let [c, after @ ..] = rest {
    let (part, after) = match c {
      | '*' => (GlobPart::Star, after),
      | '?' => (GlobPart::AnyChar, after),
      | '[' => split_glob_class(after).unwrap_or((GlobPart::Literal('['), after)),
      | c => (GlobPart::Literal(*c), after),
    };
    parts.push(part);
    rest = after;
  }
  parts
}

/// Whether the whole text matches a pattern of Python's `fnmatch.fnmatchcase`, with which
/// `scripts/lean_verify_ci.py` reads the same lists.
pub(crate) fn glob_matches(pattern: &str, text: &str) -> bool {
  let pat = glob_parts(pattern);
  let txt: Vec<char> = text.chars().collect();
  let (mut pi, mut ti) = (0usize, 0usize);
  let (mut star, mut backtrack) = (None, 0usize);
  while ti < txt.len() {
    if matches!(pat.get(pi), Some(GlobPart::Star)) {
      star = Some(pi);
      pi += 1;
      backtrack = ti;
    } else if pat.get(pi).is_some_and(|part| part.matches(txt[ti])) {
      pi += 1;
      ti += 1;
    } else if let Some(star_pos) = star {
      pi = star_pos + 1;
      backtrack += 1;
      ti = backtrack;
    } else {
      return false;
    }
  }
  pat[pi..].iter().all(|part| matches!(part, GlobPart::Star))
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

/// Whether some target lists the file in `lean_paths`, as its own or as a shared one.
pub(crate) fn target_lists_lean_file(target: &LeanTarget, rel_path: &str) -> bool {
  target.lean_paths.iter().any(|pattern| glob_matches(pattern, rel_path))
}

/// `X.lean`, `X/...` or `X.Y.lean` for the module path `X`, but not a longer name such as `XY`.
fn names_module(pattern: &str, module: &str) -> bool {
  pattern.strip_prefix(module).is_some_and(|rest| rest.starts_with(['/', '.']))
}

/// The patterns in `lean_paths` of a target with its modules in `base` that list its own files.
/// Several targets can share one `src_dir`, so a target owns its whole `src_dir` only when it
/// lists it as `<src_dir>/*`. The shared files its `lean_paths` also list are not its own.
pub(crate) fn own_lean_patterns<'a>(
  base: &str,
  modules: impl Iterator<Item = &'a str>,
  lean_paths: &'a [String],
) -> impl Iterator<Item = &'a str> {
  let whole_dir = format!("{base}/*");
  let modules: Vec<String> = modules.map(|module| format!("{base}/{}", module.replace('.', "/"))).collect();
  lean_paths
    .iter()
    .map(String::as_str)
    .filter(move |pattern| *pattern == whole_dir || modules.iter().any(|module| names_module(pattern, module)))
}

/// Paths are compared as written: a `src_dir` such as `./product` owns nothing, so its files are
/// reported as files without an owner.
pub(crate) fn target_owns_lean_file(target: &LeanTarget, rel_path: &str) -> bool {
  let modules = [&target.name].into_iter().chain(&target.roots).map(String::as_str);
  own_lean_patterns(&lean_rel_path(&target.src_dir, ""), modules, &target.lean_paths)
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
