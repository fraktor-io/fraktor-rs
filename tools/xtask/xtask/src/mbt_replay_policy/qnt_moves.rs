// SPDX-License-Identifier: Apache-2.0
//! Fail-closed verification of content-preserving `.qnt` spec moves for `xtask mbt-replay-policy`.

use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  fs,
  path::Path,
};

use super::{
  git_diff::{git_cmd, git_show, worktree_file_mode},
  registry::is_safe_rel_path,
};
use crate::{
  crate_moves::{git_blob_mode, git_show_bytes},
  qnt_imports::{lex_quint, parse_import_export, Token},
};

#[cfg(test)]
#[path = "qnt_moves_test.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
struct CanonicalFile {
  tokens:  String,
  imports: Vec<String>,
  modules: Vec<String>,
}

fn file_stem(path: &str) -> &str {
  let name = path.rsplit('/').next().unwrap_or(path);
  name.strip_suffix(".qnt").unwrap_or(name)
}

fn strip_kind_suffix(stem: &str) -> &str {
  for suffix in ["_contract", "_boundary", "_impl"] {
    if let Some(stripped) = stem.strip_suffix(suffix) {
      return stripped;
    }
  }
  stem
}

fn extract_module_names(tokens: &[Token]) -> Vec<String> {
  let mut modules = Vec::new();
  let mut depth = 0usize;
  let mut idx = 0;
  while idx < tokens.len() {
    match &tokens[idx] {
      | Token::Symbol(sym) if sym == "{" => {
        depth += 1;
        idx += 1;
      },
      | Token::Symbol(sym) if sym == "}" => {
        depth = depth.saturating_sub(1);
        idx += 1;
      },
      | Token::Ident(kw) if depth == 0 && kw == "module" => {
        if let (Some(Token::Ident(name)), Some(Token::Symbol(open))) = (tokens.get(idx + 1), tokens.get(idx + 2)) {
          if open == "{" {
            modules.push(name.clone());
            depth += 1;
            idx += 3;
            continue;
          }
        }
        idx += 1;
      },
      | _ => idx += 1,
    }
  }
  modules
}

fn parse_py_string_assignment<'a>(line: &'a str, key: &str) -> Option<&'a str> {
  let rest = line.strip_prefix(key)?.trim_start().strip_prefix('=')?.trim_start();
  let quote = rest.chars().next().filter(|&c| c == '"' || c == '\'')?;
  let inner = &rest[1..];
  let end = inner.find(quote)?;
  let value = &inner[..end];
  (!value.is_empty()).then_some(value)
}

fn parse_py_fixture_spec_and_main(source: &str) -> Option<(String, Option<String>)> {
  let mut spec: Option<String> = None;
  let mut main: Option<String> = None;
  for raw_line in source.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    if spec.is_none() {
      if let Some(found) = parse_py_string_assignment(line, "spec") {
        spec = Some(found.to_owned());
        continue;
      }
    }
    if main.is_none() {
      if let Some(found) = parse_py_string_assignment(line, "main") {
        main = Some(found.to_owned());
      }
    }
  }
  spec.map(|s| (s, main))
}

fn is_quint_fixture_module_generator(gen_path: &str) -> bool {
  gen_path
    .strip_prefix("scripts/quint_fixtures/")
    .is_some_and(|rest| !rest.contains('/') && rest.ends_with(".py") && rest != "__init__.py")
}

fn uses_quint_run_fixtures_runner(generator: Option<&str>) -> bool {
  generator.is_some_and(|g| g == "scripts/quint_run_fixtures.py" || is_quint_fixture_module_generator(g))
}

fn quint_run_fixtures_default_main<'a>(stem: &'a str, modules: &'a [String]) -> Option<&'a str> {
  if modules.iter().any(|m| m == stem) {
    return Some(stem);
  }
  let stripped = strip_kind_suffix(stem);
  if stripped != stem && modules.iter().any(|m| m == stripped) {
    return Some(stripped);
  }
  None
}

fn canonicalize_file(spec_path: &str, source: &str) -> Option<CanonicalFile> {
  let tokens = lex_quint(source)?;
  let mut import_slots: HashMap<usize, usize> = HashMap::new();
  let mut imports = Vec::new();
  let mut idx = 0;

  while idx < tokens.len() {
    match &tokens[idx] {
      | Token::Ident(kw) if kw == "import" || kw == "export" => {
        let (next_idx, found) = parse_import_export(spec_path, &tokens, idx)?;
        if let Some((tok_idx, resolved)) = found {
          let slot = imports.len();
          imports.push(resolved);
          import_slots.insert(tok_idx, slot);
        }
        idx = next_idx;
      },
      | Token::Ident(kw) if kw == "from" => {
        if matches!(tokens.get(idx + 1), Some(Token::StringLit(_))) {
          return None;
        }
        idx += 1;
      },
      | _ => idx += 1,
    }
  }

  let mut canonical = String::new();
  for (tok_idx, tok) in tokens.iter().enumerate() {
    if tok_idx > 0 {
      canonical.push('\x1f');
    }
    if let Some(slot) = import_slots.get(&tok_idx) {
      canonical.push_str(&format!("@import:{slot}"));
    } else {
      match tok {
        | Token::Ident(val) => {
          canonical.push_str("I:");
          canonical.push_str(val);
        },
        | Token::Number(val) => {
          canonical.push_str("N:");
          canonical.push_str(val);
        },
        | Token::StringLit(val) => {
          canonical.push_str("S:");
          canonical.push_str(val);
        },
        | Token::Symbol(val) => {
          canonical.push_str("P:");
          canonical.push_str(val);
        },
      }
    }
  }
  let modules = extract_module_names(&tokens);
  Some(CanonicalFile { tokens: canonical, imports, modules })
}

/// Memoized fail-closed verifier for content-preserving `.qnt` spec moves between `base` and HEAD.
pub(super) struct QntMoveChecker<'a> {
  root:          &'a Path,
  base:          &'a str,
  move_cache:    BTreeMap<(String, String, String), bool>,
  equiv_cache:   BTreeMap<(String, String), bool>,
  head_py_mains: Option<BTreeMap<String, Option<String>>>,
  base_py_mains: Option<BTreeMap<String, Option<String>>>,
}

impl<'a> QntMoveChecker<'a> {
  pub(super) fn new(root: &'a Path, base: &'a str) -> Self {
    Self {
      root,
      base,
      move_cache: BTreeMap::new(),
      equiv_cache: BTreeMap::new(),
      head_py_mains: None,
      base_py_mains: None,
    }
  }

  /// Return `Ok(true)` iff `base_spec -> head_spec` is a pure content-preserving `.qnt` move whose
  /// effective main module is preserved (#2866).
  pub(super) fn is_pure_spec_move(
    &mut self,
    base_spec: &str,
    head_spec: &str,
    generator: Option<&str>,
  ) -> Result<bool, String> {
    if base_spec == head_spec
      || !is_safe_rel_path(base_spec)
      || !is_safe_rel_path(head_spec)
      || !base_spec.ends_with(".qnt")
      || !head_spec.ends_with(".qnt")
    {
      return Ok(false);
    }
    let gen_key = generator.unwrap_or_default().to_owned();
    let key = (base_spec.to_owned(), head_spec.to_owned(), gen_key);
    if let Some(&cached) = self.move_cache.get(&key) {
      return Ok(cached);
    }

    // Must be a move: old path gone from working tree, new path absent at base.
    if fs::symlink_metadata(self.root.join(base_spec)).is_ok()
      || git_show_bytes(self.root, self.base, head_spec)?.is_some()
    {
      self.move_cache.insert(key, false);
      return Ok(false);
    }

    let mut visiting = BTreeSet::new();
    let equivalent = self.specs_equivalent(base_spec, head_spec, &mut visiting)?;
    let matched = equivalent && self.main_module_preserved(base_spec, head_spec, generator)?;
    self.move_cache.insert(key, matched);
    Ok(matched)
  }

  fn load_head_py_mains(&mut self) -> &BTreeMap<String, Option<String>> {
    if self.head_py_mains.is_none() {
      let mut map = BTreeMap::new();
      let dir = self.root.join("scripts/quint_fixtures");
      if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
          let path = entry.path();
          let name = entry.file_name();
          if name == "__init__.py" || path.extension().and_then(|e| e.to_str()) != Some("py") {
            continue;
          }
          if let Ok(text) = fs::read_to_string(&path) {
            if let Some((spec, main)) = parse_py_fixture_spec_and_main(&text) {
              map.insert(spec, main);
            }
          }
        }
      }
      self.head_py_mains = Some(map);
    }
    self.head_py_mains.as_ref().expect("head_py_mains initialized")
  }

  fn load_base_py_mains(&mut self) -> Result<&BTreeMap<String, Option<String>>, String> {
    if self.base_py_mains.is_none() {
      let mut map = BTreeMap::new();
      let out = git_cmd(self.root, &["ls-tree", "-r", "-z", "--name-only", self.base, "--", "scripts/quint_fixtures"])?;
      if out.status.success() {
        let listing = String::from_utf8_lossy(&out.stdout);
        for rel in listing.split('\0').filter(|p| !p.is_empty()) {
          if rel.ends_with("/__init__.py") || !rel.ends_with(".py") {
            continue;
          }
          if let Some(text) = git_show(self.root, self.base, rel)? {
            if let Some((spec, main)) = parse_py_fixture_spec_and_main(&text) {
              map.insert(spec, main);
            }
          }
        }
      }
      self.base_py_mains = Some(map);
    }
    Ok(self.base_py_mains.as_ref().expect("base_py_mains initialized"))
  }

  fn explicit_main_pair(
    &mut self,
    base_spec: &str,
    head_spec: &str,
    generator: Option<&str>,
  ) -> Result<(Option<String>, Option<String>), String> {
    let Some(gen_path) = generator else {
      return Ok((None, None));
    };
    if gen_path == "scripts/quint_run_fixtures.py" {
      let base_main = self.load_base_py_mains()?.get(base_spec).cloned().flatten();
      let head_main = self.load_head_py_mains().get(head_spec).cloned().flatten();
      return Ok((base_main, head_main));
    }
    if is_quint_fixture_module_generator(gen_path) {
      let base_main = git_show(self.root, self.base, gen_path)?
        .and_then(|text| parse_py_fixture_spec_and_main(&text))
        .filter(|(spec, _)| spec == base_spec)
        .and_then(|(_, main)| main);
      let head_main = fs::read_to_string(self.root.join(gen_path))
        .ok()
        .and_then(|text| parse_py_fixture_spec_and_main(&text))
        .filter(|(spec, _)| spec == head_spec)
        .and_then(|(_, main)| main);
      return Ok((base_main, head_main));
    }
    Ok((None, None))
  }

  fn main_module_preserved(
    &mut self,
    base_spec: &str,
    head_spec: &str,
    generator: Option<&str>,
  ) -> Result<bool, String> {
    let Ok(head_text) = fs::read_to_string(self.root.join(head_spec)) else {
      return Ok(false);
    };
    let Some(head_can) = canonicalize_file(head_spec, &head_text) else {
      return Ok(false);
    };
    if head_can.modules.len() <= 1 {
      return Ok(true);
    }
    let base_stem = file_stem(base_spec);
    let head_stem = file_stem(head_spec);
    if base_stem == head_stem {
      return Ok(true);
    }

    let (base_explicit, head_explicit) = self.explicit_main_pair(base_spec, head_spec, generator)?;
    if base_explicit.is_some() || head_explicit.is_some() {
      return Ok(
        base_explicit == head_explicit
          && head_explicit.as_deref().is_some_and(|m| head_can.modules.iter().any(|x| x == m)),
      );
    }

    if uses_quint_run_fixtures_runner(generator) {
      let base_default = quint_run_fixtures_default_main(base_stem, &head_can.modules);
      let head_default = quint_run_fixtures_default_main(head_stem, &head_can.modules);
      return Ok(base_default.is_some() && base_default == head_default);
    }
    // Without an explicit `main` or suffix-stripping generator, changing the stem of a
    // multi-module `.qnt` changes or loses Quint's default main module.
    Ok(false)
  }

  fn specs_equivalent(
    &mut self,
    base_path: &str,
    head_path: &str,
    visiting: &mut BTreeSet<(String, String)>,
  ) -> Result<bool, String> {
    let key = (base_path.to_owned(), head_path.to_owned());
    if let Some(&cached) = self.equiv_cache.get(&key) {
      return Ok(cached);
    }
    if !visiting.insert(key.clone()) {
      return Ok(false);
    }

    let result = self.specs_equivalent_inner(base_path, head_path, visiting);
    visiting.remove(&key);
    if let Ok(matched) = result {
      self.equiv_cache.insert(key, matched);
    }
    result
  }

  fn specs_equivalent_inner(
    &mut self,
    base_path: &str,
    head_path: &str,
    visiting: &mut BTreeSet<(String, String)>,
  ) -> Result<bool, String> {
    let head_full = self.root.join(head_path);
    let base_mode = git_blob_mode(self.root, self.base, base_path)?;
    let head_mode = worktree_file_mode(&head_full);
    if base_mode.is_none() || base_mode.as_deref() != head_mode {
      return Ok(false);
    }
    let Some(base_text) = git_show(self.root, self.base, base_path)? else {
      return Ok(false);
    };
    let Ok(head_text) = fs::read_to_string(&head_full) else {
      return Ok(false);
    };
    let (Some(base_can), Some(head_can)) =
      (canonicalize_file(base_path, &base_text), canonicalize_file(head_path, &head_text))
    else {
      return Ok(false);
    };
    if base_can.tokens != head_can.tokens || base_can.imports.len() != head_can.imports.len() {
      return Ok(false);
    }
    for (base_imp, head_imp) in base_can.imports.iter().zip(&head_can.imports) {
      if !self.specs_equivalent(base_imp, head_imp, visiting)? {
        return Ok(false);
      }
    }
    Ok(true)
  }
}
