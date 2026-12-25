// SPDX-License-Identifier: Apache-2.0
//! Content-aware Quint spec analysis: lexing, comment stripping, transitive import closure,
//! registration comparison, and base-tree matching (Refs #2228).

use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  fs,
  io::{BufRead, BufReader, Read, Write},
  path::{Path, PathBuf},
  process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use quint_pr_specs_domain::{verdict, SpecChange, Verdict};
use serde_json::Value;

/// A single lexical token from a `.qnt` file with comments stripped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Token {
  Ident(String),
  Number(String),
  StringLit(String),
  Symbol(String),
}

/// Canonical representation of a `.qnt` spec and its transitive `import`/`export ... from` closure.
///
/// The raw import path string is replaced by a positional placeholder (`#0`, `#1`, ...) and paired
/// with the resolved target's `CanonicalSpec`. Moving or renaming a spec and its imported files
/// therefore produces an identical `CanonicalSpec` as long as non-comment content is unchanged.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CanonicalSpec {
  pub tokens:  String,
  pub imports: Vec<CanonicalSpec>,
  pub modules: Vec<String>,
}

/// Classification result for one PR diff.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Selection {
  pub full:      Vec<String>,
  pub typecheck: Vec<String>,
  pub deleted:   Vec<String>,
}

/// Read-only view of a repository tree (either working tree or a git commit).
pub trait FileTree {
  fn read_file(&mut self, path: &str) -> Result<Option<String>, String>;
  fn list_qnt_files(&mut self) -> Result<Vec<String>, String>;
  fn list_registration_files(&mut self) -> Result<Vec<String>, String>;
  fn is_working_tree(&self) -> bool;
}

/// Lexes Quint source code into tokens, removing `//` line comments and `/* ... */` block
/// comments while preserving `//` and `/*` inside string literals.
///
/// Fails closed (`Err`) on unterminated block comments, unterminated string literals,
/// or trailing lone backslashes inside string literals.
pub fn lex_quint(source: &str) -> Result<Vec<Token>, String> {
  let bytes = source.as_bytes();
  let len = bytes.len();
  // Quint normalises bare `\r` to `\n` in imported files via `eol.lf(...)`.
  // Any `\r` not immediately followed by `\n` makes the file uncomparable (fails closed to Full).
  for idx in 0..len {
    if bytes[idx] == b'\r' && bytes.get(idx + 1) != Some(&b'\n') {
      return Err("bare carriage return (\\r not followed by \\n)".to_string());
    }
  }
  let mut i = 0;
  let mut tokens = Vec::new();

  while i < len {
    let b = bytes[i];
    if b.is_ascii_whitespace() {
      i += 1;
      continue;
    }
    // Line comment: // ... until \n or EOF.
    if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
      i += 2;
      while i < len && bytes[i] != b'\n' {
        i += 1;
      }
      continue;
    }
    // Block comment: /* ... */ (non-nested; must terminate).
    if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
      i += 2;
      let mut closed = false;
      while i + 1 < len {
        if bytes[i] == b'*' && bytes[i + 1] == b'/' {
          i += 2;
          closed = true;
          break;
        }
        i += 1;
      }
      if !closed {
        return Err("unterminated block comment".to_string());
      }
      continue;
    }
    // String literal: Quint has no backslash escape in strings; a string ends at the next `"`.
    // Any string containing `\` or a newline makes the file uncomparable (fails closed to Full).
    if b == b'"' {
      let start = i;
      i += 1;
      let mut closed = false;
      let mut has_backslash_or_newline = false;
      while i < len {
        match bytes[i] {
          | b'"' => {
            i += 1;
            closed = true;
            break;
          },
          | b'\\' | b'\n' | b'\r' => {
            has_backslash_or_newline = true;
            i += 1;
          },
          | _ => i += 1,
        }
      }
      if !closed {
        return Err("unterminated string literal".to_string());
      }
      if has_backslash_or_newline {
        return Err("string literal contains backslash or newline".to_string());
      }
      tokens.push(Token::StringLit(source[start..i].to_string()));
      continue;
    }
    // `#` outside a string or comment (e.g., `#!` hashbang line) is uncomparable.
    if b == b'#' {
      return Err("unhandled '#' outside string or comment".to_string());
    }
    // Identifier or keyword.
    if b.is_ascii_alphabetic() || b == b'_' {
      let start = i;
      i += 1;
      while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
      }
      tokens.push(Token::Ident(source[start..i].to_string()));
      continue;
    }
    // Number literal (decimal or hex with optional underscores).
    if b.is_ascii_digit() {
      let start = i;
      i += 1;
      while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
      }
      tokens.push(Token::Number(source[start..i].to_string()));
      continue;
    }
    // Multi-char operators and punctuation.
    if let Some(op) = match_multi_char_op(source, i) {
      tokens.push(Token::Symbol(op.to_string()));
      i += op.len();
      continue;
    }
    // Single UTF-8 character symbol.
    let ch = source[i..].chars().next().ok_or_else(|| "invalid UTF-8 boundary".to_string())?;
    tokens.push(Token::Symbol(ch.to_string()));
    i += ch.len_utf8();
  }

  Ok(tokens)
}

fn match_multi_char_op(source: &str, i: usize) -> Option<&'static str> {
  let rest = &source[i..];
  ["...", "<=", ">=", "==", "!=", "=>", "->", "::", ".."].into_iter().find(|&op| rest.starts_with(op))
}

/// Resolves an import target relative to `spec_path` using POSIX path normalization.
/// Appends `.qnt` to the raw target before splitting and normalizing, matching Quint's
/// `decl.fromSource + '.qnt'` followed by `path.join`.
/// Fails closed if the resolved path escapes the repository root.
pub fn resolve_import_path(spec_path: &str, raw_target: &str) -> Result<String, String> {
  if raw_target.is_empty() || raw_target.starts_with('/') {
    return Err(format!("absolute or empty import path '{raw_target}' in {spec_path}"));
  }
  let mut parts: Vec<&str> = match spec_path.rsplit_once('/') {
    | Some((parent, _)) => parent.split('/').filter(|p| !p.is_empty()).collect(),
    | None => Vec::new(),
  };
  let with_ext = format!("{raw_target}.qnt");
  for segment in with_ext.split('/') {
    match segment {
      | "" | "." => {},
      | ".." => {
        if parts.pop().is_none() {
          return Err(format!("import path '{raw_target}' in {spec_path} escapes repository root"));
        }
      },
      | normal => parts.push(normal),
    }
  }
  if parts.is_empty() {
    return Err(format!("import path '{raw_target}' in {spec_path} resolves to empty path"));
  }
  Ok(parts.join("/"))
}

/// Extracts `(token_index, resolved_path)` for every `from "<target>"` at the end of a recognised
/// `import`/`export` form (including parameterized imports containing braces).
///
/// Any unrecognized `import`/`export` form or any `from "<string>"` outside a recognised
/// `import`/`export` form returns `Err` (failing closed to `Verdict::Full`).
fn extract_imports(spec_path: &str, tokens: &[Token]) -> Result<Vec<(usize, String)>, String> {
  let mut imports = Vec::new();
  let mut i = 0;

  while i < tokens.len() {
    match &tokens[i] {
      | Token::Ident(s) if s == "import" || s == "export" => {
        // Expected shape: `(import|export) <ident> [ '(' ... ')' ] [ '.' ( '*' | <ident> ) ] [ 'as'
        // <ident> ] [ 'from' <string> ]`
        let mut j = i + 1;
        if !matches!(tokens.get(j), Some(Token::Ident(_))) {
          return Err(format!("unrecognized {s} form in {spec_path}"));
        }
        j += 1;
        if matches!(tokens.get(j), Some(Token::Symbol(sym)) if sym == "(") {
          let mut depth = 0usize;
          while j < tokens.len() {
            match &tokens[j] {
              | Token::Symbol(sym) if sym == "(" => depth += 1,
              | Token::Symbol(sym) if sym == ")" => {
                depth -= 1;
                if depth == 0 {
                  j += 1;
                  break;
                }
              },
              | _ => {},
            }
            j += 1;
          }
          if depth != 0 {
            return Err(format!("unclosed '(' in {s} form in {spec_path}"));
          }
        }
        if matches!(tokens.get(j), Some(Token::Symbol(sym)) if sym == ".") {
          j += 1;
          match tokens.get(j) {
            | Some(Token::Symbol(sym)) if sym == "*" => j += 1,
            | Some(Token::Ident(_)) => j += 1,
            | _ => return Err(format!("unrecognized qualified {s} form in {spec_path}")),
          }
        }
        if matches!(tokens.get(j), Some(Token::Ident(kw)) if kw == "as") {
          j += 1;
          if !matches!(tokens.get(j), Some(Token::Ident(_))) {
            return Err(format!("expected alias identifier after 'as' in {s} form in {spec_path}"));
          }
          j += 1;
        }
        if matches!(tokens.get(j), Some(Token::Ident(kw)) if kw == "from") {
          let Some(Token::StringLit(lit)) = tokens.get(j + 1) else {
            return Err(format!("expected string literal after 'from' in {s} form in {spec_path}"));
          };
          let target = lit
            .strip_prefix('"')
            .and_then(|inner| inner.strip_suffix('"'))
            .ok_or_else(|| format!("malformed string literal in {spec_path}: {lit}"))?;
          let resolved = resolve_import_path(spec_path, target)?;
          imports.push((j + 1, resolved));
          i = j + 2;
          continue;
        }
        i = j;
      },
      | Token::Ident(s) if s == "from" => {
        // Any `from "<string>"` outside a recognised `import`/`export` form fails closed.
        if matches!(tokens.get(i + 1), Some(Token::StringLit(_))) {
          return Err(format!("non-import 'from' followed by string literal in {spec_path}"));
        }
        i += 1;
      },
      | _ => {
        i += 1;
      },
    }
  }

  Ok(imports)
}

fn basename(path: &str) -> &str {
  path.rsplit('/').next().unwrap_or(path)
}

fn file_stem(path: &str) -> &str {
  let name = basename(path);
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

/// Memoized canonicalization cache for one tree.
#[derive(Default)]
pub struct CanonicalCache {
  entries: HashMap<String, Result<(CanonicalSpec, BTreeSet<String>), String>>,
}

impl CanonicalCache {
  pub fn canonicalize(
    &mut self,
    tree: &mut dyn FileTree,
    path: &str,
  ) -> Result<(CanonicalSpec, BTreeSet<String>), String> {
    let mut visiting = BTreeSet::new();
    self.canonicalize_inner(tree, path, &mut visiting)
  }

  fn canonicalize_inner(
    &mut self,
    tree: &mut dyn FileTree,
    path: &str,
    visiting: &mut BTreeSet<String>,
  ) -> Result<(CanonicalSpec, BTreeSet<String>), String> {
    if let Some(cached) = self.entries.get(path) {
      return cached.clone();
    }
    if !visiting.insert(path.to_string()) {
      return Err(format!("cyclic import involving {path}"));
    }

    let result = (|| {
      let Some(source) = tree.read_file(path)? else {
        return Err(format!("missing spec or imported file: {path}"));
      };
      let tokens = lex_quint(&source).map_err(|err| format!("{path}: {err}"))?;
      let import_sites = extract_imports(path, &tokens)?;

      let mut import_site_map: HashMap<usize, usize> = HashMap::new();
      let mut resolved_imports = Vec::with_capacity(import_sites.len());
      let mut transitive = BTreeSet::new();

      for (slot, (tok_idx, target_path)) in import_sites.into_iter().enumerate() {
        let (target_canonical, target_transitive) = self.canonicalize_inner(tree, &target_path, visiting)?;
        transitive.insert(target_path.clone());
        transitive.extend(target_transitive);
        resolved_imports.push(target_canonical);
        import_site_map.insert(tok_idx, slot);
      }

      let mut canonical_tokens = String::new();
      for (idx, tok) in tokens.iter().enumerate() {
        if idx > 0 {
          canonical_tokens.push('\x1f');
        }
        if let Some(slot) = import_site_map.get(&idx) {
          canonical_tokens.push_str(&format!("@import:{slot}"));
        } else {
          match tok {
            | Token::Ident(s) => {
              canonical_tokens.push_str("I:");
              canonical_tokens.push_str(s);
            },
            | Token::Number(s) => {
              canonical_tokens.push_str("N:");
              canonical_tokens.push_str(s);
            },
            | Token::StringLit(s) => {
              canonical_tokens.push_str("S:");
              canonical_tokens.push_str(s);
            },
            | Token::Symbol(s) => {
              canonical_tokens.push_str("P:");
              canonical_tokens.push_str(s);
            },
          }
        }
      }

      let modules = extract_module_names(&tokens);
      Ok((CanonicalSpec { tokens: canonical_tokens, imports: resolved_imports, modules }, transitive))
    })();

    visiting.remove(path);
    self.entries.insert(path.to_string(), result.clone());
    result
  }
}

/// Loaded `quint-verify` registrations for one tree, keyed by the registered `spec` path.
#[derive(Clone, Debug, Default)]
pub struct RegistrationMap {
  /// `spec_path -> (registration_file_path, json_value_without_spec_field)`
  pub by_spec: BTreeMap<String, (String, Value)>,
}

/// Loads all `quint-verify/*.json` (and legacy `quint-verify.json` on non-working trees).
pub fn load_registrations(tree: &mut dyn FileTree) -> Result<RegistrationMap, String> {
  let mut by_spec = BTreeMap::new();

  if let Some(legacy_text) = tree.read_file("quint-verify.json")? {
    if tree.is_working_tree() {
      return Err("legacy quint-verify.json is forbidden in working tree".to_string());
    }
    let doc: Value = serde_json::from_str(&legacy_text).map_err(|err| format!("invalid quint-verify.json: {err}"))?;
    if let Some(specs) = doc.get("specs").and_then(Value::as_array) {
      for entry in specs {
        insert_registration(&mut by_spec, "quint-verify.json", entry)?;
      }
    }
  }

  let reg_files = tree.list_registration_files()?;
  for reg_path in reg_files {
    let Some(text) = tree.read_file(&reg_path)? else {
      return Err(format!("registration file disappeared: {reg_path}"));
    };
    let value: Value = serde_json::from_str(&text).map_err(|err| format!("invalid JSON in {reg_path}: {err}"))?;
    insert_registration(&mut by_spec, &reg_path, &value)?;
  }

  Ok(RegistrationMap { by_spec })
}

fn insert_registration(
  by_spec: &mut BTreeMap<String, (String, Value)>,
  reg_path: &str,
  value: &Value,
) -> Result<(), String> {
  let Some(obj) = value.as_object() else {
    return Err(format!("registration {reg_path} is not a JSON object"));
  };
  let Some(spec_path) = obj.get("spec").and_then(Value::as_str) else {
    return Err(format!("registration {reg_path} is missing string field 'spec'"));
  };
  let mut normalized = obj.clone();
  normalized.remove("spec");
  if let Some((existing_path, _)) =
    by_spec.insert(spec_path.to_string(), (reg_path.to_string(), Value::Object(normalized)))
  {
    return Err(format!("duplicate registration for {spec_path}: both {existing_path} and {reg_path}"));
  }
  Ok(())
}

impl CanonicalSpec {
  /// Collects every module name declared in this spec or any transitively imported spec, matching
  /// the module list emitted by `quint parse --out=...` (`.modules[].name`).
  fn all_modules(&self) -> BTreeSet<&str> {
    fn collect<'a>(spec: &'a CanonicalSpec, out: &mut BTreeSet<&'a str>) {
      for module in &spec.modules {
        out.insert(module.as_str());
      }
      for imported in &spec.imports {
        collect(imported, out);
      }
    }
    let mut out = BTreeSet::new();
    collect(self, &mut out);
    out
  }
}

/// Mirrors `scripts/quint-check-specs.sh::main_module` (`$base -> $stripped -> single ->
/// reg_main`) over the full parse IR module set (current file plus transitive imports).
fn effective_sim_module<'a>(
  spec_path: &'a str,
  modules: &BTreeSet<&'a str>,
  reg_entry: Option<&'a (String, Value)>,
) -> Option<&'a str> {
  let base = file_stem(spec_path);
  if modules.contains(base) {
    return Some(base);
  }
  let stripped = strip_kind_suffix(base);
  if stripped != base && modules.contains(stripped) {
    return Some(stripped);
  }
  if modules.len() == 1 {
    return modules.iter().next().copied();
  }
  let expected_reg = format!("quint-verify/{base}.json");
  if let Some((reg_path, reg_val)) = reg_entry {
    if reg_path == &expected_reg {
      if let Some(reg_main) = reg_val.get("main").and_then(Value::as_str).filter(|m| !m.is_empty()) {
        if modules.contains(reg_main) {
          return Some(reg_main);
        }
      }
    }
  }
  None
}

fn registration_matches_for_path(
  base_path: &str,
  base_reg_entry: Option<&(String, Value)>,
  head_path: &str,
  head_reg_entry: Option<&(String, Value)>,
  modules: &BTreeSet<&str>,
) -> bool {
  let base_reg_val = base_reg_entry.map(|(_, v)| v);
  let head_reg_val = head_reg_entry.map(|(_, v)| v);
  if base_reg_val != head_reg_val {
    return false;
  }
  // When a spec is renamed (filename stem changes):
  // 1. Registered specs omitting `main` change Quint's default main module.
  // 2. Crate specs whose effective simulation module in `scripts/quint-check-specs.sh::main_module`
  //    (`$base -> $stripped -> single -> reg_main`) changes or becomes unresolved must still run
  //    full verification even when Apalache `main` is pinned (#2851).
  if basename(base_path) != basename(head_path) {
    if let Some(reg) = head_reg_val {
      let has_explicit_main = reg.get("main").and_then(Value::as_str).is_some_and(|m| !m.is_empty());
      if !has_explicit_main {
        return false;
      }
    }
    let base_sim = effective_sim_module(base_path, modules, base_reg_entry);
    let head_sim = effective_sim_module(head_path, modules, head_reg_entry);
    if base_sim.is_none() || base_sim != head_sim {
      return false;
    }
  }
  true
}

/// Evaluates `target_specs` (present at HEAD) against `base_tree` and `head_tree` using
/// `quint_pr_specs_domain::verdict`.
///
/// - `base_candidates`: only the specs covered by the same check on `base`.
/// - `typecheck_covered`: specs that `ci.yml` typechecks when reduced to `Verdict::Typecheck` (any
///   touched spec not in this set receives `Verdict::Full`).
///
/// Every spec is classified strictly via `quint_pr_specs_domain::verdict`.
pub fn select_specs(
  base_tree: &mut dyn FileTree,
  head_tree: &mut dyn FileTree,
  changed_paths: &BTreeSet<String>,
  target_specs: &[String],
  base_candidates: &[String],
  typecheck_covered: &BTreeSet<String>,
) -> Result<Selection, String> {
  let mut selection = Selection::default();
  if target_specs.is_empty() {
    return Ok(selection);
  }

  let has_qnt_or_reg_change = changed_paths.iter().any(|p| {
    p.ends_with(".qnt") || p == "quint-verify.json" || (p.starts_with("quint-verify/") && p.ends_with(".json"))
  });
  if !has_qnt_or_reg_change {
    return Ok(selection);
  }

  let head_regs = load_registrations(head_tree);
  let base_regs = load_registrations(base_tree);

  let (regs_err, head_regs_map, base_regs_map, base_by_name) = match (head_regs, base_regs) {
    | (Ok(hr), Ok(br)) => {
      let mut by_name: HashMap<String, Vec<String>> = HashMap::new();
      for path in base_candidates {
        by_name.entry(basename(path).to_string()).or_default().push(path.clone());
      }
      (None, hr, br, by_name)
    },
    | (Err(err), _) | (_, Err(err)) => {
      (Some(err), RegistrationMap::default(), RegistrationMap::default(), HashMap::new())
    },
  };

  let mut head_cache = CanonicalCache::default();
  let mut base_cache = CanonicalCache::default();
  let mut changed_base_by_sig: Option<HashMap<CanonicalSpec, Vec<String>>> = None;

  for spec_path in target_specs {
    let tc_covered = typecheck_covered.contains(spec_path);
    if let Some(ref reason) = regs_err {
      eprintln!("quint-pr-specs: {spec_path} cannot be compared (full check): {reason}");
      if verdict(SpecChange {
        target_spec:               true,
        present:                   true,
        touched:                   true,
        comparable:                false,
        content_matches_base:      false,
        registration_matches_base: false,
        typecheck_covered:         tc_covered,
      }) == Verdict::Full
      {
        selection.full.push(spec_path.clone());
      }
      continue;
    }

    let head_reg_entry = head_regs_map.by_spec.get(spec_path);
    let head_reg_touched = head_reg_entry.is_some_and(|(reg_path, _)| changed_paths.contains(reg_path))
      || changed_paths.contains("quint-verify.json");
    let base_reg_at_same_path = base_regs_map.by_spec.get(spec_path);
    let base_reg_touched = base_reg_at_same_path.is_some_and(|(reg_path, _)| changed_paths.contains(reg_path));

    let direct_touched = changed_paths.contains(spec_path) || head_reg_touched || base_reg_touched;

    // Fast path: if no `.qnt` file changed in the PR and this spec's path/registration were not
    // touched, it is untouched and unchanged -> Skip.
    let any_qnt_changed = changed_paths.iter().any(|p| p.ends_with(".qnt"));
    if !direct_touched && !any_qnt_changed {
      continue;
    }

    let head_canonical = head_cache.canonicalize(head_tree, spec_path);
    let (comparable, touched, content_matches_base, registration_matches_base) = match head_canonical {
      | Err(reason) => {
        eprintln!("quint-pr-specs: {spec_path} cannot be compared (full check): {reason}");
        (false, true, false, false)
      },
      | Ok((head_sig, transitive_imports)) => {
        let import_touched = transitive_imports.iter().any(|imp| changed_paths.contains(imp));
        let touched = direct_touched || import_touched;
        if !touched {
          // Neither the spec, nor any transitive import, nor its registration was touched.
          (true, false, true, true)
        } else {
          let head_reg_val = head_reg_entry.map(|(_, v)| v);
          let candidates = base_by_name.get(basename(spec_path)).map(Vec::as_slice).unwrap_or(&[]);
          let mut found_content = false;
          let mut found_content_and_reg = false;

          for base_path in candidates {
            if let Ok((base_sig, _)) = base_cache.canonicalize(base_tree, base_path) {
              if base_sig == head_sig {
                found_content = true;
                let base_reg_val = base_regs_map.by_spec.get(base_path).map(|(_, v)| v);
                if base_reg_val == head_reg_val {
                  found_content_and_reg = true;
                  break;
                }
              }
            }
          }

          if !found_content_and_reg {
            let by_sig = changed_base_by_sig.get_or_insert_with(|| {
              let mut index: HashMap<CanonicalSpec, Vec<String>> = HashMap::new();
              for base_path in base_candidates {
                if !changed_paths.contains(base_path) {
                  continue;
                }
                if let Ok((base_sig, _)) = base_cache.canonicalize(base_tree, base_path) {
                  index.entry(base_sig).or_default().push(base_path.clone());
                }
              }
              index
            });
            if let Some(renamed_candidates) = by_sig.get(&head_sig) {
              found_content = true;
              let all_modules = head_sig.all_modules();
              for base_path in renamed_candidates {
                let base_reg_entry = base_regs_map.by_spec.get(base_path);
                if registration_matches_for_path(base_path, base_reg_entry, spec_path, head_reg_entry, &all_modules) {
                  found_content_and_reg = true;
                  break;
                }
              }
            }
          }
          (true, true, found_content, found_content_and_reg)
        }
      },
    };

    match verdict(SpecChange {
      target_spec: true,
      present: true,
      touched,
      comparable,
      content_matches_base,
      registration_matches_base,
      typecheck_covered: tc_covered,
    }) {
      | Verdict::Full => selection.full.push(spec_path.clone()),
      | Verdict::Typecheck => selection.typecheck.push(spec_path.clone()),
      | Verdict::Skip | Verdict::Deleted | Verdict::Outside => {},
    }
  }

  selection.full.sort();
  selection.typecheck.sort();
  Ok(selection)
}

/// Filesystem-backed `FileTree` for the repository working tree at `root`.
pub struct WorkTree {
  root: PathBuf,
}

impl WorkTree {
  pub fn new(root: PathBuf) -> Self {
    Self { root }
  }
}

impl FileTree for WorkTree {
  fn read_file(&mut self, path: &str) -> Result<Option<String>, String> {
    let full = self.root.join(path);
    if !full.is_file() {
      return Ok(None);
    }
    fs::read_to_string(&full).map(Some).map_err(|err| format!("cannot read {path}: {err}"))
  }

  fn list_qnt_files(&mut self) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    for top in ["crates", "tools"] {
      let dir = self.root.join(top);
      if dir.is_dir() {
        walk_qnt(&self.root, &dir, &mut found)?;
      }
    }
    found.sort();
    Ok(found)
  }

  fn list_registration_files(&mut self) -> Result<Vec<String>, String> {
    let dir = self.root.join("quint-verify");
    if !dir.is_dir() {
      return Ok(Vec::new());
    }
    let mut found = Vec::new();
    for entry in fs::read_dir(&dir).map_err(|err| format!("cannot read quint-verify/: {err}"))? {
      let entry = entry.map_err(|err| format!("cannot read quint-verify/ entry: {err}"))?;
      let path = entry.path();
      if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("json") {
        let name = entry.file_name().to_string_lossy().into_owned();
        found.push(format!("quint-verify/{name}"));
      }
    }
    found.sort();
    Ok(found)
  }

  fn is_working_tree(&self) -> bool {
    true
  }
}

fn walk_qnt(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), String> {
  for entry in fs::read_dir(dir).map_err(|err| format!("cannot read {}: {err}", dir.display()))? {
    let entry = entry.map_err(|err| format!("cannot read entry in {}: {err}", dir.display()))?;
    let name = entry.file_name();
    if name == "target" || name == "node_modules" || name == ".git" {
      continue;
    }
    let path = entry.path();
    let file_type = entry.file_type().map_err(|err| format!("cannot stat {}: {err}", path.display()))?;
    if file_type.is_dir() {
      walk_qnt(root, &path, out)?;
    } else if file_type.is_file() && path.extension().and_then(|s| s.to_str()) == Some("qnt") {
      let rel = path
        .strip_prefix(root)
        .map_err(|err| format!("strip_prefix failed for {}: {err}", path.display()))?
        .to_string_lossy()
        .replace('\\', "/");
      out.push(rel);
    }
  }
  Ok(())
}

/// Git-commit-backed `FileTree` using `git ls-tree` + a single `git cat-file --batch` worker.
pub struct GitTree {
  root:          PathBuf,
  blobs:         HashMap<String, String>,
  content_cache: HashMap<String, String>,
  batch_child:   Option<Child>,
  batch_stdin:   Option<ChildStdin>,
  batch_stdout:  Option<BufReader<ChildStdout>>,
}

impl GitTree {
  pub fn new(root: PathBuf, rev: &str) -> Result<Self, String> {
    let output = Command::new("git")
      .arg("-C")
      .arg(&root)
      .args(["ls-tree", "-r", "-z", rev])
      .output()
      .map_err(|err| format!("cannot run git ls-tree for {rev}: {err}"))?;
    if !output.status.success() {
      return Err(format!("git ls-tree {rev} failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
    }
    let mut blobs = HashMap::new();
    for record in output.stdout.split(|&b| b == 0) {
      if record.is_empty() {
        continue;
      }
      let text = std::str::from_utf8(record).map_err(|_| "git ls-tree printed non-UTF-8 path".to_string())?;
      let Some((meta, path)) = text.split_once('\t') else {
        continue;
      };
      let mut parts = meta.split_whitespace();
      let _mode = parts.next();
      let kind = parts.next();
      let oid = parts.next();
      if kind == Some("blob") {
        if let Some(oid) = oid {
          blobs.insert(path.to_string(), oid.to_string());
        }
      }
    }
    Ok(Self { root, blobs, content_cache: HashMap::new(), batch_child: None, batch_stdin: None, batch_stdout: None })
  }

  fn ensure_batch(&mut self) -> Result<(), String> {
    if self.batch_child.is_some() {
      return Ok(());
    }
    let mut child = Command::new("git")
      .arg("-C")
      .arg(&self.root)
      .args(["cat-file", "--batch"])
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .stderr(Stdio::null())
      .spawn()
      .map_err(|err| format!("cannot spawn git cat-file --batch: {err}"))?;
    let stdin = child.stdin.take().ok_or_else(|| "git cat-file stdin unavailable".to_string())?;
    let stdout = child.stdout.take().ok_or_else(|| "git cat-file stdout unavailable".to_string())?;
    self.batch_stdin = Some(stdin);
    self.batch_stdout = Some(BufReader::new(stdout));
    self.batch_child = Some(child);
    Ok(())
  }

  fn read_oid(&mut self, oid: &str) -> Result<String, String> {
    if let Some(cached) = self.content_cache.get(oid) {
      return Ok(cached.clone());
    }
    self.ensure_batch()?;
    let stdin = self.batch_stdin.as_mut().ok_or_else(|| "batch stdin missing".to_string())?;
    writeln!(stdin, "{oid}").map_err(|err| format!("failed writing to git cat-file: {err}"))?;
    stdin.flush().map_err(|err| format!("failed flushing git cat-file: {err}"))?;

    let stdout = self.batch_stdout.as_mut().ok_or_else(|| "batch stdout missing".to_string())?;
    let mut header = String::new();
    stdout.read_line(&mut header).map_err(|err| format!("failed reading git cat-file header: {err}"))?;
    let parts: Vec<&str> = header.split_whitespace().collect();
    if parts.len() < 3 || parts[1] != "blob" {
      return Err(format!("unexpected git cat-file header for {oid}: {}", header.trim()));
    }
    let size: usize = parts[2].parse().map_err(|err| format!("invalid blob size in git cat-file header: {err}"))?;
    let mut buf = vec![0u8; size];
    stdout.read_exact(&mut buf).map_err(|err| format!("failed reading git blob {oid}: {err}"))?;
    let mut nl = [0u8; 1];
    stdout.read_exact(&mut nl).map_err(|err| format!("failed reading trailing newline for {oid}: {err}"))?;
    let text = String::from_utf8(buf).map_err(|_| format!("git blob {oid} is not valid UTF-8"))?;
    self.content_cache.insert(oid.to_string(), text.clone());
    Ok(text)
  }
}

impl Drop for GitTree {
  fn drop(&mut self) {
    self.batch_stdin.take();
    self.batch_stdout.take();
    if let Some(mut child) = self.batch_child.take() {
      drop(child.wait());
    }
  }
}

impl FileTree for GitTree {
  fn read_file(&mut self, path: &str) -> Result<Option<String>, String> {
    let Some(oid) = self.blobs.get(path).cloned() else {
      return Ok(None);
    };
    self.read_oid(&oid).map(Some)
  }

  fn list_qnt_files(&mut self) -> Result<Vec<String>, String> {
    let mut found: Vec<String> = self.blobs.keys().filter(|p| p.ends_with(".qnt")).cloned().collect();
    found.sort();
    Ok(found)
  }

  fn list_registration_files(&mut self) -> Result<Vec<String>, String> {
    let mut found: Vec<String> = self
      .blobs
      .keys()
      .filter(|p| p.starts_with("quint-verify/") && p.ends_with(".json") && !p["quint-verify/".len()..].contains('/'))
      .cloned()
      .collect();
    found.sort();
    Ok(found)
  }

  fn is_working_tree(&self) -> bool {
    false
  }
}
