// SPDX-License-Identifier: Apache-2.0
//! Fail-closed verification of content-preserving `.qnt` spec moves for `xtask mbt-replay-policy`.

use std::{
  collections::{BTreeMap, BTreeSet, HashMap},
  fs,
  path::Path,
};

use super::{
  git_diff::{git_show, worktree_file_mode},
  registry::is_safe_rel_path,
};
use crate::crate_moves::{git_blob_mode, git_show_bytes};

#[cfg(test)]
#[path = "qnt_moves_test.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
  Ident(String),
  Number(String),
  StringLit(String),
  Symbol(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CanonicalFile {
  tokens:  String,
  imports: Vec<String>,
}

fn match_multi_char_op(source: &str, idx: usize) -> Option<&'static str> {
  let rest = &source[idx..];
  ["...", "<=", ">=", "==", "!=", "=>", "->", "::", ".."].into_iter().find(|&op| rest.starts_with(op))
}

fn skip_block_comment(bytes: &[u8], start: usize) -> Option<usize> {
  let mut idx = start + 2;
  while idx + 1 < bytes.len() {
    if bytes[idx] == b'*' && bytes[idx + 1] == b'/' {
      return Some(idx + 2);
    }
    idx += 1;
  }
  None
}

fn scan_string_literal(bytes: &[u8], start: usize) -> Option<usize> {
  let mut idx = start + 1;
  while idx < bytes.len() {
    match bytes[idx] {
      | b'"' => return Some(idx + 1),
      | b'\\' | b'\n' | b'\r' => return None,
      | _ => idx += 1,
    }
  }
  None
}

/// Fail-closed Quint lexer stripping `//` and `/* ... */` comments while preserving string
/// literals.
fn lex_quint(source: &str) -> Option<Vec<Token>> {
  let bytes = source.as_bytes();
  let len = bytes.len();
  for idx in 0..len {
    if bytes[idx] == b'\r' && bytes.get(idx + 1) != Some(&b'\n') {
      return None;
    }
  }
  let mut idx = 0;
  let mut tokens = Vec::new();
  while idx < len {
    let b = bytes[idx];
    if b.is_ascii_whitespace() {
      idx += 1;
    } else if b == b'/' && idx + 1 < len && bytes[idx + 1] == b'/' {
      idx += 2;
      while idx < len && bytes[idx] != b'\n' {
        idx += 1;
      }
    } else if b == b'/' && idx + 1 < len && bytes[idx + 1] == b'*' {
      idx = skip_block_comment(bytes, idx)?;
    } else if b == b'"' {
      let end = scan_string_literal(bytes, idx)?;
      tokens.push(Token::StringLit(source[idx..end].to_owned()));
      idx = end;
    } else if b == b'#' {
      return None;
    } else if b.is_ascii_alphabetic() || b == b'_' {
      let start = idx;
      idx += 1;
      while idx < len && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
        idx += 1;
      }
      tokens.push(Token::Ident(source[start..idx].to_owned()));
    } else if b.is_ascii_digit() {
      let start = idx;
      idx += 1;
      while idx < len && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
        idx += 1;
      }
      tokens.push(Token::Number(source[start..idx].to_owned()));
    } else if let Some(op) = match_multi_char_op(source, idx) {
      tokens.push(Token::Symbol(op.to_owned()));
      idx += op.len();
    } else {
      let ch = source[idx..].chars().next()?;
      tokens.push(Token::Symbol(ch.to_string()));
      idx += ch.len_utf8();
    }
  }
  Some(tokens)
}

/// Resolve a relative Quint `from "<target>"` path to a repository-relative `.qnt` path.
fn resolve_import_path(spec_path: &str, raw_target: &str) -> Option<String> {
  if raw_target.is_empty() || raw_target.starts_with('/') {
    return None;
  }
  let mut parts: Vec<&str> = match spec_path.rsplit_once('/') {
    | Some((parent, _)) => parent.split('/').filter(|part| !part.is_empty()).collect(),
    | None => Vec::new(),
  };
  let with_ext = format!("{raw_target}.qnt");
  for segment in with_ext.split('/') {
    match segment {
      | "" | "." => {},
      | ".." => {
        parts.pop()?;
      },
      | normal => parts.push(normal),
    }
  }
  (!parts.is_empty()).then(|| parts.join("/"))
}

fn parse_import_export(spec_path: &str, tokens: &[Token], start: usize) -> Option<(usize, Option<(usize, String)>)> {
  let mut idx = start + 1;
  if !matches!(tokens.get(idx), Some(Token::Ident(_))) {
    return None;
  }
  idx += 1;
  if matches!(tokens.get(idx), Some(Token::Symbol(sym)) if sym == "(") {
    let mut depth = 0usize;
    while idx < tokens.len() {
      match &tokens[idx] {
        | Token::Symbol(sym) if sym == "(" => depth += 1,
        | Token::Symbol(sym) if sym == ")" => {
          depth -= 1;
          if depth == 0 {
            idx += 1;
            break;
          }
        },
        | _ => {},
      }
      idx += 1;
    }
    if depth != 0 {
      return None;
    }
  }
  if matches!(tokens.get(idx), Some(Token::Symbol(sym)) if sym == ".") {
    idx += 1;
    match tokens.get(idx) {
      | Some(Token::Symbol(sym)) if sym == "*" => idx += 1,
      | Some(Token::Ident(_)) => idx += 1,
      | _ => return None,
    }
  }
  if matches!(tokens.get(idx), Some(Token::Ident(kw)) if kw == "as") {
    idx += 1;
    if !matches!(tokens.get(idx), Some(Token::Ident(_))) {
      return None;
    }
    idx += 1;
  }
  if matches!(tokens.get(idx), Some(Token::Ident(kw)) if kw == "from") {
    let Some(Token::StringLit(lit)) = tokens.get(idx + 1) else {
      return None;
    };
    let target = lit.strip_prefix('"')?.strip_suffix('"')?;
    let resolved = resolve_import_path(spec_path, target)?;
    return Some((idx + 2, Some((idx + 1, resolved))));
  }
  Some((idx, None))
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
  Some(CanonicalFile { tokens: canonical, imports })
}

/// Memoized fail-closed verifier for content-preserving `.qnt` spec moves between `base` and HEAD.
pub(super) struct QntMoveChecker<'a> {
  root:        &'a Path,
  base:        &'a str,
  move_cache:  BTreeMap<(String, String), bool>,
  equiv_cache: BTreeMap<(String, String), bool>,
}

impl<'a> QntMoveChecker<'a> {
  pub(super) fn new(root: &'a Path, base: &'a str) -> Self {
    Self { root, base, move_cache: BTreeMap::new(), equiv_cache: BTreeMap::new() }
  }

  /// Return `Ok(true)` iff `base_spec -> head_spec` is a pure content-preserving `.qnt` move.
  pub(super) fn is_pure_spec_move(&mut self, base_spec: &str, head_spec: &str) -> Result<bool, String> {
    if base_spec == head_spec
      || !is_safe_rel_path(base_spec)
      || !is_safe_rel_path(head_spec)
      || !base_spec.ends_with(".qnt")
      || !head_spec.ends_with(".qnt")
    {
      return Ok(false);
    }
    let key = (base_spec.to_owned(), head_spec.to_owned());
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
    let matched = self.specs_equivalent(base_spec, head_spec, &mut visiting)?;
    self.move_cache.insert(key, matched);
    Ok(matched)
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
