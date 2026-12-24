// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::Path,
  str::from_utf8,
};

use super::{CacheError, Sha256Digest};

#[cfg(test)]
#[path = "qnt_closure_test.rs"]
mod tests;

const CLOSURE_DOMAIN_TAG: &[u8] = b"fraktor-itf-qnt-closure-v1\n";

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
  Ident(String),
  Number(String),
  StringLit(String),
  Symbol(String),
}

/// Deterministic transitive `.qnt` import closure and domain-separated SHA-256 computation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QntClosure {
  files: BTreeMap<String, Vec<u8>>,
}

impl QntClosure {
  /// Creates a closure from pre-collected `(repo_relative_path -> raw_bytes)` entries.
  #[must_use]
  pub const fn from_files(files: BTreeMap<String, Vec<u8>>) -> Self {
    Self { files }
  }

  /// Collects `root_spec` and every transitively imported `.qnt` file under `repo_root`.
  ///
  /// # Errors
  ///
  /// Returns [`CacheError::MissingQnt`], [`CacheError::MissingImport`],
  /// [`CacheError::CyclicImport`], or [`CacheError::InvalidQnt`] on any missing, cyclic, or
  /// unparseable `.qnt` file.
  pub fn collect(repo_root: &Path, entry_id: &str, root_spec: &str) -> Result<Self, CacheError> {
    if !is_safe_rel_path(root_spec) || !root_spec.ends_with(".qnt") {
      return Err(CacheError::InvalidQnt {
        entry_id: entry_id.to_owned(),
        path: root_spec.to_owned(),
        detail: "unsafe or non-.qnt repository-relative path".to_owned(),
      });
    }
    let mut files = BTreeMap::new();
    let mut visiting = BTreeSet::new();
    visit_qnt(repo_root, entry_id, root_spec, None, &mut visiting, &mut files)?;
    Ok(Self { files })
  }

  /// Returns the sorted map of repository-relative `.qnt` paths to raw bytes in this closure.
  #[must_use]
  pub const fn files(&self) -> &BTreeMap<String, Vec<u8>> {
    &self.files
  }

  /// Computes the domain-separated lowercase hex SHA-256 digest of this `.qnt` closure.
  #[must_use]
  pub fn sha256_hex(&self) -> String {
    let mut hasher = Sha256Digest::new();
    hasher.update(CLOSURE_DOMAIN_TAG);
    hasher.update((self.files.len() as u64).to_be_bytes().as_slice());
    for (path, bytes) in &self.files {
      hasher.update((path.len() as u64).to_be_bytes().as_slice());
      hasher.update(path.as_bytes());
      hasher.update((bytes.len() as u64).to_be_bytes().as_slice());
      hasher.update(bytes);
    }
    hasher.finalize_hex()
  }
}

pub(crate) fn is_safe_rel_path(path: &str) -> bool {
  !path.is_empty()
    && !path.starts_with('/')
    && !path.contains('\\')
    && path.split('/').all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

fn visit_qnt(
  repo_root: &Path,
  entry_id: &str,
  rel_path: &str,
  imported_from: Option<&str>,
  visiting: &mut BTreeSet<String>,
  files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), CacheError> {
  if files.contains_key(rel_path) {
    return Ok(());
  }
  if !visiting.insert(rel_path.to_owned()) {
    return Err(CacheError::CyclicImport { entry_id: entry_id.to_owned(), path: rel_path.to_owned() });
  }

  let bytes = match fs::read(repo_root.join(rel_path)) {
    | Ok(bytes) => bytes,
    | Err(err) if err.kind() == ErrorKind::NotFound => {
      visiting.remove(rel_path);
      return match imported_from {
        | Some(parent) => Err(CacheError::MissingImport {
          entry_id: entry_id.to_owned(),
          from_spec: parent.to_owned(),
          missing: rel_path.to_owned(),
        }),
        | None => Err(CacheError::MissingQnt { entry_id: entry_id.to_owned(), spec: rel_path.to_owned() }),
      };
    },
    | Err(err) => {
      visiting.remove(rel_path);
      return Err(CacheError::InvalidQnt {
        entry_id: entry_id.to_owned(),
        path: rel_path.to_owned(),
        detail: err.to_string(),
      });
    },
  };

  let source = match from_utf8(&bytes) {
    | Ok(text) => text,
    | Err(err) => {
      visiting.remove(rel_path);
      return Err(CacheError::InvalidQnt {
        entry_id: entry_id.to_owned(),
        path: rel_path.to_owned(),
        detail: format!("invalid UTF-8: {err}"),
      });
    },
  };

  let imports = match extract_direct_imports(rel_path, source) {
    | Ok(imports) => imports,
    | Err(detail) => {
      visiting.remove(rel_path);
      return Err(CacheError::InvalidQnt { entry_id: entry_id.to_owned(), path: rel_path.to_owned(), detail });
    },
  };

  for target in imports {
    visit_qnt(repo_root, entry_id, &target, Some(rel_path), visiting, files)?;
  }

  visiting.remove(rel_path);
  files.insert(rel_path.to_owned(), bytes);
  Ok(())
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

fn parse_import_export(spec_path: &str, tokens: &[Token], start: usize) -> Option<(usize, Option<String>)> {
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
    return Some((idx + 2, Some(resolved)));
  }
  Some((idx, None))
}

fn extract_direct_imports(spec_path: &str, source: &str) -> Result<Vec<String>, String> {
  let tokens = lex_quint(source).ok_or_else(|| format!("cannot lex Quint source `{spec_path}`"))?;
  let mut imports = Vec::new();
  let mut idx = 0;

  while idx < tokens.len() {
    match &tokens[idx] {
      | Token::Ident(kw) if kw == "import" || kw == "export" => {
        let (next_idx, found) = parse_import_export(spec_path, &tokens, idx)
          .ok_or_else(|| format!("unrecognized `{kw}` form in `{spec_path}`"))?;
        if let Some(resolved) = found {
          imports.push(resolved);
        }
        idx = next_idx;
      },
      | Token::Ident(kw) if kw == "from" => {
        if matches!(tokens.get(idx + 1), Some(Token::StringLit(_))) {
          return Err(format!("unexpected `from \"...\"` outside import/export in `{spec_path}`"));
        }
        idx += 1;
      },
      | _ => idx += 1,
    }
  }
  Ok(imports)
}
