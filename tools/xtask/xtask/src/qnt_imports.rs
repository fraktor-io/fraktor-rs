// SPDX-License-Identifier: Apache-2.0
//! Shared fail-closed Quint lexer and `import`/`export ... from "<path>"` resolver.
//!
//! Reused by both `mbt_replay_policy::qnt_moves` and `itf_cache::qnt_closure`.

/// One lexical token from a `.qnt` source file with comments removed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Token {
  Ident(String),
  Number(String),
  StringLit(String),
  Symbol(String),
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
pub(crate) fn lex_quint(source: &str) -> Option<Vec<Token>> {
  lex_quint_with_offsets(source).map(|tokens| tokens.into_iter().map(|(_, token)| token).collect())
}

/// [`lex_quint`] with the byte offset at which each token starts.
pub(crate) fn lex_quint_with_offsets(source: &str) -> Option<Vec<(usize, Token)>> {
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
      tokens.push((idx, Token::StringLit(source[idx..end].to_owned())));
      idx = end;
    } else if b == b'#' {
      return None;
    } else if b.is_ascii_alphabetic() || b == b'_' {
      let start = idx;
      idx += 1;
      while idx < len && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
        idx += 1;
      }
      tokens.push((start, Token::Ident(source[start..idx].to_owned())));
    } else if b.is_ascii_digit() {
      let start = idx;
      idx += 1;
      while idx < len && (bytes[idx].is_ascii_alphanumeric() || bytes[idx] == b'_') {
        idx += 1;
      }
      tokens.push((start, Token::Number(source[start..idx].to_owned())));
    } else if let Some(op) = match_multi_char_op(source, idx) {
      tokens.push((idx, Token::Symbol(op.to_owned())));
      idx += op.len();
    } else {
      let ch = source[idx..].chars().next()?;
      tokens.push((idx, Token::Symbol(ch.to_string())));
      idx += ch.len_utf8();
    }
  }
  Some(tokens)
}

/// Resolve a relative Quint `from "<target>"` path to a repository-relative `.qnt` path.
pub(crate) fn resolve_import_path(spec_path: &str, raw_target: &str) -> Option<String> {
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

/// Parse one `import`/`export` clause starting at `tokens[start]`, returning the next token index
/// and the optional `(path_token_index, resolved_repo_path)`.
pub(crate) fn parse_import_export(
  spec_path: &str,
  tokens: &[Token],
  start: usize,
) -> Option<(usize, Option<(usize, String)>)> {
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

/// Extract all resolved repository-relative `.qnt` import paths referenced by `source`.
///
/// Fails closed (`Err`) on unterminated comments/strings, unrecognized `import`/`export` syntax,
/// stray `from "<string>"`, or path traversal escaping the repository root.
pub(crate) fn extract_direct_imports(spec_path: &str, source: &str) -> Result<Vec<String>, String> {
  let tokens = lex_quint(source).ok_or_else(|| format!("cannot lex Quint source `{spec_path}`"))?;
  let mut imports = Vec::new();
  let mut idx = 0;

  while idx < tokens.len() {
    match &tokens[idx] {
      | Token::Ident(kw) if kw == "import" || kw == "export" => {
        let (next_idx, found) = parse_import_export(spec_path, &tokens, idx)
          .ok_or_else(|| format!("unrecognized `{kw}` form in `{spec_path}`"))?;
        if let Some((_, resolved)) = found {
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
