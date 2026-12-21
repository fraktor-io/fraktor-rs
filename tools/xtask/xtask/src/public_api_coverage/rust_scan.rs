// SPDX-License-Identifier: Apache-2.0
//! Rust source lexer, PBT property-case analyzer, and MBT source quality checks.
//!
//! Mirrors `scripts/check_mbt_gate_scan.py` and `scripts/public_api_verif_evidence.py`.
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
#[path = "rust_scan_test.rs"]
mod tests;

pub(super) const PBT_SHAPES: &str = "accepted: an assertion, panic!, unreachable!, `?;`, return Err or bail! inside a \
  for/while/loop body or a for_each/try_for_each/all/any closure, or assert!(...all/any(...)); or a same-file helper \
  called there by name that asserts or panics, or returns an error the call consumes with ?, .unwrap() or .expect(). \
  Closures bound outside the loop, method calls and path calls are not followed";

pub(super) type FunctionMap = BTreeMap<String, Option<(String, String)>>;

fn is_ident_char(ch: char) -> bool {
  ch.is_alphanumeric() || ch == '_'
}

fn is_ident_start_char(ch: char) -> bool {
  ch.is_alphabetic() || ch == '_'
}

fn prev_char(text: &str, byte_idx: usize) -> Option<char> {
  text[..byte_idx].chars().next_back()
}

fn skip_whitespace(text: &str, mut pos: usize) -> usize {
  while let Some(ch) = text[pos..].chars().next() {
    if ch.is_whitespace() {
      pos += ch.len_utf8();
    } else {
      break;
    }
  }
  pos
}

fn scan_ident_end(text: &str, mut pos: usize) -> usize {
  while let Some(ch) = text[pos..].chars().next() {
    if is_ident_char(ch) {
      pos += ch.len_utf8();
    } else {
      break;
    }
  }
  pos
}

fn blank_bytes(buf: &mut [u8], start: usize, end: usize) {
  for byte in &mut buf[start..end] {
    if *byte != b'\n' {
      *byte = b' ';
    }
  }
}

fn match_raw_string_start(bytes: &[u8], start: usize) -> Option<(usize, usize)> {
  let mut i = start;
  if matches!(bytes.get(i), Some(b'b' | b'c')) {
    i += 1;
  }
  if bytes.get(i) != Some(&b'r') {
    return None;
  }
  i += 1;
  let hash_start = i;
  while bytes.get(i) == Some(&b'#') {
    i += 1;
  }
  (bytes.get(i) == Some(&b'"')).then_some((i - hash_start, i + 1))
}

fn match_char_literal(bytes: &[u8], start: usize) -> Option<usize> {
  if bytes.get(start) != Some(&b'\'') {
    return None;
  }
  let mut i = start + 1;
  let &first = bytes.get(i)?;
  if first == b'\\' {
    i += 1;
    let &esc = bytes.get(i)?;
    if esc == b'x' {
      if bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
        && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit)
        && bytes.get(i + 3) == Some(&b'\'')
      {
        return Some(i + 4);
      }
      return None;
    }
    if esc == b'u' && bytes.get(i + 1) == Some(&b'{') {
      let mut j = i + 2;
      let start_hex = j;
      while bytes.get(j).is_some_and(|b| b.is_ascii_hexdigit() || *b == b'_') {
        j += 1;
      }
      if j > start_hex && bytes.get(j) == Some(&b'}') && bytes.get(j + 1) == Some(&b'\'') {
        return Some(j + 2);
      }
      return None;
    }
    // Single escaped char (may be multi-byte UTF-8).
    let rest = std::str::from_utf8(&bytes[i..]).ok()?;
    let ch = rest.chars().next()?;
    let end_char = i + ch.len_utf8();
    return (bytes.get(end_char) == Some(&b'\'')).then_some(end_char + 1);
  }
  if first == b'\'' || first == b'\n' {
    return None;
  }
  let rest = std::str::from_utf8(&bytes[i..]).ok()?;
  let ch = rest.chars().next()?;
  let end_char = i + ch.len_utf8();
  (bytes.get(end_char) == Some(&b'\'')).then_some(end_char + 1)
}

/// Returns `(code_without_comments, masked_with_blanked_literals)` keeping identical byte offsets.
pub(super) fn lex_rust(text: &str) -> (String, String) {
  let bytes = text.as_bytes();
  let mut code = bytes.to_vec();
  let mut masked = bytes.to_vec();
  let mut i = 0;
  let len = bytes.len();
  while i < len {
    if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'/' {
      let mut end = i + 2;
      while end < len && bytes[end] != b'\n' {
        end += 1;
      }
      blank_bytes(&mut code, i, end);
      blank_bytes(&mut masked, i, end);
      i = end;
    } else if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
      let mut depth = 1usize;
      let mut end = i + 2;
      while end < len && depth > 0 {
        if end + 1 < len && bytes[end] == b'/' && bytes[end + 1] == b'*' {
          depth += 1;
          end += 2;
        } else if end + 1 < len && bytes[end] == b'*' && bytes[end + 1] == b'/' {
          depth -= 1;
          end += 2;
        } else {
          end += 1;
        }
      }
      blank_bytes(&mut code, i, end);
      blank_bytes(&mut masked, i, end);
      i = end;
    } else if let Some((hashes, body_start)) = matches!(bytes[i], b'b' | b'c' | b'r')
      .then(|| (!prev_char(text, i).is_some_and(is_ident_char)).then(|| match_raw_string_start(bytes, i)))
      .flatten()
      .flatten()
    {
      let mut close = body_start;
      let mut found = None;
      while close < len {
        if bytes[close] == b'"' && close + hashes < len && (0..hashes).all(|k| bytes[close + 1 + k] == b'#') {
          found = Some(close);
          break;
        }
        close += 1;
      }
      let end_blank = found.unwrap_or(len);
      blank_bytes(&mut masked, body_start, end_blank);
      i = found.map_or(len, |pos| pos + 1 + hashes);
    } else if bytes[i] == b'"' {
      let mut end = i + 1;
      while end < len && bytes[end] != b'"' {
        end += if bytes[end] == b'\\' { 2 } else { 1 };
      }
      blank_bytes(&mut masked, i + 1, end.min(len));
      i = (end + 1).min(len);
    } else if let Some(end) = (bytes[i] == b'\'').then(|| match_char_literal(bytes, i)).flatten() {
      blank_bytes(&mut masked, i + 1, end - 1);
      i = end;
    } else {
      i += 1;
    }
  }
  (
    String::from_utf8(code).expect("valid UTF-8 after comment blanking"),
    String::from_utf8(masked).expect("valid UTF-8 after literal blanking"),
  )
}

pub(super) fn closing_index(masked: &str, start: usize, opening: u8, closing: u8) -> usize {
  let bytes = masked.as_bytes();
  let mut depth = 1usize;
  let mut i = start;
  while i < bytes.len() {
    if bytes[i] == opening {
      depth += 1;
    } else if bytes[i] == closing {
      depth -= 1;
      if depth == 0 {
        return i;
      }
    }
    i += 1;
  }
  i
}

/// Scans `RUST_FN` matches on `masked`: `(attrs_slice, fn_name, open_brace_after)`.
fn find_fn_matches(masked: &str) -> Vec<(&str, String, usize)> {
  let bytes = masked.as_bytes();
  let mut out = Vec::new();
  let mut pos = 0;
  while pos < bytes.len() {
    let line_start = pos;
    let mut i = line_start;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
      i += 1;
    }
    let attrs_start = i;
    loop {
      if i + 1 < bytes.len() && bytes[i] == b'#' && bytes[i + 1] == b'[' {
        let mut line_end = i + 2;
        while line_end < bytes.len() && bytes[line_end] != b'\n' {
          line_end += 1;
        }
        let Some(last_close) = (i + 2..line_end).rev().find(|&k| bytes[k] == b']') else {
          break;
        };
        i = last_close + 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
          i += 1;
        }
      } else {
        break;
      }
    }
    let attrs_end = i;
    // Optional `pub` or `pub(...)` followed by whitespace.
    if masked[i..].starts_with("pub") {
      let mut j = i + 3;
      if bytes.get(j) == Some(&b'(') {
        j += 1;
        while j < bytes.len() && bytes[j] != b')' {
          j += 1;
        }
        if j < bytes.len() {
          j += 1;
        }
      }
      let next = skip_whitespace(masked, j);
      if next > j {
        i = next;
      }
    }
    // Optional `async` followed by whitespace.
    if masked[i..].starts_with("async") {
      let next = skip_whitespace(masked, i + 5);
      if next > i + 5 {
        i = next;
      }
    }
    if masked[i..].starts_with("fn") {
      let name_start = skip_whitespace(masked, i + 2);
      if name_start > i + 2 {
        let name_end = scan_ident_end(masked, name_start);
        if name_end > name_start {
          let name = masked[name_start..name_end].to_owned();
          let mut sig = name_end;
          while sig < bytes.len() && bytes[sig] != b'{' && bytes[sig] != b';' {
            sig += 1;
          }
          if sig < bytes.len() && bytes[sig] == b'{' {
            out.push((&masked[attrs_start..attrs_end], name, sig + 1));
            pos = sig + 1;
            while pos < bytes.len() && bytes[pos] != b'\n' {
              pos += 1;
            }
            if pos < bytes.len() {
              pos += 1;
            }
            continue;
          }
        }
      }
    }
    while pos < bytes.len() && bytes[pos] != b'\n' {
      pos += 1;
    }
    if pos < bytes.len() {
      pos += 1;
    }
  }
  out
}

pub(super) fn rust_functions(text: &str) -> FunctionMap {
  let (code, masked) = lex_rust(text);
  let mut functions = FunctionMap::new();
  for (attrs, name, body_start) in find_fn_matches(&masked) {
    let end = closing_index(&masked, body_start, b'{', b'}');
    functions
      .entry(name)
      .and_modify(|slot| *slot = None)
      .or_insert_with(|| Some((attrs.to_owned(), code[body_start..end].to_owned())));
  }
  functions
}

fn has_rust_test_attr(attrs: &str) -> bool {
  let bytes = attrs.as_bytes();
  let mut i = 0;
  while let Some(ch) = attrs[i..].chars().next() {
    if ch == '#' && bytes.get(i + 1) == Some(&b'[') {
      let mut j = i + 2;
      loop {
        let seg_start = j;
        j = scan_ident_end(attrs, j);
        let seg = &attrs[seg_start..j];
        if attrs[j..].starts_with("::") {
          j += 2;
          continue;
        }
        if seg == "test" {
          j = skip_whitespace(attrs, j);
          if matches!(bytes.get(j), Some(b'(' | b']')) {
            return true;
          }
        }
        break;
      }
    }
    i += ch.len_utf8();
  }
  false
}

pub(super) fn validate_test_exists(functions: &FunctionMap, name: &str, path: &str) -> Result<(), String> {
  if let Some(slot) = functions.get(name) {
    let Some((attrs, _)) = slot else {
      return Err(format!("{path}: Rust function `{name}` is defined more than once"));
    };
    if has_rust_test_attr(attrs) {
      return Ok(());
    }
  }
  Err(format!("{path}: Rust test `{name}` not found"))
}

fn find_rust_calls(masked: &str) -> Vec<(String, usize)> {
  let bytes = masked.as_bytes();
  let mut out = Vec::new();
  let mut i = 0;
  while let Some(ch) = masked[i..].chars().next() {
    let prev = prev_char(masked, i);
    if is_ident_start_char(ch) && !prev.is_some_and(|p| matches!(p, '.' | ':') || is_ident_char(p)) {
      let start = i;
      i = scan_ident_end(masked, i + ch.len_utf8());
      let name = &masked[start..i];
      let j = skip_whitespace(masked, i);
      if bytes.get(j) == Some(&b'(') {
        out.push((name.to_owned(), j + 1));
      }
    } else {
      i += ch.len_utf8();
    }
  }
  out
}

fn reached_names(functions: &FunctionMap, test: &str) -> Vec<String> {
  let mut stack = vec![test.to_owned()];
  let mut seen = Vec::new();
  let mut seen_set = BTreeSet::new();
  while let Some(name) = stack.pop() {
    if !seen_set.insert(name.clone()) {
      continue;
    }
    let Some(Some((_, body))) = functions.get(&name) else {
      continue;
    };
    seen.push(name);
    let (_, masked) = lex_rust(body);
    for (callee, _) in find_rust_calls(&masked) {
      stack.push(callee);
    }
  }
  seen
}

fn reached_bodies(functions: &FunctionMap, test: &str) -> String {
  reached_names(functions, test)
    .into_iter()
    .filter_map(|name| functions.get(&name).and_then(Option::as_ref).map(|(_, b)| b.as_str()))
    .collect::<Vec<_>>()
    .join("\n")
}

fn has_panic_check(text: &str) -> bool {
  let bytes = text.as_bytes();
  let mut i = 0;
  while let Some(ch) = text[i..].chars().next() {
    if is_ident_start_char(ch) && !prev_char(text, i).is_some_and(is_ident_char) {
      let start = i;
      i = scan_ident_end(text, i + ch.len_utf8());
      if bytes.get(i) == Some(&b'!') {
        let ident = &text[start..i];
        if ident.starts_with("assert") || ident.starts_with("prop_assert") || ident == "panic" || ident == "unreachable"
        {
          return true;
        }
      }
    } else {
      i += ch.len_utf8();
    }
  }
  false
}

fn has_failure_return(text: &str) -> bool {
  let bytes = text.as_bytes();
  let mut i = 0;
  while let Some(ch) = text[i..].chars().next() {
    if ch == '?' {
      let j = skip_whitespace(text, i + 1);
      if bytes.get(j) == Some(&b';') {
        return true;
      }
      i += 1;
    } else if is_ident_start_char(ch) && !prev_char(text, i).is_some_and(is_ident_char) {
      let start = i;
      i = scan_ident_end(text, i + ch.len_utf8());
      let ident = &text[start..i];
      if ident == "bail" && bytes.get(i) == Some(&b'!') {
        return true;
      }
      if ident == "return" {
        let j = skip_whitespace(text, i);
        if j > i && text[j..].starts_with("Err") {
          let k = skip_whitespace(text, j + 3);
          if bytes.get(k) == Some(&b'(') {
            return true;
          }
        }
      }
    } else {
      i += ch.len_utf8();
    }
  }
  false
}

fn result_used_at(region: &str, pos: usize) -> bool {
  let bytes = region.as_bytes();
  let mut i = skip_whitespace(region, pos);
  if bytes.get(i) == Some(&b'?') {
    return true;
  }
  if bytes.get(i) == Some(&b'.') {
    i = skip_whitespace(region, i + 1);
    let method_start = i;
    i = scan_ident_end(region, i);
    let method = &region[method_start..i];
    if matches!(method, "unwrap" | "expect") {
      i = skip_whitespace(region, i);
      return bytes.get(i) == Some(&b'(');
    }
  }
  false
}

fn has_open_assertion(statement: &str) -> bool {
  let bytes = statement.as_bytes();
  let mut i = 0;
  while let Some(ch) = statement[i..].chars().next() {
    if is_ident_start_char(ch) && !prev_char(statement, i).is_some_and(is_ident_char) {
      let start = i;
      i = scan_ident_end(statement, i + ch.len_utf8());
      let ident = &statement[start..i];
      if bytes.get(i) == Some(&b'!') && (ident.starts_with("assert") || ident.starts_with("prop_assert")) {
        let j = skip_whitespace(statement, i + 1);
        if bytes.get(j) == Some(&b'(') && !statement[j + 1..].contains(';') {
          return true;
        }
      }
    } else {
      i += ch.len_utf8();
    }
  }
  false
}

fn case_regions(masked: &str) -> Vec<&str> {
  let bytes = masked.as_bytes();
  let mut regions = Vec::new();
  let mut i = 0;
  while let Some(ch) = masked[i..].chars().next() {
    if is_ident_start_char(ch) && !prev_char(masked, i).is_some_and(is_ident_char) {
      let start = i;
      i = scan_ident_end(masked, i + ch.len_utf8());
      let kw = &masked[start..i];
      if kw == "for" && masked[i..].starts_with(char::is_whitespace) {
        let mut j = i;
        let mut saw_in = false;
        while let Some(c) = masked[j..].chars().next() {
          if matches!(c, '{' | ';') {
            break;
          }
          if j > i
            && prev_char(masked, j).is_some_and(char::is_whitespace)
            && masked[j..].starts_with("in")
            && masked[j + 2..].starts_with(char::is_whitespace)
          {
            saw_in = true;
          }
          j += c.len_utf8();
        }
        if saw_in && bytes.get(j) == Some(&b'{') {
          let end = closing_index(masked, j + 1, b'{', b'}');
          regions.push(&masked[j + 1..end]);
        }
      } else if kw == "while" && masked[i..].starts_with(char::is_whitespace) {
        let mut j = i;
        while j < bytes.len() && bytes[j] != b'{' && bytes[j] != b';' {
          j += 1;
        }
        if bytes.get(j) == Some(&b'{') {
          let end = closing_index(masked, j + 1, b'{', b'}');
          regions.push(&masked[j + 1..end]);
        }
      } else if kw == "loop" {
        let j = skip_whitespace(masked, i);
        if bytes.get(j) == Some(&b'{') {
          let end = closing_index(masked, j + 1, b'{', b'}');
          regions.push(&masked[j + 1..end]);
        }
      }
    } else if ch == '.' {
      let dot = i;
      let m_start = i + 1;
      i = scan_ident_end(masked, m_start);
      let method = &masked[m_start..i];
      if matches!(method, "for_each" | "try_for_each" | "all" | "any") {
        let j = skip_whitespace(masked, i);
        if bytes.get(j) == Some(&b'(') {
          let end = closing_index(masked, j + 1, b'(', b')');
          regions.push(&masked[j + 1..end]);
          if matches!(method, "all" | "any") {
            let stmt = masked[..dot].rsplit_once(';').map_or(&masked[..dot], |(_, tail)| tail);
            if has_open_assertion(stmt) {
              regions.push(stmt);
            }
          }
        }
      }
    } else {
      i += ch.len_utf8();
    }
  }
  regions
}

pub(super) fn checks_each_case(functions: &FunctionMap, test: &str) -> bool {
  let helper_checks = |region: &str, callee: &str, args_start: usize| -> bool {
    if !matches!(functions.get(callee), Some(Some(_))) {
      return false;
    }
    let helper_masked = lex_rust(&reached_bodies(functions, callee)).1;
    let close = closing_index(region, args_start, b'(', b')');
    let used = close < region.len() && result_used_at(region, close + 1);
    has_panic_check(&helper_masked) || (used && has_failure_return(&helper_masked))
  };
  let region_checks = |region: &str| -> bool {
    if has_panic_check(region) || has_failure_return(region) {
      return true;
    }
    find_rust_calls(region).into_iter().any(|(callee, args_start)| helper_checks(region, &callee, args_start))
  };
  for name in reached_names(functions, test) {
    let Some(Some((_, body))) = functions.get(&name) else { continue };
    let (_, masked) = lex_rust(body);
    if case_regions(&masked).into_iter().any(region_checks) {
      return true;
    }
  }
  false
}

/// Checks whether a Rust source declares `fn (r#)?<leaf>(`.
pub(super) fn has_fn_decl(source: &str, leaf: &str) -> bool {
  let bytes = source.as_bytes();
  let mut i = 0;
  while let Some(ch) = source[i..].chars().next() {
    if source[i..].starts_with("fn") && !prev_char(source, i).is_some_and(is_ident_char) {
      let mut j = skip_whitespace(source, i + 2);
      if j > i + 2 {
        if source[j..].starts_with("r#") {
          j += 2;
        }
        if source[j..].starts_with(leaf) {
          let k = skip_whitespace(source, j + leaf.len());
          if bytes.get(k) == Some(&b'(') {
            return true;
          }
        }
      }
    }
    i += ch.len_utf8();
  }
  false
}
