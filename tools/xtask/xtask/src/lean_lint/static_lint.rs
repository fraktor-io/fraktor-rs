// SPDX-License-Identifier: Apache-2.0
//! Fast static Lean 4.36 linter (`lean-lint`, #2129).
//!
//! Pure lexical checks over Lean 4 source files (no compiler reimplementation):
//! - `doc-before-import`: `/-- ... -/` or `/-! ... -/` before an `import` statement.
//! - `unqualified-spec-ok`: bare `spec_ok` without `WP.` when `WP` / `Aeneas.Std.WP` is not opened.
//! - `deprecated-if-pos-neg`: Lean 4.36 deprecated `if_pos` / `if_neg` / `dif_pos` / `dif_neg`.
//! - `sorry-or-admit`: `sorry`, `admit`, `sorryAx`, or custom `axiom` declarations.

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LintFinding {
  pub(crate) path:    String,
  pub(crate) line:    usize,
  pub(crate) rule:    &'static str,
  pub(crate) message: String,
  pub(crate) hint:    String,
}

impl LintFinding {
  pub(crate) fn format(&self) -> String {
    format!("{}:{}: [{}] {}\n  fix: {}", self.path, self.line, self.rule, self.message, self.hint)
  }
}

/// Returns `text` with Lean comments (`--`, nested `/- ... -/`), string literals, raw string
/// literals, and char literals replaced by spaces while preserving `\n` for exact line numbers.
pub(crate) fn mask_lean_source(text: &str) -> String {
  let bytes = text.as_bytes();
  let mut out = bytes.to_vec();
  let mut i = 0;
  let mut prev_ident_char = false;

  while i < bytes.len() {
    if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
      let start = i;
      i += 2;
      while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
      }
      blank(&mut out, start, i);
      prev_ident_char = false;
      continue;
    }
    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'-' {
      let start = i;
      i = skip_block_comment(bytes, i + 2);
      blank(&mut out, start, i);
      prev_ident_char = false;
      continue;
    }
    if bytes[i] == b'r' && !prev_ident_char {
      if let Some(end) = try_skip_raw_string(bytes, i) {
        blank(&mut out, i, end);
        i = end;
        prev_ident_char = false;
        continue;
      }
    }
    if bytes[i] == b'"' {
      let start = i;
      i = skip_quoted_string(bytes, i + 1);
      blank(&mut out, start, i);
      prev_ident_char = false;
      continue;
    }
    if bytes[i] == b'\'' && !prev_ident_char {
      if let Some(end) = try_skip_char_literal(bytes, i) {
        blank(&mut out, i, end);
        i = end;
        prev_ident_char = false;
        continue;
      }
    }
    prev_ident_char = is_ident_continue_byte(bytes[i]);
    i += 1;
  }

  String::from_utf8(out).unwrap_or_else(|_| text.to_string())
}

fn blank(buf: &mut [u8], start: usize, end: usize) {
  let limit = end.min(buf.len());
  for byte in &mut buf[start..limit] {
    if *byte != b'\n' {
      *byte = b' ';
    }
  }
}

fn skip_block_comment(bytes: &[u8], mut i: usize) -> usize {
  let mut depth = 1usize;
  while i < bytes.len() && depth > 0 {
    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'-' {
      depth += 1;
      i += 2;
    } else if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'/' {
      depth -= 1;
      i += 2;
    } else {
      i += 1;
    }
  }
  i
}

fn try_skip_raw_string(bytes: &[u8], start: usize) -> Option<usize> {
  let mut i = start + 1;
  let mut hashes = 0usize;
  while i < bytes.len() && bytes[i] == b'#' {
    hashes += 1;
    i += 1;
  }
  if i >= bytes.len() || bytes[i] != b'"' {
    return None;
  }
  i += 1;
  while i < bytes.len() {
    if bytes[i] == b'"' {
      let mut matched = 0;
      while matched < hashes && i + 1 + matched < bytes.len() && bytes[i + 1 + matched] == b'#' {
        matched += 1;
      }
      if matched == hashes {
        return Some(i + 1 + hashes);
      }
    }
    i += 1;
  }
  Some(bytes.len())
}

fn skip_quoted_string(bytes: &[u8], mut i: usize) -> usize {
  while i < bytes.len() {
    if bytes[i] == b'\\' {
      i = (i + 2).min(bytes.len());
      continue;
    }
    if bytes[i] == b'"' {
      return i + 1;
    }
    i += 1;
  }
  bytes.len()
}

fn try_skip_char_literal(bytes: &[u8], start: usize) -> Option<usize> {
  let i = start + 1;
  if i >= bytes.len() || bytes[i] == b'\n' || bytes[i] == b'\'' {
    return None;
  }
  let after = if bytes[i] == b'\\' {
    if i + 1 >= bytes.len() {
      return None;
    }
    if bytes[i + 1] == b'x' && i + 3 < bytes.len() {
      i + 4
    } else {
      i + 2
    }
  } else {
    let ch_len = std::str::from_utf8(&bytes[i..]).ok()?.chars().next()?.len_utf8();
    i + ch_len
  };
  if after < bytes.len() && bytes[after] == b'\'' {
    Some(after + 1)
  } else {
    None
  }
}

fn is_ident_start_byte(b: u8) -> bool {
  b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

fn is_ident_continue_byte(b: u8) -> bool {
  is_ident_start_byte(b) || b.is_ascii_digit() || matches!(b, b'\'' | b'!' | b'?')
}

struct LineIndex {
  newlines: Vec<usize>,
}

impl LineIndex {
  fn new(text: &str) -> Self {
    let newlines = text.bytes().enumerate().filter_map(|(idx, byte)| (byte == b'\n').then_some(idx)).collect();
    Self { newlines }
  }

  fn line_at(&self, byte_offset: usize) -> usize {
    self.newlines.partition_point(|&nl| nl < byte_offset) + 1
  }
}

/// Parses `import <Module>` statements from already-masked Lean source.
pub(crate) fn parse_imports(masked: &str) -> Vec<(usize, String)> {
  let mut imports = Vec::new();
  for (idx, raw_line) in masked.lines().enumerate() {
    let trimmed = raw_line.trim_start();
    let mut parts = trimmed.split_whitespace();
    let mut tok = parts.next();
    while matches!(tok, Some("public" | "private" | "meta")) {
      tok = parts.next();
    }
    if tok == Some("import") {
      if let Some(module) = parts.next() {
        imports.push((idx + 1, module.to_string()));
      }
    }
  }
  imports
}

fn matches_wp_open_ident(ident: &str, in_parens: bool) -> bool {
  if ident.is_empty() {
    return false;
  }
  ident == "WP" || ident.ends_with(".WP") || (in_parens && (ident == "spec_ok" || ident.ends_with(".spec_ok")))
}

fn opens_wp(masked: &str) -> bool {
  for line in masked.lines() {
    let trimmed = line.trim_start();
    let Some(rest) = trimmed.strip_prefix("open") else { continue };
    if !rest.starts_with(|c: char| c.is_ascii_whitespace()) {
      continue;
    }
    let mut in_parens = false;
    for raw_tok in rest.split_whitespace() {
      if !in_parens && matches!(raw_tok, "in" | "scoped" | "hiding" | "renaming") {
        break;
      }
      let mut slice = raw_tok;
      while !slice.is_empty() {
        if let Some(pos) = slice.find(['(', ')', ',']) {
          if matches_wp_open_ident(&slice[..pos], in_parens) {
            return true;
          }
          match slice.as_bytes()[pos] {
            | b'(' => in_parens = true,
            | b')' => in_parens = false,
            | _ => {},
          }
          slice = &slice[pos + 1..];
        } else {
          if matches_wp_open_ident(slice, in_parens) {
            return true;
          }
          break;
        }
      }
    }
  }
  false
}

fn find_doc_comment_lines(text: &str, lines: &LineIndex) -> Vec<(usize, &'static str)> {
  let bytes = text.as_bytes();
  let mut out = Vec::new();
  let mut i = 0;
  let mut prev_ident_char = false;

  while i < bytes.len() {
    if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
      while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
      }
      prev_ident_char = false;
      continue;
    }
    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'-' {
      if i + 2 < bytes.len() && bytes[i + 2] == b'-' {
        out.push((lines.line_at(i), "/-- ... -/"));
      } else if i + 2 < bytes.len() && bytes[i + 2] == b'!' {
        out.push((lines.line_at(i), "/-! ... -/"));
      }
      i = skip_block_comment(bytes, i + 2);
      prev_ident_char = false;
      continue;
    }
    if bytes[i] == b'r' && !prev_ident_char {
      if let Some(end) = try_skip_raw_string(bytes, i) {
        i = end;
        prev_ident_char = false;
        continue;
      }
    }
    if bytes[i] == b'"' {
      i = skip_quoted_string(bytes, i + 1);
      prev_ident_char = false;
      continue;
    }
    if bytes[i] == b'\'' && !prev_ident_char {
      if let Some(end) = try_skip_char_literal(bytes, i) {
        i = end;
        prev_ident_char = false;
        continue;
      }
    }
    prev_ident_char = is_ident_continue_byte(bytes[i]);
    i += 1;
  }
  out
}

fn check_doc_before_import(path: &str, raw: &str, masked: &str, lines: &LineIndex, findings: &mut Vec<LintFinding>) {
  let imports = parse_imports(masked);
  let Some(last_import_line) = imports.iter().map(|(line, _)| *line).max() else { return };
  for (doc_line, kind) in find_doc_comment_lines(raw, lines) {
    if doc_line < last_import_line {
      findings.push(LintFinding {
        path:    path.to_string(),
        line:    doc_line,
        rule:    "doc-before-import",
        message: format!("doc comment `{kind}` appears before `import` (last import at line {last_import_line})"),
        hint:    "Lean 4.36 rejects `/-- ... -/` and `/-! ... -/` before `import`; move the doc comment after all \
                  `import` lines or use a plain `--` / `/- ... -/` comment."
          .to_string(),
      });
    }
  }
}

struct IdentToken<'a> {
  text:      &'a str,
  start:     usize,
  end:       usize,
  qualified: bool,
  prev_word: Option<&'a str>,
}

fn iter_idents(masked: &str) -> Vec<IdentToken<'_>> {
  let bytes = masked.as_bytes();
  let mut tokens = Vec::new();
  let mut i = 0;
  let mut prev_word: Option<&str> = None;

  while i < bytes.len() {
    if !is_ident_start_byte(bytes[i]) {
      i += 1;
      continue;
    }
    let start = i;
    let qualified = start > 0 && bytes[start - 1] == b'.';
    while i < bytes.len() && is_ident_continue_byte(bytes[i]) {
      i += 1;
    }
    let word = &masked[start..i];
    tokens.push(IdentToken { text: word, start, end: i, qualified, prev_word });
    prev_word = Some(word);
  }
  tokens
}

fn looks_like_axiom_decl(masked: &str, after_axiom: usize) -> bool {
  let rest = masked[after_axiom..].trim_start();
  if rest.len() == masked[after_axiom..].len() {
    return false;
  }
  let bytes = rest.as_bytes();
  if bytes.is_empty() || !is_ident_start_byte(bytes[0]) {
    return false;
  }
  let mut i = 0;
  while i < bytes.len() && (is_ident_continue_byte(bytes[i]) || bytes[i] == b'.') {
    i += 1;
  }
  let after_name = rest[i..].trim_start();
  after_name.starts_with([':', '(', '[', '{']) || after_name.starts_with('⦃') || after_name.starts_with(".{")
}

fn deprecated_if_hint(name: &str) -> Option<&'static str> {
  match name {
    | "if_pos" => Some("`if_pos` is deprecated in Lean 4.36; use `ite_eq_left` or `simp only [h, ↓reduceIte]`."),
    | "if_neg" => Some("`if_neg` is deprecated in Lean 4.36; use `ite_eq_right` or `simp only [h, ↓reduceIte]`."),
    | "dif_pos" => Some("`dif_pos` is deprecated in Lean 4.36; use `dite_eq_left` or `simp only [h, ↓reduceDIte]`."),
    | "dif_neg" => Some("`dif_neg` is deprecated in Lean 4.36; use `dite_eq_right` or `simp only [h, ↓reduceDIte]`."),
    | _ => None,
  }
}

/// Runs all fast static Lean 4.36 lint rules on a single file.
///
/// When `generated` is true (Aeneas-extracted `Types.lean`/`Funs.lean`/`Judge.lean`), proof-tactic
/// rules (`unqualified-spec-ok`, `deprecated-if-pos-neg`) are skipped while `doc-before-import`
/// and `sorry-or-admit` remain active.
pub(crate) fn lint_file(path: &str, text: &str, generated: bool) -> Vec<LintFinding> {
  let masked = mask_lean_source(text);
  let lines = LineIndex::new(text);
  let mut findings = Vec::new();
  check_doc_before_import(path, text, &masked, &lines, &mut findings);

  let wp_opened = opens_wp(&masked);
  for tok in iter_idents(&masked) {
    if tok.text == "sorryAx" {
      findings.push(LintFinding {
        path:    path.to_string(),
        line:    lines.line_at(tok.start),
        rule:    "sorry-or-admit",
        message: "forbidden `sorryAx` reference in Lean source".to_string(),
        hint:    "Remove `sorryAx` and prove the theorem using only Lean's standard axioms.".to_string(),
      });
      continue;
    }
    if !tok.qualified && matches!(tok.text, "sorry" | "admit") {
      findings.push(LintFinding {
        path:    path.to_string(),
        line:    lines.line_at(tok.start),
        rule:    "sorry-or-admit",
        message: format!("forbidden `{}` placeholder in Lean source", tok.text),
        hint:    "Complete the proof without `sorry` or `admit`.".to_string(),
      });
      continue;
    }
    if !tok.qualified && tok.text == "axiom" && looks_like_axiom_decl(&masked, tok.end) {
      findings.push(LintFinding {
        path:    path.to_string(),
        line:    lines.line_at(tok.start),
        rule:    "sorry-or-admit",
        message: "custom `axiom` declaration is forbidden".to_string(),
        hint:    "Replace the custom `axiom` with a proved `theorem` or `lemma`.".to_string(),
      });
      continue;
    }
    if generated {
      continue;
    }
    if !tok.qualified
      && !wp_opened
      && tok.text == "spec_ok"
      && !matches!(tok.prev_word, Some("theorem" | "lemma" | "def"))
    {
      findings.push(LintFinding {
        path:    path.to_string(),
        line:    lines.line_at(tok.start),
        rule:    "unqualified-spec-ok",
        message: "unqualified `spec_ok` without `WP.` prefix".to_string(),
        hint:    "Qualify as `WP.spec_ok` (or add `open Aeneas.Std.WP`).".to_string(),
      });
      continue;
    }
    if !tok.qualified {
      if let Some(hint) = deprecated_if_hint(tok.text) {
        findings.push(LintFinding {
          path:    path.to_string(),
          line:    lines.line_at(tok.start),
          rule:    "deprecated-if-pos-neg",
          message: format!("deprecated Lean 4.36 lemma `{}`", tok.text),
          hint:    hint.to_string(),
        });
      }
    }
  }

  findings.sort_by(|a, b| a.line.cmp(&b.line).then(a.rule.cmp(b.rule)));
  findings
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn clean_file_passes_including_comments_strings_and_primes() {
    let src = "\
-- SPDX-License-Identifier: Apache-2.0
/- Plain block comment mentioning spec_ok, if_pos, sorry, /-- fake -/ -/
import Foo.Funs

/-! Module docstring AFTER imports is valid in Lean 4.36. -/

open Aeneas Aeneas.Std Result

/-- Theorem docstring mentioning if_pos and spec_ok in prose. -/
theorem clean_proof (b b' : Bool) (h' : b = true) : b = true := by
  have msg : String := \"if_pos if_neg spec_ok sorry admit\"
  have raw : String := r#\"if_pos spec_ok sorry\"#
  simp only [WP.spec_ok, h']
";
    assert_eq!(lint_file("tools/lean/Foo/Proofs.lean", src, false), vec![]);
  }

  #[test]
  fn catches_doc_comment_and_module_doc_before_import() {
    let src = "\
/-- Docstring before import breaks Lean 4.36. -/
import Foo.Types
/-! Module doc before second import also breaks Lean 4.36. -/
import Foo.Funs
";
    let findings = lint_file("tools/lean/Foo/Proofs.lean", src, false);
    assert_eq!(findings.len(), 2);
    assert_eq!((findings[0].line, findings[0].rule), (1, "doc-before-import"));
    assert_eq!((findings[1].line, findings[1].rule), (3, "doc-before-import"));
    assert!(findings[0].hint.contains("Lean 4.36"));
  }

  #[test]
  fn catches_unqualified_spec_ok_and_allows_qualified_or_opened_wp() {
    let bad = "\
import Foo.Funs
open Aeneas Aeneas.Std Result
theorem t : True := by
  simp only [spec_ok]
";
    let findings = lint_file("tools/lean/Foo/Proofs.lean", bad, false);
    assert_eq!(findings.len(), 1);
    assert_eq!((findings[0].line, findings[0].rule), (4, "unqualified-spec-ok"));
    assert!(findings[0].hint.contains("WP.spec_ok"));

    let ok_qualified = "\
import Foo.Funs
open Aeneas Aeneas.Std Result
theorem t : True := by
  simp only [WP.spec_ok]
";
    assert_eq!(lint_file("tools/lean/Foo/Proofs.lean", ok_qualified, false), vec![]);

    let ok_opened = "\
import Foo.Funs
open Aeneas Aeneas.Std Aeneas.Std.WP Result
theorem t : True := by
  simp only [spec_ok]
";
    assert_eq!(lint_file("tools/lean/Foo/Proofs.lean", ok_opened, false), vec![]);

    let ok_selective = "\
import Foo.Funs
open Aeneas.Std (WP)
theorem t : True := by
  simp only [spec_ok]
";
    assert_eq!(lint_file("tools/lean/Foo/Proofs.lean", ok_selective, false), vec![]);

    let ok_selective_multi = "\
import Foo.Funs
open Aeneas.Std (Result, WP, ok)
theorem t : True := by
  simp only [spec_ok]
";
    assert_eq!(lint_file("tools/lean/Foo/Proofs.lean", ok_selective_multi, false), vec![]);

    let bad_hiding_wp = "\
import Foo.Funs
open Aeneas.Std (Result) hiding WP
theorem t : True := by
  simp only [spec_ok]
";
    let hiding_findings = lint_file("tools/lean/Foo/Proofs.lean", bad_hiding_wp, false);
    assert_eq!(hiding_findings.len(), 1);
    assert_eq!((hiding_findings[0].line, hiding_findings[0].rule), (4, "unqualified-spec-ok"));
  }

  #[test]
  fn catches_deprecated_if_pos_if_neg_dif_pos_dif_neg() {
    let bad = "\
import Foo.Funs
theorem t : True := by
  rw [if_pos h]
  rw [if_neg h]
  rw [dif_pos h]
  rw [dif_neg h]
";
    let findings = lint_file("tools/lean/Foo/Proofs.lean", bad, false);
    assert_eq!(findings.len(), 4);
    assert_eq!(findings.iter().map(|f| f.line).collect::<Vec<_>>(), vec![3, 4, 5, 6]);
    assert!(findings[0].hint.contains("ite_eq_left"));
    assert!(findings[1].hint.contains("ite_eq_right"));
    assert!(findings[2].hint.contains("dite_eq_left"));
    assert!(findings[3].hint.contains("dite_eq_right"));
  }

  #[test]
  fn catches_sorry_admit_sorry_ax_and_custom_axiom() {
    let bad = "\
import Foo.Funs
axiom cheat : False
theorem t1 : False := by sorry
theorem t2 : False := by admit
theorem t3 : False := Foo.sorryAx
";
    let findings = lint_file("tools/lean/Foo/Proofs.lean", bad, false);
    assert_eq!(findings.len(), 4);
    assert_eq!(findings.iter().map(|f| f.line).collect::<Vec<_>>(), vec![2, 3, 4, 5]);
    assert!(findings.iter().all(|f| f.rule == "sorry-or-admit"));
  }

  #[test]
  fn generated_files_skip_tactic_rules_but_keep_sorry_and_doc_before_import() {
    let gen_src = "\
import Aeneas
def helper := if_pos
def other := spec_ok
";
    assert_eq!(lint_file("tools/lean/Foo/Funs.lean", gen_src, true), vec![]);

    let gen_bad = "/-- bad -/\nimport Aeneas\ndef broken := sorry\n";
    let findings = lint_file("tools/lean/Foo/Funs.lean", gen_bad, true);
    assert_eq!(findings.iter().map(|f| (f.line, f.rule)).collect::<Vec<_>>(), vec![
      (1, "doc-before-import"),
      (3, "sorry-or-admit"),
    ]);
  }

  #[test]
  fn line_index_matches_naive_newline_count_and_scales_to_large_files() {
    for sample in ["", "single", "a\nb\nc", "a\nb\nc\n", "\n\n", "a\r\nb\r\n"] {
      let idx = LineIndex::new(sample);
      for offset in 0..=sample.len() + 2 {
        let expected = sample[..offset.min(sample.len())].bytes().filter(|&b| b == b'\n').count() + 1;
        assert_eq!(idx.line_at(offset), expected, "sample={sample:?}, offset={offset}");
      }
    }

    let mut large = String::from("import Aeneas\n");
    for n in 0..10_000 {
      large.push_str(&format!("def f_{n} (x : Nat) : Nat := x + {n}\n"));
    }
    large.push_str("def broken : Nat := sorry\n");
    let findings = lint_file("tools/lean/Large/Funs.lean", &large, true);
    assert_eq!(findings.len(), 1);
    assert_eq!((findings[0].line, findings[0].rule), (10_002, "sorry-or-admit"));
  }
}
