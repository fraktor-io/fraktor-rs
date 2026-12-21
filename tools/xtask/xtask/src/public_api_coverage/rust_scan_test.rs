// SPDX-License-Identifier: Apache-2.0
use std::{fs, path::Path};

use super::{closing_index, find_fn_matches, lex_rust, rust_functions};

#[test]
fn char_literals_next_to_braces_keep_the_whole_body() {
  for literal in [r"'\n'", r"'\''", r"'\\'", r"'\x41'", r"'\u{1F600}'", "'{'", "'}'"] {
    for shape in [
      format!("let _ = match {literal}{{'a' => 0, _ => 1}};"),
      format!("let _ = ({literal}, {literal});"),
      format!("if {literal} == 'a' {{ return; }}"),
    ] {
      let source = format!("#[test]\nfn property() {{\n  {shape}\n  for _ in 0..2 {{ assert!(true); }}\n}}\n");
      let fns = rust_functions(&source);
      let body = &fns["property"].as_ref().expect("property body").1;
      assert!(body.contains("for _ in 0..2"), "missing loop in body for `{shape}`");
    }
  }
}

fn collect_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
  let Ok(entries) = fs::read_dir(dir) else { return };
  for entry in entries.flatten() {
    let path = entry.path();
    if path.is_symlink() {
      continue;
    }
    if path.is_dir() {
      if path.file_name().is_some_and(|n| n == "target") {
        continue;
      }
      collect_rs_files(&path, out);
    } else if path.extension().is_some_and(|e| e == "rs") {
      out.push(path);
    }
  }
}

#[test]
fn every_function_in_the_repository_closes_on_balanced_delimiters() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let mut files = Vec::new();
  collect_rs_files(&root.join("crates"), &mut files);
  collect_rs_files(&root.join("tools"), &mut files);
  files.sort();
  assert!(!files.is_empty(), "expected Rust sources under crates/ and tools/");
  for path in files {
    let raw = fs::read(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let text = String::from_utf8_lossy(&raw);
    let (_, masked) = lex_rust(&text);
    let open_brace = masked.bytes().filter(|&b| b == b'{').count();
    let close_brace = masked.bytes().filter(|&b| b == b'}').count();
    let open_paren = masked.bytes().filter(|&b| b == b'(').count();
    let close_paren = masked.bytes().filter(|&b| b == b')').count();
    assert_eq!((open_brace, open_paren), (close_brace, close_paren), "unbalanced delimiters in {}", path.display());
    for (_, name, body_start) in find_fn_matches(&masked) {
      let end = closing_index(&masked, body_start, b'{', b'}');
      assert!(end < masked.len(), "unclosed function `{name}` in {}", path.display());
    }
  }
}
