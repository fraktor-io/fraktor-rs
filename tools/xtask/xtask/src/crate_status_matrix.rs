// SPDX-License-Identifier: Apache-2.0
//! `xtask crate-status-matrix --write|--check`: generates the crate status page of the
//! documentation site from the files of the workspace (#3535). It reads only files that
//! `git ls-files` lists, so the same tree gives the same page on every machine.

use std::{fs, path::Path};

use matrix::Matrix;
use page::Language;

use super::domain_primitives::tree_at;

mod matrix;
mod maturity;
mod page;
mod sources;

#[cfg(test)]
#[path = "crate_status_matrix_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask crate-status-matrix --write|--check";
const PAGES: [(&str, Language); 2] = [
  ("website/docs/common/crate-status-matrix.md", Language::English),
  ("website/docs/common/crate-status-matrix.ja.md", Language::Japanese),
];

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  let root = Path::new(".");
  match args {
    | [mode] if mode == "--write" => write(root),
    | [mode] if mode == "--check" => check(root),
    | _ => Err(USAGE.to_owned()),
  }
}

fn generate(root: &Path) -> Result<Vec<(&'static str, String)>, String> {
  let matrix = Matrix::new(sources::read(root, &tree_at(root)?)?);
  Ok(PAGES.iter().map(|(path, language)| (*path, page::render(&matrix, *language))).collect())
}

fn write(root: &Path) -> Result<(), String> {
  for (path, text) in generate(root)? {
    let file = root.join(path);
    if let Some(directory) = file.parent() {
      fs::create_dir_all(directory).map_err(|e| format!("{path}: {e}"))?;
    }
    fs::write(&file, text).map_err(|e| format!("{path}: {e}"))?;
    println!("crate-status-matrix: wrote {path}");
  }
  Ok(())
}

fn check(root: &Path) -> Result<(), String> {
  let mut faults = Vec::new();
  for (path, text) in generate(root)? {
    match fs::read_to_string(root.join(path)) {
      | Ok(committed) => faults.extend(difference(&committed, &text).map(|fault| format!("{path}:{fault}"))),
      | Err(e) => faults.push(format!("{path}: {e}")),
    }
  }
  if faults.is_empty() {
    println!("crate-status-matrix: {} pages are up to date", PAGES.len());
    return Ok(());
  }
  faults.push("crate-status-matrix: run `makers crate-status-matrix` and commit the pages".to_owned());
  Err(faults.join("\n"))
}

/// The first line on which the committed page and the generated page differ.
fn difference(committed: &str, generated: &str) -> Option<String> {
  if committed == generated {
    return None;
  }
  let (mut old, mut new) = (committed.split('\n'), generated.split('\n'));
  let mut number = 1;
  loop {
    let (found, expected) = (old.next(), new.next());
    if found != expected {
      let shown = |line: Option<&str>| line.map_or("end of file".to_owned(), |line| format!("`{line}`"));
      return Some(format!("{number}: out of date\n  committed: {}\n  generated: {}", shown(found), shown(expected)));
    }
    number += 1;
  }
}
