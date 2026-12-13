// SPDX-License-Identifier: Apache-2.0

//! Lists the kernel's locks for #1286: where a `spin` lock is made directly,
//! where a `LockCell` is made and from which factory, and what keeps a site
//! from moving to the port.
//!
//! Run with `cargo run --example lock_inventory`. It reads the non-test
//! sources of `crates/fraktor-actor-kernel/src` (not `*_test.rs`, not
//! `kernel/tests/`), with `//` comments removed, and prints a Markdown table.
//! `test_support/` is shipped under the `test-support` feature and is
//! counted on rows of its own.

use std::{
  fs,
  path::{Path, PathBuf},
};

use std::collections::BTreeSet;
use std::io;
#[derive(Default)]
struct Row {
  path: String,
  spin_mentions: usize,
  mutex_new: usize,
  once_new: usize,
  cell_from_locks: usize,
  cell_from_spin_factory: usize,
  acquisitions: usize,
  cell_acquisitions: usize,
  locking_fns: usize,
  pub_locking_fns: usize,
  const_fn_ctor: bool,
  pub_fn_ctor: bool,
  guard_escapes: bool,
}

fn code_lines(text: &str) -> Vec<String> {
  text.lines().map(|line| line.split("//").next().unwrap_or_default().to_string()).collect()
}

/// The signature of the function a line sits in: the nearest earlier line
/// that declares one.
fn enclosing_fn(lines: &[String], at: usize) -> Option<&str> {
  lines[..=at].iter().rev().map(String::as_str).find(|line| line.contains("fn "))
}

fn scan(root: &Path, path: &Path) -> Option<Row> {
  let text = fs::read_to_string(path).ok()?;
  let lines = code_lines(&text);
  let uses_spin_mutex = lines.iter().any(|line| line.contains("use spin::Mutex"));
  let has_cell = lines.iter().any(|line| line.contains("LockCell<"));
  let mut locking_fns = BTreeSet::new();
  let mut row = Row { path: path.strip_prefix(root).ok()?.display().to_string(), ..Row::default() };
  for (at, line) in lines.iter().enumerate() {
    row.spin_mutex_mentions_on(line);
    let made = line.matches("spin::Mutex::new(").count()
      + if uses_spin_mutex {
        line.matches("Mutex::new(").count() - line.matches("spin::Mutex::new(").count()
      } else {
        0
      };
    row.mutex_new += made;
    row.once_new += line.matches("spin::Once::new(").count();
    if line.contains("LockCell::new(") {
      if line.contains("SpinLockFactory.new_lock()") {
        row.cell_from_spin_factory += 1;
      } else {
        row.cell_from_locks += 1;
      }
    }
    let taken = line.matches(".lock()").count() + line.matches(".try_lock()").count() + line.matches(" lock(&").count();
    let cell_taken = if has_cell { line.matches(".with(|").count() } else { 0 };
    row.acquisitions += taken;
    row.cell_acquisitions += cell_taken;
    if taken + cell_taken > 0 {
      if let Some(signature) = enclosing_fn(&lines, at) {
        locking_fns.insert(signature.trim().to_string());
      }
    }
    row.guard_escapes |= line.contains("MutexGuard<");
    if made > 0 {
      let signature = enclosing_fn(&lines, at).unwrap_or_default();
      row.const_fn_ctor |= signature.contains("const fn");
      row.pub_fn_ctor |= signature.contains("pub fn") || signature.contains("pub const fn");
    }
  }
  row.locking_fns = locking_fns.len();
  row.pub_locking_fns = locking_fns
    .iter()
    .filter(|signature| signature.starts_with("pub fn") || signature.starts_with("pub const fn"))
    .count();
  Some(row)
}

impl Row {
  fn spin_mutex_mentions_on(&mut self, line: &str) {
    self.spin_mentions += line.matches("spin::Mutex").count();
  }

  fn is_empty(&self) -> bool {
    self.spin_mentions + self.mutex_new + self.once_new + self.cell_from_locks + self.cell_from_spin_factory == 0
  }
}

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
  let Ok(entries) = fs::read_dir(dir) else { return };
  for entry in entries.flatten() {
    let path = entry.path();
    if path.is_dir() {
      if !path.ends_with("kernel/tests") {
        sources(&path, out);
      }
    } else if path.extension().is_some_and(|ext| ext == "rs") && !path.to_string_lossy().ends_with("_test.rs") {
      out.push(path);
    }
  }
}

fn mark(flag: bool) -> &'static str {
  if flag {
    "yes"
  } else {
    ""
  }
}

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/fraktor-actor-kernel/src");
  let mut paths = Vec::new();
  sources(&root, &mut paths);
  paths.sort();
  let rows: Vec<Row> = paths.iter().filter_map(|path| scan(&root, path)).filter(|row| !row.is_empty()).collect();
  let mut out = String::from(
    "| file | `spin::Mutex` in code | spin Mutex made | spin Once made | LockCell (factory passed) | LockCell (SpinLockFactory) | spin acquisitions | LockCell acquisitions | fns that lock (pub) | const fn ctor | pub fn ctor | guard returned |\n|---|---|---|---|---|---|---|---|---|---|---|---|\n",
  );
  for row in &rows {
    out.push_str(&format!(
      "| {} | {} | {} | {} | {} | {} | {} | {} | {} ({}) | {} | {} | {} |\n",
      row.path,
      row.spin_mentions,
      row.mutex_new,
      row.once_new,
      row.cell_from_locks,
      row.cell_from_spin_factory,
      row.acquisitions,
      row.cell_acquisitions,
      row.locking_fns,
      row.pub_locking_fns,
      mark(row.const_fn_ctor),
      mark(row.pub_fn_ctor),
      mark(row.guard_escapes)
    ));
  }
  for (label, support) in [("product", false), ("test_support", true)] {
    let part: Vec<&Row> = rows.iter().filter(|row| row.path.contains("test_support/") == support).collect();
    let files = part.iter().filter(|row| row.spin_mentions + row.mutex_new > 0).count();
    let total = |field: fn(&Row) -> usize| part.iter().map(|row| field(row)).sum::<usize>();
    out.push_str(&format!(
      "\n{label}: {files} files with a spin Mutex, `spin::Mutex` in code {}, spin Mutex made {}, spin Once made {}, LockCell factory passed {}, LockCell SpinLockFactory {}, spin acquisitions {}, LockCell acquisitions {}, fns that lock {} (pub {})\n",
      total(|row| row.spin_mentions),
      total(|row| row.mutex_new),
      total(|row| row.once_new),
      total(|row| row.cell_from_locks),
      total(|row| row.cell_from_spin_factory),
      total(|row| row.acquisitions),
      total(|row| row.cell_acquisitions),
      total(|row| row.locking_fns),
      total(|row| row.pub_locking_fns)
    ));
  }
  io::Write::write_all(&mut io::stdout(), out.as_bytes()).expect("stdout");
}
