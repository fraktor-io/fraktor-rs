// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::BTreeMap,
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use super::{CacheError, QntClosure};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn fresh_temp_dir(label: &str) -> PathBuf {
  let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
  let dir = temp_dir().join(format!("fraktor-testkit-itf-closure-{label}-{}-{seq}", process::id()));
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn write(root: &Path, rel: &str, content: &str) {
  let path = root.join(rel);
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).expect("create parent dirs");
  }
  fs::write(path, content).expect("write qnt file");
}

#[test]
fn collects_multi_hop_imports_and_detects_transitive_changes() {
  let dir = fresh_temp_dir("transitive");
  write(&dir, "crates/a/specs/base.qnt", "module base { pure val N = 1 }\n");
  write(&dir, "crates/a/specs/mid.qnt", "module mid { import base.* from \"./base\" }\n");
  write(&dir, "crates/b/specs/top.qnt", "module top { import mid as m from \"../../a/specs/mid\" }\n");

  let before = QntClosure::collect(&dir, "b/top", "crates/b/specs/top.qnt").expect("collect closure");
  assert_eq!(before.files().len(), 3);
  let hash_before = before.sha256_hex();

  write(&dir, "crates/a/specs/base.qnt", "module base { pure val N = 2 }\n");
  let after = QntClosure::collect(&dir, "b/top", "crates/b/specs/top.qnt").expect("collect closure");
  assert_ne!(hash_before, after.sha256_hex());

  drop(fs::remove_dir_all(&dir));
}

#[test]
fn rejects_missing_import_and_cyclic_import() {
  let dir = fresh_temp_dir("errors");
  write(&dir, "crates/a/specs/broken.qnt", "module broken { import missing.* from \"./missing\" }\n");
  assert_eq!(
    QntClosure::collect(&dir, "a/broken", "crates/a/specs/broken.qnt"),
    Err(CacheError::MissingImport {
      entry_id: "a/broken".to_owned(),
      from_spec: "crates/a/specs/broken.qnt".to_owned(),
      missing: "crates/a/specs/missing.qnt".to_owned(),
    })
  );

  write(&dir, "crates/a/specs/cyc_a.qnt", "module a { import b.* from \"./cyc_b\" }\n");
  write(&dir, "crates/a/specs/cyc_b.qnt", "module b { import a.* from \"./cyc_a\" }\n");
  assert_eq!(
    QntClosure::collect(&dir, "a/cyc", "crates/a/specs/cyc_a.qnt"),
    Err(CacheError::CyclicImport { entry_id: "a/cyc".to_owned(), path: "crates/a/specs/cyc_a.qnt".to_owned() })
  );

  drop(fs::remove_dir_all(&dir));
}

#[test]
fn framing_prevents_boundary_shift_collisions() {
  let mut left = BTreeMap::new();
  left.insert("a".to_owned(), b"bc".to_vec());
  let mut right = BTreeMap::new();
  right.insert("ab".to_owned(), b"c".to_vec());
  assert_ne!(QntClosure::from_files(left).sha256_hex(), QntClosure::from_files(right).sha256_hex());
}

#[test]
fn closure_hash_matches_golden_cross_crate_vector() {
  // Mirrors `domain_test::closure_hash_matches_golden_cross_crate_vector` in `tools/xtask`.
  let dir = fresh_temp_dir("golden");
  write(&dir, "crates/demo/specs/dep.qnt", "module dep { pure val K = 1 }\n");
  write(&dir, "crates/demo/specs/root.qnt", "module root { import dep.* from \"./dep\" }\n");

  let closure = QntClosure::collect(&dir, "demo/root", "crates/demo/specs/root.qnt").expect("collect golden closure");
  assert_eq!(closure.sha256_hex(), "1533cb13872d2edd75d27fa8c341d3aa3964da519b11168e852c3429a98aec04");

  drop(fs::remove_dir_all(&dir));
}
