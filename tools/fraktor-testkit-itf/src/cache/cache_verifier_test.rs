// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::BTreeMap,
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use super::{CacheError, CacheVerifier, Manifest, ManifestEntry, QntClosure, Sha256Digest};
use crate::cache::TraceKind;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn fresh_temp_dir(label: &str) -> PathBuf {
  let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
  let dir = temp_dir().join(format!("fraktor-testkit-itf-verify-{label}-{}-{seq}", process::id()));
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn write(root: &Path, rel: &str, content: &str) {
  let path = root.join(rel);
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).expect("create parent dirs");
  }
  fs::write(path, content).expect("write fixture");
}

fn setup_valid_repo(root: &Path) -> String {
  write(root, "specs/dep.qnt", "module dep { pure val K = 1 }\n");
  write(root, "specs/root.qnt", "module root { import dep.* from \"./dep\" }\n");
  let trace = r##"{"#meta":{"format":"ITF"},"vars":[],"states":[{"#meta":{"index":0}}]}"##;
  write(root, "itf-cache/traces/root.itf.json", trace);

  let closure = QntClosure::collect(root, "demo/root", "specs/root.qnt").expect("collect closure");
  let qnt_hash = closure.sha256_hex();
  let itf_hash = Sha256Digest::hash_hex(trace.as_bytes());

  let mut entries = BTreeMap::new();
  entries.insert(
    "demo/root".to_owned(),
    ManifestEntry {
      spec: "specs/root.qnt".to_owned(),
      trace: "itf-cache/traces/root.itf.json".to_owned(),
      kind: TraceKind::Run,
      main: None,
      init: Some("init".to_owned()),
      step: None,
      test: None,
      seed: Some("0x1".to_owned()),
      max_samples: Some(1),
      max_steps: Some(5),
      mbt: true,
      qnt_closure_hash: qnt_hash,
      itf_json_hash: itf_hash,
    },
  );
  let manifest = Manifest { schema_version: Manifest::SCHEMA_VERSION, entries };
  write(root, Manifest::DEFAULT_REL_PATH, &serde_json::to_string_pretty(&manifest).expect("serialize manifest"));
  trace.to_owned()
}

#[test]
fn verifies_valid_entry_and_catches_root_drift_import_drift_tamper_and_missing_files() {
  let dir = fresh_temp_dir("all-modes");
  let expected_trace = setup_valid_repo(&dir);

  let verifier = CacheVerifier::open(&dir).expect("open verifier");
  let loaded = verifier.verify_and_load_trace("demo/root").expect("valid entry verifies");
  assert_eq!(loaded, expected_trace.as_bytes());

  // 1. Tamper imported `.qnt`
  write(&dir, "specs/dep.qnt", "module dep { pure val K = 9 }\n");
  let err = verifier.verify_and_load_trace("demo/root").expect_err("transitive drift must fail");
  assert!(matches!(err, CacheError::QntDrift { ref entry_id, .. } if entry_id == "demo/root"), "{err}");
  write(&dir, "specs/dep.qnt", "module dep { pure val K = 1 }\n");

  // 2. Tamper root `.qnt`
  write(&dir, "specs/root.qnt", "module root { import dep.* from \"./dep\" pure val Z = 0 }\n");
  let err = verifier.verify_and_load_trace("demo/root").expect_err("root drift must fail");
  assert!(matches!(err, CacheError::QntDrift { ref entry_id, .. } if entry_id == "demo/root"), "{err}");
  write(&dir, "specs/root.qnt", "module root { import dep.* from \"./dep\" }\n");

  // 3. Tamper cached `.itf.json`
  write(&dir, "itf-cache/traces/root.itf.json", r#"{"states":[{"tampered":true}]}"#);
  let err = verifier.verify_and_load_trace("demo/root").expect_err("trace tamper must fail");
  assert!(matches!(err, CacheError::TraceTamper { ref entry_id, .. } if entry_id == "demo/root"), "{err}");

  // 4. Delete cached `.itf.json`
  fs::remove_file(dir.join("itf-cache/traces/root.itf.json")).expect("remove trace");
  let err = verifier.verify_and_load_trace("demo/root").expect_err("missing trace must fail");
  assert!(matches!(err, CacheError::MissingTrace { ref entry_id, .. } if entry_id == "demo/root"), "{err}");

  drop(fs::remove_dir_all(&dir));
}
