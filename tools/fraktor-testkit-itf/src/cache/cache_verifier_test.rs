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
use crate::cache::{MutantEdit, TraceKind};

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
  write(root, "itf-cache/traces/demo/root.itf.json", trace);

  let closure = QntClosure::collect(root, "demo/root", "specs/root.qnt").expect("collect closure");
  let qnt_hash = closure.sha256_hex();
  let itf_hash = Sha256Digest::hash_hex(trace.as_bytes());

  let mut entries = BTreeMap::new();
  entries.insert(
    "demo/root".to_owned(),
    ManifestEntry {
      spec: "specs/root.qnt".to_owned(),
      trace: "itf-cache/traces/demo/root.itf.json".to_owned(),
      kind: TraceKind::Run,
      main: None,
      init: Some("init".to_owned()),
      step: None,
      test: None,
      seed: Some("0x1".to_owned()),
      max_samples: Some(1),
      max_steps: Some(5),
      mbt: true,
      mutant_edits: Vec::new(),
      qnt_closure_hash: qnt_hash,
      itf_json_hash: itf_hash,
    },
  );
  let manifest = Manifest { schema_version: Manifest::SCHEMA_VERSION, entries };
  write(root, "itf-cache/manifests/demo.json", &serde_json::to_string_pretty(&manifest).expect("serialize manifest"));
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
  write(&dir, "itf-cache/traces/demo/root.itf.json", r#"{"states":[{"tampered":true}]}"#);
  let err = verifier.verify_and_load_trace("demo/root").expect_err("trace tamper must fail");
  assert!(matches!(err, CacheError::TraceTamper { ref entry_id, .. } if entry_id == "demo/root"), "{err}");

  // 4. Delete cached `.itf.json`
  fs::remove_file(dir.join("itf-cache/traces/demo/root.itf.json")).expect("remove trace");
  let err = verifier.verify_and_load_trace("demo/root").expect_err("missing trace must fail");
  assert!(matches!(err, CacheError::MissingTrace { ref entry_id, .. } if entry_id == "demo/root"), "{err}");

  drop(fs::remove_dir_all(&dir));
}

#[test]
fn reads_only_the_manifest_of_the_stem_that_the_entry_id_names() {
  let dir = fresh_temp_dir("one-manifest");
  let expected_trace = setup_valid_repo(&dir);
  // No lookup of `demo/root` reads the manifest of another stem.
  write(&dir, "itf-cache/manifests/other.json", "not json");
  let verifier = CacheVerifier::open(&dir).expect("open verifier");
  assert_eq!(verifier.verify_and_load_trace("demo/root").expect("demo verifies"), expected_trace.as_bytes());
  let err = verifier.verify_and_load_trace("other/root").expect_err("the other manifest is broken");
  assert!(matches!(err, CacheError::InvalidManifest { .. }), "{err}");

  let (entry, _) = verifier.verify_and_load_entry("demo/root").expect("demo verifies");
  assert_eq!(entry.spec, "specs/root.qnt");
  drop(fs::remove_dir_all(&dir));
}

#[test]
fn unknown_or_unsafe_entry_ids_name_the_manifest_that_lacks_them() {
  let dir = fresh_temp_dir("unknown");
  setup_valid_repo(&dir);
  // A real manifest outside the directory, which `../demo` would reach.
  fs::copy(dir.join("itf-cache/manifests/demo.json"), dir.join("itf-cache/demo.json")).expect("copy manifest");
  let verifier = CacheVerifier::open(&dir).expect("open verifier");
  for (entry_id, manifest) in [
    ("demo/missing", "itf-cache/manifests/demo.json"),
    ("absent/root", "itf-cache/manifests/absent.json"),
    ("demo", "itf-cache/manifests"),
    ("demo/", "itf-cache/manifests"),
    ("/root", "itf-cache/manifests"),
    ("../demo/root", "itf-cache/manifests"),
    ("..\\demo/root", "itf-cache/manifests"),
  ] {
    let err = verifier.verify_and_load_trace(entry_id).expect_err("unknown entry must fail");
    let expected = CacheError::UnknownEntry { entry_id: entry_id.to_owned(), manifest: manifest.to_owned() };
    assert_eq!(err, expected);
  }
  drop(fs::remove_dir_all(&dir));
}

#[test]
fn repository_root_is_the_ancestor_with_the_manifest_directory() {
  let dir = fresh_temp_dir("discover");
  setup_valid_repo(&dir);
  assert_eq!(CacheVerifier::discover_repo_root(&dir.join("specs")).expect("find the root"), dir);

  fs::remove_dir_all(dir.join("itf-cache/manifests")).expect("remove the manifests");
  write(&dir, "itf-cache/manifest.json", r#"{"schema_version":1,"entries":{}}"#);
  let err = CacheVerifier::discover_repo_root(&dir.join("specs")).expect_err("the former manifest is no root");
  assert!(matches!(err, CacheError::ManifestIo { .. }), "{err}");
  assert!(matches!(CacheVerifier::open(&dir), Err(CacheError::ManifestIo { .. })));
  drop(fs::remove_dir_all(&dir));
}

#[test]
fn a_manifest_entry_may_record_the_edits_that_made_its_mutant() {
  let entry = |extra: &str| {
    format!(
      r#"{{"schema_version":1,"entries":{{"demo/mutant/Bug":{{"spec":"specs/root.qnt",
        "trace":"itf-cache/traces/demo/mutant/Bug.itf.json","kind":"run",{extra}
        "qnt_closure_hash":"{0}","itf_json_hash":"{0}"}}}}}}"#,
      "0".repeat(64)
    )
  };
  let parse =
    |extra: &str| Manifest::from_json_str(&entry(extra)).map(|manifest| manifest.entries["demo/mutant/Bug"].clone());

  let without = parse("").expect("an entry without edits");
  assert_eq!(without.mutant_edits, Vec::new());
  assert!(!serde_json::to_string(&without).expect("serialize the entry").contains("mutant_edits"));

  let with = parse(r#""mutant_edits":[{"find":"a","replace":"b"},{"find":"c","replace":"","file":"specs/dep.qnt"}],"#)
    .expect("an entry with edits");
  let edit = |find: &str, replace: &str, file: Option<&str>| MutantEdit {
    find: find.to_owned(),
    replace: replace.to_owned(),
    file: file.map(str::to_owned),
  };
  assert_eq!(with.mutant_edits, [edit("a", "b", None), edit("c", "", Some("specs/dep.qnt"))]);
  let text = serde_json::to_string(&with).expect("serialize the entry");
  assert_eq!(serde_json::from_str::<ManifestEntry>(&text).expect("parse the entry again"), with);

  let error = parse(r#""mutant_edits":[{"find":"a","replace":"b","line":3}],"#).expect_err("an unknown field");
  assert!(error.to_string().contains("unknown field `line`"), "{error}");
}
