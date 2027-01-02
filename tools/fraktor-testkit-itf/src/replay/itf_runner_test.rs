// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::BTreeMap,
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use anyhow::{bail, Result};
use serde::Deserialize;

use super::{ItfRunner, ReplayDriver, StepView};
use crate::cache::{Manifest, ManifestEntry, QntClosure, Sha256Digest, TraceKind};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn fresh_temp_dir(label: &str) -> PathBuf {
  let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
  let dir = temp_dir().join(format!("fraktor-testkit-itf-runner-{label}-{}-{seq}", process::id()));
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

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct CounterState {
  count: i64,
}

#[derive(Default)]
struct CounterDriver {
  count: i64,
}

impl ReplayDriver for CounterDriver {
  type State = CounterState;

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    match step.action_taken() {
      | "init" => self.count = 0,
      | "inc" => {
        let delta = i64::deserialize(step.nondet_pick("delta").expect("delta pick").clone())?;
        self.count += delta;
      },
      | other => bail!("unexpected action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(CounterState { count: self.count })
  }
}

#[test]
fn replays_bundled_itf_traces_and_detects_divergence_and_tampering() {
  let dir = fresh_temp_dir("bundle");
  write(&dir, "specs/counter.qnt", "module counter { var count: int }\n");

  let good_bundle = r##"{
    "format": "fraktor-itf-bundle-v1",
    "traces": [
      {
        "#meta": { "format": "ITF" },
        "vars": ["count", "mbt::actionTaken", "mbt::nondetPicks"],
        "states": [
          { "#meta": { "index": 0 }, "count": 0, "mbt::actionTaken": "init", "mbt::nondetPicks": {} },
          { "#meta": { "index": 1 }, "count": 2, "mbt::actionTaken": "inc", "mbt::nondetPicks": { "delta": { "tag": "Some", "value": 2 } } }
        ]
      }
    ]
  }"##;
  write(&dir, "itf-cache/traces/counter/init.itf.json", good_bundle);

  let closure = QntClosure::collect(&dir, "counter/init", "specs/counter.qnt").expect("collect closure");
  let mut entries = BTreeMap::new();
  entries.insert(
    "counter/init".to_owned(),
    ManifestEntry {
      spec: "specs/counter.qnt".to_owned(),
      trace: "itf-cache/traces/counter/init.itf.json".to_owned(),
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
      qnt_closure_hash: closure.sha256_hex(),
      itf_json_hash: Sha256Digest::hash_hex(good_bundle.as_bytes()),
    },
  );
  let manifest = Manifest { schema_version: Manifest::SCHEMA_VERSION, entries };
  write(&dir, "itf-cache/manifests/counter.json", &serde_json::to_string_pretty(&manifest).expect("manifest json"));

  // Positive cached replay passes.
  ItfRunner::replay_entry_in(&dir, "counter/init", CounterDriver::default()).expect("positive replay passes");

  // Negative divergence in trace bytes fails on state mismatch.
  let diverging_trace = r##"{
    "#meta": { "format": "ITF" },
    "vars": ["count", "mbt::actionTaken", "mbt::nondetPicks"],
    "states": [
      { "#meta": { "index": 0 }, "count": 0, "mbt::actionTaken": "init", "mbt::nondetPicks": {} },
      { "#meta": { "index": 1 }, "count": 99, "mbt::actionTaken": "inc", "mbt::nondetPicks": { "delta": { "tag": "Some", "value": 2 } } }
    ]
  }"##;
  let err = ItfRunner::replay_bytes(diverging_trace.as_bytes(), CounterDriver::default())
    .expect_err("diverging state must fail");
  assert!(err.to_string().contains("state invariant failed at step 1"), "{err}");

  // Tampering the cached JSON file is rejected BEFORE replay via TRACE_TAMPER.
  write(&dir, "itf-cache/traces/counter/init.itf.json", diverging_trace);
  let tamper_err = ItfRunner::replay_entry_in(&dir, "counter/init", CounterDriver::default())
    .expect_err("tampered trace must be rejected by hash verifier");
  assert!(tamper_err.to_string().contains("[TRACE_TAMPER]"), "{tamper_err}");

  // Restoring trace and tampering `.qnt` is rejected BEFORE replay via QNT_DRIFT.
  write(&dir, "itf-cache/traces/counter/init.itf.json", good_bundle);
  write(&dir, "specs/counter.qnt", "module counter { var count: int pure val X = 1 }\n");
  let drift_err = ItfRunner::replay_entry_in(&dir, "counter/init", CounterDriver::default())
    .expect_err("edited spec must be rejected by hash verifier");
  assert!(drift_err.to_string().contains("[QNT_DRIFT]"), "{drift_err}");

  drop(fs::remove_dir_all(&dir));
}

#[test]
fn records_trace_evidence_for_verified_replays_and_not_for_tampered_entries() {
  let dir = fresh_temp_dir("evidence");
  let evidence = dir.join("evidence.jsonl");
  write(&dir, "specs/counter.qnt", "module counter { var count: int }\n");

  let good_trace = r##"{
    "#meta": { "format": "ITF" },
    "vars": ["count", "mbt::actionTaken", "mbt::nondetPicks"],
    "states": [
      { "#meta": { "index": 0 }, "count": 0, "mbt::actionTaken": "init", "mbt::nondetPicks": {} },
      { "#meta": { "index": 1 }, "count": 2, "mbt::actionTaken": "inc", "mbt::nondetPicks": { "delta": { "tag": "Some", "value": 2 } } }
    ]
  }"##;
  let mutant_trace = r##"{
    "#meta": { "format": "ITF" },
    "vars": ["count", "mbt::actionTaken", "mbt::nondetPicks"],
    "states": [
      { "#meta": { "index": 0 }, "count": 0, "mbt::actionTaken": "init", "mbt::nondetPicks": {} },
      { "#meta": { "index": 1 }, "count": 99, "mbt::actionTaken": "inc", "mbt::nondetPicks": { "delta": { "tag": "Some", "value": 2 } } }
    ]
  }"##;
  write(&dir, "itf-cache/traces/counter/init.itf.json", good_trace);
  write(&dir, "itf-cache/traces/counter/mutant.itf.json", mutant_trace);

  let closure = QntClosure::collect(&dir, "counter/init", "specs/counter.qnt").expect("collect closure");
  let mut entries = BTreeMap::new();
  entries.insert(
    "counter/init".to_owned(),
    ManifestEntry {
      spec: "specs/counter.qnt".to_owned(),
      trace: "itf-cache/traces/counter/init.itf.json".to_owned(),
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
      qnt_closure_hash: closure.sha256_hex(),
      itf_json_hash: Sha256Digest::hash_hex(good_trace.as_bytes()),
    },
  );
  entries.insert(
    "counter/mutant".to_owned(),
    ManifestEntry {
      spec: "specs/counter.qnt".to_owned(),
      trace: "itf-cache/traces/counter/mutant.itf.json".to_owned(),
      kind: TraceKind::Run,
      main: None,
      init: Some("initMutant".to_owned()),
      step: None,
      test: None,
      seed: Some("0x1".to_owned()),
      max_samples: Some(1),
      max_steps: Some(5),
      mbt: true,
      mutant_edits: Vec::new(),
      qnt_closure_hash: closure.sha256_hex(),
      itf_json_hash: Sha256Digest::hash_hex(mutant_trace.as_bytes()),
    },
  );
  let manifest = Manifest { schema_version: Manifest::SCHEMA_VERSION, entries };
  write(&dir, "itf-cache/manifests/counter.json", &serde_json::to_string_pretty(&manifest).expect("manifest json"));

  // Positive verified replay records 2 executed steps.
  ItfRunner::replay_entry_with_evidence(
    &dir,
    "counter/init",
    CounterDriver::default(),
    Some(&evidence),
    Some("counter_positive_test"),
  )
  .expect("positive replay passes");

  // Negative verified replay records executed steps even though state invariant diverges.
  let mutant_err = ItfRunner::replay_entry_with_evidence(
    &dir,
    "counter/mutant",
    CounterDriver::default(),
    Some(&evidence),
    Some("counter_negative_test"),
  )
  .expect_err("mutant diverges");
  assert!(format!("{mutant_err:#}").contains("state invariant failed"), "{mutant_err:#}");

  // Unknown entry or tampered trace MUST NOT record evidence.
  let missing_err = ItfRunner::replay_entry_with_evidence(
    &dir,
    "counter/missing",
    CounterDriver::default(),
    Some(&evidence),
    Some("counter_missing_test"),
  )
  .expect_err("unknown entry fails closed");
  assert!(missing_err.to_string().contains("[UNKNOWN_ENTRY]"), "{missing_err}");

  write(&dir, "itf-cache/traces/counter/init.itf.json", mutant_trace);
  let tamper_err = ItfRunner::replay_entry_with_evidence(
    &dir,
    "counter/init",
    CounterDriver::default(),
    Some(&evidence),
    Some("counter_tampered_test"),
  )
  .expect_err("tampered trace fails closed");
  assert!(tamper_err.to_string().contains("[TRACE_TAMPER]"), "{tamper_err}");

  let lines: Vec<serde_json::Value> = fs::read_to_string(&evidence)
    .expect("read evidence")
    .lines()
    .map(|line| serde_json::from_str(line).expect("valid JSONL"))
    .collect();
  assert_eq!(lines.len(), 2, "only the 2 verified replays must emit evidence");
  assert_eq!(lines[0]["spec"], "specs/counter.qnt");
  assert_eq!(lines[0]["test"], "counter_positive_test");
  assert_eq!(lines[0]["steps"], 2);
  assert_eq!(lines[0]["exit_code"], 0);
  assert_eq!(lines[0]["mode"], "quint-connect");
  assert_eq!(lines[1]["spec"], "specs/counter.qnt");
  assert_eq!(lines[1]["test"], "counter_negative_test");
  assert_eq!(lines[1]["steps"], 2);
  assert_eq!(lines[1]["exit_code"], 0);
  assert_eq!(lines[1]["mode"], "quint-connect");

  drop(fs::remove_dir_all(&dir));
}
