// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of
//! `tools/xtask/itf-cache-domain/specs/impl/itf_cache_impl.qnt` (#2879, #2887).
//!
//! Positive tests replay all six named Quint runs plus randomized simulation traces through
//! `itf_cache_domain` (`schema_verdict`, `closure_verdict`, `trace_structure_verdict`,
//! `entry_verdict`, `coverage_verdict`, `manifest_gate_verdict`) and verify CLI parity against
//! the real `xtask itf-cache verify` binary on `fullLifecycleTest`.
//!
//! Each negative control injects one targeted mutant into the decision logic and asserts the
//! exact diverging step, event, and `(field, expected, actual)` triple.

use std::{cell::RefCell, collections::BTreeMap, fs, path::Path, rc::Rc};

use itf_cache_domain::{
  closure_verdict, coverage_verdict, entry_verdict, manifest_gate_verdict, schema_verdict, trace_structure_verdict,
  ClosureObservation, ClosureVerdict, CoverageFacts, CoverageVerdict, EntryVerdict, ManifestVerdict, SchemaFacts,
  SchemaVerdict, TraceKind, TraceStructureFacts, TraceStructureVerdict,
};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "spec_kind/itf_cache_replay.rs"]
mod itf_cache_replay;
use itf_cache_replay::{json_bool, json_str, json_u32, replay_cached_entry, ReplayMode};

const NAMED_RUNS: [&str; 6] =
  ["schemaBeforeIoTest", "qntDriftTest", "traceTamperTest", "traceStructureTest", "coverageTest", "fullLifecycleTest"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  /// Ignores `.qnt` closure hash drift and treats `HashMismatch` as `Ok`.
  AcceptQntDrift,
  /// Ignores cached ITF trace tamper and treats `hash_matches == false` as valid.
  AcceptTraceTamper,
  /// Ignores empty `states` array in cached ITF JSON (Req 2).
  AcceptEmptyStates,
  /// Ignores `trace_kind` / `--mbt` metadata mismatch (Req 2).
  AcceptKindMismatch,
  /// Ignores missing target `init`/`step`/`test` symbol in `.qnt` closure (Req 2).
  AcceptMissingSymbol,
  /// Ignores uncovered `job == "quint"` targets when `require_full_coverage` is true (Req 1).
  AcceptUncoveredTarget,
  /// Ignores orphaned manifest entries when `require_full_coverage` is true (Req 1).
  AcceptOrphanedEntry,
  /// Evaluates closure/trace I/O verdicts even when static schema validation failed.
  SkipSchemaBeforeIo,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StateView {
  schema_version: u32,
  schema_fault: String,
  closure_obs: String,
  trace_present: bool,
  hash_matches: bool,
  json_valid: bool,
  has_non_empty_states: bool,
  meta_valid: bool,
  kind: String,
  manifest_mbt: bool,
  trace_has_mbt_meta: bool,
  symbol_present_in_qnt: bool,
  require_full_coverage: bool,
  replays_readable: bool,
  required_targets: u32,
  uncovered_targets: u32,
  orphaned_entries: u32,
  entry_verdict: String,
  closure_verdict: String,
  trace_verdict: String,
  coverage_verdict: String,
  manifest_verdict: String,
}

impl StateView {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    BTreeMap::from([
      ("entryVerdict", self.entry_verdict.clone()),
      ("closureVerdict", self.closure_verdict.clone()),
      ("traceVerdict", self.trace_verdict.clone()),
      ("coverageVerdict", self.coverage_verdict.clone()),
      ("manifestVerdict", self.manifest_verdict.clone()),
    ])
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
  event: String,
  view: StateView,
}

fn schema_facts_from_fault(fault: &str) -> SchemaFacts {
  let base_run = SchemaFacts {
    entry_id_valid: true,
    spec_path_valid: true,
    trace_path_valid: true,
    kind: TraceKind::Run,
    has_test_field: false,
    has_non_empty_test_name: false,
    has_run_only_fields: true,
    mbt_enabled: true,
    qnt_hash_valid: true,
    itf_hash_valid: true,
  };
  let base_test = SchemaFacts {
    entry_id_valid: true,
    spec_path_valid: true,
    trace_path_valid: true,
    kind: TraceKind::Test,
    has_test_field: true,
    has_non_empty_test_name: true,
    has_run_only_fields: false,
    mbt_enabled: false,
    qnt_hash_valid: true,
    itf_hash_valid: true,
  };
  match fault {
    | "valid" => base_run,
    | "invalid_entry_id" => SchemaFacts { entry_id_valid: false, ..base_run },
    | "invalid_spec_path" => SchemaFacts { spec_path_valid: false, ..base_run },
    | "invalid_trace_path" => SchemaFacts { trace_path_valid: false, ..base_run },
    | "run_specifies_test" => SchemaFacts { has_test_field: true, ..base_run },
    | "test_missing_name" => SchemaFacts { has_non_empty_test_name: false, ..base_test },
    | "test_specifies_run_fields" => SchemaFacts { has_run_only_fields: true, ..base_test },
    | "test_enables_mbt" => SchemaFacts { mbt_enabled: true, ..base_test },
    | "invalid_qnt_hash" => SchemaFacts { qnt_hash_valid: false, ..base_run },
    | "invalid_itf_hash" => SchemaFacts { itf_hash_valid: false, ..base_run },
    | other => panic!("unknown schema fault `{other}`"),
  }
}

fn schema_verdict_label(v: SchemaVerdict) -> &'static str {
  match v {
    | SchemaVerdict::Valid => "valid",
    | SchemaVerdict::InvalidEntryId => "invalid_entry_id",
    | SchemaVerdict::InvalidSpecPath => "invalid_spec_path",
    | SchemaVerdict::InvalidTracePath => "invalid_trace_path",
    | SchemaVerdict::RunSpecifiesTest => "run_specifies_test",
    | SchemaVerdict::TestMissingName => "test_missing_name",
    | SchemaVerdict::TestSpecifiesRunFields => "test_specifies_run_fields",
    | SchemaVerdict::TestEnablesMbt => "test_enables_mbt",
    | SchemaVerdict::InvalidQntHash => "invalid_qnt_hash",
    | SchemaVerdict::InvalidItfHash => "invalid_itf_hash",
  }
}

fn parse_closure_obs(raw: &str) -> ClosureObservation {
  match raw {
    | "hash_matches" => ClosureObservation::HashMatches,
    | "hash_mismatch" => ClosureObservation::HashMismatch,
    | "missing_root" => ClosureObservation::MissingRoot,
    | "missing_import" => ClosureObservation::MissingImport,
    | "cyclic_import" => ClosureObservation::CyclicImport,
    | "parse_failed" => ClosureObservation::ParseFailed,
    | "unreadable" => ClosureObservation::Unreadable,
    | other => panic!("unknown closure observation `{other}`"),
  }
}

fn parse_kind(raw: &str) -> TraceKind {
  match raw {
    | "run" => TraceKind::Run,
    | "test" => TraceKind::Test,
    | other => panic!("unknown trace kind `{other}`"),
  }
}

fn closure_verdict_label(v: ClosureVerdict) -> &'static str {
  match v {
    | ClosureVerdict::Ok => "ok",
    | ClosureVerdict::QntDrift => "qnt_drift",
    | ClosureVerdict::MissingQnt => "missing_qnt",
    | ClosureVerdict::MissingImport => "missing_import",
    | ClosureVerdict::CyclicImport => "cyclic_import",
    | ClosureVerdict::UnparseableQnt => "unparseable_qnt",
    | ClosureVerdict::UnreadableQnt => "unreadable_qnt",
  }
}

fn trace_verdict_label(v: TraceStructureVerdict) -> &'static str {
  match v {
    | TraceStructureVerdict::Valid => "valid",
    | TraceStructureVerdict::MissingTrace => "missing_trace",
    | TraceStructureVerdict::TraceTamper => "trace_tamper",
    | TraceStructureVerdict::InvalidTraceJson => "invalid_trace_json",
    | TraceStructureVerdict::EmptyTraceStates => "empty_trace_states",
    | TraceStructureVerdict::InvalidTraceMeta => "invalid_trace_meta",
    | TraceStructureVerdict::TraceKindMismatch => "trace_kind_mismatch",
    | TraceStructureVerdict::MissingSpecSymbol => "missing_spec_symbol",
  }
}

fn entry_verdict_label(v: EntryVerdict) -> &'static str {
  match v {
    | EntryVerdict::Pass => "pass",
    | EntryVerdict::SchemaFailed(_) => "schema_failed",
    | EntryVerdict::Failed { .. } => "failed",
  }
}

fn coverage_verdict_label(v: CoverageVerdict) -> &'static str {
  match v {
    | CoverageVerdict::Covered => "covered",
    | CoverageVerdict::NotRequired => "not_required",
    | CoverageVerdict::ReplaysUnreadable => "replays_unreadable",
    | CoverageVerdict::NoQuintTargets => "no_quint_targets",
    | CoverageVerdict::UncoveredTargets => "uncovered_targets",
    | CoverageVerdict::OrphanedEntries => "orphaned_entries",
    | CoverageVerdict::UncoveredAndOrphaned => "uncovered_and_orphaned",
  }
}

fn manifest_verdict_label(v: ManifestVerdict) -> &'static str {
  match v {
    | ManifestVerdict::Pass => "pass",
    | ManifestVerdict::InvalidSchemaVersion => "invalid_schema_version",
    | ManifestVerdict::EntryFailed => "entry_failed",
    | ManifestVerdict::CoverageFailed(_) => "coverage_failed",
  }
}

struct Replay {
  mutant: Option<Mutant>,
  verify_cli: bool,
  schema_version: u32,
  schema_fault: String,
  closure_obs: String,
  trace: TraceStructureFacts,
  require_full_coverage: bool,
  coverage: CoverageFacts,
  log: Rc<RefCell<Vec<Observation>>>,
}

impl Replay {
  fn initial(mutant: Option<Mutant>, verify_cli: bool) -> (Self, Rc<RefCell<Vec<Observation>>>) {
    let log = Rc::new(RefCell::new(Vec::new()));
    let driver = Self {
      mutant,
      verify_cli,
      schema_version: 1,
      schema_fault: "valid".to_owned(),
      closure_obs: "hash_matches".to_owned(),
      trace: TraceStructureFacts {
        trace_present: true,
        hash_matches: true,
        json_valid: true,
        has_non_empty_states: true,
        meta_valid: true,
        kind: TraceKind::Run,
        manifest_mbt: true,
        trace_has_mbt_meta: true,
        symbol_present_in_qnt: true,
      },
      require_full_coverage: true,
      coverage: CoverageFacts {
        replays_readable: true,
        required_targets: 2,
        uncovered_targets: 0,
        orphaned_entries: 0,
      },
      log: Rc::clone(&log),
    };
    (driver, log)
  }

  fn view(&self) -> StateView {
    let schema_facts = schema_facts_from_fault(&self.schema_fault);
    assert_eq!(schema_verdict_label(schema_verdict(schema_facts, true)), self.schema_fault);

    let effective_closure = match (self.mutant, parse_closure_obs(&self.closure_obs)) {
      | (Some(Mutant::AcceptQntDrift), ClosureObservation::HashMismatch) => ClosureObservation::HashMatches,
      | (_, obs) => obs,
    };

    let mut effective_trace = self.trace;
    match self.mutant {
      | Some(Mutant::AcceptTraceTamper) => effective_trace.hash_matches = true,
      | Some(Mutant::AcceptEmptyStates) => effective_trace.has_non_empty_states = true,
      | Some(Mutant::AcceptKindMismatch) => {
        effective_trace.trace_has_mbt_meta = match effective_trace.kind {
          | TraceKind::Run => effective_trace.manifest_mbt,
          | TraceKind::Test => false,
        };
        if effective_trace.kind == TraceKind::Test {
          effective_trace.manifest_mbt = false;
        }
      },
      | Some(Mutant::AcceptMissingSymbol) => effective_trace.symbol_present_in_qnt = true,
      | _ => {},
    }

    let mut effective_coverage = self.coverage;
    match self.mutant {
      | Some(Mutant::AcceptUncoveredTarget) => effective_coverage.uncovered_targets = 0,
      | Some(Mutant::AcceptOrphanedEntry) => effective_coverage.orphaned_entries = 0,
      | _ => {},
    }

    let cv = closure_verdict(effective_closure);
    let tv = trace_structure_verdict(effective_trace);
    let ev = match self.mutant {
      | Some(Mutant::SkipSchemaBeforeIo) => {
        if cv == ClosureVerdict::Ok && tv == TraceStructureVerdict::Valid {
          EntryVerdict::Pass
        } else {
          EntryVerdict::Failed { closure: cv, trace: tv }
        }
      },
      | _ => entry_verdict(schema_facts, effective_closure, effective_trace),
    };
    let cov_v = coverage_verdict(effective_coverage, self.require_full_coverage);
    let issue_count = u32::from(ev != EntryVerdict::Pass);
    let mv = manifest_gate_verdict(self.schema_version, issue_count, effective_coverage, self.require_full_coverage);

    StateView {
      schema_version: self.schema_version,
      schema_fault: self.schema_fault.clone(),
      closure_obs: self.closure_obs.clone(),
      trace_present: self.trace.trace_present,
      hash_matches: self.trace.hash_matches,
      json_valid: self.trace.json_valid,
      has_non_empty_states: self.trace.has_non_empty_states,
      meta_valid: self.trace.meta_valid,
      kind: match self.trace.kind {
        | TraceKind::Run => "run".to_owned(),
        | TraceKind::Test => "test".to_owned(),
      },
      manifest_mbt: self.trace.manifest_mbt,
      trace_has_mbt_meta: self.trace.trace_has_mbt_meta,
      symbol_present_in_qnt: self.trace.symbol_present_in_qnt,
      require_full_coverage: self.require_full_coverage,
      replays_readable: self.coverage.replays_readable,
      required_targets: self.coverage.required_targets,
      uncovered_targets: self.coverage.uncovered_targets,
      orphaned_entries: self.coverage.orphaned_entries,
      entry_verdict: entry_verdict_label(ev).to_owned(),
      closure_verdict: closure_verdict_label(cv).to_owned(),
      trace_verdict: trace_verdict_label(tv).to_owned(),
      coverage_verdict: coverage_verdict_label(cov_v).to_owned(),
      manifest_verdict: manifest_verdict_label(mv).to_owned(),
    }
  }

  /// Exercises the real `xtask itf-cache verify` CLI against a materialized temporary repository
  /// matching the current Quint state and asserts exact exit-code parity with `manifestVerdict`.
  fn assert_real_cli_parity(&self, view: &StateView) {
    let tmp = TempDir::new().expect("tempdir for CLI parity");
    let root = tmp.path();

    let spec_rel =
      if self.schema_fault == "invalid_spec_path" { "../escape.qnt" } else { "crates/demo/specs/model.qnt" };
    let trace_rel =
      if self.schema_fault == "invalid_trace_path" { "../escape.json" } else { "itf-cache/traces/demo/entry.itf.json" };

    let qnt_body = if self.trace.symbol_present_in_qnt {
      "module model {\n  var x: int\n  action init = x' = 0\n  action step = x' = x\n  run smokeTest = init.then(step)\n}\n"
    } else {
      "module model {\n  var x: int\n  action other = x' = 0\n}\n"
    };

    if self.closure_obs != "missing_root" {
      let qnt_path = root.join("crates/demo/specs/model.qnt");
      fs::create_dir_all(qnt_path.parent().unwrap()).unwrap();
      fs::write(&qnt_path, qnt_body).unwrap();
    }

    let trace_payload = if !self.trace.json_valid {
      "{not-json".to_owned()
    } else if !self.trace.has_non_empty_states {
      r##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[]}"##.to_owned()
    } else if !self.trace.meta_valid {
      r##"{"#meta":{"format":"WRONG"},"states":[{"x":0}]}"##.to_owned()
    } else if self.trace.trace_has_mbt_meta {
      r##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":0}]}"##.to_owned()
    } else {
      r##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"x":0}]}"##
        .to_owned()
    };

    if self.trace.trace_present {
      let trace_path = root.join("itf-cache/traces/demo/entry.itf.json");
      fs::create_dir_all(trace_path.parent().unwrap()).unwrap();
      fs::write(&trace_path, &trace_payload).unwrap();
    }

    let qnt_hash = if self.closure_obs == "hash_matches" {
      compute_closure_hash("crates/demo/specs/model.qnt", qnt_body.as_bytes())
    } else {
      "1".repeat(64)
    };
    let trace_hash =
      if self.trace.hash_matches { compute_raw_sha256(trace_payload.as_bytes()) } else { "2".repeat(64) };

    let mut entry = json!({
      "spec": spec_rel,
      "trace": trace_rel,
      "kind": view.kind,
      "mbt": self.trace.manifest_mbt,
      "qnt_closure_hash": qnt_hash,
      "itf_json_hash": trace_hash,
    });
    if self.trace.kind == TraceKind::Run {
      entry["init"] = json!("init");
    } else {
      entry["test"] = json!("smokeTest");
    }

    let mut entries = serde_json::Map::new();
    entries.insert("demo/entry".to_owned(), entry);
    if self.coverage.orphaned_entries > 0 {
      let orphan_qnt = root.join("crates/demo/specs/orphan.qnt");
      fs::create_dir_all(orphan_qnt.parent().unwrap()).unwrap();
      fs::write(&orphan_qnt, qnt_body).unwrap();
      let orphan_trace = root.join("itf-cache/traces/demo/orphan.itf.json");
      fs::create_dir_all(orphan_trace.parent().unwrap()).unwrap();
      let orphan_payload = r##"{"#meta":{"format":"ITF","source":"crates/demo/specs/orphan.qnt"},"states":[{"#meta":{"index":0},"x":0}]}"##;
      fs::write(&orphan_trace, orphan_payload).unwrap();
      entries.insert(
        "demo/orphan".to_owned(),
        json!({
          "spec": "crates/demo/specs/orphan.qnt",
          "trace": "itf-cache/traces/demo/orphan.itf.json",
          "kind": "test",
          "test": "smokeTest",
          "qnt_closure_hash": compute_closure_hash("crates/demo/specs/orphan.qnt", qnt_body.as_bytes()),
          "itf_json_hash": compute_raw_sha256(orphan_payload.as_bytes()),
        }),
      );
    }

    let manifest = json!({
      "schema_version": self.schema_version,
      "entries": entries,
    });
    let manifest_path = root.join("itf-cache/manifests/demo.json");
    fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    fs::write(&manifest_path, serde_json::to_string_pretty(&manifest).unwrap()).unwrap();

    if self.coverage.replays_readable {
      let replays_dir = root.join("mbt-replays");
      fs::create_dir_all(&replays_dir).unwrap();
      if self.coverage.required_targets > 0 {
        fs::write(
          replays_dir.join("demo.json"),
          serde_json::to_string(&json!({ "spec": "crates/demo/specs/model.qnt", "job": "quint" })).unwrap(),
        )
        .unwrap();
      }
      for idx in 0..self.coverage.uncovered_targets {
        fs::write(
          replays_dir.join(format!("uncovered-{idx}.json")),
          serde_json::to_string(&json!({ "spec": format!("crates/demo/specs/uncovered_{idx}.qnt"), "job": "quint" }))
            .unwrap(),
        )
        .unwrap();
      }
    }

    let mut cmd = xtask_cli();
    cmd.args(["itf-cache", "verify", "--root"]).arg(root);
    if self.require_full_coverage {
      cmd.arg("--require-full-coverage");
    }
    let output = cmd.output().expect("spawn xtask itf-cache verify");
    let expected_pass = view.manifest_verdict == "pass";
    assert_eq!(
      output.status.success(),
      expected_pass,
      "CLI exit status must match manifestVerdict={}; stderr={}",
      view.manifest_verdict,
      String::from_utf8_lossy(&output.stderr)
    );
  }
}

fn compute_raw_sha256(bytes: &[u8]) -> String {
  sha256_hex(bytes)
}

fn compute_closure_hash(path: &str, bytes: &[u8]) -> String {
  let mut buf = Vec::new();
  buf.extend_from_slice(itf_cache_domain::CLOSURE_DOMAIN_TAG);
  buf.extend_from_slice(&1u64.to_be_bytes());
  buf.extend_from_slice(&(path.len() as u64).to_be_bytes());
  buf.extend_from_slice(path.as_bytes());
  buf.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
  buf.extend_from_slice(bytes);
  sha256_hex(&buf)
}

fn sha256_hex(input: &[u8]) -> String {
  const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
    0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
    0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2,
  ];
  let mut h: [u32; 8] =
    [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
  let bit_len = (input.len() as u64) * 8;
  let mut msg = input.to_vec();
  msg.push(0x80);
  while msg.len() % 64 != 56 {
    msg.push(0);
  }
  msg.extend_from_slice(&bit_len.to_be_bytes());
  for chunk in msg.as_chunks::<64>().0 {
    let mut w = [0u32; 64];
    for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
      w[i] = u32::from_be_bytes(*word);
    }
    for i in 16..64 {
      let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
      let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
      w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
    for i in 0..64 {
      let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
      let ch = (e & f) ^ ((!e) & g);
      let temp1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
      let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
      let maj = (a & b) ^ (a & c) ^ (b & c);
      let temp2 = s0.wrapping_add(maj);
      hh = g;
      g = f;
      f = e;
      e = d.wrapping_add(temp1);
      d = c;
      c = b;
      b = a;
      a = temp1.wrapping_add(temp2);
    }
    for (slot, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
      *slot = slot.wrapping_add(delta);
    }
  }
  let mut hex = String::with_capacity(64);
  for word in h {
    hex.push_str(&format!("{word:08x}"));
  }
  hex
}

impl State<Replay> for StateView {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

impl Driver for Replay {
  type State = StateView;

  fn config() -> quint_connect::Config {
    quint_connect::Config { nondet: &["event"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let picked = |name: &str| step.nondet_picks.get(name).unwrap_or_else(|| panic!("event missing `{name}`")).clone();
    match step.action_taken.as_str() {
      | "Started" => {
        self.schema_version = 1;
        self.schema_fault = "valid".to_owned();
        self.closure_obs = "hash_matches".to_owned();
        self.trace = TraceStructureFacts {
          trace_present: true,
          hash_matches: true,
          json_valid: true,
          has_non_empty_states: true,
          meta_valid: true,
          kind: TraceKind::Run,
          manifest_mbt: true,
          trace_has_mbt_meta: true,
          symbol_present_in_qnt: true,
        };
        self.require_full_coverage = true;
        self.coverage =
          CoverageFacts { replays_readable: true, required_targets: 2, uncovered_targets: 0, orphaned_entries: 0 };
      },
      | "EvalSchema" => {
        self.schema_fault = String::deserialize(picked("fault"))?;
      },
      | "EvalClosure" => {
        self.closure_obs = String::deserialize(picked("obs"))?;
      },
      | "EvalTrace" => {
        self.trace = TraceStructureFacts {
          trace_present: bool::deserialize(picked("present"))?,
          hash_matches: bool::deserialize(picked("hashOk"))?,
          json_valid: bool::deserialize(picked("jsonOk"))?,
          has_non_empty_states: bool::deserialize(picked("statesOk"))?,
          meta_valid: bool::deserialize(picked("metaOk"))?,
          kind: parse_kind(&String::deserialize(picked("k"))?),
          manifest_mbt: bool::deserialize(picked("mMbt"))?,
          trace_has_mbt_meta: bool::deserialize(picked("tMbt"))?,
          symbol_present_in_qnt: bool::deserialize(picked("symOk"))?,
        };
      },
      | "EvalCoverage" => {
        self.require_full_coverage = bool::deserialize(picked("reqFull"))?;
        self.coverage = CoverageFacts {
          replays_readable: bool::deserialize(picked("readable"))?,
          required_targets: u32::deserialize(picked("reqTargets"))?,
          uncovered_targets: u32::deserialize(picked("uncovered"))?,
          orphaned_entries: u32::deserialize(picked("orphaned"))?,
        };
      },
      | "SetSchemaVersion" => {
        self.schema_version = u32::deserialize(picked("ver"))?;
      },
      | other => panic!("unknown itf_cache_impl event `{other}`"),
    }
    let view = self.view();
    if self.verify_cli && self.mutant.is_none() {
      self.assert_real_cli_parity(&view);
    }
    self.log.borrow_mut().push(Observation { event: step.action_taken.clone(), view });
    Ok(())
  }
}

impl Replay {
  fn apply_json_step(&mut self, tag: &str, obj: &Map<String, Value>) -> std::result::Result<StateView, String> {
    match tag {
      | "Started" => {
        self.schema_version = 1;
        self.schema_fault = "valid".to_owned();
        self.closure_obs = "hash_matches".to_owned();
        self.trace = TraceStructureFacts {
          trace_present: true,
          hash_matches: true,
          json_valid: true,
          has_non_empty_states: true,
          meta_valid: true,
          kind: TraceKind::Run,
          manifest_mbt: true,
          trace_has_mbt_meta: true,
          symbol_present_in_qnt: true,
        };
        self.require_full_coverage = true;
        self.coverage =
          CoverageFacts { replays_readable: true, required_targets: 2, uncovered_targets: 0, orphaned_entries: 0 };
      },
      | "EvalSchema" => {
        self.schema_fault = json_str(obj, "fault")?;
      },
      | "EvalClosure" => {
        self.closure_obs = json_str(obj, "obs")?;
      },
      | "EvalTrace" => {
        self.trace = TraceStructureFacts {
          trace_present: json_bool(obj, "present")?,
          hash_matches: json_bool(obj, "hashOk")?,
          json_valid: json_bool(obj, "jsonOk")?,
          has_non_empty_states: json_bool(obj, "statesOk")?,
          meta_valid: json_bool(obj, "metaOk")?,
          kind: parse_kind(&json_str(obj, "k")?),
          manifest_mbt: json_bool(obj, "mMbt")?,
          trace_has_mbt_meta: json_bool(obj, "tMbt")?,
          symbol_present_in_qnt: json_bool(obj, "symOk")?,
        };
      },
      | "EvalCoverage" => {
        self.require_full_coverage = json_bool(obj, "reqFull")?;
        self.coverage = CoverageFacts {
          replays_readable: json_bool(obj, "readable")?,
          required_targets: json_u32(obj, "reqTargets")?,
          uncovered_targets: json_u32(obj, "uncovered")?,
          orphaned_entries: json_u32(obj, "orphaned")?,
        };
      },
      | "SetSchemaVersion" => {
        self.schema_version = json_u32(obj, "ver")?;
      },
      | other => return Err(format!("unknown itf_cache_impl event `{other}`")),
    }
    let view = self.view();
    if self.verify_cli && self.mutant.is_none() {
      self.assert_real_cli_parity(&view);
    }
    self.log.borrow_mut().push(Observation { event: tag.to_owned(), view: view.clone() });
    Ok(view)
  }
}

fn spec_path() -> String {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .join("itf-cache-domain/specs/impl/itf_cache_impl.qnt")
    .to_string_lossy()
    .into_owned()
}

fn replay_named(
  run: &str,
  mutant: Option<Mutant>,
  verify_cli: bool,
) -> (std::result::Result<(), String>, Vec<Observation>) {
  let (mut driver, log) = Replay::initial(mutant, verify_cli);
  let result = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      replay_cached_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("itf_cache_impl/{run}"), |tag, obj| {
        driver.apply_json_step(tag, obj)
      })
    },
    | ReplayMode::Live => run_test(
      driver,
      Config {
        test_name: format!("itf_cache {run} {mutant:?}"),
        gen_config: TestConfig {
          spec: spec_path(),
          main: Some("itf_cache_impl".into()),
          test: run.into(),
          max_samples: Some(1),
          seed: "0x2887".into(),
        },
      },
    )
    .map_err(|err| format!("{err:#}")),
  };
  let entries = log.borrow().clone();
  (result, entries)
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  event: String,
  fields: Vec<(&'static str, String, String)>,
}

fn assert_mutant_divergence(run: &str, mutant: Mutant, expected: Divergence) {
  let (clean_res, clean_log) = replay_named(run, None, false);
  clean_res.unwrap_or_else(|err| panic!("{run} must pass without mutant: {err}"));

  let (mut_res, mut_log) = replay_named(run, Some(mutant), false);
  let err = mut_res.expect_err(&format!("{mutant:?} must fail on {run}"));
  assert!(
    err.to_ascii_lowercase().contains("state invariant failed"),
    "{mutant:?} on {run} must fail with State invariant failed: {err}"
  );
  assert!(!mut_log.is_empty(), "{mutant:?} recorded zero observations on {run}");
  let step = mut_log.len() - 1;
  let want = &clean_log[step];
  let got = &mut_log[step];
  let want_fields = want.view.fields();
  let got_fields = got.view.fields();
  let diffs: Vec<(&'static str, String, String)> = want_fields
    .into_iter()
    .filter_map(|(k, v)| {
      let actual = got_fields.get(k).cloned().unwrap_or_default();
      (v != actual).then_some((k, v, actual))
    })
    .collect();
  let observed = Divergence { step, event: got.event.clone(), fields: diffs };
  assert_eq!(observed, expected, "{mutant:?} divergence mismatch on {run}");
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_itf_cache_traces() {
  for run in NAMED_RUNS {
    let verify_cli = run == "fullLifecycleTest";
    let (res, log) = replay_named(run, None, verify_cli);
    res.unwrap_or_else(|err| panic!("{run} replay failed: {err}"));
    assert!(!log.is_empty(), "{run} produced zero steps");
  }

  let (mut driver, log) = Replay::initial(None, false);
  let res = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      replay_cached_entry(Path::new(env!("CARGO_MANIFEST_DIR")), "itf_cache_impl/init", |tag, obj| {
        driver.apply_json_step(tag, obj)
      })
    },
    | ReplayMode::Live => run_test(
      driver,
      Config {
        test_name: "itf_cache random simulation".into(),
        gen_config: RunConfig {
          spec: spec_path(),
          main: Some("itf_cache_impl".into()),
          init: Some("init".into()),
          step: Some("step".into()),
          max_samples: Some(25),
          max_steps: Some(12),
          seed: "0x2887".into(),
        },
      },
    )
    .map_err(|err| format!("{err:#}")),
  };
  res.expect("random quint-connect simulation must match itf_cache_domain");
  assert!(log.borrow().len() >= 25, "random simulation must cover at least 25 steps");
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_qnt_drift_diverges() {
  assert_mutant_divergence(
    "qntDriftTest",
    Mutant::AcceptQntDrift,
    Divergence {
      step: 1,
      event: "EvalClosure".into(),
      fields: vec![
        ("closureVerdict", "qnt_drift".into(), "ok".into()),
        ("entryVerdict", "failed".into(), "pass".into()),
        ("manifestVerdict", "entry_failed".into(), "pass".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_trace_tamper_diverges() {
  assert_mutant_divergence(
    "traceTamperTest",
    Mutant::AcceptTraceTamper,
    Divergence {
      step: 1,
      event: "EvalTrace".into(),
      fields: vec![
        ("entryVerdict", "failed".into(), "pass".into()),
        ("manifestVerdict", "entry_failed".into(), "pass".into()),
        ("traceVerdict", "trace_tamper".into(), "valid".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_empty_states_diverges() {
  assert_mutant_divergence(
    "traceStructureTest",
    Mutant::AcceptEmptyStates,
    Divergence {
      step: 2,
      event: "EvalTrace".into(),
      fields: vec![
        ("entryVerdict", "failed".into(), "pass".into()),
        ("manifestVerdict", "entry_failed".into(), "pass".into()),
        ("traceVerdict", "empty_trace_states".into(), "valid".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_kind_mismatch_diverges() {
  assert_mutant_divergence(
    "traceStructureTest",
    Mutant::AcceptKindMismatch,
    Divergence {
      step: 4,
      event: "EvalTrace".into(),
      fields: vec![
        ("entryVerdict", "failed".into(), "pass".into()),
        ("manifestVerdict", "entry_failed".into(), "pass".into()),
        ("traceVerdict", "trace_kind_mismatch".into(), "valid".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_missing_symbol_diverges() {
  assert_mutant_divergence(
    "traceStructureTest",
    Mutant::AcceptMissingSymbol,
    Divergence {
      step: 6,
      event: "EvalTrace".into(),
      fields: vec![
        ("entryVerdict", "failed".into(), "pass".into()),
        ("manifestVerdict", "entry_failed".into(), "pass".into()),
        ("traceVerdict", "missing_spec_symbol".into(), "valid".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_uncovered_target_diverges() {
  assert_mutant_divergence(
    "coverageTest",
    Mutant::AcceptUncoveredTarget,
    Divergence {
      step: 1,
      event: "EvalCoverage".into(),
      fields: vec![
        ("coverageVerdict", "uncovered_targets".into(), "covered".into()),
        ("manifestVerdict", "coverage_failed".into(), "pass".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn accept_orphaned_entry_diverges() {
  assert_mutant_divergence(
    "coverageTest",
    Mutant::AcceptOrphanedEntry,
    Divergence {
      step: 2,
      event: "EvalCoverage".into(),
      fields: vec![
        ("coverageVerdict", "orphaned_entries".into(), "covered".into()),
        ("manifestVerdict", "coverage_failed".into(), "pass".into()),
      ],
    },
  );
}

#[test]
#[ignore = "quint-connect live MBT negative control (runs via xtask replay-pool)"]
fn skip_schema_before_io_diverges() {
  assert_mutant_divergence(
    "schemaBeforeIoTest",
    Mutant::SkipSchemaBeforeIo,
    Divergence {
      step: 1,
      event: "EvalSchema".into(),
      fields: vec![
        ("entryVerdict", "schema_failed".into(), "pass".into()),
        ("manifestVerdict", "entry_failed".into(), "pass".into()),
      ],
    },
  );
}
