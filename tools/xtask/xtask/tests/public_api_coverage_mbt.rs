// SPDX-License-Identifier: Apache-2.0
//! Real-path 1:1 replay of `tools/xtask/specs/public_api_coverage.qnt` (#1909, #1741).
//!
//! Each trace state is replayed through `public_api_coverage_domain` and through the real
//! `xtask public-api-coverage` CLI against a temporary repository built from that step's inputs.
//! Negative-control mutants assert the exact diverging step, action, field, and expected/actual
//! values.
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use public_api_coverage_domain::{
  batched_ref_verdict, classify_entry, gate_verdict, per_ref_verdict, validate_exclusion_for_api, AxisVerdict,
  EntryFact, EntryVerdict, ExclusionContext, ExclusionKind, GateCounts, GateOutcome, ReplayOutcome,
};
use serde_json::{json, Value};
use tempfile::tempdir;

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("tools/syn-check/Cargo.toml").is_file())
    .expect("repository root containing tools/syn-check/Cargo.toml")
    .to_path_buf()
}

fn xtask_bin() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
    let manifest = repo_root().join("tools/xtask/Cargo.toml");
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "--manifest-path"])
      .arg(&manifest)
      .args(["-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built xtask CLI")
  })
}

fn pub_api_list_bin() -> &'static Path {
  static BIN: OnceLock<PathBuf> = OnceLock::new();
  BIN.get_or_init(|| {
    let manifest = repo_root().join("tools/syn-check/Cargo.toml");
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "--manifest-path"])
      .arg(&manifest)
      .args(["--bin", "pub_api_list", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built pub_api_list CLI")
  })
}

fn write_file(root: &Path, relative: &str, content: &str) {
  let path = root.join(relative);
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, content).unwrap();
}

fn exclusion_kind(raw: &str) -> ExclusionKind {
  match raw {
    | "baseline-gap" => ExclusionKind::BaselineGap,
    | "reexport-facade" => ExclusionKind::ReexportFacade,
    | "test-harness" => ExclusionKind::TestHarness,
    | "pending-issue" => ExclusionKind::PendingIssue,
    | _ => ExclusionKind::PureDtoAccessor,
  }
}

fn entry_verdict_label(verdict: Option<EntryVerdict>) -> &'static str {
  match verdict {
    | Some(EntryVerdict::UnregisteredApi) => "unregistered",
    | Some(EntryVerdict::StaleApi) => "stale",
    | Some(EntryVerdict::UnknownProfile) => "unknown_profile",
    | Some(EntryVerdict::InvalidExclusion) => "invalid_exclusion",
    | Some(EntryVerdict::Excluded) => "excluded",
    | Some(EntryVerdict::Verified) => "verified",
    | None => "absent",
  }
}

fn axis_label(v: AxisVerdict) -> &'static str {
  match v {
    | AxisVerdict::Passed => "passed",
    | AxisVerdict::BrokenEvidence => "broken_evidence",
  }
}

fn gate_label(g: GateOutcome) -> &'static str {
  match g {
    | GateOutcome::Pass => "pass",
    | GateOutcome::Fail => "fail",
  }
}

struct CliObservation {
  batch_action: &'static str,
  unique_batch_size: u64,
  profile_a_verdict: &'static str,
  profile_b_verdict: &'static str,
  gate_outcome: &'static str,
}

fn parse_batch_stats(stdout: &str, stderr: &str) -> (u64, u64) {
  let line = stdout
    .lines()
    .find(|line| line.starts_with("public API coverage: "))
    .unwrap_or_else(|| panic!("missing summary line in stdout:\n{stdout}\nstderr:\n{stderr}"));
  let (before_marker, after_marker) =
    line.split_once(" MBT trace-read (").unwrap_or_else(|| panic!("missing MBT trace-read stats in summary: {line}"));
  let evaluated: u64 = before_marker
    .rsplit(' ')
    .next()
    .and_then(|tok| tok.parse().ok())
    .unwrap_or_else(|| panic!("invalid evaluated count in summary: {line}"));
  let reused: u64 = after_marker
    .split_once(" cached)")
    .and_then(|(tok, _)| tok.parse().ok())
    .unwrap_or_else(|| panic!("invalid cached count in summary: {line}"));
  (evaluated, reused)
}

fn write_replay_pair(root: &Path, id: &str, pos_ok: bool, ctrl_ok: bool) {
  let source = format!("crates/demo/tests/{id}_mbt_test.rs");
  let pos_body = if pos_ok { "traces();" } else { "assert_eq!(alpha(), 0);" };
  let ctrl_body = if ctrl_ok { "traces();" } else { "assert_eq!(alpha(), 0);" };
  write_file(
    root,
    &source,
    &format!(
      "use demo::alpha;\n\
       fn traces() {{ for row in include_str!(\"trace.json\").lines() {{ assert_eq!(row.len(), alpha().into()); }} }}\n\
       #[test]\nfn replay_{id}() {{ {pos_body} }}\n\
       #[test]\nfn rejects_{id}() {{ {ctrl_body} }}\n"
    ),
  );
  write_file(
    root,
    &format!("mbt-replays/{id}.json"),
    &json!({
      "spec": "crates/demo/specs/demo.qnt",
      "source": source,
      "mode": "fixture",
      "fixture": "crates/demo/tests/trace.json",
      "generator": "scripts/gen.py",
      "package": "demo",
      "target_crate": "demo",
      "layer": "runtime",
      "target": format!("{id}_mbt_test"),
      "test": format!("replay_{id}"),
      "job": "check",
      "step": "cargo test",
      "role": "positive",
      "negative_controls": [format!("{id}-neg")]
    })
    .to_string(),
  );
  write_file(
    root,
    &format!("mbt-replays/{id}-neg.json"),
    &json!({
      "spec": "crates/demo/specs/demo.qnt",
      "source": source,
      "mode": "fixture",
      "fixture": "crates/demo/tests/trace.json",
      "generator": "scripts/gen.py",
      "package": "demo",
      "target_crate": "demo",
      "layer": "runtime",
      "target": format!("{id}_mbt_test"),
      "test": format!("rejects_{id}"),
      "job": "check",
      "step": "cargo test",
      "role": "negative"
    })
    .to_string(),
  );
}

fn observe_cli(input: &Value) -> CliObservation {
  let dir = tempdir().unwrap();
  let root = dir.path();
  write_file(root, "Cargo.toml", "[workspace]\nmembers = [\"crates/demo\"]\nresolver = \"2\"\n");
  write_file(root, "crates/demo/Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  write_file(root, "docs/verification/public-api-baseline.sha256", "");
  write_file(root, "crates/demo/specs/demo.qnt", "module demo {\n  action step = true\n}\n");
  write_file(root, "quint-verify/demo.json", &json!({"spec": "crates/demo/specs/demo.qnt"}).to_string());
  write_file(root, "crates/demo/tests/trace.json", "{}\n");
  write_file(root, "scripts/gen.py", "# gen\n");

  let in_inventory = input["inInventory"].as_bool().unwrap();
  let in_ledger = input["inLedger"].as_bool().unwrap();
  let is_excluded = input["isExcluded"].as_bool().unwrap();
  let excl_kind = input["exclusionKind"].as_str().unwrap();
  let shared = input["sharedReplay"].as_bool().unwrap();
  let a_pos = input["profileAPosOk"].as_bool().unwrap();
  let a_ctrl = input["profileACtrlOk"].as_bool().unwrap();
  let b_pos = input["profileBPosOk"].as_bool().unwrap();
  let b_ctrl = input["profileBCtrlOk"].as_bool().unwrap();

  let mut lib = String::from("pub fn alpha() -> u8 { 0 }\npub fn beta() -> u8 { 1 }\n");
  if in_inventory {
    lib.push_str("pub fn subject() -> u8 { 2 }\n");
  }
  write_file(root, "crates/demo/src/lib.rs", &lib);

  write_replay_pair(root, "rep_a", a_pos, a_ctrl);
  if !shared {
    write_replay_pair(root, "rep_b", b_pos, b_ctrl);
  }
  let b_ref = if shared { "rep_a" } else { "rep_b" };

  let mut ledger_rows =
    vec!["pub fn demo::alpha() -> u8\tprofile-a".to_owned(), "pub fn demo::beta() -> u8\tprofile-b".to_owned()];
  let mut profiles = serde_json::Map::new();
  profiles.insert("profile-a".to_owned(), json!({"scope": "Profile A", "mbt": ["rep_a"]}));
  profiles.insert("profile-b".to_owned(), json!({"scope": "Profile B", "mbt": [b_ref]}));

  if in_ledger {
    if is_excluded {
      ledger_rows.push("pub fn demo::subject() -> u8\tsubject-excl".to_owned());
      let entry = if excl_kind == "baseline-gap" {
        json!({"exclude": "baseline-gap", "reason": "Legacy gap", "priority": 1})
      } else {
        json!({"exclude": excl_kind, "reason": "Excluded subject"})
      };
      profiles.insert("subject-excl".to_owned(), entry);
    } else {
      ledger_rows.push("pub fn demo::subject() -> u8\tprofile-a".to_owned());
    }
  }
  ledger_rows.sort();
  write_file(root, "docs/verification/public-api-coverage.tsv", &format!("api\tprofile\n{}\n", ledger_rows.join("\n")));
  write_file(root, "docs/verification/public-api-evidence.json", &Value::Object(profiles).to_string());

  let output = Command::new(xtask_bin())
    .args(["public-api-coverage", "--root"])
    .arg(root)
    .env("FRAKTOR_PUB_API_LIST_BIN", pub_api_list_bin())
    .output()
    .unwrap();
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  let (unique_batch_size, reused) = parse_batch_stats(&stdout, &stderr);
  let batch_action = if reused > 0 { "reuse_cached" } else { "enqueue" };
  let profile_a_verdict = if stderr.contains("profile-a: mbt") { "broken_evidence" } else { "passed" };
  let profile_b_verdict = if stderr.contains("profile-b: mbt") { "broken_evidence" } else { "passed" };
  let gate_outcome = if output.status.code() == Some(0) { "pass" } else { "fail" };
  CliObservation { batch_action, unique_batch_size, profile_a_verdict, profile_b_verdict, gate_outcome }
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  field: String,
  expected: String,
  actual: String,
}

fn check_field(
  step: usize,
  action: &str,
  field: &str,
  expected: impl ToString,
  actual: impl ToString,
) -> Result<(), Divergence> {
  let e = expected.to_string();
  let a = actual.to_string();
  if e != a {
    return Err(Divergence { step, action: action.into(), field: field.into(), expected: e, actual: a });
  }
  Ok(())
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint public_api_coverage trace");
  let states = trace["verdictsTest"].as_array().unwrap();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let input = &state["current"];
    let expected = &state["result"];

    let excl_ctx = ExclusionContext {
      in_legacy_baseline: input["inLegacyBaseline"].as_bool().unwrap(),
      is_namespace_or_reexport: input["isNamespace"].as_bool().unwrap(),
      is_testkit_api: input["isTestkit"].as_bool().unwrap(),
    };
    let excl_ok =
      validate_exclusion_for_api(exclusion_kind(input["exclusionKind"].as_str().unwrap()), excl_ctx).is_none();
    let entry = classify_entry(EntryFact {
      in_inventory: input["inInventory"].as_bool().unwrap(),
      in_ledger: input["inLedger"].as_bool().unwrap(),
      profile_known: input["profileKnown"].as_bool().unwrap(),
      is_excluded: input["isExcluded"].as_bool().unwrap(),
      exclusion_valid: excl_ok,
    });

    let shared = input["sharedReplay"].as_bool().unwrap();
    let outcome = |ok: bool| if ok { ReplayOutcome::Passed } else { ReplayOutcome::Failed };
    let a_schema = input["profileASchemaOk"].as_bool().unwrap();
    let a_pos = input["profileAPosOk"].as_bool().unwrap();
    let a_ctrl = input["profileACtrlOk"].as_bool().unwrap();
    let b_schema = if shared { a_schema } else { input["profileBSchemaOk"].as_bool().unwrap() };
    let b_pos = if shared { a_pos } else { input["profileBPosOk"].as_bool().unwrap() };
    let b_ctrl = if shared { a_ctrl } else { input["profileBCtrlOk"].as_bool().unwrap() };

    let p_a = batched_ref_verdict(a_schema, outcome(a_pos), outcome(a_ctrl));
    let p_b = batched_ref_verdict(b_schema, outcome(b_pos), outcome(b_ctrl));
    assert_eq!(p_a, per_ref_verdict(a_schema, a_pos, u32::from(!a_ctrl)));
    assert_eq!(p_b, per_ref_verdict(b_schema, b_pos, u32::from(!b_ctrl)));

    let counts = GateCounts {
      unregistered: u32::from(entry == Some(EntryVerdict::UnregisteredApi)),
      stale: u32::from(entry == Some(EntryVerdict::StaleApi)),
      unknown_profile: u32::from(entry == Some(EntryVerdict::UnknownProfile)),
      invalid_exclusion: u32::from(entry == Some(EntryVerdict::InvalidExclusion)),
      invalid_profile: 0,
      unused_profile: 0,
      broken_evidence: u32::from(p_a == AxisVerdict::BrokenEvidence) + u32::from(p_b == AxisVerdict::BrokenEvidence),
    };
    let gate = gate_verdict(counts);
    let cli = observe_cli(input);

    check_field(step, action, "exclusionValid", expected["exclusionValid"].as_bool().unwrap(), excl_ok)?;
    check_field(step, action, "entryVerdict", expected["entryVerdict"].as_str().unwrap(), entry_verdict_label(entry))?;
    check_field(step, action, "batchAction", expected["batchAction"].as_str().unwrap(), cli.batch_action)?;
    check_field(step, action, "uniqueBatchSize", expected["uniqueBatchSize"].as_u64().unwrap(), cli.unique_batch_size)?;
    check_field(step, action, "profileAVerdict", expected["profileAVerdict"].as_str().unwrap(), axis_label(p_a))?;
    check_field(step, action, "profileBVerdict", expected["profileBVerdict"].as_str().unwrap(), axis_label(p_b))?;
    check_field(step, action, "gateOutcome", expected["gateOutcome"].as_str().unwrap(), gate_label(gate))?;
    check_field(
      step,
      action,
      "cli.profileAVerdict",
      expected["profileAVerdict"].as_str().unwrap(),
      cli.profile_a_verdict,
    )?;
    check_field(
      step,
      action,
      "cli.profileBVerdict",
      expected["profileBVerdict"].as_str().unwrap(),
      cli.profile_b_verdict,
    )?;
    check_field(step, action, "cli.gateOutcome", expected["gateOutcome"].as_str().unwrap(), cli.gate_outcome)?;
  }
  Ok(())
}

#[test]
fn replays_public_api_coverage_trace() {
  assert_eq!(replay(include_str!("data/public_api_coverage_traces.json")), Ok(()));
}

#[test]
fn unregistered_verified_diverges() {
  assert_eq!(
    replay(include_str!("data/public_api_coverage_unregistered_verified_traces.json")),
    Err(Divergence {
      step: 2,
      action: "step".into(),
      field: "entryVerdict".into(),
      expected: "verified".into(),
      actual: "unregistered".into(),
    })
  );
}

#[test]
fn invalid_exclusion_accepted_diverges() {
  assert_eq!(
    replay(include_str!("data/public_api_coverage_invalid_exclusion_accepted_traces.json")),
    Err(Divergence {
      step: 5,
      action: "step".into(),
      field: "entryVerdict".into(),
      expected: "excluded".into(),
      actual: "invalid_exclusion".into(),
    })
  );
}

#[test]
fn no_dedup_diverges() {
  assert_eq!(
    replay(include_str!("data/public_api_coverage_no_dedup_traces.json")),
    Err(Divergence {
      step: 1,
      action: "step".into(),
      field: "batchAction".into(),
      expected: "enqueue".into(),
      actual: "reuse_cached".into(),
    })
  );
}

#[test]
fn cross_profile_blame_diverges() {
  assert_eq!(
    replay(include_str!("data/public_api_coverage_cross_profile_blame_traces.json")),
    Err(Divergence {
      step: 7,
      action: "step".into(),
      field: "profileAVerdict".into(),
      expected: "broken_evidence".into(),
      actual: "passed".into(),
    })
  );
}

#[test]
fn broken_mbt_passes_gate_diverges() {
  assert_eq!(
    replay(include_str!("data/public_api_coverage_broken_mbt_passes_gate_traces.json")),
    Err(Divergence {
      step: 7,
      action: "step".into(),
      field: "gateOutcome".into(),
      expected: "pass".into(),
      actual: "fail".into(),
    })
  );
}
