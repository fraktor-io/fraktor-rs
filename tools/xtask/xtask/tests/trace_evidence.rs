// SPDX-License-Identifier: Apache-2.0
//! End-to-end positive and negative controls for `quint-shim` runtime trace evidence
//! and `xtask mbt-trace-evidence` (#1982).
#![cfg(unix)]

use std::{
  ffi::OsStr,
  fs,
  path::Path,
  process::{Command, Output},
};

use serde_json::json;

#[path = "trace_evidence/qnt_coverage_pekko_specs.rs"]
mod qnt_coverage_pekko_specs;

const XTASK: &str = env!("CARGO_BIN_EXE_xtask");
const SHIM: &str = env!("CARGO_BIN_EXE_quint-shim");

fn in_child_process(script: &str, from: &OsStr, to: &Path) {
  let status = Command::new("/bin/sh").args(["-c", script, "sh"]).arg(from).arg(to).status().expect("run /bin/sh");
  assert!(status.success(), "cannot create {}", to.display());
}

fn shim_with(real_script: &str) -> tempfile::TempDir {
  let dir = tempfile::tempdir().expect("shim dir");
  in_child_process(r#"cp "$1" "$2" && chmod 755 "$2""#, SHIM.as_ref(), &dir.path().join("quint"));
  in_child_process(
    r#"printf '%s' "$1" > "$2" && chmod 755 "$2""#,
    format!("#!/bin/sh\n{real_script}\n").as_ref(),
    &dir.path().join("quint-real"),
  );
  dir
}

fn write_registration(root: &Path, id: &str, value: serde_json::Value) {
  let dir = root.join("mbt-replays");
  fs::create_dir_all(&dir).expect("create mbt-replays");
  fs::write(dir.join(format!("{id}.json")), serde_json::to_string_pretty(&value).expect("serialize"))
    .expect("write registration");
}

fn run_verifier(args: &[&str]) -> Output {
  Command::new(XTASK).arg("mbt-trace-evidence").args(args).output().expect("run xtask mbt-trace-evidence")
}

fn text(bytes: &[u8]) -> String {
  String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn positive_end_to_end_quint_shim_and_verifier_succeed() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_dir = repo.path().join("crates/demo/specs");
  fs::create_dir_all(&spec_dir).expect("create spec dir");
  fs::write(spec_dir.join("alpha.qnt"), "module alpha {}\n").expect("write spec");
  write_registration(
    repo.path(),
    "alpha",
    json!({
      "spec": "crates/demo/specs/alpha.qnt",
      "source": "crates/demo/src/alpha_mbt_test.rs",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "role": "positive",
      "test": "alpha_mbt_test::matches_quint"
    }),
  );

  let itf_path = repo.path().join("alpha.itf.json");
  let evidence_path = repo.path().join("mbt-trace-evidence.jsonl");
  let shim_dir = shim_with(&format!("printf '{{\"states\":[{{}},{{}}]}}' > '{}'", itf_path.display()));

  let shim_out = Command::new(shim_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence_path)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "alpha_mbt_test::matches_quint")
    .args(["run", "crates/demo/specs/alpha.qnt", "--out-itf"])
    .arg(&itf_path)
    .output()
    .expect("run quint-shim");
  assert_eq!(shim_out.status.code(), Some(0), "{}", text(&shim_out.stderr));

  let record: serde_json::Value =
    serde_json::from_str(fs::read_to_string(&evidence_path).expect("read evidence").trim()).expect("parse record");
  assert_eq!(record["spec"], "crates/demo/specs/alpha.qnt");
  assert_eq!(record["test"], "alpha_mbt_test::matches_quint");
  assert_eq!(record["steps"], 2);
  assert_eq!(record["exit_code"], 0);
  assert_eq!(record["mode"], "quint-connect");

  let verify = run_verifier(&[
    "--evidence",
    evidence_path.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_eq!(verify.status.code(), Some(0), "stderr: {}", text(&verify.stderr));
  assert!(text(&verify.stdout).contains("mbt-trace-evidence: ok"), "{}", text(&verify.stdout));
}

#[test]
fn positive_shard_filtering_with_lists_and_temp_mutant_copy() {
  let repo = tempfile::tempdir().expect("repo dir");
  let lists_dir = repo.path().join("lists");
  fs::create_dir_all(&lists_dir).expect("create lists dir");

  write_registration(
    repo.path(),
    "shard1-pos",
    json!({
      "spec": "crates/demo/specs/one.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "manifest": "tools/kernel-source-tests/Cargo.toml",
      "target": "kernel_source_tests",
      "role": "positive",
      "test": "a_test"
    }),
  );
  write_registration(
    repo.path(),
    "shard2-mutant",
    json!({
      "spec": "crates/demo/specs/two.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "manifest": "tools/kernel-source-tests/Cargo.toml",
      "target": "kernel_source_tests",
      "role": "negative",
      "test": "b_test"
    }),
  );
  write_registration(
    repo.path(),
    "shard3-owner",
    json!({
      "spec": "crates/demo/specs/three.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "ActorSelection ask and resolve_one MBT",
      "package": "fraktor-actor",
      "target": "actor_selection_ask_mbt",
      "role": "positive",
      "test": "replies"
    }),
  );

  fs::write(
    lists_dir.join("kernel.json"),
    serde_json::to_string(&json!({
      "job": "quint",
      "step": "quint-connect MBT",
      "shard": [2, 3],
      "unit_owners": { "fraktor-actor": 3, "fraktor-testkit": 1 },
      "binaries": [{
        "package": "kernel-source-tests",
        "manifest": "tools/kernel-source-tests/Cargo.toml",
        "target": "kernel_source_tests",
        "shard_pool": ["a_test", "b_test"]
      }]
    }))
    .expect("serialize list"),
  )
  .expect("write list");

  let evidence = repo.path().join("evidence.jsonl");
  // Shard 2 owns only `b_test` (index 1 -> (1 % 3) + 1 = 2); simulate a temp mutant copy.
  fs::write(
    &evidence,
    "{\"spec\":\"/tmp/fraktor-actor-mutant-x-1-0/two.qnt\",\"test\":\"b_test\",\"steps\":4,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write evidence");

  let out = run_verifier(&[
    "--evidence",
    evidence.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
    "--shard",
    "2/3",
    "--lists",
    lists_dir.to_str().expect("utf8"),
  ]);
  assert_eq!(out.status.code(), Some(0), "stderr: {}", text(&out.stderr));
}

#[test]
fn negative_control_stub_test_missing_from_evidence_fails_closed() {
  let repo = tempfile::tempdir().expect("repo dir");
  write_registration(
    repo.path(),
    "covered",
    json!({
      "spec": "crates/demo/specs/covered.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "test": "covered_test"
    }),
  );
  write_registration(
    repo.path(),
    "stub-missing",
    json!({
      "spec": "crates/demo/specs/stub.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "test": "stub_test"
    }),
  );

  let evidence = repo.path().join("evidence.jsonl");
  fs::write(
    &evidence,
    "{\"spec\":\"crates/demo/specs/covered.qnt\",\"test\":\"covered_test\",\"steps\":5,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write evidence");

  let out = run_verifier(&[
    "--evidence",
    evidence.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(out.status.code(), Some(0));
  let stderr = text(&out.stderr);
  assert!(stderr.contains("mbt-replays/stub-missing.json"), "{stderr}");
  assert!(stderr.contains("crates/demo/specs/stub.qnt"), "{stderr}");
}

#[test]
fn negative_control_zero_step_itf_trace_fails_closed() {
  let repo = tempfile::tempdir().expect("repo dir");
  write_registration(
    repo.path(),
    "zero-steps",
    json!({
      "spec": "crates/demo/specs/empty.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "test": "empty_test"
    }),
  );

  let evidence = repo.path().join("evidence.jsonl");
  fs::write(
    &evidence,
    "{\"spec\":\"crates/demo/specs/empty.qnt\",\"test\":\"empty_test\",\"steps\":0,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write evidence");

  let out = run_verifier(&[
    "--evidence",
    evidence.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(out.status.code(), Some(0));
  let stderr = text(&out.stderr);
  assert!(stderr.contains("recorded 0 steps"), "{stderr}");
  assert!(stderr.contains("crates/demo/specs/empty.qnt"), "{stderr}");
}

#[test]
fn negative_control_missing_empty_malformed_and_nonzero_evidence_fail_closed() {
  let repo = tempfile::tempdir().expect("repo dir");
  write_registration(
    repo.path(),
    "alpha",
    json!({
      "spec": "crates/demo/specs/alpha.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "test": "alpha_test"
    }),
  );

  let missing = repo.path().join("missing.jsonl");
  let out_missing =
    run_verifier(&["--evidence", missing.to_str().expect("utf8"), "--root", repo.path().to_str().expect("utf8")]);
  assert_ne!(out_missing.status.code(), Some(0));
  assert!(text(&out_missing.stderr).contains("read evidence"), "{}", text(&out_missing.stderr));

  let empty = repo.path().join("empty.jsonl");
  fs::write(&empty, "\n").expect("write empty");
  let out_empty =
    run_verifier(&["--evidence", empty.to_str().expect("utf8"), "--root", repo.path().to_str().expect("utf8")]);
  assert_ne!(out_empty.status.code(), Some(0));
  assert!(text(&out_empty.stderr).contains("is empty"), "{}", text(&out_empty.stderr));

  let corrupted = repo.path().join("corrupted.jsonl");
  fs::write(&corrupted, "{not json}\n").expect("write corrupted");
  let out_corrupted =
    run_verifier(&["--evidence", corrupted.to_str().expect("utf8"), "--root", repo.path().to_str().expect("utf8")]);
  assert_ne!(out_corrupted.status.code(), Some(0));
  assert!(text(&out_corrupted.stderr).contains("malformed JSONL"), "{}", text(&out_corrupted.stderr));

  let nonzero = repo.path().join("nonzero.jsonl");
  fs::write(
    &nonzero,
    "{\"spec\":\"crates/demo/specs/alpha.qnt\",\"test\":\"alpha_test\",\"steps\":3,\"exit_code\":1,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write nonzero");
  let out_nonzero =
    run_verifier(&["--evidence", nonzero.to_str().expect("utf8"), "--root", repo.path().to_str().expect("utf8")]);
  assert_ne!(out_nonzero.status.code(), Some(0));
  assert!(text(&out_nonzero.stderr).contains("non-zero code 1"), "{}", text(&out_nonzero.stderr));
}

#[test]
fn negative_control_wrong_repo_path_and_ambiguous_temp_basename_fail_closed() {
  let repo = tempfile::tempdir().expect("repo dir");
  write_registration(
    repo.path(),
    "crate-a",
    json!({
      "spec": "crates/a/specs/same.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "a",
      "target": "a",
      "test": "a_test"
    }),
  );

  // Wrong repo-relative path with the same basename must NOT satisfy crates/a/specs/same.qnt.
  let wrong_repo_ev = repo.path().join("wrong_repo.jsonl");
  fs::write(
    &wrong_repo_ev,
    "{\"spec\":\"crates/other/specs/same.qnt\",\"test\":\"a_test\",\"steps\":3,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write wrong repo evidence");
  let out_wrong =
    run_verifier(&["--evidence", wrong_repo_ev.to_str().expect("utf8"), "--root", repo.path().to_str().expect("utf8")]);
  assert_ne!(out_wrong.status.code(), Some(0));
  assert!(text(&out_wrong.stderr).contains("crates/a/specs/same.qnt"), "{}", text(&out_wrong.stderr));

  // Ambiguous basename across two expected specs cannot be satisfied by an outside-repo temp path.
  write_registration(
    repo.path(),
    "crate-b",
    json!({
      "spec": "crates/b/specs/same.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "b",
      "target": "b",
      "test": "b_test"
    }),
  );
  let temp_ev = repo.path().join("temp.jsonl");
  fs::write(
    &temp_ev,
    "{\"spec\":\"/tmp/mutant/same.qnt\",\"test\":\"a_test\",\"steps\":3,\"exit_code\":0,\"mode\":\"quint-connect\"}\n\
     {\"spec\":\"/tmp/mutant/same.qnt\",\"test\":\"b_test\",\"steps\":3,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write temp evidence");
  let out_ambig =
    run_verifier(&["--evidence", temp_ev.to_str().expect("utf8"), "--root", repo.path().to_str().expect("utf8")]);
  assert_ne!(out_ambig.status.code(), Some(0));
  let stderr = text(&out_ambig.stderr);
  assert!(stderr.contains("crates/a/specs/same.qnt"), "{stderr}");
  assert!(stderr.contains("crates/b/specs/same.qnt"), "{stderr}");
}

#[test]
fn positive_validation_only_quint_calls_without_out_itf_do_not_poison_shard_evidence() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_dir = repo.path().join("crates/demo/specs");
  fs::create_dir_all(&spec_dir).expect("create spec dir");
  fs::write(spec_dir.join("child_order.qnt"), "module child_order {}\n").expect("write spec");
  write_registration(
    repo.path(),
    "child-order",
    json!({
      "spec": "crates/demo/specs/child_order.qnt",
      "source": "crates/demo/src/child_order_mbt_test.rs",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "role": "positive",
      "test": "child_order_mbt_test::rust_matches_model"
    }),
  );

  let itf_path = repo.path().join("child_order.itf.json");
  let evidence_path = repo.path().join("mbt-trace-evidence.jsonl");
  let replay_shim = shim_with(&format!("printf '{{\"states\":[{{}},{{}}]}}' > '{}'", itf_path.display()));
  let replay_out = Command::new(replay_shim.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence_path)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "child_order_mbt_test::rust_matches_model")
    .args(["run", "crates/demo/specs/child_order.qnt", "--out-itf"])
    .arg(&itf_path)
    .output()
    .expect("run replay quint-shim");
  assert_eq!(replay_out.status.code(), Some(0), "{}", text(&replay_out.stderr));

  // Validation-only quint run/test calls (such as `quint_history` in child_order_mbt_test.rs)
  // omit --out-itf and must not append a steps: 0 record that poisons the shard.
  let validation_shim = shim_with("exit 0");
  for args in [
    vec![
      "run",
      "crates/demo/specs/child_order.qnt",
      "--main",
      "child_order",
      "--invariant=history",
      "--max-steps=2",
      "--max-samples=1",
      "--seed=333",
      "--verbosity=0",
    ],
    vec!["test", "crates/demo/specs/child_order.qnt"],
  ] {
    let out = Command::new(validation_shim.path().join("quint"))
      .current_dir(repo.path())
      .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence_path)
      .env("FRAKTOR_REPO_ROOT", repo.path())
      .args(&args)
      .output()
      .expect("run validation-only quint-shim");
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
  }

  let lines: Vec<String> =
    fs::read_to_string(&evidence_path).expect("read evidence").lines().map(str::to_owned).collect();
  assert_eq!(lines.len(), 1, "validation-only calls must not append records: {lines:?}");

  let verify = run_verifier(&[
    "--evidence",
    evidence_path.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_eq!(verify.status.code(), Some(0), "stderr: {}", text(&verify.stderr));
}

#[test]
fn negative_control_empty_itf_emitted_with_out_itf_through_quint_shim_is_rejected() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_dir = repo.path().join("crates/demo/specs");
  fs::create_dir_all(&spec_dir).expect("create spec dir");
  fs::write(spec_dir.join("empty.qnt"), "module empty {}\n").expect("write spec");
  write_registration(
    repo.path(),
    "empty",
    json!({
      "spec": "crates/demo/specs/empty.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "test": "empty_test"
    }),
  );

  let itf_path = repo.path().join("empty.itf.json");
  let evidence_path = repo.path().join("mbt-trace-evidence.jsonl");
  let empty_shim = shim_with(&format!("printf '{{\"states\":[]}}' > '{}'", itf_path.display()));
  let shim_out = Command::new(empty_shim.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &evidence_path)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "empty_test")
    .args(["run", "crates/demo/specs/empty.qnt", "--out-itf"])
    .arg(&itf_path)
    .output()
    .expect("run empty-itf quint-shim");
  assert_eq!(shim_out.status.code(), Some(0), "{}", text(&shim_out.stderr));

  let record: serde_json::Value =
    serde_json::from_str(fs::read_to_string(&evidence_path).expect("read evidence").trim()).expect("parse record");
  assert_eq!(record["steps"], 0);

  let verify = run_verifier(&[
    "--evidence",
    evidence_path.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(verify.status.code(), Some(0));
  let stderr = text(&verify.stderr);
  assert!(stderr.contains("recorded 0 steps"), "{stderr}");
  assert!(stderr.contains("crates/demo/specs/empty.qnt"), "{stderr}");
}

#[test]
fn negative_control_shared_spec_with_only_one_test_producing_evidence_fails_closed() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_dir = repo.path().join("crates/demo/specs");
  fs::create_dir_all(&spec_dir).expect("create spec dir");
  fs::write(spec_dir.join("typed_delivery_ask.qnt"), "module typed_delivery_ask {}\n").expect("write spec");

  write_registration(
    repo.path(),
    "typed-delivery-ask",
    json!({
      "spec": "crates/demo/specs/typed_delivery_ask.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "Typed delivery MBT",
      "package": "fraktor-testkit-typed",
      "target": "reliable_delivery_spec",
      "role": "positive",
      "test": "reliable_delivery_ask_mbt_test::ask_matches_quint"
    }),
  );
  write_registration(
    repo.path(),
    "typed-delivery-ask-unacknowledged",
    json!({
      "spec": "crates/demo/specs/typed_delivery_ask.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "Typed delivery MBT",
      "package": "fraktor-testkit-typed",
      "target": "reliable_delivery_spec",
      "role": "negative",
      "test": "reliable_delivery_ask_mbt_test::rejects_unacknowledged_ask"
    }),
  );

  // Only the negative control produces traces (even with both temp mutant and exact spec paths);
  // the positive registration `ask_matches_quint` is a passing stub and MUST fail closed.
  let only_neg_evidence = repo.path().join("only_neg.jsonl");
  fs::write(
    &only_neg_evidence,
    "{\"spec\":\"/tmp/mutant-ask/typed_delivery_ask.qnt\",\"test\":\"reliable_delivery_ask_mbt_test::rejects_unacknowledged_ask\",\"steps\":16,\"exit_code\":0,\"mode\":\"quint-connect\"}\n\
     {\"spec\":\"crates/demo/specs/typed_delivery_ask.qnt\",\"test\":\"reliable_delivery_ask_mbt_test::rejects_unacknowledged_ask\",\"steps\":16,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write negative-only evidence");

  let fail_pos = run_verifier(&[
    "--evidence",
    only_neg_evidence.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(fail_pos.status.code(), Some(0));
  let stderr = text(&fail_pos.stderr);
  assert!(stderr.contains("mbt-replays/typed-delivery-ask.json"), "{stderr}");
  assert!(stderr.contains("reliable_delivery_ask_mbt_test::ask_matches_quint"), "{stderr}");
  assert!(!stderr.contains("typed-delivery-ask-unacknowledged.json"), "{stderr}");

  // Conversely, only the positive test producing evidence MUST fail closed on the negative control.
  let itf_path = repo.path().join("ask.itf.json");
  let both_evidence = repo.path().join("both.jsonl");
  let shim_dir = shim_with(&format!("printf '{{\"states\":[{{}},{{}}]}}' > '{}'", itf_path.display()));
  let pos_run = Command::new(shim_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &both_evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "reliable_delivery_ask_mbt_test::ask_matches_quint")
    .args(["run", "crates/demo/specs/typed_delivery_ask.qnt", "--out-itf"])
    .arg(&itf_path)
    .output()
    .expect("run positive test through quint-shim");
  assert_eq!(pos_run.status.code(), Some(0), "{}", text(&pos_run.stderr));

  let fail_neg = run_verifier(&[
    "--evidence",
    both_evidence.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(fail_neg.status.code(), Some(0));
  let neg_stderr = text(&fail_neg.stderr);
  assert!(neg_stderr.contains("mbt-replays/typed-delivery-ask-unacknowledged.json"), "{neg_stderr}");
  assert!(neg_stderr.contains("reliable_delivery_ask_mbt_test::rejects_unacknowledged_ask"), "{neg_stderr}");
  assert!(!neg_stderr.contains("mbt-replays/typed-delivery-ask.json"), "{neg_stderr}");

  // Once the negative control also produces evidence under its own test identity, verification
  // passes.
  let mutant_dir = tempfile::tempdir().expect("mutant dir");
  let mutant_spec = mutant_dir.path().join("typed_delivery_ask.qnt");
  fs::write(&mutant_spec, "module typed_delivery_ask {}\n").expect("write mutant spec");
  let neg_run = Command::new(shim_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &both_evidence)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env("FRAKTOR_MBT_TEST_NAME", "reliable_delivery_ask_mbt_test::rejects_unacknowledged_ask")
    .args(["run"])
    .arg(&mutant_spec)
    .args(["--out-itf"])
    .arg(&itf_path)
    .output()
    .expect("run negative test through quint-shim");
  assert_eq!(neg_run.status.code(), Some(0), "{}", text(&neg_run.stderr));

  let ok = run_verifier(&[
    "--evidence",
    both_evidence.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_eq!(ok.status.code(), Some(0), "stderr: {}", text(&ok.stderr));
}

#[test]
fn negative_control_missing_or_empty_test_identity_fails_closed() {
  let repo = tempfile::tempdir().expect("repo dir");
  let spec_dir = repo.path().join("crates/demo/specs");
  fs::create_dir_all(&spec_dir).expect("create spec dir");
  fs::write(spec_dir.join("alpha.qnt"), "module alpha {}\n").expect("write spec");
  write_registration(
    repo.path(),
    "alpha",
    json!({
      "spec": "crates/demo/specs/alpha.qnt",
      "mode": "quint-connect",
      "job": "quint",
      "step": "quint-connect MBT",
      "package": "demo",
      "target": "demo",
      "test": "alpha_test"
    }),
  );

  // quint-shim invoked without FRAKTOR_MBT_TEST_NAME emits a record without `test`,
  // which mbt-trace-evidence must reject.
  let itf_path = repo.path().join("alpha.itf.json");
  let missing_test_ev = repo.path().join("missing_test.jsonl");
  let shim_dir = shim_with(&format!("printf '{{\"states\":[{{}},{{}}]}}' > '{}'", itf_path.display()));
  let shim_out = Command::new(shim_dir.path().join("quint"))
    .current_dir(repo.path())
    .env("FRAKTOR_MBT_TRACE_EVIDENCE", &missing_test_ev)
    .env("FRAKTOR_REPO_ROOT", repo.path())
    .env_remove("FRAKTOR_MBT_TEST_NAME")
    .args(["run", "crates/demo/specs/alpha.qnt", "--out-itf"])
    .arg(&itf_path)
    .output()
    .expect("run shim without test name");
  assert_eq!(shim_out.status.code(), Some(0), "{}", text(&shim_out.stderr));

  let out_missing = run_verifier(&[
    "--evidence",
    missing_test_ev.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(out_missing.status.code(), Some(0));
  assert!(text(&out_missing.stderr).contains("missing non-empty string field `test`"), "{}", text(&out_missing.stderr));

  let empty_test_ev = repo.path().join("empty_test.jsonl");
  fs::write(
    &empty_test_ev,
    "{\"spec\":\"crates/demo/specs/alpha.qnt\",\"test\":\"   \",\"steps\":2,\"exit_code\":0,\"mode\":\"quint-connect\"}\n",
  )
  .expect("write empty test evidence");
  let out_empty = run_verifier(&[
    "--evidence",
    empty_test_ev.to_str().expect("utf8"),
    "--root",
    repo.path().to_str().expect("utf8"),
    "--job",
    "quint",
  ]);
  assert_ne!(out_empty.status.code(), Some(0));
  assert!(text(&out_empty.stderr).contains("missing non-empty string field `test`"), "{}", text(&out_empty.stderr));
}
