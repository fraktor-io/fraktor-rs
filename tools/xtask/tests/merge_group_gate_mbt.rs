// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  io::{ErrorKind, Write},
  path::{Path, PathBuf},
  process::{id, Command, Output, Stdio},
};

use serde_json::{json, Value};
use workflow_verify::xtask_cli;

// (event, docs_only, draft, dispatch_quint, due, ci, check, fast_gates, docs_check, full_check,
// quint_ran, quint_specs, changes, should_run, full_needed, verify_pr, verify_full,
// lean_should_run, lean_verify, mg_preflight, mg_tests, shard1, shard2, all_accounted)
type Row = (
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
);

const SCENARIOS: [Row; 10] = [
  (
    "merge_group", "false", "false", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "true", "skipped", "skipped",
    "true", "success", "success", "success", "success", "success", "true",
  ),
  (
    "merge_group", "true", "false", "false", "false",
    "success", "skipped", "skipped", "success", "false",
    "false", "false", "success", "false", "false", "skipped", "skipped",
    "false", "skipped", "skipped", "skipped", "skipped", "skipped", "false",
  ),
  (
    "merge_group", "false", "false", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "false", "skipped", "skipped",
    "false", "skipped", "failure", "skipped", "skipped", "skipped", "false",
  ),
  (
    "merge_group", "false", "false", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "true", "failure", "skipped",
    "false", "skipped", "success", "success", "success", "success", "true",
  ),
  (
    "pull_request", "false", "false", "false", "true",
    "success", "success", "success", "skipped", "true",
    "true", "true", "success", "true", "true", "success", "success",
    "true", "success", "skipped", "skipped", "success", "success", "true",
  ),
  (
    "pull_request", "false", "false", "false", "true",
    "success", "success", "success", "skipped", "true",
    "false", "false", "success", "true", "true", "skipped", "skipped",
    "true", "skipped", "skipped", "skipped", "success", "skipped", "false",
  ),
  (
    "pull_request", "false", "true", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "true", "skipped", "skipped",
    "true", "skipped", "skipped", "skipped", "skipped", "skipped", "false",
  ),
  (
    "push_main", "false", "false", "false", "true",
    "success", "success", "success", "skipped", "true",
    "true", "true", "success", "true", "true", "skipped", "skipped",
    "true", "success", "skipped", "skipped", "success", "success", "true",
  ),
  (
    "schedule", "false", "false", "false", "true",
    "skipped", "skipped", "skipped", "skipped", "false",
    "false", "false", "skipped", "false", "false", "skipped", "skipped",
    "false", "skipped", "skipped", "skipped", "success", "success", "true",
  ),
  (
    "workflow_dispatch", "false", "false", "true", "false",
    "success", "skipped", "skipped", "skipped", "false",
    "true", "true", "skipped", "false", "false", "skipped", "skipped",
    "false", "skipped", "skipped", "skipped", "skipped", "skipped", "false",
  ),
];

fn cli() -> Command {
  xtask_cli()
}

fn run_cli(args: &[&str]) -> String {
  let out = cli().args(args).output().unwrap();
  assert!(out.status.success(), "cli failed for {:?}: {}", args, String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap().to_path_buf()
}

const URL: &str = "https://github.com/o/r/actions/runs/17";

fn run_metadata(state: &Value) -> Value {
  let mut run = json!({
    "id": 17, "run_attempt": 1, "status": "completed", "repository": {"full_name": "o/r"},
    "head_repository": {"full_name": "o/r"}, "head_sha": "a".repeat(40),
    "head_branch": if state["main"] == true { "main" } else { "topic" },
    "event": state["event"], "conclusion": state["conclusion"],
    "path": ".github/workflows/quint-verify.yml", "display_title": "Quint Verify",
    "actor": {"login": if state["source"] == "actor" { "human" } else { "github-actions[bot]" }},
    "triggering_actor": {"login": "github-actions[bot]"},
    "jobs": [{"name": "Quint Verify (hourly 5/14)", "conclusion": "failure"}]
  });
  match state["source"].as_str() {
    | Some("ci") => {
      run["path"] = json!(".github/workflows/ci.yml");
      run["display_title"] = json!(format!("CI hourly {}", "a".repeat(40)));
    },
    | Some("trigger") => run["triggering_actor"]["login"] = json!("human"),
    | Some("title") => run["display_title"] = json!("other"),
    | Some("full") => run["jobs"] = json!([{"name":"Quint Full specs"}]),
    | Some("other") => run["path"] = json!(".github/workflows/lean-verify.yml"),
    | _ => {},
  }
  run
}

fn net_cli(url: &str, metadata: &Value) -> Output {
  net_cli_for("o/r", url, metadata)
}

fn net_cli_for(repo: &str, url: &str, metadata: &Value) -> Output {
  let mut child = cli()
    .args(["quint-net", "report", url])
    .env("GITHUB_REPOSITORY", repo)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
  // The CLI rejects an invalid URL before reading stdin, so the child may close it first.
  match child.stdin.take().unwrap().write_all(metadata.to_string().as_bytes()) {
    | Ok(()) => {},
    | Err(error) if error.kind() == ErrorKind::BrokenPipe => {},
    | Err(error) => panic!("failed to write report metadata: {error}"),
  }
  child.wait_with_output().unwrap()
}

fn reports(metadata: &Value) -> bool {
  let out = net_cli(URL, metadata);
  assert!(out.status.success(), "report failed for {metadata}: {}", String::from_utf8_lossy(&out.stderr));
  let output = String::from_utf8(out.stdout).unwrap();
  assert_eq!(output.lines().nth(1), Some(format!("sha={}", "a".repeat(40)).as_str()), "wrong head");
  match output.lines().next() {
    | Some("report=true") => true,
    | Some("report=false") => false,
    | other => panic!("unexpected report output {other:?}"),
  }
}

#[test]
fn only_the_bound_hourly_attempt_can_publish() {
  let identify = cli().args(["quint-net", "identify", URL]).env("GITHUB_REPOSITORY", "o/r").output().unwrap();
  assert_eq!(identify.stdout, b"id=17\n");
  let mut ci = run_metadata(&json!({"main":true,"source":"quint","event":"workflow_dispatch","conclusion":"failure"}));
  ci["path"] = json!(".github/workflows/ci.yml");
  ci["display_title"] = json!(format!("CI hourly {}", "a".repeat(40)));
  assert!(reports(&ci));
  for (field, value) in [
    ("display_title", json!("CI branch run main jobs=quint")),
    ("path", json!(".github/workflows/lean-verify.yml")),
    ("triggering_actor", json!({"login":"human"})),
  ] {
    let mut other = ci.clone();
    other[field] = value;
    assert!(!reports(&other), "accepted unrelated {field}");
  }
  for (field, value) in [
    ("id", json!(18)),
    ("run_attempt", json!(2)),
    ("status", json!("in_progress")),
    ("head_sha", json!("untrusted")),
    ("head_repository", json!({"full_name":"fork/r"})),
  ] {
    let mut other = ci.clone();
    other[field] = value;
    let out = net_cli(URL, &other);
    assert_eq!(out.status.code(), Some(1), "accepted invalid {field}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("completed first attempt"), "wrong error for {field}");
  }
  let out = net_cli("https://github.com/fork/r/actions/runs/17", &ci);
  assert_eq!(out.status.code(), Some(1), "accepted foreign URL");
  assert!(String::from_utf8_lossy(&out.stderr).contains("expected a run URL in the current repository"));
}

#[test]
fn hourly_shard_matcher_matches_workflow_matrix_and_rejects_mismatches() {
  let workflow: Value = pr_signal_yaml::parse(include_bytes!("../../../.github/workflows/quint-verify.yml")).unwrap();
  let hourly = &workflow["jobs"]["quint-verify-hourly"];
  let template = hourly["name"].as_str().unwrap();
  let shards: Vec<u64> =
    hourly["strategy"]["matrix"]["shard"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
  assert_eq!(shards, (1..=14).collect::<Vec<_>>(), "quint-verify-hourly matrix must cover 1..=14");

  let base =
    run_metadata(&json!({"main": true, "source": "quint", "event": "workflow_dispatch", "conclusion": "failure"}));
  for shard in &shards {
    let name = template.replace("${{ matrix.shard }}", &shard.to_string());
    let mut run = base.clone();
    run["jobs"] = json!([{"name": name, "conclusion": "failure"}]);
    assert!(reports(&run), "hourly shard job {name:?} from quint-verify.yml must be trusted");
  }

  let mut mixed = base.clone();
  mixed["jobs"] = json!([
    {"name": "Quint Verify (hourly 1/14)", "conclusion": "skipped"},
    {"name": "Quint Verify (hourly 14/14)", "conclusion": "failure"},
  ]);
  assert!(reports(&mixed), "a run with at least one non-skipped hourly shard must be trusted");

  let mut skipped_only = base.clone();
  skipped_only["jobs"] = json!([{"name": "Quint Verify (hourly 1/14)", "conclusion": "skipped"}]);
  assert!(!reports(&skipped_only), "a skipped hourly shard must not satisfy the shard predicate");

  for rejected in [
    "Quint Verify (hourly 0/14)",
    "Quint Verify (hourly 15/14)",
    "Quint Verify (hourly 1/7)",
    "Quint Verify (hourly 5/7)",
    "Quint Verify (hourly 7/7)",
    "Quint Verify (hourly 1/13)",
    "Quint Verify (hourly 1/15)",
    "Quint Verify (PR, shard 1/7)",
    "Quint Verify (Full 1/32)",
  ] {
    let mut run = base.clone();
    run["jobs"] = json!([{"name": rejected, "conclusion": "failure"}]);
    assert!(!reports(&run), "unexpected hourly shard job {rejected:?} must be rejected");
  }
}

#[test]
fn rejected_url_does_not_require_reading_metadata() {
  let mut metadata = run_metadata(&json!({
    "main": true, "source": "quint", "event": "workflow_dispatch", "conclusion": "failure"
  }));
  metadata["padding"] = json!("x".repeat(1 << 20));
  let out = net_cli("https://github.com/fork/r/actions/runs/17", &metadata);
  assert_eq!(out.status.code(), Some(1), "accepted foreign URL");
  assert!(String::from_utf8_lossy(&out.stderr).contains("expected a run URL in the current repository"));
}

/// The failed hourly shard ended at 08:28:07 UTC. The earlier skipped Quint Net
/// run at 08:16:44 could not have reported this attempt (#1349).
#[test]
fn hourly_attempt_one_survives_a_successful_rerun() {
  let url = "https://github.com/fraktor-io/fraktor-rs/actions/runs/50464159793";
  let sha = "cfa21ae141d4430f4d90261f269ddd59f3691fa5";
  let mut run = run_metadata(&json!({"main":true,"source":"quint","event":"workflow_dispatch","conclusion":"failure"}));
  run["id"] = json!(50464159793_u64);
  run["head_sha"] = json!(sha);
  run["repository"] = json!({"full_name":"fraktor-io/fraktor-rs"});
  run["head_repository"] = run["repository"].clone();
  let first = net_cli_for("fraktor-io/fraktor-rs", url, &run);
  assert_eq!(first.status.code(), Some(0));
  assert_eq!(first.stdout, format!("report=true\nsha={sha}\n").as_bytes());
  run["run_attempt"] = json!(2);
  run["conclusion"] = json!("success");
  let later = net_cli_for("fraktor-io/fraktor-rs", url, &run);
  assert_eq!(later.status.code(), Some(1), "a later attempt replaced the failed first attempt");
  assert!(String::from_utf8_lossy(&later.stderr).contains("completed first attempt"));
}

#[cfg(unix)]
fn watch_retry(phase: &Value, mutant: &str) -> Result<(), &'static str> {
  let workflow: Value = pr_signal_yaml::parse(include_bytes!("../../../.github/workflows/quint-net.yml")).unwrap();
  let guard = workflow["jobs"]["watch"]["if"].as_str().unwrap();
  let guard = match mutant {
    | "retry_actor" => guard.replace("github.actor", "github.triggering_actor"),
    | "open_dispatch" => guard.replace("github.actor == 'github-actions[bot]'", "true"),
    | _ => guard.to_owned(),
  };
  let allows = |actor: &str| {
    guard.trim_start_matches("${{ ").trim_end_matches(" }}").split("&&").all(|term| match term.trim() {
      | "github.event_name == 'workflow_dispatch'" | "github.ref == 'refs/heads/main'" | "true" => true,
      | "github.actor == 'github-actions[bot]'" => actor == "bot",
      | "github.triggering_actor == 'github-actions[bot]'" => phase["trigger"] == "bot",
      | other => panic!("unexpected watch condition {other}"),
    })
  };
  if !allows(phase["actor"].as_str().unwrap()) {
    return Err("skipped watch retry");
  }
  if allows("human") {
    return Err("human dispatch");
  }
  Ok(())
}

#[cfg(unix)]
const GH_ECHO: &str = "#!/bin/sh\nprintf '%s\\n' \"$*\"\n";

#[cfg(unix)]
const GH_FAILS: &str = "#!/bin/sh\nexit 1\n";

#[cfg(unix)]
const GH_CAT: &str = "#!/bin/sh\nexec /bin/cat \"$@\"\n";

#[cfg(unix)]
fn install_gh(dir: &Path, script: &str) {
  // Create the script in a child process so this test process never holds a
  // writable descriptor that another test thread's fork can inherit before we
  // execute the stub (ETXTBSY).
  let gh = dir.join("gh");
  let status = Command::new("/bin/sh")
    .args(["-c", "printf '%s' \"$1\" > \"$2\" && chmod 755 \"$2\""])
    .arg("sh")
    .arg(script)
    .arg(&gh)
    .status()
    .unwrap();
  assert!(status.success(), "failed to install gh stub at {}", gh.display());
}

#[cfg(unix)]
#[test]
fn handoff_stub_is_self_contained() {
  let dir = tempfile::tempdir().unwrap();
  install_gh(dir.path(), GH_ECHO);
  let gh = dir.path().join("gh");
  assert!(
    fs::symlink_metadata(&gh).unwrap().file_type().is_file(),
    "the gh stub must be an executable script, not a link to a host utility"
  );
  let out = Command::new(&gh)
    .env_clear()
    .env("PATH", dir.path())
    .args(["workflow", "run", "quint-net.yml", "--ref", "main", "-f", &format!("run_url={URL}")])
    .output()
    .unwrap();
  assert!(out.status.success(), "gh stub failed: {}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(out.stdout, format!("workflow run quint-net.yml --ref main -f run_url={URL}\n").as_bytes());
  install_gh(dir.path(), GH_FAILS);
  let failed = Command::new(&gh).env_clear().output().unwrap();
  assert_eq!(failed.status.code(), Some(1), "the failing gh stub must exit with status 1");
}

#[cfg(unix)]
fn heavy_dispatch_workflow() -> Value {
  pr_signal_yaml::parse(include_bytes!("../../../.github/workflows/heavy-dispatch.yml")).unwrap()
}

#[cfg(unix)]
fn retry_delivery(states: &[Value], workflow: &Value, mutant: &str) -> Result<(), &'static str> {
  let jobs = &workflow["jobs"];
  let phases = states.iter().map(|s| &s["delivery"]).take(7).collect::<Vec<_>>();
  let dir = tempfile::tempdir().unwrap();
  let gh = dir.path().join("gh");
  for kind in ["quint", "ci"] {
    let notify = &jobs[format!("notify-{kind}")];
    let steps = notify["steps"].as_array().ok_or("missing notification")?;
    if notify["needs"] != "dispatch" || steps.len() != 1 {
      return Err("missing notification");
    }
    let step = &steps[0];
    if step["env"]["RUN_URL"] != format!("${{{{ needs.dispatch.outputs.{kind} }}}}")
      || jobs["dispatch"]["outputs"][kind] != format!("${{{{ steps.{kind}.outputs.{kind} }}}}")
    {
      return Err("wrong output");
    }
    let mut launches = 0;
    for phase in &phases {
      match phase["phase"].as_str().unwrap() {
        | "launch" => launches += 1,
        | "handoffFailed" | "retry" => {
          let retry = phase["phase"] == "retry";
          let url = if retry && mutant == "replace" { "https://github.com/o/r/actions/runs/18" } else { URL };
          install_gh(dir.path(), if retry { GH_ECHO } else { GH_FAILS });
          let out = Command::new("/bin/bash")
            .env_clear()
            .env("PATH", dir.path())
            .env("RUN_URL", url)
            .args(["-ec", step["run"].as_str().unwrap()])
            .output()
            .unwrap();
          fs::remove_file(&gh).unwrap();
          if out.status.success() != retry {
            return Err("retry status");
          }
          let expected = format!("workflow run quint-net.yml --ref main -f run_url={URL}\n");
          if retry && out.stdout != expected.as_bytes() {
            if String::from_utf8_lossy(&out.stdout).lines().count() > 1 {
              return Err("launch count");
            }
            return Err("original URL");
          }
        },
        | "watchFailed" | "humanRetry" | "poll" | "reported" => {},
        | other => panic!("unexpected handoff phase {other}"),
      }
      if phase["launches"]["#bigint"].as_str().and_then(|n| n.parse::<u32>().ok()) != Some(launches)
        || phase["url"] != "17"
      {
        return Err("launch count");
      }
    }
  }
  let run = dir.path().join("repos/o/r/actions/runs/17");
  fs::create_dir_all(run.join("attempts")).unwrap();
  fs::write(dir.path().join("api"), "").unwrap();
  let watch = || {
    cli()
      .current_dir(dir.path())
      .env("PATH", dir.path())
      .env("GITHUB_REPOSITORY", "o/r")
      .args(["quint-net", "watch", URL])
      .output()
      .unwrap()
  };
  install_gh(dir.path(), GH_FAILS);
  let failed = watch();
  fs::remove_file(&gh).unwrap();
  if phases[3]["phase"] != "watchFailed"
    || failed.status.code() != Some(1)
    || !String::from_utf8_lossy(&failed.stderr).contains("cannot read repos/o/r/actions/runs/17/attempts/1")
  {
    return Err("initial watch failure");
  }
  watch_retry(phases[4], mutant)?;
  install_gh(dir.path(), GH_CAT);
  let poll = phases[5];
  let first = run_metadata(&json!({"source":"ci","main":true,"event":"workflow_dispatch","conclusion":poll["first"]}));
  let mut latest = first.clone();
  latest["run_attempt"] = json!(2);
  latest["status"] = poll["latest"].clone();
  latest["conclusion"] = Value::Null;
  fs::write(run.join("attempts/1"), if mutant == "latest" { latest } else { first }.to_string()).unwrap();
  let out = watch();
  if !out.status.success()
    || out.stdout != format!("id=17\nreport=true\nsha={}\n", "a".repeat(40)).as_bytes()
    || phases[6]["receipts"]["#bigint"] != "1"
    || phases[6]["callback"] != false
  {
    return Err("attempt one report");
  }
  Ok(())
}

fn replay(mutation: Option<(usize, &str)>) -> Result<(), usize> {
  let states: Vec<Value> = serde_json::from_str(include_str!("merge_group_gate.json")).unwrap();
  assert_eq!(states.len(), 20);
  for (i, (expected, s)) in states.iter().zip(SCENARIOS.iter().chain(std::iter::repeat(&SCENARIOS[9]))).enumerate() {
    assert_eq!(expected["event"], s.0, "event at step {i}");
    let ev = match mutation {
      | Some((idx, "force_pr_event")) if idx == i => "pull_request",
      | Some((idx, "force_mg_event")) if idx == i => "merge_group",
      | _ => s.0,
    };
    let qran = if matches!(mutation, Some((idx, "skip_pr_quint")) if idx == i) { "false" } else { s.10 };
    let vpr = if matches!(mutation, Some((idx, "skip_pr_verify")) if idx == i) { "skipped" } else { s.15 };
    let fg = if matches!(mutation, Some((idx, "fail_fast_gates")) if idx == i) { "failure" } else { s.7 };
    let mg_pre = if matches!(mutation, Some((idx, "skip_mg_preflight")) if idx == i) { "skipped" } else { s.19 };
    let mg_tst = if matches!(mutation, Some((idx, "skip_mg_tests")) if idx == i) { "skipped" } else { s.20 };
    let sh2 = if matches!(mutation, Some((idx, "skip_shard2")) if idx == i) { "skipped" } else { s.22 };
    let net_event = if mutation == Some((i, "drop_dispatch")) { "push_main" } else { ev };
    let mut metadata = run_metadata(expected);
    if mutation == Some((i, "lose_failure")) {
      metadata["conclusion"] = json!("success");
    }
    if mutation == Some((i, "ignore_branch")) {
      metadata["head_branch"] = json!("main");
    }
    if mutation == Some((i, "stale_shard_total")) {
      metadata["jobs"] = json!([{"name": "Quint Verify (hourly 5/7)", "conclusion": "failure"}]);
    }
    if mutation == Some((i, "out_of_range_shard")) {
      metadata["jobs"] = json!([{"name": "Quint Verify (hourly 15/14)", "conclusion": "failure"}]);
    }
    let ok = reports(&metadata) == expected["report"]
      && run_cli(&["merge-group-gate", "ci-quint", ev, s.1, s.2, s.3])
        == expected["ci_quint_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "quint-verify", ev, s.4, s.2])
        == expected["qv_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "quint-schedule", ev])
        == expected["schedule_full"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "stage2-runs", ev, s.1, mg_pre])
        == expected["stage2_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "shards-complete", s.21, sh2, s.23])
        == expected["shards_complete"].as_bool().unwrap().to_string()
      && run_cli(&[
        "merge-group-gate", "fraktor-gate", ev, s.1, s.2, s.5, s.6, fg, s.8, s.9, qran, s.11, mg_pre, mg_tst,
      ]) == expected["fraktor_gate"].as_str().unwrap()
      && run_cli(&["merge-group-gate", "quint-gate", ev, s.2, s.12, s.13, s.14, vpr, s.16])
        == expected["quint_gate"].as_str().unwrap()
      && run_cli(&["merge-group-gate", "lean-gate", ev, s.2, s.12, s.17, s.18])
        == expected["lean_gate"].as_str().unwrap()
      && run_cli(&["merge-group-gate", "downstream", "quint_result_record", ev])
        == expected["downstream_record"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "downstream", "quint_net", net_event])
        == expected["downstream_net"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "downstream", "pr_readiness", ev])
        == expected["downstream_readiness"].as_bool().unwrap().to_string();
    if !ok {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn merge_group_gate_replays() {
  #[cfg(unix)]
  assert_eq!(
    retry_delivery(
      &serde_json::from_str::<Vec<Value>>(include_str!("merge_group_gate.json")).unwrap(),
      &heavy_dispatch_workflow(),
      "",
    ),
    Ok(())
  );
  assert_eq!(replay(None), Ok(()));
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", repo_root().to_str().unwrap()]), "ok");
}

#[test]
fn rejects_merge_group_gate_mutants() {
  #[cfg(unix)]
  {
    let states: Vec<Value> = serde_json::from_str(include_str!("merge_group_gate.json")).unwrap();
    let workflow = heavy_dispatch_workflow();
    let mut dropped = workflow.clone();
    dropped["jobs"].as_object_mut().unwrap().remove("notify-quint");
    assert_eq!(
      retry_delivery(&states, &dropped, ""),
      Err("missing notification"),
      "dropping notify-quint must fail on the missing notification job"
    );
    let mut relaunched = workflow.clone();
    let run = format!(
      "{}\ngh workflow run ci.yml --ref main -f hourly=true",
      relaunched["jobs"]["notify-quint"]["steps"][0]["run"].as_str().unwrap()
    );
    relaunched["jobs"]["notify-quint"]["steps"][0]["run"] = json!(run);
    assert_eq!(
      retry_delivery(&states, &relaunched, ""),
      Err("launch count"),
      "relaunching from the notify step must fail on the extra launch"
    );
    for (mutant, reason) in [
      ("replace", "original URL"),
      ("latest", "attempt one report"),
      ("retry_actor", "skipped watch retry"),
      ("open_dispatch", "human dispatch"),
    ] {
      assert_eq!(retry_delivery(&states, &workflow, mutant), Err(reason), "wrong divergence for {mutant}");
    }
  }
  for (index, mutant) in [
    (0, "force_pr_event"),
    (0, "fail_fast_gates"),
    (0, "skip_mg_preflight"),
    (0, "skip_mg_tests"),
    (4, "skip_pr_quint"),
    (4, "skip_pr_verify"),
    (4, "skip_shard2"),
    (5, "force_mg_event"),
    (7, "force_mg_event"),
    (8, "force_mg_event"),
    (9, "drop_dispatch"),
    (9, "lose_failure"),
    (9, "stale_shard_total"),
    (9, "out_of_range_shard"),
    (13, "ignore_branch"),
  ] {
    assert_eq!(replay(Some((index, mutant))), Err(index), "mutant ({index}, {mutant}) must fail");
  }
  let dir = env::temp_dir().join(format!("mg-gate-audit-{}", id()));
  let wf = dir.join(".github/workflows");
  fs::create_dir_all(&wf).unwrap();
  for name in [
    "ci.yml",
    "main-pr-ci.yml",
    "quint-verify.yml",
    "lean-verify.yml",
    "quint-result-record.yml",
    "quint-net.yml",
    "pr-readiness.yml",
  ] {
    fs::copy(repo_root().join(".github/workflows").join(name), wf.join(name)).unwrap();
  }
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", dir.to_str().unwrap()]), "ok");
  let main_pr = wf.join("main-pr-ci.yml");
  let orig = fs::read_to_string(&main_pr).unwrap();
  fs::write(&main_pr, orig.replace("if [[ \"$QUINT_RAN\" != true ]]; then", "if false; then")).unwrap();
  let audit = cli().args(["merge-group-gate", "audit-workflows", dir.to_str().unwrap()]).output().unwrap();
  assert_eq!(
    (audit.status.code(), String::from_utf8_lossy(&audit.stderr).lines().next()),
    (Some(1), Some("workflow contract mismatch (main-pr-ci.yml): missing `if [[ \"$QUINT_RAN\" != true ]]; then`")),
    "the audit must reject the mutant for the removed QUINT_RAN guard"
  );
  fs::remove_dir_all(&dir).unwrap();
}

/// Runs the real Quint Verify Gate script with no tool on `PATH`, both Quint Verify jobs skipped
/// and no Full spec needed, and returns its exit status and first stderr line.
fn quint_gate_run(event: &str, draft: &str, attempt: &str) -> (Option<i32>, Option<String>) {
  let quint = extract_gate_script("quint-verify.yml", "Require Quint Verify success");
  let empty = tempfile::tempdir().unwrap();
  let out = Command::new("/bin/bash")
    .args(["-e", "-c", &quint])
    .env("PATH", empty.path())
    .env("GITHUB_STEP_SUMMARY", "")
    .env("EVENT", event)
    .env("DRAFT", draft)
    .env("ATTEMPT", attempt)
    .env("CHANGES_RESULT", "success")
    .env("SHOULD_RUN", "true")
    .env("PR_SHARDS", "[1]")
    .env("FULL_COUNT", "0")
    .env("VERIFY_RESULT", "skipped")
    .env("FULL_RESULT", "skipped")
    .output()
    .unwrap();
  (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next().map(str::to_owned))
}

/// Only a pull_request has a Draft, so a stray `DRAFT=true` must neither send a merge group to the
/// Draft replay check nor let another event pass with Quint Verify skipped (#1889).
#[test]
fn quint_gate_script_takes_the_draft_branch_only_on_a_pull_request() {
  let workflow = fs::read_to_string(repo_root().join(".github/workflows/quint-verify.yml")).unwrap();
  let step = workflow.split_once("- name: Require Quint Verify success").unwrap().1.split_once("run: |").unwrap().0;
  assert!(
    step.contains("EVENT: ${{ github.event_name }}"),
    "the Quint Verify Gate step must pass the event to its script"
  );
  let gate = |event: &str, draft: &str| {
    run_cli(&["merge-group-gate", "quint-gate", event, draft, "success", "true", "false", "skipped", "skipped"])
  };
  assert_eq!(gate("merge_group", "true"), "pass");
  assert_eq!(
    quint_gate_run("merge_group", "true", "2"),
    (Some(0), None),
    "the real Quint gate ran the Draft replay check in a merge group"
  );
  for (event, domain) in [("schedule", "schedule"), ("workflow_dispatch", "workflow_dispatch"), ("push", "push_main")] {
    for draft in ["true", "false"] {
      assert_eq!(gate(domain, draft), "fail");
      assert_eq!(
        quint_gate_run(event, draft, "1"),
        (Some(1), Some(format!("Unexpected event for Quint Verify Gate: {event}"))),
        "{event}, DRAFT={draft}: the real Quint gate passed an event quint_verify_gate fails"
      );
    }
  }
  assert_eq!(gate("pull_request", "true"), "pass");
  assert_eq!(
    quint_gate_run("pull_request", "true", "1"),
    (Some(0), None),
    "a Draft pull request must still pass with Quint Verify skipped"
  );
}

fn extract_gate_script(workflow_file: &str, step_name: &str) -> String {
  let content = fs::read_to_string(repo_root().join(".github/workflows").join(workflow_file)).unwrap();
  let after_run = content.split_once(&format!("- name: {step_name}")).unwrap().1.split_once("run: |\n").unwrap().1;
  after_run
    .lines()
    .take_while(|l| l.is_empty() || l.starts_with("          "))
    .map(|l| l.strip_prefix("          ").unwrap_or(""))
    .collect::<Vec<_>>()
    .join("\n")
}

fn bash_gate_ok(script: &str, envs: &[(&str, &str)]) -> bool {
  let mut cmd = Command::new("bash");
  cmd.args(["-e", "-c", script]).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in envs {
    cmd.env(k, v);
  }
  cmd.output().unwrap().status.success()
}

/// The exit status and first stderr line of a real gate script run.
type GateRun = (Option<i32>, Option<String>);

/// Runs the real Lean Verify Gate script with no tool on `PATH` and the given env.
fn lean_gate_exec(envs: &[(&str, &str)]) -> GateRun {
  let lean = extract_gate_script("lean-verify.yml", "Require Lean Verify success");
  let empty = tempfile::tempdir().unwrap();
  let mut cmd = Command::new("/bin/bash");
  cmd.args(["-e", "-c", &lean]).env("PATH", empty.path()).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in envs {
    cmd.env(k, v);
  }
  let out = cmd.output().unwrap();
  (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next().map(str::to_owned))
}

/// Runs the real Lean Verify Gate script with change detection passed.
fn lean_gate_run(event: &str, draft: &str, attempt: &str, should_run: &str, verify: &str) -> GateRun {
  lean_gate_exec(&[
    ("EVENT", event),
    ("DRAFT", draft),
    ("ATTEMPT", attempt),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", should_run),
    ("VERIFY_RESULT", verify),
  ])
}

/// A pull_request and a merge group pass on the same terms (#576): outside a Draft, the real Lean
/// Verify Gate requires change detection, a valid should_run, and the proofs when they should run.
#[test]
fn lean_gate_script_requires_the_proofs_on_a_pull_request_and_a_merge_group() {
  let pass = (Some(0), None);
  let fail = |line: &str| (Some(1), Some(line.to_owned()));
  for event in ["pull_request", "merge_group"] {
    let run = |changes: &str, should_run: &str, verify: &str| {
      lean_gate_exec(&[
        ("EVENT", event),
        ("DRAFT", "false"),
        ("ATTEMPT", "1"),
        ("CHANGES_RESULT", changes),
        ("SHOULD_RUN", should_run),
        ("VERIFY_RESULT", verify),
      ])
    };
    let cases: [(&str, &str, &str, GateRun); 9] = [
      ("success", "false", "skipped", pass.clone()),
      ("success", "true", "success", pass.clone()),
      ("success", "true", "failure", fail("Lean proofs required but returned failure")),
      ("success", "true", "cancelled", fail("Lean proofs required but returned cancelled")),
      ("success", "true", "skipped", fail("Lean proofs required but returned skipped")),
      ("success", "true", "", fail("Lean proofs required but returned <missing>")),
      ("success", "false", "failure", fail("Lean proofs returned failure")),
      ("failure", "false", "skipped", fail("Lean change detection returned failure")),
      ("success", "", "skipped", fail("Lean change detection returned unexpected should_run=<missing>")),
    ];
    for (changes, should_run, verify, expected) in cases {
      let label = format!("{event}: changes={changes} should_run={should_run:?} verify={verify:?}");
      assert_eq!(run(changes, should_run, verify), expected, "{label}");
      if !should_run.is_empty() && !verify.is_empty() {
        let domain = run_cli(&["merge-group-gate", "lean-gate", event, "false", changes, should_run, verify]);
        let script = if expected.0 == Some(0) { "pass" } else { "fail" };
        assert_eq!(domain, script, "{label}: lean_verify_gate disagrees with the real script");
      }
    }
  }
}

/// Only a pull_request has a Draft, so a stray `DRAFT=true` must not let the real Lean
/// Verify Gate pass a merge group whose proofs were skipped (#1880).
#[test]
fn lean_gate_script_takes_the_draft_branch_only_on_a_pull_request() {
  let workflow = fs::read_to_string(repo_root().join(".github/workflows/lean-verify.yml")).unwrap();
  let step = workflow.split_once("- name: Require Lean Verify success").unwrap().1.split_once("run: |").unwrap().0;
  assert!(
    step.contains("EVENT: ${{ github.event_name }}"),
    "the Lean Verify Gate step must pass the event to its script"
  );
  assert_eq!(run_cli(&["merge-group-gate", "lean-gate", "merge_group", "true", "success", "true", "skipped"]), "fail");
  for attempt in ["1", "2"] {
    assert_eq!(
      lean_gate_run("merge_group", "true", attempt, "true", "skipped"),
      (Some(1), Some("Lean proofs required but returned skipped".to_owned())),
      "attempt {attempt}: the real Lean gate took the Draft branch in a merge group"
    );
  }
  for (event, domain) in [("schedule", "schedule"), ("workflow_dispatch", "workflow_dispatch"), ("push", "push_main")] {
    for draft in ["true", "false"] {
      assert_eq!(run_cli(&["merge-group-gate", "lean-gate", domain, draft, "success", "false", "skipped"]), "fail");
      assert_eq!(
        lean_gate_run(event, draft, "1", "false", "skipped"),
        (Some(1), Some(format!("Unexpected event for Lean Verify Gate: {event}"))),
        "{event}, DRAFT={draft}: the real Lean gate passed an event lean_verify_gate fails"
      );
    }
  }
  assert_eq!(run_cli(&["merge-group-gate", "lean-gate", "pull_request", "true", "success", "true", "skipped"]), "pass");
  assert_eq!(
    lean_gate_run("pull_request", "true", "1", "true", "skipped"),
    (Some(0), None),
    "a Draft pull request must still pass with the Lean proofs skipped"
  );
}

#[test]
fn real_workflow_gate_scripts_match_domain() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let quint = extract_gate_script("quint-verify.yml", "Require Quint Verify success");
  let lean = extract_gate_script("lean-verify.yml", "Require Lean Verify success");

  // 1. merge_group happy path: Stage 1 (fast-gates + preflight) + Stage 2 (merge-group-tests) pass, Quint skipped.
  assert!(bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "skipped"),
    ("FAST_GATES_RESULT", "success"),
    ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
    ("MERGE_GROUP_TESTS_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "false"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
  assert!(bash_gate_ok(&quint, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
    ("FULL_COUNT", "1"),
    ("VERIFY_RESULT", "skipped"),
    ("FULL_RESULT", "skipped"),
  ],));
  assert!(bash_gate_ok(&lean, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("VERIFY_RESULT", "success")
  ],));

  // 2. Negative control: pull_request ready with skipped Quint MUST fail closed.
  assert!(!bash_gate_ok(&fraktor, &[
    ("EVENT", "pull_request"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "success"),
    ("FAST_GATES_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "true"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
  assert!(!bash_gate_ok(&quint, &[
    ("EVENT", "pull_request"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
    ("FULL_COUNT", "1"),
    ("VERIFY_RESULT", "skipped"),
    ("FULL_RESULT", "skipped"),
  ],));

  // 3. Negative control: merge_group with non-skipped Quint Verify MUST fail closed.
  assert!(!bash_gate_ok(&quint, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
    ("FULL_COUNT", "1"),
    ("VERIFY_RESULT", "failure"),
    ("FULL_RESULT", "skipped"),
  ],));

  // 4. Negative control (#2151): merge_group where merge-group-tests succeeded in parallel
  // with fast-gates, but fast-gates failed, MUST still fail Fraktor CI Gate closed.
  assert!(!bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "failure"),
    ("CHECK_RESULT", "skipped"),
    ("FAST_GATES_RESULT", "failure"),
    ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
    ("MERGE_GROUP_TESTS_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "false"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
  assert!(!bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "skipped"),
    ("FAST_GATES_RESULT", "failure"),
    ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
    ("MERGE_GROUP_TESTS_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "false"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
}

/// A merge group has no Draft, so a stray `DRAFT=true` must not let the real
/// gate skip the core checks that `fraktor_ci_gate` requires (#1803).
#[test]
fn merge_group_gate_script_ignores_draft() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let empty = tempfile::tempdir().unwrap();
  assert_eq!(
    run_cli(&[
      "merge-group-gate",
      "fraktor-gate",
      "merge_group",
      "false",
      "true",
      "success",
      "skipped",
      "success",
      "skipped",
      "false",
      "false",
      "false",
      "skipped",
      "skipped",
    ]),
    "fail",
    "fraktor_ci_gate must fail a merge group whose Stage 1/2 jobs were skipped, Draft or not"
  );
  for attempt in ["1", "2"] {
    let out = Command::new("/bin/bash")
      .args(["-e", "-c", &fraktor])
      .env("PATH", empty.path())
      .env("GITHUB_STEP_SUMMARY", "")
      .env("EVENT", "merge_group")
      .env("DRAFT", "true")
      .env("ATTEMPT", attempt)
      .env("DOCS_ONLY", "false")
      .env("CI_RESULT", "success")
      .env("CHECK_RESULT", "skipped")
      .env("FAST_GATES_RESULT", "success")
      .env("MERGE_GROUP_PREFLIGHT_RESULT", "skipped")
      .env("MERGE_GROUP_TESTS_RESULT", "skipped")
      .env("DOCS_CHECK_RESULT", "skipped")
      .env("FULL_CHECK", "false")
      .env("QUINT_SPECS", "")
      .env("QUINT_RAN", "")
      .output()
      .unwrap();
    assert_eq!(
      (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next()),
      (
        Some(1),
        Some(
          "Required merge_group CI returned workflow=success, fast-gates=success, merge-group-preflight=skipped, merge-group-tests=skipped"
        )
      ),
      "attempt {attempt}: the real gate took the Draft branch in a merge group; stdout={}",
      String::from_utf8_lossy(&out.stdout)
    );
  }
}
