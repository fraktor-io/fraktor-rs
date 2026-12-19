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
// lean_should_run, lean_verify)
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
);

const SCENARIOS: [Row; 10] = [
  (
    "merge_group",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "false",
    "false",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "success",
  ),
  (
    "merge_group",
    "true",
    "false",
    "false",
    "false",
    "success",
    "skipped",
    "skipped",
    "success",
    "false",
    "false",
    "false",
    "success",
    "false",
    "false",
    "skipped",
    "skipped",
    "false",
    "skipped",
  ),
  (
    "merge_group",
    "false",
    "false",
    "false",
    "true",
    "success",
    "skipped",
    "success",
    "skipped",
    "false",
    "false",
    "false",
    "success",
    "true",
    "false",
    "skipped",
    "skipped",
    "false",
    "skipped",
  ),
  (
    "merge_group",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "false",
    "false",
    "success",
    "true",
    "true",
    "failure",
    "skipped",
    "false",
    "skipped",
  ),
  (
    "pull_request",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "true",
    "true",
    "success",
    "true",
    "true",
    "success",
    "success",
    "true",
    "success",
  ),
  (
    "pull_request",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "false",
    "false",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "skipped",
  ),
  (
    "pull_request",
    "false",
    "true",
    "false",
    "true",
    "success",
    "skipped",
    "success",
    "skipped",
    "false",
    "false",
    "false",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "skipped",
  ),
  (
    "push_main",
    "false",
    "false",
    "false",
    "true",
    "success",
    "success",
    "success",
    "skipped",
    "true",
    "true",
    "true",
    "success",
    "true",
    "true",
    "skipped",
    "skipped",
    "true",
    "success",
  ),
  (
    "schedule", "false", "false", "false", "true", "skipped", "skipped", "skipped", "skipped", "false", "false",
    "false", "skipped", "false", "false", "skipped", "skipped", "false", "skipped",
  ),
  (
    "workflow_dispatch",
    "false",
    "false",
    "true",
    "false",
    "success",
    "skipped",
    "skipped",
    "skipped",
    "false",
    "true",
    "true",
    "skipped",
    "false",
    "false",
    "skipped",
    "skipped",
    "false",
    "skipped",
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
    "jobs": [{"name": "Quint Verify (hourly 5/7)", "conclusion": "failure"}]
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
fn retry_delivery(states: &[Value], mutant: &str) -> Result<(), &'static str> {
  let workflow: Value = pr_signal_yaml::parse(include_bytes!("../../../.github/workflows/heavy-dispatch.yml")).unwrap();
  let jobs = &workflow["jobs"];
  let phases = states.iter().map(|s| &s["delivery"]).take(7).collect::<Vec<_>>();
  let dir = tempfile::tempdir().unwrap();
  let gh = dir.path().join("gh");
  for kind in ["quint", "ci"] {
    let notify = &jobs[format!("notify-{kind}")];
    let steps = notify["steps"].as_array().ok_or("missing notification")?;
    if notify["needs"] != "dispatch" || steps.len() != 1 || mutant == "drop" {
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
          if retry && out.stdout != format!("workflow run quint-net.yml --ref main -f run_url={URL}\n").as_bytes() {
            return Err("original URL");
          }
          if retry && mutant == "relaunch" {
            launches += 1;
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
  let gate = match mutation {
    | Some((_, "quint_ran_in_merge_group")) => GATE_BEFORE_2704.to_string(),
    | _ => extract_gate_script("main-pr-ci.yml", "Require CI success"),
  };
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
    let net_event = if mutation == Some((i, "drop_dispatch")) { "push_main" } else { ev };
    let mut metadata = run_metadata(expected);
    if mutation == Some((i, "lose_failure")) {
      metadata["conclusion"] = json!("success");
    }
    if mutation == Some((i, "ignore_branch")) {
      metadata["head_branch"] = json!("main");
    }
    let ok = reports(&metadata) == expected["report"]
      && run_cli(&["merge-group-gate", "ci-quint", ev, s.1, s.2, s.3])
        == expected["ci_quint_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "quint-verify", ev, s.4, s.2])
        == expected["qv_runs"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "quint-schedule", ev])
        == expected["schedule_full"].as_bool().unwrap().to_string()
      && run_cli(&["merge-group-gate", "fraktor-gate", ev, s.1, s.2, s.5, s.6, s.7, s.8, s.9, qran, s.11])
        == expected["fraktor_gate"].as_str().unwrap()
      && real_fraktor_gate(&gate, ev, s, qran) == expected["fraktor_gate"].as_str().unwrap()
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
    retry_delivery(&serde_json::from_str::<Vec<Value>>(include_str!("merge_group_gate.json")).unwrap(), ""),
    Ok(())
  );
  assert_eq!(replay(None), Ok(()));
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", repo_root().to_str().unwrap()]), "ok");
}

#[test]
fn rejects_merge_group_gate_mutants() {
  #[cfg(unix)]
  for (mutant, reason) in [
    ("drop", "missing notification"),
    ("replace", "original URL"),
    ("relaunch", "launch count"),
    ("latest", "attempt one report"),
    ("retry_actor", "skipped watch retry"),
    ("open_dispatch", "human dispatch"),
  ] {
    let states: Vec<Value> = serde_json::from_str(include_str!("merge_group_gate.json")).unwrap();
    assert_eq!(retry_delivery(&states, mutant), Err(reason), "wrong divergence for {mutant}");
  }
  for (index, mutant) in [
    (0, "force_pr_event"),
    (4, "skip_pr_quint"),
    (4, "skip_pr_verify"),
    (5, "force_mg_event"),
    (7, "force_mg_event"),
    (8, "force_mg_event"),
    (9, "drop_dispatch"),
    (9, "lose_failure"),
    (13, "ignore_branch"),
  ] {
    assert_eq!(replay(Some((index, mutant))), Err(index), "mutant ({index}, {mutant}) must fail");
  }
  assert_eq!(
    replay(Some((0, "quint_ran_in_merge_group"))),
    Err(0),
    "a gate that requires quint-ran in a merge group (the gate before #2704) must diverge at step 0, a merge group \
     whose quint jobs are skipped"
  );
  for (name, gate, cases) in REPLACED_GATES {
    assert_eq!(cases_let_through(gate), *cases, "the cases {name} lets through and the real gate fails");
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

/// The verdict of the real `Require CI success` script of main-pr-ci.yml for one trace state, with
/// the env its step gives it: a merge group has no draft and no quint outputs, and a pull request
/// reports `quint-specs=false` exactly when its specs are valid.
fn real_fraktor_gate(script: &str, event: &str, s: &Row, quint_ran: &str) -> &'static str {
  let pull_request = event == "pull_request";
  let env = [
    ("EVENT", if event == "push_main" { "push" } else { event }),
    ("DRAFT", if pull_request { s.2 } else { "false" }),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", s.1),
    ("CI_RESULT", s.5),
    ("CHECK_RESULT", s.6),
    ("FAST_GATES_RESULT", s.7),
    ("DOCS_CHECK_RESULT", s.8),
    ("FULL_CHECK", s.9),
    ("QUINT_RAN", if pull_request { quint_ran } else { "" }),
    (
      "QUINT_SPECS",
      match (pull_request, s.11) {
        | (false, _) => "",
        | (true, "true") => "false",
        | (true, _) => "true",
      },
    ),
  ];
  if gate_run(script, &env).0 {
    "pass"
  } else {
    "fail"
  }
}

/// Runs a gate script under `bash -e` as its workflow step does, returning whether it passed and
/// the first line it wrote to stderr.
fn gate_run(script: &str, env: &[(&str, &str)]) -> (bool, String) {
  let mut cmd = Command::new("bash");
  cmd.args(["-e", "-c", script]).env_clear().env("PATH", env::var("PATH").unwrap()).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in env {
    cmd.env(k, v);
  }
  let out = cmd.output().unwrap();
  (out.status.success(), String::from_utf8_lossy(&out.stderr).lines().next().unwrap_or_default().to_string())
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
  gate_run(script, envs).0
}

#[test]
fn real_workflow_gate_scripts_match_domain() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let quint = extract_gate_script("quint-verify.yml", "Require Quint Verify success");
  let lean = extract_gate_script("lean-verify.yml", "Require Lean Verify success");

  // 1. merge_group happy path: Quint skipped -> all 3 real gate scripts exit 0.
  assert!(bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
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
}

/// Fraktor CI Gate before #1457, which judged only the two results.
const GATE_BEFORE_1457: &str = r#"if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  exit 1
fi"#;

/// Fraktor CI Gate of #1778, which judged the full check and the spec parts only in a merge group.
const GATE_OF_1778: &str = r#"if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  exit 1
fi
if [[ "$EVENT" == merge_group && "$FULL_CHECK" != true ]]; then
  exit 1
fi
if [[ "$EVENT" == merge_group && "$QUINT_SPECS" != unchanged && "$QUINT_SPECS" != true ]]; then
  exit 1
fi"#;

/// The pull_request check of the gate while the spec parts ran on pull requests: it took true or false.
const GATE_WITH_SPECS_ON_PRS: &str = r#"if [[ "$QUINT_SPECS" != true && "$QUINT_SPECS" != false ]]; then
  exit 1
fi"#;

/// Fraktor CI Gate before #2704, which read no output of the fast-gates job.
const GATE_BEFORE_2704: &str = r#"if [[ "$EVENT" == pull_request && "$DOCS_ONLY" == true ]]; then
  if [[ "$CI_RESULT" != success || "$DOCS_CHECK_RESULT" != success ]]; then
    printf 'Required CI for a Markdown-only change returned workflow=%s, docs-check=%s\n' \
      "${CI_RESULT:-<missing>}" "${DOCS_CHECK_RESULT:-<missing>}" >&2
    exit 1
  fi
  printf 'event=%s docs-only=true docs-check=%s\n' "$EVENT" "$DOCS_CHECK_RESULT"
  exit 0
fi
if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  printf 'Required CI returned workflow=%s, check=%s\n' \
    "${CI_RESULT:-<missing>}" "${CHECK_RESULT:-<missing>}" >&2
  exit 1
fi
printf 'event=%s full-check=%s quint-specs=%s quint-ran=%s\n' \
  "$EVENT" "${FULL_CHECK:-<missing>}" "${QUINT_SPECS:-<missing>}" "${QUINT_RAN:-<missing>}"
if [[ "$QUINT_RAN" != true ]]; then
  printf 'The quint job must run through its last step: event=%s quint-ran=%s\n' \
    "$EVENT" "${QUINT_RAN:-<missing>}" >&2
  exit 1
fi
if [[ "$FULL_CHECK" != true ]]; then
  printf 'Both pull_request and merge_group runs must run the full check: event=%s full-check=%s\n' \
    "$EVENT" "${FULL_CHECK:-<missing>}" >&2
  exit 1
fi
if [[ "$EVENT" == merge_group && "$QUINT_SPECS" == unchanged ]]; then
  reason='The merge group changes no Quint input, so quint (specs) and (fixtures) did not run; the push to main runs them.'
  printf '::notice::%s\n' "$reason"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then printf '%s\n' "$reason" >> "$GITHUB_STEP_SUMMARY"; fi
elif [[ "$EVENT" == merge_group && "$QUINT_SPECS" != true ]]; then
  printf 'A merge group run must run quint specs and fixtures (or report unchanged): quint-specs=%s\n' \
    "${QUINT_SPECS:-<missing>}" >&2
  exit 1
elif [[ "$EVENT" == pull_request && "$QUINT_SPECS" != true && "$QUINT_SPECS" != false ]]; then
  printf 'A pull_request run must run quint-parts (true or false): quint-specs=%s\n' \
    "${QUINT_SPECS:-<missing>}" >&2
  exit 1
fi"#;

/// Each gate the real one replaced, with every case of GATE_CASES it passes that the real gate fails.
const REPLACED_GATES: &[(&str, &str, &[&str])] = &[
  (
    "GATE_BEFORE_1457",
    GATE_BEFORE_1457,
    &[
      "pr with the spec parts",
      "pr with skipped quint-parts",
      "pr with quint-specs skipped",
      "pr with quint-specs unchanged",
      "pr whose quint job stopped early",
      "pr without the full check",
      "pr with a missing full check",
      "mg without the full check",
      "mg with a missing full check",
      "mg with unchanged specs without the full check",
      "mg without the spec parts or the full check",
      "mg without quint-specs or the full check",
      "pr with failed fast gates",
      "pr with cancelled fast gates",
      "pr with skipped fast gates",
      "pr with missing fast gates",
      "mg with failed fast gates",
      "mg with cancelled fast gates",
      "mg with skipped fast gates",
      "mg with missing fast gates",
      "mg with unchanged specs and failed fast gates",
      "mg with unchanged specs and cancelled fast gates",
      "mg with unchanged specs and missing fast gates",
      "mg with unchanged specs and skipped fast gates",
    ],
  ),
  (
    "GATE_OF_1778",
    GATE_OF_1778,
    &[
      "pr with the spec parts",
      "pr with skipped quint-parts",
      "pr with quint-specs skipped",
      "pr with quint-specs unchanged",
      "pr whose quint job stopped early",
      "pr without the full check",
      "pr with a missing full check",
      "pr with failed fast gates",
      "pr with cancelled fast gates",
      "pr with skipped fast gates",
      "pr with missing fast gates",
      "mg with failed fast gates",
      "mg with cancelled fast gates",
      "mg with skipped fast gates",
      "mg with missing fast gates",
      "mg with unchanged specs and failed fast gates",
      "mg with unchanged specs and cancelled fast gates",
      "mg with unchanged specs and missing fast gates",
      "mg with unchanged specs and skipped fast gates",
    ],
  ),
  (
    "GATE_WITH_SPECS_ON_PRS",
    GATE_WITH_SPECS_ON_PRS,
    &[
      "pr with the spec parts",
      "pr whose quint job stopped early",
      "pr without the full check",
      "pr with a missing full check",
      "mg without the full check",
      "mg with a missing full check",
      "mg without the spec parts or the full check",
      "pr with a failed check",
      "pr with a failed run",
      "pr with a failed run and a skipped check",
      "mg with a failed spec part",
      "mg with a failed check",
      "mg with a failed run and a skipped check",
      "pr with failed fast gates",
      "pr with cancelled fast gates",
      "pr with skipped fast gates",
      "pr with missing fast gates",
      "mg with failed fast gates",
      "mg with cancelled fast gates",
      "mg with skipped fast gates",
      "mg with missing fast gates",
    ],
  ),
  (
    "GATE_BEFORE_2704",
    GATE_BEFORE_2704,
    &[
      "pr with the spec parts",
      "pr with failed fast gates",
      "pr with cancelled fast gates",
      "pr with skipped fast gates",
      "pr with missing fast gates",
      "mg with failed fast gates",
      "mg with cancelled fast gates",
      "mg with skipped fast gates",
      "mg with missing fast gates",
      "mg with unchanged specs and failed fast gates",
      "mg with unchanged specs and cancelled fast gates",
      "mg with unchanged specs and missing fast gates",
      "mg with unchanged specs and skipped fast gates",
    ],
  ),
];

/// One run the gate judges: its name, its event, the env that differs from a passing run of that
/// event, and the first stderr line of the real gate, empty when it passes.
type GateCase = (&'static str, &'static str, &'static [(&'static str, &'static str)], &'static str);

const GATE_CASES: &[GateCase] = &[
  ("pr with only the mbt part", "pull_request", &[], ""),
  ("mg with the spec parts", "merge_group", &[], ""),
  ("mg with unchanged specs", "merge_group", &[("QUINT_SPECS", "unchanged")], ""),
  (
    "docs-only pr without the fast-gates job",
    "pull_request",
    &[
      ("DOCS_ONLY", "true"),
      ("DOCS_CHECK_RESULT", "success"),
      ("FAST_GATES_RESULT", ""),
      ("CHECK_RESULT", ""),
      ("FULL_CHECK", ""),
      ("QUINT_SPECS", ""),
      ("QUINT_RAN", ""),
    ],
    "",
  ),
  (
    "pr with the spec parts",
    "pull_request",
    &[("QUINT_SPECS", "true")],
    "A pull_request run must run quint-parts with only the mbt part (false): quint-specs=true",
  ),
  (
    "pr with skipped quint-parts",
    "pull_request",
    &[("QUINT_SPECS", "")],
    "A pull_request run must run quint-parts with only the mbt part (false): quint-specs=<missing>",
  ),
  (
    "pr with quint-specs skipped",
    "pull_request",
    &[("QUINT_SPECS", "skipped")],
    "A pull_request run must run quint-parts with only the mbt part (false): quint-specs=skipped",
  ),
  (
    "pr with quint-specs unchanged",
    "pull_request",
    &[("QUINT_SPECS", "unchanged")],
    "A pull_request run must run quint-parts with only the mbt part (false): quint-specs=unchanged",
  ),
  (
    "pr whose quint job stopped early",
    "pull_request",
    &[("QUINT_RAN", "")],
    "The quint job must run through its last step: event=pull_request quint-ran=<missing>",
  ),
  (
    "pr without the full check",
    "pull_request",
    &[("FULL_CHECK", "false")],
    "The run must run the full check: event=pull_request full-check=false",
  ),
  (
    "pr with a missing full check",
    "pull_request",
    &[("FULL_CHECK", "")],
    "The run must run the full check: event=pull_request full-check=<missing>",
  ),
  (
    "mg without the full check",
    "merge_group",
    &[("FULL_CHECK", "false")],
    "The run must run the full check: event=merge_group full-check=false",
  ),
  (
    "mg with a missing full check",
    "merge_group",
    &[("FULL_CHECK", "")],
    "The run must run the full check: event=merge_group full-check=<missing>",
  ),
  (
    "mg with unchanged specs without the full check",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("FULL_CHECK", "false")],
    "The run must run the full check: event=merge_group full-check=false",
  ),
  (
    "mg without the spec parts or the full check",
    "merge_group",
    &[("QUINT_SPECS", "false"), ("FULL_CHECK", "false")],
    "The run must run the full check: event=merge_group full-check=false",
  ),
  (
    "mg without quint-specs or the full check",
    "merge_group",
    &[("QUINT_SPECS", ""), ("FULL_CHECK", "")],
    "The run must run the full check: event=merge_group full-check=<missing>",
  ),
  (
    "pr with a failed check",
    "pull_request",
    &[("CHECK_RESULT", "failure")],
    "Required CI returned workflow=success, check=failure, fast-gates=success",
  ),
  (
    "pr with a failed run",
    "pull_request",
    &[("CI_RESULT", "failure")],
    "Required CI returned workflow=failure, check=success, fast-gates=success",
  ),
  (
    "pr with a failed run and a skipped check",
    "pull_request",
    &[("CI_RESULT", "failure"), ("CHECK_RESULT", "skipped")],
    "Required CI returned workflow=failure, check=skipped, fast-gates=success",
  ),
  (
    "mg with a failed spec part",
    "merge_group",
    &[("CI_RESULT", "failure")],
    "Required CI returned workflow=failure, check=success, fast-gates=success",
  ),
  (
    "mg with a failed check",
    "merge_group",
    &[("CHECK_RESULT", "failure")],
    "Required CI returned workflow=success, check=failure, fast-gates=success",
  ),
  (
    "mg with a failed run and a skipped check",
    "merge_group",
    &[("CI_RESULT", "failure"), ("CHECK_RESULT", "skipped")],
    "Required CI returned workflow=failure, check=skipped, fast-gates=success",
  ),
  (
    "mg with unchanged specs and a failed run",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("CI_RESULT", "failure")],
    "Required CI returned workflow=failure, check=success, fast-gates=success",
  ),
  (
    "mg with unchanged specs and a failed check",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("CHECK_RESULT", "failure")],
    "Required CI returned workflow=success, check=failure, fast-gates=success",
  ),
  (
    "pr with failed fast gates",
    "pull_request",
    &[("FAST_GATES_RESULT", "failure")],
    "Required CI returned workflow=success, check=success, fast-gates=failure",
  ),
  (
    "pr with cancelled fast gates",
    "pull_request",
    &[("FAST_GATES_RESULT", "cancelled")],
    "Required CI returned workflow=success, check=success, fast-gates=cancelled",
  ),
  (
    "pr with skipped fast gates",
    "pull_request",
    &[("FAST_GATES_RESULT", "skipped")],
    "Required CI returned workflow=success, check=success, fast-gates=skipped",
  ),
  (
    "pr with missing fast gates",
    "pull_request",
    &[("FAST_GATES_RESULT", "")],
    "Required CI returned workflow=success, check=success, fast-gates=<missing>",
  ),
  (
    "mg with failed fast gates",
    "merge_group",
    &[("FAST_GATES_RESULT", "failure")],
    "Required CI returned workflow=success, check=success, fast-gates=failure",
  ),
  (
    "mg with cancelled fast gates",
    "merge_group",
    &[("FAST_GATES_RESULT", "cancelled")],
    "Required CI returned workflow=success, check=success, fast-gates=cancelled",
  ),
  (
    "mg with skipped fast gates",
    "merge_group",
    &[("FAST_GATES_RESULT", "skipped")],
    "Required CI returned workflow=success, check=success, fast-gates=skipped",
  ),
  (
    "mg with missing fast gates",
    "merge_group",
    &[("FAST_GATES_RESULT", "")],
    "Required CI returned workflow=success, check=success, fast-gates=<missing>",
  ),
  (
    "mg with unchanged specs and failed fast gates",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("FAST_GATES_RESULT", "failure")],
    "Required CI returned workflow=success, check=success, fast-gates=failure",
  ),
  (
    "mg with unchanged specs and cancelled fast gates",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("FAST_GATES_RESULT", "cancelled")],
    "Required CI returned workflow=success, check=success, fast-gates=cancelled",
  ),
  (
    "mg with unchanged specs and missing fast gates",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("FAST_GATES_RESULT", "")],
    "Required CI returned workflow=success, check=success, fast-gates=<missing>",
  ),
  (
    "mg with unchanged specs and skipped fast gates",
    "merge_group",
    &[("QUINT_SPECS", "unchanged"), ("FAST_GATES_RESULT", "skipped")],
    "Required CI returned workflow=success, check=success, fast-gates=skipped",
  ),
];

/// The env of a case: a passing run of its event with the case's values over it.
fn case_env(event: &'static str, overrides: &[(&'static str, &'static str)]) -> Vec<(&'static str, &'static str)> {
  let mut env = vec![
    ("EVENT", event),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "success"),
    ("FAST_GATES_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "true"),
    ("QUINT_SPECS", if event == "pull_request" { "false" } else { "true" }),
    ("QUINT_RAN", "true"),
  ];
  for (key, value) in overrides {
    env.iter_mut().find(|(k, _)| k == key).unwrap().1 = value;
  }
  env
}

/// fraktor_ci_gate on the values the gate step reads, folded as the script compares them: a result
/// other than one of GitHub's is skipped, and each flag is true only when it is the exact word.
fn domain_fraktor_gate(env: &[(&str, &str)]) -> String {
  let get = |key| env.iter().find(|(k, _)| *k == key).unwrap().1;
  let outcome = |key| match get(key) {
    | "success" | "failure" | "cancelled" => get(key),
    | _ => "skipped",
  };
  let flag = |key, word| (get(key) == word).to_string();
  run_cli(&[
    "merge-group-gate",
    "fraktor-gate",
    get("EVENT"),
    &flag("DOCS_ONLY", "true"),
    &flag("DRAFT", "true"),
    outcome("CI_RESULT"),
    outcome("CHECK_RESULT"),
    outcome("FAST_GATES_RESULT"),
    outcome("DOCS_CHECK_RESULT"),
    &flag("FULL_CHECK", "true"),
    &flag("QUINT_RAN", "true"),
    &flag("QUINT_SPECS", "false"),
  ])
}

/// The cases the real gate fails that a gate script passes, in table order.
fn cases_let_through(script: &str) -> Vec<&'static str> {
  GATE_CASES
    .iter()
    .filter(|(_, event, overrides, expected)| !expected.is_empty() && gate_run(script, &case_env(event, overrides)).0)
    .map(|(name, ..)| *name)
    .collect()
}

#[test]
fn real_gate_matches_the_domain_on_every_case() {
  let gate = extract_gate_script("main-pr-ci.yml", "Require CI success");
  for (name, event, overrides, expected) in GATE_CASES {
    let env = case_env(event, overrides);
    let (passed, stderr) = gate_run(&gate, &env);
    let verdict = if passed { "pass" } else { "fail" };
    assert_eq!((verdict, stderr.as_str()), (if expected.is_empty() { "pass" } else { "fail" }, *expected), "{name}");
    assert_eq!(domain_fraktor_gate(&env), verdict, "{name}: the domain and the real gate disagree");
  }
}
