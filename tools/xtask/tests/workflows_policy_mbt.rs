// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command},
  sync::OnceLock,
};
use workflows_domain::{EVENTS, LINTS, PR_ROUTE, PR_ROUTED, TESTS};

const CI: &str = include_str!("../../../.github/workflows/ci.yml");
const CALLER: &str = include_str!("../../../.github/workflows/main-pr-ci.yml");

fn cli(root: &Path) -> Command {
  static BINARY: OnceLock<PathBuf> = OnceLock::new();
  let binary = BINARY.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  });
  let mut command = Command::new(binary);
  command
    .current_dir(root)
    .arg("check-workflows")
    .env("RUNNER_TEMP", root)
    .env("GITHUB_EVENT_NAME", "merge_group")
    .env("GITHUB_RUN_ID", "321")
    .env("GITHUB_RUN_ATTEMPT", "1")
    .env("GITHUB_SHA", "a".repeat(40));
  command
}

fn producer(root: &Path, lane: &str) -> String {
  let dest = root.join(lane);
  fs::write(&dest, "").unwrap();
  let mut outcomes = json!({});
  for id in if lane == "tests" { TESTS } else { LINTS } {
    outcomes[*id] = json!({"outcome":"success"});
  }
  let mut cmd = cli(root);
  cmd.args(["--receipt", lane]).env("GITHUB_OUTPUT", &dest);
  let refused = cmd.env("CHECK_STEPS", "{}").output().unwrap();
  let first = if lane == "tests" { TESTS[0] } else { LINTS[0] };
  assert_eq!(
    (refused.status.code(), String::from_utf8_lossy(&refused.stderr).lines().next()),
    (Some(1), Some(format!("missing success for {first}").as_str())),
    "{lane} receipt must refuse a step without success"
  );
  assert!(cmd.env("CHECK_STEPS", outcomes.to_string()).status().unwrap().success());
  fs::read_to_string(dest).unwrap().trim().strip_prefix("receipt=").unwrap().to_owned()
}

fn mutate(s: &mut String, from: &str, to: &str) {
  assert!(s.contains(from), "{from}");
  *s = s.replacen(from, to, 1);
}

fn replay(root: &Path, case: &str) -> bool {
  let mut ci = CI.to_owned();
  let mut caller = CALLER.to_owned();
  let mut cmd = cli(root);
  match case {
    | "valid" => (),
    | "missing" => mutate(&mut ci, "        run: cargo fmt --check\n", ""),
    | "cache" => mutate(&mut ci, "refs/heads/main' }}", "refs/heads/dev' }}"),
    | "tag" => mutate(&mut ci, "d23441a48e516b6c34aea4fa41551a30e30af803", "v6"),
    | "pr" => mutate(&mut ci, "\"fraktor-pr\"", "\"fraktor-mq\""),
    | "mq" => mutate(&mut ci, "\"fraktor-mq\"", "\"fraktor-pr\""),
    | "fork" => mutate(&mut ci, "head.repo.full_name == github.repository", "head.repo.full_name != github.repository"),
    | "gate" => mutate(&mut caller, "needs.ci.outputs.full-check", "needs.ci.outputs.quint-ran"),
    | "outputs" => mutate(&mut ci, "jobs.check.outputs.last-step-result", "jobs.check.result"),
    | "needs" => mutate(&mut ci, "    needs: pr-ci-jobs", "    needs: []"),
    | "guard" => mutate(&mut ci, "pr-ci-jobs\n    if: ${{ !cancelled()", "pr-ci-jobs\n    if: ${{ always()"),
    | "duplicate" => mutate(
      &mut ci,
      "      - name: cargo fmt",
      "      - name: cargo fmt\n        run: cargo fmt --check\n      - name: cargo fmt",
    ),
    | "skip" => mutate(&mut ci, "      - name: cargo clippy\n", "      - name: cargo clippy\n        if: false\n"),
    | "cancelled" | "late" | "lost" | "failed" | "reentrant" | "complete" => {
      let tests = producer(root, "tests");
      let lints = producer(root, "lints");
      let mut data = json!({"check-tests":{"result":"success","outputs":{"receipt":tests}},
 "check-lints":{"result":"success","outputs":{"receipt":lints}}});
      match case {
        | "cancelled" => data["check-tests"]["result"] = json!("cancelled"),
        | "late" => data["check-lints"]["result"] = json!("cancelled"),
        | "lost" => data["check-tests"]["outputs"] = json!({}),
        | "failed" => data["check-lints"]["result"] = json!("failure"),
        | "reentrant" => data["check-lints"]["outputs"]["receipt"] = json!(tests),
        | _ => (),
      }
      cmd.arg("--needs").env("CHECK_NEEDS", data.to_string());
    },
    | _ => panic!("unmapped Quint state {case}"),
  }
  fs::write(root.join(".github/workflows/ci.yml"), ci).unwrap();
  fs::write(root.join(".github/workflows/main-pr-ci.yml"), caller).unwrap();
  for file in EVENTS.iter().map(|(file, _)| *file).chain(["ignored-tests.yml"]) {
    if matches!(file, "ci.yml" | "main-pr-ci.yml") {
      continue;
    }
    fs::copy(
      Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows").join(file),
      root.join(".github/workflows").join(file),
    )
    .unwrap();
  }
  #[cfg(unix)]
  symlink(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts"), root.join("scripts")).unwrap();
  let result = cmd.output().unwrap();
  if !result.status.success() {
    eprintln!("{case}: {}", String::from_utf8_lossy(&result.stderr))
  }
  assert!(matches!(result.status.code(), Some(0 | 1)));
  result.status.success()
}

fn compare(lose_cancel: bool) -> Result<(), usize> {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 19);
  for (index, state) in states.iter().enumerate() {
    let case = state["scenario"].as_str().unwrap();
    let root = env::temp_dir().join(format!("workflow-{}-{index}-{lose_cancel}", id()));
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(root.join(".github/workflows")).unwrap();
    let actual = replay(&root, if lose_cancel && case == "cancelled" { "complete" } else { case });
    fs::remove_dir_all(root).unwrap();
    if actual != state["accepted"].as_bool().unwrap() {
      return Err(index);
    }
  }
  Ok(())
}

#[test]
fn workflow_policy() {
  assert_eq!(compare(false), Ok(()));
}

#[test]
fn rejects_lost_cancellation() {
  assert_eq!(compare(true), Err(13));
}

#[test]
fn rejects_ignored_test_fail_fast() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  let path = root.path().join(".github/workflows/ignored-tests.yml");
  let original = fs::read_to_string(&path).unwrap();
  for step in ["workspace", "kernel source tests"] {
    let marker = format!("- name: {step}\n");
    let (before, after) = original.split_once(&marker).unwrap();
    let guard = "        if: ${{ !cancelled() }}\n";
    let unguarded = after.strip_prefix(guard).unwrap_or(after);
    let mut cases = vec![
      (after.replacen(" --no-fail-fast", "", 1), "requires cargo test --no-fail-fast"),
      (format!("        if: false\n{unguarded}"), "has an unexpected condition"),
      (format!("        continue-on-error: true\n{after}"), "must propagate failures"),
    ];
    if step == "kernel source tests" {
      cases.push((unguarded.to_owned(), "has an unexpected condition"));
    }
    for (changed, diagnostic) in cases {
      fs::write(&path, format!("{before}{marker}{changed}")).unwrap();
      let output = cli(root.path()).output().unwrap();
      let reason = format!("ignored-tests.yml: {step} {diagnostic}");
      assert_eq!(
        (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
        (Some(1), Some(reason.as_str())),
      );
    }
  }
}

#[test]
fn rejects_hosted_ready_pr_jobs() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  let route = format!(
    "    runs-on: >-\n{}\n",
    PR_ROUTE.lines().map(|line| format!("      {line}")).collect::<Vec<_>>().join("\n")
  );
  let guard = "\n        && github.event.pull_request.head.repo.full_name == github.repository";
  for (file, job) in PR_ROUTED {
    let path = root.path().join(".github/workflows").join(file);
    let original = fs::read_to_string(&path).unwrap();
    let marker = format!("\n  {job}:\n");
    let (before, after) = original.split_once(&marker).unwrap();
    let (head, tail) = after.split_once(&route).unwrap_or_else(|| panic!("{file}: job {job} lacks the PR route"));
    for changed in ["    runs-on: ubuntu-latest\n".to_owned(), route.replacen(guard, "", 1)] {
      fs::write(&path, format!("{before}{marker}{head}{changed}{tail}")).unwrap();
      let output = cli(root.path()).output().unwrap();
      let reason = format!("{file}: job {job} must run on fraktor-pr for same-repository Ready PRs (#1319)");
      assert_eq!(
        (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
        (Some(1), Some(reason.as_str())),
      );
    }
    fs::write(&path, original).unwrap();
  }
}
