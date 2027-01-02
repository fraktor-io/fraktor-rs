// SPDX-License-Identifier: Apache-2.0
//! Each weakened form of sync-first-party-crates.yml is rejected for its own reason.

use std::{fs, path::Path, process::Command, thread};

use serde_json::{json, Value};

use super::{copy_workflow_repo, ROOT};

const FILE: &str = ".github/workflows/sync-first-party-crates.yml";

fn steps(doc: &mut Value) -> &mut Vec<Value> {
  doc["jobs"]["sync"]["steps"].as_array_mut().unwrap()
}

const CONFIG: usize = 0;
const CHECKOUT: usize = 1;
const BUILD: usize = 3;
const PREPARE: usize = 4;
const MINT: usize = 5;
const PROPOSE: usize = 6;

fn replace(value: &mut Value, from: &str, to: &str) {
  let text = value.as_str().unwrap();
  assert!(text.contains(from), "{from} is not in {text}");
  *value = json!(text.replace(from, to));
}

fn secret(name: &str) -> Value {
  json!(format!("${{{{ secrets.{name} }}}}"))
}

/// What was changed, the change, and a part of the error that it must cause. A changed step is no
/// reviewed step any more, so the first error names what it may not read then.
type Case = (&'static str, fn(&mut Value), &'static str);

const WORKFLOW: &str = "the triggers, the permissions, the concurrency group, or the keys changed";
const JOB: &str = "its only job must be `sync`";
const SCRIPT: &str = "hold no expression";
const REQUEST: &str = "only `prepare` and `propose`, which check the request, may read it";
const SECRET: &str = "only the step that creates the App token may read a secret";
const TOKEN: &str = "only `propose` may read the App token";
const STEPS: &str = "it may run only its reviewed steps in their order";

const CASES: &[Case] = &[
  ("a fork starts it", |d| d["on"]["pull_request_target"] = json!(null), WORKFLOW),
  ("another event", |d| d["on"]["repository_dispatch"]["types"] = json!(["anything"]), WORKFLOW),
  ("every event", |d| d["on"]["repository_dispatch"] = json!(null), WORKFLOW),
  ("a further input", |d| d["on"]["workflow_dispatch"]["inputs"]["script"] = json!({ "type": "string" }), WORKFLOW),
  ("wide permissions", |d| d["permissions"] = json!({ "contents": "write" }), WORKFLOW),
  ("runs that cancel each other", |d| d["concurrency"]["cancel-in-progress"] = json!(true), WORKFLOW),
  ("no group for a source", |d| d["concurrency"]["group"] = json!("sync"), WORKFLOW),
  ("a shared environment", |d| d["env"] = json!({ "RUSTC_WRAPPER": "x" }), WORKFLOW),
  ("a container", |d| d["jobs"]["sync"]["container"] = json!("ubuntu"), WORKFLOW),
  ("a second job", |d| d["jobs"]["extra"] = d["jobs"]["sync"].clone(), JOB),
  ("a macOS runner", |d| d["jobs"]["sync"]["runs-on"] = json!("macos-latest"), JOB),
  ("a token that writes", |d| d["jobs"]["sync"]["permissions"] = json!({ "contents": "write" }), JOB),
  ("every branch", |d| replace(&mut d["jobs"]["sync"]["if"], " && github.ref == 'refs/heads/main'", ""), JOB),
  (
    "a payload in a script",
    |d| replace(&mut steps(d)[PREPARE]["run"], "prepare", "prepare ${{ github.event.client_payload.version }}"),
    SCRIPT,
  ),
  (
    "a payload before its check",
    |d| steps(d)[CONFIG]["env"]["VERSION"] = json!("${{ github.event.client_payload.version }}"),
    REQUEST,
  ),
  ("the whole event", |d| steps(d)[BUILD]["env"] = json!({ "EVENT": "${{ toJSON(github.event) }}" }), REQUEST),
  (
    "the key in the build",
    |d| steps(d)[BUILD]["env"] = json!({ "VALUE": secret("FRAKTOR_RELEASE_SYNC_APP_PRIVATE_KEY") }),
    SECRET,
  ),
  ("a secret beside the request", |d| steps(d)[PREPARE]["env"]["OTHER"] = secret("OTHER"), REQUEST),
  (
    "the token in a further step",
    |d| steps(d).push(json!({ "run": "gh api user", "env": { "GH_TOKEN": "${{ steps.app.outputs.token }}" } })),
    TOKEN,
  ),
  ("a failure that is ignored", |d| steps(d)[PREPARE]["continue-on-error"] = json!(true), "continue on an error"),
  (
    "a proposal without a change",
    |d| drop(steps(d)[PROPOSE].as_object_mut().unwrap().remove("if")),
    "the condition of a step changed",
  ),
  ("a token before the check", |d| steps(d).swap(PREPARE, MINT), STEPS),
  ("no check", |d| drop(steps(d).remove(PREPARE)), STEPS),
  ("a checkout with an environment", |d| steps(d)[CHECKOUT]["env"] = json!({ "GIT_TRACE": "1" }), STEPS),
  ("a checkout that keeps its credential", |d| steps(d)[CHECKOUT]["with"] = json!({ "ref": "refs/heads/main" }), STEPS),
  (
    "a checkout of the payload",
    |d| steps(d)[CHECKOUT]["with"]["ref"] = json!("${{ github.event.client_payload.ref }}"),
    REQUEST,
  ),
  ("a wider token", |d| steps(d)[MINT]["with"]["permission-issues"] = json!("write"), SECRET),
  (
    "a token for every repository",
    |d| drop(steps(d)[MINT]["with"].as_object_mut().unwrap().remove("repositories")),
    SECRET,
  ),
  ("a token for the runs of Actions", |d| steps(d)[MINT]["with"]["permission-actions"] = json!("write"), SECRET),
  (
    "an App action without a pin",
    |d| steps(d)[MINT]["uses"] = json!("actions/create-github-app-token@v3"),
    "invalid pin or cache policy for actions/create-github-app-token@v3",
  ),
  ("another command", |d| steps(d)[PROPOSE]["run"] = json!("gh pr create"), REQUEST),
  ("a missing App that stays silent", |d| replace(&mut steps(d)[CONFIG]["run"], "::warning::", ""), STEPS),
  (
    "a command behind the warning",
    |d| {
      let run = &mut steps(d)[CONFIG]["run"];
      let warning = run.as_str().unwrap().lines().find(|line| line.contains("::warning::")).unwrap().to_owned();
      replace(run, &warning, "echo \"::warning::Missing App\"; fi; printf unexpected-command; if true; then :");
    },
    STEPS,
  ),
  ("an action with a script", |d| steps(d)[CHECKOUT]["run"] = json!("gh pr create"), STEPS),
  ("a script with an input of an action", |d| steps(d)[BUILD]["with"] = json!({ "ref": "main" }), STEPS),
  ("another shell", |d| steps(d)[PROPOSE]["shell"] = json!("python"), REQUEST),
];

fn check(root: &Path) -> (bool, String) {
  let output = Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root).arg("check-workflows").output().unwrap();
  (output.status.success(), String::from_utf8_lossy(&output.stderr).into_owned())
}

#[test]
fn each_weakened_sync_workflow_is_rejected() {
  let original: Value = pr_signal_yaml::parse(&fs::read(Path::new(ROOT).join(FILE)).unwrap()).unwrap();
  let judge = |edit: &dyn Fn(&mut Value)| {
    let (root, mut doc) = (copy_workflow_repo(Path::new(ROOT)), original.clone());
    edit(&mut doc);
    fs::write(root.path().join(FILE), doc.to_string()).unwrap();
    check(root.path())
  };
  let (passed, error) = judge(&|_| ());
  assert!(passed, "{error}");
  let judge = &judge;
  let wrong: Vec<String> = thread::scope(|scope| {
    let judged = |part: &'static [Case]| {
      let judged = part.iter().map(|(case, edit, reason)| (case, reason, judge(edit)));
      let wrong = judged.filter(|(_, reason, (passed, error))| *passed || !error.contains(*reason));
      wrong.map(|(case, reason, (_, error))| format!("{case}: expected {reason:?}, got: {error}")).collect::<Vec<_>>()
    };
    let parts: Vec<_> = CASES.chunks(CASES.len().div_ceil(4)).map(|part| scope.spawn(move || judged(part))).collect();
    parts.into_iter().flat_map(|part| part.join().unwrap()).collect()
  });
  assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
