// SPDX-License-Identifier: Apache-2.0
//! Each weakened form of .github/actions/itf-cache-fetch and of its wiring in `ci.yml` and
//! `main-pr-ci.yml` is rejected for its own reason (#4112).

use std::{fs, path::Path, process::Command, thread};

use serde_json::{json, Value};

use super::{copy_workflow_repo, ROOT};

const ACTION: &str = ".github/actions/itf-cache-fetch/action.yml";
const CI: &str = ".github/workflows/ci.yml";
const CALLER: &str = ".github/workflows/main-pr-ci.yml";
const USES: &str = "./.github/actions/itf-cache-fetch";
const WRITE_KEY: &str = "${{ secrets.ITF_CACHE_S3_RW_ACCESS_KEY_ID }}";

/// The file, what was changed, the change, and a part of the error that it must cause.
type Case = (&'static str, &'static str, fn(&mut Value), &'static str);

fn step(doc: &mut Value, at: usize) -> &mut Value {
  &mut doc["runs"]["steps"][at]
}

fn replace(value: &mut Value, from: &str, to: &str) {
  let text = value.as_str().unwrap();
  assert!(text.contains(from), "{from} is not in {text}");
  *value = json!(text.replace(from, to));
}

fn steps<'a>(doc: &'a mut Value, job: &str) -> &'a mut Vec<Value> {
  doc["jobs"][job]["steps"].as_array_mut().unwrap()
}

fn fetch_at(doc: &mut Value, job: &str) -> usize {
  steps(doc, job).iter().position(|step| step["uses"] == USES).unwrap()
}

fn fetch<'a>(doc: &'a mut Value, job: &str) -> &'a mut Value {
  let at = fetch_at(doc, job);
  &mut steps(doc, job)[at]
}

fn without_fetch(doc: &mut Value, job: &str) {
  let at = fetch_at(doc, job);
  steps(doc, job).remove(at);
}

/// Puts the fetch behind the step after it, which is the first one with tests.
fn late_fetch(doc: &mut Value, job: &str) {
  let at = fetch_at(doc, job);
  steps(doc, job).swap(at, at + 1);
}

const INPUTS: &str = "its inputs must be";
const CREDENTIALS: &str = "a step may read only what it needs";
const MASK: &str = "it must mask the address, its authority, and its host";
const STEPS: &str = "it must build xtask, mask the address, and run";
const UNSAFE: &str = "no step may write GITHUB_ENV";
const CHANGED: &str = "it must call itf-cache-fetch with the three read-only secrets and nothing else";
const LATE: &str = "it must call itf-cache-fetch before its first test";
const WRITE: &str = "may not name a write key";
const OTHER: &str = "only the call of itf-cache-fetch in a job of TraceJob";

const CASES: &[Case] = &[
  (ACTION, "a required input", |d| d["inputs"]["endpoint"] = json!({ "required": true }), INPUTS),
  (ACTION, "a default address", |d| d["inputs"]["endpoint"]["default"] = json!("http://s3.example"), INPUTS),
  (ACTION, "an input for a write key", |d| d["inputs"]["rw-access-key-id"] = json!({ "default": "" }), INPUTS),
  (ACTION, "no mask", |d| drop(d["runs"]["steps"].as_array_mut().unwrap().remove(1)), CREDENTIALS),
  (ACTION, "a late mask", |d| d["runs"]["steps"].as_array_mut().unwrap().swap(1, 2), CREDENTIALS),
  (
    ACTION,
    "a build with a key",
    |d| step(d, 0)["env"] = json!({ "ITF_CACHE_S3_ACCESS_KEY_ID": "${{ inputs.access-key-id }}" }),
    CREDENTIALS,
  ),
  (ACTION, "a write key for the fetch", |d| step(d, 2)["env"]["KEY"] = json!(WRITE_KEY), CREDENTIALS),
  (ACTION, "a token", |d| step(d, 2)["env"]["GH_TOKEN"] = json!("${{ github.token }}"), CREDENTIALS),
  (ACTION, "another mirror", |d| step(d, 2)["env"]["ITF_CACHE_MIRROR_URL"] = json!("https://x.example"), CREDENTIALS),
  (
    ACTION,
    "swapped keys",
    |d| step(d, 2)["env"]["ITF_CACHE_S3_ACCESS_KEY_ID"] = json!("${{ inputs.secret-access-key }}"),
    CREDENTIALS,
  ),
  (ACTION, "an address in a script", |d| step(d, 0)["run"] = json!("echo ${{ inputs.endpoint }}"), CREDENTIALS),
  (ACTION, "the URL stays visible", |d| replace(&mut step(d, 1)["run"], "\"$url\" ", ""), MASK),
  (ACTION, "the authority stays visible", |d| replace(&mut step(d, 1)["run"], "\"$authority\" ", ""), MASK),
  (ACTION, "the host stays visible", |d| replace(&mut step(d, 1)["run"], " \"$host\"", ""), MASK),
  (
    ACTION,
    "the lower case stays visible",
    |d| {
      replace(&mut step(d, 1)["run"], " \"$(tr '[:upper:]' '[:lower:]' <<< \"$ENDPOINT\")\"", "");
    },
    MASK,
  ),
  (ACTION, "no fetch for a fork", |d| step(d, 2)["if"] = json!("github.actor == 'x'"), STEPS),
  (ACTION, "no fetch at all", |d| drop(d["runs"]["steps"].as_array_mut().unwrap().pop()), STEPS),
  (ACTION, "a local mask", |d| step(d, 1)["if"] = json!("runner.os == 'Linux'"), STEPS),
  (
    ACTION,
    "a fetch that stays offline",
    |d| {
      step(d, 2)["env"].as_object_mut().unwrap().clear();
      replace(&mut step(d, 2)["run"], "fetch", "fetch --offline");
    },
    STEPS,
  ),
  (
    ACTION,
    "a step of another action",
    |d| d["runs"]["steps"].as_array_mut().unwrap().push(json!({ "uses": "actions/cache@v4", "shell": "bash" })),
    STEPS,
  ),
  (ACTION, "a failure that is ignored", |d| step(d, 2)["continue-on-error"] = json!(true), UNSAFE),
  (ACTION, "another shell", |d| step(d, 2)["shell"] = json!("sh"), UNSAFE),
  (
    ACTION,
    "the address for later steps",
    |d| replace(&mut step(d, 1)["run"], "done", "done\necho \"A=$ENDPOINT\" >> \"$GITHUB_ENV\""),
    UNSAFE,
  ),
  (CI, "check-tests-workspace without it", |d| without_fetch(d, "check-tests-workspace"), LATE),
  (CI, "merge-group-tests without it", |d| without_fetch(d, "merge-group-tests"), LATE),
  (CI, "itf-mbt without it", |d| without_fetch(d, "itf-mbt"), LATE),
  (CI, "kernel-no-std without it", |d| without_fetch(d, "kernel-no-std"), LATE),
  (CI, "a late fetch in check-tests-workspace", |d| late_fetch(d, "check-tests-workspace"), LATE),
  (CI, "a late fetch in merge-group-tests", |d| late_fetch(d, "merge-group-tests"), LATE),
  (CI, "a late fetch in itf-mbt", |d| late_fetch(d, "itf-mbt"), LATE),
  (CI, "a late fetch in kernel-no-std", |d| late_fetch(d, "kernel-no-std"), LATE),
  (
    CI,
    "a new test before the fetch",
    |d| {
      let at = fetch_at(d, "itf-mbt");
      steps(d, "itf-mbt").insert(at, json!({ "run": "cargo test --locked -p fraktor-actor-kernel" }));
    },
    LATE,
  ),
  (
    CI,
    "a fetch with a condition",
    |d| fetch(d, "itf-mbt")["if"] = json!("github.event.pull_request.head.repo.fork == false"),
    CHANGED,
  ),
  (CI, "a fetch without a key", |d| fetch(d, "itf-mbt")["with"]["secret-access-key"] = json!(""), CHANGED),
  (CI, "a write key for the action", |d| fetch(d, "itf-mbt")["with"]["access-key-id"] = json!(WRITE_KEY), CHANGED),
  (
    CI,
    "a write key beside the action",
    |d| steps(d, "fast-gates").push(json!({ "run": "true", "env": { "KEY": WRITE_KEY } })),
    WRITE,
  ),
  (CALLER, "a write key from the caller", |d| d["jobs"]["ci"]["secrets"]["KEY"] = json!(WRITE_KEY), WRITE),
  (
    CI,
    "the address in another job",
    |d| {
      steps(d, "matrix-plan").push(json!({ "run": "true", "env": { "A": "${{ secrets.ITF_CACHE_S3_ENDPOINT }}" } }));
    },
    OTHER,
  ),
  (
    CI,
    "the address in another step",
    |d| {
      steps(d, "itf-mbt").push(json!({ "run": "true", "env": { "A": "${{ secrets.ITF_CACHE_S3_ENDPOINT }}" } }));
    },
    OTHER,
  ),
  (
    CI,
    "the action in itf-cache-verify",
    |d| {
      let call = fetch(d, "itf-mbt").clone();
      steps(d, "itf-cache-verify").insert(2, call);
    },
    OTHER,
  ),
  (
    CI,
    "a secret that a fork lacks",
    |d| d["on"]["workflow_call"]["secrets"]["ITF_CACHE_S3_ENDPOINT"]["required"] = json!(true),
    "with required: false",
  ),
  (
    CALLER,
    "a secret that is not passed",
    |d| drop(d["jobs"]["ci"]["secrets"].as_object_mut().unwrap().remove("ITF_CACHE_S3_ACCESS_KEY_ID")),
    "job ci must pass the three",
  ),
  (
    CI,
    "another command that reads the traces",
    |d| {
      let at = fetch_at(d, "itf-mbt");
      for step in steps(d, "itf-mbt").iter_mut().skip(at) {
        if step["run"].as_str().is_some_and(|run| run.contains("replay-pool --shard ")) {
          replace(&mut step["run"], "replay-pool --shard ", "replay-all --shard ");
        }
      }
    },
    "its command that reads the traces changed",
  ),
];

/// `check-workflows` on a copy of the repository in which `edit` changed `file`.
fn judge(file: &str, edit: impl Fn(&mut Value)) -> (bool, String) {
  let root = copy_workflow_repo(Path::new(ROOT));
  let path = root.path().join(file);
  let mut doc: Value = pr_signal_yaml::parse(&fs::read(&path).unwrap()).unwrap();
  edit(&mut doc);
  fs::write(&path, doc.to_string()).unwrap();
  let output =
    Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
  (output.status.success(), String::from_utf8_lossy(&output.stderr).into_owned())
}

#[test]
fn each_weakened_fetch_is_rejected() {
  for file in [ACTION, CI, CALLER] {
    let (passed, error) = judge(file, |_| ());
    assert!(passed, "{file}: {error}");
  }
  thread::scope(|scope| {
    for part in CASES.chunks(CASES.len().div_ceil(4)) {
      scope.spawn(move || {
        for (file, case, edit, reason) in part {
          let (passed, error) = judge(file, edit);
          assert!(!passed && error.contains(reason), "{case}: expected {reason:?}, got: {error}");
        }
      });
    }
  });
}
