// SPDX-License-Identifier: Apache-2.0
//! Each weakened form of .github/actions/itf-cache-fetch and of its wiring in the workflows is
//! rejected for its own reason (#4112).

use std::{fs, path::Path, process::Command, thread};

use serde_json::{json, Value};

use super::{copy_workflow_repo, ROOT};

const ACTION: &str = ".github/actions/itf-cache-fetch/action.yml";
const CI: &str = ".github/workflows/ci.yml";
const CALLER: &str = ".github/workflows/main-pr-ci.yml";
const COVERAGE: &str = ".github/workflows/linux-coverage.yml";
const MUTANTS: &str = ".github/workflows/cargo-mutants.yml";
const IGNORED: &str = ".github/workflows/ignored-tests.yml";
const CODEQL: &str = ".github/workflows/codeql.yml";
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

/// Puts the fetch behind every other step.
fn last_fetch(doc: &mut Value, job: &str) {
  let at = fetch_at(doc, job);
  let call = steps(doc, job).remove(at);
  steps(doc, job).push(call);
}

/// Passes the address and the two read-only keys, as a routed job does.
fn with_secrets(doc: &mut Value, job: &str) {
  pass(doc, job, "runner.environment == 'self-hosted' && ", " || ''");
}

/// Passes the three secrets, each between `before` and `after` in its expression.
fn pass(doc: &mut Value, job: &str, before: &str, after: &str) {
  let read = |secret: &str| json!(format!("${{{{ {before}secrets.ITF_CACHE_S3_{secret}{after} }}}}"));
  fetch(doc, job)["with"] = json!({
    "endpoint": read("ENDPOINT"),
    "access-key-id": read("ACCESS_KEY_ID"),
    "secret-access-key": read("SECRET_ACCESS_KEY"),
  });
}

fn without_secrets(doc: &mut Value, job: &str) {
  fetch(doc, job).as_object_mut().unwrap().remove("with").unwrap();
}

const INPUTS: &str = "its inputs must be";
const CREDENTIALS: &str = "a step may read only what it needs";
const MASK: &str = "it must mask the address, its authority, and its host";
const STEPS: &str = "it must build xtask, mask the address, and run";
const UNSAFE: &str = "no step may write GITHUB_ENV";
const CHANGED: &str = "it must call itf-cache-fetch with the three read-only secrets and nothing else";
const LATE: &str = "it must call itf-cache-fetch before its first test";
const WRITE: &str = "only itf-cache-publish.yml may name a write key";
const READ: &str = "its command that reads the traces changed";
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
    CHANGED,
  ),
  // The jobs that #4205 added.
  (CI, "check-lints without it", |d| without_fetch(d, "check-lints"), "ci.yml: check-lints: it must call"),
  (CI, "check-tools without it", |d| without_fetch(d, "check-tools"), "ci.yml: check-tools: it must call"),
  (CI, "quint without it", |d| without_fetch(d, "quint"), "ci.yml: quint: it must call"),
  (COVERAGE, "the coverage without it", |d| without_fetch(d, "coverage"), "linux-coverage.yml: coverage: it must call"),
  (MUTANTS, "the baseline without it", |d| without_fetch(d, "baseline"), "cargo-mutants.yml: baseline: it must call"),
  (MUTANTS, "the mutant shards without it", |d| without_fetch(d, "shards"), "cargo-mutants.yml: shards: it must call"),
  (IGNORED, "the ignored tests without it", |d| without_fetch(d, "run"), "ignored-tests.yml: run: it must call"),
  (CI, "a late fetch in check-lints", |d| late_fetch(d, "check-lints"), LATE),
  (CI, "a late fetch in check-tools", |d| last_fetch(d, "check-tools"), LATE),
  (CI, "a late fetch in quint", |d| last_fetch(d, "quint"), LATE),
  (COVERAGE, "a late fetch in the coverage", |d| late_fetch(d, "coverage"), LATE),
  (MUTANTS, "a late fetch in the baseline", |d| late_fetch(d, "baseline"), LATE),
  (MUTANTS, "a late fetch in the mutant shards", |d| late_fetch(d, "shards"), LATE),
  (IGNORED, "a late fetch in the ignored tests", |d| last_fetch(d, "run"), LATE),
  (CI, "secrets for itf-cache-verify", |d| with_secrets(d, "itf-cache-verify"), CHANGED),
  (COVERAGE, "secrets for the coverage", |d| with_secrets(d, "coverage"), CHANGED),
  (MUTANTS, "secrets for the baseline", |d| with_secrets(d, "baseline"), CHANGED),
  (MUTANTS, "secrets for the mutant shards", |d| with_secrets(d, "shards"), CHANGED),
  (IGNORED, "secrets for the ignored tests", |d| with_secrets(d, "run"), CHANGED),
  // The routing table sends a manual run, which has the secrets, to a runner of GitHub.
  (CI, "secrets on every runner", |d| pass(d, "itf-mbt", "", ""), CHANGED),
  (CI, "secrets on every runner of quint", |d| pass(d, "quint", "", ""), CHANGED),
  (CI, "secrets on every runner of check-tools", |d| pass(d, "check-tools", "", ""), CHANGED),
  (
    CI,
    "secrets on a runner of GitHub alone",
    |d| pass(d, "check-lints", "runner.environment == 'github-hosted' && ", " || ''"),
    CHANGED,
  ),
  (
    CI,
    "one secret on every runner",
    |d| fetch(d, "itf-mbt")["with"]["endpoint"] = json!("${{ secrets.ITF_CACHE_S3_ENDPOINT }}"),
    CHANGED,
  ),
  (CI, "check-lints without the secrets", |d| without_secrets(d, "check-lints"), CHANGED),
  (CI, "check-tools without the secrets", |d| without_secrets(d, "check-tools"), CHANGED),
  (CI, "quint without the secrets", |d| without_secrets(d, "quint"), CHANGED),
  (
    COVERAGE,
    "the coverage on a self-hosted runner without the secrets",
    |d| d["jobs"]["coverage"]["runs-on"] = json!(["self-hosted", "linux", "fraktor"]),
    CHANGED,
  ),
  (
    COVERAGE,
    "the action of another ref",
    |d| fetch(d, "coverage")["uses"] = json!("fraktor-io/fraktor-rs/.github/actions/itf-cache-fetch@main"),
    CHANGED,
  ),
  (MUTANTS, "an ignored failure", |d| fetch(d, "baseline")["continue-on-error"] = json!(true), CHANGED),
  (IGNORED, "a fetch for one shard", |d| fetch(d, "run")["if"] = json!("matrix.shard == 'actor'"), CHANGED),
  (CI, "a fetch for another part of quint", |d| fetch(d, "quint")["if"] = json!("matrix.part == 'specs'"), CHANGED),
  (
    CI,
    "a fetch for every part of quint",
    |d| drop(fetch(d, "quint").as_object_mut().unwrap().remove("if")),
    CHANGED,
  ),
  (
    CI,
    "code of packages before the keys in quint",
    |d| {
      let at = fetch_at(d, "quint");
      let call = steps(d, "quint").remove(at);
      let npm = steps(d, "quint").iter().position(|step| step["run"] == "npm ci").unwrap();
      steps(d, "quint").insert(npm + 1, call);
    },
    "quint_job_structural",
  ),
  (
    CI,
    "two jobs without it",
    |d| {
      without_fetch(d, "quint");
      without_fetch(d, "check-lints");
    },
    "ci.yml: check-lints: it must call",
  ),
  (
    COVERAGE,
    "another command of the coverage",
    |d| {
      let at = fetch_at(d, "coverage");
      replace(&mut steps(d, "coverage")[at + 1]["run"], "--bin coverage -- run", "--bin coverage -- all");
    },
    READ,
  ),
  (COVERAGE, "a write key for the coverage", |d| steps(d, "coverage")[0]["env"] = json!({ "KEY": WRITE_KEY }), WRITE),
  (
    COVERAGE,
    "the address for a whole workflow",
    |d| d["env"] = json!({ "A": "${{ secrets.ITF_CACHE_S3_ENDPOINT }}" }),
    OTHER,
  ),
  (MUTANTS, "the action in a job without traces", |d| steps(d, "aggregate").push(json!({ "uses": USES })), OTHER),
  (
    CODEQL,
    "the address in a workflow without traces",
    |d| {
      let job = d["jobs"].as_object_mut().unwrap().values_mut().next().unwrap();
      job["env"]["A"] = json!("${{ secrets.ITF_CACHE_S3_ENDPOINT }}");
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
    READ,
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
  for file in [ACTION, CI, CALLER, COVERAGE, MUTANTS, IGNORED, CODEQL] {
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
