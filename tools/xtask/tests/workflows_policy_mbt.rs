// SPDX-License-Identifier: Apache-2.0
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock,
  },
  thread,
};

use serde_json::{json, Value};
use workflow_verify::{tools_names, tools_outcomes};
use workflows_domain::{contract::pinned_files, LINTS, LINTS_BUILD, TESTS};

const CI: &str = include_str!("../../../.github/workflows/ci.yml");
const CALLER: &str = include_str!("../../../.github/workflows/main-pr-ci.yml");
// A push to main still starts PR readiness tests, so the push-group scenarios mutate it (#1217).
const READINESS: &str = include_str!("../../../.github/workflows/pr-readiness-tests.yml");
const SMOKE: &str = include_str!("../../../.github/workflows/main-smoke.yml");
const LINE_COUNT: &str = include_str!("../../../.github/workflows/line-count.yml");
const LEAN: &str = include_str!("../../../.github/workflows/lean-verify.yml");
const MAKEFILE: &str = include_str!("../../../Makefile.toml");
const MAKERS_INSTALLER: &str = include_str!("../../../.github/actions/cargo-make/action.yml");
const MAKERS_RUN: &str = "        run: makers ci-check-workflows-download\n";
const SYN_CHECK: &str = include_str!("../../../scripts/syn_check.sh");
const SYN_SCAN: &str = "--manifest-path tools/syn-check/Cargo.toml -- --format text --workspace";
const DECLARED_FIXTURES: &str = "quint declared fixtures match the specs";
const DECLARED_FIXTURES_IF: &str = "${{ matrix.part == 'fixtures' }}";

fn xtask_binary() -> PathBuf {
  static BINARY: OnceLock<PathBuf> = OnceLock::new();
  BINARY
    .get_or_init(|| {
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
    })
    .clone()
}

fn cli(root: &Path) -> Command {
  let mut command = Command::new(xtask_binary());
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

/// A plan of `check-tools` with two shards.
fn tools_owners() -> BTreeMap<String, u32> {
  tools_names().iter().map(|name| (name.clone(), if name == "Crates" { 2 } else { 1 })).collect()
}

fn producer(root: &Path, lane: &str) -> String {
  let dest = root.join(format!("receipt-{lane}.out"));
  fs::write(&dest, "").unwrap();
  let owners = tools_owners();
  let succeeded = |ids: &[&str]| Value::from_iter(ids.iter().map(|id| (*id, json!({"outcome":"success"}))));
  let (first, outcomes) = match lane {
    | "tests" => (TESTS[0], succeeded(TESTS)),
    | "lints" => (LINTS[0], succeeded(LINTS)),
    | "lints-build" => (LINTS_BUILD[0], succeeded(LINTS_BUILD)),
    | "tools-1" => ("Draft", tools_outcomes(&owners, 1)),
    | "tools-2" => ("Crates", tools_outcomes(&owners, 2)),
    | other => panic!("unknown lane {other}"),
  };
  let mut cmd = cli(root);
  cmd.current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
  cmd.args(["--receipt", lane]).env("GITHUB_OUTPUT", &dest).env("CHECK_TOOLS_OWNERS", json!(owners).to_string());
  let refused = cmd.env("CHECK_STEPS", "{}").output().unwrap();
  assert_eq!(
    (refused.status.code(), String::from_utf8_lossy(&refused.stderr).lines().next()),
    (Some(1), Some(format!("missing success for {first}").as_str())),
    "{lane} receipt must refuse a step without success"
  );
  assert!(cmd.env("CHECK_STEPS", outcomes.to_string()).status().unwrap().success());
  if lane == "tests" {
    return fs::read_to_string(root.join("tests.json")).unwrap();
  }
  fs::read_to_string(dest).unwrap().trim().strip_prefix("receipt=").unwrap().to_owned()
}

fn mutate(s: &mut String, from: &str, to: &str) {
  assert!(s.contains(from), "{from}");
  *s = s.replacen(from, to, 1);
}

fn makers_case(case: &str, ci: &mut String, makefile: &mut String, installer: &mut String) -> &'static str {
  match case {
    | "make-script" => {
      mutate(
        makefile,
        "[tasks.ci-check-workflows-download]\ncommand = \"cargo\"",
        "[tasks.ci-check-workflows-download]\ncommand = \"cargo\"\nscript = [\"echo fallback\"]",
      );
      "Makefile.toml: expected only the reviewed config and task fields"
    },
    | "make-core" => {
      mutate(makefile, "skip_core_tasks = true", "skip_core_tasks = false");
      "Makefile.toml: set skip_core_tasks = true"
    },
    | "make-workspace" => {
      mutate(makefile, "default_to_workspace = false", "default_to_workspace = true");
      "Makefile.toml: set default_to_workspace = false"
    },
    | "make-shell" | "make-no-command" => {
      let replacement = if case == "make-shell" { "command = \"sh\"\n" } else { "" };
      mutate(
        makefile,
        "[tasks.ci-check-workflows-download]\ncommand = \"cargo\"\n",
        &format!("[tasks.ci-check-workflows-download]\n{replacement}"),
      );
      "Makefile.toml: ci-check-workflows-download must run cargo"
    },
    | "make-rebound" | "make-substitution" | "make-dropped-flag" => {
      match case {
        | "make-rebound" => mutate(makefile, "\"check-workflows\", \"--download\"", "\"check-inventory\""),
        | "make-substitution" => mutate(makefile, "\"--download\"", "\"${MODE}\""),
        | _ => mutate(
          makefile,
          "[tasks.ci-check-workflows-download]\ncommand = \"cargo\"\nargs = [\"run\", \"--locked\", ",
          "[tasks.ci-check-workflows-download]\ncommand = \"cargo\"\nargs = [\"run\", ",
        ),
      }
      "Makefile.toml: ci-check-workflows-download must keep the reviewed ordered cargo arguments"
    },
    | "make-latest" => {
      mutate(installer, "6c3978a857c9507ec944b7300ad27b70bed06154", "v4.0.0");
      ".github/actions/cargo-make/action.yml: expected the reviewed makers installer"
    },
    | "make-working-directory" => {
      mutate(ci, "\njobs:\n", "\ndefaults:\n  run:\n    working-directory: tools/xtask\n\njobs:\n");
      "ci.yml: check-tests-workspace must run makers from the repository root with the default shell"
    },
    | "make-second-command" | "make-spacing" | "make-no-run" | "make-swallowed-failure" => {
      let replacement = match case {
        | "make-second-command" => {
          "        run: |\n          makers ci-check-workflows-download\n          echo fallback\n"
        },
        | "make-spacing" => "        run: makers  ci-check-workflows-download\n",
        | "make-no-run" => "        uses: ./.github/actions/cargo-make\n",
        | _ => "        continue-on-error: true\n        run: makers ci-check-workflows-download\n",
      };
      mutate(ci, MAKERS_RUN, replacement);
      "expected reviewed step: Download nextest archive"
    },
    | _ => panic!("unmapped makers state {case}"),
  }
}

// Each mutation of scripts/syn_check.sh and the first line check-workflows reports for it (#1873).
fn syn_case(case: &str, script: &mut String) -> String {
  let first = "(CI unset, cargo exit 1)";
  let (from, to, reason) = match case {
    | "syn-twice" => (
      "exec cargo run",
      "cargo run --manifest-path tools/syn-check/Cargo.toml -- --format text examples || true\nexec cargo run",
      format!("expected one syn-check scan, found 2 {first}"),
    ),
    | "syn-rules" => (
      "-- --format text",
      "-- --rules mod-file --format text",
      format!("the syn-check scan narrows its rules with --rules {first}; run every default rule"),
    ),
    | "syn-layout" => (
      "-- --format text",
      "-- --layout legacy --format text",
      format!(
        "the syn-check scan must pass only --format text before its paths, found [\"--layout\", \"legacy\", \
         \"--format\", \"text\", \"--workspace\"] {first}"
      ),
    ),
    | "syn-examples" => {
      let all_crates = crate_dirs().join(" ");
      mutate(script, "--workspace", &all_crates);
      return format!(
        "scripts/syn_check.sh: the syn-check scan must cover every crates/* directory and examples, missing examples, \
         unexpected none {first}"
      );
    },
    | "syn-swallowed" | "syn-exit-one" | "syn-trailing" => {
      mutate(script, "exec cargo run", "cargo run");
      let tail = match case {
        | "syn-swallowed" => " || true",
        | "syn-exit-one" => " || { status=$?; [ \"$status\" -eq 1 ] || exit \"$status\"; }",
        | _ => " || true\ncargo --version",
      };
      mutate(script, SYN_SCAN, &format!("{SYN_SCAN}{tail}"));
      return format!("scripts/syn_check.sh: a failed syn-check scan exited 0; return the scan status 1 {first}");
    },
    | "syn-ci" => (
      "-- --format text",
      "-- ${CI:+--rules mod-file} --format text",
      "the syn-check scan narrows its rules with --rules (CI=true, cargo exit 1); run every default rule".to_owned(),
    ),
    | "syn-listed" => (
      "--workspace",
      "crates/actor/bundle crates/stream/bundle examples",
      format!(
        "the syn-check scan must cover every crates/* directory and examples, missing \
         crates/actor-testkit-typed/bundle, crates/actor-testkit/bundle, crates/actor-typed/bundle and {} \
         more, unexpected none {first}",
        crate_dirs().len() - 5
      ),
    ),
    | "syn-env" => (
      "-- --format text",
      "-- ${GITHUB_ACTIONS:+--rules mod-file} --format text",
      "differs from the reviewed script; review the change and update SYN_CHECK_SCRIPT in contract.rs".to_owned(),
    ),
    | _ => panic!("unmapped syn-check state {case}"),
  };
  mutate(script, from, to);
  format!("scripts/syn_check.sh: {reason}")
}

/// The workspace crate directories under `crates/` (from `cargo metadata`), matching `workspace_crates`.
fn crate_dirs() -> Vec<String> {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap();
  let output = Command::new("cargo")
    .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path"])
    .arg(repo.join("Cargo.toml"))
    .output()
    .expect("run cargo metadata");
  assert!(output.status.success(), "cargo metadata failed: {}", String::from_utf8_lossy(&output.stderr));
  let meta: serde_json::Value = serde_json::from_slice(&output.stdout).expect("parse cargo metadata");
  let ws_root = Path::new(meta["workspace_root"].as_str().unwrap()).canonicalize().unwrap();
  let members: std::collections::BTreeSet<&str> =
    meta["workspace_members"].as_array().unwrap().iter().filter_map(|v| v.as_str()).collect();
  let mut dirs: Vec<String> = meta["packages"]
    .as_array()
    .unwrap()
    .iter()
    .filter(|p| p["id"].as_str().is_some_and(|id| members.contains(id)))
    .filter_map(|p| {
      let manifest = Path::new(p["manifest_path"].as_str()?).canonicalize().ok()?;
      let rel = manifest.parent()?.strip_prefix(&ws_root).ok()?;
      let rel_str = rel.to_str()?.replace('\\', "/");
      rel_str.starts_with("crates/").then_some(rel_str)
    })
    .collect();
  dirs.sort_unstable();
  dirs
}

fn lean_case(case: &str, lean: &mut String) -> &'static str {
  match case {
    | "lean-shared-run" => {
      let push = "      || github.event_name == 'push'";
      let shared =
        "      || (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') && 'lean-verify-full'";
      mutate(lean, push, &format!("{shared}\n{push}"));
      "lean-verify.yml: keep full runs in separate workflow groups (#1558)"
    },
    | "lean-parallel" => {
      mutate(lean, "'lean-proofs-full'", "format('lean-proofs-full-{0}', github.run_id)");
      "lean-verify.yml: serialize scheduled and dispatched proofs together (#1558)"
    },
    | "lean-single" => {
      mutate(lean, "      queue: max\n", "");
      "lean-verify.yml: keep every waiting full proof with queue: max and cancel-in-progress: false (#1558)"
    },
    | _ => panic!("unmapped Lean queue state {case}"),
  }
}

fn replay(root: &Path, case: &str) -> bool {
  let mut ci = CI.to_owned();
  let mut caller = CALLER.to_owned();
  let mut readiness = READINESS.to_owned();
  let mut smoke = SMOKE.to_owned();
  let mut lean = LEAN.to_owned();
  let lean_fault = case.starts_with("lean-").then(|| lean_case(case, &mut lean));
  let mut makefile = MAKEFILE.to_owned();
  let mut installer = MAKERS_INSTALLER.to_owned();
  let mut makers_fault = None;
  let mut syn = SYN_CHECK.to_owned();
  let syn_fault = case.starts_with("syn-").then(|| syn_case(case, &mut syn));
  let mut cmd = cli(root);
  match case {
    | "valid" => (),
    | "missing" => mutate(&mut ci, "        run: cargo fmt --check\n", ""),
    | "cache" => mutate(&mut ci, "refs/heads/main' }}", "refs/heads/dev' }}"),
    | "tag" => mutate(&mut ci, "d23441a48e516b6c34aea4fa41551a30e30af803", "v6"),
    | "pr" => mutate(&mut ci, "\"fraktor-pr\"", "\"fraktor-mq\""),
    | "mq" => mutate(&mut ci, "\"fraktor-mq\"", "\"fraktor-pr\""),
    | "fork" => mutate(&mut ci, "head.repo.full_name == github.repository", "head.repo.full_name != github.repository"),
    | "gate" => mutate(&mut caller, "needs.ci.outputs.full-check", "needs.ci.outputs.itf-mbt-ran"),
    | "outputs" => mutate(&mut ci, "jobs.check.outputs.last-step-result", "jobs.check.result"),
    | "needs" => mutate(&mut ci, "    needs: [pr-ci-jobs, schedule-gate]", "    needs: []"),
    | "guard" => mutate(
      &mut ci,
      "[pr-ci-jobs, schedule-gate]\n    if: ${{ !cancelled()",
      "[pr-ci-jobs, schedule-gate]\n    if: ${{ always()",
    ),
    | "duplicate" => mutate(
      &mut ci,
      "      - name: cargo fmt",
      "      - name: cargo fmt\n        run: cargo fmt --check\n      - name: cargo fmt",
    ),
    | "skip" => mutate(&mut ci, "      - name: cargo clippy\n", "      - name: cargo clippy\n        if: false\n"),
    | "unguarded" => mutate(&mut readiness, "\nconcurrency:\n", "\nx-concurrency:\n"),
    | "unsharded" => mutate(
      &mut readiness,
      "format('pr-readiness-tests-push-{0}', github.sha)",
      "'pr-readiness-tests-push'",
    ),
    | "cancelling" => mutate(&mut readiness, "cancel-in-progress: false", "cancel-in-progress: true"),
    | "regrouped" => mutate(
      &mut readiness,
      "format('pr-readiness-tests-push-{0}', github.sha)",
      "format('pr-readiness-tests-main-{0}', github.sha)",
    ),
    | "heavy-push" => mutate(
      &mut ci,
      "  schedule:\n    - cron: '17 0,6,9,12,15,18,21 * * *'",
      "  push:\n    branches: [main]\n  schedule:\n    - cron: '17 0,6,9,12,15,18,21 * * *'",
    ),
    | "unscheduled" => mutate(&mut ci, "cron: '17 0,6,9,12,15,18,21 * * *'", "cron: '17 */6 * * *'"),
    | "bloated" => mutate(
      &mut smoke,
      "        run: cargo test --locked --workspace --no-run\n",
      "        run: cargo test --locked --workspace --no-run\n      - run: cargo test --locked --workspace\n",
    ),
    | "smoke-unsharded" => mutate(&mut smoke, "format('main-smoke-{0}', github.sha)", "'main-smoke'"),
    | "cm-workflow" => (),
    | "cancelled" | "late" | "lost" | "failed" | "reentrant" | "complete" => {
      let tests = producer(root, "tests");
      let [lints, lints_build] = ["lints", "lints-build"].map(|lane| producer(root, lane));
      let tools = [producer(root, "tools-1"), producer(root, "tools-2")];
      let mut data = json!({
        "check-tests-workspace": {"result":"success"},
        "check-loom": {"result":"success"},
        "check-tests": {"result":"success"},
        "check-lints": {"result":"success","outputs":{"receipt":lints}},
        "check-lints-build": {"result":"success","outputs":{"receipt":lints_build}},
        "check-tools": {"result":"success","outputs":{"receipt-1":tools[0],"receipt-2":tools[1]}},
        "check-tools-gate": {"result":"success"},
        "matrix-plan": {"outputs":{"check-tools-shard-count":"2","check-tools-owners":json!(tools_owners()).to_string()}},
        "pr-ci-jobs": {"outputs":{"run-check-tools":"true"}}
      });
      match case {
        | "cancelled" => data["check-tests"]["result"] = json!("cancelled"),
        | "late" => data["check-lints"]["result"] = json!("cancelled"),
        | "lost" => data["check-lints"]["outputs"] = json!({}),
        | "failed" => data["check-lints"]["result"] = json!("failure"),
        | "reentrant" => data["check-lints"]["outputs"]["receipt"] = json!(tests),
        | _ => (),
      }
      cmd.arg("--needs").env("CHECK_NEEDS", data.to_string());
    },
    | "base-syn-unpinned" => mutate(
      &mut ci,
      " || (github.event_name == 'schedule' && github.sha) || ''",
      "",
    ),
    | "base-syn-other-events" => mutate(
      &mut ci,
      "inputs.syn-check-base || github.event.pull_request.base.sha || github.event.merge_group.base_sha || github.event.before",
      "inputs.syn-check-base || github.sha",
    ),
    | case if case.starts_with("syn-") || case.starts_with("lean-") => (),
    | case if case.starts_with("make-") => {
      makers_fault = Some(makers_case(case, &mut ci, &mut makefile, &mut installer));
    },
    | _ => panic!("unmapped Quint state {case}"),
  }
  let actions = root.join(".github/actions/cargo-make");
  fs::create_dir_all(&actions).unwrap();
  fs::write(actions.join("action.yml"), installer).unwrap();
  let fetch = ".github/actions/itf-cache-fetch";
  fs::create_dir_all(root.join(fetch)).unwrap();
  fs::copy(
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(fetch).join("action.yml"),
    root.join(fetch).join("action.yml"),
  )
  .unwrap();
  fs::write(root.join("Makefile.toml"), makefile).unwrap();
  fs::write(root.join(".github/workflows/ci.yml"), ci).unwrap();
  fs::write(root.join(".github/workflows/main-pr-ci.yml"), caller).unwrap();
  for file in pinned_files() {
    if matches!(file, "ci.yml" | "main-pr-ci.yml") {
      continue;
    }
    fs::copy(
      Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows").join(file),
      root.join(".github/workflows").join(file),
    )
    .unwrap();
  }
  if case == "cm-workflow" {
    let path = root.join(".github/workflows/cargo-mutants.yml");
    let original = fs::read_to_string(&path).unwrap();
    let changed = original.replacen("fail-fast: false", "fail-fast: true", 1);
    assert_ne!(original, changed);
    fs::write(path, changed).unwrap();
  }
  fs::write(root.join(".github/workflows/pr-readiness-tests.yml"), readiness).unwrap();
  fs::write(root.join(".github/workflows/main-smoke.yml"), smoke).unwrap();
  fs::write(root.join(".github/workflows/line-count.yml"), LINE_COUNT).unwrap();
  fs::write(root.join(".github/workflows/lean-verify.yml"), lean).unwrap();
  // Link every script but syn_check.sh, which the replay may mutate.
  fs::create_dir(root.join("scripts")).unwrap();
  for entry in fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts")).unwrap() {
    let entry = entry.unwrap();
    if entry.file_name() != "syn_check.sh" {
      #[cfg(unix)]
      symlink(entry.path(), root.join("scripts").join(entry.file_name())).unwrap();
    }
  }
  fs::write(root.join("scripts/syn_check.sh"), syn).unwrap();
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  fs::copy(repo.join("Cargo.toml"), root.join("Cargo.toml")).unwrap();
  fs::copy(repo.join("Cargo.lock"), root.join("Cargo.lock")).unwrap();
  #[cfg(unix)]
  for path in ["crates", "examples", "tools"] {
    let dest = root.join(path);
    if !dest.exists() {
      symlink(repo.join(path), dest).unwrap();
    }
  }
  let result = cmd.output().unwrap();
  if !result.status.success() {
    eprintln!("{case}: {}", String::from_utf8_lossy(&result.stderr))
  }
  assert!(matches!(result.status.code(), Some(0 | 1)));
  let diagnostic = match case {
    | "unguarded" => Some("pr-readiness-tests.yml: a push to main starts it without a concurrency block (#1217)"),
    | "unsharded" => Some(
      "pr-readiness-tests.yml: the concurrency group of a push to main lacks github.sha, so a newer push replaces the pending \
       run (#1217)",
    ),
    | "cancelling" => {
      Some("pr-readiness-tests.yml: cancel-in-progress is not in MAIN_PUSH_CANCEL and can cancel a push run on main (#1217)")
    },
    | "regrouped" => {
      Some("pr-readiness-tests.yml: the concurrency group of a push to main differs from MAIN_PUSH_GROUPS (#1217)")
    },
    | "heavy-push" => Some("ci.yml: the heavy checks start on a push to main; only main-smoke.yml may (#1217)"),
    | "unscheduled" => Some("ci.yml: the heavy checks lack the hourly HEAVY_SCHEDULE and the daily PLATFORM_SCHEDULE (#1217)"),
    | "bloated" => Some("main-smoke.yml: the smoke test must run only the build and the fast gates, on the self-hosted fraktor-pr pool, on a push to main (#1217)"),
    | "smoke-unsharded" => Some(
      "main-smoke.yml: the concurrency group of a push to main lacks github.sha, so a newer push replaces the pending \
       run (#1217)",
    ),
    | "cm-workflow" => Some(
      "cargo-mutants.yml: the cargo-mutants shard matrix, baseline, aggregate or workflow contract changed",
    ),
    | "base-syn-unpinned" => Some("ci.yml: BaseSyn must pin BASE_SHA to github.sha on schedule"),
    | "base-syn-other-events" => Some("ci.yml: BaseSyn must keep non-schedule event base selection unchanged"),
    | _ => makers_fault.or(syn_fault.as_deref()).or(lean_fault),
  };
  if let Some(diagnostic) = diagnostic {
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.lines().any(|line| line == diagnostic), "{case} names its fault {diagnostic:?}: {stderr}");
  }
  result.status.success()
}

fn int(value: &Value) -> u64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

/// Writes the shard artifacts the trace's `cargo` input names, in the shape cargo-mutants 27.1.0
/// writes them, and runs the real aggregate with the trace's job results.
fn cargo_replay(root: &Path, cargo: &Value) -> (bool, String) {
  let shards_dir = root.join("cargo-mutants-shards");
  for artifact in cargo["artifacts"].as_array().unwrap() {
    let dir = shards_dir.join(format!("cargo-mutants-shard-{}", int(&artifact["dir"])));
    fs::create_dir_all(dir.join("mutants.out")).unwrap();
    fs::write(dir.join("shard.txt"), format!("{}/{}\n", int(&artifact["index"]), int(&artifact["count"]))).unwrap();
    fs::write(dir.join("exit-code.txt"), format!("{}\n", int(&artifact["exit"]))).unwrap();
    let mutant = |n: u64| json!({"name": format!("mutant {n}")});
    let listed: Vec<Value> = (0..int(&artifact["listed"])).map(mutant).collect();
    fs::write(dir.join("mutants.out/mutants.json"), Value::Array(listed).to_string()).unwrap();
    if artifact["outcomes"].as_bool().unwrap() {
      let entries: Vec<Value> =
        (0..int(&artifact["entries"])).map(|n| json!({"scenario": {"Mutant": mutant(n)}})).collect();
      let outcomes = json!({
        "outcomes": entries,
        "total_mutants": int(&artifact["total"]),
        "caught": int(&artifact["caught"]),
        "missed": int(&artifact["missed"]),
        "timeout": int(&artifact["timeout"]),
        "unviable": int(&artifact["unviable"]),
        "success": 0,
      });
      fs::write(dir.join("mutants.out/outcomes.json"), outcomes.to_string()).unwrap();
    }
  }
  let output = Command::new(xtask_binary())
    .args(["cargo-mutants", "aggregate"])
    .current_dir(root)
    .env_remove("GITHUB_STEP_SUMMARY")
    .env("CARGO_MUTANTS_BASELINE_RESULT", cargo["baseline"].as_str().unwrap())
    .env("CARGO_MUTANTS_SHARDS_RESULT", cargo["shards"].as_str().unwrap())
    .env("CARGO_MUTANTS_SHARDS", int(&cargo["expected"]).to_string())
    .env("CARGO_MUTANTS_SHARDS_DIR", &shards_dir)
    .output()
    .unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(matches!(output.status.code(), Some(0 | 1)), "{stderr}");
  let fault = if output.status.success() { "none".to_owned() } else { stderr.lines().last().unwrap_or("").to_owned() };
  (output.status.success(), fault)
}

/// Runs the real baseline and plan steps with the trace's inputs, and returns whether the shards
/// may start and what was printed: the per-mutant timeout, or the one error line. The baseline runs
/// in an empty directory, so a filter it accepts fails only later, at the missing kernel manifest.
fn plan_replay(root: &Path, plan: &Value) -> (bool, String) {
  let mbt = plan["mbt"].as_bool().unwrap().to_string();
  let filter = match plan["filter"].as_str().unwrap() {
    | "option" => "--help",
    | "name" => "kernel",
    | _ => "",
  };
  let baseline = Command::new(xtask_binary())
    .args(["cargo-mutants", "baseline"])
    .current_dir(root)
    .env_remove("GITHUB_OUTPUT")
    .env("CARGO_MUTANTS_MBT", &mbt)
    .env("CARGO_MUTANTS_TEST_FILTER", filter)
    .output()
    .unwrap();
  let refused = String::from_utf8_lossy(&baseline.stderr).lines().last().unwrap_or("").to_owned();
  if refused.starts_with("cargo-mutants baseline:") {
    return (false, refused);
  }
  let output = Command::new(xtask_binary())
    .args(["cargo-mutants", "plan"])
    .current_dir(root)
    .env_remove("GITHUB_OUTPUT")
    .env("CARGO_MUTANTS_MBT", &mbt)
    .env("FRAKTOR_TEST_TIME_FACTOR", int(&plan["factor"]).to_string())
    .env("CARGO_MUTANTS_BASELINE_PASSED", int(&plan["passed"]).to_string())
    .env("CARGO_MUTANTS_BASELINE_SECS", int(&plan["secs"]).to_string())
    .env("CARGO_MUTANTS_MUTANTS", int(&plan["mutants"]).to_string())
    .env("CARGO_MUTANTS_SHARDS", int(&plan["shards"]).to_string())
    .output()
    .unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(matches!(output.status.code(), Some(0 | 1)), "{stderr}");
  if output.status.success() {
    (true, String::from_utf8_lossy(&output.stdout).trim_end().to_owned())
  } else {
    (false, stderr.lines().last().unwrap_or("").to_owned())
  }
}

/// Replaces one state's `cargo` input with another state's, to show the replay diverges.
fn masked<'a>(states: &'a [Value], case: &str, mask: Option<(&str, &str)>, var: &str) -> &'a Value {
  let source = mask.filter(|(fault, _)| *fault == case).map_or(case, |(_, replacement)| replacement);
  &states.iter().find(|state| state["scenario"] == source).unwrap()[var]
}

struct StateOutcome {
  actual:   bool,
  observed: Option<String>,
  expected: String,
}

fn evaluate_state(states: &[Value], state: &Value, mask: Option<(&str, &str)>) -> StateOutcome {
  let case = state["scenario"].as_str().unwrap();
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  let (actual, observed, expected) = if case.starts_with("cm-") && case != "cm-workflow" {
    let (accepted, fault) = cargo_replay(root.path(), masked(states, case, mask, "cargo"));
    (accepted, Some(fault), state["fault"].as_str().unwrap().to_owned())
  } else if case.starts_with("cp-") {
    let (accepted, printed) = plan_replay(root.path(), masked(states, case, mask, "plan"));
    let expected = match state["planned"].as_str().unwrap() {
      | "none" => format!("timeout={}", int(&state["timeout"])),
      | fault => fault.to_owned(),
    };
    (accepted, Some(printed), expected)
  } else {
    let effective = mask.filter(|(fault, _)| *fault == case).map_or(case, |(_, replacement)| replacement);
    (replay(root.path(), effective), None, String::new())
  };
  StateOutcome { actual, observed, expected }
}

fn baseline_outcomes(states: &[Value]) -> &'static [StateOutcome] {
  static BASELINE: OnceLock<Vec<StateOutcome>> = OnceLock::new();
  BASELINE
    .get_or_init(|| {
      let _ = xtask_binary();
      let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8));
      let next = AtomicUsize::new(0);
      let results: Vec<OnceLock<StateOutcome>> = (0..states.len()).map(|_| OnceLock::new()).collect();
      thread::scope(|scope| {
        for _ in 0..workers {
          scope.spawn(|| loop {
            let idx = next.fetch_add(1, Ordering::Relaxed);
            if idx >= states.len() {
              break;
            }
            let outcome = evaluate_state(states, &states[idx], None);
            assert!(results[idx].set(outcome).is_ok());
          });
        }
      });
      results.into_iter().map(|slot| slot.into_inner().unwrap()).collect()
    })
    .as_slice()
}

fn compare(mask: Option<(&str, &str)>) -> Result<(), usize> {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 83);
  let baseline = baseline_outcomes(states);
  for (index, state) in states.iter().enumerate() {
    let case = state["scenario"].as_str().unwrap();
    let fresh = mask.is_some_and(|(fault, _)| fault == case).then(|| evaluate_state(states, state, mask));
    let outcome = fresh.as_ref().unwrap_or(&baseline[index]);
    if outcome.actual != state["accepted"].as_bool().unwrap() {
      return Err(index);
    }
    if outcome.observed.as_deref().is_some_and(|observed| observed != outcome.expected) {
      return Err(index);
    }
  }
  Ok(())
}

fn selector(repo: &Path, script: &str, args: &[&str]) -> String {
  let output =
    Command::new("python3").current_dir(repo).arg(script).args(args).env_remove("GITHUB_OUTPUT").output().unwrap();
  assert_eq!(output.status.code(), Some(0), "{script} {args:?}: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8(output.stdout).unwrap()
}

fn declared_fixture_routes() {
  let ci: Value = pr_signal_yaml::parse(CI.as_bytes()).unwrap();
  let steps = ci["jobs"]["quint"]["steps"].as_array().unwrap();
  let checks: Vec<_> = steps.iter().enumerate().filter(|(_, step)| step["name"] == DECLARED_FIXTURES).collect();
  let [(index, check)] = checks.as_slice() else {
    panic!("expected one declared fixture check in the Quint job, found {}", checks.len());
  };
  let setup = steps[..*index].iter().find(|step| step["uses"] == "./.github/actions/workspace-rust").unwrap();
  assert_eq!(
    setup["if"], "matrix.part == 'mbt' || matrix.part == 'fixtures' || matrix.part == 'specs'",
    "Rust setup for the mbt, fixture, and specs shards"
  );
  let build_jobs = steps[..*index].iter().find(|step| step["uses"] == "./.github/actions/cargo-build-jobs").unwrap();
  assert_eq!(
    build_jobs["if"], "matrix.part == 'mbt' || matrix.part == 'fixtures'",
    "adaptive CARGO_BUILD_JOBS setup for the fixture shards"
  );
  assert_eq!(check["if"], DECLARED_FIXTURES_IF, "declared fixture event routing");
  assert_eq!(
    check["env"],
    json!({"QUINT_SHARD": "${{ matrix.shard }}", "QUINT_SHARDS": "${{ matrix.shards }}"}),
    "declared fixture shard arguments",
  );
  assert_eq!(
    check["run"],
    r#"cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check "--shard=$QUINT_SHARD/$QUINT_SHARDS""#,
    "required freshness command",
  );

  let pr_steps = ci["jobs"]["quint-pr-checks"]["steps"].as_array().unwrap();
  assert!(
    pr_steps.iter().any(|step| {
      step["name"] == DECLARED_FIXTURES
        && step["run"] == "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- quint-fixtures --check"
    }),
    "quint-pr-checks must run unsharded quint-fixtures --check on pull requests"
  );

  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  for path in ["quint-fixtures/stream_byte_reader_le.json", "tools/xtask/xtask/src/quint_fixtures.rs"] {
    let selected =
      selector(&repo, "scripts/select_pr_ci_jobs.py", &["--event", "pull_request", "--base-ref", "main", "--files", path]);
    let selected: Value = serde_json::from_str(&selected).unwrap();
    assert_eq!(selected["docs-only"].as_bool(), Some(false), "{path} must not be docs-only");
    assert_eq!(selected["quint-pr-checks"].as_bool(), Some(true), "{path} must trigger quint-pr-checks on PR");
  }
  for (event, base, part, count) in [
    ("schedule", "", "fixtures", 3),
    ("workflow_dispatch", "", "fixtures", 3),
  ] {
    let output = selector(&repo, "scripts/ci_quint_parts.py", &["--event", event, "--base-ref", base]);
    let matrix: Vec<Value> =
      serde_json::from_str(output.lines().find_map(|line| line.strip_prefix("matrix=")).unwrap()).unwrap();
    let shards: Vec<_> = matrix
      .iter()
      .filter(|entry| entry["part"] == part)
      .map(|entry| (entry["shard"].as_u64().unwrap(), entry["shards"].as_u64().unwrap()))
      .collect();
    let every: Vec<_> = (1..=count).map(|shard| (shard, count)).collect();
    assert_eq!(shards, every, "{event} must check every {part} shard once");
    eprintln!("{event}: {part} {shards:?}");
  }
}

#[test]
fn workflow_policy() {
  assert_eq!(compare(None), Ok(()));
  declared_fixture_routes();
}

#[path = "merge_group_gate/step_script.rs"]
mod step_script;

#[cfg(unix)]
#[path = "workflows_policy/check_needs.rs"]
mod check_needs;

/// `xtask sync-first-party-crates` leaves one pull request for a release, whoever acts in between.
#[cfg(unix)]
#[path = "workflows_policy/first_party_sync.rs"]
mod first_party_sync;

/// Replays `itf_cache_fetch_policy_boundary.qnt` (#4112). The edits of the model are made in the real
/// action and the real workflows, and `xtask check-workflows` judges each of the files that they leave. In a negative control the command does not see one edit, so that it answers as it would
/// without the rule.
#[cfg(unix)]
mod itf_cache_fetch {
  use std::{cell::RefCell, collections::BTreeMap, fs, io, path::Path, rc::Rc, thread};

  use quint_connect::{
    runner::{run_test, Config, RunConfig, TestConfig},
    Driver, Result, State, Step,
  };
  use serde::Deserialize;
  use serde_json::{json, Value};
  use workflows_domain::itf_cache_fetch::TraceJob;

  use super::{cli, replay};

  const SPEC: &str = "specs/boundary/itf_cache_fetch_policy_boundary.qnt";
  const MAIN: &str = "itf_cache_fetch_policy_boundary";
  const SEED: &str = "0x4112";
  const ACTION: &str = ".github/actions/itf-cache-fetch/action.yml";
  const USES: &str = "./.github/actions/itf-cache-fetch";
  const WRITE_KEY: &str = "${{ secrets.ITF_CACHE_S3_RW_ACCESS_KEY_ID }}";
  /// The expression with which a routed job hands over a secret of the bucket.
  fn own_runner_reads(secret: &str) -> String {
    format!("${{{{ runner.environment == 'self-hosted' && secrets.{secret} || '' }}}}")
  }

  /// The run whose rules the negative controls take away.
  const FIRST_BROKEN: &str = "firstBrokenRuleTest";
  /// The run in which the jobs of #4205 lose their fetch one after another.
  const LATER_JOBS: &str = "laterJobsTest";

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag")]
  enum Input {
    Address,
    KeyId,
    SecretKey,
    Foreign,
  }

  impl Input {
    fn input(self) -> &'static str {
      match self {
        | Self::Address => "endpoint",
        | Self::KeyId => "access-key-id",
        | Self::SecretKey => "secret-access-key",
        | Self::Foreign => panic!("the action has no input for a foreign secret"),
      }
    }

    fn secret(self) -> &'static str {
      match self {
        | Self::Address => "ITF_CACHE_S3_ENDPOINT",
        | Self::KeyId => "ITF_CACHE_S3_ACCESS_KEY_ID",
        | Self::SecretKey => "ITF_CACHE_S3_SECRET_ACCESS_KEY",
        | Self::Foreign => "ITF_CACHE_S3_RW_ACCESS_KEY_ID",
      }
    }
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag")]
  enum Form {
    Url,
    Authority,
    Host,
    LowerCase,
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag")]
  enum Command {
    Build,
    Mask,
    Fetch,
    Install,
    Generate,
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag")]
  enum Job {
    CheckTestsWorkspace,
    MergeGroupTests,
    ItfMbt,
    KernelNoStd,
    ItfCacheVerify,
    CheckLints,
    CheckTools,
    Quint,
    LinuxCoverage,
    MutantsBaseline,
    MutantsShards,
    IgnoredTests,
  }

  const JOBS: [Job; 12] = [
    Job::CheckTestsWorkspace,
    Job::MergeGroupTests,
    Job::ItfMbt,
    Job::KernelNoStd,
    Job::ItfCacheVerify,
    Job::CheckLints,
    Job::CheckTools,
    Job::Quint,
    Job::LinuxCoverage,
    Job::MutantsBaseline,
    Job::MutantsShards,
    Job::IgnoredTests,
  ];

  impl Job {
    fn real(self) -> TraceJob {
      match self {
        | Self::CheckTestsWorkspace => TraceJob::CheckTestsWorkspace,
        | Self::MergeGroupTests => TraceJob::MergeGroupTests,
        | Self::ItfMbt => TraceJob::ItfMbt,
        | Self::KernelNoStd => TraceJob::KernelNoStd,
        | Self::ItfCacheVerify => TraceJob::ItfCacheVerify,
        | Self::CheckLints => TraceJob::CheckLints,
        | Self::CheckTools => TraceJob::CheckTools,
        | Self::Quint => TraceJob::Quint,
        | Self::LinuxCoverage => TraceJob::LinuxCoverage,
        | Self::MutantsBaseline => TraceJob::MutantsBaseline,
        | Self::MutantsShards => TraceJob::MutantsShards,
        | Self::IgnoredTests => TraceJob::IgnoredTests,
      }
    }
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag")]
  enum Workflow {
    Called,
    Caller,
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag", content = "value")]
  enum Edit {
    RequireInput(Input),
    ReadInput { command: Command, input: Input },
    ForgetInput(Input),
    MaskLast,
    DropStep(Command),
    ShowForm(Form),
    AddCondition(Command),
    ExportAddress,
    IgnoreFailure(Command),
    DropFetch(Job),
    FetchLast(Job),
    TestFirst(Job),
    ChangeCall(Job),
    SwapSecrets(Job),
    RenameRead(Job),
    NameWriteKey(Workflow),
    ReadBesideCall,
    RequireSecret(Input),
    WithholdSecret(Input),
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag", content = "value")]
  enum Rule {
    ActionInputs,
    ActionCredentials,
    ActionMask,
    ActionSteps,
    ActionUnsafe,
    FetchChanged(Job),
    TestBeforeFetch(Job),
    NoTraceRead(Job),
    WriteKeyNamed,
    BucketUsedElsewhere,
    SecretRequired,
    SecretNotPassed,
  }

  impl Rule {
    fn all() -> Vec<Self> {
      let mut all = vec![
        Self::ActionInputs,
        Self::ActionCredentials,
        Self::ActionMask,
        Self::ActionSteps,
        Self::ActionUnsafe,
        Self::WriteKeyNamed,
        Self::BucketUsedElsewhere,
        Self::SecretRequired,
        Self::SecretNotPassed,
      ];
      for job in JOBS {
        all.extend([Self::FetchChanged(job), Self::TestBeforeFetch(job), Self::NoTraceRead(job)]);
      }
      all
    }

    /// The first line that `check-workflows` prints when this is the first broken rule.
    fn message(self) -> String {
      let action = |text: &str| format!("{ACTION}: {text} (#4112)");
      let of_job = |job: Job, text: &str| {
        format!("{}: {}: {text} (#4112)", job.real().workflow(), job.real().id())
      };
      match self {
        | Self::ActionInputs => {
          action("its inputs must be the address and the two read-only keys, each empty by default")
        },
        | Self::ActionCredentials => {
          action("a step may read only what it needs, and the address must be masked before a step gets a secret")
        },
        | Self::ActionMask => action("it must mask the address, its authority, and its host, also in lower case"),
        | Self::ActionSteps => action(
          "it must build xtask, mask the address, and run `xtask itf-cache fetch` in every run, and then install \
             Quint and generate only what is missing",
        ),
        | Self::ActionUnsafe => action("no step may write GITHUB_ENV, continue on an error, or have another key"),
        | Self::FetchChanged(job) => of_job(
          job,
          "it must call itf-cache-fetch with the three read-only secrets and nothing else, and on a runner of GitHub \
             without any",
        ),
        | Self::TestBeforeFetch(job) => of_job(job, "it must call itf-cache-fetch before its first test"),
        | Self::NoTraceRead(job) => {
          of_job(job, "its command that reads the traces changed (TraceJob::reading_command)")
        },
        | Self::WriteKeyNamed => {
          "only itf-cache-publish.yml may name a write key of the ITF trace bucket (#4112)".into()
        },
        | Self::BucketUsedElsewhere => {
          "only the call of itf-cache-fetch in a job of TraceJob may use the ITF trace bucket (#4112)".into()
        },
        | Self::SecretRequired => {
          "ci.yml: workflow_call must declare the three ITF_CACHE_S3_* secrets with required: false (#4112)".into()
        },
        | Self::SecretNotPassed => "main-pr-ci.yml: job ci must pass the three ITF_CACHE_S3_* secrets (#4112)".into(),
      }
    }
  }

  #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
  #[serde(tag = "tag", content = "value")]
  enum Verdict {
    NotJudged,
    Accepted,
    Refused(Rule),
  }

  #[derive(Debug, Deserialize, Eq, PartialEq)]
  struct Seen {
    verdict: Verdict,
  }

  #[derive(Debug, Deserialize, Eq, PartialEq)]
  struct View {
    seen: Seen,
  }

  const CI: &str = "ci.yml";
  const CALLER: &str = "main-pr-ci.yml";

  /// The files that the model is about.
  #[derive(Clone)]
  struct Files {
    action:    Value,
    /// `ci.yml`, its caller, and every other workflow with a job that reads traces.
    workflows: BTreeMap<&'static str, Value>,
  }

  fn replace(value: &mut Value, from: &str, to: &str) {
    let text = value.as_str().expect("a text in the YAML");
    assert!(text.contains(from), "{from} is not in {text}");
    *value = json!(text.replace(from, to));
  }

  impl Files {
    fn reviewed() -> Self {
      let read = |file: &str| {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(file);
        pr_signal_yaml::parse(&fs::read(path).unwrap()).unwrap()
      };
      let names = JOBS.iter().map(|job| job.real().workflow()).chain([CI, CALLER]);
      Self {
        action:    read(ACTION),
        workflows: names.map(|name| (name, read(&format!(".github/workflows/{name}")))).collect(),
      }
    }

    fn write(&self, root: &Path) -> io::Result<()> {
      fs::write(root.join(ACTION), self.action.to_string())?;
      for (name, workflow) in &self.workflows {
        fs::write(root.join(".github/workflows").join(name), workflow.to_string())?;
      }
      Ok(())
    }

    fn workflow(&mut self, name: &str) -> &mut Value {
      self.workflows.get_mut(name).expect("a workflow of the model")
    }

    fn action_steps(&mut self) -> &mut Vec<Value> {
      self.action["runs"]["steps"].as_array_mut().unwrap()
    }

    /// The place of the step of the action with this command.
    fn place(&mut self, command: Command) -> usize {
      let text = match command {
        | Command::Build => "cargo build ",
        | Command::Mask => "::add-mask::",
        | Command::Fetch => "xtask itf-cache fetch --defer-missing",
        | Command::Install => "npm ci",
        | Command::Generate => "xtask itf-cache fetch --offline --generate-missing",
      };
      let found = |step: &Value| step["run"].as_str().is_some_and(|run| run.contains(text));
      self.action_steps().iter().position(found).unwrap_or_else(|| panic!("no step of the action has {command:?}"))
    }

    fn action_step(&mut self, command: Command) -> &mut Value {
      let at = self.place(command);
      &mut self.action_steps()[at]
    }

    fn steps(&mut self, job: Job) -> &mut Vec<Value> {
      let job = job.real();
      self.workflow(job.workflow())["jobs"][job.id()]["steps"].as_array_mut().unwrap()
    }

    fn call_at(&mut self, job: Job) -> usize {
      self.steps(job).iter().position(|step| step["uses"] == USES).expect("the job calls the action")
    }

    /// Makes the edit of the model in the YAML.
    fn change(&mut self, edit: Edit) {
      match edit {
        | Edit::RequireInput(input) => self.action["inputs"][input.input()] = json!({ "required": true }),
        | Edit::ReadInput { command, input: Input::Foreign } => {
          self.action_step(command)["env"]["KEY"] = json!(WRITE_KEY);
        },
        | Edit::ReadInput { command, input } => {
          let value = format!("${{{{ inputs.{} }}}}", input.input());
          self.action_step(command)["env"][input.secret()] = json!(value);
        },
        | Edit::ForgetInput(input) => {
          let env = self.action_step(Command::Fetch)["env"].as_object_mut().unwrap();
          env.remove(input.secret()).expect("the fetch reads the input");
        },
        | Edit::MaskLast => {
          let at = self.place(Command::Mask);
          let mask = self.action_steps().remove(at);
          // Without a fetch any more, the order of the other steps stays.
          let behind = self.action_steps().iter().position(|step| step["id"] == "fetch").map_or(at, |fetch| fetch + 1);
          self.action_steps().insert(behind, mask);
        },
        | Edit::DropStep(command) => {
          let at = self.place(command);
          // Node.js comes before `npm ci`, and the evaluator of Quint behind it.
          let whole = if command == Command::Install { at - 1..=at + 1 } else { at..=at };
          self.action_steps().drain(whole);
        },
        | Edit::ShowForm(form) => {
          let hidden = match form {
            | Form::Url => " \"$url\"",
            | Form::Authority => " \"$authority\"",
            | Form::Host => " \"$host\"",
            | Form::LowerCase => " \"$(tr '[:upper:]' '[:lower:]' <<< \"$ENDPOINT\")\"",
          };
          replace(&mut self.action_step(Command::Mask)["run"], hidden, "");
        },
        | Edit::AddCondition(command) => self.action_step(command)["if"] = json!("runner.os == 'Linux'"),
        | Edit::ExportAddress => {
          let export = "done\necho \"A=$ENDPOINT\" >> \"$GITHUB_ENV\"";
          replace(&mut self.action_step(Command::Mask)["run"], "done", export);
        },
        | Edit::IgnoreFailure(command) => self.action_step(command)["continue-on-error"] = json!(true),
        | Edit::DropFetch(job) => {
          let at = self.call_at(job);
          self.steps(job).remove(at);
        },
        | Edit::FetchLast(job) => {
          let at = self.call_at(job);
          let call = self.steps(job).remove(at);
          self.steps(job).push(call);
        },
        | Edit::TestFirst(job) => {
          // Where the reviewed job has its call, so behind the setup that other rules look at.
          let at = Self::reviewed().call_at(job);
          self.steps(job).insert(at, json!({ "run": "cargo test --locked -p fraktor-actor-kernel" }));
        },
        | Edit::ChangeCall(job) => {
          let at = self.call_at(job);
          self.steps(job)[at]["if"] = json!("runner.os == 'Linux'");
        },
        | Edit::SwapSecrets(job) => {
          let at = self.call_at(job);
          let call = self.steps(job)[at].as_object_mut().unwrap();
          if call.remove("with").is_none() {
            let inputs = [Input::Address, Input::KeyId, Input::SecretKey];
            let secrets = inputs.map(|input| (input.input(), own_runner_reads(input.secret())));
            call.insert("with".into(), json!(BTreeMap::from(secrets)));
          }
        },
        | Edit::RenameRead(job) => {
          let command = job.real().reading_command();
          for step in self.steps(job) {
            if step["run"].as_str().is_some_and(|run| run.contains(command)) {
              replace(&mut step["run"], command, " -- cargo test --other ");
            }
          }
        },
        | Edit::NameWriteKey(Workflow::Called) => {
          let steps = self.workflow(CI)["jobs"]["fast-gates"]["steps"].as_array_mut().unwrap();
          steps.push(json!({ "run": "true", "env": { "KEY": WRITE_KEY } }));
        },
        | Edit::NameWriteKey(Workflow::Caller) => {
          self.workflow(CALLER)["jobs"]["ci"]["secrets"]["KEY"] = json!(WRITE_KEY);
        },
        | Edit::ReadBesideCall => {
          let address = "${{ secrets.ITF_CACHE_S3_ENDPOINT }}";
          self.steps(Job::ItfMbt).push(json!({ "run": "true", "env": { "A": address } }));
        },
        | Edit::RequireSecret(input) => {
          self.workflow(CI)["on"]["workflow_call"]["secrets"][input.secret()]["required"] = json!(true);
        },
        | Edit::WithholdSecret(input) => {
          let secrets = self.workflow(CALLER)["jobs"]["ci"]["secrets"].as_object_mut().unwrap();
          secrets.remove(input.secret()).expect("the caller passes the secret");
        },
      }
    }
  }

  type Log = Rc<RefCell<Vec<Verdict>>>;

  struct Replay {
    root:    tempfile::TempDir,
    files:   Files,
    /// The edit that the command does not see.
    unseen:  Option<Edit>,
    verdict: Verdict,
    log:     Log,
  }

  impl Replay {
    fn judge(&self) -> Result<Verdict> {
      self.files.write(self.root.path())?;
      let output = cli(self.root.path()).output()?;
      let stderr = String::from_utf8_lossy(&output.stderr);
      match output.status.code() {
        | Some(0) => Ok(Verdict::Accepted),
        | Some(1) => {
          let first = stderr.lines().next().unwrap_or_default();
          let named = Rule::all().into_iter().find(|rule| rule.message() == first);
          Ok(Verdict::Refused(named.unwrap_or_else(|| panic!("check-workflows names no rule of the model: {stderr}"))))
        },
        | other => panic!("check-workflows ended with {other:?}: {stderr}"),
      }
    }
  }

  impl State<Replay> for View {
    fn from_driver(driver: &Replay) -> Result<Self> {
      Ok(Self { seen: Seen { verdict: driver.verdict } })
    }
  }

  impl Driver for Replay {
    type State = View;

    fn config() -> quint_connect::Config {
      quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
    }

    fn step(&mut self, step: &Step) -> Result {
      self.verdict = match step.action_taken.as_str() {
        | "Init" | "Restore" => {
          self.files = Files::reviewed();
          Verdict::NotJudged
        },
        | "Change" => {
          let edit = Edit::deserialize(step.nondet_picks.get("edit").cloned().expect("`Change` has an edit"))?;
          if self.unseen != Some(edit) {
            self.files.change(edit);
          }
          Verdict::NotJudged
        },
        | "Check" => self.judge()?,
        | other => panic!("unknown action `{other}`"),
      };
      self.log.borrow_mut().push(self.verdict);
      Ok(())
    }
  }

  /// Replays the named run, or random walks for `init`.
  fn play(name: &str, unseen: Option<Edit>) -> (Result<()>, Vec<Verdict>) {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
    assert!(replay(root.path(), "valid"), "the reviewed files must pass");
    let log = Log::default();
    let driver = Replay { root, files: Files::reviewed(), unseen, verdict: Verdict::NotJudged, log: Rc::clone(&log) };
    let test_name = format!("{MAIN} {name} without {unseen:?}");
    let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
    let result = if name == "init" {
      let (init, step) = (Some("init".into()), Some("step".into()));
      let (max_samples, max_steps) = (Some(4), Some(16));
      run_test(driver, Config {
        test_name,
        gen_config: RunConfig { spec, main, init, step, max_samples, max_steps, seed },
      })
    } else {
      run_test(driver, Config {
        test_name,
        gen_config: TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed },
      })
    };
    let log = log.borrow().clone();
    (result, log)
  }

  /// The step at which the command without the rule departs from the model, with the verdict that the
  /// model has there and the one that the command gives.
  fn divergence(run: &str, unseen: Edit) -> (usize, Verdict, Verdict) {
    let (clean, wanted) = play(run, None);
    clean.unwrap_or_else(|error| panic!("{run} must pass when every edit is seen: {error:#}"));
    let (result, log) = play(run, Some(unseen));
    let error = result.expect_err("an unseen edit must change the verdict");
    assert!(error.to_string().contains("State invariant failed"), "{unseen:?}: {error:#}");
    let step = log.len() - 1;
    (step, wanted[step], log[step])
  }

  #[test]
  fn replays_every_edit_and_random_walks() {
    // The run, the number of its states, and the number of its verdicts.
    const RUNS: [(&str, usize, usize); 8] = [
      ("reviewedFilesTest", 2, 1),
      ("eachActionEditTest", 130, 43),
      ("eachJobEditTest", 217, 72),
      ("eachWiringEditTest", 28, 9),
      (FIRST_BROKEN, 14, 6),
      ("returnedKeyTest", 5, 2),
      (LATER_JOBS, 24, 8),
      ("init", 68, 18),
    ];
    thread::scope(|scope| {
      for (name, states, verdicts) in RUNS {
        scope.spawn(move || {
          let (result, log) = play(name, None);
          result.unwrap_or_else(|error| panic!("{name} at {:?}: {error:#}", log.last()));
          let judged = log.iter().filter(|verdict| **verdict != Verdict::NotJudged).count();
          assert_eq!(log.len(), states, "{name}: states");
          assert!(judged >= verdicts, "{name}: {judged} verdicts of check-workflows, expected {verdicts}");
        });
      }
    });
  }

  #[test]
  fn accept_a_late_mask_diverges() {
    let wanted = Verdict::Refused(Rule::ActionCredentials);
    let seen = Verdict::Refused(Rule::TestBeforeFetch(Job::KernelNoStd));
    assert_eq!(divergence(FIRST_BROKEN, Edit::MaskLast), (6, wanted, seen));
  }

  #[test]
  fn accept_a_leaked_key_diverges() {
    let write_key = Edit::NameWriteKey(Workflow::Called);
    assert_eq!(divergence(FIRST_BROKEN, write_key), (2, Verdict::Refused(Rule::WriteKeyNamed), Verdict::Accepted));
    let build_key = Edit::ReadInput { command: Command::Build, input: Input::KeyId };
    assert_eq!(divergence(FIRST_BROKEN, build_key), (10, Verdict::Refused(Rule::ActionCredentials), Verdict::Accepted));
    let quint_key = Edit::ReadInput { command: Command::Install, input: Input::SecretKey };
    assert_eq!(divergence(FIRST_BROKEN, quint_key), (13, Verdict::Refused(Rule::ActionCredentials), Verdict::Accepted));
  }

  #[test]
  fn accept_a_fetch_after_the_tests_diverges() {
    let wanted = Verdict::Refused(Rule::TestBeforeFetch(Job::KernelNoStd));
    let seen = Verdict::Refused(Rule::WriteKeyNamed);
    assert_eq!(divergence(FIRST_BROKEN, Edit::FetchLast(Job::KernelNoStd)), (4, wanted, seen));
  }

  #[test]
  fn accept_a_later_job_without_its_fetch_diverges() {
    let later = [
      Job::CheckLints,
      Job::CheckTools,
      Job::Quint,
      Job::LinuxCoverage,
      Job::MutantsBaseline,
      Job::MutantsShards,
      Job::IgnoredTests,
    ];
    thread::scope(|scope| {
      for (at, job) in later.into_iter().enumerate() {
        scope.spawn(move || {
          let wanted = Verdict::Refused(Rule::TestBeforeFetch(job));
          let found = divergence(LATER_JOBS, Edit::DropFetch(job));
          assert_eq!(found, (3 * at + 2, wanted, Verdict::Accepted), "{job:?}");
        });
      }
    });
  }

  #[test]
  fn accept_a_secret_on_a_runner_of_github_diverges() {
    let wanted = Verdict::Refused(Rule::FetchChanged(Job::LinuxCoverage));
    let found = divergence(LATER_JOBS, Edit::SwapSecrets(Job::LinuxCoverage));
    assert_eq!(found, (23, wanted, Verdict::Accepted));
  }
}

/// Of the jobs of itf-cache-publish.yml, only the one without a secret may run npm and Quint, and
/// the one with the write keys takes its archive (#4205). Each weakened form is rejected for its
/// own reason.
#[cfg(unix)]
mod itf_cache_publish {
  use std::{collections::BTreeMap, fs, path::Path, thread};

  use serde_json::{json, Value};

  use super::{cli, replay};

  const FILE: &str = ".github/workflows/itf-cache-publish.yml";
  const USES: &str = "./.github/actions/itf-cache-fetch";
  const UNPACK: &str = "Unpack the traces that the checkout lacks";
  const MASK: &str = "Mask the bucket address";
  const UPLOAD: &str = "Upload the missing blobs and the snapshot";

  /// What was changed, the change, and the job and the rule that `check-workflows` must name.
  type Case = (&'static str, fn(&mut Value), &'static str);

  const FRAME: &str = "publish-s3: its guard, runner, environment, permissions, needs, or concurrency changed";
  const SECRETS: &str = "publish-s3: it may read only its reviewed secrets";
  const ACTIONS: &str = "publish-s3: it may use only its reviewed actions";
  const COMMANDS: &str = "publish-s3: its `xtask itf-cache` commands changed";
  const MASK_ORDER: &str = "publish-s3: it must mask the address of the bucket before any other step gets a secret";
  const STEPS: &str =
    "publish-s3: a job with the write keys may run only its reviewed steps in their order, and neither npm nor Quint";

  fn steps<'a>(doc: &'a mut Value, job: &str) -> &'a mut Vec<Value> {
    doc["jobs"][job]["steps"].as_array_mut().unwrap()
  }

  fn call_at(doc: &mut Value, job: &str) -> usize {
    steps(doc, job).iter().position(|step| step["uses"] == USES).expect("the job calls the action")
  }

  fn call<'a>(doc: &'a mut Value, job: &str) -> &'a mut Value {
    let at = call_at(doc, job);
    &mut steps(doc, job)[at]
  }

  /// The expression that reads `ITF_CACHE_S3_<name>`.
  fn reads(name: &str) -> Value {
    json!(format!("${{{{ secrets.ITF_CACHE_S3_{name} }}}}"))
  }

  /// The call with its three inputs, whose names follow from those of the variables.
  fn bucket_call() -> Value {
    let inputs = ["ENDPOINT", "ACCESS_KEY_ID", "SECRET_ACCESS_KEY"];
    let with = inputs.map(|name| (name.to_ascii_lowercase().replace('_', "-"), reads(name)));
    json!({ "uses": USES, "with": BTreeMap::from(with) })
  }

  /// The place of a named step of `publish-s3`.
  fn at(doc: &mut Value, name: &str) -> usize {
    steps(doc, "publish-s3").iter().position(|step| step["name"] == name).expect("the job has the step")
  }

  fn step<'a>(doc: &'a mut Value, name: &str) -> &'a mut Value {
    let at = at(doc, name);
    &mut steps(doc, "publish-s3")[at]
  }

  /// Puts `new` in front of a named step of `publish-s3`.
  fn insert(doc: &mut Value, name: &str, new: Value) {
    let at = at(doc, name);
    steps(doc, "publish-s3").insert(at, new);
  }

  fn append(doc: &mut Value, name: &str, line: &str) {
    let run = &mut step(doc, name)["run"];
    *run = json!(format!("{}\n{line}\n", run.as_str().unwrap().trim_end()));
  }

  const CASES: &[Case] = &[
    // What could bring npm or Quint to the write keys.
    ("the action without a secret", |d| insert(d, MASK, json!({ "uses": USES })), ACTIONS),
    ("the action with the read-only keys", |d| insert(d, UPLOAD, bucket_call()), SECRETS),
    ("Node.js", |d| insert(d, UNPACK, json!({ "uses": "actions/setup-node@v4" })), ACTIONS),
    ("npm without a secret", |d| insert(d, UNPACK, json!({ "run": "npm ci" })), STEPS),
    ("npm behind the mask", |d| insert(d, UPLOAD, json!({ "run": "npm ci --ignore-scripts" })), STEPS),
    (
      "npm with a write key",
      |d| insert(d, MASK, json!({ "run": "npm ci", "env": { "GIVEN": reads("RW_SECRET_ACCESS_KEY") } })),
      MASK_ORDER,
    ),
    ("Quint", |d| insert(d, UNPACK, json!({ "run": "node_modules/.bin/quint run x.qnt" })), STEPS),
    (
      "a generation with Quint",
      |d| {
        let run = "tools/xtask/target/debug/xtask itf-cache fetch --offline --generate-missing";
        insert(d, MASK, json!({ "run": run }));
      },
      COMMANDS,
    ),
    ("npm in the build", |d| append(d, "Build xtask", "npm ci"), STEPS),
    ("npm in the unpacking", |d| append(d, UNPACK, "npm ci"), STEPS),
    ("npm in the mask", |d| append(d, MASK, "npm ci"), STEPS),
    ("npm beside the upload", |d| append(d, UPLOAD, "npm ci"), STEPS),
    ("another shell", |d| step(d, UNPACK)["shell"] = json!("npx zx {0}"), STEPS),
    ("a step behind the upload", |d| steps(d, "publish-s3").push(json!({ "run": "npm ci" })), STEPS),
    // What could let the job take other traces than those of the archive.
    ("no archive to wait for", |d| drop(d["jobs"]["publish-s3"].as_object_mut().unwrap().remove("needs")), FRAME),
    ("another job to wait for", |d| d["jobs"]["publish-s3"]["needs"] = json!("publish-mirror"), FRAME),
    ("no download", |d| steps(d, "publish-s3").retain(|step| step["with"]["name"] != "itf-cache-snapshot"), ACTIONS),
    (
      "another artifact",
      |d| {
        let at = at(d, UNPACK) - 1;
        steps(d, "publish-s3")[at]["with"]["name"] = json!("other");
      },
      STEPS,
    ),
    (
      "an upload without the unpacking",
      |d| {
        let at = at(d, UNPACK);
        steps(d, "publish-s3").remove(at);
      },
      COMMANDS,
    ),
    (
      "the unpacking behind the mask",
      |d| {
        let (unpack, mask) = (at(d, UNPACK), at(d, MASK));
        steps(d, "publish-s3").swap(unpack, mask);
      },
      STEPS,
    ),
    (
      "the unpacking behind the upload",
      |d| {
        let at = at(d, UNPACK);
        let unpack = steps(d, "publish-s3").remove(at);
        steps(d, "publish-s3").push(unpack);
      },
      COMMANDS,
    ),
    (
      "an unpacking that may ask a source",
      |d| {
        let run = step(d, UNPACK)["run"].as_str().unwrap().replace(" --offline", "");
        step(d, UNPACK)["run"] = json!(run);
      },
      COMMANDS,
    ),
    ("an unpacking with a condition", |d| step(d, UNPACK)["if"] = json!("always()"), STEPS),
    ("another archive", |d| step(d, UNPACK)["env"]["SNAPSHOT"] = json!("/tmp"), STEPS),
    (
      "the whole checkout",
      |d| drop(steps(d, "publish-s3")[0]["with"].as_object_mut().unwrap().remove("sparse-checkout")),
      STEPS,
    ),
    // The job that runs npm and Quint gets no secret, and the one with the release runs neither.
    (
      "the keys on a runner of GitHub",
      |d| *call(d, "snapshot") = bucket_call(),
      "snapshot: it may read only its reviewed secrets",
    ),
    (
      "a token for the fetch",
      |d| call(d, "snapshot")["with"] = json!({ "token": "${{ github.token }}" }),
      "snapshot: it may use only its reviewed actions",
    ),
    (
      "a fetch with a condition",
      |d| call(d, "snapshot")["if"] = json!("github.event_name == 'push'"),
      "snapshot: it may use only its reviewed actions",
    ),
    (
      "a snapshot without a fetch before it",
      |d| {
        let at = call_at(d, "snapshot");
        steps(d, "snapshot").remove(at);
      },
      "snapshot: it may use only its reviewed actions",
    ),
    (
      "code of the repository beside the release",
      |d| steps(d, "publish-mirror").insert(0, json!({ "uses": USES })),
      "publish-mirror: it may use only its reviewed actions",
    ),
  ];

  /// The first line that `check-workflows` prints for the workflow after `edit`, if it refuses it.
  fn refusal(edit: impl Fn(&mut Value)) -> Option<String> {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
    assert!(replay(root.path(), "valid"), "the reviewed files must pass");
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(FILE);
    let mut doc: Value = pr_signal_yaml::parse(&fs::read(path).unwrap()).unwrap();
    edit(&mut doc);
    fs::write(root.path().join(FILE), doc.to_string()).unwrap();
    let output = cli(root.path()).output().unwrap();
    let first = String::from_utf8_lossy(&output.stderr).lines().next().unwrap_or_default().to_owned();
    (!output.status.success()).then_some(first)
  }

  #[test]
  fn neither_npm_nor_quint_comes_near_a_key() {
    assert_eq!(refusal(|_| ()), None);
    thread::scope(|scope| {
      for part in CASES.chunks(CASES.len().div_ceil(4)) {
        scope.spawn(move || {
          for (case, edit, reason) in part {
            assert_eq!(refusal(edit), Some(format!("itf-cache-publish.yml: {reason} (#4112)")), "{case}");
          }
        });
      }
    });
  }
}

mod job_continue_on_error {
  use std::{cell::RefCell, fs, io, rc::Rc};

  use quint_connect::{
    runner::{run_test, Config, RunConfig},
    Driver, Result, State, Step,
  };
  use serde::Deserialize;

  use super::{cli, mutate, replay, CI};

  #[derive(Deserialize)]
  #[serde(rename_all = "camelCase")]
  struct Edit {
    name:       String,
    yaml_value: String,
    at_job:     bool,
  }

  #[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
  struct Observation {
    visited: usize,
    status:  i32,
    job:     String,
  }

  struct Replay {
    root:           tempfile::TempDir,
    observed:       Rc<RefCell<Observation>>,
    ignore_job_key: bool,
  }

  impl State<Replay> for Observation {
    fn from_driver(driver: &Replay) -> Result<Self> {
      Ok(driver.observed.borrow().clone())
    }
  }

  impl Driver for Replay {
    type State = Observation;

    fn step(&mut self, step: &Step) -> Result {
      let picked = step.nondet_picks.get("edits").ok_or_else(|| io::Error::other("trace step did not pick edits"))?;
      let edits = Vec::<Edit>::deserialize(picked.clone())?;
      let mut ci = CI.to_owned();
      for Edit { name, yaml_value, at_job } in edits {
        if at_job {
          if !self.ignore_job_key {
            let header = format!("\n  {name}:\n");
            mutate(&mut ci, &header, &format!("{header}    continue-on-error: {yaml_value}\n"));
          }
        } else {
          let header = format!("      - name: {name}\n");
          let (_, after_header) =
            ci.split_once(&header).ok_or_else(|| io::Error::other(format!("missing step {name}")))?;
          let (fields, _) = after_header.split_once("\n      - ").unwrap_or((after_header, ""));
          let original = format!("{header}{fields}");
          let changed = original.replacen(
            "        continue-on-error: true",
            &format!("        continue-on-error: {yaml_value}"),
            1,
          );
          assert_ne!(changed, original, "step {name} must contain the exercised key");
          mutate(&mut ci, &original, &changed);
        }
      }
      let root = self.root.path();
      fs::write(root.join(".github/workflows/ci.yml"), ci)?;
      let output = cli(root).output()?;
      let stderr = String::from_utf8_lossy(&output.stderr);
      let job = stderr
        .lines()
        .next()
        .and_then(|line| line.strip_prefix("ci.yml: job "))
        .and_then(|line| line.strip_suffix(" must not set continue-on-error"))
        .unwrap_or_default();
      let status =
        output.status.code().ok_or_else(|| io::Error::other("check-workflows terminated without a status"))?;
      let mut observed = self.observed.borrow_mut();
      *observed = Observation { visited: observed.visited + 1, status, job: job.to_owned() };
      Ok(())
    }
  }

  fn run(ignore_job_key: bool) -> (Result<()>, Observation) {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
    assert!(replay(root.path(), "valid"), "prepare a passing ci.yml for the continue-on-error replay");
    let observed = Rc::new(RefCell::new(Observation::default()));
    let result = run_test(Replay { root, observed: Rc::clone(&observed), ignore_job_key }, Config {
      test_name:  "ci.yml job continue-on-error".into(),
      gen_config: RunConfig {
        spec:        "specs/workflows_policy.qnt".into(),
        main:        Some("workflows_policy_continue_on_error".into()),
        init:        None,
        step:        None,
        max_samples: Some(1),
        max_steps:   Some(6),
        seed:        "0x2220".into(),
      },
    });
    (result, Rc::try_unwrap(observed).unwrap().into_inner())
  }

  #[test]
  fn replays_job_key_policy() {
    let (result, last) = run(false);
    result.unwrap_or_else(|error| panic!("last continue-on-error observation {last:?}: {error:#}"));
    assert_eq!(last.visited, 7, "all seven continue-on-error cases must run");
  }

  #[test]
  fn rejects_ignored_job_key() {
    let (result, last) = run(true);
    let error = result.expect_err("the schedule-gate job's continue-on-error must change the verdict");
    assert!(
      error.to_string().contains("State invariant failed"),
      "step 1 schedule-gate must diverge in status and job name: {error:#}",
    );
    assert_eq!(
      (last.visited, last.status, last.job.as_str()),
      (2, 0, ""),
      "step 1 is the first divergence: schedule-gate was accepted without a diagnostic",
    );
  }
}

#[test]
fn rejects_declared_fixture_workflow_drift() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  let valid = &states[0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid Quint workflow");

  let marker = format!("      - name: {DECLARED_FIXTURES}\n");
  let next = "      # Keep this step last";
  let (before, tail) = CI.rsplit_once(&marker).unwrap();
  let (body, after) = tail.split_once(next).unwrap();
  for (scenario, replacement) in [
    ("missing", String::new()),
    ("skip", format!("{marker}{}", body.replacen(DECLARED_FIXTURES_IF, "false", 1))),
    ("failed", format!("{marker}        continue-on-error: true\n{body}")),
  ] {
    let state = states.iter().find(|state| state["scenario"] == scenario).unwrap();
    fs::write(root.path().join(".github/workflows/ci.yml"), format!("{before}{replacement}{next}{after}")).unwrap();
    let output = cli(root.path()).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    let reason =
      "ci.yml: quint-parts and quint must run live quint-connect MBT on schedule and workflow_dispatch only, and \
                  may not continue on error (QUINT_PARTS_IF, QUINT_IF, quint_job_structural)";
    assert_eq!(
      (output.status.code(), output.status.success(), stderr.lines().next()),
      (Some(1), state["accepted"].as_bool().unwrap(), Some(reason)),
      "{scenario} declared fixture check drift: {stderr}",
    );
    eprintln!("{scenario}: {reason}");
  }
}

#[test]
fn rejects_lost_cancellation() {
  assert_eq!(compare(Some(("cancelled", "complete"))), Err(13));
}

#[test]
fn rejects_lost_lean_queue() {
  assert_eq!(
    compare(Some(("lean-single", "valid"))),
    Err(53),
    "state 53 must diverge if the replay accepts a single pending slot for full proofs"
  );
}

#[test]
fn rejects_base_syn_drift() {
  assert_eq!(
    compare(Some(("base-syn-unpinned", "valid"))),
    Err(54),
    "state 54 must diverge if the replay accepts an unpinned schedule BaseSyn"
  );
  assert_eq!(
    compare(Some(("base-syn-other-events", "valid"))),
    Err(55),
    "state 55 must diverge if the replay accepts altered non-schedule BaseSyn selection"
  );
}

#[test]
fn base_syn_schedule_pins_github_sha_and_keeps_other_events_unchanged() {
  let ci: Value = pr_signal_yaml::parse(CI.as_bytes()).unwrap();
  let step =
    ci["jobs"]["check-lints"]["steps"].as_array().unwrap().iter().find(|s| s["id"] == "BaseSyn").expect("BaseSyn step");
  let expr = step["env"]["BASE_SHA"].as_str().expect("BASE_SHA env");
  assert_eq!(
    expr,
    "${{ inputs.syn-check-base || github.event.pull_request.base.sha || github.event.merge_group.base_sha || github.event.before || (github.event_name == 'schedule' && github.sha) || '' }}"
  );

  // Simulate GitHub Actions expression evaluation for every event type:
  let eval_base_sha =
    |event_name: &str, input_base: &str, pr_base: &str, mq_base: &str, push_before: &str, github_sha: &str| -> String {
      for candidate in [input_base, pr_base, mq_base, push_before] {
        if !candidate.is_empty() {
          return candidate.to_owned();
        }
      }
      if event_name == "schedule" {
        github_sha.to_owned()
      } else {
        String::new()
      }
    };

  // schedule pins to github.sha even when origin/main advances later:
  assert_eq!(eval_base_sha("schedule", "", "", "", "", "e132f4c1"), "e132f4c1");
  // pull_request, merge_group, push, workflow_dispatch, workflow_call remain unchanged:
  assert_eq!(eval_base_sha("pull_request", "", "pr_base", "", "", "head_sha"), "pr_base");
  assert_eq!(eval_base_sha("merge_group", "", "", "mq_base", "", "head_sha"), "mq_base");
  assert_eq!(eval_base_sha("push", "", "", "", "before_sha", "head_sha"), "before_sha");
  assert_eq!(eval_base_sha("workflow_dispatch", "explicit_base", "", "", "", "head_sha"), "explicit_base");
  assert_eq!(eval_base_sha("workflow_dispatch", "", "", "", "", "head_sha"), "");
  assert_eq!(eval_base_sha("workflow_call", "", "caller_pr_base", "", "", "head_sha"), "caller_pr_base");

  // Verify the BaseSyn shell fallback script does NOT fetch moving origin/main when BASE_SHA is pinned on schedule:
  let tmp = tempfile::tempdir().unwrap();
  let origin = tmp.path().join("origin.git");
  let work = tmp.path().join("work");
  assert!(Command::new("git").args(["init", "--bare", "-b", "main"]).arg(&origin).status().unwrap().success());
  assert!(Command::new("git").args(["init", "-b", "main"]).arg(&work).status().unwrap().success());
  let git_work = |args: &[&str]| {
    let out = Command::new("git")
      .current_dir(&work)
      .args(["-c", "user.name=Test", "-c", "user.email=test@example.com"])
      .args(args)
      .output()
      .unwrap();
    assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
  };
  git_work(&["remote", "add", "origin", origin.to_str().unwrap()]);
  fs::write(work.join("f.txt"), "v1\n").unwrap();
  git_work(&["add", "f.txt"]);
  git_work(&["commit", "-m", "v1"]);
  let older_sha = git_work(&["rev-parse", "HEAD"]);
  git_work(&["push", "origin", "main"]);
  fs::write(work.join("f.txt"), "v2\n").unwrap();
  git_work(&["commit", "-am", "v2"]);
  let newer_sha = git_work(&["rev-parse", "HEAD"]);
  git_work(&["push", "origin", "main"]);
  // Checkout older_sha (simulating scheduled run started at older_sha while origin/main moved to newer_sha):
  git_work(&["checkout", "--detach", &older_sha]);

  let resolve_script = r#"
base="$BASE_SHA"
if [[ -z "$base" || "$base" == 0000000000000000000000000000000000000000 ]]; then
  git fetch --no-tags --depth=1 origin main >/dev/null 2>&1
  base=$(git rev-parse FETCH_HEAD)
fi
printf '%s' "$base"
"#;
  let scheduled = Command::new("bash")
    .current_dir(&work)
    .env("BASE_SHA", eval_base_sha("schedule", "", "", "", "", &older_sha))
    .args(["-euo", "pipefail", "-c", resolve_script])
    .output()
    .unwrap();
  assert!(scheduled.status.success());
  assert_eq!(String::from_utf8(scheduled.stdout).unwrap(), older_sha, "schedule must stay pinned to older_sha");

  // Unpinned workflow_dispatch (empty syn-check-base) still resolves to moving origin/main (newer_sha):
  let dispatch = Command::new("bash")
    .current_dir(&work)
    .env("BASE_SHA", eval_base_sha("workflow_dispatch", "", "", "", "", &older_sha))
    .args(["-euo", "pipefail", "-c", resolve_script])
    .output()
    .unwrap();
  assert!(dispatch.status.success());
  assert_eq!(
    String::from_utf8(dispatch.stdout).unwrap(),
    newer_sha,
    "workflow_dispatch without input keeps origin/main"
  );
}

#[test]
fn rejects_rebound_makers_task() {
  assert_eq!(
    compare(Some(("make-rebound", "valid"))),
    Err(31),
    "state 31 must diverge if the replay accepts a rebound download task"
  );
}

#[test]
fn rejects_swallowed_syn_scan_status() {
  assert_eq!(
    compare(Some(("syn-swallowed", "valid"))),
    Err(45),
    "state 45 must diverge if the replay accepts a syn-check script that swallows the scan status"
  );
}

#[test]
fn rejects_syn_scan_that_swallows_only_violations() {
  assert_eq!(
    compare(Some(("syn-exit-one", "valid"))),
    Err(46),
    "state 46 must diverge if the replay accepts a syn-check script that swallows only exit 1"
  );
}

#[test]
fn rejects_cargo_mutant_missed_as_accepted() {
  assert_eq!(
    compare(Some(("cm-missed", "cm-valid"))),
    Err(69),
    "state 69 must diverge if the aggregate accepts a missed mutant"
  );
}

#[test]
fn rejects_cargo_mutant_timeout_as_missed() {
  assert_eq!(
    compare(Some(("cm-timeout", "cm-missed"))),
    Err(68),
    "state 68 must diverge if the aggregate reports a timeout as missed"
  );
}

#[test]
fn rejects_cargo_mutant_plan_over_budget_started() {
  assert_eq!(
    compare(Some(("cp-over-budget", "cp-edge-fits"))),
    Err(72),
    "state 72 must diverge if the plan starts shards that need 600s x 168 mutants"
  );
}

#[test]
fn rejects_cargo_mutant_unfiltered_mbt_started() {
  assert_eq!(
    compare(Some(("cp-unfiltered-mbt", "cp-mbt-wait"))),
    Err(79),
    "state 79 must diverge if the baseline starts an MBT run over every ignored replay"
  );
}

#[test]
fn rejects_cargo_mutant_short_mbt_timeout() {
  assert_eq!(
    compare(Some(("cp-mbt-wait", "cp-edge-fits"))),
    Err(80),
    "state 80 must diverge if an MBT run gets a timeout below its 600s wait at factor 3"
  );
}

#[test]
fn rejects_cargo_mutant_failed_shard_unnamed() {
  assert_eq!(
    compare(Some(("cm-shard-failed-rerun", "cm-valid"))),
    Err(77),
    "state 77 must diverge if the aggregate accepts a shard artifact that recorded exit 1"
  );
}

#[test]
fn rejects_cargo_mutant_all_unviable_accepted() {
  assert_eq!(
    compare(Some(("cm-all-unviable", "cm-valid"))),
    Err(71),
    "state 71 must diverge if the aggregate accepts a run whose every mutant was unviable"
  );
}

#[test]
fn rejects_cargo_mutant_shards_job_result_ignored() {
  assert_eq!(
    compare(Some(("cm-shards-failure", "cm-valid"))),
    Err(58),
    "state 58 must diverge if the aggregate accepts complete artifacts from a failed shards job"
  );
}

#[test]
fn rejects_cargo_mutant_offset_shards_summed() {
  assert_eq!(
    compare(Some(("cm-offset", "cm-valid"))),
    Err(66),
    "state 66 must diverge if the aggregate sums a short and a long shard into a balanced total"
  );
}

#[test]
fn rejects_cargo_mutant_exit_code_ignored() {
  assert_eq!(
    compare(Some(("cm-exit-mismatch", "cm-valid"))),
    Err(67),
    "state 67 must diverge if the aggregate accepts exit 2 with no missed mutant"
  );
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
  let step = "      - name: ignored tests\n";
  let shards = "the shards differ from IGNORED_TEST_SHARDS (#3177)";
  let every_shard = "every shard must run and propagate failures";
  for (from, to, diagnostic) in [
    (" --no-fail-fast", String::new(), "ignored tests requires cargo test --no-fail-fast"),
    (step, format!("{step}        if: false\n"), "ignored tests has an unexpected condition"),
    (step, format!("{step}        continue-on-error: true\n"), "ignored tests must propagate failures"),
    ("fail-fast: false", "fail-fast: true".into(), "a failing shard must not cancel the others"),
    ("    timeout-minutes: 45\n", "    timeout-minutes: 45\n    if: false\n".into(), every_shard),
    ("    timeout-minutes: 45\n", "    timeout-minutes: 45\n    continue-on-error: true\n".into(), every_shard),
    ("              -p fraktor-remote-kernel\n", String::new(), shards),
    ("              --exclude fraktor-remote\n", "              --exclude fraktor-edge-kernel\n".into(), shards),
    ("              --features fraktor-actor/tokio\n", String::new(), shards),
    (
      "          - shard: persistence-typed\n            selection: -p 'fraktor-persistence-typed*'\n",
      String::new(),
      shards,
    ),
    // Cargo only warns about an `--exclude` that matches nothing, so a selector that differs must fail here.
    ("--exclude 'fraktor-persistence-typed*'", "--exclude 'fraktor-persistence-tpyed*'".into(), shards),
    ("--exclude 'fraktor-persistence-typed*'", "--exclude fraktor-persistence-typed".into(), shards),
    ("-p 'fraktor-persistence-typed*'", "-p fraktor-persistence-typed*".into(), shards),
  ] {
    assert_eq!(original.matches(from).count(), 1, "{from}");
    fs::write(&path, original.replace(from, &to)).unwrap();
    let output = cli(root.path()).output().unwrap();
    let reason = format!("ignored-tests.yml: {diagnostic}");
    assert_eq!(
      (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
      (Some(1), Some(reason.as_str())),
      "{from}"
    );
  }
}

#[test]
fn rejects_draft_routing_drift() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  let timeout = "timeout-minutes: 10\n    permissions:\n      contents: read\n    outputs:\n      no-std-reentry:";
  let marker = "endsWith(github.event.workflow_run.display_title, ' Ready')";
  for (file, from, to) in [
    ("ci.yml", "  pr-ci-jobs:\n", "  pr-ci-jobs:\n    continue-on-error: true\n"),
    ("ci.yml", timeout, &timeout.replacen("10", "5", 1)),
    ("ci.yml", "-p pr-readiness-domain -p xtask-domain", "-p xtask-domain"),
    (
      "ci.yml",
      "        run: PATH=\"$PWD/node_modules/.bin:$PATH\" cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test pr_readiness",
      "        run: PATH=\"$PWD/node_modules/.bin:$PATH\" cargo test --locked --manifest-path tools/xtask/Cargo.toml -p xtask --test workflows",
    ),
    ("pr-readiness-tests.yml", "  push:\n    branches: [main]", "  push:"),
    ("requirements-trace.yml", "on:\n  pull_request:", "on:\n  push:\n  pull_request:"),
    ("ledger-domain-differential.yml", "  workflow_dispatch:", "  push:\n  workflow_dispatch:"),
    ("pr-readiness-tests.yml", "github.event.pull_request.draft == false", "true"),
    ("requirements-trace.yml", ", ready_for_review", ""),
    ("ledger-domain-differential.yml", "github.event.pull_request.draft == false", "true"),
    ("codeql.yml", "github.event.pull_request.draft == false", "true"),
    ("codspeed.yml", "(github.event.pull_request.draft == false &&", "(true &&"),
    ("labeler.yml", marker, "true"),
    ("security.yml", "PR #{0} {1}", "PR #{0} [{1}]"),
    ("quint-verify.yml", "PR #{0} {1}", "PR #{0} [{1}]"),
    ("security.yml", "&& 'Draft'", "&& 'Ready'"),
    ("quint-verify.yml", "&& 'Draft'", "&& 'Ready'"),
    ("quint-result-record.yml", marker, "true"),
    ("docs-ci.yml", "RUN_HYGIENE: ${{ needs.detect-doc-changes.outputs.run_docs_hygiene }}", "RUN_HYGIENE: 'false'"),
  ] {
    let path = workflows.join(file);
    let original = fs::read_to_string(&path).unwrap();
    let mut changed = original.clone();
    mutate(&mut changed, from, to);
    fs::write(&path, changed).unwrap();
    let output = cli(root.path()).output().unwrap();
    let reason = if from == "  pr-ci-jobs:\n" {
      "ci.yml: job pr-ci-jobs must not set continue-on-error".to_owned()
    } else {
      format!("Draft routing changed in {file}")
    };
    assert_eq!(
      (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
      (Some(1), Some(reason.as_str())),
      "{file} accepted {to} in place of {from}"
    );
    fs::write(path, original).unwrap();
  }
}

#[test]
fn rejects_increased_cargo_parallelism() {
  let trace: Value = serde_json::from_str(include_str!("workflows_policy.json")).unwrap();
  let valid = &trace["states"][0];
  let root = tempfile::tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  assert_eq!(replay(root.path(), valid["scenario"].as_str().unwrap()), valid["accepted"], "valid workflow");
  for (command, injected, step) in [
    (
      "cargo test --locked --release --manifest-path tools/kernel-loom-tests/Cargo.toml",
      "cargo test -j3 --locked --release --manifest-path tools/kernel-loom-tests/Cargo.toml",
      "kernel loom tests (#1915)",
    ),
    (
      "cargo test --locked --manifest-path tools/lock-discipline-trial/Cargo.toml",
      "cargo test -j3 --locked --manifest-path tools/lock-discipline-trial/Cargo.toml",
      "lock discipline trial (#1286,",
    ),
    (
      "cargo check -p fraktor-actor --no-default-features --features test-support",
      "cargo check -j3 -p fraktor-actor --no-default-features --features test-support",
      "no-test-support verify (#440)",
    ),
  ] {
    let changed = CI.replacen(command, injected, 1);
    assert_ne!(changed, CI, "{command}");
    fs::write(root.path().join(".github/workflows/ci.yml"), changed).unwrap();
    let output = cli(root.path()).output().unwrap();
    let reason = format!("expected reviewed step: {step}");
    assert_eq!(
      (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next()),
      (Some(1), Some(reason.as_str())),
    );
  }
  // Removing ./.github/actions/cargo-build-jobs from any guarded job must also be rejected.
  let mut ci_doc: Value = pr_signal_yaml::parse(CI.as_bytes()).unwrap();
  for job_name in [
    "check",
    "check-tests-workspace",
    "check-loom",
    "check-lints",
    "check-lints-build",
    "check-tools",
    "merge-group-preflight",
    "merge-group-tests",
    "fast-gates",
    "fast-gates-aislop",
    "quint",
    "no-std-reentry",
    "kernel-no-std",
  ] {
    let mut mutated = ci_doc.clone();
    let steps = mutated["jobs"][job_name]["steps"].as_array_mut().unwrap();
    let before_len = steps.len();
    steps.retain(|s| s["uses"] != "./.github/actions/cargo-build-jobs");
    assert_eq!(steps.len() + 1, before_len, "{job_name} must wire ./.github/actions/cargo-build-jobs");
    fs::write(root.path().join(".github/workflows/ci.yml"), mutated.to_string()).unwrap();
    if matches!(job_name, "fast-gates" | "fast-gates-aislop") {
      let mut smoke_doc: Value = pr_signal_yaml::parse(SMOKE.as_bytes()).unwrap();
      smoke_doc["jobs"][job_name]["steps"]
        .as_array_mut()
        .unwrap()
        .retain(|s| s["uses"] != "./.github/actions/cargo-build-jobs");
      fs::write(root.path().join(".github/workflows/main-smoke.yml"), smoke_doc.to_string()).unwrap();
    }
    let output = cli(root.path()).output().unwrap();
    if matches!(job_name, "fast-gates" | "fast-gates-aislop") {
      fs::write(root.path().join(".github/workflows/main-smoke.yml"), SMOKE).unwrap();
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let expected = format!("expected ./.github/actions/cargo-build-jobs before Cargo steps in job {job_name}");
    assert_eq!(output.status.code(), Some(1), "{job_name} accepted missing cargo-build-jobs: {stderr}");
    assert!(stderr.lines().any(|line| line == expected), "{job_name}: expected {expected:?}, got {stderr}");
  }
  // Weakening divisor on merge-group-preflight (e.g., divisor: '1') must be rejected.
  let pre_steps = ci_doc["jobs"]["merge-group-preflight"]["steps"].as_array_mut().unwrap();
  let step = pre_steps.iter_mut().find(|s| s["uses"] == "./.github/actions/cargo-build-jobs").unwrap();
  step["with"]["divisor"] = json!("1");
  fs::write(root.path().join(".github/workflows/ci.yml"), ci_doc.to_string()).unwrap();
  let output = cli(root.path()).output().unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "merge-group-preflight accepted divisor=1: {stderr}");
  assert!(
    stderr.lines().any(|line| line == "expected ./.github/actions/cargo-build-jobs before Cargo steps in job merge-group-preflight"),
    "{stderr}"
  );
}

/// The committed stand-in for `nproc` and `sysctl`, which prints `$MOCK_CORES`.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
#[cfg(unix)]
const CORE_COUNT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/cargo-build-jobs-stubs/core-count");

#[cfg(unix)]
fn run_cargo_build_jobs_action(
  script: &str,
  tool: Option<(&str, &str)>,
  mem_gib: Option<u64>,
  [divisor, min_jobs, max_jobs]: [&str; 3],
  limits: &[(&str, &str)],
  extra_env: &[(&str, &str)],
) -> (Option<i32>, String, String, String, String) {
  let dir = tempfile::tempdir().unwrap();
  let bin = dir.path().join("bin");
  fs::create_dir(&bin).unwrap();
  let awk = std::env::split_paths(&std::env::var_os("PATH").unwrap())
    .map(|d| d.join("awk"))
    .find(|p| p.is_file())
    .expect("awk on PATH");
  symlink(awk, bin.join("awk")).unwrap();
  if let Some((name, _)) = tool {
    symlink(CORE_COUNT, bin.join(name)).unwrap();
  }
  let meminfo = dir.path().join("meminfo");
  let meminfo_arg = if let Some(gib) = mem_gib {
    let kib = gib * 1024 * 1024;
    fs::write(&meminfo, format!("MemTotal:       {kib} kB\nMemAvailable:   {kib} kB\n")).unwrap();
    meminfo.to_string_lossy().into_owned()
  } else {
    dir.path().join("missing-meminfo").to_string_lossy().into_owned()
  };
  // Without this directory the test would read the limits of the container that runs it.
  let cgroup = dir.path().join("cgroup");
  fs::create_dir(&cgroup).unwrap();
  for (file, text) in limits {
    fs::write(cgroup.join(file), text).unwrap();
  }
  let gh_env = dir.path().join("github_env");
  let gh_out = dir.path().join("github_output");
  fs::write(&gh_env, "").unwrap();
  fs::write(&gh_out, "").unwrap();
  let mut cmd = Command::new("/bin/bash");
  cmd
    .args(["-c", script])
    .env_clear()
    .env("PATH", &bin)
    .env("MOCK_CORES", tool.map_or("", |(_, output)| output))
    .env("DIVISOR", divisor)
    .env("MIN_JOBS", min_jobs)
    .env("MAX_JOBS", max_jobs)
    .env("CARGO_BUILD_JOBS_MEMINFO", &meminfo_arg)
    .env("CARGO_BUILD_JOBS_CGROUP", &cgroup)
    .env("GITHUB_ENV", &gh_env)
    .env("GITHUB_OUTPUT", &gh_out);
  for (k, v) in extra_env {
    cmd.env(k, v);
  }
  let out = cmd.output().unwrap();
  (
    out.status.code(),
    String::from_utf8_lossy(&out.stdout).into_owned(),
    String::from_utf8_lossy(&out.stderr).into_owned(),
    fs::read_to_string(&gh_env).unwrap(),
    fs::read_to_string(&gh_out).unwrap(),
  )
}

#[cfg(unix)]
#[test]
fn cargo_build_jobs_action_computes_bounded_parallelism() {
  let action_yaml = include_str!("../../../.github/actions/cargo-build-jobs/action.yml");
  let action: Value = pr_signal_yaml::parse(action_yaml.as_bytes()).unwrap();
  let script = action["runs"]["steps"][0]["run"].as_str().expect("composite run script");

  for (label, tool, mem_gib, divisor, extra, expected) in [
    ("4c/16G default", Some(("nproc", "4")), Some(16), "4", &[][..], "2"),
    ("24c/60G default", Some(("nproc", "24")), Some(60), "4", &[][..], "6"),
    ("32c/61G default", Some(("nproc", "32")), Some(61), "4", &[][..], "8"),
    ("32c/4G low-mem auto-brake", Some(("nproc", "32")), Some(4), "4", &[][..], "2"),
    ("32c/1G extreme low-mem", Some(("nproc", "32")), Some(1), "4", &[][..], "2"),
    ("24c/60G fraktor-mq divisor=3", Some(("nproc", "24")), Some(60), "3", &[][..], "8"),
    ("macos sysctl 12c no meminfo", Some(("sysctl", "12")), None, "4", &[][..], "3"),
    ("windows NUMBER_OF_PROCESSORS=20", None, None, "4", &[("NUMBER_OF_PROCESSORS", "20")][..], "5"),
    ("no core tool fallback", None, None, "4", &[][..], "2"),
    ("override valid=5", Some(("nproc", "32")), Some(61), "4", &[("FRAKTOR_CARGO_JOBS", "5")][..], "5"),
    ("override throttle=1", Some(("nproc", "32")), Some(61), "4", &[("FRAKTOR_CARGO_JOBS", "1")][..], "1"),
    ("override clamped to max=8", Some(("nproc", "32")), Some(61), "4", &[("FRAKTOR_CARGO_JOBS", "99")][..], "8"),
    (
      "override huge integer clamped",
      Some(("nproc", "32")),
      Some(61),
      "4",
      &[("FRAKTOR_CARGO_JOBS", "999999999999999999999")][..],
      "8",
    ),
    ("empty override uses auto", Some(("nproc", "24")), Some(60), "4", &[("FRAKTOR_CARGO_JOBS", "")][..], "6"),
  ] {
    let (code, stdout, stderr, env_file, out_file) =
      run_cargo_build_jobs_action(script, tool, mem_gib, [divisor, "2", "8"], &[], extra);
    assert_eq!(code, Some(0), "{label}: stderr={stderr}");
    assert_eq!(env_file.trim(), format!("CARGO_BUILD_JOBS={expected}"), "{label}");
    assert_eq!(out_file.trim(), format!("jobs={expected}"), "{label}");
    assert!(stdout.contains(&format!("-> CARGO_BUILD_JOBS={expected}")), "{label}: stdout={stdout}");
  }

  for bad_override in ["0", "-2", "abc", "08", "4; echo bad"] {
    let (code, _, stderr, env_file, out_file) =
      run_cargo_build_jobs_action(script, Some(("nproc", "24")), Some(60), ["4", "2", "8"], &[], &[("FRAKTOR_CARGO_JOBS", bad_override)]);
    assert_eq!(code, Some(1), "invalid override {bad_override:?} must fail closed");
    assert!(stderr.contains("invalid FRAKTOR_CARGO_JOBS"), "{bad_override:?}: {stderr}");
    assert!(env_file.is_empty() && out_file.is_empty(), "{bad_override:?} must not write env/output");
  }

  for (divisor, min_jobs, max_jobs) in [("0", "2", "8"), ("4", "9", "8"), ("4", "2", "abc")] {
    let (code, _, stderr, env_file, out_file) =
      run_cargo_build_jobs_action(script, Some(("nproc", "24")), Some(60), [divisor, min_jobs, max_jobs], &[], &[]);
    assert_eq!(code, Some(1), "invalid inputs ({divisor}, {min_jobs}, {max_jobs}) must fail closed");
    assert!(stderr.contains("cargo-build-jobs:"), "{stderr}");
    assert!(env_file.is_empty() && out_file.is_empty(), "invalid inputs must not write env/output");
  }
}

/// A runner in a container sees the cores and the memory of its host. The limits of the container
/// are in its cgroup, and a build that ignores them gets killed.
#[cfg(unix)]
#[test]
fn cargo_build_jobs_action_stays_within_the_limits_of_the_container() {
  let action_yaml = include_str!("../../../.github/actions/cargo-build-jobs/action.yml");
  let action: Value = pr_signal_yaml::parse(action_yaml.as_bytes()).unwrap();
  let script = action["runs"]["steps"][0]["run"].as_str().expect("composite run script");
  const NINE_GIB: &str = "9663676416\n";

  for (label, cores, mem_gib, limits, extra, expected) in [
    ("32c host, 3.5c and 9G", "32", 42, &[("cpu.max", "350000 100000\n"), ("memory.max", NINE_GIB)][..], &[][..], "4"),
    ("24c host, 2.8c and 9G", "24", 48, &[("cpu.max", "280000 100000\n"), ("memory.max", NINE_GIB)][..], &[][..], "3"),
    ("memory limit alone", "32", 61, &[("memory.max", NINE_GIB)][..], &[][..], "4"),
    ("CPU limit alone", "32", 61, &[("cpu.max", "500000 100000\n")][..], &[][..], "5"),
    ("whole CPUs", "32", 61, &[("cpu.max", "300000 100000\n")][..], &[][..], "3"),
    ("no limit set", "32", 61, &[("cpu.max", "max 100000\n"), ("memory.max", "max\n")][..], &[][..], "8"),
    (
      "limits above the share of the host",
      "24",
      60,
      &[("cpu.max", "2000000 100000\n"), ("memory.max", "68719476736\n")][..],
      &[][..],
      "6",
    ),
    (
      "host short of memory",
      "32",
      4,
      &[("cpu.max", "800000 100000\n"), ("memory.max", "34359738368\n")][..],
      &[][..],
      "2",
    ),
    (
      "never below min_jobs",
      "32",
      61,
      &[("cpu.max", "50000 100000\n"), ("memory.max", "1073741824\n")][..],
      &[][..],
      "2",
    ),
    (
      "an override is the choice of the operator",
      "32",
      61,
      &[("memory.max", NINE_GIB)][..],
      &[("FRAKTOR_CARGO_JOBS", "7")][..],
      "7",
    ),
  ] {
    let (code, stdout, stderr, env_file, out_file) =
      run_cargo_build_jobs_action(script, Some(("nproc", cores)), Some(mem_gib), ["4", "2", "8"], limits, extra);
    assert_eq!(code, Some(0), "{label}: stderr={stderr}");
    assert_eq!(env_file.trim(), format!("CARGO_BUILD_JOBS={expected}"), "{label}: {stdout}");
    assert_eq!(out_file.trim(), format!("jobs={expected}"), "{label}");
    assert!(!stdout.contains("::warning::"), "{label}: {stdout}");
  }

  // A limit that is there but cannot be read may be a small one.
  for (file, text) in [
    ("cpu.max", ""),
    ("cpu.max", "\n"),
    ("cpu.max", "280000\n"),
    ("cpu.max", "280000 0\n"),
    ("cpu.max", "0 100000\n"),
    ("cpu.max", "-1 100000\n"),
    ("cpu.max", "280000 100000 1\n"),
    ("cpu.max", "max\n"),
    ("cpu.max", "9999999999999999999999 100000\n"),
    ("memory.max", ""),
    ("memory.max", "0\n"),
    ("memory.max", "9G\n"),
    ("memory.max", "max 1\n"),
    ("memory.max", "9999999999999999999999\n"),
  ] {
    let (code, stdout, stderr, env_file, out_file) =
      run_cargo_build_jobs_action(script, Some(("nproc", "32")), Some(61), ["4", "2", "8"], &[(file, text)], &[]);
    assert_eq!(code, Some(0), "{file}={text:?}: stderr={stderr}");
    assert_eq!((env_file.trim(), out_file.trim()), ("CARGO_BUILD_JOBS=2", "jobs=2"), "{file}={text:?}: {stdout}");
    let warning = format!("::warning::cargo-build-jobs: cannot read the limit in {file}, using min_jobs (2)");
    assert!(stdout.lines().any(|line| line == warning), "{file}={text:?}: {stdout}");
  }
}
