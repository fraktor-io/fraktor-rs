// SPDX-License-Identifier: Apache-2.0
//! Real-path 1:1 MBT replay of `tools/xtask/specs/workflow_runner_allowlist.qnt` (#1814).
//!
//! Every trace state is replayed twice: through `workflows_domain::runner_allowlist_verdict` and
//! through the real `xtask check-workflows` binary on an uncontracted workflow
//! `.github/workflows/zz-probe-uncontracted.yml` matching the reproduction cases of #1814.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex, OnceLock,
  },
  thread,
};

use serde_json::Value;
use tempfile::TempDir;
use workflows_domain::{classify_runner_label, runner_allowlist_verdict, JobRunnerShape, RunnerAllowlistVerdict};

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .current_dir(env!("CARGO_MANIFEST_DIR"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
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

fn prepare_repo_copy() -> TempDir {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let root = tempfile::tempdir().unwrap();
  let dir = root.path().join(".github/workflows");
  fs::create_dir_all(&dir).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let entry = entry.unwrap();
    if entry.path().is_file() {
      fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
  }
  for action in ["cargo-make", "itf-cache-fetch"] {
    fs::create_dir_all(root.path().join(".github/actions").join(action)).unwrap();
  }
  for file in
    ["Makefile.toml", ".github/actions/cargo-make/action.yml", ".github/actions/itf-cache-fetch/action.yml"]
  {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  fs::create_dir(root.path().join("scripts")).unwrap();
  symlink(repo.join("scripts/select_check_pr_jobs.py"), root.path().join("scripts/select_check_pr_jobs.py")).unwrap();
  for file in ["scripts/check_pr.sh", "scripts/syn_check.sh", "scripts/check_fast_gates.sh", "Cargo.toml", "Cargo.lock"] {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  for path in ["crates", "examples", "tools"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  root
}

fn shape_from_state(current: &Value) -> JobRunnerShape {
  match current["kind"].as_str().unwrap() {
    | "reusable-workflow" => JobRunnerShape::ReusableWorkflow,
    | "literal" => JobRunnerShape::Literal(classify_runner_label(current["label"].as_str().unwrap())),
    | "matrix" => JobRunnerShape::Matrix {
      non_empty:  current["matrixNonEmpty"].as_bool().unwrap(),
      all_hosted: current["matrixAllHosted"].as_bool().unwrap(),
    },
    | "unresolved" => JobRunnerShape::Unresolved,
    | other => panic!("unexpected runner kind in trace: {other}"),
  }
}

fn verdict_code(verdict: RunnerAllowlistVerdict) -> &'static str {
  match verdict {
    | RunnerAllowlistVerdict::Allowed => "allowed",
    | RunnerAllowlistVerdict::Rejected => "rejected",
  }
}

fn probe_workflow_yaml(case_name: &str) -> String {
  match case_name {
    | "ubuntu-latest" | "ubuntu-24.04" | "windows-latest" | "macos-latest" | "fraktor-pr" | "fraktor-mq" => {
      format!(
        "name: Probe\non:\n  pull_request:\npermissions: {{}}\njobs:\n  probe:\n    runs-on: {case_name}\n    steps:\n      - run: echo ok\n"
      )
    },
    | "matrix-hosted" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-latest]\n    runs-on: ${{ matrix.os }}\n    steps:\n      - run: echo ok\n".into()
    },
    | "reusable-workflow" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    uses: ./.github/workflows/ignored-tests.yml\n".into()
    },
    | "label-array-no-self-hosted" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    runs-on: [linux, fraktor, fraktor-pr]\n    steps:\n      - run: echo ok\n".into()
    },
    | "matrix-self-hosted" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    strategy:\n      matrix:\n        runner:\n          - [self-hosted, linux, fraktor, fraktor-pr]\n    runs-on: ${{ matrix.runner }}\n    steps:\n      - run: echo ok\n".into()
    },
    | "control-self-hosted-array" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    runs-on: [self-hosted, linux, fraktor, fraktor-pr]\n    steps:\n      - run: echo ok\n".into()
    },
    | "matrix-empty" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    strategy:\n      matrix:\n        os: []\n    runs-on: ${{ matrix.os }}\n    steps:\n      - run: echo ok\n".into()
    },
    | "unknown-expr" => {
      "name: Probe\non:\n  pull_request:\npermissions: {}\njobs:\n  probe:\n    runs-on: ${{ inputs.runner }}\n    steps:\n      - run: echo ok\n".into()
    },
    | other => panic!("unexpected case name in trace: {other}"),
  }
}

fn cli_cache() -> &'static Mutex<BTreeMap<String, &'static str>> {
  static CACHE: OnceLock<Mutex<BTreeMap<String, &'static str>>> = OnceLock::new();
  CACHE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn prewarm_cli(cases: &[&str]) {
  let cache = cli_cache();
  let missing: Vec<&str> = {
    let guard = cache.lock().unwrap();
    cases
      .iter()
      .copied()
      .collect::<BTreeSet<_>>()
      .into_iter()
      .filter(|case_name| !guard.contains_key(*case_name))
      .collect()
  };
  if missing.is_empty() {
    return;
  }
  let _ = xtask();
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8)).min(missing.len());
  let entries: Mutex<Vec<(String, &'static str)>> = Mutex::new(Vec::new());
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| {
        let root = prepare_repo_copy();
        loop {
          let idx = next.fetch_add(1, Ordering::Relaxed);
          let Some(&case_name) = missing.get(idx) else {
            break;
          };
          let verdict = observe_cli_uncached(root.path(), case_name);
          entries.lock().unwrap().push((case_name.to_owned(), verdict));
        }
      });
    }
  });
  let mut guard = cache.lock().unwrap();
  for (case_name, verdict) in entries.into_inner().unwrap() {
    guard.insert(case_name, verdict);
  }
}

fn observe_cli_uncached(root: &Path, case_name: &str) -> &'static str {
  let probe_path = root.join(".github/workflows/zz-probe-uncontracted.yml");
  fs::write(&probe_path, probe_workflow_yaml(case_name)).unwrap();
  let output = Command::new(xtask()).current_dir(root).arg("check-workflows").output().unwrap();
  fs::remove_file(&probe_path).unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  if output.status.success() {
    "allowed"
  } else {
    assert!(
      stderr.contains("runner or event contract changed in zz-probe-uncontracted.yml"),
      "unexpected check-workflows failure for {case_name}: {stderr}"
    );
    "rejected"
  }
}

fn observe_cli(root: &Path, case_name: &str) -> &'static str {
  let cache = cli_cache();
  if let Some(&verdict) = cache.lock().unwrap().get(case_name) {
    return verdict;
  }
  let verdict = observe_cli_uncached(root, case_name);
  cache.lock().unwrap().insert(case_name.to_owned(), verdict);
  verdict
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:      usize,
  action:    String,
  case_name: String,
  field:     &'static str,
  expected:  String,
  actual:    String,
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint workflow_runner_allowlist trace");
  let states = trace["allowlistTest"].as_array().unwrap();
  let cases: Vec<&str> = states.iter().map(|s| s["current"]["name"].as_str().unwrap()).collect();
  prewarm_cli(&cases);
  let root = prepare_repo_copy();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let expected = state["result"].as_str().unwrap();
    let current = &state["current"];
    let case_name = current["name"].as_str().unwrap();
    let shape = shape_from_state(current);
    let domain = verdict_code(runner_allowlist_verdict(shape));
    if domain != expected {
      return Err(Divergence {
        step,
        action: action.into(),
        case_name: case_name.into(),
        field: "result",
        expected: expected.into(),
        actual: domain.into(),
      });
    }
    let observed = observe_cli(root.path(), case_name);
    if observed != expected {
      return Err(Divergence {
        step,
        action: action.into(),
        case_name: case_name.into(),
        field: "result",
        expected: expected.into(),
        actual: observed.into(),
      });
    }
  }
  Ok(())
}

#[test]
fn replays_workflow_runner_allowlist_trace() {
  assert_eq!(replay(include_str!("data/workflow_runner_allowlist_traces.json")), Ok(()));
}

#[test]
fn accept_fraktor_pr_diverges() {
  assert_eq!(
    replay(include_str!("data/workflow_runner_allowlist_accept_fraktor_pr_traces.json")),
    Err(Divergence {
      step:      6,
      action:    "step".into(),
      case_name: "fraktor-pr".into(),
      field:     "result",
      expected:  "allowed".into(),
      actual:    "rejected".into(),
    })
  );
}

#[test]
fn accept_label_array_diverges() {
  assert_eq!(
    replay(include_str!("data/workflow_runner_allowlist_accept_label_array_traces.json")),
    Err(Divergence {
      step:      7,
      action:    "step".into(),
      case_name: "label-array-no-self-hosted".into(),
      field:     "result",
      expected:  "allowed".into(),
      actual:    "rejected".into(),
    })
  );
}

#[test]
fn accept_matrix_self_hosted_diverges() {
  assert_eq!(
    replay(include_str!("data/workflow_runner_allowlist_accept_matrix_self_hosted_traces.json")),
    Err(Divergence {
      step:      8,
      action:    "step".into(),
      case_name: "matrix-self-hosted".into(),
      field:     "result",
      expected:  "allowed".into(),
      actual:    "rejected".into(),
    })
  );
}

#[test]
fn accept_fraktor_mq_diverges() {
  assert_eq!(
    replay(include_str!("data/workflow_runner_allowlist_accept_fraktor_mq_traces.json")),
    Err(Divergence {
      step:      9,
      action:    "step".into(),
      case_name: "fraktor-mq".into(),
      field:     "result",
      expected:  "allowed".into(),
      actual:    "rejected".into(),
    })
  );
}

#[test]
fn workflow_route_rejects_unrouted_non_hosted_job() {
  let root = prepare_repo_copy();
  let ci_path = root.path().join(".github/workflows/ci.yml");
  let original = fs::read_to_string(&ci_path).unwrap();
  for (case_name, snippet) in [
    ("fraktor-pr", "  probe-unrouted:\n    runs-on: fraktor-pr\n    steps:\n      - run: echo ok\n"),
    (
      "label-array-no-self-hosted",
      "  probe-unrouted:\n    runs-on: [linux, fraktor, fraktor-pr]\n    steps:\n      - run: echo ok\n",
    ),
    (
      "matrix-self-hosted",
      "  probe-unrouted:\n    strategy:\n      matrix:\n        runner:\n          - [self-hosted, linux, fraktor, fraktor-pr]\n    runs-on: ${{ matrix.runner }}\n    steps:\n      - run: echo ok\n",
    ),
    ("fraktor-mq", "  probe-unrouted:\n    runs-on: fraktor-mq\n    steps:\n      - run: echo ok\n"),
  ] {
    fs::write(&ci_path, format!("{original}\n{snippet}")).unwrap();
    let output = Command::new(xtask()).current_dir(root.path()).arg("check-workflows").output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
      !output.status.success()
        && stderr.contains("ci.yml: job probe-unrouted can take a self-hosted runner without a row in the workflow routing table (#1319)"),
      "expected workflow_route rejection for {case_name}, got status={:?}, stderr={stderr}",
      output.status.code(),
    );
  }
}
