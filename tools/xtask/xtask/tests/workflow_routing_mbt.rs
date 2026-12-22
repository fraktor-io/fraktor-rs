// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::Value;
use workflows_domain::{
  holds, route, rules, takes_self_hosted, DispatchRunner, Draft, Event, Hourly, Job, Origin, Os, Phase, Run, Runner,
};

// The CI workflow replay package and xtask both run this test.
fn xtask(root: &Path, args: &[String]) -> Output {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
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
  Command::new(binary).args(args).current_dir(root).output().unwrap()
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

const FIELDS: [&str; 8] = ["event", "draft", "origin", "phase", "dispatch", "os", "hourly", "job"];

fn pick<T: Copy>(names: &[(&str, T)], value: &Value) -> T {
  let value = value.as_str().unwrap();
  names.iter().find(|(name, _)| *name == value).map(|(_, v)| *v).unwrap_or_else(|| panic!("unknown value {value}"))
}

/// The runner `workflows_domain::route` chooses for the run of one trace state, in the trace's
/// spelling.
fn decide(state: &Value) -> &'static str {
  let run = &state["current"];
  let chosen = route(
    Run {
      event:    pick(
        &[
          ("pull_request", Event::PullRequest),
          ("merge_group", Event::MergeGroup),
          ("push", Event::Push),
          ("schedule", Event::Schedule),
          ("workflow_dispatch", Event::Dispatch),
        ],
        &run["event"],
      ),
      draft:    pick(&[("draft", Draft::Draft), ("ready", Draft::Ready)], &run["draft"]),
      origin:   pick(&[("same-repository", Origin::SameRepository), ("fork", Origin::Fork)], &run["origin"]),
      phase:    pick(&[("before-ready", Phase::BeforeReady), ("after-ready", Phase::AfterReady)], &run["phase"]),
      dispatch: pick(&[("ubuntu-latest", DispatchRunner::Hosted), ("fraktor", DispatchRunner::Pool)], &run["dispatch"]),
      os:       pick(&[("linux", Os::Linux), ("macos", Os::Macos)], &run["os"]),
      hourly:   pick(&[("none", Hourly::Absent), ("trusted", Hourly::Trusted)], &run["hourly"]),
    },
    pick(
      &[
        ("entry", Job::Entry),
        ("gate", Job::Gate),
        ("fast-gates", Job::FastGates),
        ("heavy", Job::Heavy),
        ("quint", Job::Quint),
        ("host-link", Job::HostLink),
        ("quint-full", Job::QuintFull),
        ("lean-proofs", Job::LeanProofs),
      ],
      &run["job"],
    ),
  );
  match chosen {
    | Runner::UbuntuLatest => "ubuntu-latest",
    | Runner::Ubuntu2404 => "ubuntu-24.04",
    | Runner::MatrixOs => "matrix.os",
    | Runner::PrPool => "fraktor-pr",
    | Runner::QueuePool => "fraktor-mq",
    | Runner::SharedPool => "fraktor",
    | Runner::LeanPool => "fraktor-lean",
  }
}

fn replay() -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/workflow_routing.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 126);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["runner"].as_str().unwrap();
    let domain = decide(state);
    if domain != expected {
      return Err(Divergence {
        step,
        action,
        field: "domain",
        expected: expected.to_owned(),
        actual: domain.to_owned(),
      });
    }
    let mut args = vec!["workflow-route".to_owned()];
    args.extend(FIELDS.iter().map(|field| format!("{field}={}", state["current"][*field].as_str().unwrap())));
    let output = xtask(Path::new("."), &args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let actual = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    if actual != expected {
      return Err(Divergence { step, action, field: "runner", expected: expected.to_owned(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_workflow_routing_trace() {
  assert_eq!(replay(), Ok(()));
}

/// Runs `check-workflows` on a copy of the repository's workflows in which `edit` rewrote the
/// `runs-on` of `job` in `file`, and returns its exit code and first line.
fn reject(file: &str, job: &str, edit: impl Fn(&str) -> String) -> (Option<i32>, String) {
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  let repo = manifest.ancestors().find(|dir| dir.join(".github/workflows").is_dir()).unwrap();
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let path = entry.unwrap().path();
    if path.is_file() {
      fs::copy(&path, workflows.join(path.file_name().unwrap())).unwrap();
    }
  }
  fs::create_dir_all(root.path().join(".github/actions/cargo-make")).unwrap();
  for file in ["Makefile.toml", ".github/actions/cargo-make/action.yml"] {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  symlink(repo.join("scripts"), root.path().join("scripts")).unwrap();
  // check-workflows runs scripts/syn_check.sh on this tree, which scans every crate of the repository (#1873).
  fs::copy(repo.join("Cargo.toml"), root.path().join("Cargo.toml")).unwrap();
  for path in ["crates", "examples", "tools", "Cargo.lock"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  let baseline = xtask(root.path(), &["check-workflows".to_owned()]);
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let path = workflows.join(file);
  let text = fs::read_to_string(&path).unwrap();
  let marker = format!("\n  {job}:\n");
  let (before, after) = text.split_once(&marker).unwrap();
  let start = after.find("    runs-on: ").unwrap();
  let end = start + after[start..].find("\n    timeout-minutes:").unwrap();
  let changed = edit(&after[start..end]);
  assert_ne!(changed, after[start..end], "{file}: {job}");
  fs::write(&path, format!("{before}{marker}{}{changed}{}", &after[..start], &after[end..])).unwrap();
  let output = xtask(root.path(), &["check-workflows".to_owned()]);
  (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next().unwrap_or("").to_owned())
}

/// The runner the Quint trace expects for the first pull request state with these inputs.
fn trace_runner(draft: &str, origin: &str, job: &str) -> String {
  let trace: Value = serde_json::from_str(include_str!("data/workflow_routing.json")).unwrap();
  let state = trace["states"]
    .as_array()
    .unwrap()
    .iter()
    .find(|state| {
      let run = &state["current"];
      run["event"] == "pull_request" && run["draft"] == draft && run["origin"] == origin && run["job"] == job
    })
    .unwrap_or_else(|| panic!("no trace state for {draft} {origin} {job}"));
  state["runner"].as_str().unwrap().to_owned()
}

/// The runner the Quint trace expects for a heavy job of the manual run with this `hourly`.
fn trace_dispatch_runner(hourly: &str) -> String {
  let trace: Value = serde_json::from_str(include_str!("data/workflow_routing.json")).unwrap();
  let state = trace["states"]
    .as_array()
    .unwrap()
    .iter()
    .find(|state| {
      let run = &state["current"];
      run["event"] == "workflow_dispatch" && run["hourly"] == hourly && run["job"] == "heavy"
    })
    .unwrap_or_else(|| panic!("no trace state for a {hourly} dispatch"));
  state["runner"].as_str().unwrap().to_owned()
}

// A person can set `inputs.hourly` on main, so the route also asks who started the run.
#[test]
fn rejects_an_hourly_route_that_trusts_any_actor() {
  assert_eq!(trace_dispatch_runner("none"), "ubuntu-latest", "an untrusted dispatch stays hosted in the model");
  assert_eq!(trace_dispatch_runner("trusted"), "fraktor-pr", "the trusted hourly dispatch takes the pool in the model");
  let actor_guard = " && github.triggering_actor == 'github-actions[bot]'";
  assert_eq!(
    reject("ci.yml", "check-tests", |runs_on| runs_on.replacen(actor_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests runs-on is not the heavy route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

// GitHub Actions can dispatch a branch, so the route also asks for main.
#[test]
fn rejects_an_hourly_route_that_trusts_any_ref() {
  assert_eq!(trace_dispatch_runner("none"), "ubuntu-latest", "an untrusted dispatch stays hosted in the model");
  let ref_guard = " && github.ref == 'refs/heads/main'";
  assert_eq!(
    reject("ci.yml", "check-tests", |runs_on| runs_on.replacen(ref_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests runs-on is not the heavy route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

#[test]
fn rejects_a_fork_routed_to_the_pool() {
  assert_eq!(trace_runner("ready", "fork", "fast-gates"), "ubuntu-latest", "a fork stays hosted in the model");
  let fork_guard = "\n        && github.event.pull_request.head.repo.full_name == github.repository";
  assert_eq!(
    reject("ci.yml", "fast-gates", |runs_on| runs_on.replacen(fork_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job fast-gates runs-on is not the fast-gates route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

#[test]
fn rejects_a_draft_heavy_job_routed_to_the_pool() {
  assert_eq!(trace_runner("draft", "same-repository", "heavy"), "ubuntu-latest", "a Draft stays hosted in the model");
  let draft_guard = "\n        && !github.event.pull_request.draft";
  assert_eq!(
    reject("ci.yml", "check-tests", |runs_on| runs_on.replacen(draft_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests runs-on is not the heavy route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

#[test]
fn rejects_a_required_heavy_job_moved_back_to_hosted() {
  assert_eq!(
    trace_runner("ready", "same-repository", "heavy"),
    "fraktor-pr",
    "a Ready heavy job takes the pool in the model"
  );
  assert_eq!(
    reject("ci.yml", "check-lints", |_| "    runs-on: ubuntu-latest".to_owned()),
    (
      Some(1),
      "ci.yml: job check-lints runs-on is not the heavy route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

#[test]
fn rejects_an_entry_job_moved_to_the_pool() {
  assert_eq!(
    trace_runner("ready", "same-repository", "entry"),
    "ubuntu-latest",
    "an entry job stays on GitHub's runners in the model"
  );
  assert_eq!(
    reject("ci.yml", "pr-ci-jobs", |_| "    runs-on: [self-hosted, linux, fraktor, fraktor-pr]".to_owned()),
    (Some(1), "ci.yml: job pr-ci-jobs runs-on is not the entry route of the workflow routing table (#1319)".to_owned()),
  );
}

// The YAML is rendered from `rules`; the Lean theorems are about `route`. They must agree on every
// input.
const JOBS: [Job; 8] =
  [Job::Entry, Job::Gate, Job::FastGates, Job::Heavy, Job::Quint, Job::HostLink, Job::QuintFull, Job::LeanProofs];

fn runs() -> Vec<Run> {
  let mut all = vec![];
  for event in [Event::PullRequest, Event::MergeGroup, Event::Push, Event::Schedule, Event::Dispatch] {
    for draft in [Draft::Draft, Draft::Ready] {
      for origin in [Origin::SameRepository, Origin::Fork] {
        for phase in [Phase::BeforeReady, Phase::AfterReady] {
          for dispatch in [DispatchRunner::Hosted, DispatchRunner::Pool] {
            for os in [Os::Linux, Os::Macos] {
              for hourly in [Hourly::Absent, Hourly::Trusted] {
                all.push(Run { event, draft, origin, phase, dispatch, os, hourly });
              }
            }
          }
        }
      }
    }
  }
  all
}

#[test]
fn rendered_rules_choose_the_routed_runner() {
  for run in runs() {
    for job in JOBS {
      let chosen = rules(job).iter().find(|(when, _)| holds(*when, run)).map(|(_, runner)| *runner);
      assert_eq!(chosen, Some(route(run, job)), "{run:?} {job:?}");
    }
  }
}

#[test]
fn routes_keep_forks_drafts_and_light_jobs_hosted_and_send_ready_heavy_jobs_to_the_pools() {
  for run in runs() {
    for job in [Job::Entry, Job::Gate] {
      assert_eq!(route(run, job), Runner::UbuntuLatest, "{run:?} {job:?}");
    }
  }
  for run in runs().into_iter().filter(|run| run.event == Event::PullRequest) {
    for job in JOBS {
      if run.origin == Origin::Fork || run.draft == Draft::Draft {
        assert!(!takes_self_hosted(run, job), "{run:?} {job:?}");
      }
    }
    if run.origin == Origin::SameRepository && run.draft == Draft::Ready {
      for job in [Job::FastGates, Job::Heavy, Job::LeanProofs] {
        assert!(takes_self_hosted(run, job), "{run:?} {job:?}");
      }
    }
  }
  let ready = Run {
    event:    Event::PullRequest,
    draft:    Draft::Ready,
    origin:   Origin::SameRepository,
    phase:    Phase::AfterReady,
    dispatch: DispatchRunner::Hosted,
    os:       Os::Macos,
    hourly:   Hourly::Absent,
  };
  assert_eq!(route(ready, Job::HostLink), Runner::MatrixOs);
}

#[test]
fn lean_proofs_take_the_lean_pool_except_for_forks_and_drafts() {
  for run in runs() {
    let expected = match (run.event, run.origin, run.draft) {
      | (Event::PullRequest, Origin::Fork, _) | (Event::PullRequest, _, Draft::Draft) => Runner::Ubuntu2404,
      | _ => Runner::LeanPool,
    };
    assert_eq!(route(run, Job::LeanProofs), expected, "{run:?}");
  }
}
