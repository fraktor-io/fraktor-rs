// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of `tools/xtask/specs/workflow_routing.qnt` (#1319).
use std::{
  cell::RefCell,
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{Command, Output},
  rc::Rc,
  sync::OnceLock,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, State, Step,
};
use serde::Deserialize;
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

fn spec_path() -> String {
  let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
  let direct = manifest_dir.join("specs/workflow_routing.qnt");
  let path = if direct.is_file() { direct } else { manifest_dir.join("../specs/workflow_routing.qnt") };
  path.to_string_lossy().into_owned()
}

/// One run of one job, in the spelling of the model and of the `workflow-route` command.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Case {
  event:    String,
  draft:    String,
  origin:   String,
  phase:    String,
  dispatch: String,
  os:       String,
  hourly:   String,
  job:      String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  index:   usize,
  current: Case,
  runner:  String,
}

/// `event`, `draft`, `origin`, `phase`, `dispatch` and `hourly` of the model's event payloads, in
/// its order.
const PAYLOADS: [[&str; 6]; 14] = [
  ["pull_request", "draft", "same-repository", "before-ready", "ubuntu-latest", "none"],
  ["pull_request", "draft", "same-repository", "after-ready", "ubuntu-latest", "none"],
  ["pull_request", "draft", "fork", "before-ready", "ubuntu-latest", "none"],
  ["pull_request", "draft", "fork", "after-ready", "ubuntu-latest", "none"],
  ["pull_request", "ready", "same-repository", "before-ready", "ubuntu-latest", "none"],
  ["pull_request", "ready", "same-repository", "after-ready", "ubuntu-latest", "none"],
  ["pull_request", "ready", "fork", "before-ready", "ubuntu-latest", "none"],
  ["pull_request", "ready", "fork", "after-ready", "ubuntu-latest", "none"],
  ["merge_group", "ready", "same-repository", "after-ready", "ubuntu-latest", "none"],
  ["push", "ready", "same-repository", "after-ready", "ubuntu-latest", "none"],
  ["schedule", "ready", "same-repository", "after-ready", "ubuntu-latest", "none"],
  ["workflow_dispatch", "ready", "same-repository", "after-ready", "ubuntu-latest", "none"],
  ["workflow_dispatch", "ready", "same-repository", "after-ready", "fraktor", "none"],
  ["workflow_dispatch", "ready", "same-repository", "after-ready", "ubuntu-latest", "trusted"],
];
/// The model's job rows, `job` and `os`, in its order.
const ROWS: [[&str; 2]; 11] = [
  ["entry", "linux"],
  ["gate", "linux"],
  ["fast-gates", "linux"],
  ["heavy", "linux"],
  ["quint", "linux"],
  ["host-link", "linux"],
  ["host-link", "macos"],
  ["quint-full", "linux"],
  ["lean-proofs", "linux"],
  ["light", "linux"],
  ["light-queue", "linux"],
];
const CASES: usize = PAYLOADS.len() * ROWS.len();

fn case(index: usize) -> Case {
  let [event, draft, origin, phase, dispatch, hourly] = PAYLOADS[index / ROWS.len()].map(str::to_owned);
  let [job, os] = ROWS[index % ROWS.len()].map(str::to_owned);
  Case { event, draft, origin, phase, dispatch, os, hourly, job }
}

fn pick<T: Copy>(names: &[(&str, T)], value: &str) -> T {
  names.iter().find(|(name, _)| *name == value).map(|(_, v)| *v).unwrap_or_else(|| panic!("unknown value {value}"))
}

/// The runner `decide` chooses for `case`, in the model's spelling.
fn chosen(decide: fn(Run, Job) -> Runner, case: &Case) -> &'static str {
  let run = Run {
    event:    pick(
      &[
        ("pull_request", Event::PullRequest),
        ("merge_group", Event::MergeGroup),
        ("push", Event::Push),
        ("schedule", Event::Schedule),
        ("workflow_dispatch", Event::Dispatch),
      ],
      &case.event,
    ),
    draft:    pick(&[("draft", Draft::Draft), ("ready", Draft::Ready)], &case.draft),
    origin:   pick(&[("same-repository", Origin::SameRepository), ("fork", Origin::Fork)], &case.origin),
    phase:    pick(&[("before-ready", Phase::BeforeReady), ("after-ready", Phase::AfterReady)], &case.phase),
    dispatch: pick(&[("ubuntu-latest", DispatchRunner::Hosted), ("fraktor", DispatchRunner::Pool)], &case.dispatch),
    os:       pick(&[("linux", Os::Linux), ("macos", Os::Macos)], &case.os),
    hourly:   pick(&[("none", Hourly::Absent), ("trusted", Hourly::Trusted)], &case.hourly),
  };
  let job = pick(
    &[
      ("entry", Job::Entry),
      ("gate", Job::Gate),
      ("fast-gates", Job::FastGates),
      ("heavy", Job::Heavy),
      ("quint", Job::Quint),
      ("host-link", Job::HostLink),
      ("quint-full", Job::QuintFull),
      ("lean-proofs", Job::LeanProofs),
      ("light", Job::Light),
      ("light-queue", Job::LightQueue),
    ],
    &case.job,
  );
  match decide(run, job) {
    | Runner::UbuntuLatest => "ubuntu-latest",
    | Runner::Ubuntu2404 => "ubuntu-24.04",
    | Runner::MatrixOs => "matrix.os",
    | Runner::PrPool => "fraktor-pr",
    | Runner::QueuePool => "fraktor-mq",
    | Runner::SharedPool => "fraktor",
    | Runner::LeanPool => "fraktor-lean",
    | Runner::LightPool => "fraktor-light",
  }
}

struct Replay {
  decide: fn(Run, Job) -> Runner,
  views:  Rc<RefCell<Vec<View>>>,
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> quint_connect::Result<Self> {
    Ok(driver.views.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, _step: &Step) -> quint_connect::Result<()> {
    let index = self.views.borrow().len();
    let current = case(index);
    let runner = chosen(self.decide, &current).to_owned();
    self.views.borrow_mut().push(View { index, current, runner });
    Ok(())
  }
}

/// Replays every case of the model through `decide` and stops at the first case where they differ,
/// which is then the last view.
fn replay(decide: fn(Run, Job) -> Runner) -> (quint_connect::Result<()>, Vec<View>) {
  let views = Rc::<RefCell<Vec<View>>>::default();
  let result = run_test(Replay { decide, views: Rc::clone(&views) }, Config {
    test_name:  "workflow routing".into(),
    gen_config: RunConfig {
      spec:        spec_path(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(CASES - 1),
      seed:        "0x1319".into(),
    },
  });
  let views = views.borrow().clone();
  (result, views)
}

#[test]
fn replays_workflow_routing_trace() {
  let (result, views) = replay(route);
  result.unwrap_or_else(|error| panic!("the route diverges from the model at {:?}: {error:#}", views.last()));
  assert_eq!(views.len(), CASES, "every case of the model is replayed");
  for View { index, current, runner } in &views {
    let Case { event, draft, origin, phase, dispatch, os, hourly, job } = current;
    let args = [
      "workflow-route".to_owned(),
      format!("event={event}"),
      format!("draft={draft}"),
      format!("origin={origin}"),
      format!("phase={phase}"),
      format!("dispatch={dispatch}"),
      format!("os={os}"),
      format!("hourly={hourly}"),
      format!("job={job}"),
    ];
    let output = xtask(Path::new("."), &args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), runner, "case {index} {current:?}: printed runner");
  }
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
  for action in ["cargo-make", "itf-cache-fetch"] {
    fs::create_dir_all(root.path().join(".github/actions").join(action)).unwrap();
  }
  for file in
    ["Makefile.toml", ".github/actions/cargo-make/action.yml", ".github/actions/itf-cache-fetch/action.yml"]
  {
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

/// The runner the model expects for the first case that `wanted` accepts.
fn model_runner(wanted: impl Fn(&Case) -> bool) -> String {
  let (result, views) = replay(route);
  result.unwrap_or_else(|error| panic!("the route diverges from the model at {:?}: {error:#}", views.last()));
  views.into_iter().find(|view| wanted(&view.current)).expect("the model has the case").runner
}

/// The runner the Quint trace expects for the first pull request state with these inputs.
fn trace_runner(draft: &str, origin: &str, job: &str) -> String {
  model_runner(|run| run.event == "pull_request" && run.draft == draft && run.origin == origin && run.job == job)
}

/// The runner the Quint trace expects for a heavy job of the manual run with this `hourly`.
fn trace_dispatch_runner(hourly: &str) -> String {
  model_runner(|run| run.event == "workflow_dispatch" && run.hourly == hourly && run.job == "heavy")
}

// A person can set `inputs.hourly` on main, so the route also asks who started the run.
#[test]
fn rejects_an_hourly_route_that_trusts_any_actor() {
  assert_eq!(trace_dispatch_runner("none"), "ubuntu-latest", "an untrusted dispatch stays hosted in the model");
  assert_eq!(trace_dispatch_runner("trusted"), "fraktor-pr", "the trusted hourly dispatch takes the pool in the model");
  let actor_guard = " && github.triggering_actor == 'github-actions[bot]'";
  assert_eq!(
    reject("ci.yml", "check-tests-workspace", |runs_on| runs_on.replacen(actor_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests-workspace runs-on is not the heavy route of the workflow routing table (#1319)"
        .to_owned()
    ),
  );
}

// GitHub Actions can dispatch a branch, so the route also asks for main.
#[test]
fn rejects_an_hourly_route_that_trusts_any_ref() {
  assert_eq!(trace_dispatch_runner("none"), "ubuntu-latest", "an untrusted dispatch stays hosted in the model");
  let ref_guard = " && github.ref == 'refs/heads/main'";
  assert_eq!(
    reject("ci.yml", "check-tests-workspace", |runs_on| runs_on.replacen(ref_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests-workspace runs-on is not the heavy route of the workflow routing table (#1319)"
        .to_owned()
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
    reject("ci.yml", "check-tests-workspace", |runs_on| runs_on.replacen(draft_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests-workspace runs-on is not the heavy route of the workflow routing table (#1319)"
        .to_owned()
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

// The route before #2616: a merge group waited for the proofs behind the pull request runners.
#[test]
fn rejects_merge_group_lean_proofs_routed_to_the_lean_pool() {
  let lean_pool_in_a_merge_group = |run: Run, job: Job| match (run.event, job) {
    | (Event::MergeGroup, Job::LeanProofs) => Runner::LeanPool,
    | _ => route(run, job),
  };
  let (result, views) = replay(lean_pool_in_a_merge_group);
  let error = result.expect_err("the model must reject the Lean pool in a merge group");
  let last = views.last().unwrap();
  assert_eq!(
    (last.index, last.current.event.as_str(), last.current.job.as_str(), last.runner.as_str()),
    (96, "merge_group", "lean-proofs", "fraktor-lean"),
    "first divergence: {error:#}"
  );
  let queue_rule = "github.event_name == 'merge_group'\n        \
                    && fromJSON('[\"self-hosted\", \"linux\", \"fraktor-mq\"]')\n        || ";
  assert_eq!(
    reject("lean-verify.yml", "verify", |runs_on| runs_on.replacen(queue_rule, "", 1)),
    (
      Some(1),
      "lean-verify.yml: job verify runs-on is not the lean-proofs route of the workflow routing table (#1319)"
        .to_owned()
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
    reject("quint-verify.yml", "changes", |_| "    runs-on: [self-hosted, linux, fraktor, fraktor-pr]".to_owned()),
    (
      Some(1),
      "quint-verify.yml: job changes runs-on is not the entry route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

// `pr-ci-jobs` runs the pull request's own scripts, so a fork must never take the light pool
// (#3094).
#[test]
fn rejects_a_fork_routed_to_the_light_pool() {
  let light_pool_for_forks = |run: Run, job: Job| match (run.event, run.draft, run.origin, job) {
    | (Event::PullRequest, Draft::Ready, Origin::Fork, Job::Light) => Runner::LightPool,
    | _ => route(run, job),
  };
  let (result, views) = replay(light_pool_for_forks);
  let error = result.expect_err("the model must reject a fork on the light pool");
  let last = views.last().unwrap();
  assert_eq!(
    (last.index, last.current.origin.as_str(), last.current.job.as_str(), last.runner.as_str()),
    (75, "fork", "light", "fraktor-light"),
    "first divergence: {error:#}"
  );
  let fork_guard = "\n        && github.event.pull_request.head.repo.full_name == github.repository";
  for (file, job) in [("ci.yml", "pr-ci-jobs"), ("main-pr-ci.yml", "gate")] {
    assert_eq!(
      reject(file, job, |runs_on| runs_on.replacen(fork_guard, "", 1)),
      (Some(1), format!("{file}: job {job} runs-on is not the light route of the workflow routing table (#1319)")),
    );
  }
}

// A merge group never takes GitHub's runners for its light jobs, or a full hosted queue stalls it
// (#3094).
#[test]
fn rejects_a_merge_group_light_job_moved_back_to_hosted() {
  let hosted_light_jobs = |run: Run, job: Job| match (run.event, job) {
    | (Event::MergeGroup, Job::LightQueue) => Runner::UbuntuLatest,
    | _ => route(run, job),
  };
  let (result, views) = replay(hosted_light_jobs);
  let error = result.expect_err("the model must reject a hosted light job in a merge group");
  let last = views.last().unwrap();
  assert_eq!(
    (last.index, last.current.event.as_str(), last.current.job.as_str(), last.runner.as_str()),
    (98, "merge_group", "light-queue", "ubuntu-latest"),
    "first divergence: {error:#}"
  );
  // The last three are the jobs that CI Success waits for and that GitHub's queue held up (#3396).
  for (file, job) in [
    ("docs-ci.yml", "gate"),
    ("lean-verify.yml", "changes"),
    ("lean-verify.yml", "gate"),
    ("pr-readiness-tests.yml", "readiness-tests"),
  ] {
    assert_eq!(
      reject(file, job, |_| "    runs-on: ubuntu-latest".to_owned()),
      (
        Some(1),
        format!("{file}: job {job} runs-on is not the light-queue route of the workflow routing table (#1319)")
      ),
    );
  }
}

// The YAML is rendered from `rules`; the Lean theorems are about `route`. They must agree on every
// input.
const JOBS: [Job; 10] = [
  Job::Entry,
  Job::Gate,
  Job::FastGates,
  Job::Heavy,
  Job::Quint,
  Job::HostLink,
  Job::QuintFull,
  Job::LeanProofs,
  Job::Light,
  Job::LightQueue,
];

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
fn routes_keep_forks_drafts_entries_and_gates_hosted_and_send_ready_heavy_jobs_to_the_pools() {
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

// The light pool has 4 GiB of memory, so a heavy job there runs out of it (#3094).
#[test]
fn only_light_jobs_take_the_light_pool() {
  for run in runs() {
    let ready = (run.event, run.draft, run.origin) == (Event::PullRequest, Draft::Ready, Origin::SameRepository);
    for job in JOBS {
      let expected = match job {
        | Job::Light => run.event == Event::MergeGroup || ready,
        | Job::LightQueue => run.event == Event::MergeGroup,
        | _ => false,
      };
      assert_eq!(route(run, job) == Runner::LightPool, expected, "{run:?} {job:?}");
    }
  }
}

#[test]
fn lean_proofs_take_the_lean_pool_except_for_merge_groups_forks_and_drafts() {
  for run in runs() {
    let expected = match (run.event, run.origin, run.draft) {
      | (Event::PullRequest, Origin::Fork, _) | (Event::PullRequest, _, Draft::Draft) => Runner::Ubuntu2404,
      | (Event::MergeGroup, ..) => Runner::QueuePool,
      | _ => Runner::LeanPool,
    };
    assert_eq!(route(run, Job::LeanProofs), expected, "{run:?}");
  }
}
