// SPDX-License-Identifier: Apache-2.0
mod changed_files;
mod limits;
mod pr_runner_counts;
mod queued_runs;
mod reconcile_options;
mod refresh_need;
mod resource_refresh;
mod review_config;
mod runner_pages;

use std::collections::BTreeMap;

pub use changed_files::{ChangedFiles, ReadyFiles};
use draft_ready_domain::{
  admission::{
    classify_ready_slot, exempt, free_pr_runners, BackpressureLimit, Budget, DynamicWipInput, Priority, ReadySlot,
    RunnerHeadroomLimit, Verdict,
  },
  review_gate::{review_gate_allows_promotion, reviewer_check_is_terminal_ok, ReviewGateInput, ReviewerCheckState},
  skip_policy::{
    allow_ci_success_tag_skip, allow_route_skip, allow_veil_spec_skip, draft_evidence_allows, draft_workflow_end,
    CheckEnd, CiSuccessTagKind, DraftEvidence, RouteJobKind, WorkflowOriginCounts,
  },
};
pub use limits::Limits;
pub use pr_runner_counts::PrRunnerCounts;
pub use queued_runs::{count_queued_heavy_runs, queued_page, HEAVY_WORKFLOW_PATHS};
pub use reconcile_options::ReconcileOptions;
pub use refresh_need::RefreshNeed;
pub use resource_refresh::ResourceRefresh;
pub use review_config::{ReviewConfig, DEFAULT_REQUIRED_REVIEWERS, KNOWN_AUTOMATED_REVIEWERS};
pub use runner_pages::{RunnerPages, MAX_RUNNER_PAGES, PR_RUNNER_LABEL, RUNNERS_PER_PAGE};
use serde_json::{json, Value};

pub type Nodes = BTreeMap<String, Value>;

#[derive(Debug, PartialEq)]
pub struct Snapshot {
  pub pr: Value,
  pub labels: Nodes,
  pub checks: Nodes,
  pub threads: Nodes,
}

// What a Ready head needs. `draft_evidence` says what a Draft head needs. Quint Verify no longer runs
// on a pull request (it runs hourly on main), so neither of its checks is required.
const REQUIRED: &[(&str, &str)] = &[
  ("Fraktor CI Gate", "Main PR CI"),
  ("Lean Verify Gate", "Lean Verify"),
  ("Docs CI Gate", "Docs CI"),
  ("Bug PR MBT evidence", "Bug PR MBT"),
  ("Run CI / pr-ci-jobs", "Main PR CI"),
  ("Detect Lean Changes", "Lean Verify"),
  ("Detect doc changes", "Docs CI"),
];

/// The job of Main PR CI that calls ci.yml. A Draft skips it, and GitHub then lists this check
/// alone and none of the jobs behind it.
const RUN_CI: (&str, &str) = ("Run CI", "Main PR CI");

const CODE_JOBS: &[&str] = &["Run CI / fast-gates", "Run CI / windows", "Run CI / id-allocator"];

/// The other half of the fast gates. A code change never passes with it skipped. It is not in
/// `CODE_JOBS` because `Fraktor CI Gate` already requires its success, and a head whose run started
/// before the job existed ran the same steps in `Run CI / fast-gates`.
const FAST_GATES_AISLOP: &str = "Run CI / fast-gates-aislop";

const DOCS_CHECK: &str = "Run CI / docs-check";

fn success(check: &Value, workflow: &str) -> bool {
  check["conclusion"] == "SUCCESS" && from_workflow(check, workflow)
}

fn from_workflow(check: &Value, workflow: &str) -> bool {
  let suite = &check["checkSuite"];
  // CheckSuite.workflowRun is populated exclusively by GitHub Actions; omit app.slug from GraphQL
  // reads so GITHUB_TOKEN does not hit FORBIDDEN on third-party check suites, while still rejecting
  // any explicit non-github-actions slug when present.
  let app_ok = match suite.get("app") {
    | None | Some(Value::Null) => true,
    | Some(app) => app["slug"] == "github-actions",
  };
  check["__typename"] == "CheckRun"
    && check["status"] == "COMPLETED"
    && app_ok
    && suite["workflowRun"]["event"] == "pull_request"
    && suite["workflowRun"]["workflow"]["name"] == workflow
}

fn ready_only_scalar_main_ci(name: &str) -> bool {
  matches!(
    name,
    "Run CI / check"
      | "Run CI / check-tests"
      | "Run CI / check-tests-workspace-gate"
      | "Run CI / check-loom"
      | "Run CI / check-lints"
      | "Run CI / itf-cache-verify"
      | "Run CI / itf-mbt-gate"
      | "Run CI / matrix-plan"
  )
}

/// Matrix jobs whose Draft skip uses the unexpanded/unsharded check name while a Ready run
/// reports distinct shard/label check names on the same head commit.
fn ready_only_matrix_main_ci(name: &str) -> bool {
  matches!(name, "Run CI / check-tests-workspace" | "Run CI / itf-mbt" | "Run CI / quint (${{ matrix.label }})")
}

fn main_ci_optional_skip(name: &str) -> bool {
  matches!(
    name,
    // The Draft run of a head that is Ready by now.
    "Run CI"
      | "Run CI / check-tools"
      | "Run CI / check-tools-gate"
      | "Run CI / merge-group-preflight"
      | "Run CI / merge-group-tests"
      | "Run CI / merge-group-tests-gate"
      | "Run CI / no-std-reentry"
      | "Run CI / wasm-browser-runtime"
      | "Run CI / execution-host-link-check"
      | "Run CI / kernel-no-std"
      | "Run CI / ignored-tests"
      | "Run CI / bug-pr-mbt"
      | "Run CI / cargo-mutants (CounterMatrix)"
      | "Run CI / schedule-gate"
      | "Run CI / quint-parts"
      | "Run CI / quint-pr-checks"
  )
}

fn count_workflow_origins(runs: &[&Value]) -> WorkflowOriginCounts {
  let mut lean_verify = 0u32;
  let mut pr_readiness_tests = 0u32;
  let mut other = 0u32;
  for run in runs {
    if from_workflow(run, "Lean Verify") {
      lean_verify = lean_verify.saturating_add(1);
    } else if from_workflow(run, "PR readiness tests") {
      pr_readiness_tests = pr_readiness_tests.saturating_add(1);
    } else {
      other = other.saturating_add(1);
    }
  }
  WorkflowOriginCounts { lean_verify, pr_readiness_tests, other }
}

fn optional_skip(name: &str, runs: &[&Value]) -> bool {
  if name == "Veil spec checks" {
    return allow_veil_spec_skip(count_workflow_origins(runs));
  }
  matches!(
    name,
    "Trivy"
      | "cargo-audit"
      | "CodSpeed benchmarks"
      | "select"
      | "CodeQL"
      | "Analyze"
      | "Analyze (rust)"
      | "Analyze (python)"
      | "Analyze (actions)"
      | "Analyze (javascript-typescript)"
      | "Analyze (${{ matrix.language }})"
      | "Lean proofs"
      | "Docs public hygiene"
      | "Website check"
      | "Doc semantic verify"
      | "Quint Verify (Full, changed specs)"
      | "Quint Full specs"
      | "Quint Verify (Full)"
      | "Quint Verify time margin"
      | "Quint Verify (PR, shard ${{ matrix.shard }}/7)"
      // Advisory review (claude-review.yml): skipped for forks and while its secret is unset.
      | "Claude review gate"
      | "Claude review"
      | "Claude review post"
  )
}

fn is_expanded_ci_success_tag_name(name: &str) -> bool {
  name.strip_prefix("CI Success tag #").is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

fn classify_ci_success_tag_kind(name: &str) -> Option<CiSuccessTagKind> {
  if name == workflows_domain::contract::CI_SUCCESS_TAG_NAME {
    Some(CiSuccessTagKind::Unexpanded)
  } else if is_expanded_ci_success_tag_name(name) {
    Some(CiSuccessTagKind::Expanded)
  } else {
    None
  }
}

fn allowed_ci_tag_skip(name: &str, runs: &[&Value], ready: bool) -> bool {
  classify_ci_success_tag_kind(name)
    .is_some_and(|kind| allow_ci_success_tag_skip(kind, ready, count_workflow_origins(runs)))
}

fn classify_route_job_kind(name: &str) -> Option<RouteJobKind> {
  match name {
    | FAST_GATES_AISLOP => Some(RouteJobKind::FastGatesAislop),
    | DOCS_CHECK => Some(RouteJobKind::DocsCheck),
    | _ => CODE_JOBS.contains(&name).then_some(RouteJobKind::CodeJob),
  }
}

fn allowed_skip(
  name: &str,
  runs: &[&Value],
  ready: bool,
  docs: bool,
  code: bool,
  passed_check: bool,
  review_config: &ReviewConfig,
) -> bool {
  let deferred = !ready
    && workflows_domain::contract::READY_JOBS
      .iter()
      .any(|job| job.check == name && runs.iter().all(|c| from_workflow(c, job.workflow)));
  let draft_idle = !ready && REQUIRED.iter().any(|(n, w)| *n == name && runs.iter().all(|c| from_workflow(c, w)));
  let ci_tag = allowed_ci_tag_skip(name, runs, ready);
  let ready_only_scalar =
    (!ready || docs) && ready_only_scalar_main_ci(name) && runs.iter().all(|c| from_workflow(c, "Main PR CI"));
  let ready_only_matrix = (!ready || docs || (code && passed_check))
    && ready_only_matrix_main_ci(name)
    && runs.iter().all(|c| from_workflow(c, "Main PR CI"));
  let main_optional = main_ci_optional_skip(name) && runs.iter().all(|c| from_workflow(c, "Main PR CI"));
  let quint_pr_optional = name
    == "Quint Verify (Changed PR Specs ${{ matrix.shard }}/${{ needs.select.outputs.total_shards }})"
    && runs.iter().all(|c| from_workflow(c, "Quint Verify (Changed PR Specs)"));
  let reviewer_skip = review_config.is_automated_reviewer(name);
  deferred
    || draft_idle
    || ci_tag
    || ready_only_scalar
    || ready_only_matrix
    || main_optional
    || quint_pr_optional
    || reviewer_skip
    || optional_skip(name, runs)
    || classify_route_job_kind(name).is_some_and(|kind| allow_route_skip(kind, docs, code))
}

fn age(c: &Value) -> (u64, &str, &str) {
  (
    c["databaseId"].as_u64().unwrap_or_default(),
    c["startedAt"].as_str().or_else(|| c["completedAt"].as_str()).unwrap_or_default(),
    c["checkSuite"]["createdAt"].as_str().unwrap_or_default(),
  )
}

/// `groups` holds the newest runs of each check, which all ended alike.
fn check_end(groups: &BTreeMap<&str, Vec<&Value>>, (name, workflow): (&str, &str)) -> CheckEnd {
  match groups.get(name) {
    | Some(runs) if runs.iter().all(|c| success(c, workflow)) => CheckEnd::Passed,
    | Some(runs) if runs.iter().all(|c| c["conclusion"] == "SKIPPED" && from_workflow(c, workflow)) => {
      CheckEnd::Skipped
    },
    | _ => CheckEnd::Unsettled,
  }
}

fn draft_evidence(groups: &BTreeMap<&str, Vec<&Value>>, route_passed: bool) -> DraftEvidence {
  let end = |name, workflow| check_end(groups, (name, workflow));
  let main_gate = end("Fraktor CI Gate", "Main PR CI");
  // A skipped run has no job of ci.yml, and a run that started has no `Run CI` check.
  let main_first =
    if main_gate == CheckEnd::Skipped { check_end(groups, RUN_CI) } else { end("Run CI / pr-ci-jobs", "Main PR CI") };
  DraftEvidence {
    main: draft_workflow_end(main_gate, main_first),
    lean: draft_workflow_end(end("Lean Verify Gate", "Lean Verify"), end("Detect Lean Changes", "Lean Verify")),
    docs: draft_workflow_end(end("Docs CI Gate", "Docs CI"), end("Detect doc changes", "Docs CI")),
    bug_passed: end("Bug PR MBT evidence", "Bug PR MBT") == CheckEnd::Passed,
    route_passed,
  }
}

fn all_green(checks: &Nodes, ready: bool, review_config: &ReviewConfig) -> bool {
  let mut groups: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
  for c in checks.values() {
    match c["__typename"].as_str() {
      | Some("StatusContext") if c["state"] == "SUCCESS" => continue,
      | Some("StatusContext") if !ready && c["context"] == "CI Success" && c["state"] == "PENDING" => continue,
      | Some("CheckRun") => (),
      | _ => return false,
    }
    let Some(name) = c["name"].as_str().filter(|n| !n.is_empty()) else {
      return false;
    };
    groups.entry(name).or_default().push(c);
  }
  for runs in groups.values_mut() {
    let Some(newest) = runs.iter().copied().map(age).max() else {
      return false;
    };
    runs.retain(|c| age(c) == newest);
    if runs.iter().any(|c| c["status"] != "COMPLETED" || c["conclusion"] != runs[0]["conclusion"]) {
      return false;
    }
  }
  let passed =
    |name: &str, workflow: &str| groups.get(name).is_some_and(|runs| runs.iter().all(|c| success(c, workflow)));
  let docs = passed(DOCS_CHECK, "Main PR CI");
  let code = CODE_JOBS.iter().all(|name| passed(name, "Main PR CI"));
  let passed_check = passed("Run CI / check", "Main PR CI");
  let required = if ready {
    REQUIRED.iter().all(|(name, workflow)| passed(name, workflow)) && (docs || (code && passed_check))
  } else {
    draft_evidence_allows(draft_evidence(&groups, docs || code))
  };
  required
    && groups.iter().all(|(name, runs)| match runs[0]["conclusion"].as_str() {
      | Some("SUCCESS" | "NEUTRAL") => true,
      | Some("SKIPPED") => allowed_skip(name, runs, ready, docs, code, passed_check, review_config),
      | _ => false,
    })
}

fn classify_reviewer_state(checks: &Nodes, reviewer_name: &str) -> ReviewerCheckState {
  let mut runs: Vec<&Value> =
    checks.values().filter(|c| c["__typename"] == "CheckRun" && c["name"].as_str() == Some(reviewer_name)).collect();
  if !runs.is_empty() {
    let Some(newest) = runs.iter().copied().map(age).max() else {
      return ReviewerCheckState::Failed;
    };
    runs.retain(|c| age(c) == newest);
    if runs.iter().any(|c| c["status"] != "COMPLETED") {
      return ReviewerCheckState::Pending;
    }
    if runs.iter().any(|c| c["conclusion"] != runs[0]["conclusion"]) {
      return ReviewerCheckState::Failed;
    }
    return match runs[0]["conclusion"].as_str() {
      | Some("SUCCESS") => ReviewerCheckState::Success,
      | Some("NEUTRAL") => ReviewerCheckState::Neutral,
      | Some("SKIPPED") => ReviewerCheckState::Skipped,
      | _ => ReviewerCheckState::Failed,
    };
  }
  let mut statuses: Vec<&Value> = checks
    .values()
    .filter(|c| c["__typename"] == "StatusContext" && c["context"].as_str() == Some(reviewer_name))
    .collect();
  if !statuses.is_empty() {
    let Some(newest) = statuses.iter().map(|c| c["createdAt"].as_str().unwrap_or_default()).max() else {
      return ReviewerCheckState::Failed;
    };
    statuses.retain(|c| c["createdAt"].as_str().unwrap_or_default() == newest);
    if statuses.iter().any(|c| c["state"] != statuses[0]["state"]) {
      return ReviewerCheckState::Failed;
    }
    return match statuses[0]["state"].as_str() {
      | Some("SUCCESS") => ReviewerCheckState::Success,
      | Some("PENDING") => ReviewerCheckState::Pending,
      | _ => ReviewerCheckState::Failed,
    };
  }
  ReviewerCheckState::Absent
}

fn count_unresolved_threads(threads: &Nodes) -> Option<u32> {
  let mut unresolved = 0u32;
  for thread in threads.values() {
    let resolved = thread["isResolved"].as_bool()?;
    if !resolved {
      unresolved = unresolved.checked_add(1)?;
    }
  }
  Some(unresolved)
}

fn review_gate_ok(checks: &Nodes, review_threads: &Nodes, review_config: &ReviewConfig) -> bool {
  let (threads_complete, unresolved_threads) = match count_unresolved_threads(review_threads) {
    | Some(count) => (true, count),
    | None => (false, 0),
  };
  let required_reviewers = u32::try_from(review_config.required().len()).unwrap_or(u32::MAX);
  let mut completed_reviewers = 0u32;
  let mut blocking_reviewers = 0u32;
  for name in review_config.required() {
    let state = classify_reviewer_state(checks, name);
    if reviewer_check_is_terminal_ok(state) {
      completed_reviewers = completed_reviewers.saturating_add(1);
    } else if matches!(state, ReviewerCheckState::Pending | ReviewerCheckState::Failed) {
      blocking_reviewers = blocking_reviewers.saturating_add(1);
    }
  }
  review_gate_allows_promotion(ReviewGateInput {
    config_valid: review_config.is_valid(),
    required_reviewers,
    completed_reviewers,
    blocking_reviewers,
    threads_complete,
    unresolved_threads,
  })
}

pub fn parse_merge_queue_depth(repo: &Value) -> Result<u32, Failure> {
  let Some(mq) = repo.get("mergeQueue") else {
    return Err(Failure::Stop("list", "missing mergeQueue"));
  };
  if mq.is_null() {
    return Ok(0);
  }
  let total =
    mq["entries"]["totalCount"].as_u64().ok_or(Failure::Stop("list", "invalid mergeQueue.entries.totalCount"))?;
  u32::try_from(total).map_err(|_| Failure::Stop("list", "mergeQueue.entries.totalCount overflow"))
}

impl Snapshot {
  pub fn eligible(&self) -> bool {
    self.eligible_with_reviewers(&ReviewConfig::default_reviewers())
  }

  pub fn eligible_with_reviewers(&self, review_config: &ReviewConfig) -> bool {
    let p = &self.pr;
    p["state"] == "OPEN"
      && p["mergeable"] == "MERGEABLE"
      && p["isDraft"] == true
      && p["baseRefName"] == "main"
      && p["headRepository"]["nameWithOwner"] == "fraktor-io/fraktor-rs"
      && p["headRefOid"].as_str().is_some_and(|s| !s.is_empty())
      && p["headRefOid"] == p["commits"]["nodes"][0]["commit"]["oid"]
      && p["timelineItems"]["nodes"].as_array().is_some_and(Vec::is_empty)
      && self.labels.values().all(|l| l["name"].as_str().is_some_and(|n| !n.eq_ignore_ascii_case("merge-hold")))
      && all_green(&self.checks, false, review_config)
      && review_gate_ok(&self.checks, &self.threads, review_config)
  }
}

#[derive(Debug, PartialEq)]
pub enum Failure {
  Skip,
  Stop(&'static str, &'static str),
}

fn out_of_quota<'a>(labels: impl Iterator<Item = &'a Value>) -> Result<bool, Failure> {
  let mut priority = false;
  for label in labels {
    priority |= exempt(label["name"].as_str().ok_or(Failure::Skip)?);
  }
  Ok(priority)
}

fn missing_required_check(pr: &Value) -> bool {
  let contexts = &pr["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"];
  let Some(nodes) = contexts["nodes"].as_array() else {
    return false;
  };
  contexts["totalCount"] == nodes.len() as u64
    && REQUIRED.iter().any(|(name, _)| !nodes.iter().any(|node| node["name"] == *name))
}

fn is_conflicting(pr: &Value) -> bool {
  pr["mergeable"] == "CONFLICTING"
}

enum ListReviewThreads {
  Unresolved,
  AllResolvedComplete,
  Incomplete,
}

fn inspect_list_review_threads(pr: &Value) -> ListReviewThreads {
  let Some(threads) = pr.get("reviewThreads") else {
    return ListReviewThreads::Incomplete;
  };
  let Some(nodes) = threads["nodes"].as_array() else {
    return ListReviewThreads::Incomplete;
  };
  if nodes.iter().any(|n| n["isResolved"] == false) {
    return ListReviewThreads::Unresolved;
  }
  let Some(total) = threads["totalCount"].as_u64() else {
    return ListReviewThreads::Incomplete;
  };
  let Some(has_next) = threads.pointer("/pageInfo/hasNextPage").and_then(Value::as_bool) else {
    return ListReviewThreads::Incomplete;
  };
  let all_resolved = nodes.iter().all(|n| n["isResolved"] == true);
  if !has_next && total == nodes.len() as u64 && all_resolved {
    ListReviewThreads::AllResolvedComplete
  } else {
    ListReviewThreads::Incomplete
  }
}

fn snapshot_has_unresolved_threads(threads: &Nodes) -> Result<bool, Failure> {
  let mut unresolved = false;
  for thread in threads.values() {
    let resolved = thread["isResolved"].as_bool().ok_or(Failure::Skip)?;
    unresolved |= !resolved;
  }
  Ok(unresolved)
}

fn is_failing_conclusion(conclusion: Option<&str>) -> bool {
  matches!(conclusion, Some("FAILURE" | "TIMED_OUT" | "CANCELLED" | "ACTION_REQUIRED" | "STARTUP_FAILURE"))
}

fn is_failing_status_state(state: Option<&str>) -> bool {
  matches!(state, Some("FAILURE" | "ERROR"))
}

fn has_any_failed_signal_in_list(pr: &Value) -> bool {
  pr.pointer("/commits/nodes/0/commit/statusCheckRollup/contexts/nodes").and_then(Value::as_array).is_some_and(
    |nodes| {
      nodes.iter().any(|node| {
        is_failing_conclusion(node["conclusion"].as_str()) || is_failing_status_state(node["state"].as_str())
      })
    },
  )
}

fn has_failed_checks(checks: &Nodes) -> bool {
  let mut groups: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
  for c in checks.values() {
    match c["__typename"].as_str() {
      | Some("StatusContext") => {
        if is_failing_status_state(c["state"].as_str()) {
          return true;
        }
      },
      | Some("CheckRun") => {
        if let Some(name) = c["name"].as_str().filter(|n| !n.is_empty()) {
          groups.entry(name).or_default().push(c);
        }
      },
      | _ => (),
    }
  }
  for runs in groups.values_mut() {
    let Some(newest) = runs.iter().copied().map(age).max() else {
      continue;
    };
    runs.retain(|c| age(c) == newest);
    if runs.iter().any(|c| c["status"] == "COMPLETED" && is_failing_conclusion(c["conclusion"].as_str())) {
      return true;
    }
  }
  false
}

fn classify_snapshot_slot(s: &Snapshot, review_config: &ReviewConfig) -> Result<ReadySlot, Failure> {
  let p = &s.pr;
  if p["state"] != "OPEN" || p["baseRefName"] != "main" || p["isDraft"] != false {
    return Err(Failure::Skip);
  }
  let current = p["headRefOid"].as_str().is_some_and(|v| !v.is_empty())
    && p["headRefOid"] == p["commits"]["nodes"][0]["commit"]["oid"];
  let green = current && all_green(&s.checks, true, review_config);
  let failed = current && has_failed_checks(&s.checks);
  Ok(classify_ready_slot(
    p["isInMergeQueue"].as_bool().ok_or(Failure::Skip)?,
    out_of_quota(s.labels.values())?,
    green,
    is_conflicting(p),
    snapshot_has_unresolved_threads(&s.threads)?,
    failed,
  ))
}

struct DraftCandidate<'a> {
  exempt: bool,
  created: &'a str,
  number: u64,
  id: &'a str,
  files: ChangedFiles,
}

#[derive(Clone, Copy, Debug, Default)]
struct ReadyCounts {
  healthy: u32,
  blocked: u32,
}

struct Inventory<'a> {
  ready: ReadyCounts,
  ready_files: ReadyFiles,
  drafts: Vec<DraftCandidate<'a>>,
}

fn classify_ready_pr(
  id: &str,
  pr: &Value,
  review_config: &ReviewConfig,
  read: &mut impl FnMut(&str) -> Result<Snapshot, Failure>,
) -> Result<ReadySlot, Failure> {
  if is_conflicting(pr) {
    return Ok(ReadySlot::Blocked);
  }
  let list_threads = inspect_list_review_threads(pr);
  if matches!(list_threads, ListReviewThreads::Unresolved) {
    return Ok(ReadySlot::Blocked);
  }
  if matches!(list_threads, ListReviewThreads::AllResolvedComplete)
    && missing_required_check(pr)
    && !has_any_failed_signal_in_list(pr)
  {
    return Ok(ReadySlot::Healthy);
  }
  match read(id).and_then(|s| classify_snapshot_slot(&s, review_config)) {
    | Ok(slot) => Ok(slot),
    | Err(Failure::Skip) => {
      eprintln!("{id} incomplete Ready read counted as healthy active");
      Ok(ReadySlot::Healthy)
    },
    | Err(e @ Failure::Stop(..)) => Err(e),
  }
}

fn inventory<'a>(
  prs: &'a Nodes,
  review_config: &ReviewConfig,
  read: &mut impl FnMut(&str) -> Result<Snapshot, Failure>,
) -> Result<Inventory<'a>, Failure> {
  let mut ready = ReadyCounts::default();
  let mut ready_files = ReadyFiles::default();
  let mut drafts = Vec::new();
  for (id, p) in prs {
    let draft = p["isDraft"].as_bool().ok_or(Failure::Stop("inventory", "invalid isDraft"))?;
    if !draft {
      ready_files.record(&ChangedFiles::from_pr(p));
    }
    if p["isInMergeQueue"].as_bool().ok_or(Failure::Stop("inventory", "invalid isInMergeQueue"))? {
      continue;
    }
    let labels = p["labels"]["nodes"].as_array().ok_or(Failure::Stop("inventory", "invalid labels.nodes"))?;
    let total = p["labels"]["totalCount"].as_u64().ok_or(Failure::Stop("inventory", "invalid labels.totalCount"))?;
    let priority = if total == labels.len() as u64 {
      out_of_quota(labels.iter())
    } else if total > 100 && labels.len() == 100 {
      read(id).and_then(|s| out_of_quota(s.labels.values()))
    } else {
      return Err(Failure::Stop("inventory", "incomplete labels"));
    };
    let priority = match priority {
      | Ok(value) => value,
      | Err(Failure::Skip) => {
        if draft {
          eprintln!("{id} incomplete Draft labels skipped");
        } else {
          eprintln!("{id} incomplete Ready labels counted as healthy active");
          ready.healthy = ready.healthy.saturating_add(1);
        }
        continue;
      },
      | Err(e @ Failure::Stop(..)) => return Err(e),
    };
    if draft {
      let created =
        p["createdAt"].as_str().filter(|v| !v.is_empty()).ok_or(Failure::Stop("inventory", "invalid createdAt"))?;
      let number = p["number"].as_u64().ok_or(Failure::Stop("inventory", "invalid number"))?;
      drafts.push(DraftCandidate {
        exempt: priority,
        created,
        number,
        id: id.as_str(),
        files: ChangedFiles::from_pr(p),
      });
    } else if !priority {
      match classify_ready_pr(id, p, review_config, read)? {
        | ReadySlot::Exempt => (),
        | ReadySlot::Healthy => ready.healthy = ready.healthy.saturating_add(1),
        | ReadySlot::Blocked => ready.blocked = ready.blocked.saturating_add(1),
      }
    }
  }
  Ok(Inventory { ready, ready_files, drafts })
}

fn pop_next_candidate<'a>(
  pending: &mut Vec<DraftCandidate<'a>>,
  ready_files: &ReadyFiles,
) -> Option<(Priority<'a>, DraftCandidate<'a>)> {
  let (idx, priority) = pending
    .iter()
    .enumerate()
    .map(|(i, c)| (i, Priority::new(c.exempt, ready_files.overlaps(&c.files), c.created, c.number)))
    .min_by(|a, b| a.1.cmp(&b.1))?;
  Some((priority, pending.swap_remove(idx)))
}

fn emit_summary(mode: &str, limits: Limits<'_>, ready: ReadyCounts, budget: &Budget, review_config: &ReviewConfig) {
  let max_queued = match budget.backpressure_limit() {
    | BackpressureLimit::Max(max) => Value::from(max),
    | BackpressureLimit::Unlimited | BackpressureLimit::Unavailable | BackpressureLimit::Invalid => Value::Null,
  };
  let min_free = match budget.headroom_limit() {
    | RunnerHeadroomLimit::MinFree(min) => Value::from(min),
    | RunnerHeadroomLimit::Disabled | RunnerHeadroomLimit::Unavailable | RunnerHeadroomLimit::Invalid => Value::Null,
  };
  println!(
    "{}",
    json!({
      "mode": mode,
      "raw_cap": limits.raw_cap,
      "base_cap": budget.base_cap(),
      "raw_boost_max_ready": limits.raw_boost_max_ready,
      "boost_max_ready": budget.boost_max_ready(),
      "raw_target_mq_depth": limits.raw_target_mq_depth,
      "target_mq_depth": budget.target_mq_depth(),
      "raw_hard_max_ready": limits.raw_hard_max_ready,
      "hard_max_ready": budget.hard_max_ready(),
      "mq_depth": limits.mq_depth,
      "effective_cap": budget.cap().unwrap_or(0),
      "invalid_cap": budget.is_invalid(),
      "active_regular_ready_count": ready.healthy,
      "healthy_regular_ready_count": ready.healthy,
      "blocked_regular_ready_count": ready.blocked,
      "remaining_budget": budget.remaining(),
      "raw_max_queued_runs": limits.raw_max_queued,
      "max_queued_runs": max_queued,
      "queued_heavy_runs": budget.queued_heavy_runs(),
      "raw_min_free_pr_runners": limits.raw_min_free_pr_runners,
      "min_free_pr_runners": min_free,
      "online_pr_runners": limits.pr_runners.map(|c| c.online),
      "busy_pr_runners": limits.pr_runners.map(|c| c.busy),
      "free_pr_runners": budget.free_pr_runners(),
      "backpressured": budget.is_backpressured(),
      "raw_required_reviewers": limits.raw_required_reviewers,
      "required_reviewers": review_config.required(),
      "invalid_reviewers": !review_config.is_valid(),
    })
  );
}

pub fn reconcile(
  prs: Nodes,
  limits: Limits<'_>,
  act: bool,
  read: impl FnMut(&str) -> Result<Snapshot, Failure>,
  promote: impl FnMut(&str) -> Result<(), Failure>,
) -> Result<(), Failure> {
  reconcile_with_refresh(prs, ReconcileOptions { limits, act }, read, promote, |_| Ok(None))
}

pub fn reconcile_with_refresh(
  prs: Nodes,
  options: ReconcileOptions<'_>,
  mut read: impl FnMut(&str) -> Result<Snapshot, Failure>,
  mut promote: impl FnMut(&str) -> Result<(), Failure>,
  mut refresh: impl FnMut(RefreshNeed) -> Result<Option<ResourceRefresh>, Failure>,
) -> Result<(), Failure> {
  let limits = options.limits;
  let act = options.act;
  let mode = if act { "act" } else { "shadow" };
  let review_config = ReviewConfig::parse(limits.raw_required_reviewers);
  let Inventory { ready, mut ready_files, mut drafts } = inventory(&prs, &review_config, &mut read)?;
  let free_runners = limits.pr_runners.map(|c| free_pr_runners(c.online, c.busy));
  let mut budget = Budget::new(DynamicWipInput {
    raw_cap: limits.raw_cap,
    raw_boost_max_ready: limits.raw_boost_max_ready,
    raw_target_mq_depth: limits.raw_target_mq_depth,
    raw_hard_max_ready: limits.raw_hard_max_ready,
    mq_depth: limits.mq_depth,
    healthy_ready: ready.healthy,
    blocked_ready: ready.blocked,
    raw_max_queued: limits.raw_max_queued,
    queued_heavy_runs: limits.queued_heavy_runs,
    raw_min_free_pr_runners: limits.raw_min_free_pr_runners,
    free_pr_runners: free_runners,
  });
  emit_summary(mode, limits, ready, &budget, &review_config);
  let mut needs_refresh = false;
  while let Some((priority, draft)) = pop_next_candidate(&mut drafts, &ready_files) {
    let id = draft.id;
    if act && !priority.exempt() && needs_refresh && budget.needs_detail(false) {
      let need = RefreshNeed {
        mq_depth: budget.has_pull_boost(),
        queued_heavy_runs: matches!(budget.backpressure_limit(), BackpressureLimit::Max(_)),
        pr_runners: matches!(budget.headroom_limit(), RunnerHeadroomLimit::MinFree(_)),
      };
      if need.any() {
        if let Some(refreshed) = refresh(need)? {
          let free = refreshed.pr_runners.map(|c| free_pr_runners(c.online, c.busy));
          budget.refresh(refreshed.mq_depth, refreshed.queued_heavy_runs, free);
        }
      }
      needs_refresh = false;
    }
    if !budget.needs_detail(priority.exempt()) {
      let verdict = match budget.peek(priority.exempt()) {
        | Verdict::InvalidCap => "defer:invalid-cap",
        | Verdict::Backpressure => "defer:backpressure",
        | _ => "defer:wip-cap",
      };
      println!(
        "{}",
        json!({
          "mode": mode,
          "number": priority.number,
          "overlaps_ready": priority.overlaps_ready(),
          "verdict": verdict,
          "remaining_budget": budget.remaining()
        })
      );
      continue;
    }
    let candidate = read(id).and_then(|first| {
      if !first.eligible_with_reviewers(&review_config) || out_of_quota(first.labels.values())? != priority.exempt() {
        return Ok(false);
      }
      Ok(first == read(id)?)
    });
    let verdict = match candidate {
      | Err(e @ Failure::Stop(..)) => return Err(e),
      | Err(Failure::Skip) => "defer:incomplete-read",
      | Ok(false) => "defer:ineligible-or-changed",
      | Ok(true) => match budget.admit(priority.exempt()) {
        | Verdict::InvalidCap => "defer:invalid-cap",
        | Verdict::Backpressure => "defer:backpressure",
        | Verdict::AtCapacity => "defer:wip-cap",
        | decision => {
          if act {
            promote(id).map_err(|e| match e {
              | Failure::Skip => Failure::Stop("promote", "unconfirmed mutation"),
              | fatal => fatal,
            })?;
            needs_refresh = true;
          }
          ready_files.record(&draft.files);
          if decision == Verdict::OutOfQuota {
            "promote:out-of-quota"
          } else {
            "promote:within-cap"
          }
        },
      },
    };
    println!(
      "{}",
      json!({
        "mode": mode,
        "number": priority.number,
        "overlaps_ready": priority.overlaps_ready(),
        "verdict": verdict,
        "remaining_budget": budget.remaining()
      })
    );
  }
  Ok(())
}
