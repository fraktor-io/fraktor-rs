// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use draft_ready_domain::admission::{active, exempt, needs_detail, Budget, Priority, Verdict};
use serde_json::{json, Value};

pub type Nodes = BTreeMap<String, Value>;

#[derive(Debug, PartialEq)]
pub struct Snapshot {
  pub pr: Value,
  pub labels: Nodes,
  pub checks: Nodes,
}

// Quint Verify no longer runs on a pull request (it runs hourly on main), so neither of its checks is required.
const REQUIRED: &[(&str, &str)] = &[
  ("Fraktor CI Gate", "Main PR CI"),
  ("Lean Verify Gate", "Lean Verify"),
  ("Docs CI Gate", "Docs CI"),
  ("Bug PR MBT evidence", "Bug PR MBT"),
  ("Run CI / pr-ci-jobs", "Main PR CI"),
  ("Detect Lean Changes", "Lean Verify"),
  ("Detect doc changes", "Docs CI"),
];

fn success(check: &Value, workflow: &str) -> bool {
  check["conclusion"] == "SUCCESS" && from_workflow(check, workflow)
}

fn from_workflow(check: &Value, workflow: &str) -> bool {
  let suite = &check["checkSuite"];
  check["__typename"] == "CheckRun"
    && check["status"] == "COMPLETED"
    && suite["app"]["slug"] == "github-actions"
    && suite["workflowRun"]["event"] == "pull_request"
    && suite["workflowRun"]["workflow"]["name"] == workflow
}

fn optional_skip(name: &str) -> bool {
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
      | "Run CI / check"
      | "Run CI / no-std-reentry"
      | "Run CI / execution-host-link-check"
      | "Run CI / kernel-no-std"
      | "Run CI / embedded-link-check"
      | "Run CI / quint-parts"
      | "Run CI / condition-one-coverage"
      | "Run CI / fsm-timer-scan-coverage"
      | "Run CI / ignored-tests"
      | "Run CI / bug-pr-mbt"
      | "Run CI / cargo-mutants (CounterMatrix)"
      | "Run CI / quint (${{ matrix.label }})"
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

fn age(c: &Value) -> (u64, &str, &str) {
  (
    c["databaseId"].as_u64().unwrap_or_default(),
    c["startedAt"].as_str().or_else(|| c["completedAt"].as_str()).unwrap_or_default(),
    c["checkSuite"]["createdAt"].as_str().unwrap_or_default(),
  )
}

fn all_green(checks: &Nodes, ready: bool) -> bool {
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
  let docs = passed("Run CI / docs-check", "Main PR CI");
  let code_jobs = ["Run CI / fast-gates", "Run CI / windows", "Run CI / id-allocator"];
  let code = code_jobs.iter().all(|name| passed(name, "Main PR CI"));
  REQUIRED.iter().all(|(name, workflow)| passed(name, workflow))
    && (docs || (code && (!ready || passed("Run CI / check", "Main PR CI"))))
    && groups.iter().all(|(name, runs)| match runs[0]["conclusion"].as_str() {
      | Some("SUCCESS" | "NEUTRAL") => true,
      | Some("SKIPPED") => {
        let deferred = !ready
          && workflows_domain::contract::READY_JOBS
            .iter()
            .any(|job| job.check == *name && runs.iter().all(|c| from_workflow(c, job.workflow)));
        let ci_tag = !ready
          && name
            .strip_prefix("CI Success tag #")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
          && (runs.iter().all(|c| from_workflow(c, "Lean Verify"))
            || runs.iter().all(|c| from_workflow(c, "PR readiness tests")));
        deferred
          || ci_tag
          || optional_skip(name)
          || (docs && code_jobs.contains(name))
          || (code && *name == "Run CI / docs-check")
      },
      | _ => false,
    })
}

impl Snapshot {
  pub fn eligible(&self) -> bool {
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
      && all_green(&self.checks, false)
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

fn occupies_slot(s: &Snapshot) -> Result<bool, Failure> {
  let p = &s.pr;
  if p["state"] != "OPEN" || p["baseRefName"] != "main" || p["isDraft"] != false {
    return Err(Failure::Skip);
  }
  let current = p["headRefOid"].as_str().is_some_and(|v| !v.is_empty())
    && p["headRefOid"] == p["commits"]["nodes"][0]["commit"]["oid"];
  Ok(active(
    p["isInMergeQueue"].as_bool().ok_or(Failure::Skip)?,
    out_of_quota(s.labels.values())?,
    current && all_green(&s.checks, true),
  ))
}

type Drafts<'a> = Vec<(Priority<'a>, &'a str)>;

fn inventory<'a>(
  prs: &'a Nodes,
  read: &mut impl FnMut(&str) -> Result<Snapshot, Failure>,
) -> Result<(u32, Drafts<'a>), Failure> {
  let mut count = 0u32;
  let mut drafts = Vec::new();
  for (id, p) in prs {
    if p["isInMergeQueue"].as_bool().ok_or(Failure::Stop("inventory", "invalid isInMergeQueue"))? {
      continue;
    }
    let labels = p["labels"]["nodes"].as_array().ok_or(Failure::Stop("inventory", "invalid labels.nodes"))?;
    let total = p["labels"]["totalCount"].as_u64().ok_or(Failure::Stop("inventory", "invalid labels.totalCount"))?;
    let draft = p["isDraft"].as_bool().ok_or(Failure::Stop("inventory", "invalid isDraft"))?;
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
          eprintln!("{id} incomplete Ready labels counted as active");
          count = count.saturating_add(1);
        }
        continue;
      },
      | Err(e @ Failure::Stop(..)) => return Err(e),
    };
    if draft {
      let created =
        p["createdAt"].as_str().filter(|v| !v.is_empty()).ok_or(Failure::Stop("inventory", "invalid createdAt"))?;
      let number = p["number"].as_u64().ok_or(Failure::Stop("inventory", "invalid number"))?;
      drafts.push((Priority::new(priority, created, number), id.as_str()));
    } else if !priority && missing_required_check(p) {
      count = count.saturating_add(1);
    } else if !priority {
      let busy = match read(id).and_then(|s| occupies_slot(&s)) {
        | Ok(value) => value,
        | Err(Failure::Skip) => {
          eprintln!("{id} incomplete Ready read counted as active");
          true
        },
        | Err(e @ Failure::Stop(..)) => return Err(e),
      };
      count = count.saturating_add(u32::from(busy));
    }
  }
  drafts.sort_unstable();
  Ok((count, drafts))
}

pub fn reconcile(
  prs: Nodes,
  raw: &str,
  act: bool,
  mut read: impl FnMut(&str) -> Result<Snapshot, Failure>,
  mut promote: impl FnMut(&str) -> Result<(), Failure>,
) -> Result<(), Failure> {
  let mode = if act { "act" } else { "shadow" };
  let (count, drafts) = inventory(&prs, &mut read)?;
  let mut budget = Budget::new(raw, count);
  println!(
    "{}",
    json!({
      "mode": mode, "raw_cap": raw, "effective_cap": budget.cap().unwrap_or(0),
      "invalid_cap": budget.cap().is_none(), "active_regular_ready_count": count,
      "remaining_budget": budget.remaining()
    })
  );
  for (priority, id) in drafts {
    if !needs_detail(priority.exempt(), budget.remaining()) {
      let verdict = if budget.cap().is_some() { "defer:wip-cap" } else { "defer:invalid-cap" };
      println!("{}", json!({"mode":mode,"number":priority.number,"verdict":verdict,"remaining_budget":0}));
      continue;
    }
    let candidate = read(id).and_then(|first| {
      if !first.eligible() || out_of_quota(first.labels.values())? != priority.exempt() {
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
        | Verdict::AtCapacity => "defer:wip-cap",
        | decision => {
          if act {
            promote(id).map_err(|e| match e {
              | Failure::Skip => Failure::Stop("promote", "unconfirmed mutation"),
              | fatal => fatal,
            })?;
          }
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
      json!({"mode":mode,"number":priority.number,"verdict":verdict,"remaining_budget":budget.remaining()})
    );
  }
  Ok(())
}
