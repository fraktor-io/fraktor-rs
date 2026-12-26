// SPDX-License-Identifier: Apache-2.0
//! Evaluation and verification of required checks, review bots, and merge-queue ejections.
use std::collections::{BTreeMap, BTreeSet};

use merge_line_domain::{is_head_ejected, CheckRollup, QueueRemoval, ReviewStatus, SnapshotEvidence};
use serde_json::{json, Value};

use super::{
  graphql::Runner,
  time::{format_utc_rfc3339, parse_rfc3339_secs},
  types::{parse_merge_state, parse_mergeable, Pull, ReviewGate, BUG_LABEL, EJECTED_LABEL, HOLD_LABEL},
};

const OK_CONCLUSIONS: &[&str] = &["SUCCESS", "NEUTRAL", "SKIPPED"];
const RUN_CONCLUSIONS: &[&str] = &[
  "SUCCESS",
  "NEUTRAL",
  "SKIPPED",
  "ACTION_REQUIRED",
  "CANCELLED",
  "FAILURE",
  "STALE",
  "STARTUP_FAILURE",
  "TIMED_OUT",
];
const PENDING_RUN_STATUSES: &[&str] = &["QUEUED", "REQUESTED", "WAITING", "PENDING", "IN_PROGRESS"];
const VALID_STATUS_STATES: &[&str] = &["PENDING", "SUCCESS", "FAILURE", "ERROR", "EXPECTED"];
const NOT_EJECTED_REASONS: &[&str] = &["merged", "manual"];

pub(crate) fn review_app_slug(name: &str) -> Option<&'static str> {
  match name {
    | "CodeRabbit" => Some("coderabbitai"),
    | "Cursor Bugbot" => Some("cursor"),
    | _ => None,
  }
}

/// Evaluates required checks over `contexts`, ignoring contexts that started before `ready_since`.
pub(crate) fn required_checks(
  contexts: &[Value],
  required: &BTreeSet<String>,
  ready_since_ts: &str,
) -> Result<CheckRollup, String> {
  let mut groups: BTreeMap<&str, Vec<&Value>> = required.iter().map(|n| (n.as_str(), Vec::new())).collect();
  for c in contexts {
    let name = context_name(c);
    if !ready_since_ts.is_empty() {
      let started = started_at(c);
      if !started.is_empty() && started < ready_since_ts {
        continue;
      }
    }
    if let Some(group) = groups.get_mut(name) {
      group.push(c);
    }
  }
  let mut all_success = true;
  for group in groups.values() {
    let state = latest_state(group, check_state)?.unwrap_or(CheckRollup::Pending);
    if state == CheckRollup::Failure {
      return Ok(CheckRollup::Failure);
    }
    if state != CheckRollup::Success {
      all_success = false;
    }
  }
  Ok(if all_success { CheckRollup::Success } else { CheckRollup::Pending })
}

fn context_name(c: &Value) -> &str {
  c.get("name")
    .and_then(Value::as_str)
    .filter(|s| !s.is_empty())
    .or_else(|| c.get("context").and_then(Value::as_str))
    .unwrap_or("")
}

fn age(c: &Value) -> (i64, &str) {
  if c.get("__typename").and_then(Value::as_str) == Some("CheckRun") {
    let id = c.get("databaseId").and_then(Value::as_i64).unwrap_or(0);
    let ts = c
      .get("startedAt")
      .and_then(Value::as_str)
      .filter(|s| !s.is_empty())
      .or_else(|| c.get("completedAt").and_then(Value::as_str).filter(|s| !s.is_empty()))
      .unwrap_or("");
    (id, ts)
  } else {
    let ts = c.get("createdAt").and_then(Value::as_str).unwrap_or("");
    (0, ts)
  }
}

fn started_at(c: &Value) -> &str {
  if c.get("__typename").and_then(Value::as_str) == Some("CheckRun") {
    c.get("checkSuite")
      .and_then(|s| s.get("createdAt"))
      .and_then(Value::as_str)
      .filter(|s| !s.is_empty())
      .or_else(|| c.get("startedAt").and_then(Value::as_str).filter(|s| !s.is_empty()))
      .or_else(|| c.get("completedAt").and_then(Value::as_str).filter(|s| !s.is_empty()))
      .unwrap_or("")
  } else {
    c.get("createdAt").and_then(Value::as_str).unwrap_or("")
  }
}

fn latest_state<T: Copy + Eq, F: Fn(&Value) -> T>(contexts: &[&Value], evaluate: F) -> Result<Option<T>, String> {
  let Some(newest) = contexts.iter().map(|c| age(c)).max() else {
    return Ok(None);
  };
  let mut outcome: Option<T> = None;
  for c in contexts {
    if age(c) != newest {
      continue;
    }
    let cur = evaluate(c);
    match outcome {
      | None => outcome = Some(cur),
      | Some(prev) if prev != cur => {
        let name = context_name(contexts[0]);
        return Err(format!("conflicting latest {name} statuses"));
      },
      | Some(_) => {},
    }
  }
  Ok(outcome)
}

fn check_state(c: &Value) -> CheckRollup {
  if c.get("__typename").and_then(Value::as_str) == Some("CheckRun") {
    if c.get("status").and_then(Value::as_str) != Some("COMPLETED") {
      return CheckRollup::Pending;
    }
    let concl = c.get("conclusion").and_then(Value::as_str).unwrap_or("");
    if OK_CONCLUSIONS.contains(&concl) {
      CheckRollup::Success
    } else {
      CheckRollup::Failure
    }
  } else {
    match c.get("state").and_then(Value::as_str).unwrap_or("") {
      | "SUCCESS" => CheckRollup::Success,
      | "FAILURE" | "ERROR" => CheckRollup::Failure,
      | _ => CheckRollup::Pending,
    }
  }
}

pub(crate) fn ready_since(events: &[Value]) -> &str {
  events.iter().filter_map(|e| e.get("createdAt").and_then(Value::as_str)).max().unwrap_or("")
}

pub(crate) fn review_start(r: &Value, commit: &Value, contexts: &[Value]) -> String {
  let created = r.get("createdAt").and_then(Value::as_str).unwrap_or("");
  let pushed = contexts
    .iter()
    .filter_map(|c| c.get("checkSuite").and_then(|s| s.get("createdAt")).and_then(Value::as_str))
    .filter(|s| !s.is_empty())
    .min()
    .or_else(|| commit.get("committedDate").and_then(Value::as_str).filter(|s| !s.is_empty()))
    .unwrap_or(created);
  let ready_nodes = r.get("ready").and_then(|x| x.get("nodes")).and_then(Value::as_array);
  let ready_raw = ready_nodes.map(|n| ready_since(n)).unwrap_or("");
  let ready = if ready_raw.is_empty() { created } else { ready_raw };
  let force_push = r
    .get("lastForcePush")
    .and_then(|x| x.get("nodes"))
    .and_then(Value::as_array)
    .and_then(|nodes| nodes.iter().filter_map(|e| e.get("createdAt").and_then(Value::as_str)).max())
    .unwrap_or("");
  [pushed, ready, force_push].into_iter().max().unwrap_or("").to_owned()
}

pub(crate) fn latest_check<'a>(contexts: &'a [Value], name: &str) -> Option<&'a Value> {
  let slug = review_app_slug(name)?;
  contexts
    .iter()
    .filter(|c| {
      c.get("name").and_then(Value::as_str) == Some(name)
        && c.get("checkSuite").and_then(|s| s.get("app")).and_then(|a| a.get("slug")).and_then(Value::as_str)
          == Some(slug)
    })
    .max_by_key(|c| age(c))
}

fn review_message(message: Option<&str>) -> ReviewStatus {
  let lower = message.unwrap_or("").to_ascii_lowercase();
  if lower.contains("rate limit") || lower.contains("skipped") {
    ReviewStatus::Success
  } else {
    ReviewStatus::Failure
  }
}

fn coderabbit_status(status: &Value) -> ReviewStatus {
  match status.get("state").and_then(Value::as_str).unwrap_or("") {
    | "PENDING" => ReviewStatus::Pending,
    | "SUCCESS" => ReviewStatus::Success,
    | _ => review_message(status.get("description").and_then(Value::as_str)),
  }
}

pub(crate) fn coderabbit_state(r: &Value, contexts: &[Value]) -> Result<ReviewStatus, String> {
  let check = latest_check(contexts, "CodeRabbit");
  let statuses: Vec<&Value> = contexts
    .iter()
    .filter(|c| {
      c.get("context").and_then(Value::as_str) == Some("CodeRabbit")
        && c.get("creator").and_then(|cr| cr.get("login")).and_then(Value::as_str) == Some("coderabbitai")
    })
    .collect();
  let status = latest_state(&statuses, coderabbit_status)?;
  if check.is_some_and(|c| c.get("status").and_then(Value::as_str) != Some("COMPLETED"))
    || status == Some(ReviewStatus::Pending)
  {
    return Ok(ReviewStatus::Pending);
  }
  let head = r.get("headRefOid").and_then(Value::as_str).unwrap_or("");
  let has_review = r.get("reviews").and_then(|rv| rv.get("nodes")).and_then(Value::as_array).is_some_and(|nodes| {
    nodes.iter().any(|review| {
      review.get("author").and_then(|a| a.get("login")).and_then(Value::as_str) == Some("coderabbitai")
        && review.get("commit").and_then(|c| c.get("oid")).and_then(Value::as_str) == Some(head)
        && review.get("submittedAt").and_then(Value::as_str).is_some_and(|s| !s.is_empty())
    })
  });
  if has_review {
    return Ok(ReviewStatus::Success);
  }
  if let Some(c) = check {
    let concl = c.get("conclusion").and_then(Value::as_str).unwrap_or("");
    // CodeRabbit ends a rate-limited or trial-limited review as NEUTRAL, as in draft-ready (#3108).
    if OK_CONCLUSIONS.contains(&concl) {
      return Ok(ReviewStatus::Success);
    }
    return Ok(review_message(c.get("title").and_then(Value::as_str)));
  }
  Ok(status.unwrap_or(ReviewStatus::Absent))
}

/// Fetches and validates the GitHub App identity of a review check run via REST.
pub(crate) fn review_app(run: &mut dyn Runner, repo: &str, head: &str, check: &Value) -> Result<Value, String> {
  let run_id = check.get("databaseId").and_then(Value::as_i64).ok_or("missing review check run ID")?;
  let name = check.get("name").and_then(Value::as_str).unwrap_or("");
  let raw = run.run(&["api".into(), format!("repos/{repo}/check-runs/{run_id}")])?;
  let detail: Value = serde_json::from_str(&raw).map_err(|_| format!("cannot verify review check run {run_id}"))?;
  let obj = detail.as_object().ok_or_else(|| format!("cannot verify review check run {run_id}"))?;
  let has_message = obj.get("message").is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
  let has_errors = obj.get("errors").is_some_and(|v| !v.is_null());
  if has_message
    || has_errors
    || obj.get("id").and_then(Value::as_i64) != Some(run_id)
    || obj.get("head_sha").and_then(Value::as_str) != Some(head)
    || obj.get("name").and_then(Value::as_str) != Some(name)
  {
    return Err(format!("cannot verify review check run {run_id}"));
  }
  let app = obj.get("app").ok_or_else(|| format!("missing app identity for review check run {run_id}"))?;
  let slug = app.get("slug").and_then(Value::as_str).unwrap_or("");
  if slug.is_empty() || slug.chars().any(char::is_whitespace) {
    return Err(format!("missing app identity for review check run {run_id}"));
  }
  Ok(app.clone())
}

/// Validates check-run and status-context evidence before selecting the newest checks,
/// and populates verified `checkSuite.app` entries for review bots.
pub(crate) fn verify_checks(
  run: &mut dyn Runner,
  repo: &str,
  pr: &mut Value,
  required: &BTreeSet<String>,
) -> Result<(), String> {
  let head = pr.get("headRefOid").and_then(Value::as_str).unwrap_or("").to_owned();
  let commit_oid = pr
    .get("commits")
    .and_then(|c| c.get("nodes"))
    .and_then(Value::as_array)
    .and_then(|n| n.first())
    .and_then(|n| n.get("commit"))
    .and_then(|c| c.get("oid"))
    .and_then(Value::as_str)
    .unwrap_or("");
  if head.is_empty() || commit_oid != head {
    return Err("head changed while reading review checks".into());
  }
  let contexts = pr
    .get_mut("commits")
    .and_then(|c| c.get_mut("nodes"))
    .and_then(Value::as_array_mut)
    .and_then(|n| n.first_mut())
    .and_then(|n| n.get_mut("commit"))
    .and_then(|c| c.get_mut("statusCheckRollup"))
    .and_then(|r| r.get_mut("contexts"))
    .ok_or("incomplete check contexts")?;
  let total = contexts.get("totalCount").and_then(Value::as_u64).ok_or("incomplete check contexts")?;
  let nodes = contexts.get_mut("nodes").and_then(Value::as_array_mut).ok_or("incomplete check contexts")?;
  if total as usize != nodes.len() {
    return Err("incomplete check contexts".into());
  }
  let mut seen: BTreeSet<i64> = BTreeSet::new();
  for check in nodes.iter_mut() {
    let typename = check.get("__typename").and_then(Value::as_str).unwrap_or("");
    if typename == "StatusContext" {
      let ctx = check.get("context").and_then(Value::as_str).unwrap_or("");
      let created = check.get("createdAt").and_then(Value::as_str).unwrap_or("");
      if required.contains(ctx) && created.is_empty() {
        return Err("missing required status timestamp".into());
      }
      if ctx == "CodeRabbit" {
        let login = check.get("creator").and_then(|cr| cr.get("login")).and_then(Value::as_str).unwrap_or("");
        let state = check.get("state").and_then(Value::as_str).unwrap_or("");
        if login.is_empty() || created.is_empty() || !VALID_STATUS_STATES.contains(&state) {
          return Err("incomplete CodeRabbit status".into());
        }
      }
      continue;
    }
    let name = check.get("name").and_then(Value::as_str).unwrap_or("").to_owned();
    if typename != "CheckRun" || name.is_empty() {
      return Err("unknown check context".into());
    }
    let is_review = review_app_slug(&name).is_some();
    if !is_review && !required.contains(&name) {
      continue;
    }
    let run_id = match check.get("databaseId") {
      | Some(Value::Number(num)) => num.as_i64().filter(|&v| v > 0),
      | _ => None,
    }
    .ok_or("missing or ambiguous check run ID")?;
    if !seen.insert(run_id) {
      return Err("missing or ambiguous check run ID".into());
    }
    let suite_created =
      check.get("checkSuite").and_then(|s| s.get("createdAt")).and_then(Value::as_str).filter(|s| !s.is_empty());
    if is_review && suite_created.is_none() {
      return Err("missing or ambiguous review run".into());
    }
    let status = check.get("status").and_then(Value::as_str).unwrap_or("");
    if status == "COMPLETED" {
      let concl = check.get("conclusion").and_then(Value::as_str).unwrap_or("");
      if !RUN_CONCLUSIONS.contains(&concl) {
        return Err("unknown check conclusion".into());
      }
    } else if !PENDING_RUN_STATUSES.contains(&status) {
      return Err("unknown check run status".into());
    }
    if is_review {
      let app = review_app(run, repo, &head, check)?;
      if let Some(suite) = check.get_mut("checkSuite").and_then(Value::as_object_mut) {
        suite.insert("app".into(), app);
      } else {
        return Err("missing or ambiguous review run".into());
      }
    }
  }
  Ok(())
}

fn epoch_secs(node: &Value) -> Result<u64, String> {
  let raw = node.get("createdAt").and_then(Value::as_str).ok_or("missing createdAt")?;
  u64::try_from(parse_rfc3339_secs(raw)?).map_err(|_| format!("timestamp before 1970 `{raw}`"))
}

/// Reads the latest failure removal from a page of `RemovedFromMergeQueueEvent`, oldest first.
///
/// `beforeCommit` of the event is the commit of the merge group, not the removed PR head.
fn queue_removal(history: &Value) -> Result<QueueRemoval, String> {
  let nodes = history.get("nodes").and_then(Value::as_array).ok_or("incomplete merge queue history")?;
  let truncated = history
    .get("pageInfo")
    .and_then(|p| p.get("hasPreviousPage"))
    .and_then(Value::as_bool)
    .ok_or("incomplete merge queue history")?;
  let failed =
    nodes.iter().rfind(|e| !NOT_EJECTED_REASONS.contains(&e.get("reason").and_then(Value::as_str).unwrap_or("")));
  match (failed, truncated) {
    | (Some(event), _) => Ok(QueueRemoval::Failed { at: epoch_secs(event)? }),
    | (None, false) => Ok(QueueRemoval::None),
    | (None, true) => Ok(QueueRemoval::Hidden { before: nodes.first().map_or(Ok(u64::MAX), epoch_secs)? }),
  }
}

/// Earliest check suite of the head commit, which GitHub creates when it receives the push.
///
/// Returns `None` when there is no suite yet or the list is cut off.
fn first_seen(commit: &Value) -> Result<Option<u64>, String> {
  let Some(suites) = commit.get("checkSuites").filter(|s| !s.is_null()) else {
    return Ok(None);
  };
  let nodes = suites.get("nodes").and_then(Value::as_array).ok_or("incomplete check suites")?;
  let total = suites.get("totalCount").and_then(Value::as_u64).ok_or("incomplete check suites")?;
  if total != nodes.len() as u64 {
    return Ok(None);
  }
  Ok(nodes.iter().map(epoch_secs).collect::<Result<Vec<_>, _>>()?.into_iter().min())
}

/// Why the merge queue history blocks the head commit, or `None` when it does not.
pub(crate) fn ejection(history: &Value, head_commit: &Value) -> Result<Option<String>, String> {
  let removal = queue_removal(history)?;
  if !is_head_ejected(removal, first_seen(head_commit)?) {
    return Ok(None);
  }
  Ok(match removal {
    | QueueRemoval::None => None,
    | QueueRemoval::Failed { at } => {
      let at = i64::try_from(at).map_err(|_| "removal time out of range")?;
      Some(format!("the merge queue removed this head with a failure at {}", format_utc_rfc3339(at)))
    },
    | QueueRemoval::Hidden { .. } => {
      Some("the merge queue history is cut off and may hide a failure of this head".to_owned())
    },
  })
}

/// Converts a verified GraphQL PR node into a `Pull` record with attached `SnapshotEvidence`.
pub(crate) fn to_pull(
  r: &Value,
  required: &BTreeSet<String>,
  now_secs: i64,
  evidence: SnapshotEvidence,
) -> Result<Pull, String> {
  let number = r.get("number").and_then(Value::as_u64).ok_or("missing PR number")?;
  let head = r.get("headRefOid").and_then(Value::as_str).unwrap_or("").to_owned();
  let empty_obj = json!({});
  let head_commit = r
    .get("commits")
    .and_then(|c| c.get("nodes"))
    .and_then(Value::as_array)
    .and_then(|n| n.first())
    .and_then(|n| n.get("commit"))
    .unwrap_or(&empty_obj);
  if head_commit.get("oid").and_then(Value::as_str) != Some(head.as_str()) {
    return Err(format!("#{number} head changed while reading checks"));
  }
  let empty_vec = Vec::new();
  let context_nodes = head_commit
    .get("statusCheckRollup")
    .and_then(|s| s.get("contexts"))
    .and_then(|c| c.get("nodes"))
    .and_then(Value::as_array)
    .unwrap_or(&empty_vec);
  let labels_obj = r.get("labels").ok_or_else(|| format!("#{number} incomplete labels"))?;
  let labels_total =
    labels_obj.get("totalCount").and_then(Value::as_u64).ok_or_else(|| format!("#{number} incomplete labels"))?;
  let labels_nodes =
    labels_obj.get("nodes").and_then(Value::as_array).ok_or_else(|| format!("#{number} incomplete labels"))?;
  if labels_total as usize != labels_nodes.len() {
    return Err(format!("#{number} incomplete labels"));
  }
  let mut labels: BTreeSet<&str> = BTreeSet::new();
  for node in labels_nodes {
    let name = node
      .get("name")
      .and_then(Value::as_str)
      .filter(|s| !s.is_empty())
      .ok_or_else(|| format!("#{number} unreadable label"))?;
    labels.insert(name);
  }
  let bugbot = latest_check(context_nodes, "Cursor Bugbot");
  let bugbot_running = bugbot.is_some_and(|c| c.get("status").and_then(Value::as_str) != Some("COMPLETED"));
  let cr_state = coderabbit_state(r, context_nodes)?;
  let since = review_start(r, head_commit, context_nodes);
  let review = ReviewGate::evaluate(&since, now_secs, cr_state, bugbot_running)?;
  let ready_nodes = r.get("ready").and_then(|x| x.get("nodes")).and_then(Value::as_array).unwrap_or(&empty_vec);
  let checks = required_checks(context_nodes, required, ready_since(ready_nodes))?;
  let threads = r.get("reviewThreads").and_then(|t| t.get("nodes")).and_then(Value::as_array).unwrap_or(&empty_vec);
  let unresolved =
    threads.iter().filter(|t| t.get("isResolved").and_then(Value::as_bool) == Some(false)).count() as u32;
  let queue_history = r.get("queueRemovals").unwrap_or(&Value::Null);
  let mergeable_raw = r.get("mergeable").and_then(Value::as_str).unwrap_or("UNKNOWN").to_owned();
  let merge_state_raw = r.get("mergeStateStatus").and_then(Value::as_str).unwrap_or("UNKNOWN").to_owned();
  let auto_merge_obj = r.get("autoMergeRequest").filter(|v| !v.is_null());
  let additions = r.get("additions").and_then(Value::as_u64).unwrap_or(0);
  let deletions = r.get("deletions").and_then(Value::as_u64).unwrap_or(0);

  Ok(Pull {
    number,
    head: head.clone(),
    created_at: r.get("createdAt").and_then(Value::as_str).unwrap_or("").to_owned(),
    bug: labels.contains(BUG_LABEL),
    lines: additions.saturating_add(deletions),
    hold: labels.contains(HOLD_LABEL),
    checks,
    unresolved,
    current: false,
    mergeable: parse_mergeable(&mergeable_raw),
    mergeable_raw,
    merge_state: parse_merge_state(&merge_state_raw),
    merge_state_raw,
    auto_merge: auto_merge_obj.is_some(),
    armed_at: auto_merge_obj.and_then(|a| a.get("enabledAt")).and_then(Value::as_str).unwrap_or("").to_owned(),
    in_queue: r
      .get("isInMergeQueue")
      .and_then(Value::as_bool)
      .ok_or_else(|| format!("#{number} unknown merge queue membership"))?,
    ejection: ejection(queue_history, head_commit).map_err(|e| format!("#{number} {e}"))?,
    ejected_label: labels.contains(EJECTED_LABEL),
    conflict_noted: false,
    review,
    evidence,
  })
}
