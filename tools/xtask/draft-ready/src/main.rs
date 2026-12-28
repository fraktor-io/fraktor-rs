// SPDX-License-Identifier: Apache-2.0
use draft_ready::Failure::{Skip, Stop};
use draft_ready::{
  count_queued_heavy_runs, parse_merge_queue_depth, queued_page, reconcile_with_refresh, Failure, Limits, Nodes,
  PrRunnerCounts, ReconcileOptions, RefreshNeed, ResourceRefresh, RunnerPages, Snapshot,
};
use draft_ready_domain::admission::{
  isolate_forbidden, parse_backpressure_limit, parse_runner_headroom_limit, BackpressureLimit, RunnerHeadroomLimit,
};
use draft_ready_domain::queued_page::{decide_queued_page, QueuedPageDecision, QUEUED_RUNS_PER_PAGE};
use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use serde_json::Value;
use std::{
  collections::HashSet,
  env,
  process::{Command, ExitCode},
  thread,
  time::Duration,
};

const READ_RETRY_POLICY: BackoffPolicy = BackoffPolicy::new(1_000, 4_000, 2, 3, Some(3_000));
const QUEUED_RUNS_RETRY_POLICY: BackoffPolicy = BackoffPolicy::new(1_000, 8_000, 2, 5, Some(15_000));
const TIMEOUT_EXIT_CODE: i32 = 124;
const WORKFLOWS_ENDPOINT_PREFIX: &str = "/repos/fraktor-io/fraktor-rs/actions/workflows/";
const PR_RUNNERS_ENDPOINT_PREFIX: &str = "/repos/fraktor-io/fraktor-rs/actions/runners?per_page=100&page=";
const LIST: &str = r#"query($cursor:String){
  repository(owner:"fraktor-io", name:"fraktor-rs"){
    mergeQueue(branch:"main"){entries{totalCount}}
    pullRequests(first:100,after:$cursor,states:OPEN,baseRefName:"main"){
      totalCount pageInfo{hasNextPage endCursor} nodes{
        id number isDraft createdAt isInMergeQueue mergeable
        labels(first:100){totalCount nodes{name}}
        reviewThreads(first:100){totalCount pageInfo{hasNextPage endCursor} nodes{isResolved}}
        files(first:100){totalCount nodes{path}}
        commits(last:1){nodes{commit{statusCheckRollup{
          contexts(first:100){totalCount nodes{
            __typename
            ... on CheckRun{name conclusion}
            ... on StatusContext{state}
          }}
        }}}}
      }
    }
  }
}"#;

const MQ_DEPTH: &str = r#"query{
  repository(owner:"fraktor-io", name:"fraktor-rs"){
    mergeQueue(branch:"main"){entries{totalCount}}
  }
}"#;

const READ: &str = r#"query($id:ID!, $labels:String, $checks:String, $threads:String){
  node(id:$id){... on PullRequest{
    id number state mergeable isDraft isInMergeQueue baseRefName headRefOid headRepository{nameWithOwner}
    timelineItems(first:1,itemTypes:[CONVERT_TO_DRAFT_EVENT]){nodes{__typename}}
    reviewThreads(first:100,after:$threads){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}}
    labels(first:100,after:$labels){totalCount pageInfo{hasNextPage endCursor} nodes{id name}}
    reviewThreads(first:100,after:$threads){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}}
    commits(last:1){nodes{commit{oid statusCheckRollup{
      contexts(first:100,after:$checks){totalCount pageInfo{hasNextPage endCursor} nodes{
        __typename
        ... on CheckRun{id name status conclusion databaseId startedAt completedAt checkSuite{createdAt workflowRun{event workflow{name}}}}
        ... on StatusContext{id context state createdAt}
      }}
    }}}}
  }}
}"#;

const READY: &str = r#"mutation($id:ID!){
  markPullRequestReadyForReview(input:{pullRequestId:$id}){pullRequest{id isDraft}}
}"#;

struct Credentials {
  read: String,
  write: Option<String>,
  runners: Option<String>,
}

impl Credentials {
  fn new(act: bool, read: String, write: Option<String>, runners: Option<String>) -> Result<Self, Failure> {
    let write = write.filter(|token| act && !token.trim().is_empty());
    let runners = runners.filter(|token| !token.trim().is_empty());
    if read.trim().is_empty() {
      return Err(Stop("credentials", "missing read credential"));
    }
    if act && write.is_none() {
      return Err(Stop("credentials", "missing write credential"));
    }
    Ok(Self { read, write, runners })
  }

  fn command(&self, query: &str) -> Result<Command, Failure> {
    let token = match query {
      | LIST | MQ_DEPTH | READ => &self.read,
      | READY => self.write.as_ref().ok_or(Stop("promote", "missing write credential"))?,
      | _ => return Err(Stop("graphql", "unknown operation")),
    };
    let mut cmd = Command::new("timeout");
    cmd
      .env_remove("DRAFT_READY_READ_TOKEN")
      .env_remove("DRAFT_READY_WRITE_TOKEN")
      .env_remove("DRAFT_READY_RUNNERS_TOKEN")
      .env("GH_TOKEN", token);
    cmd.args(["30s", "gh", "api", "graphql", "-f", &format!("query={query}")]);
    Ok(cmd)
  }

  fn rest_command(&self, endpoint: &str) -> Command {
    self.rest_command_with_token(&self.read, endpoint)
  }

  fn rest_runners_command(&self, endpoint: &str) -> Command {
    let token = self.runners.as_deref().unwrap_or(&self.read);
    self.rest_command_with_token(token, endpoint)
  }

  fn rest_command_with_token(&self, token: &str, endpoint: &str) -> Command {
    let mut cmd = Command::new("timeout");
    cmd
      .env_remove("DRAFT_READY_READ_TOKEN")
      .env_remove("DRAFT_READY_WRITE_TOKEN")
      .env_remove("DRAFT_READY_RUNNERS_TOKEN")
      .env("GH_TOKEN", token);
    cmd.args(["30s", "gh", "api", endpoint]);
    cmd
  }
}

fn decode_rest(operation: &'static str, success: bool, stdout: &[u8], stderr: &[u8]) -> Result<Value, Failure> {
  let error = String::from_utf8_lossy(stderr);
  for reason in ["HTTP 401", "HTTP 403", "HTTP 429", "rate limit", "Resource not accessible"] {
    if error.contains(reason) {
      return Err(Stop(operation, reason));
    }
  }
  if !success {
    return Err(Stop(operation, "REST request failed"));
  }
  let body: Value = serde_json::from_slice(stdout).map_err(|_| Stop(operation, "invalid JSON response"))?;
  if !body.is_object() {
    return Err(Stop(operation, "invalid JSON response"));
  }
  Ok(body)
}

/// Asks for one workflow at a time, so the queued runs of light workflows cannot fill the list.
fn queued_runs_endpoint(workflow_path: &str, pages_before: u32) -> String {
  let file = workflow_path.rsplit('/').next().unwrap_or(workflow_path);
  let page = u64::from(pages_before) + 1;
  format!("{WORKFLOWS_ENDPOINT_PREFIX}{file}/runs?status=queued&per_page={QUEUED_RUNS_PER_PAGE}&page={page}")
}

fn queued_runs_retry_delay(pages_before: u32, body: &Value, backoff: &mut BackoffSchedule) -> Option<u64> {
  let (total, runs) = queued_page(body).ok()?;
  match decide_queued_page(pages_before, total, runs.len() as u64, backoff.next_delay_ms(None)) {
    | QueuedPageDecision::RetryAfter(delay_ms) => Some(delay_ms),
    | QueuedPageDecision::Count | QueuedPageDecision::ReadNext | QueuedPageDecision::Backpressure => None,
  }
}

/// `queued_pages_before` is set for a page of queued runs, which is read again when it is empty
/// although runs are left.
fn rest_with_retry<F, S>(
  operation: &'static str,
  queued_pages_before: Option<u32>,
  mut exec: F,
  mut sleep_fn: S,
) -> Result<Value, Failure>
where
  F: FnMut() -> Result<(bool, Option<i32>, Vec<u8>, Vec<u8>), Failure>,
  S: FnMut(Duration),
{
  let mut backoff =
    BackoffSchedule::new(if queued_pages_before.is_some() { QUEUED_RUNS_RETRY_POLICY } else { READ_RETRY_POLICY });
  loop {
    let (success, code, stdout, stderr) = exec()?;
    let delay_ms = match decode_rest(operation, success, &stdout, &stderr) {
      | Ok(body) => {
        let retry = queued_pages_before.and_then(|pages| queued_runs_retry_delay(pages, &body, &mut backoff));
        let Some(delay_ms) = retry else {
          return Ok(body);
        };
        eprintln!("draft-ready: queued-runs: retrying incomplete queued runs after {delay_ms} ms");
        delay_ms
      },
      // The first two wait slots also cover transport failures.
      | Err(err @ Stop(_, "REST request failed"))
        if backoff.retries_planned() < READ_RETRY_POLICY.max_attempts - 1
          && is_retryable_read_failure(operation, code, &stderr) =>
      {
        backoff.next_delay_ms(None).ok_or(err)?
      },
      | Err(err) => return Err(err),
    };
    sleep_fn(Duration::from_millis(delay_ms));
  }
}

/// `None` holds regular promotions without failing the run.
fn queued_heavy_runs(auth: &Credentials) -> Result<Option<u32>, Failure> {
  count_queued_heavy_runs(|workflow_path, pages_before| {
    let endpoint = queued_runs_endpoint(workflow_path, pages_before);
    rest_with_retry(
      "queued-runs",
      Some(pages_before),
      || {
        let out =
          auth.rest_command(&endpoint).output().map_err(|_| Stop("queued-runs", "cannot start gh via timeout"))?;
        Ok((out.status.success(), out.status.code(), out.stdout, out.stderr))
      },
      thread::sleep,
    )
  })
}

fn pr_runners(auth: &Credentials) -> Result<PrRunnerCounts, Failure> {
  let mut pages = RunnerPages::default();
  let mut page = 1u32;
  loop {
    let endpoint = format!("{PR_RUNNERS_ENDPOINT_PREFIX}{page}");
    let body = rest_with_retry(
      "pr-runners",
      None,
      || {
        let out = auth
          .rest_runners_command(&endpoint)
          .output()
          .map_err(|_| Stop("pr-runners", "cannot start gh via timeout"))?;
        Ok((out.status.success(), out.status.code(), out.stdout, out.stderr))
      },
      thread::sleep,
    )?;
    if !pages.append(&body)? {
      return Ok(pages.counts());
    }
    page += 1;
  }
}

fn is_retryable_read_failure(operation: &str, exit_code: Option<i32>, stderr: &[u8]) -> bool {
  if !matches!(operation, "list" | "mq-depth" | "read" | "queued-runs" | "pr-runners") {
    return false;
  }
  if exit_code == Some(TIMEOUT_EXIT_CODE) {
    return true;
  }
  let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
  [
    "http 502",
    "http 503",
    "http 504",
    "error connecting",
    "tls handshake",
    "timed out",
    "timeout",
    "connection reset",
    "eof",
  ]
  .iter()
  .any(|needle| text.contains(needle))
}

fn graphql_with_retry<F, S>(operation: &'static str, mut exec: F, mut sleep_fn: S) -> Result<Value, Failure>
where
  F: FnMut() -> Result<(bool, Option<i32>, Vec<u8>, Vec<u8>), Failure>,
  S: FnMut(Duration),
{
  let mut backoff = BackoffSchedule::new(READ_RETRY_POLICY);
  loop {
    let (success, code, stdout, stderr) = exec()?;
    match decode(operation, success, &stdout, &stderr) {
      | Ok(data) => return Ok(data),
      | Err(Skip) if is_retryable_read_failure(operation, code, &stderr) => {
        let Some(delay_ms) = backoff.next_delay_ms(None) else {
          return Err(Skip);
        };
        sleep_fn(Duration::from_millis(delay_ms));
      },
      | Err(err) => return Err(err),
    }
  }
}

fn graphql(auth: &Credentials, query: &str, vars: &[(&str, Option<&str>)]) -> Result<Value, Failure> {
  let operation = match query {
    | LIST => "list",
    | MQ_DEPTH => "mq-depth",
    | READ => "read",
    | _ => "promote",
  };
  graphql_with_retry(
    operation,
    || {
      let mut cmd = auth.command(query)?;
      for (key, value) in vars {
        if let Some(v) = value {
          cmd.args(["-f", &format!("{key}={v}")]);
        }
      }
      let out = cmd.output().map_err(|_| Stop(operation, "cannot start gh via timeout"))?;
      Ok((out.status.success(), out.status.code(), out.stdout, out.stderr))
    },
    thread::sleep,
  )
}

fn denied_field(path: &Value) -> &'static str {
  let fields = path.as_array().map(Vec::as_slice).unwrap_or_default();
  [
    "slug",
    "app",
    "workflowRun",
    "workflow",
    "checkSuite",
    "timelineItems",
    "statusCheckRollup",
    "reviewThreads",
    "headRepository",
    "labels",
    "reviewThreads",
    "files",
  ]
  .into_iter()
  .find(|field| fields.iter().any(|part| part == field))
  .unwrap_or("unknown field")
}

fn decode(operation: &'static str, success: bool, stdout: &[u8], stderr: &[u8]) -> Result<Value, Failure> {
  let error = String::from_utf8_lossy(stderr);
  for reason in ["HTTP 401", "HTTP 403", "HTTP 429", "rate limit"] {
    if error.contains(reason) {
      return Err(Stop(operation, reason));
    }
  }
  let inaccessible = error.contains("Resource not accessible");
  let body: Value = serde_json::from_slice(stdout).map_err(|_| {
    if inaccessible {
      Stop(operation, "Resource not accessible")
    } else {
      Skip
    }
  })?;
  let mut denied = None;
  if let Some(errors) = body["errors"].as_array() {
    for e in errors {
      for reason in [
        "UNAUTHORIZED",
        "RATE_LIMITED",
        "undefinedField",
        "argumentLiteralsIncompatible",
        "UNAUTHENTICATED",
        "FORBIDDEN",
      ] {
        if e["type"] != reason && e["extensions"]["code"] != reason {
          continue;
        }
        if reason != "FORBIDDEN"
          || !isolate_forbidden(operation == "read", body["data"]["node"].is_object(), e["path"][0] == "node")
        {
          return Err(Stop(operation, reason));
        }
        denied = Some(denied_field(&e["path"]));
      }
    }
  }
  if let Some(field) = denied {
    eprintln!("draft-ready: read: FORBIDDEN on {field}, discarding PR detail");
    return Err(Skip);
  }
  if inaccessible {
    return Err(Stop(operation, "Resource not accessible"));
  }
  if !success || body.get("errors").is_some() || !body["data"].is_object() {
    return Err(Skip);
  }
  Ok(body["data"].clone())
}

#[derive(Default)]
struct Pages {
  nodes: Nodes,
  first: Option<Value>,
  cursors: HashSet<String>,
  next: Option<String>,
}

impl Pages {
  fn append(&mut self, page: &Value) -> Result<(), Failure> {
    let total = page["totalCount"].as_u64().ok_or(Skip)?;
    let batch = page["nodes"].as_array().ok_or(Skip)?;
    if let Some(first) = &self.first {
      if self.next.is_none() {
        return if first == page { Ok(()) } else { Err(Skip) };
      }
      if first["totalCount"] != total {
        return Err(Skip);
      }
    } else {
      self.first = Some(page.clone());
    }
    if batch.is_empty() && total > 0 {
      return Err(Skip);
    }
    for node in batch {
      let id = node["id"].as_str().filter(|s| !s.is_empty()).ok_or(Skip)?;
      if self.nodes.insert(id.into(), node.clone()).is_some() {
        return Err(Skip);
      }
    }
    let info = &page["pageInfo"];
    let more = info["hasNextPage"].as_bool().ok_or(Skip)?;
    let count = self.nodes.len() as u64;
    if count > total || more != (count < total) {
      return Err(Skip);
    }
    self.next = None;
    if more {
      let cursor = info["endCursor"].as_str().filter(|s| !s.is_empty()).ok_or(Skip)?;
      if !self.cursors.insert(cursor.into()) {
        return Err(Skip);
      }
      self.next = Some(cursor.into());
    }
    Ok(())
  }
}

fn read_pages<F>(id: &str, mut fetch: F) -> Result<Snapshot, Failure>
where
  F: FnMut(Option<&str>, Option<&str>, Option<&str>) -> Result<Value, Failure>,
{
  let mut labels = Pages::default();
  let mut checks = Pages::default();
  let mut threads = Pages::default();
  let mut previous = None;
  loop {
    let mut pr = fetch(labels.next.as_deref(), checks.next.as_deref(), threads.next.as_deref())?["node"].take();
    if pr["id"] != id {
      return Err(Skip);
    }
    let names = pr["labels"].take();
    let review_threads = pr["reviewThreads"].take();
    let rollup = pr.pointer_mut("/commits/nodes/0/commit/statusCheckRollup").ok_or(Skip)?;
    let contexts = if rollup.is_null() {
      serde_json::json!({"totalCount":0,"nodes":[],"pageInfo":{"hasNextPage":false}})
    } else {
      rollup.get_mut("contexts").ok_or(Skip)?.take()
    };
    if previous.as_ref().is_some_and(|p| p != &pr) {
      return Err(Skip);
    }
    labels.append(&names)?;
    checks.append(&contexts)?;
    threads.append(&review_threads)?;
    if labels.next.is_none() && checks.next.is_none() && threads.next.is_none() {
      return Ok(Snapshot { pr, labels: labels.nodes, checks: checks.nodes, threads: threads.nodes });
    }
    previous = Some(pr);
  }
}

fn read(auth: &Credentials, id: &str) -> Result<Snapshot, Failure> {
  read_pages(id, |labels, checks, threads| {
    graphql(auth, READ, &[("id", Some(id)), ("labels", labels), ("checks", checks), ("threads", threads)])
  })
}

fn promote(auth: &Credentials, id: &str) -> Result<(), Failure> {
  let data = graphql(auth, READY, &[("id", Some(id))])?;
  let result = &data["markPullRequestReadyForReview"]["pullRequest"];
  if result["id"] != id || result["isDraft"] != false {
    return Err(Stop("promote", "unexpected mutation response"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match run() {
    | Ok(()) => return ExitCode::SUCCESS,
    | Err(Stop(operation, reason)) => eprintln!("draft-ready: {operation}: {reason}"),
    | Err(Skip) => eprintln!("draft-ready: list: incomplete GraphQL response or pagination"),
  }
  ExitCode::FAILURE
}

fn read_env(key: &str) -> String {
  match env::var(key) {
    | Ok(value) => value,
    | Err(env::VarError::NotPresent) => String::new(),
    | Err(env::VarError::NotUnicode(_)) => "invalid encoding".into(),
  }
}

fn log_secondary_failure(err: Failure) {
  if let Stop(operation, reason) = err {
    eprintln!("draft-ready: {operation}: {reason}");
  }
}

fn record_poll_error(slot: &mut Option<Failure>, err: Failure) {
  if slot.is_some() {
    log_secondary_failure(err);
  } else {
    *slot = Some(err);
  }
}

fn fetch_mq_depth(auth: &Credentials) -> Result<u32, Failure> {
  let data = graphql(auth, MQ_DEPTH, &[]).map_err(|err| match err {
    | Skip => Stop("mq-depth", "incomplete mergeQueue response"),
    | fatal => fatal,
  })?;
  parse_merge_queue_depth(&data["repository"])
}

fn refresh_live_resources(auth: &Credentials, need: RefreshNeed, poll_error: &mut Option<Failure>) -> ResourceRefresh {
  let mq_depth = if need.mq_depth {
    match fetch_mq_depth(auth) {
      | Ok(depth) => Some(depth),
      | Err(err) => {
        record_poll_error(poll_error, err);
        None
      },
    }
  } else {
    None
  };
  let queued_heavy_runs = if need.queued_heavy_runs {
    match queued_heavy_runs(auth) {
      | Ok(count) => count,
      | Err(err) => {
        record_poll_error(poll_error, err);
        None
      },
    }
  } else {
    None
  };
  let pr_runners = if need.pr_runners {
    match pr_runners(auth) {
      | Ok(counts) => Some(counts),
      | Err(err) => {
        record_poll_error(poll_error, err);
        None
      },
    }
  } else {
    None
  };
  ResourceRefresh { mq_depth, queued_heavy_runs, pr_runners }
}

fn run() -> Result<(), Failure> {
  let auth = Credentials::new(
    env::var("AUTO_READY_MODE").as_deref() == Ok("act"),
    env::var("DRAFT_READY_READ_TOKEN").unwrap_or_default(),
    env::var("DRAFT_READY_WRITE_TOKEN").ok(),
    env::var("DRAFT_READY_RUNNERS_TOKEN").ok(),
  )?;
  let mut prs = Pages::default();
  let mut mq_depth = 0u32;
  loop {
    let data = graphql(&auth, LIST, &[("cursor", prs.next.as_deref())])?;
    let repo = &data["repository"];
    mq_depth = mq_depth.max(parse_merge_queue_depth(repo)?);
    prs.append(&repo["pullRequests"])?;
    if prs.next.is_none() {
      break;
    }
  }
  let raw_cap = read_env("DRAFT_READY_MAX_ACTIVE_READY");
  let raw_boost_max_ready = read_env("DRAFT_READY_BOOST_MAX_READY");
  let raw_target_mq_depth = read_env("DRAFT_READY_TARGET_MQ_DEPTH");
  let raw_hard_max_ready = read_env("DRAFT_READY_HARD_MAX_READY");
  let raw_max_queued = read_env("DRAFT_READY_MAX_QUEUED_RUNS");
  let raw_min_free_pr_runners = read_env("DRAFT_READY_MIN_FREE_PR_RUNNERS");
  let raw_required_reviewers = read_env("DRAFT_READY_REQUIRED_REVIEWERS");
  let mut poll_error = None;
  let queued = match parse_backpressure_limit(&raw_max_queued) {
    | BackpressureLimit::Max(_) => match queued_heavy_runs(&auth) {
      | Ok(count) => count,
      | Err(err) => {
        record_poll_error(&mut poll_error, err);
        None
      },
    },
    | BackpressureLimit::Unlimited | BackpressureLimit::Unavailable | BackpressureLimit::Invalid => Some(0),
  };
  let runners = match parse_runner_headroom_limit(&raw_min_free_pr_runners) {
    | RunnerHeadroomLimit::MinFree(_) => match pr_runners(&auth) {
      | Ok(counts) => Some(counts),
      | Err(err) => {
        record_poll_error(&mut poll_error, err);
        None
      },
    },
    | RunnerHeadroomLimit::Disabled | RunnerHeadroomLimit::Unavailable | RunnerHeadroomLimit::Invalid => None,
  };
  let result = reconcile_with_refresh(
    prs.nodes,
    ReconcileOptions {
      limits: Limits {
        raw_cap: &raw_cap,
        raw_boost_max_ready: &raw_boost_max_ready,
        raw_target_mq_depth: &raw_target_mq_depth,
        raw_hard_max_ready: &raw_hard_max_ready,
        mq_depth,
        raw_max_queued: &raw_max_queued,
        queued_heavy_runs: queued,
        raw_min_free_pr_runners: &raw_min_free_pr_runners,
        pr_runners: runners,
        raw_required_reviewers: &raw_required_reviewers,
      },
      act: auth.write.is_some(),
    },
    |id| read(&auth, id),
    |id| promote(&auth, id),
    |need| Ok(Some(refresh_live_resources(&auth, need, &mut poll_error))),
  );
  match (result, poll_error) {
    | (Ok(()), None) => Ok(()),
    | (Ok(()), Some(err)) => Err(err),
    | (Err(err), None) => Err(err),
    | (Err(err), Some(secondary)) => {
      log_secondary_failure(secondary);
      Err(err)
    },
  }
}

#[cfg(test)]
#[path = "pages_test.rs"]
mod tests;
