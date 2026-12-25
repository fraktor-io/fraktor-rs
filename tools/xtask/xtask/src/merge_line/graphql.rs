// SPDX-License-Identifier: Apache-2.0
//! GitHub GraphQL/REST transport, complete pagination, bounded retries, and head-revalidated writes.
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::{
  collections::{BTreeMap, BTreeSet},
  ffi::OsString,
  io::{self, Read},
  process::{Child, Command, ExitStatus, Stdio},
  sync::mpsc,
  thread,
  time::{Duration, Instant},
};

use merge_line_domain::{
  authorize_enqueue, authorize_write, decide_unread_pull, MergeableState, Mode, SnapshotEvidence, Stage,
  UnreadPullAction,
};
use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use serde_json::{Map, Value};

use super::{
  checks::{to_pull, verify_checks},
  types::{base_candidates, conflict_comment, Action, ActionKind, Decision, Line, Pull, EJECTED_LABEL},
};

const THREAD_FIELDS: &str =
  "reviewThreads(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}}";

const CHECK_FIELDS: &str = "commits(last:1){nodes{commit{oid committedDate statusCheckRollup{\n\
  contexts(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{__typename\n\
  ... on CheckRun{id name status conclusion startedAt completedAt databaseId title checkSuite{createdAt}}\n\
  ... on StatusContext{id context state createdAt description creator{login}}}}}}}}";

const LIST_QUERY: &str = "query($owner:String!,$name:String!,$cursor:String){repository(owner:$owner,name:$name){\n\
  pullRequests(states:OPEN,baseRefName:\"main\",first:100,after:$cursor,orderBy:{field:CREATED_AT,direction:ASC}){\n\
  pageInfo{hasNextPage endCursor} nodes{number headRefOid isDraft isCrossRepository isInMergeQueue}}}}";

const PR_FIELDS_PREFIX: &str = "id number headRefOid createdAt additions deletions mergeable mergeStateStatus isInMergeQueue\n\
  autoMergeRequest{enabledAt}\n\
  ready:timelineItems(last:1,itemTypes:[READY_FOR_REVIEW_EVENT]){nodes{... on ReadyForReviewEvent{createdAt}}}\n\
  lastForcePush:timelineItems(last:1,itemTypes:[HEAD_REF_FORCE_PUSHED_EVENT]){nodes{... on HeadRefForcePushedEvent{createdAt}}}\n\
  reviews(last:100){nodes{author{login} commit{oid} submittedAt}}\n\
  labels(first:100){totalCount nodes{name}}\n\
  queueRemovals:timelineItems(last:100,itemTypes:[REMOVED_FROM_MERGE_QUEUE_EVENT]){pageInfo{hasPreviousPage}\n\
  nodes{... on RemovedFromMergeQueueEvent{createdAt reason}}}\n\
  commits(last:1){nodes{commit{checkSuites(first:100){totalCount nodes{createdAt}}}}}\n";

const ARM_MUTATION: &str = "mutation($id:ID!,$head:GitObjectID!){enablePullRequestAutoMerge(\
  input:{pullRequestId:$id,expectedHeadOid:$head,mergeMethod:SQUASH}){clientMutationId}}";

const DEFAULT_GH_TIMEOUT: Duration = Duration::from_secs(120);

/// Abstraction over `gh` CLI invocations for offline testing and retry wrapping.
pub(crate) trait Runner {
  fn run(&mut self, args: &[String]) -> Result<String, String>;
}

/// Live `gh` CLI runner with a per-invocation subprocess deadline.
pub(crate) struct GhRunner {
  program: OsString,
  pub(crate) timeout: Duration,
}

impl GhRunner {
  pub(crate) fn new() -> Self {
    Self::with_command("gh", DEFAULT_GH_TIMEOUT)
  }

  pub(crate) fn with_command(program: impl Into<OsString>, timeout: Duration) -> Self {
    Self { program: program.into(), timeout }
  }
}

fn spawn_pipe_reader(mut pipe: impl Read + Send + 'static) -> mpsc::Receiver<io::Result<Vec<u8>>> {
  let (tx, rx) = mpsc::channel();
  thread::spawn(move || {
    let mut bytes = Vec::new();
    let result = pipe.read_to_end(&mut bytes).map(|_| bytes);
    drop(tx.send(result));
  });
  rx
}

#[cfg(unix)]
fn terminate_process_group(pgid: u32) {
  if let Ok(pid) = libc::pid_t::try_from(pgid) {
    if pid > 0 {
      unsafe {
        libc::kill(-pid, libc::SIGKILL);
      }
    }
  }
}

#[cfg(not(unix))]
fn terminate_process_group(_pgid: u32) {}

fn reap_until(child: &mut Child, deadline: Instant) {
  let mut backoff = BackoffSchedule::new(BackoffPolicy::unbounded(2, 10, 2));
  loop {
    match child.try_wait() {
      | Ok(Some(_)) | Err(_) => return,
      | Ok(None) => {},
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
      return;
    }
    let remaining_ms = remaining.as_millis().min(u64::MAX as u128) as u64;
    let sleep_ms = backoff.next_delay_ms(Some(remaining_ms)).unwrap_or(remaining_ms);
    let sleep_dur = if sleep_ms == 0 { remaining } else { Duration::from_millis(sleep_ms).min(remaining) };
    thread::sleep(sleep_dur);
  }
}

fn kill_process_tree(child: &mut Child, pgid: u32, deadline: Instant, timeout: Duration) {
  terminate_process_group(pgid);
  drop(child.kill());
  let cleanup_deadline = deadline.max(Instant::now() + Duration::from_millis(25).min(timeout));
  reap_until(child, cleanup_deadline);
}

fn wait_with_timeout(
  child: &mut Child,
  pgid: u32,
  deadline: Instant,
  timeout: Duration,
  head_args: &str,
) -> Result<ExitStatus, String> {
  let mut poll_backoff = BackoffSchedule::new(BackoffPolicy::unbounded(5, 50, 2));
  loop {
    match child.try_wait() {
      | Ok(Some(status)) => return Ok(status),
      | Ok(None) => {},
      | Err(e) => {
        kill_process_tree(child, pgid, deadline, timeout);
        return Err(format!("gh wait failed: {e}"));
      },
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
      kill_process_tree(child, pgid, deadline, timeout);
      return Err(format!("gh {head_args}: timed out after {}ms", timeout.as_millis()));
    }
    let remaining_ms = remaining.as_millis().min(u64::MAX as u128) as u64;
    let sleep_ms = poll_backoff.next_delay_ms(Some(remaining_ms)).unwrap_or(remaining_ms);
    let sleep_dur = if sleep_ms == 0 { remaining } else { Duration::from_millis(sleep_ms).min(remaining) };
    thread::sleep(sleep_dur);
  }
}

fn collect_pipe(
  rx: mpsc::Receiver<io::Result<Vec<u8>>>,
  deadline: Instant,
  timeout: Duration,
  head_args: &str,
  stream: &str,
) -> Result<Vec<u8>, String> {
  let remaining = deadline.saturating_duration_since(Instant::now());
  match rx.recv_timeout(remaining) {
    | Ok(Ok(bytes)) => Ok(bytes),
    | Ok(Err(e)) => Err(format!("gh {stream} read failed: {e}")),
    | Err(mpsc::RecvTimeoutError::Timeout) => {
      Err(format!("gh {head_args}: timed out after {}ms collecting {stream}", timeout.as_millis()))
    },
    | Err(mpsc::RecvTimeoutError::Disconnected) => Err(format!("gh {stream} reader thread panicked")),
  }
}

impl Runner for GhRunner {
  fn run(&mut self, args: &[String]) -> Result<String, String> {
    let head_args = args.iter().take(2).cloned().collect::<Vec<_>>().join(" ");
    let deadline = Instant::now() + self.timeout;
    let mut cmd = Command::new(&self.program);
    cmd.args(args).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    #[cfg(unix)]
    {
      cmd.process_group(0);
    }
    let mut child = cmd.spawn().map_err(|e| format!("gh failed to start: {e}"))?;
    let pgid = child.id();
    let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
      kill_process_tree(&mut child, pgid, deadline, self.timeout);
      return Err("gh stdio pipe unavailable".into());
    };
    let stdout_rx = spawn_pipe_reader(stdout);
    let stderr_rx = spawn_pipe_reader(stderr);
    let status = wait_with_timeout(&mut child, pgid, deadline, self.timeout, &head_args)?;
    let stdout_bytes = match collect_pipe(stdout_rx, deadline, self.timeout, &head_args, "stdout") {
      | Ok(bytes) => bytes,
      | Err(err) => {
        terminate_process_group(pgid);
        return Err(err);
      },
    };
    let stderr_bytes = match collect_pipe(stderr_rx, deadline, self.timeout, &head_args, "stderr") {
      | Ok(bytes) => bytes,
      | Err(err) => {
        terminate_process_group(pgid);
        return Err(err);
      },
    };
    if !status.success() {
      let stderr_text = String::from_utf8_lossy(&stderr_bytes);
      let snippet: String = stderr_text.trim().chars().take(300).collect();
      return Err(format!("gh {head_args}: {snippet}"));
    }
    String::from_utf8(stdout_bytes).map_err(|e| format!("gh stdout is not UTF-8: {e}"))
  }
}

pub(crate) fn is_transient_error(message: &str) -> bool {
  let lower = message.to_ascii_lowercase();
  [
    "error connecting",
    "tls handshake",
    "timed out",
    "timeout",
    "connection reset",
    "eof",
    "http 502",
    "http 503",
    "http 504",
  ]
  .iter()
  .any(|needle| lower.contains(needle))
}

/// Bounded exponential-backoff retry wrapper backed by `retry-backoff-domain`.
pub(crate) struct RetryingRunner<R, S> {
  inner: R,
  policy: BackoffPolicy,
  sleep: S,
}

impl<R: Runner> RetryingRunner<R, fn(Duration)> {
  pub(crate) fn new(inner: R) -> Self {
    Self::with_policy(inner, 3, 5_000, 20_000, thread::sleep as fn(Duration))
  }
}

impl<R: Runner, S: FnMut(Duration)> RetryingRunner<R, S> {
  pub(crate) fn with_policy(inner: R, tries: u32, wait_ms: u64, max_wait_ms: u64, sleep: S) -> Self {
    let total = tries.max(1);
    let cap = max_wait_ms.max(wait_ms);
    Self { inner, policy: BackoffPolicy::new(wait_ms, cap, 2, total, None), sleep }
  }
}

impl<R: Runner, S: FnMut(Duration)> Runner for RetryingRunner<R, S> {
  fn run(&mut self, args: &[String]) -> Result<String, String> {
    let mut schedule = BackoffSchedule::new(self.policy);
    loop {
      match self.inner.run(args) {
        | Ok(out) => return Ok(out),
        | Err(err) => {
          if !is_transient_error(&err) {
            return Err(err);
          }
          let Some(delay_ms) = schedule.next_delay_ms(None) else {
            return Err(err);
          };
          (self.sleep)(Duration::from_millis(delay_ms));
        },
      }
    }
  }
}

fn split_repo(repo: &str) -> Result<(&str, &str), String> {
  let (owner, name) = repo.split_once('/').ok_or_else(|| format!("invalid repo `{repo}`: expected owner/name"))?;
  if owner.is_empty() || name.is_empty() || name.contains('/') {
    return Err(format!("invalid repo `{repo}`: expected owner/name"));
  }
  Ok((owner, name))
}

pub(crate) fn graphql(run: &mut dyn Runner, query: &str, variables: &[(&str, &str)]) -> Result<Value, String> {
  let mut args = vec!["api".into(), "graphql".into(), "-f".into(), format!("query={query}")];
  for (key, value) in variables {
    args.push("-f".into());
    args.push(format!("{key}={value}"));
  }
  let raw = run.run(&args)?;
  let response: Value = serde_json::from_str(&raw).map_err(|_| "incomplete GraphQL response".to_owned())?;
  let has_errors = response.get("errors").is_some_and(|e| match e {
    | Value::Null => false,
    | Value::Array(arr) => !arr.is_empty(),
    | _ => true,
  });
  let data = response.get("data").filter(|d| d.is_object()).ok_or("incomplete GraphQL response")?;
  if has_errors {
    return Err("incomplete GraphQL response".into());
  }
  Ok(data.clone())
}

pub(crate) fn list_open(run: &mut dyn Runner, owner: &str, name: &str) -> Result<Vec<Value>, String> {
  let mut nodes = Vec::new();
  let mut cursor: Option<String> = None;
  loop {
    let mut vars = vec![("owner", owner), ("name", name)];
    if let Some(ref c) = cursor {
      vars.push(("cursor", c.as_str()));
    }
    let data = graphql(run, LIST_QUERY, &vars)?;
    let page =
      data.get("repository").and_then(|r| r.get("pullRequests")).ok_or("incomplete open pullRequests response")?;
    let page_nodes = page.get("nodes").and_then(Value::as_array).ok_or("incomplete open pullRequests nodes")?;
    nodes.extend(page_nodes.iter().cloned());
    let has_next = page
      .get("pageInfo")
      .and_then(|p| p.get("hasNextPage"))
      .and_then(Value::as_bool)
      .ok_or("incomplete open pullRequests pageInfo")?;
    if !has_next {
      return Ok(nodes);
    }
    let next_cursor = page
      .get("pageInfo")
      .and_then(|p| p.get("endCursor"))
      .and_then(Value::as_str)
      .filter(|s| !s.is_empty())
      .ok_or("missing open pullRequests cursor")?;
    cursor = Some(next_cursor.to_owned());
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnectionKind {
  Checks,
  Threads,
}

impl ConnectionKind {
  fn fields(self) -> &'static str {
    match self {
      | Self::Checks => CHECK_FIELDS,
      | Self::Threads => THREAD_FIELDS,
    }
  }

  fn label(self) -> &'static str {
    match self {
      | Self::Checks => "check contexts",
      | Self::Threads => "review threads",
    }
  }
}

fn extract_connection(pr: &Value, number: u64, head: &str, kind: ConnectionKind) -> Result<Value, String> {
  if head.is_empty()
    || pr.get("number").and_then(Value::as_u64) != Some(number)
    || pr.get("headRefOid").and_then(Value::as_str) != Some(head)
  {
    return Err(format!("#{number} head changed while reading pages"));
  }
  let page = match kind {
    | ConnectionKind::Threads => pr.get("reviewThreads"),
    | ConnectionKind::Checks => {
      let commits = pr.get("commits").and_then(|c| c.get("nodes")).and_then(Value::as_array);
      let commit = commits.filter(|c| c.len() == 1).and_then(|c| c[0].get("commit"));
      if commit.and_then(|c| c.get("oid")).and_then(Value::as_str) != Some(head) {
        return Err(format!("#{number} commit changed while reading checks"));
      }
      commit.and_then(|c| c.get("statusCheckRollup")).and_then(|s| s.get("contexts"))
    },
  };
  let page = page.filter(|p| p.is_object()).ok_or_else(|| format!("#{number} incomplete connection"))?;
  let valid_total = page.get("totalCount").and_then(Value::as_u64).is_some();
  let valid_nodes = page.get("nodes").and_then(Value::as_array).is_some();
  if !valid_total || !valid_nodes {
    return Err(format!("#{number} incomplete connection"));
  }
  Ok(page.clone())
}

fn collect_pages<F>(first: &mut Value, mut fetch: F, label: &str) -> Result<u32, String>
where
  F: FnMut(&str) -> Result<Value, String>,
{
  let total = first.get("totalCount").and_then(Value::as_u64).ok_or_else(|| format!("{label} inconsistent page"))?;
  let mut page = first.clone();
  let mut nodes: Vec<Value> = Vec::new();
  let mut ids: BTreeSet<String> = BTreeSet::new();
  let mut cursors: BTreeSet<String> = BTreeSet::new();
  loop {
    let page_total = page.get("totalCount").and_then(Value::as_u64);
    let info = page.get("pageInfo").and_then(Value::as_object);
    let more = info.and_then(|i| i.get("hasNextPage")).and_then(Value::as_bool);
    let page_nodes = page.get("nodes").and_then(Value::as_array);
    let (Some(pt), Some(info_obj), Some(has_more), Some(pnodes)) = (page_total, info, more, page_nodes) else {
      return Err(format!("{label} inconsistent page"));
    };
    if pt != total || (total > 0 && pnodes.is_empty()) {
      return Err(format!("{label} inconsistent page"));
    }
    for node in pnodes {
      let key = node.as_object().and_then(|m| m.get("id")).and_then(Value::as_str).unwrap_or("");
      if key.is_empty() || !ids.insert(key.to_owned()) {
        return Err(format!("{label} missing or repeated identity"));
      }
      nodes.push(node.clone());
    }
    if nodes.len() as u64 > total || has_more != ((nodes.len() as u64) < total) {
      return Err(format!("{label} expected {total}, read {}", nodes.len()));
    }
    if !has_more {
      if let Some(obj) = first.as_object_mut() {
        obj.insert("nodes".into(), Value::Array(nodes));
        obj.insert("pageInfo".into(), Value::Object(info_obj.clone()));
      }
      return u32::try_from(total).map_err(|_| format!("{label} count overflow"));
    }
    let cursor = info_obj.get("endCursor").and_then(Value::as_str).unwrap_or("");
    if cursor.is_empty() || !cursors.insert(cursor.to_owned()) {
      return Err(format!("{label} missing or repeated cursor"));
    }
    page = fetch(cursor)?;
  }
}

fn fetch_details(
  run: &mut dyn Runner,
  owner: &str,
  name: &str,
  fields: &str,
  cursor: Option<&str>,
) -> Result<Value, String> {
  let query =
    format!("query($owner:String!,$name:String!,$cursor:String){{repository(owner:$owner,name:$name){{{fields}}}}}");
  let mut vars = vec![("owner", owner), ("name", name)];
  if let Some(c) = cursor {
    vars.push(("cursor", c));
  }
  let data = graphql(run, &query, &vars)?;
  data.get("repository").cloned().ok_or_else(|| "incomplete GraphQL response".into())
}

fn resolutions(page: &Value, number: u64) -> Result<BTreeMap<String, bool>, String> {
  let nodes =
    page.get("nodes").and_then(Value::as_array).ok_or_else(|| format!("#{number} unknown thread resolution"))?;
  let mut map = BTreeMap::new();
  for node in nodes {
    let id = node.get("id").and_then(Value::as_str).ok_or_else(|| format!("#{number} unknown thread resolution"))?;
    let resolved =
      node.get("isResolved").and_then(Value::as_bool).ok_or_else(|| format!("#{number} unknown thread resolution"))?;
    map.insert(id.to_owned(), resolved);
  }
  Ok(map)
}

fn complete_connection(
  run: &mut dyn Runner,
  repo: &str,
  pr: &mut Value,
  number: u64,
  head: &str,
  kind: ConnectionKind,
) -> Result<u32, String> {
  let (owner, name) = split_repo(repo)?;
  let selection = format!("pullRequest(number:{number}){{number headRefOid {}}}", kind.fields());
  let mut first = extract_connection(pr, number, head, kind)?;
  let first_total = first.get("totalCount").and_then(Value::as_u64).unwrap_or(0);
  let first_len = first.get("nodes").and_then(Value::as_array).map_or(0, Vec::len);
  let paged = first_total > first_len as u64;
  let label = format!("#{number} {}", kind.label());

  let count = collect_pages(
    &mut first,
    |cursor| {
      let raw = fetch_details(run, owner, name, &selection, Some(cursor))?;
      extract_connection(raw.get("pullRequest").unwrap_or(&Value::Null), number, head, kind)
    },
    &label,
  )?;

  if kind == ConnectionKind::Threads {
    let states = resolutions(&first, number)?;
    if paged && states.values().all(|&resolved| resolved) {
      let raw = fetch_details(run, owner, name, &selection, None)?;
      let mut fresh = extract_connection(raw.get("pullRequest").unwrap_or(&Value::Null), number, head, kind)?;
      collect_pages(
        &mut fresh,
        |cursor| {
          let page_raw = fetch_details(run, owner, name, &selection, Some(cursor))?;
          extract_connection(page_raw.get("pullRequest").unwrap_or(&Value::Null), number, head, kind)
        },
        &label,
      )?;
      let fresh_total = fresh.get("totalCount").and_then(Value::as_u64);
      if fresh_total != first.get("totalCount").and_then(Value::as_u64) || resolutions(&fresh, number)? != states {
        return Err(format!("#{number} review threads changed during pagination"));
      }
    }
    if let Some(obj) = pr.as_object_mut() {
      obj.insert("reviewThreads".into(), first);
    }
  } else if let Some(rollup) = pr
    .get_mut("commits")
    .and_then(|c| c.get_mut("nodes"))
    .and_then(Value::as_array_mut)
    .and_then(|n| n.first_mut())
    .and_then(|n| n.get_mut("commit"))
    .and_then(|c| c.get_mut("statusCheckRollup"))
    .and_then(Value::as_object_mut)
  {
    rollup.insert("contexts".into(), first);
  }
  Ok(count)
}

/// Reads the first page of every listed PR in one request. A failure here is a failure of the pass.
fn read_details(
  run: &mut dyn Runner,
  repo: &str,
  heads: &BTreeMap<u64, String>,
) -> Result<Map<String, Value>, String> {
  let pr_fields = format!("{PR_FIELDS_PREFIX}{THREAD_FIELDS}{CHECK_FIELDS}");
  let fields =
    heads.keys().map(|n| format!("p{n}:pullRequest(number:{n}){{{pr_fields}}}")).collect::<Vec<_>>().join(" ");
  let (owner, name) = split_repo(repo)?;
  fetch_details(run, owner, name, &fields, None)?
    .as_object()
    .cloned()
    .ok_or_else(|| "incomplete GraphQL response".into())
}

/// Reads the remaining pages of one PR and returns the evidence that every page is complete.
fn read_evidence(
  run: &mut dyn Runner,
  repo: &str,
  pr: &mut Value,
  number: u64,
  head: &str,
) -> Result<SnapshotEvidence, String> {
  let checks_total = complete_connection(run, repo, pr, number, head, ConnectionKind::Checks)?;
  let threads_total = complete_connection(run, repo, pr, number, head, ConnectionKind::Threads)?;
  let labels_complete = pr.get("labels").is_some_and(|l| {
    l.get("totalCount").and_then(Value::as_u64).is_some_and(|tc| {
      l.get("nodes").and_then(Value::as_array).is_some_and(|nodes| {
        tc as usize == nodes.len()
          && nodes.iter().all(|node| node.get("name").and_then(Value::as_str).is_some_and(|s| !s.is_empty()))
      })
    })
  });
  Ok(SnapshotEvidence {
    readable: true,
    head_matches_list: true,
    head_matches_commit: true,
    head_stable_across_pages: true,
    checks_total,
    checks_received: checks_total,
    checks_has_next_page: false,
    checks_ids_unique: true,
    threads_total,
    threads_received: threads_total,
    threads_has_next_page: false,
    threads_ids_unique: true,
    threads_confirmed: true,
    labels_complete,
  })
}

/// Everything the pass reads about all PRs before it looks at one of them.
struct PassContext<'a> {
  repo: &'a str,
  stage: Stage,
  required: BTreeSet<String>,
  now_secs: i64,
}

/// Reads one PR completely and returns its node id with the PR.
fn read_pull(
  run: &mut dyn Runner,
  context: &PassContext<'_>,
  pr: &mut Value,
  number: u64,
  head: &str,
) -> Result<(String, Pull), String> {
  let evidence = read_evidence(run, context.repo, pr, number, head)?;
  verify_checks(run, context.repo, pr, &context.required)?;
  let id = pr.get("id").and_then(Value::as_str).ok_or("missing node id")?.to_owned();
  let mut pull = to_pull(pr, &context.required, context.now_secs, evidence)?;
  if context.stage == Stage::Parallel && pull.mergeable == MergeableState::Conflicting {
    pull.conflict_noted = conflict_noted(run, context.repo, number, &pull.head)?;
  }
  Ok((id, pull))
}

fn require_array(value: &Value) -> Result<&Vec<Value>, String> {
  value.as_array().ok_or_else(|| "unknown required status checks answer for main".into())
}

fn ruleset_names(pages: &Value) -> Result<Vec<Value>, String> {
  let mut names = Vec::new();
  for page in require_array(pages)? {
    for rule in require_array(page)? {
      let obj = rule.as_object().ok_or("unknown ruleset rule for main")?;
      if obj.get("type").and_then(Value::as_str) == Some("required_status_checks") {
        let checks_val = obj.get("parameters").and_then(|p| p.get("required_status_checks")).unwrap_or(&Value::Null);
        for check in require_array(checks_val)? {
          let ctx = check.as_object().and_then(|c| c.get("context")).cloned().unwrap_or(Value::Null);
          names.push(ctx);
        }
      }
    }
  }
  Ok(names)
}

/// Reads the union of classic branch protection and active rulesets required checks for `main`.
pub(crate) fn required_names(run: &mut dyn Runner, repo: &str) -> Result<BTreeSet<String>, String> {
  let classic_raw = run.run(&[
    "api".into(),
    format!("repos/{repo}/branches/main"),
    "--jq".into(),
    ".protection.required_status_checks.contexts".into(),
  ])?;
  let classic: Value =
    serde_json::from_str(&classic_raw).map_err(|_| "unknown required status checks answer for main".to_owned())?;
  let pages_raw = run.run(&[
    "api".into(),
    "--paginate".into(),
    "--slurp".into(),
    format!("repos/{repo}/rules/branches/main?per_page=100"),
  ])?;
  let pages: Value =
    serde_json::from_str(&pages_raw).map_err(|_| "unknown required status checks answer for main".to_owned())?;
  let mut combined: Vec<Value> = require_array(&classic)?.clone();
  combined.extend(ruleset_names(&pages)?);
  let mut names = BTreeSet::new();
  for val in combined {
    let s = val.as_str().filter(|s| !s.is_empty()).ok_or("unknown required status check name for main")?;
    names.insert(s.to_owned());
  }
  if names.is_empty() {
    return Err("no required status checks could be read for main".into());
  }
  Ok(names)
}

pub(crate) fn contains(run: &mut dyn Runner, repo: &str, base: &str, head: &str) -> Result<bool, String> {
  let raw = run.run(&[
    "api".into(),
    format!("repos/{repo}/compare/{base}...{head}?per_page=1"),
    "--jq".into(),
    "{behind_by: .behind_by}".into(),
  ])?;
  let val: Value = serde_json::from_str(&raw).map_err(|_| "invalid compare response".to_owned())?;
  let behind = val.get("behind_by").and_then(Value::as_u64).ok_or("missing behind_by in compare response")?;
  Ok(behind == 0)
}

pub(crate) fn conflict_noted(run: &mut dyn Runner, repo: &str, number: u64, head: &str) -> Result<bool, String> {
  let marker = format!("<!-- merge-line:conflict {head} -->");
  let marker_json = serde_json::to_string(&marker).map_err(|e| e.to_string())?;
  let jq = format!(".[] | select(.body | endswith({marker_json})) | .id");
  let out = run.run(&[
    "api".into(),
    "--paginate".into(),
    format!("repos/{repo}/issues/{number}/comments?per_page=100"),
    "--jq".into(),
    jq,
  ])?;
  Ok(!out.trim().is_empty())
}

/// Reads the full merge line from GitHub, validating every pagination page and check identity.
///
/// A PR that cannot be read completely is left out of `pulls` and listed in `unread` (#2289). In
/// stage 1 it ends the pass instead, because only the first PR of the order may move there and the
/// place of an unread PR in the order is unknown.
pub(crate) fn read_line(run: &mut dyn Runner, repo: &str, stage: Stage, now_secs: i64) -> Result<Line, String> {
  let (owner, name) = split_repo(repo)?;
  let listed = list_open(run, owner, name)?;
  let mut heads: BTreeMap<u64, String> = BTreeMap::new();
  let mut outside: Vec<u64> = Vec::new();
  let mut listed_in_queue: BTreeSet<u64> = BTreeSet::new();
  for p in &listed {
    let number = p.get("number").and_then(Value::as_u64).ok_or("missing PR number in listing")?;
    let draft = p.get("isDraft").and_then(Value::as_bool).unwrap_or(true);
    let fork = p.get("isCrossRepository").and_then(Value::as_bool).unwrap_or(true);
    let queued = p
      .get("isInMergeQueue")
      .and_then(Value::as_bool)
      .ok_or_else(|| format!("#{number} unknown merge queue membership"))?;
    if queued {
      listed_in_queue.insert(number);
    }
    if !draft && !fork {
      let head = p.get("headRefOid").and_then(Value::as_str).unwrap_or("").to_owned();
      heads.insert(number, head);
    } else if queued {
      outside.push(number);
    }
  }
  if heads.is_empty() {
    return Ok(Line {
      pulls: Vec::new(),
      node_ids: BTreeMap::new(),
      queued_outside: outside,
      unread: BTreeMap::new(),
    });
  }
  let mut raw = read_details(run, repo, &heads)?;
  let context = PassContext { repo, stage, required: required_names(run, repo)?, now_secs };
  let mut pulls: Vec<Pull> = Vec::with_capacity(heads.len());
  let mut node_ids: BTreeMap<u64, String> = BTreeMap::new();
  let mut unread: BTreeMap<u64, String> = BTreeMap::new();
  for (&n, head) in &heads {
    let pr = raw.entry(format!("p{n}")).or_insert(Value::Null);
    match read_pull(run, &context, pr, n, head) {
      | Ok((id, pull)) => {
        node_ids.insert(n, id);
        pulls.push(pull);
      },
      | Err(err) => match decide_unread_pull(stage, listed_in_queue.contains(&n)) {
        | UnreadPullAction::StopPass => return Err(err),
        | UnreadPullAction::LeaveOut { count_as_queued } => {
          if count_as_queued {
            outside.push(n);
          }
          unread.insert(n, err);
        },
      },
    }
  }
  let candidates: BTreeSet<u64> = base_candidates(&pulls, &outside, stage).into_iter().collect();
  if !candidates.is_empty() {
    let main_raw =
      run.run(&["api".into(), format!("repos/{repo}/commits/main"), "--jq".into(), "{sha: .sha}".into()])?;
    let main_val: Value = serde_json::from_str(&main_raw).map_err(|_| "invalid main commit response".to_owned())?;
    let main_sha = main_val.get("sha").and_then(Value::as_str).ok_or("missing main sha")?;
    for p in &mut pulls {
      if candidates.contains(&p.number) {
        p.current = contains(run, repo, main_sha, &p.head)?;
      }
    }
  }
  Ok(Line { pulls, node_ids, queued_outside: outside, unread })
}

pub(crate) fn request(repo: &str, node_ids: &BTreeMap<u64, String>, action: &Action) -> Result<Vec<String>, String> {
  let issue = format!("repos/{repo}/issues/{}", action.pr);
  Ok(match action.kind {
    | ActionKind::Arm => {
      let id = node_ids.get(&action.pr).ok_or_else(|| format!("missing node id for #{}", action.pr))?;
      vec![
        "api".into(),
        "graphql".into(),
        "-f".into(),
        format!("query={ARM_MUTATION}"),
        "-f".into(),
        format!("id={id}"),
        "-f".into(),
        format!("head={}", action.head),
      ]
    },
    | ActionKind::UpdateBranch => vec![
      "api".into(),
      "-X".into(),
      "PUT".into(),
      format!("repos/{repo}/pulls/{}/update-branch", action.pr),
      "-f".into(),
      format!("expected_head_sha={}", action.head),
    ],
    | ActionKind::LabelEjected => {
      vec![
        "api".into(),
        "-X".into(),
        "POST".into(),
        format!("{issue}/labels"),
        "-f".into(),
        format!("labels[]={EJECTED_LABEL}"),
      ]
    },
    | ActionKind::UnlabelEjected => {
      vec!["api".into(), "-X".into(), "DELETE".into(), format!("{issue}/labels/{EJECTED_LABEL}")]
    },
    | ActionKind::CommentConflict => vec![
      "api".into(),
      "-X".into(),
      "POST".into(),
      format!("{issue}/comments"),
      "-f".into(),
      format!("body={}", conflict_comment(&action.head)),
    ],
  })
}

fn revalidate_head(run: &mut dyn Runner, repo: &str, number: u64) -> Result<String, String> {
  let out = run.run(&["api".into(), format!("repos/{repo}/pulls/{number}"), "--jq".into(), ".head.sha".into()])?;
  let sha = out.trim();
  if sha.is_empty() {
    return Err(format!("empty head SHA during revalidation for #{number}"));
  }
  Ok(sha.to_owned())
}

/// Applies every action in `actions` after revalidating each PR's head and passing the pure
/// `merge-line-domain` write authorization gate. A failure on one action does not stop the rest.
pub(crate) fn apply(
  run: &mut dyn Runner,
  repo: &str,
  mode: Mode,
  stage: Stage,
  line: &Line,
  actions: &[Action],
) -> Result<(), String> {
  let any_in_queue = line.pulls.iter().any(|p| p.in_queue) || !line.queued_outside.is_empty();
  let by_number: BTreeMap<u64, &Pull> = line.pulls.iter().map(|p| (p.number, p)).collect();
  let mut failed = Vec::new();
  for action in actions {
    let outcome: Result<(), String> = (|| {
      let live_head = revalidate_head(run, repo, action.pr)?;
      let head_revalidated = live_head == action.head;
      let authorized = match by_number.get(&action.pr) {
        | Some(pull) => match action.kind {
          | ActionKind::Arm => {
            authorize_enqueue(mode, pull.evidence, pull.to_facts(stage, any_in_queue), head_revalidated)
          },
          | _ => authorize_write(mode, pull.evidence, true, head_revalidated),
        },
        | None => false,
      };
      if !authorized {
        return Err(if !head_revalidated {
          format!("head changed before write (expected {}, got {live_head})", action.head)
        } else {
          "domain authorization refused write".into()
        });
      }
      let args = request(repo, &line.node_ids, action)?;
      run.run(&args)?;
      Ok(())
    })();
    if let Err(err) = outcome {
      failed.push(format!("{} #{}: {err}", action.kind.as_str(), action.pr));
    }
  }
  if !failed.is_empty() {
    return Err(failed.join("; "));
  }
  Ok(())
}

/// Changed filenames of every armed PR (armed by this run, carrying auto-merge, or in queue).
pub(crate) fn armed_files(
  run: &mut dyn Runner,
  repo: &str,
  pulls: &[Pull],
  decision: &Decision,
) -> Result<BTreeMap<u64, Vec<String>>, String> {
  let mut armed: BTreeSet<u64> = decision.actions.iter().filter(|a| a.kind == ActionKind::Arm).map(|a| a.pr).collect();
  for p in pulls {
    if p.auto_merge || p.in_queue {
      armed.insert(p.number);
    }
  }
  let mut files = BTreeMap::new();
  for n in armed {
    let out = run.run(&[
      "api".into(),
      "--paginate".into(),
      format!("repos/{repo}/pulls/{n}/files?per_page=100"),
      "--jq".into(),
      ".[].filename".into(),
    ])?;
    let paths: Vec<String> = out.lines().map(str::to_owned).collect();
    files.insert(n, paths);
  }
  Ok(files)
}
