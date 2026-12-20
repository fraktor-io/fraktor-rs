// SPDX-License-Identifier: Apache-2.0
#[path = "pr-readiness/ci_success.rs"]
mod ci_success;
use std::{
  cell::Cell,
  collections::BTreeMap,
  env,
  error::Error,
  fmt::{Debug, Display, Formatter, Result as FmtResult},
  fs,
  io::{Read, Write},
  process::{Command, Stdio},
  result::Result as StdResult,
  thread,
  time::{Duration, Instant},
};

use pr_readiness_domain::*;
use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

type Result<T> = StdResult<T, Box<dyn Error>>;
fn digest(text: &str) -> String {
  format!("{:x}", Sha256::digest(text.as_bytes()))
}

#[derive(Debug)]
struct Fatal;
impl Display for Fatal {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("GitHub permission or response contract violation")
  }
}
impl Error for Fatal {}

#[derive(Debug)]
struct Refused {
  retry_floor_ms: Option<u64>,
}

impl Refused {
  fn new(status: u16, bytes: &[u8], diagnostic: &str) -> Self {
    let response = String::from_utf8_lossy(bytes);
    let retry_after = response.lines().take_while(|line| !line.is_empty()).find_map(|line| {
      let (name, value) = line.split_once(':')?;
      name.eq_ignore_ascii_case("retry-after").then(|| value.trim().parse::<u64>().ok()).flatten()
    });
    let secondary = status == 403
      && [response.as_ref(), diagnostic].iter().any(|text| {
        let message = text.to_ascii_lowercase();
        message.contains("secondary rate limit") || message.contains("abuse detection")
      });
    let retry_floor_ms = retryable_status(status, secondary).then(|| {
      let seconds = retry_after.unwrap_or(if status == 429 || secondary { 60 } else { 0 });
      seconds.saturating_mul(1_000)
    });
    Self { retry_floor_ms }
  }
}

impl Display for Refused {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("GitHub refused the status write")
  }
}
impl Error for Refused {}

fn write_body<'a>(bytes: &'a [u8], diagnostic: &str) -> Result<&'a [u8]> {
  if bytes.starts_with(b"HTTP/") {
    let status = bytes.split(u8::is_ascii_whitespace).nth(1).ok_or(Fatal)?;
    let code = std::str::from_utf8(status).ok().and_then(|s| s.parse().ok()).ok_or(Fatal)?;
    if refused_status(code) {
      return Err(Refused::new(code, bytes, diagnostic).into());
    }
    let offset = bytes
      .windows(4)
      .position(|w| w == b"\r\n\r\n")
      .map(|i| i + 4)
      .or_else(|| bytes.windows(2).position(|w| w == b"\n\n").map(|i| i + 2))
      .ok_or(Fatal)?;
    return Ok(&bytes[offset..]);
  }
  // Some gh errors carry the status only in a diagnostic such as "(HTTP 409)".
  for suffix in diagnostic.to_ascii_lowercase().split("http ").skip(1) {
    let digits = suffix.split(|c: char| !c.is_ascii_digit()).next().unwrap_or_default();
    if let Some(code) = digits.parse().ok().filter(|&code| digits.len() == 3 && refused_status(code)) {
      return Err(Refused::new(code, bytes, diagnostic).into());
    }
  }
  Ok(bytes)
}

fn failure(err: &(dyn Error + 'static)) -> Input {
  if err.is::<Fatal>() {
    Input::Fatal
  } else {
    Input::Transient
  }
}
#[derive(Debug)]
enum NotSent {
  Budget,
  Launch,
}
impl Display for NotSent {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::Budget => f.write_str("GitHub request budget exhausted"),
      | Self::Launch => f.write_str("could not launch gh"),
    }
  }
}
impl Error for NotSent {}
struct TimedOut;
impl Display for TimedOut {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("GitHub request timed out")
  }
}
impl Debug for TimedOut {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    Display::fmt(self, f)
  }
}
impl Error for TimedOut {}
#[derive(Debug)]
struct PartialGraphQl(Value);
impl Display for PartialGraphQl {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("partial GraphQL")
  }
}
impl Error for PartialGraphQl {}
/// What the run publishes: the review status (`PR readiness`) or the required aggregate
/// (`CI Success`, #1269), which adds the head's Ready-time runs to the review status.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
  Readiness,
  CiSuccess,
}
impl Mode {
  fn context(self) -> &'static str {
    match self {
      | Mode::Readiness => "PR readiness",
      | Mode::CiSuccess => "CI Success",
    }
  }

  fn fields(self) -> &'static str {
    match self {
      | Mode::Readiness => FIELDS,
      | Mode::CiSuccess => CI_FIELDS,
    }
  }

  fn merge_queue(self) -> &'static str {
    match self {
      | Mode::Readiness => MERGE_QUEUE,
      | Mode::CiSuccess => CI_MERGE_QUEUE,
    }
  }
}
struct Session {
  name: String,
  mode: Mode,
  started: Instant,
  calls: Cell<usize>,
  held: Cell<usize>,
  read_cost: Cell<usize>,
  limited: Cell<bool>,
  fatal_request: Cell<Option<Call>>,
  write_retries: Cell<usize>,
  retries: Cell<usize>,
  waited: Cell<u64>,
}
impl Session {
  fn new(name: String, mode: Mode) -> Self {
    Self {
      name,
      mode,
      started: Instant::now(),
      calls: Cell::new(0),
      held: Cell::new(0),
      read_cost: Cell::new(0),
      limited: Cell::new(false),
      fatal_request: Cell::new(None),
      write_retries: Cell::new(0),
      retries: Cell::new(0),
      waited: Cell::new(0),
    }
  }

  fn retried(&self) -> String {
    format!("Read retries after a timeout {}, {} ms waited", self.retries.get(), self.waited.get())
  }

  fn can_paginate(&self, reserve: usize) -> bool {
    let elapsed = self.started.elapsed().as_millis() as u64;
    admits(self.calls.get(), elapsed, slot_ms(Call::Read, 0), self.held.get(), reserve, false)
  }

  /// A continuation read that reserves `reserve` call/time slots for other PRs' first-page reads
  /// and status publication. A budget refusal is isolated to the caller and never sets `limited`.
  fn gh_continuation(&self, args: &[&str], reserve: usize) -> Result<Value> {
    if !self.can_paginate(reserve) {
      return Err(NotSent::Budget.into());
    }
    let was_limited = self.limited.get();
    let result = self.gh(args, Call::Read, false, reserve);
    if result.as_ref().is_err_and(|err| matches!(err.downcast_ref::<NotSent>(), Some(NotSent::Budget))) {
      self.limited.set(was_limited);
    }
    result
  }

  /// One call. Each attempt is admitted against its own slot, so a retry never uses the time or
  /// the calls reserved for corrections.
  fn gh(&self, args: &[&str], call: Call, correction: bool, reread: usize) -> Result<Value> {
    let (mut attempt, mut wait) = (Attempt::First, 0);
    let mut refused = None;
    loop {
      let elapsed = self.started.elapsed().as_millis() as u64;
      if !admits(self.calls.get(), elapsed, slot_ms(call, wait), self.held.get(), reread, correction) {
        self.limited.set(true);
        return Err(refused.unwrap_or_else(|| NotSent::Budget.into()));
      }
      if wait > 0 {
        if call == Call::Write {
          self.write_retries.set(self.write_retries.get() + 1);
        } else {
          self.retries.set(self.retries.get() + 1);
          self.waited.set(self.waited.get() + wait);
        }
        thread::sleep(Duration::from_millis(wait));
      }
      let err = match self.attempt(args, call) {
        | Ok(value) => return Ok(value),
        | Err(err) => err,
      };
      let floor = err.downcast_ref::<Refused>().and_then(|r| r.retry_floor_ms);
      let failure = if floor.is_some() {
        Failure::RetryableRefusal
      } else if err.is::<TimedOut>() {
        Failure::TimedOut
      } else if err.is::<Fatal>() || matches!(err.downcast_ref(), Some(NotSent::Launch)) {
        self.fatal_request.set(Some(call));
        Failure::Fatal
      } else {
        Failure::Transient
      };
      match retry(call, failure, attempt) {
        | Some((next, delay)) => {
          (attempt, wait) = (next, delay.max(floor.unwrap_or(0)));
          // A budget denial on the next attempt must not erase a refusal we already received.
          if call == Call::Write {
            refused = Some(err);
          }
        },
        | None => return Err(err),
      }
    }
  }

  fn attempt(&self, args: &[&str], call: Call) -> Result<Value> {
    let mut child = Command::new("gh")
      .arg("api")
      .args(args)
      .stdout(Stdio::piped())
      .stderr(Stdio::piped())
      .spawn()
      .map_err(|_| NotSent::Launch)?;
    self.calls.set(self.calls.get() + 1);
    let mut stream = child.stdout.take().ok_or("missing gh stdout")?;
    let mut diagnostic = child.stderr.take().ok_or("missing gh stderr")?;
    let errors = thread::spawn(move || {
      let mut bytes = Vec::new();
      diagnostic.read_to_end(&mut bytes).map(|_| bytes)
    });
    let reader = thread::spawn(move || {
      let mut bytes = Vec::new();
      stream.read_to_end(&mut bytes).map(|_| bytes)
    });
    let start = Instant::now();
    let deadline_ms = timeout_ms(call);
    let mut poll_backoff = BackoffSchedule::new(BackoffPolicy::unbounded(5, 50, 2));
    let status = loop {
      if let Some(status) = child.try_wait()? {
        break status;
      }
      let elapsed_ms = start.elapsed().as_millis().min(u64::MAX as u128) as u64;
      if elapsed_ms >= deadline_ms {
        child.kill().ok();
        child.wait().ok();
        return Err(TimedOut.into());
      }
      let remaining_ms = deadline_ms.saturating_sub(elapsed_ms);
      let sleep_ms = poll_backoff.next_delay_ms(Some(remaining_ms)).unwrap_or(remaining_ms);
      thread::sleep(Duration::from_millis(sleep_ms));
    };
    let bytes = reader.join().map_err(|_| "GitHub output unavailable")??;
    let stderr = errors.join().map_err(|_| "GitHub diagnostic unavailable")??;
    let diagnostic = String::from_utf8_lossy(&stderr);
    let body = if call == Call::Write { write_body(&bytes, &diagnostic)? } else { &bytes };
    let parsed = serde_json::from_slice::<Value>(body);
    if !status.success() {
      let partial = parsed.as_ref().is_ok_and(|body| body["data"].is_object() && !body["errors"].is_null());
      if matches!(request_failure(&diagnostic, partial), Input::Fatal) {
        return Err(Fatal.into());
      }
      if let Some(body) =
        parsed.ok().filter(|b| b["data"].is_object() && b["errors"].as_array().is_some_and(|a| !a.is_empty()))
      {
        return Err(PartialGraphQl(body).into());
      }
      return Err("GitHub request interrupted or rate limited".into());
    }
    let value = match parsed {
      | Ok(body) => body,
      | Err(err) if err.is_eof() => return Err("GitHub response truncated".into()),
      | Err(_) => return Err(Fatal.into()),
    };
    Ok(value)
  }
}
fn heads(repo: &Session) -> Result<Heads> {
  let mut previous = None;
  for round in 0..LIST_ATTEMPTS {
    let mut current = Heads::new();
    let mut page = 1;
    loop {
      let path = format!("repos/{}/pulls?base=main&state=open&per_page=100&page={page}", repo.name);
      let value = repo.gh(&[&path], Call::Read, false, 0)?;
      let rows = value.as_array().filter(|v| v.len() <= 100).ok_or("bad page")?;
      for pr in rows {
        let n = pr["number"].as_u64().filter(|n| *n > 0).ok_or("invalid number")?;
        let head = pr["head"]["sha"].as_str().filter(|s| valid_oid(s)).ok_or("invalid head")?;
        if current.insert(n, head.into()).is_some() {
          return Err("duplicate PR".into());
        }
      }
      if rows.len() < 100 {
        break;
      }
      page += 1;
    }

    if confirmed(round, page > 1, &current, previous.as_ref()) {
      return Ok(current);
    }
    previous = Some(current)
  }
  Err("listing did not stabilize".into())
}
const FIELDS:&str="number state headRefOid baseRefName baseRef{target{oid}} mergeable reviewThreads(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}} commits(last:1){nodes{commit{oid status{contexts{context state description}}}}}";
const CI_FIELDS:&str="number state isDraft createdAt headRefOid baseRefName baseRef{target{oid}} mergeable ready:timelineItems(last:1,itemTypes:[READY_FOR_REVIEW_EVENT]){nodes{...on ReadyForReviewEvent{createdAt}}} pushed:timelineItems(last:1,itemTypes:[HEAD_REF_FORCE_PUSHED_EVENT]){nodes{...on HeadRefForcePushedEvent{createdAt}}} reviewThreads(first:100,after:$cursor){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}} commits(last:1){nodes{commit{oid status{contexts{context state description}} checkSuites(first:100,filterBy:{appId:15368}){totalCount pageInfo{hasNextPage endCursor} nodes{id databaseId status conclusion workflowRun{databaseId event createdAt file{path}}}}}}}";
const MERGE_QUEUE: &str = "mergeQueue(branch:\"main\"){entries(first:100){totalCount nodes{headCommit{oid status{contexts{context state description}}} pullRequest{number}}}}";
const CI_MERGE_QUEUE: &str = "mergeQueue(branch:\"main\"){entries(first:100){totalCount nodes{headCommit{oid status{contexts{context state description}} checkSuites(first:100,filterBy:{appId:15368}){totalCount pageInfo{hasNextPage endCursor} nodes{id databaseId status conclusion workflowRun{databaseId event createdAt file{path}}}}} pullRequest{number}}}}";
fn graph(repo: &Session, numbers: &[u64], cursor: Option<&str>, include_queue: bool) -> Result<Value> {
  let (owner, name) = repo.name.split_once('/').ok_or("invalid repo")?;
  let fields = numbers
    .iter()
    .map(|n| format!("p{n}:pullRequest(number:{n}){{{}}}", repo.mode.fields()))
    .collect::<Vec<_>>()
    .join(" ");
  let queue = if include_queue { repo.mode.merge_queue() } else { "" };
  let query=format!("query=query($owner:String!,$name:String!,$cursor:String){{repository(owner:$owner,name:$name){{main:ref(qualifiedName:\"refs/heads/main\"){{target{{oid}}}} {queue} {fields}}}}}");
  let owner = format!("owner={owner}");
  let name = format!("name={name}");
  let after = format!("cursor={}", cursor.unwrap_or_default());
  let mut args = vec!["graphql", "-f", &query, "-f", &owner, "-f", &name];
  if cursor.is_some() {
    args.extend(["-f", after.as_str()])
  }
  let mut data = repo.gh(&args, Call::Read, false, 0)?;
  if data.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
    return Err("partial GraphQL".into());
  }
  Ok(data["data"]["repository"].take())
}
fn commit_status(commit: &Value, context: &str) -> Option<Option<(String, String)>> {
  let status = commit.get("status")?;
  if status.is_null() {
    return Some(None);
  }
  let contexts = status["contexts"].as_array()?;
  let Some(c) = contexts.iter().find(|v| v["context"] == context) else {
    return Some(None);
  };
  Some(Some((c["state"].as_str()?.to_ascii_lowercase(), c["description"].as_str()?.into())))
}
struct QueuedEntry {
  head: String,
  number: u64,
  previous: Option<(String, String)>,
  commit: Value,
}
fn merge_queue_entries(data: &Value, context: &str) -> Result<Vec<QueuedEntry>> {
  let queue = &data["mergeQueue"];
  if queue.is_null() {
    return Ok(Vec::new());
  }
  let entries = &queue["entries"];
  let nodes = entries["nodes"].as_array().ok_or("bad mergeQueue entries")?;
  if entries["totalCount"].as_u64().is_some_and(|total| total != nodes.len() as u64) {
    return Err("merge queue entries truncated".into());
  }
  let mut found = Vec::new();
  for entry in nodes {
    let commit = &entry["headCommit"];
    if commit.is_null() {
      continue;
    }
    let head = commit["oid"].as_str().filter(|s| valid_oid(s)).ok_or("invalid merge queue headCommit oid")?;
    let Some(number) = entry["pullRequest"]["number"].as_u64().filter(|n| *n > 0) else {
      continue;
    };
    let previous = commit_status(commit, context).ok_or("bad merge queue commit status")?;
    found.push(QueuedEntry { head: head.to_owned(), number, previous, commit: commit.clone() });
  }
  Ok(found)
}
fn attach_merge_queue(
  groups: &mut Groups,
  all: &Heads,
  queued: &[QueuedEntry],
  group_statuses: &BTreeMap<u64, Status>,
) {
  for entry in queued {
    let Some(pr_head) = all.get(&entry.number) else { continue };
    if entry.head == *pr_head {
      continue;
    }
    let Some(pr_row) = groups.get(pr_head).and_then(|rows| rows.iter().find(|r| r.number == entry.number)) else {
      continue;
    };
    let status = group_statuses.get(&entry.number).cloned().unwrap_or_else(|| pr_row.status.clone());
    let row = Row {
      number: pr_row.number,
      base: pr_row.base.clone(),
      status,
      previous: entry.previous.clone(),
      cleared: pr_row.cleared,
    };
    let rows = groups.entry(entry.head.clone()).or_default();
    if !rows.iter().any(|r| r.number == entry.number) {
      rows.push(row);
    }
  }
}
fn read_row(repo: &Session, data: &Value, n: u64, head: &str) -> Option<(Row, Status)> {
  let base = data["main"]["target"]["oid"].as_str().filter(|b| valid_oid(b))?;
  let key = format!("p{n}");
  let merge = data[&key]["mergeable"].as_str()?;
  let mut states = Threads::default();
  let mut next = None;
  let mut previous = None;
  let mut validated = false;
  let mut interrupted = None;
  let complete = (|| -> Option<()> {
    loop {
      let page = next.as_ref().unwrap_or(data);
      let p = &page[&key];
      let [node] = p["commits"]["nodes"].as_array()?.as_slice() else {
        return None;
      };
      let commit = &node["commit"];
      let evidence = Evidence {
        number: p["number"].as_u64()?,
        state: p["state"].as_str()?,
        target: p["baseRefName"].as_str()?,
        head: p["headRefOid"].as_str()?,
        commit: commit["oid"].as_str()?,
        merge: p["mergeable"].as_str()?,
        base: p["baseRef"]["target"]["oid"].as_str()?,
        main: page["main"]["target"]["oid"].as_str()?,
      };
      if !evidence.matches(n, head, merge, base) {
        interrupted = Some(Input::Transient);
        return None;
      }
      let prior = commit_status(commit, repo.mode.context())?;
      if next.is_none() {
        previous = prior;
      }
      validated = true;
      let threads = &p["reviewThreads"];
      let info = &threads["pageInfo"];
      let more = info["hasNextPage"].as_bool()?;
      let cursor = info["endCursor"].as_str();
      let nodes = threads["nodes"]
        .as_array()?
        .iter()
        .map(|v| Some((v["id"].as_str()?.to_owned(), v["isResolved"].as_bool()?)))
        .collect::<Option<Vec<_>>>()?;
      if let Err(reason) = states.page(threads["totalCount"].as_u64()?, nodes, more, cursor) {
        interrupted = Some(reason);
        return None;
      }
      if !more {
        break;
      }
      next = Some(graph(repo, &[n], cursor, false).map_err(|err| interrupted = Some(failure(err.as_ref()))).ok()?);
    }
    Some(())
  })();
  if !validated && interrupted.is_none() {
    return None;
  }
  let status_for = |target| {
    if let Some(input) = interrupted {
      unavailable(input, states.blocked() || (validated && merge == "CONFLICTING"))
    } else if complete.is_some() {
      states.verdict_for(target, merge)
    } else {
      incomplete_review(merge)
    }
  };
  let pr_row = Row {
    number: n,
    base: if validated { base.into() } else { String::new() },
    status: status_for(ReviewTarget::PullRequest),
    previous,
    cleared: false,
  };
  Some((pr_row, status_for(ReviewTarget::MergeGroup)))
}
// A failed GraphQL batch has no trustworthy prior status. Read the same SHA
// separately before replacing a possible blocker with pending.
fn prior_status(repo: &Session, head: &str) -> Result<Option<(String, String)>> {
  let mut page = 1;
  loop {
    let path = format!("repos/{}/commits/{head}/status?per_page=100&page={page}", repo.name);
    let body = repo.gh(&[&path], Call::Read, false, 0)?;
    if body["sha"] != head {
      return Err("Cannot verify prior status SHA".into());
    }
    let items = body["statuses"].as_array().ok_or("Missing prior statuses")?;
    if let Some(item) = items.iter().find(|s| s["context"] == repo.mode.context()) {
      let state = item["state"].as_str().ok_or("Missing prior state")?;
      return Ok(Some((state.to_ascii_lowercase(), item["description"].as_str().unwrap_or_default().into())));
    }
    if items.len() < 100 {
      return Ok(None);
    }
    page += 1;
  }
}

fn collect(repo: &Session) -> Result<Groups> {
  let before = repo.calls.get();
  repo.limited.set(false);
  let all = heads(repo)?;
  let mut groups = Groups::new();
  let mut evidence = Vec::new();
  let mut pr_draft = BTreeMap::new();
  let mut group_statuses = BTreeMap::new();
  let mut queued = Vec::new();
  let mut queue_loaded = false;
  let numbers = all.keys().copied().collect::<Vec<_>>();
  let total_batches = numbers.len().div_ceil(GRAPH_BATCH);
  for (batch_idx, batch) in numbers.chunks(GRAPH_BATCH).enumerate() {
    let remaining_batches = total_batches.saturating_sub(batch_idx + 1);
    let suite_reserve = remaining_batches.saturating_add(all.len()).saturating_add(1);
    let include_queue = !queue_loaded;
    let data = graph(repo, batch, None, include_queue);
    if include_queue {
      if let Ok(body) = &data {
        queued = merge_queue_entries(body, repo.mode.context())?;
        queue_loaded = true;
      }
    }
    for &n in batch {
      let head = &all[&n];
      let (mut view, group_status) = match &data {
        | Ok(body) => read_row(repo, body, n, head).map(|(r, g)| (r, Some(g))),
        | Err(err) => Some((
          Row {
            number: n,
            base: String::new(),
            status: unavailable(failure(err.as_ref()), false),
            previous: None,
            cleared: false,
          },
          None,
        )),
      }
      .unwrap_or_else(|| {
        (
          Row {
            number: n,
            base: String::new(),
            status: unavailable(Input::Fatal, false),
            previous: None,
            cleared: false,
          },
          None,
        )
      });
      if let Some(status) = group_status {
        group_statuses.insert(n, status);
      }
      if view.status.0 == "pending" && view.base.is_empty() {
        view.previous = prior_status(repo, head)?;
      }
      if let (Ok(body), false, Mode::CiSuccess) = (&data, view.base.is_empty(), repo.mode) {
        let pr = &body[&format!("p{n}")];
        if let Some(draft) = pr["isDraft"].as_bool() {
          pr_draft.insert(n, draft);
        }
        let mut pages = ci_success::MAX_CONTINUATION_PAGES;
        let result = ci_success::runs(repo, n, head, pr, &mut pages, suite_reserve);
        evidence.push(ci_success::TargetEvidence::pull_request(head.clone(), n, pages, result));
      }
      groups.entry(head.clone()).or_default().push(view);
    }
  }
  if !all.is_empty() && !queue_loaded {
    if let Ok(body) = graph(repo, &[], None, true) {
      queued = merge_queue_entries(&body, repo.mode.context())?;
    }
  }
  attach_merge_queue(&mut groups, &all, &queued, &group_statuses);
  if repo.mode == Mode::CiSuccess {
    let group_reserve = groups.len().saturating_add(1);
    for entry in &queued {
      let Some(pr_head) = all.get(&entry.number) else { continue };
      if entry.head == *pr_head {
        continue;
      }
      if !groups.get(&entry.head).is_some_and(|rows| rows.iter().any(|r| r.number == entry.number)) {
        continue;
      }
      let Some(&draft) = pr_draft.get(&entry.number) else { continue };
      let mut pages = ci_success::MAX_CONTINUATION_PAGES;
      let result = ci_success::group_runs(repo, &entry.head, &entry.commit, draft, &mut pages, group_reserve);
      evidence.push(ci_success::TargetEvidence::merge_group(entry.head.clone(), entry.number, pages, result));
    }
    let open_heads = groups.len();
    ci_success::gate_rows(repo, &mut groups, &evidence, open_heads);
  }
  if repo.limited.get() {
    return Err(NotSent::Budget.into());
  }
  repo.read_cost.set(repo.read_cost.get().max(repo.calls.get() - before));
  Ok(groups)
}
fn publish(repo: &Session, head: &str, status: &Status, correcting: bool) -> Result<()> {
  let target = format!(
    "target_url=https://github.com/{}/actions/runs/{}",
    repo.name,
    env::var("GITHUB_RUN_ID").unwrap_or_default()
  );
  let response = repo.gh(
    &[
      &format!("repos/{}/statuses/{head}", repo.name),
      "-f",
      &format!("context={}", repo.mode.context()),
      "-f",
      &format!("state={}", status.0),
      "-f",
      &format!("description={}", status.1),
      "-f",
      &target,
      "--include",
    ],
    Call::Write,
    correcting,
    if correcting { 0 } else { repo.read_cost.get() },
  )?;
  if response["state"] != status.0 || response["context"] != repo.mode.context() || response["description"] != status.1
  {
    return Err("Unconfirmed status response".into());
  }
  Ok(())
}
fn send(repo: &Session, j: &mut Journal, h: &str, status: Status, correcting: bool) -> bool {
  let held = j.outstanding();
  repo.held.set(if correcting { held.saturating_sub(1) } else { held + 1 });
  match publish(repo, h, &status, correcting) {
    | Err(err) if err.is::<Refused>() => {
      j.refuse(h);
      true
    },
    | Err(err) if err.is::<NotSent>() => {
      j.unsent(h, &status, correcting);
      false
    },
    | outcome => {
      j.record(h, status, outcome.is_ok(), correcting);
      true
    },
  }
}
fn retry_uncertain(repo: &Session, j: &mut Journal, groups: Option<&Groups>) {
  let uncertain = j.uncertain.keys().cloned().collect::<Vec<_>>();
  for h in uncertain {
    if !j.can_send(&h, true) {
      continue;
    }
    if let Some(s) = j.correction(&h, groups.and_then(|g| g.get(&h)).map(Vec::as_slice), digest) {
      send(repo, j, &h, s, true);
    }
  }
}
fn sync(repo: &Session, groups: &mut Groups, j: &mut Journal) -> Result<()> {
  if changes(groups, &j.acknowledged, digest).is_empty() {
    return Ok(());
  }
  *groups = collect(repo)?;
  for attempt in 0..WRITE_LIMIT {
    let mut sent = false;
    for (head, result) in changes(groups, &j.acknowledged, digest) {
      let status = next_status(attempt, result);
      let correcting = j.needs_correction(&head) && status.0 != "success";
      if !j.can_send(&head, correcting) {
        continue;
      }
      sent |= send(repo, j, &head, status, correcting);
    }
    if !sent {
      break;
    }
    if attempt + 1 == WRITE_LIMIT {
      retry_uncertain(repo, j, None);
      break;
    }
    repo.held.set(j.outstanding());
    match collect(repo) {
      | Ok(latest) => {
        j.verify_refusals(groups, &latest);
        *groups = latest;
        retry_uncertain(repo, j, Some(groups));
      },
      | Err(err) => {
        for (head, status) in compensate(&j.acknowledged) {
          if !j.uncertain.contains_key(&head) && j.can_send(&head, true) {
            send(repo, j, &head, status, true);
          }
        }
        retry_uncertain(repo, j, None);
        return Err(err);
      },
    }
  }
  Ok(())
}
fn merge_group_target(event: &Value) -> Result<(String, u64)> {
  let group = event.get("merge_group").ok_or("missing merge_group")?;
  let head = group["head_sha"].as_str().filter(|s| valid_oid(s)).ok_or("invalid merge_group.head_sha")?;
  let head_ref = group["head_ref"].as_str().ok_or("missing merge_group.head_ref")?;
  let rest = head_ref.strip_prefix("refs/heads/gh-readonly-queue/main/pr-").ok_or("unexpected merge_group.head_ref")?;
  let (number, suffix) = rest.split_once('-').ok_or("unexpected merge_group.head_ref")?;
  if number.is_empty()
    || !number.bytes().all(|b| b.is_ascii_digit())
    || suffix.is_empty()
    || !suffix.bytes().all(|b| b.is_ascii_hexdigit())
  {
    return Err("unexpected merge_group.head_ref".into());
  }
  let number = number.parse::<u64>().ok().filter(|n| *n > 0).ok_or("invalid PR number in merge_group.head_ref")?;
  Ok((head.to_owned(), number))
}

const MERGE_GROUP_READ_POLICY: BackoffPolicy = BackoffPolicy::new(2_000, 8_000, 2, MERGE_GROUP_READS, Some(14_000));

fn verdict_of(state: &str) -> Verdict {
  match state {
    | "success" => Verdict::Success,
    | "failure" => Verdict::Failure,
    | "pending" => Verdict::Pending,
    | _ => Verdict::Error,
  }
}

// No later run writes the group head, so the run reads the PR again while GitHub recalculates
// mergeability and stops at the step `merge_group_after_read` settles on.
fn merge_group_status(repo: &Session, number: u64) -> Result<(Status, MergeGroupRead)> {
  let mut read = 1;
  let mut backoff = BackoffSchedule::new(MERGE_GROUP_READ_POLICY);
  loop {
    let status = merge_group_read(repo, number)?;
    match merge_group_after_read(verdict_of(status.0), read) {
      | MergeGroupRead::ReadAgain => {
        if let Some(delay_ms) = backoff.next_delay_ms(None) {
          thread::sleep(Duration::from_millis(delay_ms));
        }
        read += 1;
      },
      | next => return Ok((status, next)),
    }
  }
}

fn merge_group_read(repo: &Session, number: u64) -> Result<Status> {
  let data = graph(repo, &[number], None, false)?;
  let key = format!("p{number}");
  let head = data[&key]["headRefOid"].as_str().filter(|s| valid_oid(s)).ok_or("invalid merge group PR head")?;
  let (mut row, group_status) = read_row(repo, &data, number, head).ok_or("merge group PR evidence unavailable")?;
  row.status = group_status;
  Ok(aggregate(&[row], digest))
}

fn merge_group_confirm(
  repo: &Session,
  head: &str,
  number: u64,
  status: Status,
  next: MergeGroupRead,
) -> Result<(Status, MergeGroupRead)> {
  if status.0 != "success" {
    return Ok((status, next));
  }
  let prior = match prior_status(repo, head) {
    | Ok(prior) => prior,
    | Err(err) => {
      let failed = Status("error", "Readiness unavailable: prior status could not be verified".into());
      if publish(repo, head, &failed, false).is_err() {
        eprintln!("could not publish unavailable PR readiness for {head}");
      }
      return Err(err);
    },
  };
  if !prior.as_ref().is_some_and(|(state, _)| state != "success") {
    return Ok((status, next));
  }
  let fresh = match merge_group_read(repo, number) {
    | Ok(fresh) => fresh,
    | Err(err) => {
      let failed = Status("error", "Readiness unavailable: PR evidence could not be read".into());
      if publish(repo, head, &failed, false).is_err() {
        eprintln!("could not publish unavailable PR readiness for {head}");
      }
      return Err(err);
    },
  };
  match verdict_of(fresh.0) {
    | Verdict::Success | Verdict::Failure => Ok((fresh, MergeGroupRead::Publish)),
    | Verdict::Pending => Ok((
      Status("error", "Readiness unavailable: PR became pending after a newer status".into()),
      MergeGroupRead::Fail,
    )),
    | Verdict::Error => Ok((fresh, MergeGroupRead::Fail)),
  }
}

fn merge_group(repo: &Session) -> Result<()> {
  let event: Value = serde_json::from_slice(&fs::read(env::var("GITHUB_EVENT_PATH")?)?)?;
  let target = merge_group_target(&event);
  let read = match &target {
    | Ok((_, number)) => Some(merge_group_status(repo, *number)),
    | Err(_) => None,
  };
  match merge_group_decide(target.is_ok(), matches!(read, Some(Ok(_)))) {
    | MergeGroupOutcome::Refuse => Err(target.err().unwrap_or_else(|| "invalid merge group event".into())),
    | MergeGroupOutcome::PublishError => {
      let (head, _) = target?;
      let failure = match read {
        | Some(Err(err)) => err,
        | _ => "merge group PR evidence unavailable".into(),
      };
      let failed = Status("error", "Readiness unavailable: PR evidence could not be read".into());
      if publish(repo, &head, &failed, false).is_err() {
        eprintln!("could not publish unavailable PR readiness for {head}");
      }
      Err(failure)
    },
    | MergeGroupOutcome::Publish => {
      let (head, number) = target?;
      let (status, next) = match read {
        | Some(Ok(settled)) => settled,
        | _ => return Err("merge group PR evidence unavailable".into()),
      };
      let (status, next) = merge_group_confirm(repo, &head, number, status, next)?;
      let status = match (next, status.0) {
        | (MergeGroupRead::Fail, "pending") => {
          Status("error", format!("Readiness unavailable: still pending after {MERGE_GROUP_READS} reads"))
        },
        | _ => status,
      };
      publish(repo, &head, &status, false)?;
      let mut output = fs::OpenOptions::new().append(true).create(true).open(env::var("GITHUB_STEP_SUMMARY")?)?;
      writeln!(output, "## PR readiness merge group {head} (#{number})")?;
      writeln!(output, "- #{number} observed {} / {}", status.0, status.1)?;
      match next {
        | MergeGroupRead::Publish => Ok(()),
        | _ => Err(format!("merge group PR readiness {}: {}", status.0, status.1).into()),
      }
    },
  }
}

fn reconcile(repo: &Session) -> Result<()> {
  let mut output = fs::OpenOptions::new().append(true).create(true).open(env::var("GITHUB_STEP_SUMMARY")?)?;
  writeln!(
    output,
    "{}",
    match repo.mode {
      | Mode::Readiness => "## PR readiness (required review and mergeability status)",
      | Mode::CiSuccess => "## CI Success (the required check)",
    }
  )?;
  let mut j = Journal::default();
  let (groups, result) = match collect(repo) {
    | Ok(mut groups) => {
      let result = sync(repo, &mut groups, &mut j);
      if result.is_err() {
        writeln!(output, "Confirmation unavailable. Observations below may be stale.")?;
      }
      (groups, result)
    },
    | Err(err) => {
      writeln!(output, "Listing or prior status unavailable. No writes attempted.")?;
      (Groups::new(), Err(err))
    },
  };
  if groups.values().flatten().any(|row| row.status.0 == "pending") {
    writeln!(output, "Pending pull requests need fresh evidence or GitHub is recalculating mergeability.")?;
  }
  if j.has_fatal_refusal() {
    repo.fatal_request.set(Some(Call::Write));
  }
  if let Some(call) = repo.fatal_request.get() {
    writeln!(output, "Fatal GitHub request failure ({call:?}).")?;
  }
  for (head, rows) in &groups {
    for row in rows {
      writeln!(output, "- #{} {} observed {} / {}", row.number, head, row.status.0, row.status.1)?
    }
    if !j.history.contains_key(head) && !j.refusals.contains_key(head) {
      writeln!(output, "- {head} no write in this run")?
    }
  }
  for (head, history) in &j.history {
    writeln!(output, "- {head} {}", history.join(" → "))?
  }
  for (head, refusal) in &j.refusals {
    writeln!(output, "- {head} write refused ({refusal:?})")?
  }
  for (head, delivery) in j.deliveries() {
    let repair = if must_repair(delivery) { ", the next run repairs from GitHub's latest status" } else { "" };
    writeln!(output, "- {head} delivery {delivery:?}{repair}")?
  }
  writeln!(output, "API invocations {} (one per REST page)", repo.calls.get())?;
  writeln!(output, "{}", repo.retried())?;
  if repo.write_retries.get() > 0 {
    writeln!(output, "Status write retries after a transient refusal {}", repo.write_retries.get())?;
  }
  let scan = match &result {
    | Ok(()) => Scan::Complete,
    | Err(err) if matches!(err.downcast_ref(), Some(NotSent::Budget)) => Scan::Deferred,
    | Err(_) => Scan::Failed,
  };
  match reconcile_outcome(scan, repo.fatal_request.get().is_some(), j.needs_repair()) {
    | Reconcile::Failure => result.and(Err("Fatal GitHub request failure. See the job summary.".into())),
    | Reconcile::Warning => {
      println!("::warning::A status was deferred, rejected or unconfirmed. See the job summary.");
      Ok(())
    },
    | Reconcile::Success => Ok(()),
  }
}
fn main() -> Result<()> {
  let args = env::args().skip(1).collect::<Vec<_>>();
  let event = env::var("GITHUB_EVENT_NAME")?;
  if matches!(args.as_slice(), [command] if command == "merge-group") {
    if event != "merge_group" {
      return Err("merge-group runs on merge_group only".into());
    }
    return merge_group(&Session::new(env::var("GITHUB_REPOSITORY")?, Mode::Readiness));
  }
  let mode = match args.as_slice() {
    | [command] if command == "reconcile" => Mode::Readiness,
    | [command] if command == "ci-success" => Mode::CiSuccess,
    | _ => return Err("expected reconcile, ci-success or merge-group".into()),
  };
  match event.as_str() {
    // CI Success runs only from workflow_run and reads nothing from its payload: a relayed
    // pull_request run executes the workflow file of the PR's own head.
    | "workflow_run" if mode == Mode::CiSuccess => {},
    | _ if mode == Mode::CiSuccess => return Err("CI Success runs on workflow_run only".into()),
    | "pull_request_target" => {
      let e: Value = serde_json::from_slice(&fs::read(env::var("GITHUB_EVENT_PATH")?)?)?;
      if !relevant(
        e["action"].as_str().ok_or("missing action")?,
        e["changes"]["base"]["ref"]["from"].as_str(),
        e["pull_request"]["base"]["ref"].as_str(),
      ) {
        return Ok(());
      }
    },
    | "workflow_run" | "push" | "schedule" => {},
    | _ => return Err("unrecognized event".into()),
  }
  reconcile(&Session::new(env::var("GITHUB_REPOSITORY")?, mode))
}
