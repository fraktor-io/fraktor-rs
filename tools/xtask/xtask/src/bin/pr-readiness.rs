// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::*;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
  cell::Cell,
  collections::{BTreeMap, BTreeSet},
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
    let status = loop {
      if let Some(status) = child.try_wait()? {
        break status;
      }
      if start.elapsed() >= Duration::from_millis(timeout_ms(call)) {
        child.kill().ok();
        child.wait().ok();
        return Err(TimedOut.into());
      }
      thread::sleep(Duration::from_millis(5));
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
fn graph(repo: &Session, numbers: &[u64], cursor: Option<&str>, include_queue: bool) -> Result<Value> {
  let (owner, name) = repo.name.split_once('/').ok_or("invalid repo")?;
  let fields =
    numbers.iter().map(|n| format!("p{n}:pullRequest(number:{n}){{{}}}", repo.mode.fields())).collect::<Vec<_>>().join(" ");
  let queue = if include_queue { MERGE_QUEUE } else { "" };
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
type QueuedEntry = (String, u64, Option<(String, String)>);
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
    found.push((head.to_owned(), number, previous));
  }
  Ok(found)
}
fn attach_merge_queue(groups: &mut Groups, all: &Heads, queued: Vec<QueuedEntry>) {
  for (group_head, number, previous) in queued {
    let Some(pr_head) = all.get(&number) else { continue };
    if group_head == *pr_head {
      continue;
    }
    let Some(pr_row) = groups.get(pr_head).and_then(|rows| rows.iter().find(|r| r.number == number)) else {
      continue;
    };
    let entry = Row {
      number: pr_row.number,
      base: pr_row.base.clone(),
      status: pr_row.status.clone(),
      previous,
      cleared: pr_row.cleared,
    };
    let rows = groups.entry(group_head).or_default();
    if !rows.iter().any(|r| r.number == number) {
      rows.push(entry);
    }
  }
}
fn row(repo: &Session, data: &Value, n: u64, head: &str) -> Option<Row> {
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
  Some(Row {
    number: n,
    base: if validated { base.into() } else { String::new() },
    status: if let Some(input) = interrupted {
      unavailable(input, states.blocked() || (validated && merge == "CONFLICTING"))
    } else if complete.is_some() {
      states.verdict(merge)
    } else {
      incomplete_review(merge)
    },
    previous,
    cleared: false,
  })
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

/// A required workflow, by its file path. A run from any other file, such as one a PR added
/// under a required workflow's name, is not counted.
fn workflow(path: &str) -> Option<Workflow> {
  match path {
    | ".github/workflows/main-pr-ci.yml" => Some(Workflow::Main),
    | ".github/workflows/lean-verify.yml" => Some(Workflow::Lean),
    | ".github/workflows/pr-readiness-tests.yml" => Some(Workflow::Tests),
    | _ => None,
  }
}
/// One pull_request run of a required workflow on the head.
struct Seen {
  workflow:    Workflow,
  suite:       u64,
  node:        String,
  state:       Run,
  fresh:       bool,
}
/// The CI evidence of one PR: its Draft state and the runs of the required workflows on its head.
struct Runs {
  draft: bool,
  seen:  Vec<Seen>,
}
/// A GitHub timestamp, `YYYY-MM-DDTHH:MM:SSZ`, whose text order is its time order.
fn moment(value: &Value) -> Option<&str> {
  value.as_str().filter(|t| t.len() == 20 && t.ends_with('Z') && t.as_bytes()[10] == b'T')
}
fn suite_page(repo: &Session, n: u64, cursor: &str) -> Result<Value> {
  let (owner, name) = repo.name.split_once('/').ok_or("invalid repo")?;
  let query = format!("query=query($owner:String!,$name:String!,$cursor:String!){{repository(owner:$owner,name:$name){{pullRequest(number:{n}){{headRefOid commits(last:1){{nodes{{commit{{oid checkSuites(first:100,after:$cursor,filterBy:{{appId:15368}}){{totalCount pageInfo{{hasNextPage endCursor}} nodes{{id databaseId status conclusion workflowRun{{databaseId event createdAt file{{path}}}}}}}}}}}}}}}}}}}}");
  let owner = format!("owner={owner}");
  let name = format!("name={name}");
  let after = format!("cursor={cursor}");
  let mut data = repo.gh(&["graphql", "-f", &query, "-f", &owner, "-f", &name, "-f", &after], Call::Read, false, 0)?;
  if data.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
    return Err("partial GraphQL".into());
  }
  Ok(data["data"]["repository"]["pullRequest"].take())
}
fn is_fatal(err: &(dyn Error + 'static)) -> bool {
  matches!(failure(err), Input::Fatal)
}
fn suite_input(fatal: bool) -> Input {
  if fatal { Input::Fatal } else { Input::Transient }
}
fn runs(repo: &Session, n: u64, head: &str, pr: &Value) -> StdResult<Runs, bool> {
  let mut since = moment(&pr["createdAt"]).ok_or(false)?;
  for key in ["ready", "pushed"] {
    if let Some(event) = pr[key]["nodes"].as_array().ok_or(false)?.last() {
      since = since.max(moment(&event["createdAt"]).ok_or(false)?);
    }
  }
  let draft = pr["isDraft"].as_bool().ok_or(false)?;
  let (mut seen, mut ids, mut cursors) = (Vec::new(), BTreeSet::new(), BTreeSet::new());
  let (mut expected_total, mut next) = (None, None);
  loop {
    let current = next.as_ref().unwrap_or(pr);
    if next.is_some() && current["headRefOid"].as_str() != Some(head) {
      return Err(false);
    }
    let [node] = current["commits"]["nodes"].as_array().ok_or(false)?.as_slice() else {
      return Err(false);
    };
    if next.is_some() && node["commit"]["oid"].as_str() != Some(head) {
      return Err(false);
    }
    let page = &node["commit"]["checkSuites"];
    let total = page["totalCount"].as_u64().ok_or(false)?;
    if expected_total.replace(total).is_some_and(|prev| prev != total) {
      return Err(false);
    }
    let nodes = page["nodes"].as_array().ok_or(false)?;
    let more = page["pageInfo"]["hasNextPage"].as_bool().ok_or(false)?;
    for node in nodes {
      let suite = node["databaseId"].as_u64().ok_or(false)?;
      if !ids.insert(suite) {
        return Err(false);
      }
      let run = &node["workflowRun"];
      if run.is_null() || run["event"].as_str().ok_or(false)? != "pull_request" {
        continue;
      }
      let Some(workflow) = workflow(run["file"]["path"].as_str().ok_or(false)?) else { continue };
      let state = match (node["status"].as_str().ok_or(false)?, node["conclusion"].as_str()) {
        | ("COMPLETED", Some("SUCCESS")) => Run::Succeeded,
        | ("COMPLETED", Some("CANCELLED")) => Run::Cancelled,
        | ("COMPLETED", _) => Run::Failed,
        | _ => Run::Running,
      };
      seen.push(Seen {
        workflow,
        suite,
        node: node["id"].as_str().ok_or(false)?.to_owned(),
        state,
        fresh: moment(&run["createdAt"]).ok_or(false)? >= since,
      });
    }
    if !more {
      return if ids.len() as u64 == total { Ok(Runs { draft, seen }) } else { Err(false) };
    }
    let end = page["pageInfo"]["endCursor"].as_str().filter(|c| !c.is_empty()).ok_or(false)?;
    if nodes.is_empty() || ids.len() as u64 >= total || !cursors.insert(end.to_owned()) {
      return Err(false);
    }
    next = Some(suite_page(repo, n, end).map_err(|err| is_fatal(err.as_ref()))?);
  }
}
const CHECKS: &str = "query=query($ids:[ID!]!){nodes(ids:$ids){... on CheckSuite{databaseId runs:checkRuns(first:100,filterBy:{checkType:LATEST}){totalCount pageInfo{hasNextPage endCursor} nodes{name status conclusion}}}}}";
const SUITE_CHECKS: &str = "query=query($id:ID!,$cursor:String!){node(id:$id){... on CheckSuite{databaseId runs:checkRuns(first:100,after:$cursor,filterBy:{checkType:LATEST}){totalCount pageInfo{hasNextPage endCursor} nodes{name status conclusion}}}}}";
fn failed_node_indices(body: &Value, len: usize) -> Option<BTreeSet<usize>> {
  let Some(errors) = body.get("errors") else {
    return Some(BTreeSet::new());
  };
  let errors = errors.as_array()?;
  let mut failed = BTreeSet::new();
  for err in errors {
    let path = err.get("path").and_then(Value::as_array)?;
    let idx = path.get(1).and_then(Value::as_u64).and_then(|i| usize::try_from(i).ok())?;
    if path.first().and_then(Value::as_str) != Some("nodes") || idx >= len {
      return None;
    }
    failed.insert(idx);
  }
  Some(failed)
}
fn read_suite_checks(repo: &Session, suite: u64, node_id: &str, first: &Value) -> StdResult<BTreeMap<String, Job>, bool> {
  let (mut named, mut cursors) = (BTreeMap::new(), BTreeSet::new());
  let (mut seen, mut expected_total, mut next) = (0u64, None, None);
  loop {
    let node = next.as_ref().unwrap_or(first);
    if node["databaseId"].as_u64() != Some(suite) {
      return Err(false);
    }
    let page = &node["runs"];
    let total = page["totalCount"].as_u64().ok_or(false)?;
    if expected_total.replace(total).is_some_and(|prev| prev != total) {
      return Err(false);
    }
    let runs = page["nodes"].as_array().ok_or(false)?;
    let more = page["pageInfo"]["hasNextPage"].as_bool().ok_or(false)?;
    for run in runs {
      let name = run["name"].as_str().ok_or(false)?;
      named.insert(name.to_owned(), job(run).ok_or(false)?);
      seen += 1;
    }
    if !more {
      return if seen == total { Ok(named) } else { Err(false) };
    }
    let end = page["pageInfo"]["endCursor"].as_str().filter(|c| !c.is_empty()).ok_or(false)?;
    if runs.is_empty() || seen >= total || !cursors.insert(end.to_owned()) {
      return Err(false);
    }
    let (id, after) = (format!("id={node_id}"), format!("cursor={end}"));
    let mut body = repo
      .gh(&["graphql", "-f", SUITE_CHECKS, "-f", &id, "-f", &after], Call::Read, false, 0)
      .map_err(|err| is_fatal(err.as_ref()))?;
    if body.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
      return Err(false);
    }
    next = Some(body["data"]["node"].take());
  }
}
/// The latest check runs of each of `suites`, by name, read in one query per 100 suites.
/// A read failure on one suite is scoped to that suite so unrelated PRs keep their verdict.
fn checks(repo: &Session, suites: &[(u64, String)]) -> BTreeMap<u64, StdResult<BTreeMap<String, Job>, bool>> {
  let mut found = BTreeMap::new();
  for chunk in suites.chunks(100) {
    let ids = chunk.iter().map(|(_, id)| format!("ids[]={id}")).collect::<Vec<_>>();
    let mut args = vec!["graphql", "-f", CHECKS];
    for id in &ids {
      args.extend(["-f", id.as_str()]);
    }
    let body = match repo.gh(&args, Call::Read, false, 0) {
      | Ok(body) => body,
      | Err(err) => match err.downcast::<PartialGraphQl>() {
        | Ok(partial) => partial.0,
        | Err(err) => {
          let fatal = is_fatal(err.as_ref());
          chunk.iter().for_each(|&(suite, _)| {
            found.insert(suite, Err(fatal));
          });
          continue;
        },
      },
    };
    let Some((failed, nodes)) = failed_node_indices(&body, chunk.len())
      .zip(body["data"]["nodes"].as_array().filter(|n| n.len() == chunk.len()))
    else {
      chunk.iter().for_each(|&(suite, _)| {
        found.insert(suite, Err(false));
      });
      continue;
    };
    for (idx, ((suite, node_id), node)) in chunk.iter().zip(nodes).enumerate() {
      let result = if failed.contains(&idx) { Err(false) } else { read_suite_checks(repo, *suite, node_id, node) };
      found.insert(*suite, result);
    }
  }
  found
}
fn job(run: &Value) -> Option<Job> {
  Some(if run["status"] != "COMPLETED" {
    Job::Running
  } else {
    match run["conclusion"].as_str()? {
      | "SUCCESS" => Job::Succeeded,
      | "SKIPPED" => Job::Skipped,
      | _ => Job::Failed,
    }
  })
}
/// A successful suite still needs its own terminal Fraktor CI Gate. A missing job holds the run
/// open, even beside a second run whose gate passed.
fn main_run(state: Run, named: &BTreeMap<String, Job>) -> (Run, Core) {
  let read = |name: &str| named.get(name).copied().unwrap_or(Job::Missing);
  let gate = match read("Fraktor CI Gate") {
    | Job::Missing | Job::Running => Run::Running,
    | Job::Skipped | Job::Failed => Run::Failed,
    | Job::Succeeded => Run::Succeeded,
  };
  let jobs = core(
    read("Run CI / check-tests"),
    read("Run CI / check-lints"),
    read("Run CI / fast-gates"),
    read("Run CI / check"),
    read("Run CI / docs-check"),
  );
  (require(state, gate), jobs)
}
/// Folds the CI Success gate of each validated row's head into its review status.
fn gate_rows(repo: &Session, groups: &mut Groups, evidence: &[(String, u64, StdResult<Runs, bool>)]) {
  let mut unique = BTreeMap::new();
  for (_, _, r) in evidence {
    if let Ok(r) = r {
      for s in r.seen.iter().filter(|s| s.fresh) {
        unique.entry(s.suite).or_insert_with(|| s.node.clone());
      }
    }
  }
  let fresh = unique.into_iter().collect::<Vec<_>>();
  let found = if fresh.is_empty() { BTreeMap::new() } else { checks(repo, &fresh) };
  for (head, n, evidence) in evidence {
    let Some(row) = groups.get_mut(head).and_then(|rows| rows.iter_mut().find(|r| r.number == *n)) else {
      continue;
    };
    let review = row.status.clone();
    row.status = match evidence {
      | Err(fatal) => worse(review, unavailable(suite_input(*fatal), false)),
      | Ok(r) => {
        let suite_error = r.seen.iter().filter(|s| s.fresh).fold(None, |acc, s| match found.get(&s.suite) {
          | Some(Ok(_)) => acc,
          | Some(Err(true)) => Some(true),
          | _ => Some(acc.unwrap_or(false)),
        });
        if let Some(fatal) = suite_error {
          worse(review, unavailable(suite_input(fatal), false))
        } else {
          // Only a complete, clear review read with readable CI evidence may lift a published failure.
          row.cleared = review.0 == "success";
          let none = BTreeMap::new();
          let named = |suite: u64| found.get(&suite).and_then(|f| f.as_ref().ok()).unwrap_or(&none);
          let tag = format!("CI Success tag #{n}");
          let suites = r
            .seen
            .iter()
            .map(|s| {
              let tagged = named(s.suite).get(&tag).copied().unwrap_or(Job::Missing);
              let count = counts(s.workflow == Workflow::Main, s.fresh, tagged, s.state);
              Suite { suite: s.suite, workflow: s.workflow, state: s.state, count }
            })
            .collect::<Vec<_>>();
          let main = counted(&suites, Workflow::Main).map(|s| main_run(s.state, named(s.suite))).collect::<Vec<_>>();
          let (main, core) = main_state(&main);
          let runs = required(main, state(&suites, Workflow::Lean), state(&suites, Workflow::Tests));
          combine(review, gate(r.draft, runs, core))
        }
      },
    };
  }
}

fn collect(repo: &Session) -> Result<Groups> {
  let before = repo.calls.get();
  repo.limited.set(false);
  let all = heads(repo)?;
  let mut groups = Groups::new();
  let mut evidence = Vec::new();
  let mut queued = Vec::new();
  let mut queue_loaded = false;
  for batch in all.keys().copied().collect::<Vec<_>>().chunks(GRAPH_BATCH) {
    let include_queue = repo.mode == Mode::Readiness && !queue_loaded;
    let data = graph(repo, batch, None, include_queue);
    if include_queue {
      if let Ok(body) = &data {
        queued = merge_queue_entries(body, repo.mode.context())?;
        queue_loaded = true;
      }
    }
    for &n in batch {
      let head = &all[&n];
      let mut view = match &data {
        | Ok(body) => row(repo, body, n, head),
        | Err(err) => Some(Row {
          number: n,
          base: String::new(),
          status: unavailable(failure(err.as_ref()), false),
          previous: None,
          cleared: false,
        }),
      }
      .unwrap_or_else(|| Row {
        number: n,
        base: String::new(),
        status: unavailable(Input::Fatal, false),
        previous: None,
        cleared: false,
      });
      if view.status.0 == "pending" && view.base.is_empty() {
        view.previous = prior_status(repo, head)?;
      }
      if let (Ok(body), false, Mode::CiSuccess) = (&data, view.base.is_empty(), repo.mode) {
        evidence.push((head.clone(), n, runs(repo, n, head, &body[&format!("p{n}")])));
      }
      groups.entry(head.clone()).or_default().push(view);
    }
  }
  if repo.mode == Mode::Readiness && !all.is_empty() && !queue_loaded {
    if let Ok(body) = graph(repo, &[], None, true) {
      queued = merge_queue_entries(&body, repo.mode.context())?;
    }
  }
  if repo.mode == Mode::CiSuccess {
    gate_rows(repo, &mut groups, &evidence);
  } else {
    attach_merge_queue(&mut groups, &all, queued);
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
  if response["state"] != status.0 || response["context"] != repo.mode.context() || response["description"] != status.1 {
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

const MERGE_GROUP_READ_INTERVAL: Duration = Duration::from_secs(5);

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
  loop {
    let status = merge_group_read(repo, number)?;
    match merge_group_after_read(verdict_of(status.0), read) {
      | MergeGroupRead::ReadAgain => {
        thread::sleep(MERGE_GROUP_READ_INTERVAL);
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
  let row = row(repo, &data, number, head).ok_or("merge group PR evidence unavailable")?;
  Ok(aggregate(&[row], digest))
}

fn merge_group_confirm(repo: &Session, head: &str, number: u64, status: Status, next: MergeGroupRead) -> Result<(Status, MergeGroupRead)> {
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
    | Verdict::Pending => {
      Ok((Status("error", "Readiness unavailable: PR became pending after a newer status".into()), MergeGroupRead::Fail))
    },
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
  writeln!(output, "{}", match repo.mode {
    | Mode::Readiness => "## PR readiness (required review and mergeability status)",
    | Mode::CiSuccess => "## CI Success (the required check)",
  })?;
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
