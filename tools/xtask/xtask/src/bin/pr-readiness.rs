// SPDX-License-Identifier: Apache-2.0
use std::{env, fs, io::Write, process::Command};

use pr_readiness_domain::pr_readiness::*;
use serde_json::Value;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
use std::{
  cell::Cell,
  io::Read,
  process::Stdio,
  time::{Duration, Instant},
};
#[derive(Debug)]
struct NotSent;
impl std::fmt::Display for NotSent {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("not sent (budget or launch failure)")
  }
}
impl std::error::Error for NotSent {}
struct Session {
  name: String,
  started: Instant,
  calls: Cell<usize>,
  held: Cell<usize>,
  read_cost: Cell<usize>,
  limited: Cell<bool>,
}
impl Session {
  fn new(name: String) -> Self {
    Self {
      name,
      started: Instant::now(),
      calls: Cell::new(0),
      held: Cell::new(0),
      read_cost: Cell::new(0),
      limited: Cell::new(false),
    }
  }

  fn gh(&self, args: &[&str], correction: bool, reread: usize) -> Result<Value> {
    if !admits(self.calls.get(), self.started.elapsed().as_millis() as u64, self.held.get(), reread, correction) {
      self.limited.set(true);
      return Err(NotSent.into());
    }
    let mut child = Command::new("gh")
      .arg("api")
      .args(args)
      .stdout(Stdio::piped())
      .stderr(Stdio::null())
      .spawn()
      .map_err(|_| NotSent)?;
    self.calls.set(self.calls.get() + 1);
    let mut stream = child.stdout.take().ok_or("missing gh stdout")?;
    let reader = std::thread::spawn(move || {
      let mut bytes = Vec::new();
      stream.read_to_end(&mut bytes).map(|_| bytes)
    });
    let start = Instant::now();
    let status = loop {
      if let Some(status) = child.try_wait()? {
        break status;
      }
      if start.elapsed() >= Duration::from_millis(REQUEST_MS) {
        child.kill().ok();
        child.wait().ok();
        return Err("GitHub request timed out".into());
      }
      std::thread::sleep(Duration::from_millis(5));
    };
    let bytes = reader.join().map_err(|_| "GitHub output unavailable")??;
    if !status.success() {
      return Err("GitHub request failed".into());
    }
    let value: Value = serde_json::from_slice(&bytes)?;
    Ok(value)
  }
}
fn heads(repo: &Session) -> Result<Heads> {
  let mut previous = None;
  for round in 0..3 {
    let mut current = Heads::new();
    let mut page = 1;
    loop {
      let path = format!("repos/{}/pulls?base=main&state=open&per_page=100&page={page}", repo.name);
      let value = repo.gh(&[&path], false, 0)?;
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
fn graph(repo: &Session, numbers: &[u64], cursor: Option<&str>) -> Result<Value> {
  let (owner, name) = repo.name.split_once('/').ok_or("invalid repo")?;
  let fields =
    numbers.iter().map(|n| format!("p{n}:pullRequest(number:{n}){{{FIELDS}}}")).collect::<Vec<_>>().join(" ");
  let query=format!("query=query($owner:String!,$name:String!,$cursor:String){{repository(owner:$owner,name:$name){{main:ref(qualifiedName:\"refs/heads/main\"){{target{{oid}}}} {fields}}}}}");
  let owner = format!("owner={owner}");
  let name = format!("name={name}");
  let after = format!("cursor={}", cursor.unwrap_or_default());
  let mut args = vec!["graphql", "-f", &query, "-f", &owner, "-f", &name];
  if cursor.is_some() {
    args.extend(["-f", after.as_str()])
  }
  let mut data = repo.gh(&args, false, 0)?;
  if data.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
    return Err("partial GraphQL".into());
  }
  Ok(data["data"]["repository"].take())
}
fn row(repo: &Session, data: &Value, n: u64, head: &str) -> Option<Row> {
  let base = data["main"]["target"]["oid"].as_str().filter(|b| valid_oid(b))?;
  let key = format!("p{n}");
  let merge = data[&key]["mergeable"].as_str()?;
  let mut states = Threads::default();
  let mut next = None;
  let mut previous = None;
  let mut validated = false;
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
        return None;
      }
      let status = commit.get("status")?;
      if next.is_none() && !status.is_null() {
        if let Some(c) = status["contexts"].as_array()?.iter().find(|v| v["context"] == "PR readiness") {
          previous = Some((c["state"].as_str()?.to_ascii_lowercase(), c["description"].as_str()?.into()))
        }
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
      states.page(threads["totalCount"].as_u64()?, nodes, more, cursor)?;
      if !more {
        break;
      }
      next = Some(graph(repo, &[n], cursor).ok()?);
    }
    Some(())
  })();
  if !validated {
    return None;
  }
  Some(Row {
    number: n,
    base: base.into(),
    status: if complete.is_some() { states.verdict(merge) } else { incomplete_review(merge) },
    previous,
  })
}
fn collect(repo: &Session) -> Result<Groups> {
  let before = repo.calls.get();
  repo.limited.set(false);
  let all = heads(repo)?;
  let mut groups = Groups::new();
  for batch in all.keys().copied().collect::<Vec<_>>().chunks(20) {
    let data = graph(repo, batch, None).unwrap_or_default();
    for &n in batch {
      let head = &all[&n];
      let view = row(repo, &data, n, head).unwrap_or_else(|| Row {
        number: n,
        base: String::new(),
        status: unknown(),
        previous: None,
      });
      groups.entry(head.clone()).or_default().push(view);
    }
  }
  if repo.limited.get() {
    return Err(NotSent.into());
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
      "context=PR readiness",
      "-f",
      &format!("state={}", status.0),
      "-f",
      &format!("description={}", status.1),
      "-f",
      &target,
    ],
    correcting,
    if correcting { 0 } else { repo.read_cost.get() },
  )?;
  if response["state"] != status.0 || response["context"] != "PR readiness" || response["description"] != status.1 {
    return Err("Unconfirmed status response".into());
  }
  Ok(())
}
fn send(repo: &Session, j: &mut Journal, h: &str, status: Status, correcting: bool) -> bool {
  let held = j.outstanding();
  repo.held.set(if correcting { held.saturating_sub(1) } else { held + 1 });
  match publish(repo, h, &status, correcting) {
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
    if j.blocked.contains(&h) {
      continue;
    }
    if let Some(s) = j.correction(&h, groups.and_then(|g| g.get(&h)).map(Vec::as_slice)) {
      send(repo, j, &h, s, true);
      j.blocked.insert(h);
    }
  }
}
fn sync(repo: &Session, groups: &mut Groups, j: &mut Journal) -> Result<()> {
  if changes(groups, &j.acknowledged).is_empty() {
    return Ok(());
  }
  *groups = collect(repo)?;
  for attempt in 0..WRITE_LIMIT {
    let mut sent = false;
    for (head, result) in changes(groups, &j.acknowledged) {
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
        *groups = latest;
        retry_uncertain(repo, j, Some(groups));
      },
      | Err(err) => {
        for (head, status) in compensate(&j.acknowledged) {
          if !j.uncertain.contains_key(&head) && !j.blocked.contains(&head) {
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
fn reconcile(repo: &Session) -> Result<()> {
  let mut output = fs::OpenOptions::new().append(true).create(true).open(env::var("GITHUB_STEP_SUMMARY")?)?;
  writeln!(output, "## PR readiness (display only, never a required gate)")?;
  let mut groups = collect(repo).inspect_err(|_| {
    let _ = writeln!(output, "Listing unavailable. No writes attempted.");
  })?;
  let mut j = Journal::default();
  let result = sync(repo, &mut groups, &mut j);
  if groups.values().flatten().any(|row| row.status.0 == "pending") {
    writeln!(output, "GitHub is recalculating mergeability for pending pull requests.")?;
  }
  if result.is_err() {
    writeln!(output, "Confirmation unavailable. Observations below may be stale.")?
  }
  for (head, rows) in &groups {
    for row in rows {
      writeln!(output, "- #{} {} observed {} / {}", row.number, head, row.status.0, row.status.1)?
    }
    if !j.history.contains_key(head) {
      writeln!(output, "- {head} no write in this run")?
    }
  }
  for (head, history) in &j.history {
    writeln!(output, "- {head} {}", history.join(" → "))?
  }
  writeln!(output, "API invocations {} (one per REST page)", repo.calls.get())?;
  result?;
  if j.failed {
    return Err("A status was deferred, rejected or unconfirmed. See the job summary.".into());
  }
  Ok(())
}
fn main() -> Result<()> {
  if env::args().skip(1).collect::<Vec<_>>() != ["reconcile"] {
    return Err("expected reconcile".into());
  }
  match env::var("GITHUB_EVENT_NAME")?.as_str() {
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
  reconcile(&Session::new(env::var("GITHUB_REPOSITORY")?))
}
