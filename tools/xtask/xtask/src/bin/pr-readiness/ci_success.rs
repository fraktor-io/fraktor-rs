// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  result::Result as StdResult,
};

use pr_readiness_domain::*;
use serde_json::Value;

use super::{failure, PartialGraphQl, Result, Session};

/// Maximum continuation pages (across `checkSuites` and `checkRuns`) one PR may spend per sweep.
/// Supports ordinary multi-page reads (up to 500 suites/check runs) while preventing one PR from
/// exhausting the shared `Session` budget.
pub(super) const MAX_CONTINUATION_PAGES: usize = 4;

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
  workflow: Workflow,
  suite:    u64,
  node:     String,
  state:    Run,
  fresh:    bool,
}

/// The CI evidence of one PR or merge group head: its Draft state and counted workflow runs.
pub(super) struct Runs {
  draft: bool,
  seen:  Vec<Seen>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TargetKind {
  PullRequest,
  MergeGroup,
}

/// Collected CI evidence for one head row (a PR head or a `merge_group` head).
pub(super) struct TargetEvidence {
  head:   String,
  number: u64,
  pages:  usize,
  kind:   TargetKind,
  runs:   StdResult<Runs, bool>,
}

impl TargetEvidence {
  pub(super) fn pull_request(head: String, number: u64, pages: usize, runs: StdResult<Runs, bool>) -> Self {
    Self { head, number, pages, kind: TargetKind::PullRequest, runs }
  }

  pub(super) fn merge_group(head: String, number: u64, pages: usize, runs: StdResult<Runs, bool>) -> Self {
    Self { head, number, pages, kind: TargetKind::MergeGroup, runs }
  }
}

/// A GitHub timestamp, `YYYY-MM-DDTHH:MM:SSZ`, whose text order is its time order.
fn moment(value: &Value) -> Option<&str> {
  value.as_str().filter(|t| t.len() == 20 && t.ends_with('Z') && t.as_bytes()[10] == b'T')
}

fn suite_page(repo: &Session, n: u64, cursor: &str, reserve: usize) -> Result<Value> {
  let (owner, name) = repo.name.split_once('/').ok_or("invalid repo")?;
  let query = format!("query=query($owner:String!,$name:String!,$cursor:String!){{repository(owner:$owner,name:$name){{pullRequest(number:{n}){{headRefOid commits(last:1){{nodes{{commit{{oid checkSuites(first:100,after:$cursor,filterBy:{{appId:15368}}){{totalCount pageInfo{{hasNextPage endCursor}} nodes{{id databaseId status conclusion workflowRun{{databaseId event createdAt file{{path}}}}}}}}}}}}}}}}}}}}");
  let owner = format!("owner={owner}");
  let name = format!("name={name}");
  let after = format!("cursor={cursor}");
  let mut data = repo.gh_continuation(&["graphql", "-f", &query, "-f", &owner, "-f", &name, "-f", &after], reserve)?;
  if data.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
    return Err("partial GraphQL".into());
  }
  Ok(data["data"]["repository"]["pullRequest"].take())
}

fn group_suite_page(repo: &Session, head: &str, cursor: &str, reserve: usize) -> Result<Value> {
  let (owner, name) = repo.name.split_once('/').ok_or("invalid repo")?;
  let query = "query=query($owner:String!,$name:String!,$oid:GitObjectID!,$cursor:String!){repository(owner:$owner,name:$name){object(oid:$oid){... on Commit{oid checkSuites(first:100,after:$cursor,filterBy:{appId:15368}){totalCount pageInfo{hasNextPage endCursor} nodes{id databaseId status conclusion workflowRun{databaseId event createdAt file{path}}}}}}}}";
  let owner = format!("owner={owner}");
  let name = format!("name={name}");
  let oid = format!("oid={head}");
  let after = format!("cursor={cursor}");
  let mut data =
    repo.gh_continuation(&["graphql", "-f", query, "-f", &owner, "-f", &name, "-f", &oid, "-f", &after], reserve)?;
  if data.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
    return Err("partial GraphQL".into());
  }
  Ok(data["data"]["repository"]["object"].take())
}

fn suite_state(node: &Value) -> StdResult<Run, bool> {
  Ok(match (node["status"].as_str().ok_or(false)?, node["conclusion"].as_str()) {
    | ("COMPLETED", Some("SUCCESS")) => Run::Succeeded,
    | ("COMPLETED", Some("CANCELLED")) => Run::Cancelled,
    | ("COMPLETED", _) => Run::Failed,
    | _ => Run::Running,
  })
}

fn is_fatal(err: &(dyn Error + 'static)) -> bool {
  matches!(failure(err), Input::Fatal)
}

fn suite_input(fatal: bool) -> Input {
  if fatal {
    Input::Fatal
  } else {
    Input::Transient
  }
}

pub(super) fn runs(
  repo: &Session,
  n: u64,
  head: &str,
  pr: &Value,
  remaining_pages: &mut usize,
  reserve: usize,
) -> StdResult<Runs, bool> {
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
      let state = suite_state(node)?;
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
    if nodes.is_empty() || ids.len() as u64 >= total || !cursors.insert(end.to_owned()) || *remaining_pages == 0 {
      return Err(false);
    }
    *remaining_pages -= 1;
    next = Some(suite_page(repo, n, end, reserve).map_err(|err| is_fatal(err.as_ref()))?);
  }
}

pub(super) fn group_runs(
  repo: &Session,
  head: &str,
  commit: &Value,
  draft: bool,
  remaining_pages: &mut usize,
  reserve: usize,
) -> StdResult<Runs, bool> {
  let (mut seen, mut ids, mut cursors) = (Vec::new(), BTreeSet::new(), BTreeSet::new());
  let (mut expected_total, mut next) = (None, None);
  loop {
    let current = next.as_ref().unwrap_or(commit);
    if current["oid"].as_str() != Some(head) {
      return Err(false);
    }
    let page = &current["checkSuites"];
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
      if run.is_null() {
        continue;
      }
      let is_mg = run["event"].as_str().ok_or(false)? == "merge_group";
      let wf = workflow(run["file"]["path"].as_str().ok_or(false)?);
      if merge_group_counts(is_mg, wf.is_some()) != Count::Counted {
        continue;
      }
      let Some(workflow) = wf else { continue };
      seen.push(Seen {
        workflow,
        suite,
        node: node["id"].as_str().ok_or(false)?.to_owned(),
        state: suite_state(node)?,
        fresh: true,
      });
    }
    if !more {
      return if ids.len() as u64 == total { Ok(Runs { draft, seen }) } else { Err(false) };
    }
    let end = page["pageInfo"]["endCursor"].as_str().filter(|c| !c.is_empty()).ok_or(false)?;
    if nodes.is_empty() || ids.len() as u64 >= total || !cursors.insert(end.to_owned()) || *remaining_pages == 0 {
      return Err(false);
    }
    *remaining_pages -= 1;
    next = Some(group_suite_page(repo, head, end, reserve).map_err(|err| is_fatal(err.as_ref()))?);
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

fn take_continuation_page(owners: &[usize], target_pages: &mut BTreeMap<usize, usize>) -> bool {
  if !owners.iter().any(|idx| target_pages.get(idx).copied().unwrap_or(0) > 0) {
    return false;
  }
  for idx in owners {
    if let Some(left) = target_pages.get_mut(idx) {
      *left = left.saturating_sub(1);
    }
  }
  true
}

fn read_suite_checks(
  repo: &Session,
  suite: u64,
  node_id: &str,
  first: &Value,
  owners: &[usize],
  target_pages: &mut BTreeMap<usize, usize>,
  reserve: usize,
) -> StdResult<BTreeMap<String, Job>, bool> {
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
    if runs.is_empty()
      || seen >= total
      || !cursors.insert(end.to_owned())
      || !take_continuation_page(owners, target_pages)
    {
      return Err(false);
    }
    let (id, after) = (format!("id={node_id}"), format!("cursor={end}"));
    let mut body = repo
      .gh_continuation(&["graphql", "-f", SUITE_CHECKS, "-f", &id, "-f", &after], reserve)
      .map_err(|err| is_fatal(err.as_ref()))?;
    if body.get("errors").is_some_and(|v| v.as_array().is_none_or(|a| !a.is_empty())) {
      return Err(false);
    }
    next = Some(body["data"]["node"].take());
  }
}

/// The latest check runs of each of `suites`, by name, read in one query per 100 suites.
/// A read failure on one suite is scoped to that suite so unrelated PRs keep their verdict.
fn checks(
  repo: &Session,
  suites: &[(u64, String)],
  suite_owners: &BTreeMap<u64, Vec<usize>>,
  target_pages: &mut BTreeMap<usize, usize>,
  open_heads: usize,
) -> BTreeMap<u64, StdResult<BTreeMap<String, Job>, bool>> {
  let mut found = BTreeMap::new();
  let total_chunks = suites.len().div_ceil(100);
  for (chunk_idx, chunk) in suites.chunks(100).enumerate() {
    let remaining_chunks = total_chunks.saturating_sub(chunk_idx + 1);
    let reserve = remaining_chunks.saturating_add(open_heads);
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
    let Some((failed, nodes)) =
      failed_node_indices(&body, chunk.len()).zip(body["data"]["nodes"].as_array().filter(|n| n.len() == chunk.len()))
    else {
      chunk.iter().for_each(|&(suite, _)| {
        found.insert(suite, Err(false));
      });
      continue;
    };
    for (idx, ((suite, node_id), node)) in chunk.iter().zip(nodes).enumerate() {
      let owners = suite_owners.get(suite).map(Vec::as_slice).unwrap_or(&[]);
      let result = if failed.contains(&idx) {
        Err(false)
      } else {
        read_suite_checks(repo, *suite, node_id, node, owners, target_pages, reserve)
      };
      found.insert(*suite, result);
    }
  }
  found
}

fn job(run: &Value) -> Option<Job> {
  Some(
    if run["status"] != "COMPLETED" {
      Job::Running
    } else {
      match run["conclusion"].as_str()? {
        | "SUCCESS" => Job::Succeeded,
        | "SKIPPED" => Job::Skipped,
        | _ => Job::Failed,
      }
    },
  )
}

/// A successful suite still needs its own terminal Fraktor CI Gate. A missing job holds the run
/// open, even beside a second run whose gate passed. A Draft-time run skips the job `Run CI`, which
/// calls ci.yml, and GitHub then lists that one check and none of the jobs behind it. Each of them
/// was skipped with it, which gives the run the Draft-time shape that `main_state` leaves out.
fn main_run(state: Run, named: &BTreeMap<String, Job>) -> (Run, Core) {
  let unlisted = if named.get("Run CI") == Some(&Job::Skipped) { Job::Skipped } else { Job::Missing };
  let read = |name: &str| named.get(name).copied().unwrap_or(unlisted);
  let jobs = core(
    read("Run CI / check-tests"),
    read("Run CI / check-lints"),
    read("Run CI / fast-gates"),
    read("Run CI / check"),
    read("Run CI / docs-check"),
  );
  (gate_job(state, read("Fraktor CI Gate")), jobs)
}

/// The state of `merge-group-tests` in a `merge_group` run of Main PR CI: every shard that the run
/// has, and `merge-group-tests-gate`, which succeeds only when the run had all of its shards and
/// all succeeded. A run whose tests were skipped has one check without a shard.
fn merge_group_tests_job(named: &BTreeMap<String, Job>) -> Job {
  let shards = named
    .iter()
    .filter(|(name, _)| *name == "Run CI / merge-group-tests" || name.starts_with("Run CI / merge-group-tests ("))
    .map(|(_, &shard)| shard)
    .reduce(merge_job)
    .unwrap_or(Job::Missing);
  merge_job(shards, named.get("Run CI / merge-group-tests-gate").copied().unwrap_or(Job::Missing))
}

fn merge_group_main_run(state: Run, named: &BTreeMap<String, Job>) -> (Run, Core) {
  let read = |name: &str| named.get(name).copied().unwrap_or(Job::Missing);
  let jobs = merge_group_core(
    read("Run CI / fast-gates"),
    read("Run CI / merge-group-preflight"),
    merge_group_tests_job(named),
    read("Run CI / docs-check"),
  );
  (gate_job(state, read("Fraktor CI Gate")), jobs)
}

fn merge_group_workflow_state<'a>(
  seen: &[Seen],
  workflow: Workflow,
  named: &impl Fn(u64) -> &'a BTreeMap<String, Job>,
  gate_name: &str,
) -> Run {
  seen.iter().filter(|s| s.workflow == workflow).fold(Run::Missing, |acc, s| {
    let check = named(s.suite).get(gate_name).copied().unwrap_or(Job::Missing);
    merge_run(acc, gate_job(s.state, check))
  })
}

fn evaluate_target(
  target: &TargetEvidence,
  runs: &Runs,
  found: &BTreeMap<u64, StdResult<BTreeMap<String, Job>, bool>>,
  review: Status,
) -> Status {
  let none = BTreeMap::new();
  let named = |suite: u64| found.get(&suite).and_then(|f| f.as_ref().ok()).unwrap_or(&none);
  match target.kind {
    | TargetKind::PullRequest => {
      let tag = format!("CI Success tag #{}", target.number);
      let suites = runs
        .seen
        .iter()
        .map(|s| {
          let tagged = named(s.suite).get(&tag).copied().unwrap_or(Job::Missing);
          let main = s.workflow == Workflow::Main;
          let count = counts(main, s.fresh, tagged, s.state);
          let state = if main { s.state } else { gate_job(s.state, tagged) };
          Suite { suite: s.suite, workflow: s.workflow, state, count }
        })
        .collect::<Vec<_>>();
      let main = counted(&suites, Workflow::Main).map(|s| main_run(s.state, named(s.suite))).collect::<Vec<_>>();
      let (main, core) = main_state(&main);
      let required_runs = required(main, state(&suites, Workflow::Lean), state(&suites, Workflow::Tests));
      combine(review, gate(runs.draft, required_runs, core))
    },
    | TargetKind::MergeGroup => {
      let main = runs
        .seen
        .iter()
        .filter(|s| s.workflow == Workflow::Main)
        .map(|s| merge_group_main_run(s.state, named(s.suite)))
        .collect::<Vec<_>>();
      let (main, core) = main_state(&main);
      let lean = merge_group_workflow_state(&runs.seen, Workflow::Lean, &named, "Lean Verify Gate");
      let tests = merge_group_workflow_state(&runs.seen, Workflow::Tests, &named, "readiness-tests");
      let required_runs = required(main, lean, tests);
      combine(review, gate(runs.draft, required_runs, core))
    },
  }
}

/// Folds the CI Success gate of each validated row's head into its review status.
pub(super) fn gate_rows(repo: &Session, groups: &mut Groups, evidence: &[TargetEvidence], open_heads: usize) {
  let mut unique = BTreeMap::new();
  let mut suite_owners: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
  let mut target_pages = BTreeMap::new();
  for (idx, target) in evidence.iter().enumerate() {
    target_pages.insert(idx, target.pages);
    if let Ok(r) = &target.runs {
      for s in r.seen.iter().filter(|s| s.fresh) {
        unique.entry(s.suite).or_insert_with(|| s.node.clone());
        suite_owners.entry(s.suite).or_default().push(idx);
      }
    }
  }
  let fresh = unique.into_iter().collect::<Vec<_>>();
  let found =
    if fresh.is_empty() { BTreeMap::new() } else { checks(repo, &fresh, &suite_owners, &mut target_pages, open_heads) };
  for target in evidence {
    let Some(row) = groups.get_mut(&target.head).and_then(|rows| rows.iter_mut().find(|r| r.number == target.number))
    else {
      continue;
    };
    let review = row.status.clone();
    row.status = match &target.runs {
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
          // Only a complete, clear review read with readable CI evidence may lift a published
          // failure.
          row.cleared = review.0 == "success";
          evaluate_target(target, r, &found, review)
        }
      },
    };
  }
}
