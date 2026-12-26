// SPDX-License-Identifier: Apache-2.0
#[path = "augment.rs"]
mod augment;
use std::{collections::BTreeMap, fmt, io, process::Command};

use serde::Deserialize;
use tools_check_domain::{
  classify_path, classify_quint_pr_path, combine_path, combine_quint_pr_path, should_run_check_tools,
  should_run_quint_pr_checks, CheckToolsInput, DiffState, EventKind, PathKind, QuintPrChecksInput, QuintPrDiffState,
};
use xtask_domain::{
  evidence::{bound, RunBinding},
  graph::{combined, Inventory, Node},
  selection::Change,
};

use crate::{
  oid, parse, read_diff,
  tools_check::{load_crates_from_reader, normalize_crate_path},
  workspace_crates::WorkspaceCrate,
};

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Event {
  pub(crate) event:   String,
  pub(crate) base:    String,
  pub(crate) head:    String,
  pub(crate) source:  Option<String>,
  pub(crate) parts:   u8,
  pub(crate) shards:  u8,
  pub(crate) run:     u64,
  pub(crate) attempt: u32,
  pub(crate) stage:   String,
}

impl Event {
  pub(crate) fn run_binding(&self) -> RunBinding<'_> {
    RunBinding {
      event:   &self.event,
      base:    &self.base,
      head:    &self.head,
      source:  self.source.as_deref(),
      parts:   self.parts,
      shards:  self.shards,
      run:     self.run,
      attempt: self.attempt,
      stage:   &self.stage,
    }
  }

  pub(crate) fn from_binding(b: RunBinding<'_>) -> Self {
    Self {
      event:   b.event.to_owned(),
      base:    b.base.to_owned(),
      head:    b.head.to_owned(),
      source:  b.source.map(str::to_owned),
      parts:   b.parts,
      shards:  b.shards,
      run:     b.run,
      attempt: b.attempt,
      stage:   b.stage.to_owned(),
    }
  }
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
  path:          String,
  dependencies:  Vec<String>,
  generated:     Vec<String>,
  registrations: Vec<String>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Graph {
  pub(crate) revision: String,
  complete:            bool,
  nodes:               Vec<Record>,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct Input {
  context:  Event,
  old:      Graph,
  new:      Graph,
  proposal: Option<String>,
}

fn blobs(rev: &str) -> Option<BTreeMap<String, String>> {
  let output =
    Command::new("git").args(["--no-replace-objects", "ls-tree", "-rz", "--full-tree", rev]).output().ok()?;
  if !output.status.success() {
    return None;
  }
  let mut map = BTreeMap::new();
  for item in std::str::from_utf8(&output.stdout).ok()?.split_terminator('\0') {
    let (header, path) = item.split_once('\t')?;
    if let Some(hash) = header.strip_prefix("100644 blob ").or_else(|| header.strip_prefix("100755 blob ")) {
      if !oid(hash) || map.insert(path.to_owned(), hash.to_owned()).is_some() {
        return None;
      }
    }
  }
  Some(map)
}

fn names(values: &[String]) -> Vec<&str> {
  values.iter().map(String::as_str).collect()
}

fn inventory<'a>(g: &'a Graph, map: &'a BTreeMap<String, String>) -> Inventory<'a> {
  let mut complete = g.complete;
  let nodes = g
    .nodes
    .iter()
    .filter_map(|n| {
      let Some(blob) = map.get(&n.path) else {
        complete = false;
        return None;
      };
      Some(Node {
        path: &n.path,
        blob,
        dependencies: names(&n.dependencies),
        generated: names(&n.generated),
        registrations: names(&n.registrations),
      })
    })
    .collect();
  Inventory { revision: &g.revision, nodes, complete }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PlanError {
  InvalidBinding,
  InvalidInventoryRevision,
  InvalidGitParents,
  UnreadableGitDiff,
  InvalidGitDiff,
  UnreadableGitTree,
  InvalidSelection,
}

impl PlanError {
  pub(crate) fn code(self) -> &'static str {
    match self {
      | Self::InvalidBinding => "invalid-binding",
      | Self::InvalidInventoryRevision => "invalid-inventory-revision",
      | Self::InvalidGitParents => "invalid-git-parents",
      | Self::UnreadableGitDiff => "unreadable-git-diff",
      | Self::InvalidGitDiff => "invalid-git-diff",
      | Self::UnreadableGitTree => "unreadable-git-tree",
      | Self::InvalidSelection => "invalid-selection",
    }
  }
}

impl fmt::Display for PlanError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.code())
  }
}

fn read_git_blob(hash: &str) -> Result<String, String> {
  let output = Command::new("git")
    .args(["--no-replace-objects", "cat-file", "blob", hash])
    .output()
    .map_err(|e| e.to_string())?;
  if !output.status.success() {
    return Err(format!("git cat-file blob {hash} failed"));
  }
  String::from_utf8(output.stdout).map_err(|e| format!("non-UTF-8 blob {hash}: {e}"))
}

fn load_crates_from_blobs(head_blobs: &BTreeMap<String, String>) -> Result<Vec<WorkspaceCrate>, String> {
  load_crates_from_reader(|rel| {
    let hash = head_blobs.get(rel).ok_or_else(|| format!("missing {rel} in head tree"))?;
    read_git_blob(hash)
  })
}

fn canonical_selection_path(path: &str, crates: Option<&[WorkspaceCrate]>) -> String {
  if !path.starts_with("crates/") {
    return path.to_owned();
  }
  match normalize_crate_path(path, crates) {
    | Some(canonical) => canonical,
    | None => format!("crates/__unowned__/{}", path.strip_prefix("crates/").unwrap_or(path)),
  }
}

fn rewrite_graph_paths(graph: &Graph, crates: Option<&[WorkspaceCrate]>) -> Graph {
  let norm = |p: &str| canonical_selection_path(p, crates);
  Graph {
    revision: graph.revision.clone(),
    complete: graph.complete,
    nodes:    graph
      .nodes
      .iter()
      .map(|n| Record {
        path:          norm(&n.path),
        dependencies:  n.dependencies.iter().map(|p| norm(p)).collect(),
        generated:     n.generated.iter().map(|p| norm(p)).collect(),
        registrations: n.registrations.iter().map(|p| norm(p)).collect(),
      })
      .collect(),
  }
}

fn rewrite_blob_keys(blobs: &BTreeMap<String, String>, crates: Option<&[WorkspaceCrate]>) -> BTreeMap<String, String> {
  blobs.iter().map(|(k, v)| (canonical_selection_path(k, crates), v.clone())).collect()
}

fn event_kind(event: &str) -> EventKind {
  match event {
    | "pull_request" => EventKind::PullRequest,
    | "merge_group" => EventKind::MergeGroup,
    | _ => EventKind::Other,
  }
}

fn quint_pr_checks_needed(event: &str, docs_only: bool, changes: &[Change<'_>]) -> bool {
  let diff = changes
    .iter()
    .fold(QuintPrDiffState::Empty, |diff, change| combine_quint_pr_path(diff, classify_quint_pr_path(change.path)));
  should_run_quint_pr_checks(QuintPrChecksInput { event: event_kind(event), docs_only, diff })
}

fn check_tools_needed(
  event: &str,
  docs_only: bool,
  changes: &[Change<'_>],
  head_crates: Option<&[WorkspaceCrate]>,
) -> bool {
  let mut diff = DiffState::Empty;
  for change in changes {
    let kind = match normalize_crate_path(change.path, head_crates) {
      | Some(canonical) => classify_path(&canonical),
      | None => PathKind::Other,
    };
    diff = combine_path(diff, kind);
  }
  should_run_check_tools(CheckToolsInput { event: event_kind(event), docs_only, diff })
}

pub(crate) fn plan_for_trees(
  event: &str,
  base: &str,
  head: &str,
  context: &Event,
  old: &mut Graph,
  new: &mut Graph,
) -> Result<xtask_domain::selection::Plan, PlanError> {
  let binding = context.run_binding();
  if !bound(binding, RunBinding { event, base, head, ..binding }) {
    return Err(PlanError::InvalidBinding);
  }
  if old.revision != base || new.revision != head {
    return Err(PlanError::InvalidInventoryRevision);
  }
  let raw = read_diff(event, base, head, binding.source)?;
  if raw.is_empty() {
    return Err(PlanError::InvalidSelection);
  }
  let raw_str = std::str::from_utf8(&raw).map_err(|_| PlanError::InvalidGitDiff)?;
  let changes = parse(raw_str).ok_or(PlanError::InvalidGitDiff)?;
  let a = blobs(base).ok_or(PlanError::UnreadableGitTree)?;
  let b = blobs(head).ok_or(PlanError::UnreadableGitTree)?;
  augment::augment(old, &a);
  augment::augment(new, &b);

  let has_crate_paths = changes.iter().any(|c| c.path.starts_with("crates/"))
    || old.nodes.iter().any(|n| n.path.starts_with("crates/"))
    || new.nodes.iter().any(|n| n.path.starts_with("crates/"));
  let head_crates = if has_crate_paths {
    match load_crates_from_blobs(&b) {
      | Ok(crates) => Some(crates),
      | Err(reason) => {
        eprintln!("warning: {reason}; selecting all jobs");
        None
      },
    }
  } else {
    None
  };

  let norm_paths: Vec<String> = changes.iter().map(|c| canonical_selection_path(c.path, head_crates.as_deref())).collect();
  let norm_changes: Vec<Change<'_>> = changes
    .iter()
    .zip(&norm_paths)
    .map(|(c, path)| Change { path: path.as_str(), blob: c.blob, regular: c.regular, added: c.added, before: c.before })
    .collect();
  let norm_old = rewrite_graph_paths(old, head_crates.as_deref());
  let norm_new = rewrite_graph_paths(new, head_crates.as_deref());
  let norm_a = rewrite_blob_keys(&a, head_crates.as_deref());
  let norm_b = rewrite_blob_keys(&b, head_crates.as_deref());

  let (mut plan, _complete) =
    combined(&norm_changes, &inventory(&norm_old, &norm_a), &inventory(&norm_new, &norm_b))
      .ok_or(PlanError::InvalidSelection)?;
  let check_tools = check_tools_needed(event, plan.route == "docs", &changes, head_crates.as_deref());
  let quint_pr_checks = quint_pr_checks_needed(event, plan.route == "docs", &changes);
  plan.apply_stage(
    binding.stage,
    binding.attempt,
    b.contains_key("website/scripts/build_site.py"),
    b.contains_key("tools/doc-semantic-verify/scripts/run_tests.sh"),
    check_tools,
    quint_pr_checks,
  );
  Ok(plan)
}

pub fn evaluate(mode: &str, event: &str, base: &str, head: &str) -> Option<String> {
  let mut input: Input = serde_json::from_reader(io::stdin().lock()).ok()?;
  let plan = plan_for_trees(event, base, head, &input.context, &mut input.old, &mut input.new).ok()?;
  let binding = input.context.run_binding();
  let summary = format!(
    "{} {} {} {} {} {} {} {}",
    event,
    base,
    head,
    binding.stage,
    binding.run,
    format_args!("{}:{}:{}:{}", binding.attempt, binding.parts, binding.shards, binding.source.unwrap_or("-")),
    plan.route,
    plan.summary()
  );
  if mode != "trees" && input.proposal.as_deref() != Some(summary.as_str()) {
    return None;
  }
  Some(summary)
}

pub fn snapshot(rev: &str) -> Option<()> {
  if !oid(rev) {
    return None;
  }
  let files = blobs(rev)?;
  let edges = augment::scan(&files)?;
  let mut nodes = BTreeMap::new();
  for p in files.keys() {
    nodes.insert(p, Record {
      path:          p.clone(),
      dependencies:  vec![],
      registrations: vec![],
      generated:     vec![],
    });
  }
  eprintln!("revision={rev} regular={} edges={}", files.len(), edges.len());
  for (from, kind, to) in edges {
    use xtask_domain::derive::Kind;
    if !files.contains_key(&from) || !files.contains_key(&to) {
      eprintln!("missing endpoint {from} -> {to}");
      return None;
    }
    let n = nodes.get_mut(&from)?;
    match kind {
      | Kind::Read => &mut n.dependencies,
      | Kind::Generate => &mut n.generated,
      | Kind::Register => &mut n.registrations,
    }
    .push(to);
  }
  serde_json::to_writer(io::stdout().lock(), &Graph {
    revision: rev.into(),
    complete: true,
    nodes:    nodes.into_values().collect(),
  })
  .ok()
}
