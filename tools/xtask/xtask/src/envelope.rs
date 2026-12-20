// SPDX-License-Identifier: Apache-2.0
#[path = "augment.rs"]
mod augment;
use std::{collections::BTreeMap, io, process::Command};

use serde::Deserialize;
use xtask_domain::{
  evidence::{bound, RunBinding},
  graph::{combined, Inventory, Node},
};

use crate::{oid, parse, read_diff};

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

pub(crate) fn plan_for_trees(
  event: &str,
  base: &str,
  head: &str,
  context: &Event,
  old: &mut Graph,
  new: &mut Graph,
) -> Option<xtask_domain::selection::Plan> {
  let binding = context.run_binding();
  if !bound(binding, RunBinding { event, base, head, ..binding }) || old.revision != base || new.revision != head {
    return None;
  }
  let raw = read_diff(event, base, head, binding.source)?;
  let changes = parse(std::str::from_utf8(&raw).ok()?)?;
  let a = blobs(base)?;
  let b = blobs(head)?;
  augment::augment(old, &a);
  augment::augment(new, &b);
  let (mut plan, _complete) = combined(&changes, &inventory(old, &a), &inventory(new, &b))?;
  plan.apply_stage(
    binding.stage,
    b.contains_key("website/scripts/build_site.py"),
    b.contains_key("tools/doc-semantic-verify/scripts/run_tests.sh"),
  );
  Some(plan)
}

pub fn evaluate(mode: &str, event: &str, base: &str, head: &str) -> Option<String> {
  let mut input: Input = serde_json::from_reader(io::stdin().lock()).ok()?;
  let plan = plan_for_trees(event, base, head, &input.context, &mut input.old, &mut input.new)?;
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
