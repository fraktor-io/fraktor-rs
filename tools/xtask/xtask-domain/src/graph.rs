// SPDX-License-Identifier: Apache-2.0
use alloc::{
  collections::{BTreeMap, BTreeSet},
  vec::Vec,
};

use crate::selection::{resolve, Change, Plan};

/// Edges point from a changed input to its readers, outputs or registered consumers.
pub struct Node<'a> {
  pub path:          &'a str,
  pub blob:          &'a str,
  pub dependencies:  Vec<&'a str>,
  pub generated:     Vec<&'a str>,
  pub registrations: Vec<&'a str>,
}

pub struct Inventory<'a> {
  pub revision: &'a str,
  pub nodes:    Vec<Node<'a>>,
  pub complete: bool,
}

fn observe<'a>(tree: &Inventory<'a>, seeds: &[Change<'a>], old: bool, owners: &mut BTreeMap<&'a str, &'a str>) -> bool {
  let mut index = BTreeMap::new();
  for n in &tree.nodes {
    if index.insert(n.path, n).is_some() {
      return false;
    }
  }
  let mut todo = Vec::new();
  for change in seeds {
    let id = if old { change.before } else { change.blob };
    if id.bytes().all(|b| b == b'0') {
      continue;
    }
    if index.get(change.path).is_none_or(|n| n.blob != id) {
      return false;
    }
    todo.push(change.path);
  }
  let mut visited = BTreeSet::new();
  while let Some(path) = todo.pop() {
    if !visited.insert(path) {
      continue;
    }
    let Some(n) = index.get(path) else {
      return false;
    };
    if !seeds.iter().any(|c| c.path == path) && owners.insert(path, n.blob).is_some_and(|old| old != n.blob) {
      return false;
    }
    todo.extend(n.dependencies.iter().chain(&n.generated).chain(&n.registrations).copied());
  }
  tree.complete
}

pub fn combined<'a>(changes: &[Change<'a>], base: &Inventory<'a>, head: &Inventory<'a>) -> Option<(Plan, bool)> {
  let mut owners = BTreeMap::new();
  let old = observe(base, changes, true, &mut owners);
  let new = observe(head, changes, false, &mut owners);
  let readers = owners
    .into_iter()
    .map(|(path, blob)| Change { path, blob, before: blob, regular: true, added: false })
    .collect::<Vec<_>>();
  let complete = old && new;
  Some((resolve(changes, &readers, !complete)?, complete))
}
