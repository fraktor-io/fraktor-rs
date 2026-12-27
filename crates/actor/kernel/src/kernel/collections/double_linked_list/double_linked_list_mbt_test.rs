// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the list model and the foreign-handle probe through `DoubleLinkedList`.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  vec::Vec,
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use std::io;
use std::path::Path;

use super::super::{DoubleLinkedList, NodeId};
use crate::kernel::tests::{
  assert_all_rejected, pick_enum, pick_i64, pick_value, rejected_as_named, replay_mbt, run_mbt, ModelEntry,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/double_linked_list_impl.qnt";
const PROBE_SPEC: &str = "../../crates/actor/kernel/specs/impl/double_linked_list_test_impl.qnt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Dir {
  Forward,
  Backward,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
struct Handle {
  list: i64,
  n: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
struct GEntry {
  h: Handle,
  v: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct DoubleLinkedListState {
  #[serde(
    rename = "fixed::double_linked_list_model::ghost",
    alias = "buggy::double_linked_list_model::ghost",
    alias = "double_linked_list::double_linked_list_model::ghost"
  )]
  ghost: BTreeMap<i64, Vec<GEntry>>,
  #[serde(
    rename = "fixed::double_linked_list_model::issueCount",
    alias = "buggy::double_linked_list_model::issueCount",
    alias = "double_linked_list::double_linked_list_model::issueCount"
  )]
  issue_count: i64,
  #[serde(
    rename = "fixed::double_linked_list_model::resultOk",
    alias = "buggy::double_linked_list_model::resultOk",
    alias = "double_linked_list::double_linked_list_model::resultOk"
  )]
  result_ok: bool,
}

struct DoubleLinkedListDriver {
  lists: [DoubleLinkedList<i64>; 2],
  next_n: [i64; 2],
  id_to_handle: BTreeMap<NodeId, Handle>,
  issued: BTreeSet<NodeId>,
  issue_count: i64,
  result_ok: bool,
}

impl Default for DoubleLinkedListDriver {
  fn default() -> Self {
    Self {
      lists: [DoubleLinkedList::new(), DoubleLinkedList::new()],
      next_n: [0, 0],
      id_to_handle: BTreeMap::new(),
      issued: BTreeSet::new(),
      issue_count: 0,
      result_ok: true,
    }
  }
}

impl DoubleLinkedListDriver {
  fn reset(&mut self) {
    self.lists = [DoubleLinkedList::new(), DoubleLinkedList::new()];
    self.next_n = [0, 0];
    self.id_to_handle.clear();
    self.issued.clear();
    self.issue_count = 0;
    self.result_ok = true;
  }

  fn record_new_node(&mut self, list_idx: usize, id: NodeId) {
    let is_fresh = self.issued.insert(id);
    if !is_fresh {
      self.result_ok = false;
    }
    let n = self.next_n[list_idx];
    self.next_n[list_idx] += 1;
    self.id_to_handle.insert(id, Handle { list: list_idx as i64, n });
    self.issue_count += 1;
  }

  fn verify_links(&mut self, list_idx: usize) {
    let list = &self.lists[list_idx];
    let forward: Vec<NodeId> = list.forward_iter().collect();
    let mut backward: Vec<NodeId> = list.backward_iter().collect();
    backward.reverse();
    if forward != backward {
      self.result_ok = false;
    }
    if list.get_first() != forward.first().copied() || list.get_last() != forward.last().copied() {
      self.result_ok = false;
    }
    let other = &self.lists[1 - list_idx];
    for id in &forward {
      if other.get(*id).is_some() {
        self.result_ok = false;
      }
    }
  }

  fn walk_entries(&self, list_idx: usize) -> Result<Vec<GEntry>> {
    let list = &self.lists[list_idx];
    let mut out = Vec::new();
    for id in list.forward_iter() {
      let handle = *self
        .id_to_handle
        .get(&id)
        .ok_or_else(|| io::Error::other(format!("unregistered NodeId {id:?} in list {list_idx}")))?;
      let value = *list.get(id).ok_or_else(|| io::Error::other("NodeId from forward_iter missing value"))?;
      out.push(GEntry { h: handle, v: value });
    }
    Ok(out)
  }

  fn nth_node(&self, list_idx: usize, index: usize) -> Result<NodeId> {
    self.lists[list_idx]
      .forward_iter()
      .nth(index)
      .ok_or_else(|| io::Error::other(format!("index {index} out of bounds for list {list_idx}")).into())
  }
}

impl State<DoubleLinkedListDriver> for DoubleLinkedListState {
  fn from_driver(driver: &DoubleLinkedListDriver) -> Result<Self> {
    let mut ghost = BTreeMap::new();
    ghost.insert(0, driver.walk_entries(0)?);
    ghost.insert(1, driver.walk_entries(1)?);
    Ok(Self { ghost, issue_count: driver.issue_count, result_ok: driver.result_ok })
  }
}

impl ReplayDriver for DoubleLinkedListDriver {
  type State = DoubleLinkedListState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        self.reset();
      },
      | "prependValue" => {
        let l = pick_i64(step, "l")? as usize;
        let v = pick_i64(step, "v")?;
        let id = self.lists[l].prepend(v);
        self.record_new_node(l, id);
        if self.lists[l].get_first() != Some(id) || self.lists[l].get(id) != Some(&v) {
          self.result_ok = false;
        }
        self.verify_links(l);
      },
      | "appendValue" => {
        let l = pick_i64(step, "l")? as usize;
        let v = pick_i64(step, "v")?;
        let id = self.lists[l].append(v);
        self.record_new_node(l, id);
        if self.lists[l].get_last() != Some(id) || self.lists[l].get(id) != Some(&v) {
          self.result_ok = false;
        }
        self.verify_links(l);
      },
      | "lookupNode" => {
        let l = pick_i64(step, "l")? as usize;
        let h: Handle = pick_value(step, "h")?;
        let id = self
          .id_to_handle
          .iter()
          .find_map(|(&id, &handle)| (handle == h).then_some(id))
          .ok_or_else(|| io::Error::other(format!("never issued handle {h:?}")))?;
        let list = &self.lists[l];
        self.result_ok = list.get(id).is_some() == list.forward_iter().any(|node| node == id);
      },
      | "removeNode" => {
        let l = pick_i64(step, "l")? as usize;
        let i = pick_i64(step, "i")? as usize;
        let id = self.nth_node(l, i)?;
        let expected_v = *self.lists[l].get(id).expect("node exists before remove");
        let removed_v = self.lists[l].remove(id)?;
        if removed_v != expected_v || self.lists[l].get(id).is_some() {
          self.result_ok = false;
        }
        self.verify_links(l);
      },
      | "moveToFront" => {
        let l = pick_i64(step, "l")? as usize;
        let i = pick_i64(step, "i")? as usize;
        let id = self.nth_node(l, i)?;
        let returned = self.lists[l].move_to_front(id)?;
        if returned != id || self.lists[l].get_first() != Some(id) {
          self.result_ok = false;
        }
        self.verify_links(l);
      },
      | "moveToBack" => {
        let l = pick_i64(step, "l")? as usize;
        let i = pick_i64(step, "i")? as usize;
        let id = self.nth_node(l, i)?;
        let returned = self.lists[l].move_to_back(id)?;
        if returned != id || self.lists[l].get_last() != Some(id) {
          self.result_ok = false;
        }
        self.verify_links(l);
      },
      | "getEndOrElseInsert" => {
        let l = pick_i64(step, "l")? as usize;
        let d: Dir = pick_enum(step, "d")?;
        let c = pick_i64(step, "c")?;
        let v = pick_i64(step, "v")?;
        let end_before = match d {
          | Dir::Forward => self.lists[l].get_first(),
          | Dir::Backward => self.lists[l].get_last(),
        };
        let expected_hit = end_before.and_then(|id| self.lists[l].get(id).copied()) == Some(c);
        let mut inserted = false;
        let returned = match d {
          | Dir::Forward => self.lists[l].get_first_or_else_prepend(
            |x| *x == c,
            || {
              inserted = true;
              v
            },
          ),
          | Dir::Backward => self.lists[l].get_last_or_else_append(
            |x| *x == c,
            || {
              inserted = true;
              v
            },
          ),
        };
        if expected_hit {
          if inserted || Some(returned) != end_before {
            self.result_ok = false;
          }
        } else {
          if !inserted {
            self.result_ok = false;
          }
          self.record_new_node(l, returned);
          let end_after = match d {
            | Dir::Forward => self.lists[l].get_first(),
            | Dir::Backward => self.lists[l].get_last(),
          };
          if end_after != Some(returned) || self.lists[l].get(returned) != Some(&v) {
            self.result_ok = false;
          }
        }
        self.verify_links(l);
      },
      | "findOrElseInsert" => {
        let l = pick_i64(step, "l")? as usize;
        let d: Dir = pick_enum(step, "d")?;
        let i = pick_i64(step, "i")? as usize;
        let bound = pick_i64(step, "bound")?;
        let c = pick_i64(step, "c")?;
        let v = pick_i64(step, "v")?;
        let start_node = self.nth_node(l, i)?;

        // Compute expected anchor and neighbour from the actual list links before mutation.
        let mut anchor = start_node;
        loop {
          let next_opt = match d {
            | Dir::Forward => self.lists[l].get_next(anchor)?,
            | Dir::Backward => self.lists[l].get_previous(anchor)?,
          };
          match next_opt {
            | Some(next_id) if self.lists[l].get(next_id).copied().is_some_and(|x| x <= bound) => {
              anchor = next_id;
            },
            | _ => break,
          }
        }
        let peek = match d {
          | Dir::Forward => self.lists[l].get_next(anchor)?,
          | Dir::Backward => self.lists[l].get_previous(anchor)?,
        };
        let expected_hit = peek.and_then(|id| self.lists[l].get(id).copied()) == Some(c);

        let mut inserted = false;
        let returned = match (d, bound == -1) {
          | (Dir::Forward, true) => self.lists[l].get_next_or_else_insert(
            start_node,
            |x| *x == c,
            || {
              inserted = true;
              v
            },
          )?,
          | (Dir::Backward, true) => self.lists[l].get_previous_or_else_insert(
            start_node,
            |x| *x == c,
            || {
              inserted = true;
              v
            },
          )?,
          | (Dir::Forward, false) => self.lists[l].find_next_or_else_insert(
            start_node,
            |x| *x <= bound,
            |x| *x == c,
            || {
              inserted = true;
              v
            },
          )?,
          | (Dir::Backward, false) => self.lists[l].find_previous_or_else_insert(
            start_node,
            |x| *x <= bound,
            |x| *x == c,
            || {
              inserted = true;
              v
            },
          )?,
        };

        if expected_hit {
          if inserted || Some(returned) != peek {
            self.result_ok = false;
          }
        } else {
          if !inserted {
            self.result_ok = false;
          }
          self.record_new_node(l, returned);
          let neighbour_after = match d {
            | Dir::Forward => self.lists[l].get_next(anchor)?,
            | Dir::Backward => self.lists[l].get_previous(anchor)?,
          };
          if neighbour_after != Some(returned) || self.lists[l].get(returned) != Some(&v) {
            self.result_ok = false;
          }
        }
        self.verify_links(l);
      },
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for DoubleLinkedListDriver {
  type State = DoubleLinkedListState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn double_linked_list_matches_quint_spec() {
  run_mbt(
    "double_linked_list_matches_quint_spec",
    PROBE_SPEC,
    Some("fixed"),
    "0x12345",
    50,
    20,
    DoubleLinkedListDriver::default(),
  );
  let probe_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_entry(
      Path::new(env!("CARGO_MANIFEST_DIR")),
      "double_linked_list_test_impl/fixed__foreignHandleProbe",
      DoubleLinkedListDriver::default(),
    )
  } else {
    run_test(DoubleLinkedListDriver::default(), foreign_handle_trace("fixed"))
  };
  probe_result.expect("a foreign handle names no node");
}

fn foreign_handle_trace(main: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("double_linked_list_foreign_handle_{main}"),
    gen_config: RunConfig {
      spec: PROBE_SPEC.into(),
      main: Some(main.into()),
      init: None,
      step: Some("foreignHandleProbe".into()),
      max_samples: Some(1),
      max_steps: Some(3),
      seed: "0x29".into(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_a_foreign_handle_lookup() {
  assert_all_rejected([rejected_as_named(
    "foreign handle aliases the first local node",
    DoubleLinkedListDriver::default(),
    Some("lookupNode"),
    |model, rust| !model.result_ok && rust.result_ok && model.ghost == rust.ghost && model.issue_count == 2,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_entry(
          Path::new(env!("CARGO_MANIFEST_DIR")),
          "double_linked_list_test_impl/buggy__foreignHandleProbe",
          observed,
        )
      } else {
        run_test(observed, foreign_handle_trace("buggy"))
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn double_linked_list_model_matches_rust() {
  run_mbt("double_linked_list_model_matches_rust", SPEC, None, "0x29", 50, 20, DoubleLinkedListDriver::default());
}

// Negative control: a copy of the model whose `append` puts the new node first
// in the ghost order.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_a_model_whose_append_puts_the_node_first() {
  let entry = ModelEntry::new(
    "double_linked_list",
    "fixed",
    "IgnoreList = false, MaxLen = 5",
    Some(("ghost.get(l).append({ h: made.h, v: v })", "List({ h: made.h, v: v }).concat(ghost.get(l))")),
  );
  assert_all_rejected([rejected_as_named(
    "double_linked_list_append_first",
    DoubleLinkedListDriver::default(),
    Some("appendValue"),
    |model, rust| {
      [0, 1].into_iter().any(|list| {
        let order = &rust.ghost[&list];
        order.len() > 1
          && model.ghost[&(1 - list)] == rust.ghost[&(1 - list)]
          && model.ghost[&list].split_first() == order.split_last()
      })
    },
    |observed| replay_mbt("double_linked_list_append_first", entry.spec(), Some("fixed"), "0x29", 50, 20, observed),
  )]);
}
