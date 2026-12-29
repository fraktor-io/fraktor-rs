// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `crates/actor/kernel/specs/interface/message_buffer_contract.qnt` against the kernel
//! `MessageBuffer` and `MessageBufferMap` and compares every observable after
//! each step. All runs but the last follow Pekko v2.0.0's
//! `MessageBufferSpec.scala:28-177`.

mod support {
  mod no_catch_host;
}

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::collections::message_buffer::{MessageBuffer, MessageBufferMap};
use serde::Deserialize;

const ID_COUNT: u8 = 4;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Entry {
  message: u8,
  sender: u8,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Listed {
  id: u8,
  entries: Vec<Entry>,
}

#[derive(Debug)]
enum Operation {
  Append(u8, u8),
  DropHead,
  FilterNotMessages(u8, u8),
  FilterNotSender(u8),
  Add(u8),
  AppendTo(u8, u8, u8),
  Remove(u8),
}

impl Operation {
  fn parse(action: &str) -> Self {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| {
      (name, args.strip_suffix(')').expect("closing parenthesis in Quint action"))
    });
    let n: Vec<u8> = args.split(", ").filter(|arg| !arg.is_empty()).map(|arg| arg.parse().unwrap()).collect();
    match (name, n.as_slice()) {
      | ("appendEntry", [message, sender]) => Self::Append(*message, *sender),
      | ("dropHead", []) => Self::DropHead,
      | ("filterNotMessages", [a, b]) => Self::FilterNotMessages(*a, *b),
      | ("filterNotMessage", [message]) => Self::FilterNotMessages(*message, *message),
      | ("filterNotSender", [sender]) => Self::FilterNotSender(*sender),
      | ("add", [id]) => Self::Add(*id),
      | ("appendTo", [id, message, sender]) => Self::AppendTo(*id, *message, *sender),
      | ("remove", [id]) => Self::Remove(*id),
      | _ => panic!("unknown Quint action {action}"),
    }
  }
}

struct Runtime {
  buffer: MessageBuffer<u8, u8>,
  map: MessageBufferMap<u8, u8, u8>,
}

impl Runtime {
  fn new() -> Self {
    Self { buffer: MessageBuffer::empty(), map: MessageBufferMap::new() }
  }

  fn apply(&mut self, operation: Operation) {
    match operation {
      | Operation::Append(message, sender) => {
        self.buffer.append(message, sender);
      },
      | Operation::DropHead => self.buffer.drop_head(),
      | Operation::FilterNotMessages(a, b) => self.buffer.filter_not(|message, _| *message == a || *message == b),
      | Operation::FilterNotSender(s) => self.buffer.filter_not(|_, sender| *sender == s),
      | Operation::Add(id) => self.map.add(id),
      | Operation::AppendTo(id, message, sender) => self.map.append(id, message, sender),
      | Operation::Remove(id) => self.map.remove(&id),
    }
  }

  fn observe(&self) -> Observation {
    let mut buffer = Vec::new();
    self.buffer.for_each(|message, sender| buffer.push((*message, *sender)));
    let mut visited = Vec::new();
    self.map.for_each(|id, message, sender| visited.push((*id, *message, *sender)));
    Observation {
      buffer,
      buffer_size: self.buffer.size(),
      buffer_is_empty: self.buffer.is_empty(),
      head: self.buffer.head().map(|(message, sender)| (*message, *sender)),
      visited,
      map_size: self.map.size(),
      map_is_empty: self.map.is_empty(),
      total_size: self.map.total_size(),
      contains: (0..ID_COUNT).filter(|id| self.map.contains(id)).collect(),
      by_id: (0..ID_COUNT)
        .filter_map(|id| {
          self.map.get(&id).map(|held| {
            let mut entries = Vec::new();
            held.for_each(|message, sender| entries.push((*message, *sender)));
            (id, entries)
          })
        })
        .collect(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
  buffer: Vec<(u8, u8)>,
  buffer_size: usize,
  buffer_is_empty: bool,
  head: Option<(u8, u8)>,
  visited: Vec<(u8, u8, u8)>,
  map_size: usize,
  map_is_empty: bool,
  total_size: usize,
  contains: Vec<u8>,
  by_id: BTreeMap<u8, Vec<(u8, u8)>>,
}

impl Observation {
  fn expected(buffer: &[Entry], buffers: &[Listed]) -> Self {
    let pairs = |entries: &[Entry]| entries.iter().map(|entry| (entry.message, entry.sender)).collect::<Vec<_>>();
    let by_id: BTreeMap<u8, Vec<(u8, u8)>> = buffers.iter().map(|listed| (listed.id, pairs(&listed.entries))).collect();
    Self {
      buffer: pairs(buffer),
      buffer_size: buffer.len(),
      buffer_is_empty: buffer.is_empty(),
      head: buffer.first().map(|entry| (entry.message, entry.sender)),
      visited: buffers
        .iter()
        .flat_map(|listed| listed.entries.iter().map(|entry| (listed.id, entry.message, entry.sender)))
        .collect(),
      map_size: buffers.len(),
      map_is_empty: buffers.is_empty(),
      total_size: buffers.iter().map(|listed| listed.entries.len()).sum(),
      contains: buffers.iter().map(|listed| listed.id).collect(),
      by_id,
    }
  }

  fn first_difference(&self, other: &Self) -> &'static str {
    [
      ("buffer", self.buffer != other.buffer),
      ("buffer_size", self.buffer_size != other.buffer_size),
      ("buffer_is_empty", self.buffer_is_empty != other.buffer_is_empty),
      ("head", self.head != other.head),
      ("visited", self.visited != other.visited),
      ("map_size", self.map_size != other.map_size),
      ("map_is_empty", self.map_is_empty != other.map_is_empty),
      ("total_size", self.total_size != other.total_size),
      ("contains", self.contains != other.contains),
      ("by_id", self.by_id != other.by_id),
    ]
    .into_iter()
    .find_map(|(field, differs)| differs.then_some(field))
    .expect("observations differ in some field")
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  buffer: Vec<Entry>,
  buffers: Vec<Listed>,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  field: &'static str,
  expected: Observation,
  actual: Observation,
}

fn replay(steps: Vec<Step>) -> Option<Divergence> {
  assert_eq!(steps.first().map(|step| step.action.as_str()), Some("init"), "a Quint run starts with init");
  let mut runtime = Runtime::new();
  for (step, Step { action, buffer, buffers }) in steps.into_iter().enumerate() {
    if step > 0 {
      runtime.apply(Operation::parse(&action));
    }
    let expected = Observation::expected(&buffer, &buffers);
    let actual = runtime.observe();
    if actual != expected {
      let field = expected.first_difference(&actual);
      return Some(Divergence { step, action, field, expected, actual });
    }
  }
  None
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Runs {
  append_and_drop_test: Option<Vec<Step>>,
  order_test: Option<Vec<Step>>,
  filter_not_first_and_last_test: Option<Vec<Step>>,
  filter_not_single_entry_test: Option<Vec<Step>>,
  filter_not_several_test: Option<Vec<Step>>,
  map_contains_add_append_remove_test: Option<Vec<Step>>,
  map_multiple_buffers_test: Option<Vec<Step>>,
  sender_and_map_edges_test: Option<Vec<Step>>,
}

fn runs(fixture: &str) -> BTreeMap<&'static str, Vec<Step>> {
  let runs: Runs = itf::from_str(fixture).expect("decode the Quint runs");
  [
    ("appendAndDropTest", runs.append_and_drop_test),
    ("orderTest", runs.order_test),
    ("filterNotFirstAndLastTest", runs.filter_not_first_and_last_test),
    ("filterNotSingleEntryTest", runs.filter_not_single_entry_test),
    ("filterNotSeveralTest", runs.filter_not_several_test),
    ("mapContainsAddAppendRemoveTest", runs.map_contains_add_append_remove_test),
    ("mapMultipleBuffersTest", runs.map_multiple_buffers_test),
    ("senderAndMapEdgesTest", runs.sender_and_map_edges_test),
  ]
  .into_iter()
  .filter_map(|(name, steps)| steps.map(|steps| (name, steps)))
  .collect()
}

#[test]
fn message_buffer_replays_the_quint_runs() {
  let runs = runs(include_str!("message_buffer_traces.json"));
  assert_eq!(runs.len(), 8, "all eight Quint runs must be replayed");
  for (run, steps) in runs {
    assert_eq!(replay(steps), None, "{run}");
  }
}

#[test]
fn message_buffer_replay_rejects_each_broken_mode() {
  let cases = [
    (include_str!("message_buffer_drops_tail_traces.json"), "appendAndDropTest", 3, "dropHead", "buffer"),
    (
      include_str!("message_buffer_filter_reads_sender_traces.json"),
      "senderAndMapEdgesTest",
      5,
      "filterNotMessage(2)",
      "buffer",
    ),
    (include_str!("message_buffer_add_clears_buffer_traces.json"), "senderAndMapEdgesTest", 7, "add(2)", "visited"),
    (
      include_str!("message_buffer_append_needs_buffer_traces.json"),
      "mapMultipleBuffersTest",
      1,
      "appendTo(1, 1, 1)",
      "visited",
    ),
    (
      include_str!("message_buffer_remove_keeps_id_traces.json"),
      "mapContainsAddAppendRemoveTest",
      3,
      "remove(1)",
      "map_size",
    ),
  ];
  for (fixture, run, step, action, field) in cases {
    let mut runs = runs(fixture);
    let steps = runs.remove(run).unwrap_or_else(|| panic!("missing broken run {run}"));
    assert!(runs.is_empty(), "{run}: unexpected extra runs");
    let divergence = replay(steps).unwrap_or_else(|| panic!("{run}: the buffers accepted the broken run"));
    assert_eq!(
      (divergence.step, divergence.action.as_str(), divergence.field),
      (step, action, field),
      "{run}: {divergence:?}"
    );
  }
}
