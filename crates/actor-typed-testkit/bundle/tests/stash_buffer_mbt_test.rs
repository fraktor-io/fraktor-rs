// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `stash_buffer_contract.qnt` on the real `StashBuffer`.

// Replays the runs of crates/actor-typed/kernel/specs/interface/stash_buffer_contract.qnt in
// a typed ActorSystem (#1200). The fixtures come from
// scripts/quint_fixtures/stash_buffer.py.

use std::sync::{Arc, Mutex};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  stash::{StashBuffer, StashOverflowError},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

const CAPACITY: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  buffer: Vec<u32>,
  delivered: Vec<u32>,
  overflows: u32,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  requested: usize,
  reactions: Vec<String>,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  buffer: Observed,
}

// What the behavior and the replay share: the ids handed out, the overflows,
// the delivered ids, and the plan of the call in progress.
#[derive(Default)]
struct Script {
  next_id: u32,
  overflows: u32,
  delivered: Vec<u32>,
  plan: Vec<String>,
  taken: usize,
}

struct Replay {
  buffer: StashBuffer<u32>,
  script: Arc<Mutex<Script>>,
}

fn stash(buffer: &StashBuffer<u32>, script: &Mutex<Script>) {
  let id = {
    let mut script = script.lock().expect("script");
    script.next_id += 1;
    script.next_id
  };
  let result: Result<(), StashOverflowError> = buffer.try_stash(id);
  if result.is_err() {
    script.lock().expect("script").overflows += 1;
  }
}

// Handles each taken id as the plan of the call says, and stays as it is.
fn reacting(buffer: StashBuffer<u32>, script: Arc<Mutex<Script>>) -> Behavior<u32> {
  Behaviors::receive(move |_: &mut dyn ActorContext<u32>, id: u32| {
    let reaction = {
      let mut script = script.lock().expect("script");
      script.delivered.push(id);
      let reaction = script.plan.get(script.taken).cloned().unwrap_or_else(|| "none".to_owned());
      script.taken += 1;
      reaction
    };
    match reaction.as_str() {
      | "none" => {},
      | "stash" => stash(&buffer, &script),
      | "stashTwice" => {
        stash(&buffer, &script);
        stash(&buffer, &script);
      },
      | "clear" => buffer.clear(),
      | "clearThenStash" => {
        buffer.clear();
        stash(&buffer, &script);
      },
      | other => panic!("unmapped reaction {other}"),
    }
    Behaviors::same()
  })
}

impl Replay {
  fn new() -> Self {
    Self { buffer: StashBuffer::new(CAPACITY), script: Arc::new(Mutex::new(Script::default())) }
  }

  fn step(&self, context: &mut dyn ActorContext<u32>, row: &Row) {
    match row.action.as_str() {
      | "init" => {},
      | "stash" => stash(&self.buffer, &self.script),
      | "clear" => self.buffer.clear(),
      | call if call.starts_with("call(") => {
        {
          let mut script = self.script.lock().expect("script");
          script.plan = row.reactions.clone();
          script.taken = 0;
        }
        let behavior = reacting(self.buffer.clone(), self.script.clone());
        if row.requested == 0 {
          self.buffer.unstash_all(context, behavior);
        } else {
          self.buffer.unstash(context, behavior, row.requested, |id| id);
        }
      },
      | other => panic!("unmapped Quint action {other}"),
    }
  }

  fn observe(&self) -> Observed {
    let mut buffer = Vec::new();
    self.buffer.for_each(|id| buffer.push(*id));
    let script = self.script.lock().expect("script");
    Observed { buffer, delivered: script.delivered.clone(), overflows: script.overflows }
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay_rows(context: &mut dyn ActorContext<u32>, rows: &[Row]) -> Result<(), Box<Diverged>> {
  let replay = Replay::new();
  for row in rows {
    replay.step(context, row);
    let buffer = replay.observe();
    if buffer != row.state {
      return Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), buffer }));
    }
  }
  Ok(())
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Diverged>> {
  let mut kit = ActorTestKit::new("StashBufferMbt");
  let result = kit.create_test_probe::<Result<(), Box<Diverged>>>();
  let reply = result.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive(move |context, _: u32| {
    reply.tell(replay_rows(context, &rows));
    Behaviors::same()
  }));
  actor.tell(0);
  let observed = result.receive_message();
  kit.shutdown_test_kit();
  observed
}

#[test]
fn stash_buffer_replays_the_selected_runs() {
  let runs = runs(include_str!("stash_buffer_traces.json"));
  assert_eq!(runs.len(), 7, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

fn replay_contract(witness: &str) {
  let rows = runs(include_str!("stash_buffer_traces.json"))
    .into_iter()
    .find(|(name, _)| name == witness)
    .unwrap_or_else(|| panic!("missing Quint run {witness}"))
    .1;
  if let Err(diverged) = replay(rows) {
    panic!("{witness}: {diverged:?}");
  }
}

#[test]
fn stash_buffer_replays_fifo() {
  replay_contract("processInOrderTest");
}

#[test]
fn stash_buffer_replays_overflow_and_preservation() {
  replay_contract("enforceCapacityTest");
}

// The broken buffer of this fixture takes, in the same call, the message the
// behavior stashed during the call. The real buffer leaves it for the next
// call, so the replay must part at the call.
#[test]
fn stash_buffer_rejects_a_call_that_takes_what_it_stashed() {
  for (run, rows) in runs(include_str!("stash_buffer_takes_what_it_stashed_traces.json")) {
    match replay(rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, buffer })
        if step.starts_with("call(")
          && model.delivered == [1, 2, 3]
          && buffer.delivered == [1, 2]
          && buffer.buffer == [3] => {},
      | Ok(()) => panic!("{run}: the buffer follows the call that takes what it stashed"),
      | Err(diverged) => panic!("{run}: the replay must part where the call takes the stashed message: {diverged:?}"),
    }
  }
}

// The broken buffer of this fixture keeps taking the messages a clear during
// the call removed. The real buffer stops at the clear, so the replay must
// part at the call, where the model delivers a cleared message.
#[test]
fn stash_buffer_rejects_a_clear_that_misses_the_call() {
  let runs = runs(include_str!("stash_buffer_clear_misses_the_call_traces.json"));
  assert_eq!(runs.len(), 2, "both runs with a clear during a call are replayed");
  for (run, rows) in runs {
    // What the model delivers when the clear misses the call, and what the
    // real buffer delivers and keeps instead.
    let (model_delivered, delivered, kept): (&[u32], &[u32], &[u32]) = match run.as_str() {
      | "clearWhileUnstashingTest" => (&[1, 2, 3], &[1, 2], &[]),
      | "stashAfterClearInCallTest" => (&[1, 2], &[1, 3], &[]),
      | other => panic!("unexpected run {other}"),
    };
    match replay(rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, buffer })
        if step.starts_with("call(")
          && model.delivered == model_delivered
          && buffer.delivered == delivered
          && buffer.buffer == kept => {},
      | Ok(()) => panic!("{run}: the buffer follows the clear that misses the call"),
      | Err(diverged) => panic!("{run}: the replay must part where the model takes a cleared message: {diverged:?}"),
    }
  }
}

// The broken buffer of this fixture drops a message that does not fit
// without counting the overflow. The real buffer rejects it, so the replay
// must part at the stash into the full buffer.
#[test]
fn stash_buffer_rejects_a_buffer_that_drops_the_overflow() {
  let runs = runs(include_str!("stash_buffer_drops_the_overflow_traces.json"));
  assert_eq!(runs.len(), 1, "the run that overflows the buffer is replayed");
  for (run, rows) in runs {
    match replay(rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, buffer })
        if step == "stash" && model.overflows == 0 && buffer.overflows == 1 && buffer.buffer == [1, 2, 3] => {},
      | Ok(()) => panic!("{run}: the buffer follows the stash that drops the overflow"),
      | Err(diverged) => panic!("{run}: the replay must part where the model drops the overflow: {diverged:?}"),
    }
  }
}

#[test]
fn stash_buffer_rejects_a_buffer_that_replaces_the_oldest_on_overflow() {
  let runs = runs(include_str!("stash_buffer_replaces_the_oldest_on_overflow_traces.json"));
  assert_eq!(runs.len(), 1, "the run that overflows the buffer is replayed");
  for (run, rows) in runs {
    match replay(rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, buffer })
        if step == "stash"
          && model.overflows == 1
          && buffer.overflows == 1
          && model.buffer == [2, 3, 4]
          && buffer.buffer == [1, 2, 3] => {},
      | Ok(()) => panic!("{run}: the buffer follows the stash that replaces the oldest on overflow"),
      | Err(diverged) => panic!("{run}: the replay must part at the rejected insertion: {diverged:?}"),
    }
  }
}

// The broken buffer of this fixture takes a message in a call without
// handing it to the behavior. The real buffer delivers it, so the replay must
// part at the call.
#[test]
fn stash_buffer_rejects_a_call_that_loses_what_it_takes() {
  let runs = runs(include_str!("stash_buffer_loses_what_it_takes_traces.json"));
  assert_eq!(runs.len(), 1, "the run with a partial unstash is replayed");
  for (run, rows) in runs {
    match replay(rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, buffer })
        if step.starts_with("call(") && model.delivered.is_empty() && buffer.delivered == [1] => {},
      | Ok(()) => panic!("{run}: the buffer follows the call that loses what it takes"),
      | Err(diverged) => panic!("{run}: the replay must part where the model loses the taken message: {diverged:?}"),
    }
  }
}

// The broken buffer of this fixture takes the head of the buffer but hands
// the next message to the behavior. The real buffer delivers the head, so the
// replay must part at the call.
#[test]
fn stash_buffer_rejects_a_call_that_delivers_the_next() {
  let runs = runs(include_str!("stash_buffer_delivers_the_next_traces.json"));
  assert_eq!(runs.len(), 1, "the run with a partial unstash is replayed");
  for (run, rows) in runs {
    match replay(rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step, model, buffer })
        if step.starts_with("call(") && model.delivered == [2] && buffer.delivered == [1] => {},
      | Ok(()) => panic!("{run}: the buffer follows the call that delivers the next message"),
      | Err(diverged) => panic!("{run}: the replay must part where the model delivers the next message: {diverged:?}"),
    }
  }
}
