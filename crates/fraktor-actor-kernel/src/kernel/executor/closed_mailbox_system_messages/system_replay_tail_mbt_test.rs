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

//! Replays runs of `specs/system_replay_tail.qnt` on the executor (#884).
//!
//! The traces come from `tests/system_replay_tail_traces.json`, written by
//! `scripts/quint_run_fixtures.py`. `setAside` pushes onto the cell's system
//! stash by hand: no send stashes a `Terminate`, so nothing else reaches a
//! replay that terminates with messages left.

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};

use serde::Deserialize;

use super::{executor_with_reports, Reports, Sink};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::{
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    Props,
  },
  dispatch::SystemMessage,
  event::EventStreamBus,
  executor::Executor,
  message::Message,
};

#[derive(Deserialize)]
struct Step {
  action: String,
  s: ModelState,
}

#[derive(Deserialize)]
struct ModelState {
  observed: Observation,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  letters: Vec<Letter>,
  terminated: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Letter {
  kind: Kind,
  suppressed: bool,
  via_dead_letters: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Kind {
  Terminate,
  Resume,
  Suspend,
  #[serde(skip_deserializing)]
  Other(String),
}

// Written by scripts/quint_run_fixtures.py.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  replay_tail_test: Vec<Step>,
  suppressed_tail_test: Vec<Step>,
  nested_resume_keeps_the_stash_test: Vec<Step>,
  stash_dropped_test: Vec<Step>,
  dropped_tail_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("../../../../../fraktor-actor/tests/system_replay_tail_traces.json"))
    .expect("decode the system replay tail traces")
}

struct World {
  executor: Executor,
  _bus: EventStreamBus,
  reports: Reports,
  actor: ActorRef,
}

impl World {
  fn new() -> Self {
    let (executor, bus, reports) = executor_with_reports();
    let actor = executor.try_spawn_user(Props::new(|| Sink), None).expect("spawn the actor");
    executor.run_until_idle();
    Self { executor, _bus: bus, reports, actor }
  }

  fn send(&self, message: SystemMessage) {
    self.executor.send_system(&self.actor, message);
    self.executor.run_until_idle();
  }

  fn set_aside(&self, message: SystemMessage) {
    self
      .executor
      .mailbox_of(&self.actor)
      .and_then(|mailbox| mailbox.with_cell_mut(|cell| cell.push_system_stash(message)))
      .expect("the actor is alive");
  }

  fn apply(&self, action: &str) {
    match action {
      | "init" | "initDropTail" => {},
      | "suspend" => self.send(SystemMessage::Suspend),
      | "setAside(Terminate)" => self.set_aside(SystemMessage::Terminate),
      | "setAside(Resume)" => self.set_aside(SystemMessage::Resume { cause: None }),
      | "setAside(Suspend)" => self.set_aside(SystemMessage::Suspend),
      | "resume" => self.send(SystemMessage::Resume { cause: None }),
      | "stop" => self.send(SystemMessage::Terminate),
      | other => panic!("the replay does not know the action {other}"),
    }
  }

  fn observe(&self) -> Observation {
    let dead_letters = self.executor.dead_letters();
    let letter = |message: &Message, suppressed: bool, sender: &ActorRef, recipient: &ActorRef| Letter {
      kind: match message.downcast_ref::<SystemMessage>() {
        | Some(SystemMessage::Terminate) => Kind::Terminate,
        | Some(SystemMessage::Resume { .. }) => Kind::Resume,
        | Some(SystemMessage::Suspend) => Kind::Suspend,
        | _ => Kind::Other(format!("{message:?}")),
      },
      suppressed,
      via_dead_letters: sender == &dead_letters && recipient == &dead_letters,
    };
    let letters = self
      .reports
      .lock()
      .unwrap()
      .iter()
      .map(|report| {
        if let Some(dead) = report.downcast_ref::<DeadLetter>() {
          letter(dead.message(), false, dead.sender(), dead.recipient())
        } else if let Some(dead) = report.downcast_ref::<SuppressedDeadLetter>() {
          letter(dead.message(), true, dead.sender(), dead.recipient())
        } else {
          Letter { kind: Kind::Other(format!("{report:?}")), suppressed: false, via_dead_letters: false }
        }
      })
      .collect();
    Observation { letters, terminated: !self.executor.has_entry(&self.actor) }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  action: String,
  model: Observation,
  executor: Observation,
}

fn first_difference(trace: &[Step]) -> Option<Difference> {
  let world = World::new();
  for step in trace {
    world.apply(&step.action);
    let actual = world.observe();
    if actual != step.s.observed {
      return Some(Difference { action: step.action.clone(), model: step.s.observed.clone(), executor: actual });
    }
  }
  None
}

#[test]
fn replay_tail_matches_quint() {
  let traces = traces();
  for (run, trace) in [
    ("replayTailTest", &traces.replay_tail_test),
    ("suppressedTailTest", &traces.suppressed_tail_test),
    ("nestedResumeKeepsTheStashTest", &traces.nested_resume_keeps_the_stash_test),
    ("stashDroppedTest", &traces.stash_dropped_test),
  ] {
    assert_eq!(first_difference(trace), None, "{run}");
  }
}

#[test]
fn replay_rejects_the_dropped_tail_at_resume() {
  let tail = |kind| Letter { kind, suppressed: false, via_dead_letters: true };
  assert_eq!(
    first_difference(&traces().dropped_tail_test),
    Some(Difference {
      action: "resume".to_string(),
      model: Observation { letters: Vec::new(), terminated: true },
      executor: Observation { letters: alloc::vec![tail(Kind::Resume)], terminated: true },
    })
  );
}
