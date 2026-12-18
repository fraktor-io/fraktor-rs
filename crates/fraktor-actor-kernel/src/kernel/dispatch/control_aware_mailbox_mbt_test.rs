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

// Replays the runs of `crates/fraktor-actor/specs/control_aware_mailbox.qnt`
// (#1547) from the fixture `crates/fraktor-actor/tests/control_aware_mailbox_traces.json`
// (written by scripts/quint_run_fixtures.py) on the kernel's control-aware message
// queues: `BoundedControlAwareQueue` with the spec's capacity for `init`, and
// `ControlAwareQueue` for `initUnbounded`.
//
// The messages carry the spec's numbers, given in the order they are sent, and
// whether they are control messages. The queues are driven directly, as the
// envelope is the kernel's own type. The steps:
// - `enqueueControl`, `enqueueNormal`: the next message goes to the queue; a
//   bounded queue that is full refuses it, which the mailbox above the queue
//   sends to the dead letters (`lastOverflowed`).
// - `dequeue`: the queue hands out its next message, or none.
//
// After each step the replay compares the message `dequeue` handed out, whether
// the last enqueue was refused, and how many messages the queue holds.
//
// The negative control replays runs of four mutants of the spec, each changing
// the queue's actions the way one of the spec's bug actions does: a normal
// message leaves while a control message waits, a bounded queue takes a control
// message past its capacity, control messages leave newest first, and a control
// message goes in with the number of the message refused just before it. The
// queue must reject each at a step it compares.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use serde::Deserialize;

use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::dispatch::{
  message_queue::BoundedControlAwareQueue, message_queue::MessageQueue, ControlAwareQueue,
};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_kernel_domain::actor::Address;

/// The capacity of the spec's bounded queue (`CAP`).
const CAPACITY: usize = 3;

/// A message with the spec's number and kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Item {
  id: i64,
  control: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Kind {
  tag: String,
}

/// `NoMsg`, or `Got` with the message's number and kind.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Dequeued {
  tag: String,
  id: Option<i64>,
  kind: Option<Kind>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  bounded: bool,
  queues: usize,
  last_dequeued: Dequeued,
  last_overflowed: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  dequeued: Option<Item>,
  overflowed: bool,
  queued: usize,
}

impl Row {
  fn expected(&self) -> Observed {
    let dequeued = (self.last_dequeued.tag == "Got").then(|| Item {
      id: self.last_dequeued.id.expect("a dequeued message has a number"),
      control: self.last_dequeued.kind.as_ref().is_some_and(|kind| kind.tag == "Control"),
    });
    Observed { dequeued, overflowed: self.last_overflowed, queued: self.queues }
  }
}

struct World {
  /// The receiver and the sender of every envelope; the queue reads neither.
  actor: ActorRef,
  queue: Box<dyn MessageQueue>,
  next_id: i64,
  dequeued: Option<Item>,
  overflowed: bool,
}

impl World {
  fn new(bounded: bool) -> Self {
    let root = RootActorPath::new(Address::new("fraktor", "control-aware-mailbox-mbt"));
    let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
    let is_control = |message: &Message| message.downcast_ref::<Item>().is_some_and(|item| item.control);
    let queue: Box<dyn MessageQueue> = if bounded {
      Box::new(BoundedControlAwareQueue::new(CAPACITY, is_control, &SpinLockFactory))
    } else {
      Box::new(ControlAwareQueue::new(is_control, &SpinLockFactory))
    };
    Self { actor, queue, next_id: 1, dequeued: None, overflowed: false }
  }

  fn enqueue(&mut self, control: bool) {
    let item = Item { id: self.next_id, control };
    self.next_id += 1;
    let envelope = Envelope::new(self.actor.clone(), Message::new(item), self.actor.clone());
    self.overflowed = self.queue.enqueue(envelope).is_err();
    self.dequeued = None;
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" | "initUnbounded" => {},
      | "enqueueControl" => self.enqueue(true),
      | "enqueueNormal" => self.enqueue(false),
      | "dequeue" => {
        self.overflowed = false;
        self.dequeued =
          self.queue.dequeue().map(|envelope| *envelope.message().downcast_ref::<Item>().expect("an item"));
      },
      | other => panic!("unexpected step `{other}`"),
    }
  }

  fn observe(&self) -> Observed {
    Observed { dequeued: self.dequeued, overflowed: self.overflowed, queued: self.queue.number_of_messages() }
  }
}

/// The first step at which the queue differs from the run: its index, its
/// action, what the run expects, and what the queue shows.
type Departure = Box<(usize, String, Observed, Observed)>;

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let mut world = World::new(rows.first().expect("a run has steps").bounded);
  for (index, row) in rows.iter().enumerate() {
    world.apply(&row.action);
    let observed = world.observe();
    if observed != row.expected() {
      return Err(Box::new((index, row.action.clone(), row.expected(), observed)));
    }
  }
  Ok(())
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  priority_and_fifo_test: Option<Vec<Row>>,
  control_fifo_test: Option<Vec<Row>>,
  bounded_overflow_to_dead_letters_test: Option<Vec<Row>>,
  unbounded_accepts_past_cap_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the control aware mailbox traces");
  [
    ("priorityAndFifoTest", runs.priority_and_fifo_test),
    ("controlFifoTest", runs.control_fifo_test),
    ("boundedOverflowToDeadLettersTest", runs.bounded_overflow_to_dead_letters_test),
    ("unboundedAcceptsPastCapTest", runs.unbounded_accepts_past_cap_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn control_aware_mailbox_replays_the_runs() {
  let runs = runs(include_str!("../../../../fraktor-actor/tests/control_aware_mailbox_traces.json"));
  assert_eq!(runs.len(), 4, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn control_aware_mailbox_rejects_each_mutant() {
  let original = runs(include_str!("../../../../fraktor-actor/tests/control_aware_mailbox_traces.json"));
  let mutants = [
    (
      include_str!("../../../../fraktor-actor/tests/control_aware_mailbox_normal_before_control_traces.json"),
      &[("priorityAndFifoTest", 4), ("controlFifoTest", 4)][..],
    ),
    (
      include_str!("../../../../fraktor-actor/tests/control_aware_mailbox_control_exceeds_capacity_traces.json"),
      &[("boundedOverflowToDeadLettersTest", 4)],
    ),
    (
      include_str!("../../../../fraktor-actor/tests/control_aware_mailbox_control_lifo_traces.json"),
      &[("controlFifoTest", 4)],
    ),
    (
      include_str!("../../../../fraktor-actor/tests/control_aware_mailbox_control_reuses_rejected_id_traces.json"),
      &[("boundedOverflowToDeadLettersTest", 7)],
    ),
  ];
  for (json, divergences) in mutants {
    let mutated = runs(json);
    assert_eq!(mutated.len(), divergences.len());
    for ((run, rows), &(name, index)) in mutated.into_iter().zip(divergences) {
      assert_eq!(run, name);
      let (_, correct) = original.iter().find(|(name, _)| *name == run).expect("the unmutated run");
      let departure = replay(&rows).expect_err("the queue follows the mutant");
      assert_eq!(
        *departure,
        (index, rows[index].action.clone(), rows[index].expected(), correct[index].expected()),
        "first divergence for {run}",
      );
    }
  }
}
