// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Real-path MBT replay of `crates/fraktor-actor/specs/priority_mailbox.qnt`
//! (#119) against `PriorityQueue`, `BoundedPriorityQueue`, and
//! `BoundedBlockingQueue<_, PriorityBackingQueue<_>>`, plus mutant negative
//! controls.

use std::cmp::Ordering;
use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarQueueConditionFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::collections::bounded_blocking_queue::{
  BoundedBlockingQueue, PriorityBackingQueue, Tagged,
};
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::BoundedPriorityQueue, message_queue::MessageQueue, MessagePriority, PriorityQueue,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::{ConditionTicket, QueueCondition};
use serde::Deserialize;

const CAP: usize = 3;
const IN_QUEUE: i32 = 1;
const DEQUEUED: i32 = 2;
const DRAINED_TO: i32 = 3;
const DEAD_LETTER: i32 = 4;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Entry {
  id: i32,
  prio: i32,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct SlotMap {
  s1: i32,
  s2: i32,
  s3: i32,
  s4: i32,
  s5: i32,
}

impl SlotMap {
  fn as_array(self) -> [i32; 5] {
    [self.s1, self.s2, self.s3, self.s4, self.s5]
  }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  bounded: bool,
  stable: bool,
  closed: bool,
  loc: SlotMap,
  prios: SlotMap,
  out_pos: SlotMap,
  last_drain_moved: usize,
  last_drain_woke_putters: bool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  unbounded_priority_order_test: Vec<Step>,
  bounded_priority_order_test: Vec<Step>,
  unbounded_stable_priority_order_test: Vec<Step>,
  bounded_stable_priority_order_test: Vec<Step>,
  bounded_priority_drain_to_test: Vec<Step>,
  priority_clean_up_order_test: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  bounded: bool,
  stable: bool,
  closed: bool,
  queued_len: usize,
  dequeued: Vec<Entry>,
  drained_to: Vec<Entry>,
  dead_letters: Vec<Entry>,
  last_drain_moved: usize,
  last_drain_woke_putters: bool,
}

fn collect_bucket(loc: SlotMap, prios: SlotMap, out_pos: SlotMap, target: i32) -> Vec<Entry> {
  let locs = loc.as_array();
  let ps = prios.as_array();
  let pos = out_pos.as_array();
  let mut items: Vec<(i32, Entry)> = (0..5)
    .filter(|&i| locs[i] == target)
    .map(|i| (pos[i], Entry { id: i32::try_from(i + 1).expect("slot id"), prio: ps[i] }))
    .collect();
  items.sort_by_key(|(order, _)| *order);
  items.into_iter().map(|(_, entry)| entry).collect()
}

impl Observed {
  fn from_step(step: &Step) -> Self {
    Self {
      bounded: step.bounded,
      stable: step.stable,
      closed: step.closed,
      queued_len: step.loc.as_array().into_iter().filter(|&slot| slot == IN_QUEUE).count(),
      dequeued: collect_bucket(step.loc, step.prios, step.out_pos, DEQUEUED),
      drained_to: collect_bucket(step.loc, step.prios, step.out_pos, DRAINED_TO),
      dead_letters: collect_bucket(step.loc, step.prios, step.out_pos, DEAD_LETTER),
      last_drain_moved: step.last_drain_moved,
      last_drain_woke_putters: step.last_drain_woke_putters,
    }
  }

  fn differing_fields(&self, expected: &Self) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if self.bounded != expected.bounded {
      fields.push("bounded");
    }
    if self.stable != expected.stable {
      fields.push("stable");
    }
    if self.closed != expected.closed {
      fields.push("closed");
    }
    if self.queued_len != expected.queued_len {
      fields.push("queued_len");
    }
    if self.dequeued != expected.dequeued {
      fields.push("dequeued");
    }
    if self.drained_to != expected.drained_to {
      fields.push("drained_to");
    }
    if self.dead_letters != expected.dead_letters {
      fields.push("dead_letters");
    }
    if self.last_drain_moved != expected.last_drain_moved {
      fields.push("last_drain_moved");
    }
    if self.last_drain_woke_putters != expected.last_drain_woke_putters {
      fields.push("last_drain_woke_putters");
    }
    fields
  }
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  states: Box<(Observed, Observed)>,
}

#[derive(Clone, Copy, Debug)]
struct PrioritizedItem {
  id: i32,
  prio: i32,
}

impl PartialEq for PrioritizedItem {
  fn eq(&self, other: &Self) -> bool {
    self.prio == other.prio
  }
}

impl Eq for PrioritizedItem {}

impl PartialOrd for PrioritizedItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for PrioritizedItem {
  fn cmp(&self, other: &Self) -> Ordering {
    self.prio.cmp(&other.prio)
  }
}

struct SignalRecorder {
  signals: Arc<AtomicUsize>,
}

impl QueueCondition for SignalRecorder {
  fn enroll(&self) -> ConditionTicket {
    ConditionTicket::new(0)
  }

  fn await_signal(&self, _ticket: ConditionTicket) {}

  fn await_signal_for(&self, _ticket: ConditionTicket, _timeout: Duration) -> Duration {
    Duration::ZERO
  }

  fn signal(&self) {
    self.signals.fetch_add(1, AtomicOrdering::SeqCst);
  }

  fn signal_all(&self) {
    self.signals.fetch_add(1, AtomicOrdering::SeqCst);
  }
}

fn entry_priority(message: &Message) -> MessagePriority {
  let entry = message.downcast_ref::<Entry>().expect("Entry payload");
  MessagePriority::new(entry.prio)
}

struct EntryReader {
  queue: PriorityQueue,
  last_id: Arc<AtomicI32>,
  last_prio: Arc<AtomicI32>,
}

impl EntryReader {
  fn new() -> Self {
    let last_id = Arc::new(AtomicI32::new(0));
    let last_prio = Arc::new(AtomicI32::new(0));
    let id_slot = last_id.clone();
    let prio_slot = last_prio.clone();
    let queue = PriorityQueue::new(
      move |message: &Message| {
        let entry = *message.downcast_ref::<Entry>().expect("Entry payload");
        id_slot.store(entry.id, AtomicOrdering::SeqCst);
        prio_slot.store(entry.prio, AtomicOrdering::SeqCst);
        MessagePriority::new(entry.prio)
      },
      false,
      &SpinLockFactory,
    );
    Self { queue, last_id, last_prio }
  }

  fn read(&self, envelope: Envelope) -> Entry {
    let classified = self.queue.classify(envelope);
    let id = self.last_id.load(AtomicOrdering::SeqCst);
    let prio = self.last_prio.load(AtomicOrdering::SeqCst);
    assert_eq!(classified.priority().rank(), prio);
    Entry { id, prio }
  }
}

struct Envelopes {
  system: ActorSystem,
  boundary: Arc<ChannelBoundary>,
  recipient: ActorRef,
}

impl Envelopes {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let system = ActorSystem::new("PriorityMailboxMbt", boundary.clone());
    let path = ActorPath::from_string("fraktor://PriorityMailboxMbt/user/missing").expect("a local path");
    let recipient = system.resolve_actor_ref(&path);
    Self { system, boundary, recipient }
  }

  fn envelope(&self, entry: Entry) -> Envelope {
    self.recipient.tell(entry, self.system.dead_letters());
    self.boundary.poll().expect("tell posted the envelope")
  }
}

enum Backend {
  Unbounded(PriorityQueue),
  Bounded(BoundedPriorityQueue),
  Blocking {
    queue: BoundedBlockingQueue<PrioritizedItem, PriorityBackingQueue<Tagged<PrioritizedItem>>>,
    not_full_signals: Arc<AtomicUsize>,
  },
}

struct Driver {
  envelopes: Envelopes,
  reader: EntryReader,
  backend: Backend,
  bounded: bool,
  stable: bool,
  closed: bool,
  next_id: i32,
  dequeued: Vec<Entry>,
  drained_to: Vec<Entry>,
  dead_letters: Vec<Entry>,
  last_drain_moved: usize,
  last_drain_woke_putters: bool,
}

impl Driver {
  fn new(bounded: bool, stable: bool, uses_drain_to: bool) -> Self {
    let backend = if uses_drain_to {
      let backing = if stable { PriorityBackingQueue::stable() } else { PriorityBackingQueue::new() };
      let not_empty_signals = Arc::new(AtomicUsize::new(0));
      let not_full_signals = Arc::new(AtomicUsize::new(0));
      let queue = BoundedBlockingQueue::with_conditions(
        CAP,
        Some(backing),
        &SpinLockFactory,
        Box::new(SignalRecorder { signals: not_empty_signals }),
        Box::new(SignalRecorder { signals: not_full_signals.clone() }),
      );
      Backend::Blocking { queue, not_full_signals }
    } else if bounded {
      let queue = if stable {
        BoundedPriorityQueue::new_stable(
          entry_priority,
          CAP,
          Duration::ZERO,
          &SpinLockFactory,
          &CondvarQueueConditionFactory,
        )
      } else {
        BoundedPriorityQueue::new(entry_priority, CAP, Duration::ZERO, &SpinLockFactory, &CondvarQueueConditionFactory)
      };
      Backend::Bounded(queue)
    } else {
      Backend::Unbounded(PriorityQueue::new(entry_priority, stable, &SpinLockFactory))
    };

    Self {
      envelopes: Envelopes::new(),
      reader: EntryReader::new(),
      backend,
      bounded,
      stable,
      closed: false,
      next_id: 1,
      dequeued: Vec::new(),
      drained_to: Vec::new(),
      dead_letters: Vec::new(),
      last_drain_moved: 0,
      last_drain_woke_putters: false,
    }
  }

  fn apply(&mut self, action: &str) {
    self.last_drain_moved = 0;
    self.last_drain_woke_putters = false;
    if let Some(arg) = action.strip_prefix("enqueue(").and_then(|s| s.strip_suffix(')')) {
      let prio: i32 = arg.trim().parse().expect("enqueue priority");
      let entry = Entry { id: self.next_id, prio };
      self.next_id += 1;
      if self.closed {
        self.dead_letters.push(entry);
        return;
      }
      match &self.backend {
        | Backend::Unbounded(queue) => {
          let envelope = self.envelopes.envelope(entry);
          if let Err(refused) = queue.enqueue(envelope) {
            self.dead_letters.push(self.reader.read(refused));
          }
        },
        | Backend::Bounded(queue) => {
          let envelope = self.envelopes.envelope(entry);
          if let Err(refused) = queue.enqueue(envelope) {
            self.dead_letters.push(self.reader.read(refused));
          }
        },
        | Backend::Blocking { queue, .. } => {
          let item = PrioritizedItem { id: entry.id, prio: entry.prio };
          if let Err(refused) = queue.offer(item) {
            self.dead_letters.push(Entry { id: refused.id, prio: refused.prio });
          }
        },
      }
      return;
    }

    if action == "dequeue" {
      let popped = match &self.backend {
        | Backend::Unbounded(queue) => queue.dequeue().map(|envelope| self.reader.read(envelope)),
        | Backend::Bounded(queue) => queue.dequeue().map(|envelope| self.reader.read(envelope)),
        | Backend::Blocking { queue, .. } => queue.poll().map(|item| Entry { id: item.id, prio: item.prio }),
      };
      if let Some(entry) = popped {
        self.dequeued.push(entry);
      }
      return;
    }

    if let Some(arg) = action.strip_prefix("drainTo(").and_then(|s| s.strip_suffix(')')) {
      let limit: usize = arg.trim().parse().expect("drainTo limit");
      match &self.backend {
        | Backend::Blocking { queue, not_full_signals } => {
          let before = not_full_signals.load(AtomicOrdering::SeqCst);
          let mut target: Vec<PrioritizedItem> = Vec::new();
          let moved = queue.drain_to_max(Some(&mut target), limit);
          let after = not_full_signals.load(AtomicOrdering::SeqCst);
          for item in target {
            self.drained_to.push(Entry { id: item.id, prio: item.prio });
          }
          self.last_drain_moved = moved;
          self.last_drain_woke_putters = after > before;
        },
        | Backend::Unbounded(_) | Backend::Bounded(_) => {
          panic!("drainTo requires Blocking backend");
        },
      }
      return;
    }

    if action == "closeAndCleanUp" {
      self.closed = true;
      match &self.backend {
        | Backend::Unbounded(queue) => {
          for envelope in queue.drain() {
            self.dead_letters.push(self.reader.read(envelope));
          }
        },
        | Backend::Bounded(queue) => {
          for envelope in queue.drain() {
            self.dead_letters.push(self.reader.read(envelope));
          }
        },
        | Backend::Blocking { queue, .. } => {
          let mut target: Vec<PrioritizedItem> = Vec::new();
          let moved = queue.drain_to(Some(&mut target));
          assert_eq!(moved, target.len());
          for item in target {
            self.dead_letters.push(Entry { id: item.id, prio: item.prio });
          }
        },
      }
      return;
    }

    panic!("unknown action: {action}");
  }

  fn observe(&self) -> Observed {
    let queued_len = match &self.backend {
      | Backend::Unbounded(queue) => queue.number_of_messages(),
      | Backend::Bounded(queue) => queue.number_of_messages(),
      | Backend::Blocking { queue, .. } => queue.len(),
    };
    Observed {
      bounded: self.bounded,
      stable: self.stable,
      closed: self.closed,
      queued_len,
      dequeued: self.dequeued.clone(),
      drained_to: self.drained_to.clone(),
      dead_letters: self.dead_letters.clone(),
      last_drain_moved: self.last_drain_moved,
      last_drain_woke_putters: self.last_drain_woke_putters,
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), Box<Divergence>> {
  let first = steps.first().expect("a run with steps");
  let uses_drain_to = steps.iter().any(|step| step.action.starts_with("drainTo("));
  let mut driver = Driver::new(first.bounded, first.stable, uses_drain_to);
  for (index, step) in steps.iter().enumerate() {
    if index > 0 {
      driver.apply(&step.action);
    }
    let expected = Observed::from_step(step);
    let observed = driver.observe();
    if observed != expected {
      let fields = observed.differing_fields(&expected);
      return Err(Box::new(Divergence {
        step: index,
        action: step.action.clone(),
        fields,
        states: Box::new((expected, observed)),
      }));
    }
  }
  Ok(())
}

fn load(text: &str) -> Traces {
  itf::from_str(text).expect("decode priority_mailbox traces")
}

#[test]
fn priority_mailbox_replays_the_runs() {
  let traces = load(include_str!("priority_mailbox_traces.json"));
  let runs = [
    ("unboundedPriorityOrderTest", &traces.unbounded_priority_order_test),
    ("boundedPriorityOrderTest", &traces.bounded_priority_order_test),
    ("unboundedStablePriorityOrderTest", &traces.unbounded_stable_priority_order_test),
    ("boundedStablePriorityOrderTest", &traces.bounded_stable_priority_order_test),
    ("boundedPriorityDrainToTest", &traces.bounded_priority_drain_to_test),
    ("priorityCleanUpOrderTest", &traces.priority_clean_up_order_test),
  ];
  for (name, steps) in runs {
    assert!(!steps.is_empty(), "{name} must have steps");
    if let Err(divergence) = replay(steps) {
      panic!(
        "{name} diverged at step {} ({}) on {:?}: model={:?}, real={:?}",
        divergence.step, divergence.action, divergence.fields, divergence.states.0, divergence.states.1
      );
    }
  }
}

#[test]
fn priority_mailbox_rejects_fifo_instead_of_priority() {
  let traces = load(include_str!("priority_mailbox_fifo_instead_of_priority_traces.json"));
  let cases = [
    ("unboundedPriorityOrderTest", traces.unbounded_priority_order_test.as_slice(), Entry { id: 4, prio: 0 }),
    ("boundedPriorityOrderTest", traces.bounded_priority_order_test.as_slice(), Entry { id: 2, prio: 1 }),
  ];
  for (name, steps, real_head) in cases {
    assert!(!steps.is_empty(), "{name} must have steps");
    let divergence = replay(steps).expect_err("priority queue must reject FIFO mutant");
    assert_eq!(
      (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
      (5, "dequeue", &["dequeued"][..])
    );
    assert_eq!(divergence.states.0.dequeued, [Entry { id: 1, prio: 3 }]);
    assert_eq!(divergence.states.1.dequeued, [real_head]);
  }
}

#[test]
fn priority_mailbox_rejects_lifo_same_priority() {
  let traces = load(include_str!("priority_mailbox_lifo_same_priority_traces.json"));
  let unbounded = replay(&traces.unbounded_stable_priority_order_test)
    .expect_err("unbounded stable priority queue must reject LIFO same-priority mutant");
  assert_eq!(
    (unbounded.step, unbounded.action.as_str(), unbounded.fields.as_slice()),
    (7, "dequeue", &["dequeued"][..])
  );
  assert_eq!(unbounded.states.0.dequeued, [Entry { id: 5, prio: 0 }, Entry { id: 4, prio: 1 }]);
  assert_eq!(unbounded.states.1.dequeued, [Entry { id: 5, prio: 0 }, Entry { id: 2, prio: 1 }]);

  let bounded = replay(&traces.bounded_stable_priority_order_test)
    .expect_err("bounded stable priority queue must reject LIFO same-priority mutant");
  assert_eq!((bounded.step, bounded.action.as_str(), bounded.fields.as_slice()), (5, "dequeue", &["dequeued"][..]));
  assert_eq!(bounded.states.0.dequeued, [Entry { id: 3, prio: 1 }]);
  assert_eq!(bounded.states.1.dequeued, [Entry { id: 2, prio: 1 }]);
}

#[test]
fn priority_mailbox_rejects_bounded_exceeds_capacity() {
  let traces = load(include_str!("priority_mailbox_bounded_exceeds_capacity_traces.json"));
  let divergence =
    replay(&traces.bounded_priority_order_test).expect_err("bounded priority queue must reject exceeding capacity");
  assert_eq!(
    (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
    (4, "enqueue(0)", &["queued_len", "dead_letters"][..])
  );
  assert_eq!((divergence.states.0.queued_len, divergence.states.1.queued_len), (4, 3));
  assert_eq!(divergence.states.0.dead_letters, []);
  assert_eq!(divergence.states.1.dead_letters, [Entry { id: 4, prio: 0 }]);
}

#[test]
fn priority_mailbox_rejects_drain_to_fifo_order() {
  let traces = load(include_str!("priority_mailbox_drain_to_fifo_order_traces.json"));
  let divergence = replay(&traces.bounded_priority_drain_to_test)
    .expect_err("priority-backed BoundedBlockingQueue.drainTo must reject FIFO mutant");
  assert_eq!(
    (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
    (4, "drainTo(2)", &["drained_to"][..])
  );
  assert_eq!(divergence.states.0.drained_to, [Entry { id: 1, prio: 3 }, Entry { id: 2, prio: 1 }]);
  assert_eq!(divergence.states.1.drained_to, [Entry { id: 2, prio: 1 }, Entry { id: 3, prio: 1 }]);
}

#[test]
fn priority_mailbox_rejects_cleanup_fifo_order() {
  let traces = load(include_str!("priority_mailbox_cleanup_fifo_order_traces.json"));
  let divergence =
    replay(&traces.priority_clean_up_order_test).expect_err("priority mailbox cleanUp must reject FIFO mutant");
  assert_eq!(
    (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
    (5, "closeAndCleanUp", &["dead_letters"][..])
  );
  assert_eq!(
    divergence.states.0.dead_letters,
    [Entry { id: 1, prio: 3 }, Entry { id: 2, prio: 1 }, Entry { id: 3, prio: 2 }, Entry { id: 4, prio: 1 },]
  );
  assert_eq!(
    divergence.states.1.dead_letters,
    [Entry { id: 2, prio: 1 }, Entry { id: 4, prio: 1 }, Entry { id: 3, prio: 2 }, Entry { id: 1, prio: 3 },]
  );
}
