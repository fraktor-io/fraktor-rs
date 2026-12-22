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

//! P2 of the design of #234 (section 7.3): the order in which each kernel
//! queue hands out envelopes, against a model of the queue.

mod control_aware_mailbox_mbt_test;

use alloc::boxed::Box;
use alloc::format;
use core::any::Any;
use fraktor_actor_port::sync::{LockFactory, RawLock};
use spin::Mutex;
use std::collections::VecDeque;
use std::string::String;
use std::vec;
use std::vec::Vec;

use super::MessageQueue;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning};
use crate::kernel::dispatch::message_queue::BoundedControlAwareQueue;
use crate::kernel::dispatch::message_queue::BoundedQueue;
use crate::kernel::dispatch::message_queue::ControlAwareQueue;
use crate::kernel::dispatch::message_queue::LoggerQueue;
use crate::kernel::dispatch::message_queue::MessagePriority;
use crate::kernel::dispatch::message_queue::PriorityQueue;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use fraktor_actor_kernel_domain::actor::Address;

// A message: its number, and a class in 0..3 that is its priority or, for the
// control-aware queue, a control message when it is 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Item {
  id: u32,
  class: i32,
}

fn envelope(item: Item) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "message-queue-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
  Envelope::new(actor.clone(), Message::new(item), actor)
}

fn item_of(envelope: &Envelope) -> Item {
  *envelope.message().downcast_ref::<Item>().expect("an Item message")
}

fn class_of(message: &Message) -> i32 {
  message.downcast_ref::<Item>().expect("an Item message").class
}

// The class as a priority: class 0 goes first.
fn priority_of(message: &Message) -> MessagePriority {
  MessagePriority::new(class_of(message))
}

#[derive(Clone, Copy, Debug)]
enum Op {
  Enqueue(i32),
  Dequeue,
}

const ALPHABET: [Op; 4] = [Op::Enqueue(0), Op::Enqueue(1), Op::Enqueue(2), Op::Dequeue];

/// Every sequence over the alphabet up to `max` long: enqueues of every class,
/// with repeats, mixed with dequeues.
fn sequences(max: usize) -> Vec<Vec<Op>> {
  let mut all = vec![Vec::new()];
  let mut frontier: Vec<Vec<Op>> = vec![Vec::new()];
  for _ in 0..max {
    let mut next = Vec::new();
    for sequence in &frontier {
      for op in ALPHABET {
        let mut longer = sequence.clone();
        longer.push(op);
        next.push(longer);
      }
    }
    all.extend(next.iter().cloned());
    frontier = next;
  }
  all
}

/// What the model of each queue does.
trait Model {
  /// Returns whether the model accepts the item.
  fn enqueue(&mut self, item: Item) -> bool;
  /// Checks the item the queue handed out, and takes it out of the model.
  fn check_dequeued(&mut self, got: Option<Item>, context: &str);
  fn len(&self) -> usize;
}

struct Fifo {
  items: VecDeque<Item>,
  capacity: Option<usize>,
}

impl Model for Fifo {
  fn enqueue(&mut self, item: Item) -> bool {
    if self.capacity.is_some_and(|capacity| self.items.len() >= capacity) {
      return false;
    }
    self.items.push_back(item);
    true
  }

  fn check_dequeued(&mut self, got: Option<Item>, context: &str) {
    assert_eq!(got, self.items.pop_front(), "{context}");
  }

  fn len(&self) -> usize {
    self.items.len()
  }
}

struct Priority {
  items: Vec<Item>,
  stable: bool,
}

impl Model for Priority {
  fn enqueue(&mut self, item: Item) -> bool {
    self.items.push(item);
    true
  }

  fn check_dequeued(&mut self, got: Option<Item>, context: &str) {
    let Some(lowest) = self.items.iter().map(|item| item.class).min() else {
      assert_eq!(got, None, "{context}");
      return;
    };
    let got = got.unwrap_or_else(|| panic!("an envelope is queued: {context}"));
    assert_eq!(got.class, lowest, "the highest priority goes first: {context}");
    let position = if self.stable {
      // Within one priority, the earliest goes first.
      self.items.iter().position(|item| item.class == lowest).expect("a lowest item")
    } else {
      self.items.iter().position(|item| *item == got).unwrap_or_else(|| panic!("{got:?} was queued: {context}"))
    };
    assert_eq!(self.items.remove(position), got, "{context}");
  }

  fn len(&self) -> usize {
    self.items.len()
  }
}

struct ControlAware {
  control: VecDeque<Item>,
  normal: VecDeque<Item>,
  capacity: Option<usize>,
}

impl Model for ControlAware {
  fn enqueue(&mut self, item: Item) -> bool {
    if self.capacity.is_some_and(|capacity| self.len() >= capacity) {
      return false;
    }
    if item.class == 0 {
      self.control.push_back(item)
    } else {
      self.normal.push_back(item)
    }
    true
  }

  fn check_dequeued(&mut self, got: Option<Item>, context: &str) {
    let expected = self.control.pop_front().or_else(|| self.normal.pop_front());
    assert_eq!(got, expected, "{context}");
  }

  fn len(&self) -> usize {
    self.control.len() + self.normal.len()
  }
}

/// Runs every sequence on a new queue and a new model, comparing after each
/// step, and drains what is left at the end.
fn check_queue<Q: MessageQueue, M: Model>(
  name: &str,
  max: usize,
  new_queue: impl Fn() -> Q,
  new_model: impl Fn() -> M,
) {
  for ops in sequences(max) {
    let queue = new_queue();
    let mut model = new_model();
    let mut next_id = 0;
    for (index, op) in ops.iter().enumerate() {
      let context = format!("{name}: {:?}", &ops[..=index]);
      match *op {
        | Op::Enqueue(class) => {
          let item = Item { id: next_id, class };
          next_id += 1;
          let accepted = model.enqueue(item);
          match queue.enqueue(envelope(item)) {
            | Ok(()) => assert!(accepted, "accepted beyond the model: {context}"),
            | Err(rejected) => {
              assert!(!accepted, "rejected by the queue only: {context}");
              assert_eq!(item_of(&rejected), item, "the rejected envelope comes back: {context}");
            },
          }
        },
        | Op::Dequeue => model.check_dequeued(queue.dequeue().as_ref().map(item_of), &context),
      }
      assert_eq!(queue.number_of_messages(), model.len(), "number_of_messages: {context}");
      assert_eq!(queue.has_messages(), model.len() > 0, "has_messages: {context}");
    }
    let context = format!("{name}: drain after {ops:?}");
    let drained = queue.drain();
    assert_eq!(drained.len(), model.len(), "{context}");
    for envelope in &drained {
      model.check_dequeued(Some(item_of(envelope)), &context);
    }
    assert!(!queue.has_messages(), "{context}");
  }
}

#[test]
fn unbounded_queue_is_first_in_first_out() {
  check_queue(
    "unbounded",
    7,
    || UnboundedQueue::new(&SpinLockFactory),
    || Fifo { items: VecDeque::new(), capacity: None },
  );
}

// The consumer takes a batch of the senders' envelopes at once (#2325):
// envelopes put first, counted, and drained keep the order of arrival across
// the envelopes already taken and the ones that came after.
#[test]
fn unbounded_queue_keeps_the_order_across_a_taken_batch() {
  let item = |id| Item { id, class: 0 };
  let ids = |envelopes: Vec<Envelope>| envelopes.iter().map(|e| item_of(e).id).collect::<Vec<_>>();
  let queue = UnboundedQueue::new(&SpinLockFactory);
  for id in 1..=3 {
    assert!(queue.enqueue(envelope(item(id))).is_ok(), "an unbounded queue takes every envelope");
  }
  assert_eq!(queue.dequeue().map(|e| item_of(&e).id), Some(1), "the first envelope comes first");
  assert!(queue.enqueue(envelope(item(4))).is_ok(), "an unbounded queue takes every envelope");
  assert_eq!(queue.number_of_messages(), 3);
  assert!(queue.has_messages());
  assert!(
    queue.enqueue_first(vec![envelope(item(10)), envelope(item(11))]).is_ok(),
    "an unbounded queue puts envelopes first"
  );
  assert_eq!(queue.dequeue().map(|e| item_of(&e).id), Some(10), "an envelope put first comes before the rest");
  assert_eq!(ids(queue.drain()), [11, 2, 3, 4], "the drain keeps the order across both buffers");
  assert!(!queue.has_messages());
  assert_eq!(queue.number_of_messages(), 0);
  assert!(queue.dequeue().is_none());
}

type AfterUnlock = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

struct QueueTestLockFactory(AfterUnlock);

impl LockFactory for QueueTestLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(QueueTestLock { inner: SpinLockFactory.new_lock(), after_unlock: Arc::clone(&self.0) })
  }
}

struct QueueTestLock {
  inner: Box<dyn RawLock>,
  after_unlock: AfterUnlock,
}

impl QueueTestLock {
  fn with_hook<T>(&self, section: &mut dyn FnMut(), lock: impl FnOnce(&mut dyn FnMut()) -> T) -> T {
    let mut hook = None;
    let result = lock(&mut || {
      hook = self.after_unlock.lock().take();
      section();
    });
    if let Some(hook) = hook {
      hook();
    }
    result
  }
}

// SAFETY: The inner RawLock runs each section under its own lock and releases
// it even on unwind. The hook only runs after that lock has been released.
unsafe impl RawLock for QueueTestLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.with_hook(section, |section| self.inner.lock(section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.with_hook(section, |section| self.inner.try_lock(section))
  }
}

#[test]
fn unbounded_queue_never_looks_empty_while_it_holds_an_envelope() {
  let after_unlock: AfterUnlock = Arc::default();
  let queue = Arc::new(UnboundedQueue::new(&QueueTestLockFactory(Arc::clone(&after_unlock))));
  assert!(queue.enqueue(envelope(Item { id: 1, class: 0 })).is_ok());
  assert!(queue.enqueue(envelope(Item { id: 2, class: 0 })).is_ok());

  // Dequeue after the observer releases the first lock it acquired. This moves
  // both envelopes to outgoing and takes the first. Separate reads would see
  // empty outgoing before the move and empty incoming after it.
  let observed_queue = Arc::downgrade(&queue);
  *after_unlock.lock() = Some(Box::new(move || {
    let queue = observed_queue.upgrade().expect("the observer owns the queue");
    assert_eq!(queue.dequeue().map(|envelope| item_of(&envelope).id), Some(1));
  }));
  let has_messages = queue.has_messages();
  assert_eq!(queue.dequeue().map(|envelope| item_of(&envelope).id), Some(2));
  assert!(has_messages, "has_messages said empty while an envelope was queued");
}

// Capacities 0 to 3, with sequences long enough to go two past each.
#[test]
fn bounded_queue_is_first_in_first_out_and_never_exceeds_its_capacity() {
  for capacity in 0..=3 {
    check_queue(
      &format!("bounded {capacity}"),
      capacity + 4,
      || BoundedQueue::new(capacity, &SpinLockFactory),
      || Fifo { items: VecDeque::new(), capacity: Some(capacity) },
    );
  }
}

#[test]
fn stable_priority_queue_keeps_the_order_within_a_priority() {
  check_queue(
    "stable priority",
    7,
    || PriorityQueue::new(priority_of, true, &SpinLockFactory),
    || Priority { items: Vec::new(), stable: true },
  );
}

#[test]
fn priority_queue_hands_out_the_highest_priority_first() {
  check_queue(
    "priority",
    7,
    || PriorityQueue::new(priority_of, false, &SpinLockFactory),
    || Priority { items: Vec::new(), stable: false },
  );
}

#[test]
fn control_aware_queue_hands_out_control_messages_first() {
  check_queue(
    "control-aware",
    7,
    || ControlAwareQueue::new(|message| class_of(message) == 0, &SpinLockFactory),
    || ControlAware { control: VecDeque::new(), normal: VecDeque::new(), capacity: None },
  );
}

#[test]
fn bounded_control_aware_queue_delivers_control_messages_first_and_never_exceeds_its_capacity() {
  for capacity in 0..=3 {
    check_queue(
      &format!("bounded control-aware {capacity}"),
      capacity + 4,
      || BoundedControlAwareQueue::new(capacity, |message| class_of(message) == 0, &SpinLockFactory),
      || ControlAware { control: VecDeque::new(), normal: VecDeque::new(), capacity: Some(capacity) },
    );
  }
  let queue = BoundedControlAwareQueue::new(2, |message| class_of(message) == 0, &SpinLockFactory);
  let refused =
    queue.enqueue_first(vec![envelope(Item { id: 1, class: 0 })]).expect_err("control-aware queue is not deque-based");
  assert_eq!(refused.len(), 1);
}

#[test]
fn logger_queue_clean_up_emits_only_log_events_within_level() {
  struct RecordingSink(spin::Mutex<Vec<(LogLevel, Option<String>)>>);

  impl EventSink for RecordingSink {
    fn publish(&self, event: &dyn LogEvent) {
      self.0.lock().push((event.level(), event.message().map(String::from)));
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
      self
    }
  }

  fn raw_envelope(message: Message) -> Envelope {
    let root = RootActorPath::new(Address::new("fraktor", "logger-queue-test"));
    let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
    Envelope::new(actor.clone(), message, actor)
  }

  let queue = LoggerQueue::new(&SpinLockFactory);
  assert!(queue.enqueue(raw_envelope(Message::new(Error::new(std::string::String::from("src"), 0, "err")))).is_ok());
  assert!(queue.enqueue(raw_envelope(Message::new("not-a-log-event"))).is_ok());
  assert!(queue.enqueue(raw_envelope(Message::new(Warning::new(std::string::String::from("src"), 0, "warn")))).is_ok());
  assert!(queue.enqueue(raw_envelope(Message::new(Info::new(std::string::String::from("src"), 0, "info")))).is_ok());
  assert!(queue.enqueue(raw_envelope(Message::new(Debug::new(std::string::String::from("src"), 0, "debug")))).is_ok());
  assert_eq!(queue.number_of_messages(), 5);

  let sink = RecordingSink(spin::Mutex::new(Vec::new()));
  queue.clean_up(Some(LogLevel::Warning), Some(&sink));
  assert!(!queue.has_messages());
  assert_eq!(
    *sink.0.lock(),
    std::vec![
      (LogLevel::Error, Some(std::string::String::from("err"))),
      (LogLevel::Warning, Some(std::string::String::from("warn"))),
    ]
  );

  assert!(queue
    .enqueue(raw_envelope(Message::new(Error::new(std::string::String::from("src"), 0, "skipped-when-off"))))
    .is_ok());
  let off_sink = RecordingSink(spin::Mutex::new(Vec::new()));
  queue.clean_up(None, Some(&off_sink));
  assert!(!queue.has_messages());
  assert!(off_sink.0.lock().is_empty());

  let refused =
    queue.enqueue_first(vec![raw_envelope(Message::new("x"))]).expect_err("logger queue is not deque-based");
  assert_eq!(refused.len(), 1);
}

#[test]
fn logger_queue_clean_up_filters_random_sequences_within_log_level() {
  struct RecordingSink(Mutex<Vec<(LogLevel, String)>>);

  impl EventSink for RecordingSink {
    fn publish(&self, event: &dyn LogEvent) {
      self.0.lock().push((event.level(), event.message().map_or_else(String::new, String::from)));
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
      self
    }
  }

  let root = RootActorPath::new(Address::new("fraktor", "logger-queue-pbt"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
  let levels = [None, Some(LogLevel::Error), Some(LogLevel::Warning), Some(LogLevel::Info), Some(LogLevel::Debug)];

  let mut state: u64 = 0x51A7_E001_u64;
  for case in 0..64_u32 {
    let queue = LoggerQueue::new(&SpinLockFactory);
    let mut expected: Vec<(LogLevel, String)> = Vec::new();
    state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    let threshold = levels[(state as usize) % levels.len()];
    let with_sink = (state >> 8) & 1 == 1;
    let count = ((state >> 16) % 12) as usize;
    for idx in 0..count {
      state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
      let label = format!("c{case}-m{idx}");
      let (msg, event_level) = match (state >> 24) % 5 {
        | 0 => (Message::new(Error::new(String::from("src"), 0, label.as_str())), Some(LogLevel::Error)),
        | 1 => (Message::new(Warning::new(String::from("src"), 0, label.as_str())), Some(LogLevel::Warning)),
        | 2 => (Message::new(Info::new(String::from("src"), 0, label.as_str())), Some(LogLevel::Info)),
        | 3 => (Message::new(Debug::new(String::from("src"), 0, label.as_str())), Some(LogLevel::Debug)),
        | _ => (Message::new(label.clone()), None),
      };
      assert!(queue.enqueue(Envelope::new(actor.clone(), msg, actor.clone())).is_ok());
      if with_sink {
        if let (Some(max_level), Some(lvl)) = (threshold, event_level) {
          if lvl <= max_level {
            expected.push((lvl, label));
          }
        }
      }
    }
    let sink = RecordingSink(Mutex::new(Vec::new()));
    queue.clean_up(threshold, with_sink.then_some(&sink as &dyn EventSink));
    assert!(!queue.has_messages(), "clean_up must drain every queued envelope");
    assert_eq!(queue.number_of_messages(), 0);
    assert_eq!(*sink.0.lock(), expected, "case {case} threshold={threshold:?} with_sink={with_sink}");
  }
}

#[test]
fn bounded_queue_enqueue_first_respects_capacity_and_returns_victims_newest_first() {
  let item = |id: u32| Item { id, class: 0 };

  let queue = BoundedQueue::new(4, &SpinLockFactory);
  assert!(queue.enqueue(envelope(item(10))).is_ok());
  assert!(queue.enqueue(envelope(item(11))).is_ok());
  assert!(queue.enqueue_first(std::vec![envelope(item(1)), envelope(item(2))]).is_ok());
  let drained: Vec<u32> = queue.drain().iter().map(|e| item_of(e).id).collect();
  assert_eq!(drained, [1, 2, 10, 11]);

  let queue = BoundedQueue::new(3, &SpinLockFactory);
  assert!(queue.enqueue(envelope(item(10))).is_ok());
  assert!(queue.enqueue(envelope(item(11))).is_ok());
  let victims = queue
    .enqueue_first(vec![envelope(item(0)), envelope(item(1)), envelope(item(2))])
    .expect_err("partial overflow must return rejected older envelopes");
  let victim_ids: Vec<u32> = victims.iter().map(|e| item_of(e).id).collect();
  assert_eq!(victim_ids, [1, 0], "overflow victims must be ordered newest victim first");
  let drained: Vec<u32> = queue.drain().iter().map(|e| item_of(e).id).collect();
  assert_eq!(drained, [2, 10, 11]);

  let zero = BoundedQueue::new(0, &SpinLockFactory);
  let victims = zero.enqueue_first(vec![envelope(item(0)), envelope(item(1))]).expect_err("zero capacity rejects all");
  let victim_ids: Vec<u32> = victims.iter().map(|e| item_of(e).id).collect();
  assert_eq!(victim_ids, [1, 0]);
  assert_eq!(zero.number_of_messages(), 0);
}
