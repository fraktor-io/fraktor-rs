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
use std::sync::Barrier;
use std::thread;
use std::time::Duration;
use std::vec;
use std::vec::Vec;

use super::MessageQueue;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::dispatch_settings::CapacityLimit;
use crate::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning};
use crate::kernel::dispatch::message_queue::BoundedControlAwareQueue;
use crate::kernel::dispatch::message_queue::BoundedQueue;
use crate::kernel::dispatch::message_queue::ControlAwareQueue;
use crate::kernel::dispatch::message_queue::LoggerQueue;
use crate::kernel::dispatch::message_queue::MessagePriority;
use crate::kernel::dispatch::message_queue::PriorityQueue;
use crate::kernel::dispatch::message_queue::SingleConsumerQueue;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::SpinLockFactory;
use crate::kernel::sync::Weak;
use crate::kernel::tests::{dilated, finishes_within};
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

/// Every sequence over `alphabet` up to `max` long, with repeats.
fn sequences<O: Copy>(alphabet: &[O], max: usize) -> Vec<Vec<O>> {
  let mut all = vec![Vec::new()];
  let mut frontier: Vec<Vec<O>> = vec![Vec::new()];
  for _ in 0..max {
    let mut next = Vec::new();
    for sequence in &frontier {
      for op in alphabet {
        let mut longer = sequence.clone();
        longer.push(*op);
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
  for ops in sequences(&ALPHABET, max) {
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

// The default queue of a classic actor and that of a typed one.
fn unlimited_queues(locks: &dyn LockFactory) -> [Arc<dyn MessageQueue>; 2] {
  [Arc::new(UnboundedQueue::new(locks)), Arc::new(SingleConsumerQueue::new(CapacityLimit::Unlimited, locks))]
}

#[derive(Clone, Copy, Debug)]
enum UnlimitedOp {
  Enqueue,
  EnqueueFirst,
  Dequeue,
  Count,
  Drain,
}

// A count moves envelopes from the senders' list to the consumer's buffer, so
// this compares the counts only where a sequence counts. Every second message
// has a copy, so envelopes wait inside their messages and beside them.
#[test]
fn unlimited_queues_are_first_in_first_out_and_close_on_their_drain() {
  let alphabet =
    [UnlimitedOp::Enqueue, UnlimitedOp::EnqueueFirst, UnlimitedOp::Dequeue, UnlimitedOp::Count, UnlimitedOp::Drain];
  let ids = |envelopes: &[Envelope]| envelopes.iter().map(|envelope| item_of(envelope).id).collect::<Vec<_>>();
  for (ops, single_consumer) in sequences(&alphabet, 6).iter().flat_map(|ops| [(ops, false), (ops, true)]) {
    let queue = &unlimited_queues(&SpinLockFactory)[usize::from(single_consumer)];
    let mut model = VecDeque::new();
    let mut closed = false;
    let mut copies = Vec::new();
    for (index, op) in ops.iter().enumerate() {
      let context = format!("single_consumer={single_consumer}: {:?}", &ops[..=index]);
      let id = u32::try_from(index).expect("a short sequence");
      let mut put = |id| {
        let envelope = envelope(Item { id, class: 0 });
        copies.extend((id % 2 == 0).then(|| envelope.message().clone()));
        envelope
      };
      match op {
        | UnlimitedOp::Enqueue => {
          let refused = queue.enqueue(put(id)).err().map(|refused| item_of(&refused).id);
          assert_eq!(refused, closed.then_some(id), "{context}");
          model.extend((!closed).then_some(id));
        },
        | UnlimitedOp::EnqueueFirst => {
          let refused = queue.enqueue_first(vec![put(id), put(101 + id)]).err().map(|refused| ids(&refused));
          let refuses = closed || single_consumer;
          assert_eq!(refused, refuses.then(|| vec![id, 101 + id]), "{context}");
          if !refuses {
            model.push_front(101 + id);
            model.push_front(id);
          }
        },
        | UnlimitedOp::Dequeue => {
          assert_eq!(queue.dequeue().map(|envelope| item_of(&envelope).id), model.pop_front(), "{context}");
        },
        | UnlimitedOp::Count => assert_eq!(queue.number_of_messages(), model.len(), "{context}"),
        | UnlimitedOp::Drain => {
          assert_eq!(ids(&queue.drain()), Vec::from(model.split_off(0)), "{context}");
          closed = true;
        },
      }
      assert_eq!(queue.has_messages(), !model.is_empty(), "{context}");
    }
  }
}

// What a sender got back starts where the drain found it, and everything it
// sent before was taken by the consumer or by the drain, in its order (#95).
#[test]
fn unlimited_queues_lose_nothing_between_racing_senders_a_consumer_and_a_drain() {
  const ROUNDS: usize = if cfg!(miri) { 3 } else { 20 };
  finishes_within(dilated(Duration::from_secs(60)), "the race", || {
    for round in 0..ROUNDS {
      for queue in unlimited_queues(&SpinLockFactory) {
        race_senders_with_a_consumer_and_a_drain(queue.as_ref(), round);
      }
    }
  });
}

fn race_senders_with_a_consumer_and_a_drain(queue: &dyn MessageQueue, round: usize) {
  const SENDERS: i32 = 4;
  const PER_SENDER: u32 = if cfg!(miri) { 12 } else { 500 };
  let start = &Barrier::new(SENDERS as usize + 2);
  // A sender keeps a copy of every second message until it is done.
  let send = |class| {
    move || {
      start.wait();
      let mut copies = Vec::new();
      let mut refused = |id: &u32| {
        let envelope = envelope(Item { id: *id, class });
        copies.extend((id % 2 == 0).then(|| envelope.message().clone()));
        queue.enqueue(envelope).is_err()
      };
      (0..PER_SENDER).filter(|id| refused(id)).collect::<Vec<_>>()
    }
  };
  thread::scope(|scope| {
    let senders: Vec<_> = (0..SENDERS).map(|class| (class, scope.spawn(send(class)))).collect();
    let counts = scope.spawn(|| {
      start.wait();
      (0..PER_SENDER).map(|_| queue.number_of_messages()).max()
    });
    start.wait();
    let mut taken = Vec::new();
    while taken.len() < round * PER_SENDER as usize / 20 {
      taken.extend(queue.dequeue().as_ref().map(item_of));
    }
    taken.extend(queue.drain().iter().map(item_of));
    for (class, sender) in senders {
      let mut seen: Vec<_> = taken.iter().filter(|item| item.class == class).map(|item| item.id).collect();
      seen.extend(sender.join().expect("a sender"));
      assert_eq!(seen, (0..PER_SENDER).collect::<Vec<_>>(), "sender {class} in round {round}");
    }
    assert!(counts.join().expect("a count") <= Some(SENDERS as usize * PER_SENDER as usize));
    assert!(!queue.has_messages() && queue.dequeue().is_none(), "an envelope reached a drained queue");
  });
}

type SentOnDrop = Arc<Mutex<Vec<bool>>>;

struct SendsAsItIsDropped(Weak<dyn MessageQueue>, SentOnDrop);

impl Drop for SendsAsItIsDropped {
  fn drop(&mut self) {
    let queue = self.0.upgrade().expect("the test owns the queue");
    self.1.lock().push(queue.enqueue(envelope(Item { id: 0, class: 0 })).is_ok());
  }
}

// Whoever takes an envelope drops it outside the queue's lock, so a payload
// may send to the queue it was on.
#[test]
fn a_payload_may_send_to_its_unlimited_queue_as_it_is_dropped() {
  for queue in unlimited_queues(&SpinLockFactory) {
    let sent = SentOnDrop::default();
    for _ in 0..3 {
      let payload = SendsAsItIsDropped(Arc::downgrade(&queue), Arc::clone(&sent));
      let sender = envelope(Item { id: 0, class: 0 }).into_parts().2;
      assert!(queue.enqueue(Envelope::without_recipient(Message::new(payload), sender)).is_ok());
    }
    drop(queue.dequeue());
    assert_eq!(queue.number_of_messages(), 3, "the envelope sent from the drop is queued");
    drop(queue.drain());
    assert_eq!(*sent.lock(), [true, false, false], "only the drain closes the queue");
  }
}

/// What runs next to the first lock that a queue of the test takes, and where.
type BesideLock = Arc<Mutex<Option<(Place, Box<dyn FnOnce() + Send>)>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
  BeforeLock,
  AfterUnlock,
}

struct QueueTestLockFactory(BesideLock);

impl LockFactory for QueueTestLockFactory {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(QueueTestLock { inner: SpinLockFactory.new_lock(), beside: Arc::clone(&self.0) })
  }
}

struct QueueTestLock {
  inner: Box<dyn RawLock>,
  beside: BesideLock,
}

impl QueueTestLock {
  fn run_beside(&self, here: Place) {
    let hook = self.beside.lock().take_if(|(place, _)| *place == here);
    if let Some((_, hook)) = hook {
      hook();
    }
  }

  fn with_hook<T>(&self, lock: impl FnOnce() -> T) -> T {
    self.run_beside(Place::BeforeLock);
    let result = lock();
    self.run_beside(Place::AfterUnlock);
    result
  }
}

// SAFETY: The inner RawLock runs each section under its own lock and releases
// it even on unwind. The hook only runs while this thread does not hold it.
unsafe impl RawLock for QueueTestLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.with_hook(|| self.inner.lock(section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.with_hook(|| self.inner.try_lock(section))
  }
}

#[test]
fn unbounded_queue_never_looks_empty_while_it_holds_an_envelope() {
  for (taken, place) in [0, 1].into_iter().flat_map(|taken| [(taken, Place::BeforeLock), (taken, Place::AfterUnlock)]) {
    let beside: BesideLock = Arc::default();
    let queue = Arc::new(UnboundedQueue::new(&QueueTestLockFactory(Arc::clone(&beside))));
    for id in 1..=2 {
      assert!(queue.enqueue(envelope(Item { id, class: 0 })).is_ok());
    }
    for _ in 0..taken {
      assert!(queue.dequeue().is_some());
    }

    // A sender and the consumer come between two steps of the observer, and an
    // envelope is queued at every moment. An observer that looks at `outgoing`
    // and then at `incoming` misses envelopes that move the other way between
    // the two looks (none taken before), and one that looks at `incoming`
    // first misses the envelope that comes after it (one taken before).
    let observed_queue = Arc::downgrade(&queue);
    *beside.lock() = Some((
      place,
      Box::new(move || {
        let queue = observed_queue.upgrade().expect("the observer owns the queue");
        assert!(queue.enqueue(envelope(Item { id: 3, class: 0 })).is_ok());
        for _ in taken..2 {
          assert!(queue.dequeue().is_some());
        }
      }),
    ));
    assert!(queue.has_messages(), "{taken} taken, {place:?}: has_messages said empty while an envelope was queued");
    beside.lock().take();
  }
}

// A sender that has to wait for a lock waits for whoever holds it (#95).
#[test]
fn a_send_to_an_unlimited_queue_takes_no_lock() {
  let beside: BesideLock = Arc::default();
  for queue in unlimited_queues(&QueueTestLockFactory(Arc::clone(&beside))) {
    *beside.lock() = Some((Place::BeforeLock, Box::new(|| ())));
    assert!(queue.enqueue(envelope(Item { id: 1, class: 0 })).is_ok());
    assert!(queue.has_messages(), "the sender schedules the mailbox when its queue holds a message");
    assert!(beside.lock().take().is_some(), "a send took a lock");
  }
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
