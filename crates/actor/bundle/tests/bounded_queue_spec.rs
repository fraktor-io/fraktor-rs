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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::any::Any;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::dispatch::message_queue::{BlockingBoundedQueue, BoundedQueue, MessageQueue};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;

const SYSTEM_NAME: &str = "BoundedQueueSpec";
// A push time-out no test waits out, standing in for the unbounded wait of
// `put` and for `offer` with a time-out of 1000 days.
const LONG: Duration = Duration::from_secs(30);
// How long a sender is given to start waiting before the test looks at it.
const SETTLE: Duration = Duration::from_millis(50);
// A sender that a dequeue wakes returns well within this. A sender that
// nobody wakes sleeps out one slice of its wait, which is 1 second
// (`LONGEST_SLEEP` of `BlockingBoundedQueue`), and comes back after it.
const WOKEN: Duration = Duration::from_millis(900);

// Telling a guardian creates an envelope on the boundary of a system driven
// by hand. Posting it back lets the subscriber read its message, which the
// guardian does not handle.
struct EnvelopeProbe {
  system: ActorSystem,
  boundary: Arc<ChannelBoundary>,
  recipient: ActorRef,
  messages: Receiver<&'static str>,
}

impl EnvelopeProbe {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let mut system = ActorSystem::new(SYSTEM_NAME, boundary.clone());
    let recipient = system.guardian();
    let (observed, messages) = mpsc::channel();
    let subscriber = system.function_ref("envelope-probe", move |_: Option<&ActorRef>, message: Message| {
      let unhandled = message.downcast_ref::<UnhandledMessage>().expect("an unhandled message");
      let payload = unhandled.message().downcast_ref::<&'static str>().expect("a string payload");
      observed.send(*payload).expect("the probe is listening");
    });
    system.event_stream().subscribe(Some(subscriber), EventClass::of::<UnhandledMessage>());
    system.run_until_idle();
    Self { system, boundary, recipient, messages }
  }

  fn envelope(&self, payload: impl Any + Send + Sync) -> Envelope {
    Envelope::new(self.recipient.clone(), Message::new(payload), self.system.dead_letters())
  }

  fn payload(&mut self, envelope: Envelope) -> &'static str {
    self.boundary.post(envelope);
    self.system.run_until_idle();
    self.messages.try_recv().expect("the unhandled message reached the subscriber")
  }
}

// offer must: not block if the queue is full
#[test]
fn offer_rejects_the_message_when_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(1, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  let rejected = queue.enqueue(probe.envelope("World")).expect_err("the queue is full");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the accepted message")), "Hello");
  assert!(queue.dequeue().is_none());

  assert!(queue.enqueue(rejected).is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the retried message")), "World");
}

// offer must: call the backing queue if not full
#[test]
fn offer_accepts_messages_up_to_capacity() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());
  assert_eq!(queue.number_of_messages(), 2);
  assert_eq!(probe.payload(queue.dequeue().expect("the first accepted message")), "Hello");
  assert_eq!(probe.payload(queue.dequeue().expect("the second accepted message")), "World");
}

// poll must: return null when the queue is empty
#[test]
fn poll_returns_none_when_empty() {
  let queue = BoundedQueue::new(1, &SpinLockFactory);
  assert!(queue.dequeue().is_none());
}

// poll must: return the first element inserted
#[test]
fn poll_returns_the_first_message_inserted() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the head of the queue")), "Hello");
  assert_eq!(probe.payload(queue.dequeue().expect("the remaining message")), "World");
  assert!(queue.dequeue().is_none());
}

// clear must: remove all elements from the backing queue
#[test]
fn clear_discards_all_queued_messages() {
  let probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  let message = Arc::new("Hello");
  let queued_message = Arc::downgrade(&message);
  assert!(queue.enqueue(probe.envelope(message)).is_ok());
  assert!(queued_message.upgrade().is_some(), "the queued envelope holds the message");

  drop(queue.drain());

  assert_eq!(queue.number_of_messages(), 0);
  assert!(queued_message.upgrade().is_none(), "clearing the queue releases the message");
}

// drainTo must: remove all elements from the queue
#[test]
fn drain_removes_all_messages_and_restores_capacity() {
  let probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());

  drop(queue.drain());
  assert_eq!(queue.number_of_messages(), 0);
  assert!(queue.dequeue().is_none());
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());
}

// drainTo must: add all elements to the target collection
#[test]
fn drain_returns_all_messages_in_fifo_order() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(2, &SpinLockFactory);
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.enqueue(probe.envelope("World")).is_ok());

  let messages: Vec<_> = queue.drain().into_iter().map(|envelope| probe.payload(envelope)).collect();
  assert_eq!(messages, ["Hello", "World"]);
}

// Offers `envelope` as a mailbox with a push time-out does: again after each
// wait for room, until it fits or the push time-out is used up.
fn offer_waiting(queue: &BlockingBoundedQueue, mut envelope: Envelope) -> Result<(), Envelope> {
  let mut spent = Duration::ZERO;
  loop {
    match queue.enqueue(envelope) {
      | Ok(()) => return Ok(()),
      | Err(refused) if queue.wait_for_room(&mut spent) => envelope = refused,
      | Err(refused) => return Err(refused),
    }
  }
}

// A sender's `took` counts the settle, and a waiting sender gives up after the
// queue's `LONG`, so the settle stays under `WOKEN` at any factor.
fn settle() -> Duration {
  TestTimeFactor::from_env().dilated(SETTLE).min(WOKEN / 2)
}

type Sender = JoinHandle<(Result<(), Envelope>, Duration)>;

// Runs `offer_waiting` on a thread of its own and returns once the thread
// has started, as the original's `latch` does.
fn offer_in_thread(queue: &Arc<BlockingBoundedQueue>, envelope: Envelope) -> Sender {
  let queue = Arc::clone(queue);
  let (started, has_started) = mpsc::channel();
  let sender = thread::spawn(move || {
    started.send(()).expect("the test is listening");
    let begun = Instant::now();
    let offered = offer_waiting(&queue, envelope);
    (offered, begun.elapsed())
  });
  has_started.recv().expect("the sender started");
  thread::sleep(settle());
  sender
}

fn blocking_queue(
  probe: &EnvelopeProbe,
  capacity: usize,
  push_time_out: Duration,
  held: &[&'static str],
) -> Arc<BlockingBoundedQueue> {
  let queue = Arc::new(BlockingBoundedQueue::new(capacity, push_time_out, &SpinLockFactory));
  for payload in held {
    assert!(queue.enqueue(probe.envelope(*payload)).is_ok(), "{payload} fits");
  }
  queue
}

// Constructor must: accept an empty backing Queue
#[test]
fn constructor_creates_an_empty_queue() {
  let queue = BoundedQueue::new(10, &SpinLockFactory);
  assert_eq!(queue.number_of_messages(), 0);
  assert!(!queue.has_messages());
}

// put must: call the backing queue if not full
#[test]
fn put_queues_the_messages_in_order_when_not_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 2, TestTimeFactor::from_env().dilated(LONG), &[]);
  let started = Instant::now();
  assert!(offer_waiting(&queue, probe.envelope("Hello")).is_ok());
  assert!(offer_waiting(&queue, probe.envelope("World")).is_ok());
  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(LONG) / 2, "a queue with room does not wait");
  assert_eq!(probe.payload(queue.dequeue().expect("the first message")), "Hello");
  assert_eq!(probe.payload(queue.dequeue().expect("the second message")), "World");
}

// put must: block when the queue is full
#[test]
fn put_blocks_when_the_queue_is_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["1"]);
  let sender = offer_in_thread(&queue, probe.envelope("2"));

  assert!(!sender.is_finished(), "the sender waits for room");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the first message")), "1");
  assert!(sender.join().expect("the sender returns").0.is_ok());
}

// put must: block until the backing queue has space
#[test]
fn put_blocks_until_the_queue_has_room() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["a"]);
  let sender = offer_in_thread(&queue, probe.envelope("b"));
  assert!(!sender.is_finished(), "the sender waits for room");

  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "a");
  let (offered, took) = sender.join().expect("the sender returns");
  assert!(offered.is_ok(), "the sender found room");
  assert!(took < WOKEN, "the dequeue woke the sender, it took {took:?}");
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "b");
}

// put must: check the backing queue size before offering
#[test]
fn put_checks_the_queue_size_again_after_a_wake_up() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["a"]);
  let sender = offer_in_thread(&queue, probe.envelope("b"));

  queue.wake_waiting_senders();
  thread::sleep(settle());
  assert!(!sender.is_finished(), "the queue is still full, so the sender waits again");
  assert_eq!(queue.number_of_messages(), 1);

  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "a");
  assert!(sender.join().expect("the sender returns").0.is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "b");
}

// take must: call the backing queue if not empty
#[test]
fn take_returns_the_queued_message_when_not_empty() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
  assert!(queue.dequeue().is_none());
}

// take must: signal notFull when taking an element
#[test]
fn take_wakes_a_sender_waiting_for_room() {
  let probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  let sender = offer_in_thread(&queue, probe.envelope("World"));

  assert!(queue.dequeue().is_some());
  let (offered, took) = sender.join().expect("the sender returns");
  assert!(offered.is_ok());
  assert!(took < WOKEN, "the dequeue woke the sender, it took {took:?}");
}

// offer with timeout must: not block if the queue is not full
#[test]
fn offer_with_timeout_does_not_wait_when_not_full() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, TestTimeFactor::from_env().dilated(LONG), &[]);
  let started = Instant::now();
  assert!(offer_waiting(&queue, probe.envelope("Hello")).is_ok());
  assert!(started.elapsed() < TestTimeFactor::from_env().dilated(LONG) / 2, "a queue with room does not wait");
  assert_eq!(probe.payload(queue.dequeue().expect("the offered message")), "Hello");
}

// offer with timeout must: block for at least the timeout if the queue is full
#[test]
fn offer_with_timeout_waits_at_least_the_timeout_when_full() {
  let mut probe = EnvelopeProbe::new();
  let push_time_out = Duration::from_millis(200);
  let queue = blocking_queue(&probe, 1, push_time_out, &["Hello"]);
  let started = Instant::now();
  assert!(offer_waiting(&queue, probe.envelope("World")).is_err());
  let took = started.elapsed();
  assert!(took >= push_time_out, "the sender waited out its time-out, it took {took:?}");
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
}

// offer with timeout must: return false if the timeout is exceeded
#[test]
fn offer_with_timeout_refuses_the_message_once_the_timeout_is_exceeded() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, Duration::from_millis(100), &["Hello"]);
  let refused = offer_waiting(&queue, probe.envelope("World")).expect_err("the queue stayed full");
  assert_eq!(probe.payload(refused), "World");
  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
  assert!(queue.dequeue().is_none(), "the refused message was not queued");
}

// offer with timeout must: block for less than the timeout when the queue becomes not full
#[test]
fn offer_with_timeout_returns_early_when_the_queue_gets_room() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  let sender = offer_in_thread(&queue, probe.envelope("World"));
  assert!(!sender.is_finished(), "the sender waits for room");

  assert!(queue.dequeue().is_some());
  let (offered, took) = sender.join().expect("the sender returns");
  assert!(offered.is_ok(), "the sender found room before its time-out");
  assert!(took < WOKEN, "the dequeue woke the sender, it took {took:?}");
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "World");
}

// offer with timeout must: check the backing queue size before offering
#[test]
fn offer_with_timeout_checks_the_queue_size_again_after_a_wake_up() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &["Hello"]);
  let sender = offer_in_thread(&queue, probe.envelope("World"));

  queue.wake_waiting_senders();
  thread::sleep(settle());
  assert!(!sender.is_finished(), "the queue is still full, so the sender waits again");
  assert_eq!(queue.number_of_messages(), 1);

  assert_eq!(probe.payload(queue.dequeue().expect("the queued message")), "Hello");
  assert!(sender.join().expect("the sender returns").0.is_ok());
  assert_eq!(probe.payload(queue.dequeue().expect("the waiting message")), "World");
}

// put must: reject null elements
//
// The original's null is the empty marker `poll` returns. Here the empty
// marker is `None` from `dequeue`, and `put` takes an `Envelope`, which cannot
// be `None`: the queue never mistakes the empty marker for an element.
#[test]
fn put_never_takes_the_empty_marker_for_an_element() {
  let mut probe = EnvelopeProbe::new();
  let queue = blocking_queue(&probe, 1, LONG, &[]);
  assert!(queue.dequeue().is_none(), "an empty queue answers None");
  assert!(offer_waiting(&queue, probe.envelope("Hello")).is_ok());
  assert_eq!(queue.number_of_messages(), 1);
  assert_eq!(probe.payload(queue.dequeue().expect("the element, not the empty marker")), "Hello");
  assert!(queue.dequeue().is_none(), "the queue is empty again");
  assert_eq!(queue.number_of_messages(), 0);
}

// offer must: reject null elements
#[test]
fn offer_never_takes_the_empty_marker_for_an_element() {
  let mut probe = EnvelopeProbe::new();
  let queue = BoundedQueue::new(1, &SpinLockFactory);
  assert!(queue.dequeue().is_none(), "an empty queue answers None");
  assert!(queue.enqueue(probe.envelope("Hello")).is_ok());
  assert!(queue.has_messages());
  assert_eq!(probe.payload(queue.dequeue().expect("the element, not the empty marker")), "Hello");
  assert!(queue.dequeue().is_none(), "the queue is empty again");
  assert!(!queue.has_messages());
}

// The original's cases run against `BoundedBlockingQueue` itself, with the
// backing queue and the conditions injected as the original's
// `QueueSetupHelper` injects them (#1385). The cases above run the same
// section names against the mailbox queues.
mod bounded_blocking_queue {
  use fraktor_testkit::test_kit_extension::TestTimeFactor;

  use std::collections::VecDeque;
  use std::num::NonZeroUsize;
  use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
  use std::sync::{Arc, Mutex, MutexGuard};
  use std::thread;
  use std::time;
  use std::time::Duration;

  use fraktor_actor_adaptor_std::condvar::{CondvarQueueCondition, CondvarQueueConditionFactory};
  use fraktor_actor_kernel::kernel::collections::bounded_blocking_queue::{
    BackingQueue, BoundedBlockingQueue, BoundedBlockingQueueError, DrainTarget, QueueDrainError, QueueIteratorError,
    QueueOfferError, Tagged,
  };
  use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
  use fraktor_actor_port::{sync::LockFactory, ConditionTicket, QueueCondition, QueueConditionFactory};

  // The original's `QueueTestEvents`.
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum QueueEvent {
    Poll,
    Offer(String),
    GetSize,
    AwaitNotEmpty,
    AwaitNotFull,
    SignalNotEmpty,
    SignalNotFull,
  }

  type Events = Arc<Mutex<Vec<QueueEvent>>>;

  fn record(events: &Events, event: QueueEvent) {
    events.lock().expect("the event log").push(event);
  }

  // The original's `TestBackingQueue`: a linked list that records `poll`,
  // `offer`, and `size`. Handles share one list, so the test can offer to it
  // directly as the original does through `backingQueue`.
  #[derive(Clone)]
  struct TestBackingQueue {
    events: Events,
    elements: Arc<Mutex<VecDeque<Tagged<String>>>>,
  }

  impl TestBackingQueue {
    fn elements(&self) -> MutexGuard<'_, VecDeque<Tagged<String>>> {
      self.elements.lock().expect("the backing list")
    }

    // The original's `backingQueue.offer(..)` from the test.
    fn offer_directly(&self, element: &str) {
      let mut handle = self.clone();
      BackingQueue::offer(&mut handle, Tagged::new(String::from(element))).expect("the backing list has no limit");
    }
  }

  impl BackingQueue<Tagged<String>> for TestBackingQueue {
    fn offer(&mut self, element: Tagged<String>) -> Result<(), Tagged<String>> {
      record(&self.events, QueueEvent::Offer(element.element().clone()));
      self.elements().push_back(element);
      Ok(())
    }

    fn poll(&mut self) -> Option<Tagged<String>> {
      record(&self.events, QueueEvent::Poll);
      self.elements().pop_front()
    }

    fn peek(&self) -> Option<Tagged<String>> {
      self.elements().front().cloned()
    }

    fn size(&self) -> usize {
      record(&self.events, QueueEvent::GetSize);
      self.elements().len()
    }

    fn clear(&mut self) {
      self.elements().clear();
    }

    fn remove_first(&mut self, matches: &mut dyn FnMut(&Tagged<String>) -> bool) -> bool {
      BackingQueue::remove_first(&mut *self.elements(), matches)
    }

    fn any(&self, matches: &mut dyn FnMut(&Tagged<String>) -> bool) -> bool {
      BackingQueue::any(&*self.elements(), matches)
    }

    fn retain_where(&mut self, keep: &mut dyn FnMut(&Tagged<String>) -> bool) -> bool {
      BackingQueue::retain_where(&mut *self.elements(), keep)
    }

    fn to_vec(&self) -> Vec<Tagged<String>> {
      self.elements().iter().cloned().collect()
    }

    fn storage_address(&self) -> *const () {
      Arc::as_ptr(&self.elements).cast()
    }
  }

  // The backing queue as a collection to drain to, the original's
  // `queue.drainTo(backingQueue)`.
  impl DrainTarget<String> for TestBackingQueue {
    fn add(&mut self, element: String) -> Result<(), String> {
      BackingQueue::offer(self, Tagged::new(element)).map_err(Tagged::into_element)
    }

    fn storage_address(&self) -> *const () {
      Arc::as_ptr(&self.elements).cast()
    }
  }

  // A backing queue with a limit of its own, the original's
  // `new LinkedBlockingQueue(1)`.
  struct LimitedBackingQueue {
    elements: VecDeque<Tagged<String>>,
    limit: usize,
  }

  impl BackingQueue<Tagged<String>> for LimitedBackingQueue {
    fn offer(&mut self, element: Tagged<String>) -> Result<(), Tagged<String>> {
      if self.elements.len() >= self.limit {
        return Err(element);
      }
      BackingQueue::offer(&mut self.elements, element)
    }

    fn poll(&mut self) -> Option<Tagged<String>> {
      self.elements.pop_front()
    }

    fn peek(&self) -> Option<Tagged<String>> {
      self.elements.front().cloned()
    }

    fn size(&self) -> usize {
      self.elements.len()
    }

    fn clear(&mut self) {
      self.elements.clear();
    }

    fn remove_first(&mut self, matches: &mut dyn FnMut(&Tagged<String>) -> bool) -> bool {
      BackingQueue::remove_first(&mut self.elements, matches)
    }

    fn any(&self, matches: &mut dyn FnMut(&Tagged<String>) -> bool) -> bool {
      BackingQueue::any(&self.elements, matches)
    }

    fn retain_where(&mut self, keep: &mut dyn FnMut(&Tagged<String>) -> bool) -> bool {
      BackingQueue::retain_where(&mut self.elements, keep)
    }

    fn to_vec(&self) -> Vec<Tagged<String>> {
      self.elements.iter().cloned().collect()
    }

    fn remaining_capacity(&self) -> Option<usize> {
      Some(self.limit - self.elements.len())
    }
  }

  // The original's `TestCondition.Manual`: the time left of the wait under
  // manual time control, and the ticket of the caller waiting, if any.
  struct Manual {
    wait_time: Option<Duration>,
    waiting: Option<ConditionTicket>,
  }

  // The original's `TestCondition`: a real condition that records `signal`
  // and the waits, and whose timed wait can run on a clock the test advances.
  struct TestCondition {
    events: Events,
    condition: CondvarQueueCondition,
    signal_event: QueueEvent,
    await_event: QueueEvent,
    manual: Mutex<Option<Manual>>,
    enrolled: Mutex<usize>,
  }

  impl TestCondition {
    fn new(events: &Events, signal_event: QueueEvent, await_event: QueueEvent) -> Arc<Self> {
      Arc::new(Self {
        events: Arc::clone(events),
        condition: CondvarQueueCondition::new(),
        signal_event,
        await_event,
        manual: Mutex::new(None),
        enrolled: Mutex::new(0),
      })
    }

    // Waits until `count` callers in all have enrolled with the condition, so
    // that a signal or a step of the clock reaches a caller that waits. The
    // original sleeps 50 milliseconds for this (`TimingTest`).
    fn await_enrolled(&self, count: usize) {
      let deadline = time::Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(3));
      while *self.enrolled.lock().expect("the enrolment count") < count {
        assert!(std::time::Instant::now() < deadline, "no caller enrolled with the condition");
        thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
      }
    }

    fn manual(&self) -> MutexGuard<'_, Option<Manual>> {
      self.manual.lock().expect("the manual time")
    }

    fn manual_time_control(&self) {
      *self.manual() = Some(Manual { wait_time: Some(Duration::ZERO), waiting: None });
    }

    // Advances the manual clock by `timespan`, and interrupts the waiting
    // caller once its time is up. A wait that has not started yet is not
    // advanced, as in the original.
    fn advance_time(&self, timespan: Duration) {
      let mut manual = self.manual();
      let manual = manual.as_mut().expect("Called advance time but hasn't enabled manualTimeControl");
      manual.wait_time = manual.wait_time.and_then(|wait_time| wait_time.checked_sub(timespan));
      if manual.wait_time.is_none_or(|wait_time| wait_time.is_zero()) && manual.waiting.take().is_some() {
        self.condition.signal_all();
      }
    }
  }

  impl QueueCondition for TestCondition {
    fn enroll(&self) -> ConditionTicket {
      record(&self.events, self.await_event.clone());
      let ticket = self.condition.enroll();
      *self.enrolled.lock().expect("the enrolment count") += 1;
      ticket
    }

    fn await_signal(&self, ticket: ConditionTicket) {
      self.condition.await_signal(ticket);
    }

    fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
      {
        let mut manual = self.manual();
        let Some(manual) = manual.as_mut() else {
          drop(manual);
          return self.condition.await_signal_for(ticket, timeout);
        };
        *manual = Manual { wait_time: Some(timeout), waiting: Some(ticket) };
      }
      self.condition.await_signal(ticket);
      self.manual().as_ref().and_then(|manual| manual.wait_time).unwrap_or(Duration::ZERO)
    }

    fn signal(&self) {
      record(&self.events, self.signal_event.clone());
      self.condition.signal();
    }

    fn signal_all(&self) {
      self.condition.signal_all();
    }
  }

  // Hands a shared `TestCondition` to the queue, which owns its conditions.
  struct SharedCondition(Arc<TestCondition>);

  impl QueueCondition for SharedCondition {
    fn enroll(&self) -> ConditionTicket {
      self.0.enroll()
    }

    fn await_signal(&self, ticket: ConditionTicket) {
      self.0.await_signal(ticket);
    }

    fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
      self.0.await_signal_for(ticket, timeout)
    }

    fn signal(&self) {
      self.0.signal();
    }

    fn signal_all(&self) {
      self.0.signal_all();
    }
  }

  type TestQueue = BoundedBlockingQueue<String, TestBackingQueue>;

  // The original's `TestContext`.
  struct TestContext {
    queue: Arc<TestQueue>,
    events: Events,
    not_empty: Arc<TestCondition>,
    not_full: Arc<TestCondition>,
    backing: TestBackingQueue,
  }

  impl TestContext {
    fn events(&self) -> Vec<QueueEvent> {
      self.events.lock().expect("the event log").clone()
    }

    fn assert_events_contain(&self, event: &QueueEvent) {
      let events = self.events();
      assert!(events.contains(event), "{events:?} did not contain {event:?}");
    }

    fn assert_events_lack(&self, event: &QueueEvent) {
      let events = self.events();
      assert!(!events.contains(event), "{events:?} contained {event:?}");
    }

    // The original's `contain inOrder` and `containInSequence`: the events
    // hold `expected` in this order, with any others between them.
    fn assert_events_in_sequence(&self, expected: &[QueueEvent]) {
      let events = self.events();
      let mut remaining = events.iter();
      for wanted in expected {
        assert!(remaining.any(|event| event == wanted), "{events:?} did not contain all of {expected:?} in sequence");
      }
    }
  }

  // The original's `newBoundedBlockingQueue`.
  fn new_bounded_blocking_queue(max_capacity: usize) -> TestContext {
    let events: Events = Arc::new(Mutex::new(Vec::new()));
    let not_empty = TestCondition::new(&events, QueueEvent::SignalNotEmpty, QueueEvent::AwaitNotEmpty);
    let not_full = TestCondition::new(&events, QueueEvent::SignalNotFull, QueueEvent::AwaitNotFull);
    let backing = TestBackingQueue { events: Arc::clone(&events), elements: Arc::new(Mutex::new(VecDeque::new())) };
    let queue = BoundedBlockingQueue::with_conditions(
      capacity(max_capacity),
      backing.clone(),
      &SpinLockFactory,
      Box::new(SharedCondition(Arc::clone(&not_empty))),
      Box::new(SharedCondition(Arc::clone(&not_full))),
    )
    .expect("a new backing queue is empty");
    TestContext { queue: Arc::new(queue), events, not_empty, not_full, backing }
  }

  fn hello() -> String {
    String::from("Hello")
  }

  fn strings(items: &[&str]) -> Vec<String> {
    items.iter().copied().map(String::from).collect()
  }

  // A call running on a thread of its own, the original's `Future` on
  // `DefaultExecutionContext`, which starts a new thread for each.
  struct Pending<T> {
    result: Receiver<T>,
  }

  impl<T: Send + 'static> Pending<T> {
    // Starts `body` and returns once its thread runs, as the original's
    // `latch.countDown()` and `latch.await(3, TimeUnit.SECONDS)` do.
    fn start(body: impl FnOnce() -> T + Send + 'static) -> Self {
      let (started_tx, started_rx) = mpsc::channel();
      let (result_tx, result) = mpsc::channel();
      thread::spawn(move || {
        started_tx.send(()).expect("the test waits for the start");
        // The test may have stopped waiting for a call that never returns.
        result_tx.send(body()).ok();
      });
      started_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3))).expect("the thread started");
      Self { result }
    }

    // The original's `f.isCompleted should be(false)`.
    fn assert_not_completed(&self) {
      assert!(
        matches!(self.result.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "expected the call to be still running"
      );
    }

    // The original's `mustBlockFor(timeout, f)`.
    fn must_block_for(&self, timeout: Duration) {
      assert!(
        matches!(self.result.recv_timeout(timeout), Err(RecvTimeoutError::Timeout)),
        "Expected action to block for at least {timeout:?} but it completed."
      );
    }

    // The original's `Await.result(f, 3.seconds)`.
    fn result(self) -> T {
      self
        .result
        .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3)))
        .expect("the call returned within 3 seconds")
    }
  }

  // The original's `Thread.sleep(50)` that lets the call start waiting.
  fn settle() {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  }

  fn capacity(max_capacity: usize) -> NonZeroUsize {
    NonZeroUsize::new(max_capacity).expect("a positive capacity")
  }

  type StringBacking = VecDeque<Tagged<String>>;
  type Constructed = Result<BoundedBlockingQueue<String, StringBacking>, BoundedBlockingQueueError>;
  type Constructor = fn(NonZeroUsize, StringBacking, &dyn LockFactory, &dyn QueueConditionFactory) -> Constructed;
  type Drain = fn(&TestQueue, &mut dyn DrainTarget<String>) -> Result<usize, QueueDrainError<String>>;

  // The constructor, by its type: a capacity that is not zero, and a backing
  // queue that is not an `Option`.
  const CONSTRUCTOR: Constructor = BoundedBlockingQueue::new;

  // Constructor must: not accept a null backing Queue
  //
  // There is no null, and the type of `CONSTRUCTOR` takes the queue itself.
  #[test]
  fn constructor_does_not_accept_a_none_backing_queue() {
    let queue = CONSTRUCTOR(capacity(10), VecDeque::new(), &SpinLockFactory, &CondvarQueueConditionFactory);
    assert_eq!(queue.map(|queue| queue.max_capacity()), Ok(10));
  }

  // Constructor must: not accept a non-empty backing Queue
  #[test]
  fn constructor_does_not_accept_a_non_empty_backing_queue() {
    let list = VecDeque::from([Tagged::new(hello())]);
    let refused = CONSTRUCTOR(capacity(10), list, &SpinLockFactory, &CondvarQueueConditionFactory);
    assert_eq!(refused.err(), Some(BoundedBlockingQueueError::BackingNotEmpty));
  }

  // Constructor must: get a positive maxCapacity
  //
  // The capacity type of `CONSTRUCTOR` has no zero.
  #[test]
  fn constructor_gets_a_positive_max_capacity() {
    assert_eq!(NonZeroUsize::new(0), None);
    let smallest = CONSTRUCTOR(NonZeroUsize::MIN, VecDeque::new(), &SpinLockFactory, &CondvarQueueConditionFactory);
    assert_eq!(smallest.map(|queue| queue.max_capacity()), Ok(1));
  }

  // Constructor must: not accept a backing queue with lower capacity
  #[test]
  fn constructor_does_not_accept_a_backing_queue_with_lower_capacity() {
    let backing = LimitedBackingQueue { elements: VecDeque::new(), limit: 1 };
    let refused = BoundedBlockingQueue::new(capacity(2), backing, &SpinLockFactory, &CondvarQueueConditionFactory);
    assert_eq!(refused.err(), Some(BoundedBlockingQueueError::BackingTooSmall));
  }

  // remainingCapacity must: check the backing queue size
  #[test]
  fn remaining_capacity_checks_the_backing_queue_size() {
    let context = new_bounded_blocking_queue(1);
    context.backing.offer_directly("1");
    assert_eq!(context.queue.remaining_capacity(), 0);
    context.assert_events_contain(&QueueEvent::GetSize);
  }

  // put must: signal notEmpty when an element is inserted
  #[test]
  fn put_signals_not_empty_when_an_element_is_inserted() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    context.assert_events_contain(&QueueEvent::SignalNotEmpty);
  }

  // take must: block when the queue is empty
  #[test]
  fn take_blocks_when_the_queue_is_empty() {
    let context = new_bounded_blocking_queue(1);
    let queue = Arc::clone(&context.queue);
    let take = Pending::start(move || queue.take().expect("an element"));
    take.must_block_for(Duration::from_millis(100));
    settle();
    context.assert_events_contain(&QueueEvent::AwaitNotEmpty);
    context.assert_events_lack(&QueueEvent::Poll);
  }

  // take must: block until the backing queue is non-empty
  #[test]
  fn take_blocks_until_the_backing_queue_is_non_empty() {
    let context = new_bounded_blocking_queue(1);
    let queue = Arc::clone(&context.queue);
    let take = Pending::start(move || queue.take().expect("an element"));
    settle();
    take.assert_not_completed();
    context.queue.put(String::from("a")).expect("the queue has room");
    assert_eq!(take.result(), "a");
    context.assert_events_in_sequence(&[
      QueueEvent::AwaitNotEmpty,
      QueueEvent::Offer(String::from("a")),
      QueueEvent::Poll,
    ]);
  }

  // take must: check the backing queue size before polling
  #[test]
  fn take_checks_the_backing_queue_size_before_polling() {
    let context = new_bounded_blocking_queue(1);
    let queue = Arc::clone(&context.queue);
    let take = Pending::start(move || queue.take().expect("an element"));
    context.not_empty.await_enrolled(1);
    settle();
    take.assert_not_completed();
    context.not_empty.signal();
    take.must_block_for(Duration::from_millis(100));
    context.assert_events_in_sequence(&[
      QueueEvent::GetSize,
      QueueEvent::AwaitNotEmpty,
      QueueEvent::SignalNotEmpty,
      QueueEvent::GetSize,
      QueueEvent::AwaitNotEmpty,
    ]);
    context.assert_events_lack(&QueueEvent::Poll);
  }

  // offer must: signal notEmpty when the call succeeds
  #[test]
  fn offer_signals_not_empty_when_the_call_succeeds() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer(hello()).is_ok());
    context.assert_events_contain(&QueueEvent::SignalNotEmpty);
  }

  // offer with timeout must: signal notEmpty if the queue is not full
  #[test]
  fn offer_with_timeout_signals_not_empty_if_the_queue_is_not_full() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer_timeout(hello(), Duration::from_millis(100)).is_ok());
    context.assert_events_contain(&QueueEvent::SignalNotEmpty);
  }

  // poll must: poll the backing queue
  #[test]
  fn poll_polls_the_backing_queue() {
    let context = new_bounded_blocking_queue(1);
    assert_eq!(context.queue.poll(), None);
    context.assert_events_contain(&QueueEvent::Poll);
  }

  // poll must: signal notEmpty when an element is removed
  //
  // The original's name says notEmpty, and so does its assertion; the
  // `put` before the `poll` is what signals it.
  #[test]
  fn poll_signals_not_empty_when_an_element_is_removed() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    assert_eq!(context.queue.poll(), Some(hello()));
    context.assert_events_contain(&QueueEvent::SignalNotEmpty);
  }

  // poll with timeout must: not block if the queue is not empty
  #[test]
  fn poll_with_timeout_does_not_block_if_the_queue_is_not_empty() {
    let context = new_bounded_blocking_queue(1);
    context.backing.offer_directly("Hello");
    assert_eq!(context.queue.poll_timeout(Duration::from_secs(86_400)), Some(hello()));
    context.assert_events_contain(&QueueEvent::Poll);
  }

  // poll with timeout must: signal notFull when an element is removed
  #[test]
  fn poll_with_timeout_signals_not_full_when_an_element_is_removed() {
    let context = new_bounded_blocking_queue(1);
    context.backing.offer_directly("Hello");
    assert_eq!(context.queue.poll_timeout(Duration::from_secs(86_400)), Some(hello()));
    context.assert_events_contain(&QueueEvent::SignalNotFull);
  }

  // poll with timeout must: block for at least the timeout if the queue is empty
  #[test]
  fn poll_with_timeout_blocks_for_at_least_the_timeout_if_the_queue_is_empty() {
    let context = new_bounded_blocking_queue(1);
    context.not_empty.manual_time_control();
    let queue = Arc::clone(&context.queue);
    let poll = Pending::start(move || queue.poll_timeout(Duration::from_millis(100)));
    context.not_empty.await_enrolled(1);
    settle();
    poll.assert_not_completed();
    context.not_empty.advance_time(Duration::from_millis(99));
    poll.must_block_for(Duration::from_millis(100));
    context.assert_events_contain(&QueueEvent::AwaitNotEmpty);
  }

  // poll with timeout must: immediately poll the backing queue
  #[test]
  fn poll_with_timeout_immediately_polls_the_backing_queue() {
    let context = new_bounded_blocking_queue(1);
    assert_eq!(context.queue.poll_timeout(Duration::from_millis(100)), None);
    context.assert_events_contain(&QueueEvent::Poll);
  }

  // poll with timeout must: return null if the timeout is exceeded
  #[test]
  fn poll_with_timeout_returns_none_if_the_timeout_is_exceeded() {
    let context = new_bounded_blocking_queue(1);
    assert_eq!(context.queue.poll_timeout(Duration::from_millis(100)), None);
  }

  // poll with timeout must: block for less than the timeout when the queue becomes non-empty
  #[test]
  fn poll_with_timeout_blocks_for_less_than_the_timeout_when_the_queue_becomes_non_empty() {
    let context = new_bounded_blocking_queue(1);
    context.not_empty.manual_time_control();
    let queue = Arc::clone(&context.queue);
    let poll = Pending::start(move || queue.poll_timeout(Duration::from_millis(100)));
    context.not_empty.advance_time(Duration::from_millis(99));
    settle();
    poll.assert_not_completed();
    context.queue.put(hello()).expect("the queue has room");
    assert_eq!(poll.result(), Some(hello()));
    context.assert_events_in_sequence(&[QueueEvent::AwaitNotEmpty, QueueEvent::SignalNotEmpty, QueueEvent::Poll]);
  }

  // remove must: return false when the queue is empty
  #[test]
  fn remove_returns_false_when_the_queue_is_empty() {
    let context = new_bounded_blocking_queue(1);
    assert!(!context.queue.remove(&hello()));
  }

  // remove must: return false when the queue does not contain the element
  #[test]
  fn remove_returns_false_when_the_queue_does_not_contain_the_element() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(String::from("H3llo")).expect("the queue has room");
    assert!(!context.queue.remove(&hello()));
  }

  // remove must: return true if the element was removed
  #[test]
  fn remove_returns_true_if_the_element_was_removed() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    assert!(context.queue.remove(&hello()));
  }

  // remove must: signal notFull when an element is removed
  #[test]
  fn remove_signals_not_full_when_an_element_is_removed() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    assert!(context.queue.remove(&hello()));
    context.assert_events_contain(&QueueEvent::SignalNotFull);
  }

  // contains must: return false when the queue is empty
  #[test]
  fn contains_returns_false_when_the_queue_is_empty() {
    let context = new_bounded_blocking_queue(1);
    assert!(!context.queue.contains(&hello()));
  }

  // contains must: return false when the queue does not contain the element
  #[test]
  fn contains_returns_false_when_the_queue_does_not_contain_the_element() {
    let context = new_bounded_blocking_queue(1);
    context.backing.offer_directly("H3llo");
    assert!(!context.queue.contains(&hello()));
  }

  // contains must: return true if the backing queue contains the element
  #[test]
  fn contains_returns_true_if_the_backing_queue_contains_the_element() {
    let context = new_bounded_blocking_queue(2);
    context.backing.offer_directly("Hello");
    assert!(context.queue.contains(&hello()));
  }

  // peek must: return the first element in the queue
  #[test]
  fn peek_returns_the_first_element_in_the_queue() {
    let context = new_bounded_blocking_queue(2);
    context.backing.offer_directly("Hello");
    assert_eq!(context.queue.peek(), Some(hello()));
  }

  // peek must: not remove from the queue
  #[test]
  fn peek_does_not_remove_from_the_queue() {
    let context = new_bounded_blocking_queue(1);
    context.backing.offer_directly("Hello");
    assert_eq!(context.queue.peek(), Some(hello()));
    assert!(context.backing.elements().iter().any(|tagged| tagged.element() == &hello()));
  }

  // drainTo must: not accept a null argument
  //
  // There is no null: `drain_to` takes a reference, not an `Option`.
  #[test]
  fn drain_to_does_not_accept_a_none_argument() {
    let drain: Drain = TestQueue::drain_to;
    let context = new_bounded_blocking_queue(1);
    assert_eq!(drain(&context.queue, &mut Vec::new()), Ok(0));
  }

  // drainTo must: not accept the source queue as argument
  #[test]
  fn drain_to_does_not_accept_the_source_queue_as_argument() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    let mut source: &TestQueue = &context.queue;
    assert_eq!(context.queue.drain_to(&mut source), Err(QueueDrainError::IntoItself));
    assert_eq!(context.queue.len(), 1, "a refused drain moves nothing");
  }

  // drainTo must: not accept the backing queue as argument
  #[test]
  fn drain_to_does_not_accept_the_backing_queue_as_argument() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    let mut backing = context.backing.clone();
    assert_eq!(context.queue.drain_to(&mut backing), Err(QueueDrainError::IntoBackingQueue));
    assert_eq!(context.queue.len(), 1, "a refused drain moves nothing");
  }

  // containsAll must: return false if the queue contains a subset
  #[test]
  fn contains_all_returns_false_if_the_queue_contains_a_subset() {
    let context = new_bounded_blocking_queue(2);
    let elements = strings(&["Hello", "World"]);
    elements.iter().cloned().for_each(|element| context.queue.put(element).expect("the queue has room"));
    assert!(!context.queue.contains_all(&strings(&["Pekko", "Hello", "World"])));
  }

  // containsAll must: returns true if the queue contains exactly all elements
  #[test]
  fn contains_all_returns_true_if_the_queue_contains_exactly_all_elements() {
    let context = new_bounded_blocking_queue(2);
    let elements = strings(&["Hello", "World"]);
    elements.iter().cloned().for_each(|element| context.queue.put(element).expect("the queue has room"));
    assert!(context.queue.contains_all(&elements));
  }

  // containsAll must: returns true if the queue contains more elements
  #[test]
  fn contains_all_returns_true_if_the_queue_contains_more_elements() {
    let context = new_bounded_blocking_queue(3);
    let elements = strings(&["Hello", "World"]);
    elements.iter().cloned().for_each(|element| context.queue.put(element).expect("the queue has room"));
    context.queue.put(String::from("Pekko")).expect("the queue has room");
    assert!(context.queue.contains_all(&elements));
  }

  // removeAll must: remove all elements from the argument collection
  #[test]
  fn remove_all_removes_all_elements_from_the_argument_collection() {
    let context = new_bounded_blocking_queue(3);
    let elements = strings(&["Hello", "World"]);
    elements.iter().cloned().for_each(|element| context.queue.put(element).expect("the queue has room"));
    context.queue.put(String::from("Pekko")).expect("the queue has room");
    assert!(context.queue.remove_all(&elements));
    assert_eq!(context.queue.remaining_capacity(), 2);
    assert_eq!(context.queue.poll().as_deref(), Some("Pekko"));
  }

  // removeAll must: return false if no elements were removed
  #[test]
  fn remove_all_returns_false_if_no_elements_were_removed() {
    let context = new_bounded_blocking_queue(1);
    let elements = strings(&["Hello", "World"]);
    context.queue.put(String::from("Pekko")).expect("the queue has room");
    assert!(!context.queue.remove_all(&elements));
    assert_eq!(context.queue.poll().as_deref(), Some("Pekko"));
  }

  // retainAll must: remove all elements not in the argument collection
  #[test]
  fn retain_all_removes_all_elements_not_in_the_argument_collection() {
    let context = new_bounded_blocking_queue(3);
    let elements = strings(&["Hello", "World"]);
    elements.iter().cloned().for_each(|element| context.queue.put(element).expect("the queue has room"));
    context.queue.put(String::from("Pekko")).expect("the queue has room");
    assert!(context.queue.retain_all(&elements));
    assert_eq!(context.queue.remaining_capacity(), 1);
    let mut remaining = context.queue.to_vec();
    assert!(!remaining.contains(&String::from("Pekko")));
    remaining.sort();
    assert_eq!(remaining, elements);
  }

  // retainAll must: return false if no elements were removed
  #[test]
  fn retain_all_returns_false_if_no_elements_were_removed() {
    let context = new_bounded_blocking_queue(2);
    let elements = strings(&["Hello", "World", "Pekko"]);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.put(String::from("World")).expect("the queue has room");
    assert!(!context.queue.retain_all(&elements));
    let remaining = context.queue.to_vec();
    assert!(remaining.contains(&hello()) && remaining.contains(&String::from("World")));
  }

  // iterator must: not any elements if the queue is empty
  #[test]
  fn iterator_has_no_elements_if_the_queue_is_empty() {
    let context = new_bounded_blocking_queue(1);
    assert!(!context.queue.iterator().has_next());
  }

  // iterator must: disallow remove() before calling next()
  #[test]
  fn iterator_disallows_remove_before_calling_next() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.put(String::from("Pekko")).expect("the queue has room");
    let mut iterator = context.queue.iterator();
    assert_eq!(iterator.remove(), Err(QueueIteratorError::NothingToRemove));
    assert_eq!(context.queue.len(), 2);
  }

  // iterator must: disallow two subsequent remove()s
  #[test]
  fn iterator_disallows_two_subsequent_removes() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.put(String::from("Pekko")).expect("the queue has room");
    let mut iterator = context.queue.iterator();
    assert_eq!(iterator.next(), Some(hello()));
    assert_eq!(iterator.remove(), Ok(()));
    assert_eq!(iterator.remove(), Err(QueueIteratorError::NothingToRemove));
    assert_eq!(context.queue.to_vec(), strings(&["Pekko"]));
  }

  // Not a case of the original. Its iterator looks through the backing queue
  // for the very object that `next` returned (`BoundedBlockingQueue.scala:265-276`),
  // so it does not matter who put the object there.
  #[test]
  fn iterator_removes_the_element_it_returned_though_it_went_into_the_backing_queue_directly() {
    let context = new_bounded_blocking_queue(4);
    context.queue.put(hello()).expect("the queue has room");
    context.backing.offer_directly("Hello");
    context.backing.offer_directly("Pekko");
    let from_the_backing_queue = context.backing.elements()[1].clone();
    let is_still_there =
      || context.backing.elements().iter().any(|element| element.is_same_as(&from_the_backing_queue));
    assert!(is_still_there());

    let mut iterator = context.queue.iterator();
    assert_eq!((iterator.next(), iterator.next()), (Some(hello()), Some(hello())));
    assert_eq!(iterator.remove(), Ok(()));

    assert!(!is_still_there(), "the iterator removes the second element, not the first one, which is equal to it");
    assert_eq!(context.queue.to_vec(), strings(&["Hello", "Pekko"]));
  }

  // The original's other 21 cases, which the cases above the module run
  // against the mailbox queues, run here against `BoundedBlockingQueue` too.

  // Constructor must: accept an empty backing Queue
  #[test]
  fn constructor_accepts_an_empty_backing_queue() {
    let queue = BoundedBlockingQueue::<String, _>::new(
      capacity(10),
      VecDeque::new(),
      &SpinLockFactory,
      &CondvarQueueConditionFactory,
    )
    .expect("a new backing queue is empty");
    assert_eq!(queue.len(), 0);
  }

  // put must: reject null elements
  //
  // The original refuses `null` because `poll` answers an empty queue with
  // `null`. Here an element may itself be `None`, and `poll` answers an empty
  // queue with the outer `None`: the empty marker and an element never meet.
  #[test]
  fn put_never_takes_the_empty_marker_for_an_element() {
    let queue = BoundedBlockingQueue::<Option<String>, _>::new(
      NonZeroUsize::MIN,
      VecDeque::new(),
      &SpinLockFactory,
      &CondvarQueueConditionFactory,
    )
    .expect("a new backing queue is empty");
    assert_eq!(queue.poll(), None, "an empty queue answers the outer None");
    queue.put(None).expect("the queue has room");
    assert_eq!(queue.poll(), Some(None), "the element None comes back inside Some");
    assert_eq!(queue.poll(), None);
  }

  // put must: call the backing queue if not full
  #[test]
  fn put_calls_the_backing_queue_if_not_full() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.put(String::from("World")).expect("the queue has room");
    context.assert_events_in_sequence(&[QueueEvent::Offer(hello()), QueueEvent::Offer(String::from("World"))]);
  }

  // put must: block when the queue is full
  #[test]
  fn put_blocks_when_the_queue_is_full() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer(String::from("1")).is_ok());
    let queue = Arc::clone(&context.queue);
    let put = Pending::start(move || queue.put(String::from("2")));
    put.must_block_for(Duration::from_millis(100));
    context.assert_events_in_sequence(&[QueueEvent::Offer(String::from("1")), QueueEvent::AwaitNotFull]);
    context.assert_events_lack(&QueueEvent::Offer(String::from("2")));
  }

  // put must: block until the backing queue has space
  #[test]
  fn put_blocks_until_the_backing_queue_has_space() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer(String::from("a")).is_ok());
    let queue = Arc::clone(&context.queue);
    let put = Pending::start(move || queue.put(String::from("b")));
    settle();
    put.assert_not_completed();
    assert_eq!(context.queue.take().as_deref(), Ok("a"));
    put.result().expect("the backing queue takes the element");
    context.assert_events_in_sequence(&[
      QueueEvent::Offer(String::from("a")),
      QueueEvent::Poll,
      QueueEvent::Offer(String::from("b")),
    ]);
  }

  // put must: check the backing queue size before offering
  #[test]
  fn put_checks_the_backing_queue_size_before_offering() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer(String::from("a")).is_ok());
    let queue = Arc::clone(&context.queue);
    let put = Pending::start(move || queue.put(String::from("b")));
    context.not_full.await_enrolled(1);
    settle();
    put.assert_not_completed();
    context.not_full.signal();
    put.must_block_for(Duration::from_millis(100));
    context.assert_events_in_sequence(&[
      QueueEvent::Offer(String::from("a")),
      QueueEvent::AwaitNotFull,
      QueueEvent::SignalNotFull,
      QueueEvent::GetSize,
      QueueEvent::AwaitNotFull,
    ]);
    context.assert_events_lack(&QueueEvent::Offer(String::from("b")));
  }

  // take must: call the backing queue if not empty
  #[test]
  fn take_calls_the_backing_queue_if_not_empty() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    assert_eq!(context.queue.take(), Ok(hello()));
    context.assert_events_in_sequence(&[QueueEvent::Offer(hello()), QueueEvent::Poll]);
  }

  // take must: signal notFull when taking an element
  #[test]
  fn take_signals_not_full_when_taking_an_element() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    assert_eq!(context.queue.take(), Ok(hello()));
    context.assert_events_contain(&QueueEvent::SignalNotFull);
  }

  // offer must: reject null elements
  #[test]
  fn offer_never_takes_the_empty_marker_for_an_element() {
    let queue = BoundedBlockingQueue::<Option<String>, _>::new(
      NonZeroUsize::MIN,
      VecDeque::new(),
      &SpinLockFactory,
      &CondvarQueueConditionFactory,
    )
    .expect("a new backing queue is empty");
    assert_eq!(queue.offer(None), Ok(()));
    assert_eq!(queue.peek(), Some(None), "the element None is not the empty marker");
    assert_eq!(queue.poll(), Some(None));
    assert_eq!(queue.peek(), None);
  }

  // offer must: not block if the queue is full
  #[test]
  fn offer_does_not_block_if_the_queue_is_full() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer(hello()).is_ok());
    assert_eq!(context.queue.offer(String::from("World")), Err(QueueOfferError::Full(String::from("World"))));
    context.assert_events_lack(&QueueEvent::Offer(String::from("World")));
  }

  // offer must: call the backing queue if not full
  #[test]
  fn offer_calls_the_backing_queue_if_not_full() {
    let context = new_bounded_blocking_queue(2);
    assert!(context.queue.offer(hello()).is_ok());
    assert!(context.queue.offer(String::from("World")).is_ok());
    context.assert_events_in_sequence(&[QueueEvent::Offer(hello()), QueueEvent::Offer(String::from("World"))]);
  }

  // offer with timeout must: not block if the queue is not full
  #[test]
  fn offer_with_timeout_does_not_block_if_the_queue_is_not_full() {
    let context = new_bounded_blocking_queue(1);
    assert!(context.queue.offer_timeout(hello(), Duration::from_millis(100)).is_ok());
    context.assert_events_contain(&QueueEvent::Offer(hello()));
  }

  // offer with timeout must: block for at least the timeout if the queue is full
  #[test]
  fn offer_with_timeout_blocks_for_at_least_the_timeout_if_the_queue_is_full() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    context.not_full.manual_time_control();
    let queue = Arc::clone(&context.queue);
    let offer = Pending::start(move || queue.offer_timeout(String::from("World"), Duration::from_millis(100)));
    context.not_full.await_enrolled(1);
    settle();
    offer.assert_not_completed();
    context.not_full.advance_time(Duration::from_millis(99));
    offer.must_block_for(Duration::from_millis(100));
    context.assert_events_lack(&QueueEvent::Offer(String::from("World")));
  }

  // offer with timeout must: return false if the timeout is exceeded
  #[test]
  fn offer_with_timeout_returns_false_if_the_timeout_is_exceeded() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    assert_eq!(
      context.queue.offer_timeout(String::from("World"), Duration::from_millis(100)),
      Err(QueueOfferError::Full(String::from("World")))
    );
    context.assert_events_lack(&QueueEvent::Offer(String::from("World")));
  }

  // offer with timeout must: block for less than the timeout when the queue becomes not full
  #[test]
  fn offer_with_timeout_blocks_for_less_than_the_timeout_when_the_queue_becomes_not_full() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    context.not_full.manual_time_control();
    let queue = Arc::clone(&context.queue);
    let offer = Pending::start(move || queue.offer_timeout(String::from("World"), Duration::from_millis(100)));
    context.not_full.advance_time(Duration::from_millis(99));
    settle();
    offer.assert_not_completed();
    assert_eq!(context.queue.take(), Ok(hello()));
    assert_eq!(offer.result(), Ok(()));
    context.assert_events_in_sequence(&[
      QueueEvent::AwaitNotFull,
      QueueEvent::SignalNotFull,
      QueueEvent::Offer(String::from("World")),
    ]);
  }

  // offer with timeout must: check the backing queue size before offering
  #[test]
  fn offer_with_timeout_checks_the_backing_queue_size_before_offering() {
    let context = new_bounded_blocking_queue(1);
    context.queue.put(hello()).expect("the queue has room");
    let queue = Arc::clone(&context.queue);
    let offer = Pending::start(move || queue.offer_timeout(String::from("World"), Duration::from_secs(1000 * 86_400)));
    context.not_full.await_enrolled(1);
    settle();
    offer.assert_not_completed();
    context.not_full.signal();
    offer.must_block_for(Duration::from_millis(100));
    context.assert_events_in_sequence(&[
      QueueEvent::GetSize,
      QueueEvent::AwaitNotFull,
      QueueEvent::SignalNotFull,
      QueueEvent::GetSize,
      QueueEvent::AwaitNotFull,
    ]);
    context.assert_events_lack(&QueueEvent::Offer(String::from("World")));
  }

  // poll must: return null when the queue is empty
  #[test]
  fn poll_returns_none_when_the_queue_is_empty() {
    let context = new_bounded_blocking_queue(1);
    assert_eq!(context.queue.poll(), None);
  }

  // poll must: return the first element inserted
  #[test]
  fn poll_returns_the_first_element_inserted() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.put(String::from("World")).expect("the queue has room");
    assert_eq!(context.queue.poll(), Some(hello()));
  }

  // clear must: remove all elements from the backing queue
  #[test]
  fn clear_removes_all_elements_from_the_backing_queue() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.clear();
    assert_eq!(context.backing.elements().len(), 0);
  }

  // drainTo must: remove all elements from the queue
  #[test]
  fn drain_to_removes_all_elements_from_the_queue() {
    let context = new_bounded_blocking_queue(2);
    context.queue.put(hello()).expect("the queue has room");
    context.queue.put(String::from("World")).expect("the queue has room");
    let mut target: VecDeque<String> = VecDeque::new();
    assert_eq!(context.queue.drain_to(&mut target), Ok(2));
    assert_eq!(context.queue.remaining_capacity(), 2);
  }

  // drainTo must: add all elements to the target collection
  #[test]
  fn drain_to_adds_all_elements_to_the_target_collection() {
    let context = new_bounded_blocking_queue(2);
    let elements = strings(&["Hello", "World"]);
    elements.iter().cloned().for_each(|element| context.queue.put(element).expect("the queue has room"));
    let mut target: Vec<String> = Vec::new();
    assert_eq!(context.queue.drain_to(&mut target), Ok(2));
    target.sort();
    assert_eq!(target, elements);
  }
}
