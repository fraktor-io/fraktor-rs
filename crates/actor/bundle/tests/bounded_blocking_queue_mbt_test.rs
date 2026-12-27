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

//! Replays `bounded_blocking_queue_contract.qnt` on the bounded blocking queue.

// Replays the runs of `../kernel/specs/interface/bounded_blocking_queue_contract.qnt` (#1385) from the
// fixture `bounded_blocking_queue_traces.json` (written by
// scripts/quint_run_fixtures.py) on a real `BoundedBlockingQueue`.
//
// Each `put` and `take` of a run runs on a thread of its own, since it may
// wait; `offer`, `poll`, `clear`, and the signals from outside run on the
// replay's thread. The spec's `wakePutter` and `wakeTaker` steps are what a
// woken thread does by itself, so the replay makes no call for them. It
// compares the queue with a state of the run once every thread has returned
// or waits on a condition, which is where the run's state has no woken
// waiter. The conditions count their enrolled waiters for that.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  cell::Cell,
  collections::{BTreeMap, VecDeque},
  fmt,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Condvar, Mutex},
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  collections::bounded_blocking_queue::{BackingQueue, BoundedBlockingQueue, PriorityBackingQueue, Tagged},
  dispatch::message_queue::{BoundedPriorityQueue, MessagePriority, MessageQueue},
  message::{Envelope, Message},
  sync::SpinLockFactory,
};
use fraktor_actor_port::{ConditionTicket, QueueCondition, QueueConditionFactory};
use serde::Deserialize;

use std::mem;
use std::num::NonZeroUsize;
const CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1);
// How long the replay waits for the threads to settle.
const SETTLE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct CountingWaiters {
  next: u64,
  enrolled: VecDeque<u64>,
  timed: VecDeque<u64>,
  signalled: Vec<u64>,
  expired: Vec<u64>,
}

impl CountingWaiters {
  fn take(list: &mut Vec<u64>, ticket: u64) -> bool {
    let Some(at) = list.iter().position(|id| *id == ticket) else {
      return false;
    };
    list.swap_remove(at);
    true
  }
}

// A condition that tracks enrolled waiters in FIFO order and lets the replay
// expire a specific timed waiter (even behind an unbounded waiter) without
// waking or removing earlier waiters.
#[derive(Default)]
struct CountingCondition {
  waiters: Mutex<CountingWaiters>,
  wakeup: Condvar,
}

impl CountingCondition {
  fn waiting(&self) -> usize {
    self.waiters.lock().unwrap().enrolled.len()
  }

  fn timed_waiting(&self) -> usize {
    self.waiters.lock().unwrap().timed.len()
  }

  fn expire_timed(&self) {
    let mut waiters = self.waiters.lock().unwrap();
    let ticket = waiters.timed.pop_front().expect("a timed waiter is parked");
    waiters.enrolled.retain(|id| *id != ticket);
    waiters.expired.push(ticket);
    drop(waiters);
    self.wakeup.notify_all();
  }
}

impl QueueCondition for CountingCondition {
  fn enroll(&self) -> ConditionTicket {
    let mut waiters = self.waiters.lock().unwrap();
    let ticket = waiters.next;
    waiters.next = ticket.wrapping_add(1);
    waiters.enrolled.push_back(ticket);
    ConditionTicket::new(ticket)
  }

  fn await_signal(&self, ticket: ConditionTicket) {
    let mut waiters = self.waiters.lock().unwrap();
    while !CountingWaiters::take(&mut waiters.signalled, ticket.value()) {
      waiters = self.wakeup.wait(waiters).unwrap();
    }
  }

  fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration {
    let id = ticket.value();
    let mut waiters = self.waiters.lock().unwrap();
    if waiters.enrolled.contains(&id) && !waiters.timed.contains(&id) {
      waiters.timed.push_back(id);
    }
    loop {
      if CountingWaiters::take(&mut waiters.signalled, id) {
        waiters.timed.retain(|timed| *timed != id);
        return timeout;
      }
      if CountingWaiters::take(&mut waiters.expired, id) {
        return Duration::ZERO;
      }
      waiters = self.wakeup.wait(waiters).unwrap();
    }
  }

  fn signal(&self) {
    let mut waiters = self.waiters.lock().unwrap();
    if let Some(ticket) = waiters.enrolled.pop_front() {
      waiters.timed.retain(|id| *id != ticket);
      waiters.signalled.push(ticket);
      drop(waiters);
      self.wakeup.notify_all();
    }
  }

  fn signal_all(&self) {
    let mut waiters = self.waiters.lock().unwrap();
    if waiters.enrolled.is_empty() {
      return;
    }
    let enrolled = mem::take(&mut waiters.enrolled);
    waiters.timed.clear();
    waiters.signalled.extend(enrolled);
    drop(waiters);
    self.wakeup.notify_all();
  }
}

struct Shared(Arc<CountingCondition>);

impl QueueCondition for Shared {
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

// A value of a run, whose equality panics while `PANICKY` is set on the
// calling thread (the spec's `panickingRemove`). Its order is the value's.
#[derive(Clone, Copy, Debug, Eq, PartialOrd, Ord)]
struct Value(i64);

thread_local! {
  static PANICKY: Cell<bool> = const { Cell::new(false) };
}

impl PartialEq for Value {
  fn eq(&self, other: &Self) -> bool {
    assert!(!PANICKY.with(Cell::get), "the element equality panics");
    self.0 == other.0
  }
}

// The backing queues the queue replays run on: the FIFO one, and the
// priority one of the mailboxes, whose order is FIFO here because each run's
// values rise.
trait Backing: BackingQueue<Tagged<Value>> + Send + 'static {
  fn empty() -> Self;
}

impl Backing for VecDeque<Tagged<Value>> {
  fn empty() -> Self {
    VecDeque::new()
  }
}

impl Backing for PriorityBackingQueue<Tagged<Value>> {
  fn empty() -> Self {
    PriorityBackingQueue::stable()
  }
}

type Fifo = VecDeque<Tagged<Value>>;
type Prioritized = PriorityBackingQueue<Tagged<Value>>;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  queue: Vec<i64>,
  parked_putters: Vec<i64>,
  woken_putters: Vec<i64>,
  parked_takers: Vec<i64>,
  woken_takers: Vec<i64>,
  received: Vec<(i64, i64)>,
  last_polled: i64,
  last_offer_accepted: bool,
  last_removed: bool,
  last_peeked: i64,
  last_drained: Vec<i64>,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  queue: Vec<i64>,
  parked_putters: Vec<i64>,
  parked_takers: Vec<i64>,
  received: BTreeMap<i64, i64>,
  last_polled: i64,
  last_offer_accepted: bool,
  last_removed: bool,
  last_peeked: i64,
  last_drained: Vec<i64>,
}

impl Row {
  fn settled(&self) -> bool {
    self.woken_putters.is_empty() && self.woken_takers.is_empty()
  }

  fn expected(&self) -> Observed {
    let mut parked_putters = self.parked_putters.clone();
    parked_putters.sort_unstable();
    let mut parked_takers = self.parked_takers.clone();
    parked_takers.sort_unstable();
    Observed {
      queue: self.queue.clone(),
      parked_putters,
      parked_takers,
      received: self.received.iter().copied().collect(),
      last_polled: self.last_polled,
      last_offer_accepted: self.last_offer_accepted,
      last_removed: self.last_removed,
      last_peeked: self.last_peeked,
      last_drained: self.last_drained.clone(),
    }
  }
}

enum Departure {
  // The threads did not settle: one neither returned nor waits.
  Unsettled { index: usize, action: String },
  State { index: usize, action: String, expected: Box<Observed>, observed: Box<Observed> },
}

impl fmt::Display for Departure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Unsettled { index, action } => write!(f, "step {index} ({action}): the threads did not settle"),
      | Self::State { index, action, expected, observed } => {
        write!(f, "step {index} ({action}): the run expects {expected:?}, the queue shows {observed:?}")
      },
    }
  }
}

type PutterHandle = JoinHandle<Option<bool>>;
type TakerHandle = JoinHandle<(bool, Option<i64>)>;

struct World<B: Backing> {
  queue: Arc<BoundedBlockingQueue<Value, B>>,
  not_empty: Arc<CountingCondition>,
  not_full: Arc<CountingCondition>,
  putters: Vec<(i64, bool, PutterHandle)>,
  takers: Vec<(i64, bool, TakerHandle)>,
  received: BTreeMap<i64, i64>,
  next_value: i64,
  next_taker: i64,
  last_polled: i64,
  last_offer_accepted: bool,
  last_removed: bool,
  last_peeked: i64,
  last_drained: Vec<i64>,
}

impl<B: Backing> World<B> {
  fn new() -> Self {
    let not_empty = Arc::new(CountingCondition::default());
    let not_full = Arc::new(CountingCondition::default());
    let queue = BoundedBlockingQueue::with_conditions(
      CAPACITY,
      B::empty(),
      &SpinLockFactory,
      Box::new(Shared(Arc::clone(&not_empty))),
      Box::new(Shared(Arc::clone(&not_full))),
    )
    .expect("a new backing queue is empty");
    Self {
      queue: Arc::new(queue),
      not_empty,
      not_full,
      putters: Vec::new(),
      takers: Vec::new(),
      received: BTreeMap::new(),
      next_value: 0,
      next_taker: 0,
      last_polled: -1,
      last_offer_accepted: false,
      last_removed: false,
      last_peeked: -1,
      last_drained: Vec::new(),
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" | "wakePutter" | "wakeTaker" => {},
      | "putElement" => {
        let value = self.next_value;
        self.next_value += 1;
        let queue = Arc::clone(&self.queue);
        self.putters.push((
          value,
          false,
          thread::spawn(move || {
            queue.put(Value(value)).expect("the backing queue takes every element");
            None
          }),
        ));
      },
      | "offerTimeout" => {
        let value = self.next_value;
        self.next_value += 1;
        let queue = Arc::clone(&self.queue);
        self.putters.push((
          value,
          true,
          thread::spawn(move || Some(queue.offer_timeout(Value(value), PUSH_TIME_OUT).is_ok())),
        ));
      },
      | "offerTimeoutExpires" => self.not_full.expire_timed(),
      | "takeElement" => {
        let taker = self.next_taker;
        self.next_taker += 1;
        let queue = Arc::clone(&self.queue);
        self.takers.push((taker, false, thread::spawn(move || (false, Some(queue.take().expect("an element").0)))));
      },
      | "pollTimeout" => {
        let taker = self.next_taker;
        self.next_taker += 1;
        let queue = Arc::clone(&self.queue);
        self.takers.push((taker, true, thread::spawn(move || (true, queue.poll_timeout(PUSH_TIME_OUT).map(|v| v.0)))));
      },
      | "pollTimeoutExpires" => self.not_empty.expire_timed(),
      | "offer" => {
        let value = self.next_value;
        self.next_value += 1;
        self.last_offer_accepted = self.queue.offer(Value(value)).is_ok();
      },
      // `offer(e, timeout)` with no time left: it checks the size first.
      | "lateRetry" => {
        let value = self.next_value;
        self.next_value += 1;
        self.last_offer_accepted = self.queue.offer_timeout(Value(value), Duration::ZERO).is_ok();
      },
      | "panickingRemove" => {
        PANICKY.with(|panicky| panicky.set(true));
        let removed = panic::catch_unwind(AssertUnwindSafe(|| self.queue.remove(&Value(-1))));
        PANICKY.with(|panicky| panicky.set(false));
        assert!(removed.is_err(), "the element equality panics inside the removal");
      },
      | "removeElement" => {
        let target = self.queue.to_vec().last().copied().unwrap_or(Value(-1));
        self.last_removed = self.queue.remove(&target);
      },
      | "removeMissing" => self.last_removed = self.queue.remove(&Value(-1)),
      | "peekElement" => self.last_peeked = self.queue.peek().map_or(-1, |value| value.0),
      | "drainAll" => self.drain_to(None),
      | "drainOne" => self.drain_to(Some(1)),
      | "drainZero" => self.drain_to(Some(0)),
      | "pollElement" => self.last_polled = self.queue.poll().map_or(-1, |value| value.0),
      | "clear" => self.queue.clear(),
      | "signalNotFullFromOutside" => self.not_full.signal(),
      | "signalNotEmptyFromOutside" => self.not_empty.signal(),
      | other => panic!("the replay has no call for `{other}`"),
    }
  }

  fn drain_to(&mut self, max_elements: Option<usize>) {
    let mut target = Vec::new();
    match max_elements {
      | Some(max) => {
        self.queue.drain_to_max(&mut target, max).expect("a vector takes every element");
      },
      | None => {
        self.queue.drain_to(&mut target).expect("a vector takes every element");
      },
    }
    self.last_drained = target.into_iter().map(|value| value.0).collect();
  }

  // Joins the threads that returned, and answers whether every other one
  // waits on a condition (with timed waiters registered in `timed`).
  fn settled(&mut self) -> bool {
    let (done, waiting): (Vec<_>, Vec<_>) = self.putters.drain(..).partition(|(_, _, handle)| handle.is_finished());
    self.putters = waiting;
    for (_, _, handle) in done {
      if let Some(accepted) = handle.join().expect("a putter returned") {
        self.last_offer_accepted = accepted;
      }
    }
    let (done, waiting): (Vec<_>, Vec<_>) = self.takers.drain(..).partition(|(_, _, handle)| handle.is_finished());
    self.takers = waiting;
    for (taker, _, handle) in done {
      let (timed, polled) = handle.join().expect("a taker returned");
      if let Some(value) = polled {
        self.received.insert(taker, value);
      }
      if timed {
        self.last_polled = polled.unwrap_or(-1);
      }
    }
    let timed_putters = self.putters.iter().filter(|(_, timed, _)| *timed).count();
    let timed_takers = self.takers.iter().filter(|(_, timed, _)| *timed).count();
    self.putters.len() == self.not_full.waiting()
      && self.takers.len() == self.not_empty.waiting()
      && timed_putters == self.not_full.timed_waiting()
      && timed_takers == self.not_empty.timed_waiting()
  }

  fn settle(&mut self) -> bool {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(SETTLE);
    while Instant::now() < deadline {
      if self.settled() {
        return true;
      }
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
    false
  }

  fn observe(&self) -> Observed {
    let mut parked_putters: Vec<i64> = self.putters.iter().map(|(value, _, _)| *value).collect();
    parked_putters.sort_unstable();
    let mut parked_takers: Vec<i64> = self.takers.iter().map(|(taker, _, _)| *taker).collect();
    parked_takers.sort_unstable();
    Observed {
      queue: self.queue.to_vec().into_iter().map(|value| value.0).collect(),
      parked_putters,
      parked_takers,
      received: self.received.clone(),
      last_polled: self.last_polled,
      last_offer_accepted: self.last_offer_accepted,
      last_removed: self.last_removed,
      last_peeked: self.last_peeked,
      last_drained: self.last_drained.clone(),
    }
  }
}

impl<B: Backing> Drop for World<B> {
  // Lets every waiting thread return, so that no thread outlives the run.
  fn drop(&mut self) {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(SETTLE);
    while !(self.putters.is_empty() && self.takers.is_empty()) && Instant::now() < deadline {
      if !self.putters.is_empty() {
        self.queue.clear();
      }
      if !self.takers.is_empty() {
        let _refused = self.queue.offer(Value(-1));
      }
      self.settled();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
  }
}

// What a replay drives: the queue itself, or a mailbox's queue through the
// mailbox's protocol.
trait Replayed {
  fn apply(&mut self, action: &str);
  fn settle(&mut self) -> bool;
  fn observe(&self) -> Observed;
}

impl<B: Backing> Replayed for World<B> {
  fn apply(&mut self, action: &str) {
    World::apply(self, action);
  }

  fn settle(&mut self) -> bool {
    World::settle(self)
  }

  fn observe(&self) -> Observed {
    World::observe(self)
  }
}

fn replay(rows: &[Row]) -> Result<(), Departure> {
  replay_on(rows, World::<Fifo>::new())
}

fn replay_on_priority(rows: &[Row]) -> Result<(), Departure> {
  replay_on(rows, World::<Prioritized>::new())
}

fn replay_on(rows: &[Row], mut world: impl Replayed) -> Result<(), Departure> {
  for (index, row) in rows.iter().enumerate() {
    world.apply(&row.action);
    if !row.settled() {
      continue;
    }
    if !world.settle() {
      return Err(Departure::Unsettled { index, action: row.action.clone() });
    }
    let observed = world.observe();
    if observed != row.expected() {
      return Err(Departure::State {
        index,
        action: row.action.clone(),
        expected: Box::new(row.expected()),
        observed: Box::new(observed),
      });
    }
  }
  Ok(())
}

// --- The same runs through the protocol of a mailbox (#1385) ---
//
// `BoundedPriorityQueue` is the queue of `BoundedPriorityMailbox`. A mailbox
// offers inside its gate with `enqueue`, waits for room outside it with
// `wait_for_room`, and offers again; it takes with `dequeue`, and closes with
// `drain` and then `wake_waiting_senders`. The replay drives those calls: a
// `put` is a sender that offers until the queue takes its envelope, a `take`
// and a `poll` are a `dequeue`, and a `clear` is a `drain` and a wake. A
// mailbox's consumer never waits for a message, so the replay takes only the
// runs in which no taker waits. Each envelope carries its value as its
// priority: the values rise along a run, so the priority order is the order
// of arrival, and `classify` reads a value back.

const MAILBOX_RUNS: [&str; 9] = [
  "putThenTakeTest",
  "putBlocksUntilTakeTest",
  "offerRefusesWhenFullTest",
  "pollWakesPutterTest",
  "wokenPutterChecksAgainTest",
  "clearWakesPutterTest",
  "puttersWakeInEnrolmentOrderTest",
  "lateRetryTakesRoomTest",
  "lateRetryGivesUpWhenFullTest",
];
// Longer than any run waits, so that a sender never gives up.
const PUSH_TIME_OUT: Duration = Duration::from_secs(30);

// Hands the queue its two conditions, notEmpty first, as the queue asks for
// them.
struct HandedConditions(Mutex<VecDeque<Arc<CountingCondition>>>);

impl QueueConditionFactory for HandedConditions {
  fn new_condition(&self) -> Box<dyn QueueCondition> {
    Box::new(Shared(self.0.lock().unwrap().pop_front().expect("the queue asks for two conditions")))
  }
}

fn value_priority(message: &Message) -> MessagePriority {
  let value = message.downcast_ref::<i64>().expect("an i64 value");
  MessagePriority::new(i32::try_from(*value).expect("a small value"))
}

fn value_of(queue: &BoundedPriorityQueue, envelope: Envelope) -> (i64, Envelope) {
  let classified = queue.classify(envelope);
  (i64::from(classified.priority().rank()), classified.into_envelope())
}

// Envelopes to the user guardian of a system driven by hand, which has no
// mailbox, so the boundary hands them back.
struct Envelopes {
  system: ActorSystem,
  recipient: ActorRef,
}

impl Envelopes {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let system = ActorSystem::new("BoundedPriorityQueueMbt", boundary);
    let recipient = system.guardian();
    Self { system, recipient }
  }

  fn envelope(&self, value: i64) -> Envelope {
    Envelope::new(self.recipient.clone(), Message::new(value), self.system.dead_letters())
  }
}

// A sender of a mailbox: offers, and waits for room while the queue refuses.
fn send(queue: &BoundedPriorityQueue, mut envelope: Envelope) {
  let mut spent = Duration::ZERO;
  loop {
    match queue.enqueue(envelope) {
      | Ok(()) => return,
      | Err(refused) => envelope = refused,
    }
    assert!(queue.wait_for_room(&mut spent), "the sender waited out its push time-out");
  }
}

struct MailboxWorld {
  envelopes: Envelopes,
  queue: Arc<BoundedPriorityQueue>,
  not_full: Arc<CountingCondition>,
  putters: Vec<(i64, JoinHandle<()>)>,
  received: BTreeMap<i64, i64>,
  next_value: i64,
  next_taker: i64,
  last_polled: i64,
  last_offer_accepted: bool,
}

impl MailboxWorld {
  fn new() -> Self {
    let not_empty = Arc::new(CountingCondition::default());
    let not_full = Arc::new(CountingCondition::default());
    let conditions = HandedConditions(Mutex::new(VecDeque::from([not_empty, Arc::clone(&not_full)])));
    let queue = BoundedPriorityQueue::new(value_priority, CAPACITY, PUSH_TIME_OUT, &SpinLockFactory, &conditions);
    Self {
      envelopes: Envelopes::new(),
      queue: Arc::new(queue),
      not_full,
      putters: Vec::new(),
      received: BTreeMap::new(),
      next_value: 0,
      next_taker: 0,
      last_polled: -1,
      last_offer_accepted: false,
    }
  }

  fn dequeue(&self) -> Option<i64> {
    self.queue.dequeue().map(|envelope| value_of(&self.queue, envelope).0)
  }

  fn settled(&mut self) -> bool {
    let (done, waiting): (Vec<_>, Vec<_>) = self.putters.drain(..).partition(|(_, handle)| handle.is_finished());
    self.putters = waiting;
    for (_, handle) in done {
      handle.join().expect("a sender returned");
    }
    self.putters.len() == self.not_full.waiting()
  }
}

impl Replayed for MailboxWorld {
  fn apply(&mut self, action: &str) {
    match action {
      | "init" | "wakePutter" => {},
      | "putElement" => {
        let value = self.next_value;
        self.next_value += 1;
        let envelope = self.envelopes.envelope(value);
        let queue = Arc::clone(&self.queue);
        self.putters.push((value, thread::spawn(move || send(&queue, envelope))));
      },
      | "takeElement" => {
        let taker = self.next_taker;
        self.next_taker += 1;
        let value = self.dequeue().expect("the mailbox's consumer never waits for a message");
        self.received.insert(taker, value);
      },
      | "offer" => {
        let value = self.next_value;
        self.next_value += 1;
        self.last_offer_accepted = self.queue.enqueue(self.envelopes.envelope(value)).is_ok();
      },
      // A sender refused while the queue was full, whose push time-out is up
      // by now, asks the queue for room once more and offers again when told
      // to, as a mailbox does after a refused offer.
      | "lateRetry" => {
        let value = self.next_value;
        self.next_value += 1;
        let envelope = self.envelopes.envelope(value);
        let mut spent = PUSH_TIME_OUT;
        self.last_offer_accepted = self.queue.wait_for_room(&mut spent) && self.queue.enqueue(envelope).is_ok();
      },
      | "pollElement" => self.last_polled = self.dequeue().unwrap_or(-1),
      | "clear" => {
        drop(self.queue.drain());
        self.queue.wake_waiting_senders();
      },
      | "signalNotFullFromOutside" => {
        assert!(self.putters.len() <= 1, "a wake of every sender stands for a signal only with one waiting");
        self.queue.wake_waiting_senders();
      },
      | other => panic!("the mailbox replay has no call for `{other}`"),
    }
  }

  fn settle(&mut self) -> bool {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(SETTLE);
    while Instant::now() < deadline {
      if self.settled() {
        return true;
      }
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
    false
  }

  // Reads the queue by draining it and offering the envelopes back, in the
  // order `dequeue` gives them. No sender waits for room at the moment
  // unless the queue is full, and the offers fill it as it was.
  fn observe(&self) -> Observed {
    let mut queue = Vec::new();
    for envelope in self.queue.drain() {
      let (value, envelope) = value_of(&self.queue, envelope);
      queue.push(value);
      assert!(self.queue.enqueue(envelope).is_ok(), "the drained envelope fits again");
    }
    let mut parked_putters: Vec<i64> = self.putters.iter().map(|(value, _)| *value).collect();
    parked_putters.sort_unstable();
    Observed {
      queue,
      parked_putters,
      parked_takers: Vec::new(),
      received: self.received.clone(),
      last_polled: self.last_polled,
      last_offer_accepted: self.last_offer_accepted,
      last_removed: false,
      last_peeked: -1,
      last_drained: Vec::new(),
    }
  }
}

impl Drop for MailboxWorld {
  // Lets every waiting sender return, so that no thread outlives the run.
  fn drop(&mut self) {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(SETTLE);
    while !self.putters.is_empty() && Instant::now() < deadline {
      drop(self.queue.drain());
      self.queue.wake_waiting_senders();
      self.settled();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
  }
}

fn mailbox_runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  runs(json).into_iter().filter(|(name, _)| MAILBOX_RUNS.contains(name)).collect()
}

// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  put_then_take_test: Option<Vec<Row>>,
  put_blocks_until_take_test: Option<Vec<Row>>,
  take_blocks_until_put_test: Option<Vec<Row>>,
  offer_refuses_when_full_test: Option<Vec<Row>>,
  poll_wakes_putter_test: Option<Vec<Row>>,
  woken_putter_checks_again_test: Option<Vec<Row>>,
  woken_taker_checks_again_test: Option<Vec<Row>>,
  clear_wakes_putter_test: Option<Vec<Row>>,
  putters_wake_in_enrolment_order_test: Option<Vec<Row>>,
  takers_wake_in_enrolment_order_test: Option<Vec<Row>>,
  late_retry_takes_room_test: Option<Vec<Row>>,
  late_retry_gives_up_when_full_test: Option<Vec<Row>>,
  panicking_remove_keeps_elements_test: Option<Vec<Row>>,
  offer_timeout_accepts_and_wakes_taker_test: Option<Vec<Row>>,
  offer_timeout_expires_when_full_test: Option<Vec<Row>>,
  offer_timeout_expires_behind_put_test: Option<Vec<Row>>,
  offer_timeout_wakes_on_room_test: Option<Vec<Row>>,
  poll_timeout_takes_and_wakes_putter_test: Option<Vec<Row>>,
  poll_timeout_expires_when_empty_test: Option<Vec<Row>>,
  poll_timeout_expires_behind_take_test: Option<Vec<Row>>,
  poll_timeout_wakes_on_put_test: Option<Vec<Row>>,
  remove_wakes_putter_and_handles_missing_test: Option<Vec<Row>>,
  peek_preserves_queue_test: Option<Vec<Row>>,
  drain_to_moves_fifo_and_wakes_putter_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the bounded blocking queue traces");
  [
    ("putThenTakeTest", runs.put_then_take_test),
    ("putBlocksUntilTakeTest", runs.put_blocks_until_take_test),
    ("takeBlocksUntilPutTest", runs.take_blocks_until_put_test),
    ("offerRefusesWhenFullTest", runs.offer_refuses_when_full_test),
    ("pollWakesPutterTest", runs.poll_wakes_putter_test),
    ("wokenPutterChecksAgainTest", runs.woken_putter_checks_again_test),
    ("wokenTakerChecksAgainTest", runs.woken_taker_checks_again_test),
    ("clearWakesPutterTest", runs.clear_wakes_putter_test),
    ("puttersWakeInEnrolmentOrderTest", runs.putters_wake_in_enrolment_order_test),
    ("takersWakeInEnrolmentOrderTest", runs.takers_wake_in_enrolment_order_test),
    ("lateRetryTakesRoomTest", runs.late_retry_takes_room_test),
    ("lateRetryGivesUpWhenFullTest", runs.late_retry_gives_up_when_full_test),
    ("panickingRemoveKeepsElementsTest", runs.panicking_remove_keeps_elements_test),
    ("offerTimeoutAcceptsAndWakesTakerTest", runs.offer_timeout_accepts_and_wakes_taker_test),
    ("offerTimeoutExpiresWhenFullTest", runs.offer_timeout_expires_when_full_test),
    ("offerTimeoutExpiresBehindPutTest", runs.offer_timeout_expires_behind_put_test),
    ("offerTimeoutWakesOnRoomTest", runs.offer_timeout_wakes_on_room_test),
    ("pollTimeoutTakesAndWakesPutterTest", runs.poll_timeout_takes_and_wakes_putter_test),
    ("pollTimeoutExpiresWhenEmptyTest", runs.poll_timeout_expires_when_empty_test),
    ("pollTimeoutExpiresBehindTakeTest", runs.poll_timeout_expires_behind_take_test),
    ("pollTimeoutWakesOnPutTest", runs.poll_timeout_wakes_on_put_test),
    ("removeWakesPutterAndHandlesMissingTest", runs.remove_wakes_putter_and_handles_missing_test),
    ("peekPreservesQueueTest", runs.peek_preserves_queue_test),
    ("drainToMovesFifoAndWakesPutterTest", runs.drain_to_moves_fifo_and_wakes_putter_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn bounded_blocking_queue_replays_the_runs() {
  let runs = runs(include_str!("bounded_blocking_queue_traces.json"));
  assert_eq!(runs.len(), 24, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure}");
    }
  }
}

// The step at which a mutant's run first leaves the positive run of the same
// name: the first settled step whose action or state the positive run does
// not have there, settled. The queue follows the positive run, so the replay
// of the mutant departs exactly there.
fn first_divergence(mutant: &[Row], positive: &[Row]) -> usize {
  mutant
    .iter()
    .enumerate()
    .find(|(index, row)| {
      row.settled()
        && !positive
          .get(*index)
          .is_some_and(|kept| kept.action == row.action && kept.settled() && kept.expected() == row.expected())
    })
    .map(|(index, _)| index)
    .expect("a mutant's run leaves the positive run")
}

// Checks that the replay of a mutant's run departs at the step the mutant
// first changes, and, where the positive run is settled at that step, shows
// the positive run's state there.
fn assert_departs_where_the_mutant_does(
  mutant: &str,
  run: &str,
  rows: &[Row],
  positive: &[(&'static str, Vec<Row>)],
  outcome: Result<(), Departure>,
) {
  let kept = &positive.iter().find(|(name, _)| *name == run).expect("the positive run of the same name").1;
  let expected_index = first_divergence(rows, kept);
  match outcome {
    | Err(Departure::State { index, action, observed, .. }) => {
      assert_eq!(
        (index, action.as_str()),
        (expected_index, rows[expected_index].action.as_str()),
        "{mutant} {run}: departs at another step"
      );
      if let Some(kept_row) =
        kept.get(index).filter(|kept_row| kept_row.action == rows[index].action && kept_row.settled())
      {
        assert_eq!(*observed, kept_row.expected(), "{mutant} {run}: the queue does not show the positive run's state");
      }
    },
    | Err(departure) => panic!("{mutant} {run}: departs elsewhere: {departure}"),
    | Ok(()) => panic!("{mutant} {run}: the queue follows the mutant"),
  }
}

const MUTANT_FIXTURES: [(&str, &str); 11] = [
  ("signal_dropped", include_str!("bounded_blocking_queue_signal_dropped_traces.json")),
  ("poll_no_signal", include_str!("bounded_blocking_queue_poll_no_signal_traces.json")),
  ("put_no_signal", include_str!("bounded_blocking_queue_put_no_signal_traces.json")),
  ("no_recheck", include_str!("bounded_blocking_queue_no_recheck_traces.json")),
  ("gives_up_at_deadline", include_str!("bounded_blocking_queue_gives_up_at_deadline_traces.json")),
  ("panic_empties", include_str!("bounded_blocking_queue_panic_empties_traces.json")),
  ("offer_timeout_no_signal", include_str!("bounded_blocking_queue_offer_timeout_no_signal_traces.json")),
  ("poll_timeout_no_signal", include_str!("bounded_blocking_queue_poll_timeout_no_signal_traces.json")),
  ("remove_no_signal", include_str!("bounded_blocking_queue_remove_no_signal_traces.json")),
  ("peek_removes", include_str!("bounded_blocking_queue_peek_removes_traces.json")),
  ("drain_no_signal", include_str!("bounded_blocking_queue_drain_no_signal_traces.json")),
];

#[test]
fn bounded_blocking_queue_rejects_each_mutant() {
  let positive = runs(include_str!("bounded_blocking_queue_traces.json"));
  for (mutant, json) in MUTANT_FIXTURES {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      // The queue wakes the waiter, or makes it check the size again, where
      // the mutant does not: the state departs, and the threads settle.
      let outcome = replay(&rows);
      assert_departs_where_the_mutant_does(mutant, run, &rows, &positive, outcome);
    }
  }
}

#[test]
fn bounded_priority_queue_replays_the_runs_through_the_mailbox_protocol() {
  let runs = mailbox_runs(include_str!("bounded_blocking_queue_traces.json"));
  assert_eq!(runs.len(), MAILBOX_RUNS.len(), "the fixture holds every run the mailbox replays");
  for (run, rows) in runs {
    if let Err(departure) = replay_on(&rows, MailboxWorld::new()) {
      panic!("{run}: {departure}");
    }
  }
}

#[test]
fn bounded_priority_queue_rejects_each_mutant_through_the_mailbox_protocol() {
  let positive = runs(include_str!("bounded_blocking_queue_traces.json"));
  for (mutant, json) in [
    ("signal_dropped", include_str!("bounded_blocking_queue_signal_dropped_traces.json")),
    ("poll_no_signal", include_str!("bounded_blocking_queue_poll_no_signal_traces.json")),
    ("no_recheck", include_str!("bounded_blocking_queue_no_recheck_traces.json")),
    ("gives_up_at_deadline", include_str!("bounded_blocking_queue_gives_up_at_deadline_traces.json")),
  ] {
    let runs = mailbox_runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs the mailbox replays");
    for (run, rows) in runs {
      let outcome = replay_on(&rows, MailboxWorld::new());
      assert_departs_where_the_mutant_does(mutant, run, &rows, &positive, outcome);
    }
  }
}

// The same runs on the priority backing queue of the mailboxes, where a
// removal whose equality panics used to drop the elements.
#[test]
fn bounded_blocking_queue_replays_the_runs_on_a_priority_backing_queue() {
  let runs = runs(include_str!("bounded_blocking_queue_traces.json"));
  assert_eq!(runs.len(), 24, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay_on_priority(&rows) {
      panic!("{run}: {departure}");
    }
  }
}

#[test]
fn bounded_blocking_queue_on_a_priority_backing_queue_rejects_each_mutant() {
  let positive = runs(include_str!("bounded_blocking_queue_traces.json"));
  for (mutant, json) in MUTANT_FIXTURES {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      let outcome = replay_on_priority(&rows);
      assert_departs_where_the_mutant_does(mutant, run, &rows, &positive, outcome);
    }
  }
}
