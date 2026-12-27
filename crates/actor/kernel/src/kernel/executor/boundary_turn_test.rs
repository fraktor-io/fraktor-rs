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

//! What may hold up a thread that reads the boundary of its system (#2628).
//!
//! A reader takes an envelope out of the boundary and puts it into the list of
//! work in one turn, and every other reader waits for its own turn without a
//! limit. The tests stop real threads wherever the code they run calls out of
//! the system, which may take any time there, and look at what the others can
//! do meanwhile.
//!
//! What the library tells a guardian comes through the boundary when the
//! callers drive the system. The pool of a system takes it at once (#2395), and
//! only what a caller's own transport posts waits at the boundary there.

use super::pooled_ticket_test::{executor_on, executor_with, HeldPool};
use super::*;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::dispatch::{Dispatchers, Throughput};
use crate::kernel::tests::{finishes_within, StdLockFactory};
use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::any::Any;
use core::cell::RefCell;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

const REFUSED: &str = "registerForExecution was rejected twice!";

/// Where a reader is. A thread stops at each place but `Waiting`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
  /// Reads nothing.
  Out,
  /// Waits for its turn.
  Waiting,
  /// Has its turn and is about to look into the boundary.
  Reading,
  /// Has taken the envelope with this number, which is in no list yet.
  Carrying(i64),
  /// Offers the pool a ticket for its envelope.
  Offering,
  /// Tells the subscribers that the pool has refused the ticket.
  Reporting,
  /// Wakes who waits for work in a system without a pool.
  Waking,
  /// Drops the envelope that the closed list has refused.
  Dropping,
}

/// How a reader talks with the test.
struct Line {
  stops: Sender<Place>,
  answers: Receiver<bool>,
}

thread_local! {
  static LINE: RefCell<Option<Line>> = const { RefCell::new(None) };
}

/// Stops a reader at `place` until the test answers it. Any other thread goes
/// on without an answer, and so does a reader whose test is over.
fn ask(place: Place) -> Option<bool> {
  LINE.with_borrow(|line| {
    let line = line.as_ref()?;
    line.stops.send(place).ok()?;
    line.answers.recv().ok()
  })
}

/// A signal that stops the reader who raises it.
struct SteppedSignal;

impl WakeSignal for SteppedSignal {
  fn notify(&self) {
    ask(Place::Waking);
  }

  fn wait(&self, _max: Duration) -> bool {
    false
  }
}

/// A boundary that stops a reader before it looks for an envelope and again
/// once it has one.
#[derive(Default)]
struct SteppedBoundary {
  envelopes: Mutex<VecDeque<Envelope>>,
  signal: Option<Arc<dyn WakeSignal>>,
}

impl ShardBoundary for SteppedBoundary {
  fn post(&self, envelope: Envelope) {
    self.envelopes.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    ask(Place::Reading);
    let envelope = self.envelopes.lock().unwrap().pop_front()?;
    ask(Place::Carrying(number_of(&envelope)));
    Some(envelope)
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.envelopes.lock().unwrap().is_empty()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.signal.clone()
  }

  fn close(&self) {}
}

/// A pool without threads that stops a reader and takes its ticket if the test
/// says so. It refuses every ticket once it is shut down.
#[derive(Clone, Default)]
struct SteppedPool {
  held: HeldPool,
  shut_down: Arc<AtomicBool>,
}

impl DispatcherExecutor for SteppedPool {
  fn execute(&self, ticket: Runnable) -> Result<(), ExecutionFailure> {
    if ask(Place::Offering).unwrap_or(true) && !self.shut_down.load(Ordering::SeqCst) {
      self.held.execute(ticket)
    } else {
      Err(RejectedExecution::new(ticket).into())
    }
  }

  fn shutdown(&self) {
    self.shut_down.store(true, Ordering::SeqCst);
  }
}

impl DispatcherExecutorFactory for SteppedPool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// Counts the refusals it is told of, and stops the reader that tells it.
struct SteppedSink(Arc<AtomicUsize>);

impl EventSink for SteppedSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.message() == Some(REFUSED) {
      self.0.fetch_add(1, Ordering::SeqCst);
      ask(Place::Reporting);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A message that writes its number down when it is dropped, after it has
/// stopped the reader that drops it.
struct Numbered {
  number: i64,
  dropped: Arc<Mutex<Vec<i64>>>,
}

impl Drop for Numbered {
  fn drop(&mut self) {
    ask(Place::Dropping);
    self.dropped.lock().unwrap().push(self.number);
  }
}

/// Returns the number of the message of `envelope`.
fn number_of(envelope: &Envelope) -> i64 {
  envelope.message().downcast_ref::<Numbered>().expect("the test numbers its messages").number
}

/// A thread that reads the boundary once whenever the test asks it to.
struct Reader {
  turn: usize,
  place: Place,
  stops: Receiver<Place>,
  answers: Option<Sender<bool>>,
  handle: Option<JoinHandle<()>>,
}

impl Reader {
  fn spawn(executor: &Arc<Executor>, prefer_await: bool) -> Self {
    let executor = Arc::clone(executor);
    let (stops_tx, stops) = channel();
    let (answers, answers_rx) = channel();
    let (turn_tx, turn) = channel();
    let handle = thread::spawn(move || {
      turn_tx.send(executor.effective_context_key().saturating_add(1)).unwrap();
      LINE.set(Some(Line { stops: stops_tx, answers: answers_rx }));
      while ask(Place::Out).is_some() {
        if prefer_await && !executor.boundary.has_pending() && !executor.manual.has_runnable() {
          let _waited = executor.await_envelope(POLL_SLICE);
        } else {
          executor.run_one();
        }
      }
    });
    let turn = turn.recv().unwrap();
    assert_eq!(stops.recv(), Ok(Place::Out));
    Self { turn, place: Place::Out, stops, answers: Some(answers), handle: Some(handle) }
  }

  fn answer(&self, answer: bool) {
    self.answers.as_ref().expect("the test goes on").send(answer).unwrap();
  }
}

/// A system and the two threads that read its boundary. The test moves each
/// from place to place. When the test is over, a thread that has stopped goes
/// on to its end.
pub(super) struct Readers {
  readers: [Reader; 2],
  executor: Arc<Executor>,
  boundary: Arc<SteppedBoundary>,
  pool: HeldPool,
  reports: Arc<AtomicUsize>,
  dropped: Arc<Mutex<Vec<i64>>>,
  posted: i64,
}

/// The system runs on a pool.
impl Default for Readers {
  fn default() -> Self {
    let boundary = Arc::new(SteppedBoundary::default());
    let pool = SteppedPool::default();
    let factory = Arc::new(pool.clone());
    let executor = executor_on("BoundaryTurn", &boundary, factory, Throughput::new(5), Arc::new(StdLockFactory));
    while pool.held.run_next() {}
    executor.run_until_idle();
    Self::of(executor, boundary, pool.held)
  }
}

impl Readers {
  /// The system runs on a pool, with reader 0 calling `await_envelope` when
  /// no work is already queued (#2649).
  pub(super) fn with_await_envelope() -> Self {
    let boundary = Arc::new(SteppedBoundary::default());
    let pool = SteppedPool::default();
    let factory = Arc::new(pool.clone());
    let executor = executor_on("BoundaryTurnAwait", &boundary, factory, Throughput::new(5), Arc::new(StdLockFactory));
    while pool.held.run_next() {}
    executor.run_until_idle();
    Self::of_with(executor, boundary, pool.held, [true, false])
  }

  /// The two threads drive the system themselves, because it has no pool.
  fn without_a_pool() -> Self {
    let boundary = Arc::new(SteppedBoundary { signal: Some(Arc::new(SteppedSignal)), ..SteppedBoundary::default() });
    let executor = executor_with("BoundaryTurn", &boundary, Dispatchers::with_defaults(), Arc::new(StdLockFactory));
    executor.run_until_idle();
    Self::of(executor, boundary, HeldPool::default())
  }

  fn of(executor: Arc<Executor>, boundary: Arc<SteppedBoundary>, pool: HeldPool) -> Self {
    Self::of_with(executor, boundary, pool, [false, false])
  }

  fn of_with(executor: Arc<Executor>, boundary: Arc<SteppedBoundary>, pool: HeldPool, prefer_await: [bool; 2]) -> Self {
    let reports = Arc::new(AtomicUsize::new(0));
    executor.set_event_sink(Arc::new(SteppedSink(Arc::clone(&reports))));
    let readers = [Reader::spawn(&executor, prefer_await[0]), Reader::spawn(&executor, prefer_await[1])];
    Self { readers, executor, boundary, pool, reports, dropped: Arc::default(), posted: 0 }
  }

  fn next_message(&mut self) -> Numbered {
    self.posted += 1;
    Numbered { number: self.posted, dropped: Arc::clone(&self.dropped) }
  }

  /// Puts an envelope with the next number for a sink reference on the
  /// boundary itself, as a caller's own transport does.
  pub(super) fn post(&mut self) {
    let message = Message::new(self.next_message());
    let recipient = self.executor.dead_letters();
    let sender = recipient.no_sender();
    self.boundary.post(Envelope::new(recipient, message, sender));
  }

  /// Tells `/system` the next number through the boundary.
  fn tell(&mut self) {
    self.post();
  }

  /// Lets `reader` go on with `answer`, and returns where it is then.
  pub(super) fn go(&mut self, reader: usize, answer: bool) -> Place {
    self.readers[reader].answer(answer);
    self.follow(reader);
    let other = 1 - reader;
    if self.place(other) == Place::Waiting {
      self.follow(other);
    }
    self.place(reader)
  }

  /// Finds out where `reader` is.
  ///
  /// A thread that waits for its turn stops nowhere, so the test cannot hear
  /// of it. Only a reader that begins may wait, and it does so as long as the
  /// turn is the other one's, who stands still meanwhile.
  fn follow(&mut self, reader: usize) {
    const MOMENT: Duration = Duration::from_millis(2);
    let limit = dilated(Duration::from_secs(30));
    let begins = matches!(self.place(reader), Place::Out | Place::Waiting);
    let mut waited = Duration::ZERO;
    let place = loop {
      match self.readers[reader].stops.recv_timeout(MOMENT) {
        | Ok(place) => break place,
        | Err(RecvTimeoutError::Disconnected) => panic!("reader {reader} has died"),
        | Err(RecvTimeoutError::Timeout) if begins && self.turn() == Some(1 - reader) => break Place::Waiting,
        | Err(RecvTimeoutError::Timeout) => {
          waited += MOMENT;
          assert!(waited < limit, "reader {reader} went on from {:?} and has stopped nowhere", self.place(reader));
        },
      }
    };
    self.readers[reader].place = place;
  }

  /// Lets `reader` offer its ticket, and all that are offered again with it,
  /// to a pool that takes them if it `accepts`. Returns where it is then.
  pub(super) fn offer(&mut self, reader: usize, accepts: bool) -> Place {
    assert_eq!(self.place(reader), Place::Offering);
    while self.go(reader, accepts) == Place::Offering {}
    self.place(reader)
  }

  /// Runs a ticket on the calling thread, and returns the numbers it handled.
  pub(super) fn deliver(&self) -> Vec<i64> {
    let before = self.dropped.lock().unwrap().len();
    assert!(self.pool.run_next(), "the pool holds a ticket");
    self.dropped.lock().unwrap()[before..].to_vec()
  }

  /// Closes the system on the calling thread.
  pub(super) fn end(&self) {
    self.executor.force_release();
  }

  pub(super) fn place(&self, reader: usize) -> Place {
    self.readers[reader].place
  }

  /// Returns the reader whose turn it is.
  pub(super) fn turn(&self) -> Option<usize> {
    let turn = self.executor.boundary_poll_owner.load(Ordering::SeqCst);
    (turn != 0).then(|| self.readers.iter().position(|reader| reader.turn == turn).expect("only the readers read"))
  }

  /// Returns the number of the message that was sent last, or 0.
  pub(super) fn posted(&self) -> i64 {
    self.posted
  }

  /// Returns the numbers waiting at the boundary.
  pub(super) fn waiting(&self) -> Vec<i64> {
    self.boundary.envelopes.lock().unwrap().iter().map(number_of).collect()
  }

  /// Returns the numbers in the list of work, or `None` once it has closed.
  pub(super) fn listed(&self) -> Option<Vec<i64>> {
    self.executor.manual.envelopes_for_replay(number_of)
  }

  /// Returns how many tickets the pool holds.
  pub(super) fn tickets(&self) -> usize {
    self.pool.tasks.lock().unwrap().len()
  }

  /// Returns how many refused tickets are still owed to the pool.
  pub(super) fn owed(&self) -> usize {
    self.executor.manual.pool().expect("the system has a pool").parked_counts().iter().map(|(_, kept)| kept).sum()
  }

  /// Returns how many refusals the subscribers were told of.
  pub(super) fn reports(&self) -> usize {
    self.reports.load(Ordering::SeqCst)
  }
}

impl Drop for Readers {
  fn drop(&mut self) {
    for reader in &mut self.readers {
      drop(reader.answers.take());
    }
    for reader in &mut self.readers {
      let joined = reader.handle.take().map(JoinHandle::join);
      if !thread::panicking() {
        assert!(matches!(joined, Some(Ok(()))), "a reader has failed");
      }
    }
  }
}

/// Moves `reader` through `places`, one answer each.
fn walk(readers: &mut Readers, reader: usize, places: &[Place]) {
  for place in places {
    assert_eq!(readers.go(reader, true), *place, "reader {reader}");
  }
}

/// An executor may take its time over a ticket, or wait for what the other
/// thread does. The other thread goes on and even has its ticket taken first,
/// and the envelopes still arrive in the order in which they were sent.
#[test]
fn another_thread_reads_while_the_pool_is_asked_to_take_a_ticket() {
  let mut readers = Readers::default();
  readers.post();
  readers.post();
  walk(&mut readers, 0, &[Place::Reading, Place::Carrying(1), Place::Offering]);

  walk(&mut readers, 1, &[Place::Reading, Place::Carrying(2), Place::Offering, Place::Out]);

  walk(&mut readers, 0, &[Place::Out]);
  assert_eq!([readers.deliver(), readers.deliver()], [[1], [2]]);
}

/// A subscriber may wait for a lock that the other thread holds, as a logger
/// waits for the standard output.
#[test]
fn another_thread_reads_while_a_refusal_is_reported() {
  let mut readers = Readers::default();
  readers.post();
  readers.post();
  walk(&mut readers, 0, &[Place::Reading, Place::Carrying(1), Place::Offering]);
  assert_eq!(readers.offer(0, false), Place::Reporting);

  walk(&mut readers, 1, &[Place::Reading, Place::Carrying(2), Place::Offering]);
  assert_eq!(readers.offer(1, true), Place::Out);

  walk(&mut readers, 0, &[Place::Out]);
  assert_eq!(readers.reports(), 1, "the refusal of a system that is open is reported");
  assert_eq!([readers.deliver(), readers.deliver()], [[1], [2]], "the refused ticket was handed over again");
}

/// The first envelope in the list wakes who waits for work. The signal for it
/// comes with the boundary, so it is code from outside as well. The other
/// thread finds the envelope in the list meanwhile, and delivers it.
#[test]
fn another_thread_reads_while_a_waiting_caller_is_woken() {
  let mut readers = Readers::without_a_pool();
  readers.tell();
  walk(&mut readers, 0, &[Place::Reading, Place::Carrying(1), Place::Waking]);

  walk(&mut readers, 1, &[Place::Reading, Place::Dropping, Place::Out]);

  walk(&mut readers, 0, &[Place::Out]);
}

/// The system closes before the envelope is in the list. The list refuses it,
/// and what the envelope carries is dropped after the turn.
#[test]
fn another_thread_reads_while_a_refused_envelope_is_dropped() {
  let mut readers = Readers::without_a_pool();
  readers.tell();
  walk(&mut readers, 0, &[Place::Reading, Place::Carrying(1)]);
  readers.end();
  walk(&mut readers, 0, &[Place::Dropping]);

  walk(&mut readers, 1, &[Place::Reading, Place::Out]);

  walk(&mut readers, 0, &[Place::Out]);
}

/// The system closes before the pool answers. Its envelope is gone with the
/// list, so nobody is told that the pool has refused the ticket.
#[test]
fn a_ticket_that_a_closed_system_refuses_is_not_reported() {
  let mut readers = Readers::default();
  readers.post();
  walk(&mut readers, 0, &[Place::Reading, Place::Carrying(1), Place::Offering]);
  readers.end();

  assert_eq!(readers.offer(0, true), Place::Out);

  assert_eq!(readers.reports(), 0);
}

/// The second reader waits until the envelope of the first is in the list, or
/// it could overtake that envelope.
#[test]
fn a_reader_waits_while_another_one_carries_an_envelope() {
  let mut readers = Readers::default();
  readers.post();
  readers.post();
  walk(&mut readers, 0, &[Place::Reading, Place::Carrying(1)]);

  walk(&mut readers, 1, &[Place::Waiting]);
  assert_eq!(readers.waiting(), [2], "the second envelope is still at the boundary");

  walk(&mut readers, 0, &[Place::Offering]);
  assert_eq!(readers.place(1), Place::Reading, "the turn is the second reader's");
  assert_eq!(readers.listed().as_deref(), Some([1].as_slice()));
}

/// A boundary that drives its system while it is read.
struct DrivesWhenRead(Mutex<Weak<Executor>>);

impl ShardBoundary for DrivesWhenRead {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    let system = mem::take(&mut *self.0.lock().unwrap());
    if let Some(executor) = system.upgrade() {
      executor.run_one();
    }
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

/// The same context comes back while it has the turn. It goes on, because it
/// would wait for itself.
#[test]
fn a_reader_does_not_wait_for_itself() {
  finishes_within(dilated(Duration::from_secs(30)), "a read inside a read", || {
    let boundary = Arc::new(DrivesWhenRead(Mutex::default()));
    let factory = Arc::new(HeldPool::default());
    let executor = executor_on("ReadInsideRead", &boundary, factory, Throughput::new(5), Arc::new(StdLockFactory));
    *boundary.0.lock().unwrap() = Arc::downgrade(&executor);

    assert!(!executor.run_one());

    assert!(boundary.0.lock().unwrap().upgrade().is_none(), "the boundary has driven the system");
  });
}

/// A caller waiting in `await_envelope` on a boundary without a wake signal
/// holds the boundary turn until its envelope enters the list, so a concurrent
/// `run_one` cannot overtake it (#2649).
#[test]
fn await_envelope_keeps_guardian_order_against_run_one() {
  let mut readers = Readers::with_await_envelope();
  // Reader 0 enters `await_envelope` while the boundary is empty and waits in `poll_within`.
  walk(&mut readers, 0, &[Place::Reading]);
  readers.post();
  readers.post();
  // Reader 0 takes envelope 1 and stops before queuing it.
  walk(&mut readers, 0, &[Place::Carrying(1)]);

  // Reader 1 calls `run_one` and must wait for the boundary turn.
  walk(&mut readers, 1, &[Place::Waiting]);
  assert_eq!(readers.waiting(), [2], "the second envelope must stay at the boundary");

  // Reader 0 queues envelope 1 and releases the turn before offering to the pool.
  walk(&mut readers, 0, &[Place::Offering]);
  assert_eq!(readers.place(1), Place::Reading, "the turn passes to reader 1 before reader 0 offers");
  assert_eq!(readers.listed().as_deref(), Some([1].as_slice()));

  // Reader 1 takes envelope 2 and queues it after 1.
  walk(&mut readers, 1, &[Place::Carrying(2), Place::Offering]);
  assert_eq!(readers.listed().as_deref(), Some([1, 2].as_slice()));
}

/// `await_envelope` releases the boundary turn before dropping a refused
/// envelope, so another reader does not wait on user `Drop` code (#2628, #2649).
#[test]
fn await_envelope_releases_turn_before_dropping_refused_envelope() {
  let mut readers = Readers::with_await_envelope();
  walk(&mut readers, 0, &[Place::Reading]);
  readers.post();
  walk(&mut readers, 0, &[Place::Carrying(1)]);
  readers.end();
  walk(&mut readers, 0, &[Place::Dropping]);

  // Reader 1 can take the turn and read the empty boundary while reader 0 is in Drop.
  walk(&mut readers, 1, &[Place::Reading, Place::Out]);
}
