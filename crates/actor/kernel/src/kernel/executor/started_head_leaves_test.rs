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

//! A pool head that has started leaves its parent while a forced end closes the system
//! (#3144).
//!
//! [`Race`] has a thread for each side. Both are real calls: one creates a pool that is
//! refused on a message held during its start, and the other one is
//! [`Executor::force_release`]. A thread stops at places of its call where it holds no lock
//! of the system, so a test decides how the two mix.

use super::creation_window_test::{collect_dead_letters, Letters};
use super::pooled_ticket_test::{pooled_executor, HeldPool};
use super::*;
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::routing::{Resizer, Routee};
use crate::kernel::tests::StdLockFactory;
use alloc::boxed::Box;
use core::cell::RefCell;
use fraktor_actor_port::sync::RawLock;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::OnceLock;
use std::thread_local;

/// Whether the call of a thread has come to a place.
type Place = Box<dyn Fn() -> bool + Send>;

/// What a thread of [`Race`] does at its next place: it says that it is there and waits.
struct Stops {
  places: VecDeque<Place>,
  arrived: Sender<()>,
  go_on: Receiver<()>,
}

impl Stops {
  /// Waits for the test. A test that has gone lets the thread run to its end.
  fn wait(&mut self) {
    if self.arrived.send(()).is_err() || self.go_on.recv().is_err() {
      self.places.clear();
    }
  }
}

thread_local! {
  /// The places where this thread still stops.
  static STOPS: RefCell<Option<Stops>> = const { RefCell::new(None) };
  /// How many locks of the system this thread holds.
  static HELD: Cell<usize> = const { Cell::new(0) };
}

/// Stops this thread if `is_there` finds it at its next place. The places are out of
/// their slot meanwhile, because they take locks themselves.
fn stop_if(is_there: impl FnOnce(&mut VecDeque<Place>) -> bool) {
  assert_eq!(HELD.get(), 0, "a thread that waits holds no lock");
  let Some(mut stops) = STOPS.take() else { return };
  if is_there(&mut stops.places) {
    stops.wait();
  }
  STOPS.set(Some(stops));
}

fn look_around() {
  if HELD.get() > 0 {
    return;
  }
  stop_if(|places| {
    let is_there = places.front().is_some_and(|place| place());
    if is_there {
      drop(places.pop_front());
    }
    is_there
  });
}

/// Makes locks before and after which a thread looks whether it has to stop.
struct StoppingLocks;

impl LockFactory for StoppingLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(StoppingLock(StdLockFactory.new_lock()))
  }
}

struct StoppingLock(Box<dyn RawLock>);

/// Counts a lock while this thread may hold it, also when the section panics.
struct Held;

impl Held {
  fn new() -> Self {
    HELD.set(HELD.get() + 1);
    Self
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    HELD.set(HELD.get() - 1);
  }
}

// SAFETY: the inner lock keeps the contract. A thread stops before and after the section,
// while this call does not hold the lock.
unsafe impl RawLock for StoppingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    look_around();
    let held = Held::new();
    self.0.lock(section);
    drop(held);
    look_around();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    look_around();
    let held = Held::new();
    let was_free = self.0.try_lock(section);
    drop(held);
    look_around();
    was_free
  }
}

/// One thread of [`Race`].
struct Side {
  arrived: Receiver<()>,
  go_on: Option<Sender<()>>,
  thread: Option<thread::JoinHandle<()>>,
}

impl Side {
  /// Starts `call` on a thread that stops at `places`.
  fn new(places: Vec<Place>, call: impl FnOnce() + Send + 'static) -> Self {
    let ((arrives, arrived), (go_on, goes_on)) = (channel(), channel());
    let stops = Stops { places: places.into(), arrived: arrives, go_on: goes_on };
    let thread = thread::spawn(move || {
      STOPS.set(Some(stops));
      call();
      drop(STOPS.take());
    });
    Self { arrived, go_on: Some(go_on), thread: Some(thread) }
  }

  /// Waits until the thread stops. At the end of its call it is joined.
  fn arrive(&mut self) {
    if self.arrived.recv().is_err() {
      self.finish();
    }
  }

  /// Lets the thread go on to its next place.
  fn go_on(&mut self) {
    if let Some(go_on) = &self.go_on {
      go_on.send(()).expect("the thread waits");
      self.arrive();
    }
  }

  fn has_finished(&self) -> bool {
    self.thread.is_none()
  }

  /// Lets the thread run to the end of its call.
  fn finish(&mut self) {
    drop(self.go_on.take());
    if let Some(thread) = self.thread.take() {
      let outcome = thread.join();
      assert!(outcome.is_ok() || thread::panicking(), "the call of the thread returns");
    }
  }
}

/// Sends its pool a message while the pool starts, stops when the pool routes it, and fails.
struct FailsOnHeldMessage {
  parent: ActorRef,
  /// The pool head, once it is about to leave. The head holds this resizer.
  leaving: Arc<OnceLock<WeakActorRef>>,
}

impl Resizer for FailsOnHeldMessage {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    if message_counter == 0 {
      return Ok(true);
    }
    let head = self.parent.child_by_name("pool").expect("the parent holds the head");
    self.leaving.set(head.downgrade()).ok().expect("one message is held");
    stop_if(|_| true);
    Err(ActorError::message("the resizer fails (expected)"))
  }

  /// The parent does not hold the pool yet, so its routee is the way to it
  /// (`dungeon/Children.scala:321, 348`).
  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let [Routee::ActorRef(routee)] = current_routees else {
      panic!("the pool has one routee while it starts: {current_routees:?}");
    };
    let pool = routee.actor_node().and_then(|node| node.parent().upgrade()).expect("the head of the routee");
    pool.tell("held", pool.no_sender());
    Ok(0)
  }
}

/// A started pool head that leaves its parent, and a forced end of its system.
///
/// The end stops when it has closed the routes, when it has taken `orphaned_stopping`, and
/// when it has walked the tree and closed nobody yet. The head stops before it is
/// recorded, when it is recorded, and when its parent does not hold it any more.
pub(super) struct Race {
  pub(super) executor: Arc<Executor>,
  pub(super) parent: ActorRef,
  pub(super) head: ActorRef,
  pub(super) routee: ActorRef,
  /// Is in `orphaned_stopping` until the end takes what is there.
  marker: ActorRef,
  letters: Letters,
  _bus: EventStreamBus,
  end: Option<Side>,
  leave: Side,
}

impl Race {
  /// The head has started, and the message that makes it leave is about to throw.
  pub(super) fn new() -> Self {
    let pool = HeldPool::default();
    let executor = pooled_executor("HeadLeaves", &Arc::new(ChannelBoundary::new()), &pool, Arc::new(StoppingLocks));
    let (bus, letters) = collect_dead_letters(&executor);
    let parent = executor.try_spawn_user(Props::empty(), Some("parent")).unwrap();
    let marker = executor.try_spawn_user(Props::empty(), Some("marker")).unwrap();
    while pool.run_next() {}
    executor.inner.with(|s| executor.record_orphaned_stopping_in(s, &marker));

    let leaving = Arc::new(OnceLock::<WeakActorRef>::new());
    let (system, head) = (Arc::downgrade(&executor), Arc::clone(&leaving));
    let is_recorded: Place = Box::new(move || {
      let Some((system, head)) = system.upgrade().zip(head.get().and_then(WeakActorRef::upgrade)) else { return false };
      system.inner.with(|s| s.orphaned_stopping.contains_key(&head.key()))
    });
    let above = parent.clone();
    let is_detached: Place = Box::new(move || above.child_by_name("pool").is_none());
    let (system, above, notes) = (Arc::clone(&executor), parent.clone(), Arc::clone(&leaving));
    let mut leave = Side::new(vec![is_recorded, is_detached], move || {
      let resizer = FailsOnHeldMessage { parent: above.clone(), leaving: notes };
      let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
      let refusal = system.spawn_named_child(&above, Props::empty().with_router(config), "pool");
      assert!(matches!(refusal, Err(ActorCreationError::Configuration(_))), "{refusal:?}");
    });
    leave.arrive();
    let head = leaving.get().and_then(WeakActorRef::upgrade).expect("the head is about to leave");
    let routee = head.children().first().cloned().expect("the pool has its routee");
    assert!(executor.mailbox_of(&head).expect("the head has its mailbox").is_started(), "the head has started");
    Self { executor, parent, head, routee, marker, letters, _bus: bus, end: None, leave }
  }

  /// Lets the forced end go on to its next place. It starts with the first call.
  pub(super) fn end_goes_on(&mut self) {
    if let Some(end) = &mut self.end {
      return end.go_on();
    }
    let (closing, taking, walking) =
      (Arc::downgrade(&self.executor), Arc::downgrade(&self.executor), Arc::downgrade(&self.executor));
    let marker = self.marker.key();
    let places: Vec<Place> = vec![
      Box::new(move || closing.upgrade().is_some_and(|system| system.is_terminated())),
      Box::new(move || {
        taking.upgrade().is_some_and(|system| !system.inner.with(|s| s.orphaned_stopping.contains_key(&marker)))
      }),
      // The end walks the guardian above all others last.
      Box::new(move || walking.upgrade().is_some_and(|system| !system.has_entry(&system.root_guardian))),
    ];
    let system = Arc::clone(&self.executor);
    let mut end = Side::new(places, move || system.force_release());
    end.arrive();
    self.end = Some(end);
  }

  /// Lets the head go on to its next place.
  pub(super) fn head_goes_on(&mut self) {
    self.leave.go_on();
  }

  pub(super) fn end_has_finished(&self) -> bool {
    self.end.as_ref().is_some_and(Side::has_finished)
  }

  pub(super) fn head_has_left(&self) -> bool {
    self.leave.has_finished()
  }

  pub(super) fn end_has_taken_records(&self) -> bool {
    !self.is_recorded(&self.marker)
  }

  pub(super) fn is_recorded(&self, actor: &ActorRef) -> bool {
    self.executor.inner.with(|s| s.orphaned_stopping.contains_key(&actor.key()))
  }
}

impl Drop for Race {
  fn drop(&mut self) {
    self.leave.finish();
    if let Some(end) = &mut self.end {
      end.finish();
    }
    self.executor.force_release();
  }
}

/// The forced end takes `orphaned_stopping`, then the head is recorded there and its parent
/// lets go of it, and then the end walks the parent. It finds the head at neither place, so
/// the head closes itself and its routee.
#[test]
fn a_head_that_leaves_behind_the_records_of_a_forced_end_is_closed_with_its_routee() {
  let mut race = Race::new();
  race.end_goes_on();
  race.end_goes_on();
  assert!(race.end_has_taken_records() && !race.end_has_finished(), "the end has the records and walks nobody yet");
  race.head_goes_on();
  assert!(race.is_recorded(&race.head) && race.parent.child_by_name("pool").is_some(), "the head is recorded late");
  race.head_goes_on();
  assert!(race.parent.child_by_name("pool").is_none(), "the parent has let go of the head");
  race.head_goes_on();
  assert!(race.head_has_left(), "the creation has returned its error");
  assert!(race.head.mailbox_is_closed() && race.routee.mailbox_is_closed(), "nobody else finds the head");
  assert!(!race.parent.mailbox_is_closed(), "the rest is the business of the end");
  while !race.end_has_finished() {
    race.end_goes_on();
  }

  assert!(race.parent.mailbox_is_closed(), "the end goes on with everybody else");
  assert!(!race.executor.has_orphaned_stopping.load(Ordering::Acquire), "nothing remembers the head");
  assert_eq!(race.letters.lock().unwrap().clone(), [], "nothing goes to dead letters");
  let mailboxes = [&race.head, &race.routee].map(|actor| {
    let mailbox = actor.mailbox_endpoint().expect("a local actor has its mailbox");
    assert!(mailbox.with_cell(|_| ()).is_none(), "the mailbox has given its cell back");
    Arc::downgrade(mailbox)
  });
  drop(race);
  assert!(mailboxes.iter().all(|mailbox| mailbox.upgrade().is_none()), "no cycle keeps the head and its routee");
}
