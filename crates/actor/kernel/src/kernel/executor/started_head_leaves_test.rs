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

//! An actor leaves its parent while a forced end closes the system (#3144, #3148).
//!
//! [`Race`] has a thread for each side. Both are real calls: one takes the actor out of its
//! parent in one of the ways of [`Way`], and the other one is [`Executor::force_release`]. A thread stops at places of its call where it holds no lock
//! of the system, so a test decides how the two mix.

use super::creation_window_test::{collect_dead_letters, Letters};
use super::pooled_ticket_test::{executor_with, HeldPool};
use super::*;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::routing::{Resizer, Routee};
use crate::kernel::tests::StdLockFactory;
use alloc::boxed::Box;
use core::cell::RefCell;
use fraktor_actor_port::sync::RawLock;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::OnceLock;
use std::thread_local;

use serde::Deserialize;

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

/// How an actor comes out of its parent without an end of its own.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Way {
  /// A pool head that has started, when its creation is refused on a held message
  /// (`SharedTables::leave_started_router_head`).
  StartedHead,
  /// The routee of a pool head that never started, because its dispatcher refused it
  /// (`SharedTables::leave_children_of_refused_head`).
  RefusedHead,
  /// A pool that its parent could not start, when that parent ends
  /// (`SharedTables::teardown_leftover_children`).
  EndedParent,
}

impl Way {
  pub(super) const ALL: [Self; 3] = [Self::StartedHead, Self::RefusedHead, Self::EndedParent];
}

/// The dispatcher that refuses the head of a [`Way::RefusedHead`].
const REFUSING: &str = "refusing";

/// Refuses a head, and says who leaves at the refusal that counts: a mailbox asks its
/// dispatcher a second time (`Dispatcher.scala:128-139`).
#[derive(Clone, Default)]
struct RefusesHead {
  was_asked: Arc<AtomicBool>,
  /// The routee of the head, which leaves once the head is refused.
  routee: Arc<OnceLock<WeakActorRef>>,
  /// See [`Refuses::leaving`].
  leaving: Arc<OnceLock<WeakActorRef>>,
}

impl DispatcherExecutor for RefusesHead {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.was_asked.swap(true, Ordering::SeqCst) {
      let routee = self.routee.get().expect("the head has its routee").clone();
      self.leaving.set(routee).ok().expect("the head is refused once");
    }
    Err(RejectedExecution::new(task).into())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for RefusesHead {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// Notes that a dispatcher has reported a refusal (`Dispatcher.scala:159-165`).
struct NotesRefusal(Arc<AtomicBool>);

impl EventSink for NotesRefusal {
  fn publish(&self, event: &dyn LogEvent) {
    if event.message() == Some("registerForExecution was rejected twice!") {
      self.0.store(true, Ordering::SeqCst);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Refuses its pool, and stops just before. The pool of a [`Way::StartedHead`] first sends
/// itself a message while it starts, and is refused when it routes that message. The pool of
/// a [`Way::RefusedHead`] is left to its dispatcher.
struct Refuses {
  way: Way,
  parent: ActorRef,
  /// The actor that leaves, once it is about to. The head holds this resizer.
  leaving: Arc<OnceLock<WeakActorRef>>,
  /// See [`RefusesHead::routee`].
  routee: Arc<OnceLock<WeakActorRef>>,
}

impl Resizer for Refuses {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    if self.way != Way::EndedParent && message_counter == 0 {
      return Ok(true);
    }
    let head = held_pool_of(&self.parent).expect("the parent holds the head");
    self.leaving.set(head.downgrade()).ok().expect("the pool is refused once");
    stop_if(|_| true);
    Err(ActorError::message("the resizer fails (expected)"))
  }

  /// The parent does not hold the pool yet, so its routee is the way to it
  /// (`dungeon/Children.scala:321, 348`).
  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let [Routee::ActorRef(routee)] = current_routees else {
      panic!("the pool has one routee while it starts: {current_routees:?}");
    };
    if self.way == Way::RefusedHead {
      self.routee.set(routee.downgrade()).ok().expect("the pool starts once");
      return Ok(0);
    }
    let pool = routee.actor_node().and_then(|node| node.parent().upgrade()).expect("the head of the routee");
    pool.tell("held", pool.no_sender());
    Ok(0)
  }
}

/// Returns the pool that `parent` holds. Lookups by name find it only once it has started and
/// has routed what it held (`RepointableActorRef.scala:130-131`, `dungeon/Children.scala:348`).
fn held_pool_of(parent: &ActorRef) -> Option<ActorRef> {
  parent.children_hub()?.installed_child("pool")
}

fn only_child_of(parent: &ActorRef) -> ActorRef {
  let children = parent.children();
  assert_eq!(children.len(), 1, "{parent} has one child");
  children[0].clone()
}

/// Stops its thread at the end of its life, before its children are given away.
struct StopsAtItsEnd;

impl Actor for StopsAtItsEnd {
  fn receive(&mut self, _context: &mut ActorContext, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    stop_if(|_| true);
    Ok(())
  }
}

/// An actor that leaves its parent, and a forced end of its system.
///
/// The end stops when it has closed the routes, when it has taken `orphaned_stopping`, and
/// when it has walked the tree and closed nobody yet. The other call stops before its first
/// step, when the actor is recorded, and when it is out of its parent.
pub(super) struct Race {
  pub(super) way: Way,
  pub(super) executor: Arc<Executor>,
  pub(super) parent: ActorRef,
  /// The actor that leaves.
  pub(super) leaver: ActorRef,
  /// The child of `leaver`.
  pub(super) below: ActorRef,
  /// Is in `orphaned_stopping` until the end takes what is there.
  marker: ActorRef,
  letters: Letters,
  _bus: EventStreamBus,
  end: Option<Side>,
  leave: Side,
}

impl Race {
  /// The call that takes the actor out of its parent is about to do so.
  pub(super) fn new(way: Way) -> Self {
    let (pool, refuses_head) = (HeldPool::default(), RefusesHead::default());
    let (leaving, routee) = (Arc::clone(&refuses_head.leaving), Arc::clone(&refuses_head.routee));
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor(REFUSING, Arc::new(refuses_head), Throughput::new(5));
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_with("LeavesParent", &boundary, dispatchers, Arc::new(StoppingLocks));
    let (bus, letters) = collect_dead_letters(&executor);
    let refusal_reported = Arc::new(AtomicBool::new(false));
    executor.set_event_sink(Arc::new(NotesRefusal(Arc::clone(&refusal_reported))));
    let parent = executor.try_spawn_user(Props::new(|| StopsAtItsEnd), Some("parent")).unwrap();
    let marker = executor.try_spawn_user(Props::empty(), Some("marker")).unwrap();
    while pool.run_next() {}
    executor.inner.with(|s| executor.record_orphaned_stopping_in(s, &marker));

    let resizer = Refuses { way, parent: parent.clone(), leaving: Arc::clone(&leaving), routee };
    let router = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
    let router = if way == Way::RefusedHead { router.with_router_dispatcher(REFUSING) } else { router };
    let props = Props::empty().with_router(router);
    let call: Box<dyn FnOnce() + Send> = if way == Way::EndedParent {
      let strategy = SupervisorStrategy::default_strategy();
      executor.try_spawn_child_from_weak(&parent, props, Some("pool"), strategy).unwrap();
      while pool.run_next() {}
      assert!(!parent.mailbox_is_closed(), "the parent goes on without the pool");
      executor.stop(&parent);
      let last_run = pool.clone();
      Box::new(move || assert!(last_run.run_next(), "the parent has its last run"))
    } else {
      let (system, above) = (Arc::clone(&executor), parent.clone());
      Box::new(move || {
        let refusal = system.spawn_named_child(&above, props, "pool");
        assert!(matches!(refusal, Err(ActorCreationError::Configuration(_))), "{refusal:?}");
      })
    };
    let mut leave = Side::new(Self::places_of_the_call(way, &executor, &parent, &leaving, refusal_reported), call);
    leave.arrive();
    let leaver = leaving.get().and_then(WeakActorRef::upgrade).expect("the actor is about to leave");
    let below = if way == Way::RefusedHead {
      while pool.run_next() {}
      executor.spawn_named_child(&leaver, Props::empty(), "below").unwrap()
    } else {
      only_child_of(&leaver)
    };
    let is_started = executor.mailbox_of(&leaver).expect("the actor has its mailbox").is_started();
    assert_eq!(is_started, way != Way::EndedParent, "only the pool of an ended parent never started");
    Self { way, executor, parent, leaver, below, marker, letters, _bus: bus, end: None, leave }
  }

  /// Only a started head is recorded before its parent lets go of it.
  fn places_of_the_call(
    way: Way,
    executor: &Arc<Executor>,
    parent: &ActorRef,
    leaving: &Arc<OnceLock<WeakActorRef>>,
    refusal_reported: Arc<AtomicBool>,
  ) -> Vec<Place> {
    let (system, leaver) = (Arc::downgrade(executor), Arc::clone(leaving));
    let is_recorded: Place = Box::new(move || {
      let Some((system, leaver)) = system.upgrade().zip(leaver.get().and_then(WeakActorRef::upgrade)) else {
        return false;
      };
      system.inner.with(|s| s.orphaned_stopping.contains_key(&leaver.key()))
    });
    // The head does not count as started while its dispatcher is asked. It is refused for good
    // once that is reported.
    let is_refused: Place = Box::new(move || refusal_reported.load(Ordering::SeqCst));
    let (above, leaver) = (parent.clone(), Arc::clone(leaving));
    // Before the pool is refused, its parent may not have it yet.
    let is_detached: Place = Box::new(move || leaver.get().is_some() && held_pool_of(&above).is_none());
    match way {
      | Way::StartedHead => vec![is_recorded, is_detached],
      // Its dispatcher cannot stop it: an end that closes the head there takes the refusal back.
      | Way::RefusedHead => vec![is_refused, is_detached, is_recorded],
      | Way::EndedParent => vec![is_detached, is_recorded],
    }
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

  /// Lets the call that takes the actor out go on to its next place.
  pub(super) fn leaver_goes_on(&mut self) {
    self.leave.go_on();
  }

  pub(super) fn end_has_finished(&self) -> bool {
    self.end.as_ref().is_some_and(Side::has_finished)
  }

  pub(super) fn has_left(&self) -> bool {
    self.leave.has_finished()
  }

  /// Whether the walk of the tree comes to the pool.
  pub(super) fn parent_holds_pool(&self) -> bool {
    held_pool_of(&self.parent).is_some()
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

/// The forced end takes `orphaned_stopping`, then the actor is recorded there and its parent
/// lets go of it, and then the end walks the parent. It finds the actor at neither place, so
/// the call that took it out closes it and what is below it.
fn is_closed_behind_the_records_of_a_forced_end(way: Way) {
  let mut race = Race::new(way);
  race.end_goes_on();
  race.end_goes_on();
  assert!(race.end_has_taken_records() && !race.end_has_finished(), "the end has the records and walks nobody yet");
  race.leaver_goes_on();
  race.leaver_goes_on();
  assert!(race.is_recorded(&race.leaver), "{way:?}: the actor is recorded late");
  assert!(!race.parent_holds_pool(), "{way:?}: the parent has let go of the pool");
  assert!(!race.has_left() && !race.leaver.mailbox_is_closed(), "{way:?}: the call has still to look");
  race.leaver_goes_on();
  assert!(race.has_left(), "{way:?}: the call is over");
  assert!(race.leaver.mailbox_is_closed() && race.below.mailbox_is_closed(), "{way:?}: nobody else finds the actor");
  assert!(!race.marker.mailbox_is_closed(), "{way:?}: the rest is the business of the end");
  while !race.end_has_finished() {
    race.end_goes_on();
  }

  assert!(race.parent.mailbox_is_closed() && race.marker.mailbox_is_closed(), "{way:?}: the end goes on with the rest");
  assert!(!race.executor.has_orphaned_stopping.load(Ordering::Acquire), "{way:?}: nothing remembers the actor");
  let actors = [&race.leaver, &race.below];
  let lost: Vec<_> = race.letters.lock().unwrap().iter().filter(|(to, _)| actors.contains(&to)).cloned().collect();
  assert_eq!(lost, [], "{way:?}: nothing goes to dead letters");
  let mailboxes = actors.map(|actor| {
    let mailbox = actor.mailbox_endpoint().expect("a local actor has its mailbox");
    assert!(mailbox.with_cell(|_| ()).is_none(), "{way:?}: the mailbox has given its cell back");
    Arc::downgrade(mailbox)
  });
  drop(race);
  assert!(mailboxes.iter().all(|mailbox| mailbox.upgrade().is_none()), "{way:?}: no cycle keeps the two");
}

/// `SharedTables::leave_started_router_head` (#3144).
#[test]
fn a_started_head_that_leaves_behind_the_records_of_a_forced_end_is_closed_with_its_routee() {
  is_closed_behind_the_records_of_a_forced_end(Way::StartedHead);
}

/// `SharedTables::leave_children_of_refused_head` (#3144).
#[test]
fn a_routee_of_a_refused_head_is_closed_behind_the_records_of_a_forced_end() {
  is_closed_behind_the_records_of_a_forced_end(Way::RefusedHead);
}

/// `SharedTables::teardown_leftover_children` (#3148).
#[test]
fn a_leftover_child_of_an_ended_parent_is_closed_behind_the_records_of_a_forced_end() {
  is_closed_behind_the_records_of_a_forced_end(Way::EndedParent);
}
