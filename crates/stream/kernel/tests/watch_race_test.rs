// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A target that ends while a stage starts to watch it (#2520).
//!
//! Pekko's stage actor sends its target a `Watch` in any case, and a target that has ended answers
//! it (`GraphStage.scala:264-269`, `ActorRef.scala:1038-1046`, `:717-724`). So the stage hears of
//! the end wherever in its start it comes. Another thread can come in before and after any section
//! of a lock of the system, so the locks of this test let it end the target there.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_stream_probe;
  mod test_time;

  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_time::TestTime;
}

use std::{
  cell::{Cell, RefCell},
  sync::{Arc, Mutex, TryLockError},
  thread,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, PoisonPill, Props},
  dispatch::{Dispatchers, Throughput, INTERNAL_DISPATCHER_ID},
};
use fraktor_actor_port::{
  sync::{LockFactory, RawLock},
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::WatchStage, attributes::Attributes, error::WatchedActorTerminatedError, stage_actor::StreamSupervisor,
};
use support::ActorStreamProbe;

const INLINE: &str = "stream-test.inline-dispatcher";

/// Runs an actor on the thread that sends it a message.
struct InlineExecutor;

impl DispatcherExecutor for InlineExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    task.run();
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for InlineExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self)
  }
}

/// What another thread does before or after a section of this one.
struct Visit {
  places_before: usize,
  visitor: Box<dyn FnOnce() + Send>,
}

thread_local! {
  static VISIT: RefCell<Option<Visit>> = const { RefCell::new(None) };
  static IS_INSIDE: Cell<bool> = const { Cell::new(false) };
}

/// Runs `work`, and all of `visitor` on another thread at the place with the number `place`.
/// `work` comes to a place before and after each section that it takes. Returns what `work` returns,
/// and whether there is such a place.
fn visited_at<R>(place: usize, visitor: impl FnOnce() + Send + 'static, work: impl FnOnce() -> R) -> (R, bool) {
  VISIT.set(Some(Visit { places_before: place, visitor: Box::new(visitor) }));
  let result = work();
  (result, VISIT.take().is_none())
}

fn let_visitor_in() {
  let visit = VISIT.with_borrow_mut(|visit| match visit {
    | Some(Visit { places_before: 0, .. }) => visit.take(),
    | Some(visit) => {
      visit.places_before -= 1;
      None
    },
    | None => None,
  });
  if let Some(visit) = visit {
    thread::spawn(visit.visitor).join().expect("the visitor comes to its end");
  }
}

/// Makes locks that let the visitor of a thread in before and after a section that is not inside
/// another one.
struct VisitedLocks;

impl LockFactory for VisitedLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(VisitedLock(Mutex::new(())))
  }
}

struct VisitedLock(Mutex<()>);

// SAFETY: the mutex runs one section at a time, and its guard is dropped when a section unwinds.
unsafe impl RawLock for VisitedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    assert!(self.try_lock(section), "one thread runs at a time, and it does not take a lock twice");
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let is_inside = IS_INSIDE.get();
    if !is_inside {
      let_visitor_in();
    }
    let guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(error)) => error.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    IS_INSIDE.set(true);
    section();
    IS_INSIDE.set(is_inside);
    drop(guard);
    if !is_inside {
      let_visitor_in();
    }
    true
  }
}

fn visited_system() -> ActorSystem {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(INLINE, Arc::new(InlineExecutor), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(InlineExecutor), Throughput::new(5));
  let prerequisites = std_dispatcher_prerequisites().with_lock_factory(Arc::new(VisitedLocks));
  let setup = ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers);
  ActorSystem::with_setup("WatchRace", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn a_target_that_ends_while_the_stage_starts_fails_the_stream() {
  let ends_at = |place: usize| {
    let mut system = visited_system();
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let target = system.actor_of(Props::empty().with_dispatcher(INLINE));
    system.run_until_idle();
    let ended = target.clone();
    let end = move || {
      ended.tell(PoisonPill, ended.no_sender());
      assert!(place > 0 || ended.is_terminated(), "the target has started, so it ends inside the send");
    };
    let stage = Box::new(WatchStage::<i32>::new(target.clone()));
    let (mut probe, is_inside) =
      visited_at(place, end, || ActorStreamProbe::<i32, i32>::flow(&supervisor, stage, &Attributes::none()));
    if is_inside {
      let error = probe.expect_error();
      let error = error.downcast_ref::<WatchedActorTerminatedError>().expect("the watched actor has ended");
      assert_eq!(error.target(), &target);
    }
    is_inside
  };
  let places = (0..).take_while(|&place| ends_at(place)).count();
  assert!(places > 0, "the start of the stage takes the locks of the system");
}
