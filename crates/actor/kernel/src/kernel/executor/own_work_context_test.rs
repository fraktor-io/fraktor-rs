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

//! Whether a context finds itself inside the work of its own system, by who names the context: the
//! execution host, only the boundary, or nobody (#3952).

use alloc::{boxed::Box, vec::Vec};
use core::cell::{Cell, RefCell};
use core::fmt::Debug;
use core::time::Duration;
use std::string::ToString;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_domain::executor::PoolDrainDecision;
use fraktor_actor_port::supervision::FailureCatcher;
use portable_atomic::{AtomicUsize, Ordering};

use super::super::SharedTables;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::{ActorError, FailureCause};
use crate::kernel::actor::system_driver::SystemDriver;
use crate::kernel::actor::{Actor, ActorContext, Identify, PoisonPill, Props};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use crate::kernel::executor::{FunctionBoundary, ShardBoundary};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{dilated, spawn_on_a_host_that_answers_usize_max, ChannelBoundary};

const CALLING_THREAD: &str = "calling-thread";
const PATIENCE: Duration = Duration::from_secs(20);

/// Who names the execution contexts of a system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Naming {
  Host,
  Boundary,
  Nobody,
}

/// Where the code of an actor runs. Each place has a frame of its cell around it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Frame {
  PreStart,
  Receive,
  PreRestart,
  PostRestart,
  PostStop,
  /// The answer to an `Identify`, which the cell gives without the actor.
  Identify,
}

type Call = Box<dyn FnOnce() + Send>;

struct Seat {
  calls: Receiver<Option<Call>>,
  done: Sender<()>,
}

thread_local! {
  /// The number that the boundary gives the thread.
  static NAME: Cell<Option<usize>> = const { Cell::new(None) };
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
  /// The frame in which the thread stops next.
  static STOPS_IN: Cell<Option<Frame>> = const { Cell::new(None) };
}

/// Does what the test asks of the thread, until the test lets it go on.
fn serve() {
  SEAT.with_borrow(|seat| {
    let seat = seat.as_ref().expect("a thread of the stage");
    while seat.done.send(()).is_ok() {
      match seat.calls.recv() {
        | Ok(Some(call)) => call(),
        | Ok(None) | Err(_) => return,
      }
    }
  });
}

/// Stops the thread in `frame` when the test has asked for it.
fn pass(frame: Frame) {
  if STOPS_IN.get() == Some(frame) {
    STOPS_IN.set(None);
    serve();
  }
}

/// A thread that does what the test asks, one call after the other, also from inside a frame.
pub(super) struct Context {
  calls: Option<Sender<Option<Call>>>,
  done: Receiver<()>,
  thread: Option<JoinHandle<()>>,
}

impl Context {
  /// Starts a thread that `naming` gives the number `name`.
  fn start(naming: Naming, name: usize) -> Self {
    let (calls, inbox) = channel();
    let (done, finished) = channel();
    let body = move || {
      NAME.set((naming == Naming::Boundary).then_some(name));
      SEAT.set(Some(Seat { calls: inbox, done }));
      serve();
    };
    let thread = match naming {
      | Naming::Host => thread::spawn(body),
      | Naming::Boundary | Naming::Nobody => spawn_on_a_host_that_answers_usize_max(body),
    };
    let context = Self { calls: Some(calls), done: finished, thread: Some(thread) };
    context.wait();
    context
  }

  fn wait(&self) {
    self.done.recv_timeout(dilated(PATIENCE)).expect("the thread comes to its next stop");
  }

  fn send(&self, call: Option<Call>) {
    self.calls.as_ref().expect("a running thread").send(call).expect("the thread listens");
    self.wait();
  }

  /// Runs `call` on the thread until it returns or stops in a frame.
  fn call(&self, call: impl FnOnce() + Send + 'static) {
    self.send(Some(Box::new(call)));
  }

  /// Runs `question` on the thread, and returns the answer.
  fn ask<T: Send + 'static>(&self, question: impl FnOnce() -> T + Send + 'static) -> T {
    let (answer, answered) = channel();
    self.call(move || answer.send(question()).expect("the test listens"));
    answered.recv().expect("the question has an answer")
  }

  /// Lets the thread leave the frame it has stopped in.
  fn go_on(&self) {
    self.send(None);
  }
}

impl Drop for Context {
  fn drop(&mut self) {
    drop(self.calls.take());
    if let Some(thread) = self.thread.take() {
      let ended = thread.join();
      assert!(ended.is_ok() || thread::panicking(), "the thread ends without a panic");
    }
  }
}

/// A boundary that knows the number of each thread, and starts no thread.
struct NamesEachThread(ChannelBoundary);

impl ShardBoundary for NamesEachThread {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn reentry_context_id(&self) -> Option<usize> {
    NAME.try_with(Cell::get).ok().flatten()
  }

  fn close(&self) {}
}

/// An actor that stops its thread in the frame that the test names.
struct Stops;

impl Actor for Stops {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    pass(Frame::PreStart);
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Fail>().is_some() {
      return Err(ActorError::message("the test asks for a failure"));
    }
    pass(Frame::Receive);
    Ok(())
  }

  fn pre_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause, _: Option<&Message>) -> Result<(), ActorError> {
    pass(Frame::PreRestart);
    Ok(())
  }

  fn post_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause) -> Result<(), ActorError> {
    pass(Frame::PostRestart);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    pass(Frame::PostStop);
    Ok(())
  }
}

#[derive(Clone)]
struct Fail;

/// An actor of the same system that has nothing to do with the frames. It counts its `post_stop`.
struct Bystander(Arc<AtomicUsize>);

impl Actor for Bystander {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// What a context finds when it asks the executor about itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Look {
  /// `SharedTables::is_inside_own_work`.
  pub(super) inside: bool,
  /// `SharedTables::is_dropped_inside_own_work`.
  pub(super) drops_inside: bool,
  /// `SharedTables::pool_drain_decision`.
  pub(super) decision: PoolDrainDecision,
}

/// A system, a thread that runs one of its actors, and a thread that runs none.
pub(super) struct Stage {
  pub(super) runner: Context,
  pub(super) other: Context,
  owned: Arc<Mutex<Option<ActorSystem>>>,
  weak: WeakActorSystem,
  shared: Weak<SharedTables>,
  stopped_bystanders: Arc<AtomicUsize>,
}

impl Stage {
  pub(super) fn new(naming: Naming) -> Self {
    let calling = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty().with_setup(Dispatchers::with_defaults().with_config_if_absent(calling));
    let boundary = NamesEachThread(ChannelBoundary::new());
    let mut system = ActorSystem::with_setup("OwnWorkContext", Arc::new(boundary), setup);
    let stopped_bystanders = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&stopped_bystanders);
    system.actor_of(Props::new(move || Bystander(Arc::clone(&counter))));
    system.run_until_idle();
    Self {
      runner: Context::start(naming, 1),
      other: Context::start(naming, 2),
      weak: system.downgrade(),
      shared: Arc::downgrade(&system.executor_for_test().shared_arc()),
      owned: Arc::new(Mutex::new(Some(system))),
      stopped_bystanders,
    }
  }

  /// Lets the runner run into `frame` of a new actor and stop there.
  pub(super) fn enter(&self, frame: Frame) {
    let (weak, owned) = (self.weak.clone(), Arc::clone(&self.owned));
    self.runner.call(move || {
      let no_sender = weak.dead_letters();
      STOPS_IN.set((frame == Frame::PreStart).then_some(frame));
      let props = Props::new(|| Stops).with_dispatcher(CALLING_THREAD);
      let actor = owned.lock().unwrap().as_mut().expect("the system has its owner").actor_of(props);
      weak.run_until_idle();
      STOPS_IN.set((frame != Frame::PreStart).then_some(frame));
      match frame {
        | Frame::PreStart => {},
        | Frame::Receive => actor.tell("go", no_sender),
        | Frame::PreRestart | Frame::PostRestart => {
          actor.tell(Fail, no_sender);
          weak.run_until_idle();
        },
        | Frame::PostStop => actor.tell(PoisonPill, no_sender),
        | Frame::Identify => {
          let path = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Asker"))).with_child("asker");
          let asker = next_actor_ref(path, Arc::new(FunctionBoundary::new(|_, _| pass(Frame::Identify))));
          actor.tell(Identify::new("who"), asker);
        },
      }
    });
    assert!(self.runner.ask(|| STOPS_IN.get().is_none()), "the runner has not stopped in {frame:?}");
  }

  /// Lets the runner leave its frame, and run what the actor has left to others.
  pub(super) fn leave(&self) {
    self.runner.go_on();
    let weak = self.weak.clone();
    self.runner.call(move || weak.run_until_idle());
  }

  pub(super) fn look(&self, context: &Context) -> Look {
    let shared = self.shared.clone();
    context.ask(move || {
      let shared = shared.upgrade().expect("the system lives");
      Look {
        inside: shared.is_inside_own_work(),
        drops_inside: shared.is_dropped_inside_own_work(),
        decision: shared.pool_drain_decision(shared.pool_drain_epoch()),
      }
    })
  }

  /// The runner, as the owner, drops the system. Returns whether another actor ran its
  /// `post_stop` before the drop returned.
  pub(super) fn drop_system(&self) -> bool {
    self.drop_by(drop)
  }

  /// The runner attaches a driver, drops the system, which the driver then keeps, and drops the
  /// driver. Returns what [`drop_system`](Self::drop_system) does.
  pub(super) fn drop_driver(&self) -> bool {
    self.drop_by(|system| {
      let driver = SystemDriver::attach(&system).expect("nobody drives the system");
      drop(system);
      drop(driver);
    })
  }

  fn drop_by(&self, drops: fn(ActorSystem)) -> bool {
    let (owned, stopped) = (Arc::clone(&self.owned), Arc::clone(&self.stopped_bystanders));
    self.runner.ask(move || {
      let system = owned.lock().unwrap().take().expect("the system has its owner");
      drops(system);
      stopped.load(Ordering::SeqCst) > 0
    })
  }
}

const NAMINGS: [Naming; 3] = [Naming::Host, Naming::Boundary, Naming::Nobody];

const FRAMES: [Frame; 6] =
  [Frame::PreStart, Frame::Receive, Frame::PreRestart, Frame::PostRestart, Frame::PostStop, Frame::Identify];

/// Asserts that `finds` gives `expected` for each naming, and names all that do not.
fn assert_for_each_naming<T: Debug + PartialEq>(expected: &T, finds: impl Fn(Naming) -> T) {
  let wrong: Vec<_> =
    NAMINGS.into_iter().map(|naming| (naming, finds(naming))).filter(|(_, found)| found != expected).collect();
  assert!(wrong.is_empty(), "expected {expected:?}, but found {wrong:?}");
}

/// The frame records the context that runs it as the question names the caller.
#[test]
fn a_context_in_a_frame_is_inside_the_work_of_its_system() {
  let expected = FRAMES.map(|frame| (frame, true, true));
  assert_for_each_naming(&expected, |naming| {
    FRAMES.map(|frame| {
      let stage = Stage::new(naming);
      stage.enter(frame);
      let look = stage.look(&stage.runner);
      stage.leave();
      (frame, look.inside, look.drops_inside)
    })
  });
}

/// A caller that waited for its own frame would wait for ever, so it goes on at once.
#[test]
fn a_context_in_a_frame_does_not_wait_for_itself() {
  assert_for_each_naming(&PoolDrainDecision::Idle, |naming| {
    let stage = Stage::new(naming);
    stage.enter(Frame::Receive);
    let look = stage.look(&stage.runner);
    stage.leave();
    look.decision
  });
}

#[test]
fn a_context_that_has_left_its_frame_is_outside() {
  assert_for_each_naming(&(false, false), |naming| {
    let stage = Stage::new(naming);
    stage.enter(Frame::Receive);
    stage.leave();
    let look = stage.look(&stage.runner);
    (look.inside, look.drops_inside)
  });
}

/// Without a name nobody can tell the two contexts apart, and the answer is the one that never waits.
#[test]
fn another_context_is_outside_where_somebody_names_it() {
  for (naming, inside) in [(Naming::Host, false), (Naming::Boundary, false), (Naming::Nobody, true)] {
    let stage = Stage::new(naming);
    stage.enter(Frame::Receive);
    let look = stage.look(&stage.other);
    stage.leave();
    assert_eq!(look.inside, inside, "{naming:?}");
  }
}

/// `ActorSystem::end_on_drop`: an actor that drops its own system runs no other actor meanwhile
/// (`docs/pekko-differences/2778-drop-of-a-system.yaml`).
#[test]
fn an_actor_that_drops_its_system_runs_no_other_actor_in_its_receive() {
  assert_for_each_naming(&false, |naming| {
    let stage = Stage::new(naming);
    stage.enter(Frame::Receive);
    stage.drop_system()
  });
}

/// `finish_handed_over_termination`: the same for the driver that the dropped system was handed to.
#[test]
fn an_actor_that_drops_the_driver_of_its_system_runs_no_other_actor_in_its_receive() {
  assert_for_each_naming(&false, |naming| {
    let stage = Stage::new(naming);
    stage.enter(Frame::Receive);
    stage.drop_driver()
  });
}

/// The control of the two tests above: outside a frame the drop does run the other actors.
#[test]
fn a_drop_outside_a_frame_runs_the_other_actors() {
  assert_for_each_naming(&(true, true), |naming| (Stage::new(naming).drop_system(), Stage::new(naming).drop_driver()));
}
