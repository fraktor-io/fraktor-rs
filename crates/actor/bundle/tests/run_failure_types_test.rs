// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A failure of a kernel call inside an actor run reaches the supervisor's
//! decider with its type, and never as a panic (#3040).
//!
//! The boundary has no failure catcher, as on a `no_std` host. A panic would
//! unwind out of `run_until_idle` and fail the test.
//!
//! Pekko v2.0.0: `dungeon/DeathWatch.scala:126-132`, `dungeon/Children.scala:97-98`,
//! `FSM.scala:864,903-912`, `pattern/HandleBackoff.scala:39-43`, and
//! `routing/Resizer.scala:364-371`.

use std::any::Any;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::error::{
  ActorCreationError, ForeignFunctionRefError, UnregisteredStateError, WatchMessageMismatchError,
};
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FSM_TIMER_MAX_DELAY};
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, FailureKind, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::FunctionRef;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::pattern::backoff::{BackoffOpts, BackoffSupervisor};
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_port::supervision::FailureCatcher;

/// A boundary without a failure catcher.
struct NoCatcherBoundary(ChannelBoundary);

impl ShardBoundary for NoCatcherBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

type Seen = Arc<Mutex<Vec<(bool, String)>>>;

/// Starts `child` below a decider that notes whether a failure, or the cause
/// below it, is a `T`, and resumes a child that had started.
struct Parent {
  child: Props,
  strategy: SupervisorStrategy,
  slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.slot.lock().unwrap() = Some(context.actor_of(self.child.clone(), "child")?);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct World {
  system: ActorSystem,
  child: ActorRef,
  seen: Seen,
}

impl World {
  fn supervising<T: Any>(child: Props) -> Self {
    Self::deployed::<T>(child, &[])
  }

  fn deployed<T: Any>(child: Props, deployments: &[(&str, DeploymentSection)]) -> Self {
    let deployer =
      Deployer::from_sections(deployments.iter().map(|(path, section)| (path.to_string(), section.clone())))
        .expect("the deployments are valid");
    let mut system = ActorSystem::with_setup(
      "RunFailureTypes",
      Arc::new(NoCatcherBoundary(ChannelBoundary::new())),
      ActorSystemSetup::empty().with_setup(deployer),
    );
    let seen = Seen::default();
    let noted = Arc::clone(&seen);
    let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |_, cause| {
      let typed = cause.is::<T>() || cause.cause().is_some_and(FailureCause::is::<T>);
      let text = cause.cause().or(Some(cause)).and_then(FailureCause::message).unwrap_or_default();
      noted.lock().unwrap().push((typed, text.to_string()));
      // `Resume` would start a child that failed to start again, without end.
      if cause.kind() == FailureKind::Initialization {
        Directive::Stop
      } else {
        Directive::Resume
      }
    });
    let slot = Arc::new(Mutex::new(None));
    let filled = Arc::clone(&slot);
    system
      .actor_of_named(
        Props::new(move || Parent { child: child.clone(), strategy: strategy.clone(), slot: Arc::clone(&filled) }),
        "parent",
      )
      .unwrap();
    system.run_until_idle();
    let child = slot.lock().unwrap().clone().expect("the parent started its child");
    Self { system, child, seen }
  }

  fn send<M: Any + Send + Sync>(&mut self, message: M) {
    self.child.tell(message, self.system.dead_letters());
    self.system.run_until_idle();
  }

  /// Asserts that the decider saw one failure, with its type and `text`.
  fn assert_one_typed_failure(&self, text: &str) {
    let seen = self.seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].0, "the decider matches the type: {seen:?}");
    assert!(seen[0].1.contains(text), "{seen:?}");
  }
}

#[derive(Clone, Copy)]
enum Registration {
  Plain,
  Custom(&'static str),
}

struct Watcher {
  target: ActorRef,
  received: Arc<Mutex<Vec<String>>>,
}

impl Watcher {
  fn register(&self, context: &mut ActorContext<'_>, registration: Registration) -> Result<(), ActorError> {
    match registration {
      | Registration::Plain => context.watch(&self.target)?,
      | Registration::Custom(notice) => context.watch_with(&self.target, notice)?,
    };
    Ok(())
  }
}

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(registration) = message.downcast_ref::<Registration>() {
      return self.register(context, *registration);
    }
    let text = if message.is::<Terminated>() {
      String::from("Terminated")
    } else {
      message.downcast_ref::<&'static str>().copied().unwrap_or("?").to_string()
    };
    self.received.lock().unwrap().push(text);
    Ok(())
  }
}

/// Makes `first`, then `second`, and returns after the watched actor ended.
fn conflicting_watch(first: Registration, second: Registration, notice: &str) {
  let target_slot = Arc::new(Mutex::new(None::<ActorRef>));
  let received = Arc::new(Mutex::new(Vec::new()));
  let (slot, log) = (Arc::clone(&target_slot), Arc::clone(&received));
  let child = Props::with_context(move |context| {
    let target = context.actor_of_anonymous(Props::empty());
    *slot.lock().unwrap() = Some(target.clone());
    Watcher { target, received: Arc::clone(&log) }
  });
  let mut world = World::supervising::<WatchMessageMismatchError>(child);
  world.send(first);
  assert!(world.seen.lock().unwrap().is_empty());
  world.send(second);
  world.assert_one_typed_failure("termination message was not overwritten");
  let target = target_slot.lock().unwrap().clone().unwrap();
  world.system.stop(&target);
  world.system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), [notice], "the first registration stays");
}

#[test]
fn a_decider_matches_the_error_of_a_second_watch_with() {
  conflicting_watch(Registration::Custom("first"), Registration::Custom("second"), "first");
}

#[test]
fn a_decider_matches_the_error_of_watch_after_watch_with() {
  conflicting_watch(Registration::Custom("first"), Registration::Plain, "first");
}

#[test]
fn a_decider_matches_the_error_of_watch_with_after_watch() {
  conflicting_watch(Registration::Plain, Registration::Custom("second"), "Terminated");
}

struct Remover;

impl Actor for Remover {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(reference) = message.downcast_ref::<FunctionRef>() {
      context.remove_function_ref(reference)?;
    }
    Ok(())
  }
}

/// Makes a function reference and hands it out.
struct Owner(Arc<Mutex<Option<FunctionRef>>>);

impl Actor for Owner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.0.lock().unwrap() = Some(context.add_function_ref(|_, _| {}));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_decider_matches_the_error_of_removing_the_function_ref_of_another_actor() {
  let mut world = World::supervising::<ForeignFunctionRefError>(Props::new(|| Remover));
  let slot = Arc::new(Mutex::new(None));
  let filled = Arc::clone(&slot);
  world.system.actor_of(Props::new(move || Owner(Arc::clone(&filled))));
  world.system.run_until_idle();
  let reference = slot.lock().unwrap().take().expect("the owner made a function reference");
  let actor_ref = reference.as_actor_ref();
  world.send(reference);
  world.assert_one_typed_failure("is not a function ref of");
  assert!(!world.system.is_actor_terminated(&actor_ref), "the reference stays registered");
}

#[test]
fn a_decider_matches_the_error_of_an_event_in_an_unregistered_state() {
  let mut world = World::supervising::<UnregisteredStateError>(Props::with_context(|context| {
    let mut fsm = Fsm::new(context);
    fsm.with_state_display();
    fsm.start_with(9_u8, ());
    fsm.when(1, |_, _, _, _| Ok(None));
    fsm
  }));
  world.send("go");
  world.assert_one_typed_failure("key not found: 9");
}

#[test]
fn a_decider_matches_the_refusal_of_a_state_timeout() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  let mut world = World::supervising::<ScheduleError>(Props::with_context(move |context| {
    let mut fsm = Fsm::new(context);
    fsm.start_with(1_u8, ());
    fsm.when(1, |_, _, _, _| Ok(Some(FsmState::goto(2))));
    fsm.when_with_state_timeout(2, Some(over), |_, _, _, _| Ok(Some(FsmState::stay())));
    fsm
  }));
  world.send("go");
  world.assert_one_typed_failure("");
}

#[test]
fn a_decider_matches_the_refused_child_of_a_backoff_supervisor() {
  let second = Duration::from_secs(1);
  let options = BackoffOpts::on_stop(Props::empty(), "not/a/name", second, second, 0.0);
  let world = World::supervising::<ActorCreationError>(BackoffSupervisor::props(options).unwrap());
  world.assert_one_typed_failure("not/a/name");
}

#[test]
fn a_decider_matches_the_refused_routee_of_a_growing_pool() {
  let refused = DeploymentSection { dispatcher: "absent".to_string().into(), ..DeploymentSection::empty() };
  let pool = Props::empty().with_router(RouterConfig::new(PoolKind::RoundRobin, 0));
  let mut world = World::deployed::<ActorCreationError>(pool, &[("/parent/child/*", refused)]);
  world.send(AdjustPoolSize::new(1));
  world.assert_one_typed_failure("absent");
}
