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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithStashSpec.scala`.
//!
//! All five cases of the original. Its `object state` is one value per case, so
//! `beforeEach` has nothing to reset. The actors run on threads of a pool, as
//! two of them wait for the test inside `receive`. `context.become(b)` is
//! [`ActorContext::change_behavior`], `context.unbecome()` is
//! [`ActorContext::pop_behavior`], and the `IllegalStateException` of a second
//! `stash()` is [`StashError::AlreadyStashed`].

use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::error::StashError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestLatch;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const TEN_SECONDS: Duration = Duration::from_secs(10);

/// `TestBarrier(2)` for one meeting of an actor and the test.
#[derive(Clone, Default)]
struct TestBarrier(Arc<(Mutex<usize>, Condvar)>);

impl TestBarrier {
  /// `TestBarrier.DefaultTimeout`.
  const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

  fn wait(&self) {
    let (arrived, both) = &*self.0;
    let mut arrived = arrived.lock().unwrap();
    *arrived += 1;
    both.notify_all();
    let max = TestTimeFactor::from_env().dilated(Self::DEFAULT_TIMEOUT);
    let (arrived, _) = both.wait_timeout_while(arrived, max, |arrived| *arrived < 2).unwrap();
    assert!(*arrived >= 2, "Timeout of {max:?}");
  }
}

fn spec() -> FraktorSpec {
  let threads = ForkJoinExecutorFactory::new(NonZeroUsize::MIN.saturating_add(3));
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(threads), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  FraktorSpec::with_setup("ActorWithStashSpec", setup)
}

#[derive(Clone, Default)]
struct State {
  s: Arc<Mutex<&'static str>>,
  finished: TestBarrier,
}

struct StashingActor(State);

impl Actor for StashingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message != "hello" {
      context.stash()?;
      return Ok(());
    }
    *self.0.s.lock().unwrap() = "hello";
    context.unstash_all();
    let state = self.0.clone();
    context.change_behavior(move |_context, message| {
      if message == "bye" {
        *state.s.lock().unwrap() = "bye";
        state.finished.wait();
      }
      Ok(())
    });
    Ok(())
  }
}

struct StashingTwiceActor {
  expected_exception: TestLatch,
}

impl StashingTwiceActor {
  fn stash_twice(context: &mut ActorContext<'_>) -> Result<(), StashError> {
    context.stash()?;
    context.stash()
  }
}

impl Actor for StashingTwiceActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "hello" {
      match Self::stash_twice(context) {
        | Err(StashError::AlreadyStashed) => self.expected_exception.open(),
        | other => other?,
      }
    }
    Ok(())
  }
}

struct ActorWithProtocol {
  finished: TestBarrier,
}

impl Actor for ActorWithProtocol {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "open" {
      context.unstash_all();
      context.change_behavior(|context, message| {
        if message == "close" {
          context.unstash_all();
          context.pop_behavior();
        } else if message != "write" {
          context.stash()?;
        }
        Ok(())
      });
    } else if message == "done" {
      self.finished.wait();
    } else {
      context.stash()?;
    }
    Ok(())
  }
}

struct TerminatedMessageStashingActor {
  probe: ActorRef,
  watched: Option<ActorRef>,
  stashed: bool,
}

impl Actor for TerminatedMessageStashingActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // The original's `WatchedActor` handles no message, and it gets none here.
    let child = context.actor_of_anonymous(echo_actor_props());
    let watched = context.watch(&child)?;
    context.stop(&watched);
    self.watched = Some(watched);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Terminated>().map(Terminated::target) == self.watched.as_ref() {
      if !self.stashed {
        context.stash()?;
        self.stashed = true;
        context.unstash_all();
      }
      context.tell(&self.probe, "terminated");
    }
    Ok(())
  }
}

/// The original's `Supervisor.scala`.
struct Supervisor(SupervisorStrategy);

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      let child = context.actor_of_anonymous(props.clone());
      context.tell(&context.sender(), child);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.0.clone()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The original's anonymous employee.
struct Employee {
  restart_latch: TestLatch,
  has_msg_latch: TestLatch,
}

/// An actor without hooks of its own, for `super.preRestart`.
struct DefaultHooks;

impl Actor for DefaultHooks {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

impl Actor for Employee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "crash" {
      return Err(ActorError::message("Crashing..."));
    }
    // While restart_latch is not yet open, stash all messages != "crash".
    if !self.restart_latch.is_open() {
      context.stash()?;
    } else if message == "hello" {
      self.has_msg_latch.open();
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if !self.restart_latch.is_open() {
      self.restart_latch.open();
    }
    DefaultHooks.pre_restart(context, reason, message)
  }
}

// An Actor with Stash must: "stash messages"
#[test]
fn stash_messages() {
  let mut spec = spec();
  let state = State::default();
  let actor_state = state.clone();
  let stasher = spec.system_mut().actor_of(Props::new(move || StashingActor(actor_state.clone())));
  stasher.tell("bye", stasher.no_sender());
  stasher.tell("hello", stasher.no_sender());
  state.finished.wait();
  assert_eq!(*state.s.lock().unwrap(), "bye");
  spec.terminate();
}

// An Actor with Stash must: "support protocols"
#[test]
fn support_protocols() {
  let mut spec = spec();
  let finished = TestBarrier::default();
  let at_done = finished.clone();
  let proto_actor = spec.system_mut().actor_of(Props::new(move || ActorWithProtocol { finished: at_done.clone() }));
  for message in ["open", "write", "open", "close", "write", "close", "done"] {
    proto_actor.tell(message, proto_actor.no_sender());
  }
  finished.wait();
  spec.terminate();
}

// An Actor with Stash must: "throw an IllegalStateException if the same messages is stashed twice"
#[test]
fn throw_an_illegal_state_exception_if_the_same_messages_is_stashed_twice() {
  let mut spec = spec();
  let expected_exception = TestLatch::new(1, spec.test_kit_settings());
  let latch = expected_exception.clone();
  let stasher =
    spec.system_mut().actor_of(Props::new(move || StashingTwiceActor { expected_exception: latch.clone() }));
  stasher.tell("hello", stasher.no_sender());
  stasher.tell("hello", stasher.no_sender());
  expected_exception.ready(spec.system(), TEN_SECONDS);
  spec.terminate();
}

// An Actor with Stash must: "process stashed messages after restart"
#[test]
fn process_stashed_messages_after_restart() {
  let mut spec = spec();
  let window = RestartWindow::Within(Duration::from_secs(1));
  let strategy =
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(2), window).with_decider(|_, _| Directive::Restart);
  let boss = spec.system_mut().actor_of(Props::new(move || Supervisor(strategy.clone())));

  let restart_latch = TestLatch::new(1, spec.test_kit_settings());
  let has_msg_latch = TestLatch::new(1, spec.test_kit_settings());
  let (restart, has_msg) = (restart_latch.clone(), has_msg_latch.clone());
  let employee_props = Props::new(move || Employee { restart_latch: restart.clone(), has_msg_latch: has_msg.clone() });
  boss.tell(employee_props, spec.test_actor());
  let employee = spec.expect_msg_type::<ActorRef>();

  employee.tell("hello", employee.no_sender());
  employee.tell("crash", employee.no_sender());

  restart_latch.ready(spec.system(), TEN_SECONDS);
  has_msg_latch.ready(spec.system(), TEN_SECONDS);
  spec.terminate();
}

// An Actor with Stash must: "re-receive unstashed Terminated messages"
#[test]
fn re_receive_unstashed_terminated_messages() {
  let mut spec = spec();
  let probe = spec.test_actor();
  let props =
    Props::new(move || TerminatedMessageStashingActor { probe: probe.clone(), watched: None, stashed: false });
  spec.system_mut().actor_of(props);
  spec.expect_msg("terminated");
  spec.expect_msg("terminated");
  spec.terminate();
}
