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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/AdaptationFailureSpec.scala`.
//!
//! Covers all 8 `Behaviors::*` cases and the `ExtensibleBehavior` handling
//! `MessageAdaptionFailure` case directly, plus 2 Rust alternative tests for
//! `ExtensibleBehavior` propagating `MessageAdaptionFailure` (since
//! `fraktor-actor-typed` intentionally omits `AbstractBehavior`).

use std::{panic::panic_any, sync::Arc};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, PartialReceive, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestException};

struct ExtensiblePropagatingAdaptionFailure;

impl ExtensibleBehavior<()> for ExtensiblePropagatingAdaptionFailure {
  fn receive(&self, _ctx: &mut dyn ActorContext<()>, _msg: ()) -> Result<Behavior<()>, ActorError> {
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<()>, signal: &Signal) -> Result<Behavior<()>, ActorError> {
    match signal {
      | Signal::MessageAdaptionFailure(failure) => Err(failure.exception().clone()),
      | _ => Ok(Behaviors::unhandled()),
    }
  }
}

struct ExtensibleHandlingOtherSignalsAndPropagatingAdaptionFailure;

impl ExtensibleBehavior<()> for ExtensibleHandlingOtherSignalsAndPropagatingAdaptionFailure {
  fn receive(&self, _ctx: &mut dyn ActorContext<()>, _msg: ()) -> Result<Behavior<()>, ActorError> {
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<()>, signal: &Signal) -> Result<Behavior<()>, ActorError> {
    match signal {
      | Signal::PreRestart => Ok(Behaviors::same()),
      | Signal::MessageAdaptionFailure(failure) => Err(failure.exception().clone()),
      | _ => Ok(Behaviors::unhandled()),
    }
  }
}

struct ExtensibleHandlingMessageAdaptionFailure;

impl ExtensibleBehavior<()> for ExtensibleHandlingMessageAdaptionFailure {
  fn receive(&self, _ctx: &mut dyn ActorContext<()>, _msg: ()) -> Result<Behavior<()>, ActorError> {
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<()>, signal: &Signal) -> Result<Behavior<()>, ActorError> {
    match signal {
      | Signal::MessageAdaptionFailure(_) => Ok(Behaviors::same()),
      | _ => Ok(Behaviors::unhandled()),
    }
  }
}

fn assert_crashes_on_adapter_failure(name: &str, behavior: Behavior<()>) {
  let kit = ActorTestKit::new(&format!("AdaptationFailureSpec-{name}"));
  let probe: TestProbe<()> = kit.create_test_probe();
  let actor_ref = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let adapter = ctx.message_adapter::<&'static str>(|_| panic_any(TestException::new("boom")));
    adapter.tell("go boom");
    behavior.clone()
  }));
  probe.expect_terminated(&actor_ref);
}

fn assert_ignores_adapter_failure(name: &str, behavior: Behavior<()>) {
  let kit = ActorTestKit::new(&format!("AdaptationFailureSpec-{name}"));
  let probe: TestProbe<&'static str> = kit.create_test_probe();
  let threw_probe: TestProbe<&'static str> = kit.create_test_probe();
  let threw_ref = threw_probe.actor_ref().clone();
  let actor_ref = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let notify = threw_ref.clone();
    let adapter = ctx.message_adapter::<&'static str>(move |_| {
      notify.tell("threw");
      panic_any(TestException::new("boom"));
    });
    adapter.tell("go boom");
    behavior.clone()
  }));
  let watched = actor_ref.clone();
  let watcher_probe = probe.actor_ref().clone();
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    ctx.watch(&watched);
    let watched_nothing = watched.to_nothing();
    let notify = watcher_probe.clone();
    Behaviors::receive_signal(move |_, signal| match signal {
      | Signal::Terminated(terminated) if terminated.actor_ref() == &watched_nothing => {
        notify.tell("actor-stopped");
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    })
  }));
  threw_probe.expect_message("threw");
  probe.expect_no_message();
}

// "Failure in an adapter" must "default to crash the actor for receive"
// (AdaptationFailureSpec.scala:65, 89-101).
#[test]
fn default_to_crash_the_actor_for_receive() {
  assert_crashes_on_adapter_failure("receive", Behaviors::receive(|_, _| Behaviors::same()));
}

// "Failure in an adapter" must "default to crash the actor for receiveMessage"
// (AdaptationFailureSpec.scala:66, 89-101).
#[test]
fn default_to_crash_the_actor_for_receive_message() {
  assert_crashes_on_adapter_failure("receiveMessage", Behaviors::receive_message(|_| Behaviors::same()));
}

// "Failure in an adapter" must "default to crash the actor for receivePartial"
// (AdaptationFailureSpec.scala:67, 89-101).
#[test]
fn default_to_crash_the_actor_for_receive_partial() {
  assert_crashes_on_adapter_failure(
    "receivePartial",
    Behaviors::receive_partial(|_, msg| PartialReceive::Unhandled(msg)),
  );
}

// "Failure in an adapter" must "default to crash the actor for receiveSignal"
// (AdaptationFailureSpec.scala:68, 89-101).
#[test]
fn default_to_crash_the_actor_for_receive_signal() {
  assert_crashes_on_adapter_failure("receiveSignal", Behaviors::receive_signal(|_, _| Behaviors::unhandled()));
}

// "Failure in an adapter" must "default to crash the actor for receiveSignal not catching adaption failure"
// (AdaptationFailureSpec.scala:69-72, 89-101).
#[test]
fn default_to_crash_the_actor_for_receive_signal_not_catching_adaption_failure() {
  assert_crashes_on_adapter_failure(
    "receiveSignal-other",
    Behaviors::receive_signal(|_, signal| match signal {
      | Signal::PreRestart => Behaviors::same(),
      | _ => Behaviors::unhandled(),
    }),
  );
}

// "Failure in an adapter" must "ignore the failure for empty"
// (AdaptationFailureSpec.scala:78, 103-128).
#[test]
fn ignore_the_failure_for_empty() {
  assert_ignores_adapter_failure("empty", Behaviors::empty());
}

// "Failure in an adapter" must "ignore the failure for ignore"
// (AdaptationFailureSpec.scala:79, 103-128).
#[test]
fn ignore_the_failure_for_ignore() {
  assert_ignores_adapter_failure("ignore", Behaviors::ignore());
}

// "Failure in an adapter" must "ignore the failure for receiveSignal catching adaption failure"
// (AdaptationFailureSpec.scala:80-83, 103-128).
#[test]
fn ignore_the_failure_for_receive_signal_catching_adaption_failure() {
  assert_ignores_adapter_failure(
    "receiveSignal-catching",
    Behaviors::receive_signal(|_, signal| match signal {
      | Signal::MessageAdaptionFailure(_) => Behaviors::same(),
      | _ => Behaviors::unhandled(),
    }),
  );
}

// "Failure in an adapter" must "ignore the failure for AbstractBehavior handling MessageAdaptionFailure"
// (AdaptationFailureSpec.scala:84, 103-128), modeled with `ExtensibleBehavior`.
#[test]
fn ignore_the_failure_for_extensible_behavior_handling_message_adaption_failure() {
  assert_ignores_adapter_failure(
    "extensible-catching",
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(ExtensibleHandlingMessageAdaptionFailure))),
  );
}

// Rust alternative for `AbstractBehavior` (AdaptationFailureSpec.scala:73, 89-101):
// `ExtensibleBehavior` has no default `onSignal` rethrow; propagating the cause crashes the actor.
#[test]
fn extensible_behavior_propagating_adaption_failure_crashes_actor() {
  assert_crashes_on_adapter_failure(
    "extensible-propagating",
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(ExtensiblePropagatingAdaptionFailure))),
  );
}

// Rust alternative for `AbstractBehavior handling other signals`
// (AdaptationFailureSpec.scala:74, 89-101).
#[test]
fn extensible_behavior_propagating_adaption_failure_while_handling_other_signals_crashes_actor() {
  assert_crashes_on_adapter_failure(
    "extensible-other-propagating",
    Behaviors::setup(|_| {
      Behavior::from_extensible(Arc::new(ExtensibleHandlingOtherSignalsAndPropagatingAdaptionFailure))
    }),
  );
}
