// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What an actor hears when a future it piped panics while it is polled.
//!
//! Pekko's `Future` turns a body that throws into a failed result
//! (`scala.concurrent.Future`), which `pipeToSelf` hands to the function of
//! the actor (`ActorContextImpl.scala:281-283`). The actor does not fail. A
//! Rust future that panics gives that function a failure too, whichever poll
//! panics. `ActorContextPipeToSelfSpec.scala:47` ("handle failure") covers a
//! future that has failed, and is ported in
//! `actor_context_pipe_to_self_spec.rs`.

use std::{
  panic::panic_any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::{ActorContext, PipedFailure},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};

use crate::support::Promise;

type Piped = Promise<Result<&'static str, ()>>;

/// Pipes a future that waits for `gate` and then panics, and one that ends
/// with the result of `other`. Reports its starts and the results it gets.
fn piping(gate: Piped, other: Piped, seen: ActorRef<String>) -> Behavior<String> {
  let starts = Arc::new(AtomicUsize::new(0));
  Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let start = starts.fetch_add(1, Ordering::SeqCst) + 1;
    seen.tell(format!("start-{start}"));
    if start == 1 {
      let gate = gate.clone();
      let panics = async move {
        let value = gate.await;
        assert!(value.is_err(), "the future panics");
        value
      };
      ctx.pipe_to_self(panics, |result| format!("panicking: {result:?}"));
      ctx.pipe_to_self(other.clone(), |result| format!("other: {result:?}"));
    }
    let seen = seen.clone();
    Behaviors::receive_message(move |message: String| {
      seen.tell(message);
      Behaviors::same()
    })
  })
}

/// The function got a failure that carries the panic.
fn assert_panic_is_a_failure(message: &str) {
  assert!(message.starts_with("panicking: Err(") && message.contains("the future panics"), "got {message:?}");
}

#[test]
fn a_piped_future_that_panics_at_a_later_poll_gives_the_function_a_failure() {
  let kit = ActorTestKit::new("pipe-panic-later");
  let seen = kit.create_test_probe::<String>();
  let (gate, other) = (Piped::new(), Piped::new());
  let _actor = kit.spawn(piping(gate.clone(), other.clone(), seen.actor_ref().clone()));
  seen.expect_message("start-1".to_owned());

  gate.complete(Ok("go"));
  assert_panic_is_a_failure(&seen.receive_message());

  // The actor did not fail, and the poller of the system still polls the
  // other futures.
  other.complete(Ok("fine"));
  seen.expect_message("other: Ok(\"fine\")".to_owned());
  seen.expect_no_message();
}

#[test]
fn a_piped_future_that_panics_at_its_first_poll_gives_the_function_a_failure() {
  let kit = ActorTestKit::new("pipe-panic-first");
  let seen = kit.create_test_probe::<String>();
  let (gate, other) = (Piped::new(), Piped::new());
  gate.complete(Ok("go"));
  let _actor = kit.spawn(piping(gate, other.clone(), seen.actor_ref().clone()));
  seen.expect_message("start-1".to_owned());
  assert_panic_is_a_failure(&seen.receive_message());

  other.complete(Ok("fine"));
  seen.expect_message("other: Ok(\"fine\")".to_owned());
  seen.expect_no_message();
}

// As `case Failure(ex) => throw ex` in Pekko: the supervision of the actor
// sees the type the future panicked with.
#[test]
fn a_function_that_raises_the_panic_of_its_future_fails_the_actor_with_it() {
  let kit = ActorTestKit::new("pipe-panic-raised");
  let seen = kit.create_test_probe::<String>();
  let report = seen.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx| {
    report.tell("start".to_owned());
    Behaviors::receive(|ctx: &mut dyn ActorContext<String>, _message| {
      let panics = async { panic_any(TestException::new("the future panics")) };
      ctx.pipe_to_self(panics, |result: Result<String, PipedFailure<()>>| match result {
        | Err(PipedFailure::Panicked(panic)) => panic_any(panic),
        | other => format!("{other:?}"),
      });
      Behaviors::same()
    })
  });
  let actor = kit.spawn(behavior.on_failure::<TestException>(SupervisorStrategy::restart()));
  seen.expect_message("start".to_owned());

  actor.tell("pipe".to_owned());
  seen.expect_message("start".to_owned());
}

// The failure waits with the other messages of an actor that waits for its
// restart (`Supervision.scala:282-296`).
#[test]
fn the_panic_of_a_future_that_ends_during_a_backoff_reaches_the_restarted_actor() {
  let backoff = Duration::from_millis(100);
  let kit = ActorTestKit::with_setup("pipe-panic-backoff", ManualTime::config());
  let time = ManualTime::from_system(kit.system());
  let seen = kit.create_test_probe::<String>();
  let (gate, report, starts) = (Piped::new(), seen.actor_ref().clone(), AtomicUsize::new(0));
  let piped = gate.clone();
  let behavior = Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let start = starts.fetch_add(1, Ordering::SeqCst) + 1;
    if start == 1 {
      let piped = piped.clone();
      let panics = async move {
        let value = piped.await;
        assert!(value.is_err(), "the future panics");
        value
      };
      ctx.pipe_to_self(panics, |result| format!("panicking: {result:?}"));
    }
    let report = report.clone();
    Behaviors::receive_message(move |message: String| {
      if message == "fail" {
        panic_any(TestException::new("the actor fails"));
      }
      report.tell(format!("{start} {message}"));
      Behaviors::same()
    })
  });
  let actor =
    kit.spawn(behavior.on_failure::<TestException>(SupervisorStrategy::restart_with_backoff(backoff, backoff, 0.0)));

  actor.tell("fail".to_owned());
  time.time_passes(Duration::ZERO);
  gate.complete(Ok("go"));
  time.time_passes(Duration::ZERO);
  seen.expect_no_message();

  time.time_passes(backoff);
  let message = seen.receive_message();
  assert_panic_is_a_failure(message.strip_prefix("2 ").expect("the restarted actor handles the failure"));
}
