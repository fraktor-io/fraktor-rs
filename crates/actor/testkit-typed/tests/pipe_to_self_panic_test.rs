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
//! panics.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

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
