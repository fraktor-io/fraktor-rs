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

//! What happens to an actor whose piped future panics while it is polled.
//!
//! Pekko has no counterpart: its `Future` turns a body that throws into a
//! failed result (`scala.concurrent.Future`), which `pipeToSelf` hands to the
//! function of the actor (`ActorContextImpl.scala:281-283`). A Rust future has
//! no such boundary, so a panic has no result to adapt. The actor that piped
//! the future fails instead, whichever poll panics
//! (`docs/pekko-differences/2475-pipe-to-self-future-panic.yaml`).

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestException};

use crate::support::Promise;

type Piped = Promise<Result<&'static str, ()>>;

/// Pipes a future that waits for `gate` and then panics with
/// `TestException`, and one that ends with the result of `other`. Reports
/// its starts, its results and the failures it is signalled.
fn piping(gate: Piped, other: Piped, seen: ActorRef<String>) -> Behavior<String> {
  let starts = Arc::new(AtomicUsize::new(0));
  Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let start = starts.fetch_add(1, Ordering::SeqCst) + 1;
    seen.tell(format!("start-{start}"));
    if start == 1 {
      let gate = gate.clone();
      let panics = async move {
        let value = gate.await;
        if value.is_ok() {
          std::panic::panic_any(TestException::new("the future panics"));
        }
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

#[test]
fn a_piped_future_that_panics_at_a_later_poll_fails_the_actor_under_its_supervision() {
  let kit = ActorTestKit::new("pipe-panic-supervised");
  let seen = kit.create_test_probe::<String>();
  let (gate, other) = (Piped::new(), Piped::new());
  let _actor = kit.spawn(
    piping(gate.clone(), other.clone(), seen.actor_ref().clone())
      .on_failure::<TestException>(SupervisorStrategy::restart()),
  );
  seen.expect_message("start-1".to_owned());

  gate.complete(Ok("go"));
  seen.expect_message("start-2".to_owned());

  // The poller of the system still polls the other futures.
  other.complete(Ok("fine"));
  seen.expect_message("other: Ok(\"fine\")".to_owned());
  seen.expect_no_message();
}

#[test]
fn a_piped_future_that_panics_at_a_later_poll_stops_an_unsupervised_actor() {
  let kit = ActorTestKit::new("pipe-panic-unsupervised");
  let seen = kit.create_test_probe::<String>();
  let (gate, other) = (Piped::new(), Piped::new());
  let actor = kit.spawn(piping(gate.clone(), other, seen.actor_ref().clone()));
  seen.expect_message("start-1".to_owned());

  gate.complete(Ok("go"));
  seen.expect_terminated(&actor);
}

#[test]
fn an_actor_can_handle_the_panic_of_its_piped_future_as_a_failed_adaptation() {
  let kit = ActorTestKit::new("pipe-panic-signal");
  let seen = kit.create_test_probe::<String>();
  let gate = Piped::new();
  let (piped, report) = (gate.clone(), seen.actor_ref().clone());
  let _actor = kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
    let piped = piped.clone();
    let panics = async move {
      let value = piped.await;
      assert!(value.is_err(), "the future panics");
      value
    };
    ctx.pipe_to_self(panics, |result| format!("{result:?}"));
    report.tell("piped".to_owned());
    let report = report.clone();
    Behaviors::receive_signal(move |_ctx, signal: &Signal| {
      if let Signal::MessageAdaptionFailure(failure) = signal {
        report.tell(format!("{:?}", failure.exception().message()));
      }
      Behaviors::same()
    })
  }));
  seen.expect_message("piped".to_owned());

  gate.complete(Ok("go"));
  assert!(seen.receive_message().contains("the future panics"));
}
