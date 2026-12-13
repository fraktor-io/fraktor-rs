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

//! Use `ActorContext::ask` to turn a reply or a timeout into an actor's own message.
//! Capture an immutable request ID in the reply mapper to correlate the result.
//!
//! Pekko v2.0.0 source is
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#actor-ask`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_actor_ask`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_examples::run_example;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone)]
struct OpenPodBayDoors(ActorRef<HalResponse>);

struct HalResponse(&'static str);

#[derive(Debug)]
struct AdaptedResponse {
  request_id: Option<u32>,
  message: &'static str,
}

fn hal() -> Behavior<OpenPodBayDoors> {
  Behaviors::receive_message(|OpenPodBayDoors(reply_to)| {
    reply_to.tell(HalResponse("The pod bay doors will stay closed."));
    Behaviors::same()
  })
}

fn dave(
  hal: ActorRef<OpenPodBayDoors>,
  timeout: Duration,
  responses: ActorRef<AdaptedResponse>,
) -> Behavior<AdaptedResponse> {
  Behaviors::setup(move |ctx| {
    ctx.ask(&hal, timeout, OpenPodBayDoors, |result| AdaptedResponse {
      request_id: None,
      message: result.map_or("Request failed", |HalResponse(message)| message),
    });

    let request_id = 1;
    ctx.ask(&hal, timeout, OpenPodBayDoors, move |result| AdaptedResponse {
      request_id: Some(request_id),
      message: result.map_or("Request failed", |HalResponse(message)| message),
    });

    let responses = responses.clone();
    Behaviors::receive_message(move |response| {
      responses.tell(response);
      Behaviors::same()
    })
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-actor-ask", setup);
  let hal = kit.spawn_named(hal(), "hal");
  let responses = kit.create_test_probe::<AdaptedResponse>();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  kit.spawn_named(dave(hal, timeout, responses.actor_ref().clone()), "dave");

  let mut replies = responses.receive_messages(2);
  replies.sort_by_key(|reply| reply.request_id);
  for AdaptedResponse { request_id, message } in replies {
    match request_id {
      | Some(id) => writeln!(out, "HAL (request {id}): {message}")?,
      | None => writeln!(out, "HAL: {message}")?,
    }
  }

  kit.shutdown_test_kit();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
