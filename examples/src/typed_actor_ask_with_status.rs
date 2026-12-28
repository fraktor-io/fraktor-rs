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

//! Actors and protocol of the typed `ActorContext::ask_with_status` example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#actor-ask-with-status`).

mod dave_command;
mod door_request;
mod hal_request;

use std::time::Duration;

pub use dave_command::DaveCommand;
pub use door_request::DoorRequest;
use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  pattern::StatusReply,
};
pub use hal_request::HalRequest;

/// Answers [`DoorRequest::CheckStatus`] with a success and [`DoorRequest::Open`] with an error
/// message.
#[must_use]
pub fn hal() -> Behavior<HalRequest> {
  Behaviors::receive_message(|HalRequest { request, reply_to }| {
    let reply = match request {
      | DoorRequest::CheckStatus => StatusReply::success("Door status: closed"),
      | DoorRequest::Open => StatusReply::error_message("Opening the pod bay doors is not permitted."),
    };
    reply_to.tell(reply);
    Behaviors::same()
  })
}

/// Asks `hal` with status for each [`DaveCommand::Request`] and sends the adapted text to
/// `responses`.
///
/// A success becomes its payload, an error message becomes `Request denied: <reason>`, and any
/// other failure, such as a timeout, becomes `Request failed: <error>`.
#[must_use]
pub fn dave(hal: ActorRef<HalRequest>, timeout: Duration, responses: ActorRef<String>) -> Behavior<DaveCommand> {
  Behaviors::receive(move |ctx, command| {
    match command {
      | DaveCommand::Request(request) => {
        ctx.ask_with_status(
          &hal,
          timeout,
          move |reply_to| HalRequest { request, reply_to },
          |result| {
            let message = match result {
              | Ok(message) => message.to_owned(),
              | Err(error) => match error.downcast_ref::<ErrorMessage>() {
                | Some(reason) => format!("Request denied: {reason}"),
                | None => format!("Request failed: {error}"),
              },
            };
            DaveCommand::AdaptedResponse(message)
          },
        );
      },
      | DaveCommand::AdaptedResponse(message) => responses.tell(message),
    }
    Behaviors::same()
  })
}
