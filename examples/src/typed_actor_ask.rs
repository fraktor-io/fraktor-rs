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

//! Actors and protocol of the typed `ActorContext::ask` example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/InteractionPatternsSpec.scala`
//! (`#actor-ask`).

mod adapted_response;
mod hal_response;
mod open_pod_bay_doors;

use std::time::Duration;

pub use adapted_response::AdaptedResponse;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
pub use hal_response::HalResponse;
pub use open_pod_bay_doors::OpenPodBayDoors;

/// Answers every [`OpenPodBayDoors`] request with the same refusal.
#[must_use]
pub fn hal() -> Behavior<OpenPodBayDoors> {
  Behaviors::receive_message(|OpenPodBayDoors(reply_to)| {
    reply_to.tell(HalResponse("The pod bay doors will stay closed."));
    Behaviors::same()
  })
}

/// Asks `hal` twice when it starts and forwards each adapted result to `responses`.
///
/// The first ask carries no request ID. The second captures request ID `1` in its reply mapper.
/// A failed or timed-out ask becomes an [`AdaptedResponse`] with the message `Request failed`.
#[must_use]
pub fn dave(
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
