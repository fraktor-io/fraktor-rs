// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/InteractionPatternsAskWithStatusTest.java`
//! (2 cases).
//!
//! The Java `AbstractBehavior` samples are modeled with `ExtensibleBehavior`.
//! The upstream cases assert nothing ("no assert but should at least throw if
//! completely broken") and print or log the outcome. The ports assert that
//! outcome. `NotShown.askAndMapInvalid` (L216-233) is a sample that no upstream
//! case runs, so it is not ported.

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
  pattern::AskPattern,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestKitSettings};

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

#[derive(Clone)]
struct OpenThePodBayDoorsPlease {
  respond_to: ActorRef<StatusReply<String>>,
}

// InteractionPatternsAskWithStatusTest.java L46-78: Samples.Hal
struct Hal;

impl Hal {
  fn create() -> Behavior<OpenThePodBayDoorsPlease> {
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(Self)))
  }
}

impl ExtensibleBehavior<OpenThePodBayDoorsPlease> for Hal {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<OpenThePodBayDoorsPlease>,
    message: OpenThePodBayDoorsPlease,
  ) -> Result<Behavior<OpenThePodBayDoorsPlease>, ActorError> {
    message.respond_to.tell(StatusReply::error_message("I'm sorry, Dave. I'm afraid I can't do that."));
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<OpenThePodBayDoorsPlease>,
    _signal: &Signal,
  ) -> Result<Behavior<OpenThePodBayDoorsPlease>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

struct AdaptedResponse {
  message: String,
}

// InteractionPatternsAskWithStatusTest.java L80-136: Samples.Dave
struct Dave;

impl Dave {
  fn create(hal: ActorRef<OpenThePodBayDoorsPlease>) -> Behavior<AdaptedResponse> {
    Behaviors::setup(move |context: &mut dyn ActorContext<AdaptedResponse>| {
      context.ask_with_status(
        &hal,
        dilated(Duration::from_secs(3)),
        |respond_to| OpenThePodBayDoorsPlease { respond_to },
        |result: Result<String, _>| match result {
          | Ok(message) => AdaptedResponse { message },
          | Err(error) => AdaptedResponse { message: format!("Request failed: {error}") },
        },
      );
      Behavior::from_extensible(Arc::new(Self))
    })
  }
}

impl ExtensibleBehavior<AdaptedResponse> for Dave {
  fn receive(
    &self,
    context: &mut dyn ActorContext<AdaptedResponse>,
    response: AdaptedResponse,
  ) -> Result<Behavior<AdaptedResponse>, ActorError> {
    context.log().info(&format!("Got response from HAL: {}", response.message));
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<AdaptedResponse>,
    _signal: &Signal,
  ) -> Result<Behavior<AdaptedResponse>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

struct GiveMeCookies {
  count: u32,
  reply_to: ActorRef<StatusReply<Cookies>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Cookies {
  count: u32,
}

// InteractionPatternsAskWithStatusTest.java L143-186: StandaloneAskSample.CookieFabric
struct CookieFabric;

impl CookieFabric {
  fn create() -> Behavior<GiveMeCookies> {
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(Self)))
  }
}

impl ExtensibleBehavior<GiveMeCookies> for CookieFabric {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<GiveMeCookies>,
    request: GiveMeCookies,
  ) -> Result<Behavior<GiveMeCookies>, ActorError> {
    let reply = if request.count >= 5 {
      StatusReply::error_message("Too many cookies.")
    } else {
      StatusReply::success(Cookies { count: request.count })
    };
    request.reply_to.tell(reply);
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<GiveMeCookies>,
    _signal: &Signal,
  ) -> Result<Behavior<GiveMeCookies>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

// InteractionPatternsAskWithStatusTest.java L194-212: NotShown.askAndPrint
fn ask_for_cookies<T: Send + 'static>(system: &ActorSystem<T>, cookie_fabric: &ActorRef<GiveMeCookies>) -> Cookies {
  let timeout = dilated(Duration::from_secs(3));
  AskPattern::ask_with_status(cookie_fabric, timeout, system.scheduler().as_ref(), |reply_to| GiveMeCookies {
    count: 3,
    reply_to,
  })
  .await_result(timeout)
}

// `InteractionPatternsAskWithStatusTest.askWithStatusExample`
// (InteractionPatternsAskWithStatusTest.java:237-244).
#[test]
fn ask_with_status_example() {
  let kit = ActorTestKit::new("InteractionPatternsAskWithStatusTest");
  let cookie_fabric = kit.spawn(CookieFabric::create());

  assert_eq!(ask_for_cookies(kit.system(), &cookie_fabric), Cookies { count: 3 });
}

// `InteractionPatternsAskWithStatusTest.askInActorWithStatusExample`
// (InteractionPatternsAskWithStatusTest.java:246-251).
#[test]
fn ask_in_actor_with_status_example() {
  let kit = ActorTestKit::new("InteractionPatternsAskWithStatusTest");
  let hal = kit.spawn(Hal::create());

  LoggingTestKit::info("Got response from HAL: Request failed: I'm sorry, Dave. I'm afraid I can't do that.")
    .expect(kit.system(), || kit.spawn(Dave::create(hal)));
}
