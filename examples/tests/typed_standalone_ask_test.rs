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

//! Integration tests for the standalone `AskPattern` (`ask` and `ask_with_status`) examples.
//!
//! Threshold rejections and silent-actor timeouts serve as negative controls for both patterns.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
use fraktor_actor_kernel::kernel::pattern::StatusAskError;
use fraktor_actor_typed_kernel::{behavior::Behaviors, pattern::AskPattern};
use fraktor_examples::typed_standalone_ask::{
  cookie_fabric, cookie_fabric_with_status, request_cookies_ignoring_reply, CookieJarReply, Cookies, GiveMeCookies,
  GiveMeCookiesWithStatus, TOO_MANY_COOKIES_REASON, TOO_MANY_COOKIES_THRESHOLD,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

#[test]
fn standalone_ask_returns_cookies_below_threshold() {
  let mut kit = quiet_kit("StandaloneAskSuccess");
  let fabric = kit.spawn(cookie_fabric());
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for count in [3, TOO_MANY_COOKIES_THRESHOLD - 1] {
    let future = AskPattern::ask(&fabric, timeout, scheduler.as_ref(), |reply_to| GiveMeCookies { count, reply_to });
    assert_eq!(future.await_result(timeout), CookieJarReply::Cookies(count));
  }

  kit.shutdown_test_kit();
}

#[test]
fn standalone_ask_rejects_requests_at_or_above_threshold() {
  let mut kit = quiet_kit("StandaloneAskInvalidRequest");
  let fabric = kit.spawn(cookie_fabric());
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for count in [TOO_MANY_COOKIES_THRESHOLD, 6] {
    let future = AskPattern::ask(&fabric, timeout, scheduler.as_ref(), |reply_to| GiveMeCookies { count, reply_to });
    assert_eq!(future.await_result(timeout), CookieJarReply::InvalidRequest(TOO_MANY_COOKIES_REASON.to_owned()));
  }

  kit.shutdown_test_kit();
}

#[test]
fn standalone_ask_times_out_when_actor_never_replies() {
  let mut kit = quiet_kit("StandaloneAskTimeout");
  let silent = kit.spawn(Behaviors::ignore::<GiveMeCookies>());
  let scheduler = kit.system().scheduler();
  let ask_timeout = kit.test_kit_settings().dilated(Duration::from_millis(50));
  let await_timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  let future =
    AskPattern::ask(&silent, ask_timeout, scheduler.as_ref(), |reply_to| GiveMeCookies { count: 1, reply_to });
  let error = future.try_await_result(await_timeout).expect_err("ask against silent actor must time out");
  assert!(matches!(error, AskError::AskTimedOut(_)), "expected AskError::AskTimedOut, got {error:?}");

  kit.shutdown_test_kit();
}

#[test]
fn standalone_ask_with_status_unwraps_success_below_threshold() {
  let mut kit = quiet_kit("StandaloneAskWithStatusSuccess");
  let fabric = kit.spawn(cookie_fabric_with_status());
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for count in [3, TOO_MANY_COOKIES_THRESHOLD - 1] {
    let future = AskPattern::ask_with_status(&fabric, timeout, scheduler.as_ref(), |reply_to| {
      GiveMeCookiesWithStatus { count, reply_to }
    });
    assert_eq!(future.try_await_result(timeout).expect("expected successful status reply"), Cookies(count));
  }

  kit.shutdown_test_kit();
}

#[test]
fn standalone_ask_with_status_surfaces_error_message_at_or_above_threshold() {
  let mut kit = quiet_kit("StandaloneAskWithStatusError");
  let fabric = kit.spawn(cookie_fabric_with_status());
  let scheduler = kit.system().scheduler();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  for count in [TOO_MANY_COOKIES_THRESHOLD, 6] {
    let future = AskPattern::ask_with_status(&fabric, timeout, scheduler.as_ref(), |reply_to| {
      GiveMeCookiesWithStatus { count, reply_to }
    });
    let error = future.try_await_result(timeout).expect_err("expected StatusReply error");
    match error {
      | StatusAskError::Reply(cause) => {
        let message = cause.downcast_ref::<ErrorMessage>().expect("expected ErrorMessage cause");
        assert_eq!(message.message(), TOO_MANY_COOKIES_REASON);
      },
      | other => panic!("expected StatusAskError::Reply, got {other:?}"),
    }
  }

  kit.shutdown_test_kit();
}

#[test]
fn standalone_ask_with_status_times_out_when_actor_never_replies() {
  let mut kit = quiet_kit("StandaloneAskWithStatusTimeout");
  let silent = kit.spawn(Behaviors::ignore::<GiveMeCookiesWithStatus>());
  let scheduler = kit.system().scheduler();
  let ask_timeout = kit.test_kit_settings().dilated(Duration::from_millis(50));
  let await_timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  let future = AskPattern::ask_with_status(&silent, ask_timeout, scheduler.as_ref(), |reply_to| {
    GiveMeCookiesWithStatus { count: 1, reply_to }
  });
  let error = future.try_await_result(await_timeout).expect_err("ask_with_status against silent actor must time out");
  assert!(
    matches!(error, StatusAskError::Ask(AskError::AskTimedOut(_))),
    "expected StatusAskError::Ask(AskError::AskTimedOut), got {error:?}"
  );

  kit.shutdown_test_kit();
}

#[test]
fn ignored_reply_is_dropped_without_a_dead_letter() {
  let mut kit = ActorTestKit::new("typed-standalone-ask-ignore-reply-test");
  let fabric = kit.spawn_named(cookie_fabric(), "cookie-fabric");

  LoggingTestKit::dead_letters()
    .with_occurrences(0)
    .expect(kit.system(), || request_cookies_ignoring_reply(&fabric, kit.system(), 3));

  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let future = AskPattern::ask(&fabric, timeout, kit.system().scheduler().as_ref(), |reply_to| GiveMeCookies {
    count: 2,
    reply_to,
  });
  assert_eq!(future.try_await_result(timeout).expect("the fabric still replies"), CookieJarReply::Cookies(2));

  kit.shutdown_test_kit();
}
