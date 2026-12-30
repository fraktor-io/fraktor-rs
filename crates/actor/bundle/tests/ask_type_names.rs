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

//! The nine public types of the ask family, and the names a log shows for
//! them (#931 S10 proposals, item 3).
//!
//! S10-3 (#950) moved their definitions into the kernel crate
//! (`fraktor_actor_kernel::kernel::pattern` and `::actor`). A name is the
//! definition's path, so each name starts with `fraktor_actor_kernel::kernel::`.
//! Before the move it started with `fraktor_actor::adaptor::` (fb14591bf).

use core::any::type_name;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::Arc;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_selection::{ActorNotFound, ResolveOneError, ResolveOneFuture};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{
  AskError, AskFuture, ErrorMessage, StatusAskError, StatusAskFuture, StatusReply, StatusReplyAck,
};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;

/// The name of each type, which is the path of its definition in the kernel
/// crate (#950).
const ASK_FUTURE: &str = "fraktor_actor_kernel::kernel::pattern::ask_future::AskFuture";
const ASK_ERROR: &str = "fraktor_actor_kernel::kernel::pattern::ask_error::AskError";
const STATUS_ASK_FUTURE: &str = "fraktor_actor_kernel::kernel::pattern::status_ask_future::StatusAskFuture";
const STATUS_ASK_ERROR: &str = "fraktor_actor_kernel::kernel::pattern::status_ask_error::StatusAskError";
const STATUS_REPLY: &str = "fraktor_actor_kernel::kernel::pattern::status_reply::StatusReply";
const STATUS_REPLY_ACK: &str = "fraktor_actor_kernel::kernel::pattern::status_reply_ack::StatusReplyAck";
const ERROR_MESSAGE: &str = "fraktor_actor_kernel::kernel::pattern::error_message::ErrorMessage";
const RESOLVE_ONE_FUTURE: &str =
  "fraktor_actor_kernel::kernel::actor::actor_selection::resolve_one_future::ResolveOneFuture";
const ACTOR_NOT_FOUND: &str = "fraktor_actor_kernel::kernel::actor::actor_selection::actor_not_found::ActorNotFound";

#[test]
fn the_nine_types_are_built_and_named_after_their_definitions() {
  let mut system = ActorSystem::new("AskTypeNames", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(&system);
  let silent = system.function_ref("silent", |_: Option<&ActorRef>, _: Message| {});

  let ask: AskFuture = silent.ask("question");
  let wait: AskError = ask.try_await_result(Duration::ZERO).expect_err("nobody answers");
  let status_ask: StatusAskFuture =
    silent.ask_with_status("question", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(1))));
  let status_failure: StatusAskError = status_ask
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect_err("nobody answers");
  let reply: StatusReply = StatusReply::error_message("refused");
  let error: &ErrorMessage = reply.get_error().and_then(|error| error.downcast_ref()).expect("an error message");
  let ack: StatusReplyAck = StatusReplyAck;
  let missing = silent.path().root().with_child("user").with_child("missing");
  let resolve: ResolveOneFuture = system
    .actor_selection(&missing)
    .resolve_one(Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(50))));
  let not_found: ActorNotFound =
    match resolve.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1))) {
      | Err(ResolveOneError::NotFound(not_found)) => not_found,
      | other => panic!("nothing is there, so the resolve fails with ActorNotFound, got {other:?}"),
    };

  assert!(matches!(wait, AskError::WaitTimedOut));
  assert!(matches!(status_failure, StatusAskError::Ask(_)));
  assert_eq!(error.to_string(), "refused");
  assert_eq!(not_found.path().to_string(), missing.to_string());
  assert_eq!(type_name::<AskFuture>(), ASK_FUTURE);
  assert_eq!(type_name::<AskError>(), ASK_ERROR);
  assert_eq!(type_name::<StatusAskFuture>(), STATUS_ASK_FUTURE);
  assert_eq!(type_name::<StatusAskError>(), STATUS_ASK_ERROR);
  assert_eq!(type_name::<StatusReply>(), STATUS_REPLY);
  assert_eq!(core::any::type_name_of_val(&ack), STATUS_REPLY_ACK);
  assert_eq!(type_name::<ErrorMessage>(), ERROR_MESSAGE);
  assert_eq!(type_name::<ResolveOneFuture>(), RESOLVE_ONE_FUTURE);
  assert_eq!(type_name::<ActorNotFound>(), ACTOR_NOT_FOUND);
}

#[test]
fn a_status_reply_payload_is_reported_under_its_definition() {
  let reported = Message::new(StatusReply::success(Message::new(StatusReplyAck))).payload_type_name();
  assert_eq!(reported, STATUS_REPLY);

  let reported = Message::new(StatusReplyAck).payload_type_name();
  assert_eq!(reported, STATUS_REPLY_ACK);
}

#[test]
fn a_dead_letter_names_a_status_reply_under_its_definition() {
  use core::num::NonZeroU32;

  use fraktor_actor_kernel::kernel::actor::{
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    PoisonPill, Terminated,
  };
  use fraktor_testkit::event_filter::EventFilter;
  use fraktor_testkit::fraktorspec::FraktorSpec;
  use fraktor_testkit::test_actors::echo_actor_props;

  let mut spec = FraktorSpec::new("AskTypeDeadLetter");
  let limit = DeadLetterLogLimit::Count(NonZeroU32::new(10).expect("10 is not zero"));
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(limit, None));
  let test_actor = spec.test_actor();
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, test_actor.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);

  let payload = STATUS_REPLY;
  let expected =
    format!("Message [{payload}] from {test_actor} to {dead_actor} was not delivered. [1] dead letters encountered");
  let system = spec.system_mut();
  EventFilter::info().start(&expected).with_occurrences(1).intercept(system, || {
    dead_actor.tell(StatusReply::success(Message::new(StatusReplyAck)), test_actor.clone());
  });
}
