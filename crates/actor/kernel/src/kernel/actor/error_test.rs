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

//! What the errors that cross the wire carry (#2933).

use std::error::Error;
use std::string::{String, ToString};
use std::vec;

use super::*;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::supervision::{ActorError, StackTraceElement, Throwable};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

/// `Actor.scala:198-211`.
#[test]
fn an_initialization_failure_names_its_actor_and_leads_to_its_cause() {
  let system = ActorSystem::new("InitializationFailure", Arc::new(ChannelBoundary::new()));
  let actor = system.dead_letters();
  let cause = ActorError::from(IllegalStateException::terminating());
  let error = ActorInitializationError::from_parts(Some(actor.clone()), String::from("test"), Some(cause.clone()));
  assert_eq!(error.to_string(), std::format!("{}: test", actor.path()));
  assert_eq!((error.actor(), error.cause()), (Some(&actor), Some(&cause)));
  assert!(error.source().expect("the cause is an error").is::<IllegalStateException>());

  let plain = ActorInitializationError::new(String::from("test"));
  assert_eq!((plain.to_string().as_str(), plain.actor(), plain.cause()), ("test", None, None));
  assert!(plain.source().is_none());
  let nobody = ActorInitializationError::from_parts(Some(actor.no_sender()), String::from("test"), None);
  assert_eq!(nobody, plain, "`noSender` is Pekko's `null`");
}

/// `AskSupport.scala:39-42`.
#[test]
fn an_ask_timeout_leads_to_its_cause() {
  let cause = ActorError::message("below");
  let error = AskTimeoutException::caused("late", cause.clone());
  assert_eq!((error.message(), error.cause()), ("late", Some(&cause)));
  assert_eq!(error.source().expect("the cause is an error").to_string(), "below");
  assert!(AskTimeoutException::new("late").cause().is_none());
}

/// `Throwable.getCause`, link by link: a cause that was given to the failure below
/// is reached too, also under a value that is no `Error` itself.
#[test]
fn a_source_leads_on_to_the_causes_that_were_given_below_it() {
  fn texts(error: &(dyn Error + 'static)) -> vec::Vec<String> {
    let mut texts = vec![error.to_string()];
    let mut below = error.source();
    while let Some(cause) = below {
      texts.push(cause.to_string());
      below = cause.source();
    }
    texts
  }
  let leaf = || ActorError::message("leaf").with_cause(ActorError::message("root"));
  let middles = [ActorError::from(AskTimeoutException::new("middle")), ActorError::custom("middle")];
  for middle in middles {
    let cause = middle.with_cause(leaf());
    let start = ActorInitializationError::from_parts(None, String::from("top"), Some(cause.clone()));
    assert_eq!(texts(&start), ["top", "middle", "leaf", "root"]);
    assert_eq!(texts(&AskTimeoutException::caused("top", cause.clone())), ["top", "middle", "leaf", "root"]);

    let source = start.source().and_then(ActorError::from_source).expect("the failure behind the source");
    assert_eq!((source.cause_type(), source.cause()), (cause.cause_type(), cause.cause()));
  }
  let own = AskTimeoutException::caused("middle", ActorError::message("own"));
  let cause = ActorError::from(own).with_cause(ActorError::message("given"));
  assert_eq!(texts(&AskTimeoutException::caused("top", cause)), ["top", "middle", "own", "given"]);
}

/// `Actor.scala:177, 184, 275`.
#[test]
fn the_errors_with_a_text_alone_keep_it_and_the_frames_that_arrive() {
  fn check(mut error: impl Throwable) {
    assert_eq!(error.to_string(), "text");
    assert!(error.stack_trace().is_empty());
    let frames = vec![StackTraceElement::new("Shop", "order", None, 42)];
    error.set_stack_trace(frames.clone());
    assert_eq!(error.stack_trace(), frames);
  }
  check(ActorKilledError::new("text"));
  check(InvalidActorNameError::invalid_name(String::from("text")));
  check(InvalidMessageError::new("text"));
}

/// The text of a dead letter, as the case class prints its option.
#[test]
fn a_create_shows_its_failure() {
  assert_eq!(SystemMessage::Create { failure: None }.to_string(), "Create(None)");
  let failure = Some(ActorInitializationError::new(String::from("test")));
  let text = SystemMessage::Create { failure }.to_string();
  assert!(text.starts_with("Create(Some(") && text.ends_with("ActorInitializationError: test))"), "{text}");
}
