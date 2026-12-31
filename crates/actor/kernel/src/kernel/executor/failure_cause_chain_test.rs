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

//! The cause a decider receives for a chain of failed restarts (#714).

use alloc::{boxed::Box, format, string::String, sync::Arc};

use super::super::SharedTables;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::supervision::{ActorError, ErrorCause, FailureCause, FailureKind};
use crate::kernel::dispatch::{Failure, InitializationWrapper, RestartCause, SystemMessage};
use crate::kernel::execution_host::DropBoth;
use crate::kernel::executor::FunctionBoundary;

const POST_RESTART: &str = "PostRestartException";

fn path(name: &str) -> ActorPath {
  ActorPath::from_string(&format!("pekko://chain/user/{name}")).expect("the test path is valid")
}

fn actor(name: &str) -> ActorRef {
  next_actor_ref(path(name), Arc::new(FunctionBoundary::ignoring()))
}

fn thrown(child: &ActorRef, value: u32) -> Failure {
  Failure {
    child: child.clone(),
    kind: FailureKind::MessageHandling,
    cause_name: "u32",
    cause_type: "u32",
    message: Some(String::from("thrown")),
    causes: DropBoth::new(Some(ErrorCause::from_payload(Box::new(value))), None),
    original_actor: None,
    initialization_path: None,
    escalation: false,
  }
}

/// The failure of `child`'s restart that answered `answered`, raising `value`.
fn failed_restart(child: &ActorRef, answered: &Failure, value: u32) -> Failure {
  Failure {
    kind: FailureKind::PostRestart,
    cause_name: POST_RESTART,
    causes: DropBoth::new(
      Some(ErrorCause::from_payload(Box::new(value))),
      Some(Box::new((child.path(), RestartCause::of(answered)))),
    ),
    ..thrown(child, value)
  }
}

fn value(cause: Option<&FailureCause>) -> Option<u32> {
  cause.and_then(|cause| cause.with_ref::<u32, _>(|value| *value).ok().flatten())
}

// PostRestartException(actor, cause, originalCause) names the actor whose
// restart failed (Actor.scala:247-252), at every level of the chain.
#[test]
fn a_nested_failed_restart_keeps_the_path_of_its_own_actor() {
  let child = actor("p/c");
  let parent = actor("p");
  let in_child = failed_restart(&child, &thrown(&child, 1), 2);
  let in_parent = failed_restart(&parent, &in_child, 3);

  let cause = SharedTables::failure_cause(&in_parent);

  assert_eq!(cause.kind(), FailureKind::PostRestart);
  assert_eq!(cause.actor_path(), Some(&parent.path()));
  assert_eq!(value(cause.cause()), Some(3));
  let original = cause.original_cause().expect("the parent's restart answered the child's failed restart");
  assert_eq!(original.kind(), FailureKind::PostRestart);
  assert_eq!(original.actor_path(), Some(&child.path()));
  assert!(
    original.message().is_some_and(|m| m.starts_with(&format!("{}: ", child.path()))),
    "{:?}",
    original.message()
  );
  assert_eq!(value(original.cause()), Some(2));
  let first = original.original_cause().expect("the child's restart answered its first failure");
  assert_eq!(first.kind(), FailureKind::MessageHandling);
  assert_eq!(value(Some(&first)), Some(1));
  assert!(first.original_cause().is_none());
}

// A decider that keeps restarting a failing post_restart lengthens the chain
// by one cause per failure; every failed restart stays in order.
#[test]
fn a_long_chain_of_failed_restarts_keeps_every_cause() {
  const DEPTH: u32 = 2_000;
  let child = actor("c");
  let mut failure = thrown(&child, 0);
  for value in 1..=DEPTH {
    failure = failed_restart(&child, &failure, value);
  }

  let cause = SharedTables::failure_cause(&failure);

  let mut expected = DEPTH;
  let mut current = Some(cause);
  while let Some(next) = current {
    let raised = if next.kind() == FailureKind::PostRestart { value(next.cause()) } else { value(Some(&next)) };
    assert_eq!(raised, Some(expected));
    current = next.original_cause();
    expected = expected.wrapping_sub(1);
  }
  assert_eq!(expected, u32::MAX, "every cause down to the first failure is in the chain");
}

/// A failure whose panic carried no text, as a Pekko exception whose
/// `getMessage` is `null`.
fn without_message(child: &ActorRef, value: u32) -> Failure {
  Failure { message: None, ..thrown(child, value) }
}

// A Throwable without a message has a null getMessage, and toString prints
// its name alone; an empty message is kept and printed after the colon
// (Throwable.toString).
#[test]
fn a_failure_without_a_message_keeps_none_apart_from_an_empty_message() {
  let child = actor("p/c");
  let none = without_message(&child, 1);
  let empty = Failure { message: Some(String::new()), ..thrown(&child, 1) };

  assert_eq!(SharedTables::failure_cause(&none).message(), None);
  assert_eq!(SharedTables::failure_cause(&empty).message(), Some(""));
  assert_eq!(format!("{}", RestartCause::of(&none)), "u32");
  assert_eq!(format!("{}", RestartCause::of(&empty)), "u32: ");
  let failed = format!("{}", SystemMessage::failed(Box::new(none)));
  assert!(failed.contains(",u32,"), "a failure without a message names its cause alone: {failed}");
}

// ActorInitializationException reports "No message available" when the root
// cause's getMessage is null (ActorCell.scala:695), and keeps an empty one.
#[test]
fn an_initialization_failure_without_a_message_reports_no_message_available() {
  let child = actor("p/c");
  let creation = InitializationWrapper::Creation;
  let none = Failure::of_start(child.clone(), creation, ActorError::from_panic_payload(Box::new(1_u32)));
  let empty = Failure::of_start(child.clone(), creation, ActorError::message(""));

  let none_text = SharedTables::failure_cause(&none).message().map(String::from);
  let empty_text = SharedTables::failure_cause(&empty).message().map(String::from);

  assert_eq!(
    none_text,
    Some(format!("{}: exception during creation, root cause message: [No message available]", child.path()))
  );
  assert_eq!(empty_text, Some(format!("{}: exception during creation, root cause message: []", child.path())));
  let wrapper = SharedTables::failure_cause(&none);
  assert_eq!(wrapper.cause().expect("the wrapper keeps the thrown cause").message(), None);
}

// `Recreate` carries the `Throwable` as it arrived (SystemMessage.scala:231), so an
// ActorInitializationException whose getActor is null (Actor.scala:198-204) keeps its
// class there, as it does in `Failed`.
#[test]
fn a_nameless_initialization_failure_keeps_its_kind_as_the_cause_of_a_restart() {
  let child = actor("p/c");
  let nameless = || ActorError::from(ActorInitializationError::from_parts(None, String::from("no actor"), None));
  let answered = Box::new((child.path(), RestartCause::new(nameless())));
  let failed = Failure {
    kind: FailureKind::PostRestart,
    cause_name: POST_RESTART,
    causes: DropBoth::new(Some(ErrorCause::from_payload(Box::new(1_u32))), Some(answered)),
    ..thrown(&child, 1)
  };

  let of_restart = SharedTables::failure_cause(&failed).original_cause().expect("the restart answered a failure");
  let of_failed = SharedTables::failure_cause(&Failure::new(child, nameless()));

  for cause in [of_restart, of_failed] {
    assert_eq!(cause.kind(), FailureKind::Initialization);
    assert_eq!((cause.message(), cause.actor_path()), (Some("no actor"), None));
    assert!(cause.is::<ActorInitializationError>());
  }
}
