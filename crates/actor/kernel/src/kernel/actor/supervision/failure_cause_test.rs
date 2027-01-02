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

use alloc::boxed::Box;
use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  any,
  error::Error,
  fmt, iter,
  sync::atomic::{AtomicUsize, Ordering},
};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::actor::error::{ActorInitializationError, ActorKilledError};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::CauseLink;
use crate::kernel::actor::supervision::DeathPactError;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::actor::supervision::NoStackTrace;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::Arc;

#[derive(Debug, PartialEq, Eq)]
struct Thrown(u32);

fn thrown(value: u32) -> FailureCause {
  FailureCause::thrown(
    FailureKind::MessageHandling,
    Some(String::from("thrown")),
    Some(ErrorCause::from_payload(Box::new(Thrown(value)))),
  )
}

#[test]
fn a_decider_reads_the_value_the_actor_threw() {
  let cause = thrown(7);

  assert_eq!(cause.kind(), FailureKind::MessageHandling);
  assert_eq!(cause.message(), Some("thrown"));
  assert!(cause.is::<Thrown>());
  assert!(!cause.is::<String>());
  assert_eq!(cause.with_ref::<Thrown, _>(|value| value.0), Ok(Some(7)));
  assert_eq!(cause.with_ref::<String, _>(String::len), Ok(None));
  assert!(cause.cause().is_none() && cause.original_cause().is_none() && cause.actor_path().is_none());
}

#[test]
fn a_clone_shares_the_one_value() {
  let cause = thrown(1);
  let escalated = cause.clone();

  let nested = cause.with_ref::<Thrown, _>(|_| escalated.with_ref::<Thrown, _>(|value| value.0));

  assert!(nested.expect("the outer read takes the value").expect("the value is a Thrown").is_err());
  assert_eq!(escalated.with_ref::<Thrown, _>(|value| value.0), Ok(Some(1)));
}

// PostRestartException(actor, cause, originalCause) (Actor.scala:247-252).
#[test]
fn a_failed_restart_wraps_its_own_cause_and_the_original() {
  let path = ActorPath::from_string("pekko://test/user/child").expect("the test path is valid");
  let cause = FailureCause::from_chain(vec![
    CauseLink::wrapping(
      FailureKind::PostRestart,
      String::from("pekko://test/user/child: exception in postRestart(class Thrown)"),
      path.clone(),
      thrown(2),
    ),
    CauseLink::thrown(
      FailureKind::MessageHandling,
      Some(String::from("thrown")),
      Some(ErrorCause::from_payload(Box::new(Thrown(1)))),
    ),
  ]);

  assert_eq!(cause.kind(), FailureKind::PostRestart);
  assert!(!cause.is::<Thrown>());
  assert_eq!(cause.actor_path(), Some(&path));
  assert_eq!(cause.cause().and_then(|inner| inner.with_ref::<Thrown, _>(|value| value.0).ok().flatten()), Some(2));
  let original = cause.original_cause().expect("the failed restart wraps its original cause");
  assert_eq!(original.with_ref::<Thrown, _>(|value| value.0), Ok(Some(1)));
  assert!(original.original_cause().is_none());
}

// A chain of failed restarts grows by one cause per failure; walking it and
// dropping it use no stack per cause.
#[test]
fn a_deep_chain_is_walked_and_dropped_without_recursion() {
  const DEPTH: usize = 200_000;
  let path = ActorPath::from_string("pekko://test/user/child").expect("the test path is valid");
  let mut chain: Vec<CauseLink> =
    (0..DEPTH).map(|_| CauseLink::wrapping(FailureKind::PostRestart, String::new(), path.clone(), thrown(0))).collect();
  chain.push(CauseLink::thrown(FailureKind::MessageHandling, None, None));
  let cause = FailureCause::from_chain(chain);

  let mut links = 1;
  let mut current = cause.original_cause();
  while let Some(next) = current {
    links += 1;
    current = next.original_cause();
  }

  assert_eq!(links, DEPTH + 1);
  drop(cause);
}

/// Returns `error` as a hook returns it and as the payload of its panic.
fn returned_and_panicked<E: Error + Clone + Send + Sync + 'static>(error: &E) -> [FailureCause; 2] {
  let panicked = ErrorCause::from_payload(Box::new(error.clone()));
  [
    FailureCause::from_actor_error(error.clone().into()),
    FailureCause::thrown(FailureKind::MessageHandling, None, Some(panicked)),
  ]
}

/// `AskSupport.scala:39-42`.
#[test]
fn an_ask_timeout_leads_to_the_cause_that_it_has_of_its_own() {
  for failure in returned_and_panicked(&AskTimeoutError::caused("late", ActorError::message("inner"))) {
    assert!(failure.is::<AskTimeoutError>());
    let inner = failure.cause().expect("the timeout has a cause");
    assert_eq!(inner.message(), Some("inner"));
    assert!(inner.cause().is_none());
  }
  for failure in returned_and_panicked(&AskTimeoutError::new("late")) {
    assert!(failure.is::<AskTimeoutError>() && failure.cause().is_none());
  }
}

/// `Actor.scala:198-199` and `AskSupport.scala:39-42`.
#[test]
fn a_chain_of_initialization_failures_and_ask_timeouts_is_kept_whole() {
  let below = ActorInitializationError::from_parts(None, String::from("below"), Some(ActorError::message("inner")));
  let timeout = AskTimeoutError::caused("late", below.into());
  let error = ActorInitializationError::from_parts(None, String::from("start"), Some(timeout.into()));
  for failure in returned_and_panicked(&error) {
    assert!(failure.is::<ActorInitializationError>());
    let timeout = failure.cause().expect("the initialization failure has a cause");
    assert!(timeout.is::<AskTimeoutError>());
    let below = timeout.cause().expect("the timeout has a cause");
    assert!(below.is::<ActorInitializationError>());
    let inner = below.cause().expect("the nested failure has a cause");
    assert_eq!(inner.message(), Some("inner"));
    assert!(inner.cause().is_none());
  }
}

/// Returns the texts of `failure` and of every cause below it.
fn texts(failure: &FailureCause) -> Vec<Option<&str>> {
  iter::successors(Some(failure), |failure| failure.cause()).map(FailureCause::message).collect()
}

/// `AskSupport.scala:39-42`: the cause that the value has of its own comes first, and
/// the one that it was given comes after the last of them.
#[test]
fn a_cause_that_is_given_to_a_value_with_a_cause_comes_after_it() {
  let own = ActorError::from(AskTimeoutError::caused("own", ActorError::message("root")));
  let timeout = || AskTimeoutError::caused("outer", own.clone());
  let panicked = || ActorError::from_panic_payload(Box::new(timeout()));
  for (error, text) in [(ActorError::from(timeout()), Some("outer")), (panicked(), None)] {
    let failure = error.with_cause(ActorError::message("given"));
    assert_eq!(failure.cause().map(ToString::to_string).as_deref(), Some("own"));
    let failure = FailureCause::from_actor_error(failure);
    assert!(failure.is::<AskTimeoutError>());
    assert_eq!(texts(&failure), [text, Some("own"), Some("root"), Some("given")]);
  }
}

/// One `Throwable` stands in a chain once, and what it leads to stays.
#[test]
fn a_cause_that_the_value_has_already_is_not_added_twice() {
  let own = ActorError::message("own");
  let timeout = ActorError::from(AskTimeoutError::caused("outer", own.clone()));
  let same = FailureCause::from_actor_error(timeout.clone().with_cause(own.clone()));
  assert_eq!(texts(&same), [Some("outer"), Some("own")]);

  let longer = FailureCause::from_actor_error(timeout.clone().with_cause(own.with_cause(ActorError::message("given"))));
  assert_eq!(texts(&longer), [Some("outer"), Some("own"), Some("given")]);

  let equal = FailureCause::from_actor_error(timeout.with_cause(ActorError::message("own")));
  assert_eq!(texts(&equal), [Some("outer"), Some("own"), Some("own")], "an equal text is another failure");
}

/// `Actor.scala:177`, `Actor.scala:198-199`, `Actor.scala:247-251`, `Actor.scala:282-284` and
/// `AskSupport.scala:39`.
#[test]
fn a_panic_with_an_exception_of_the_kernel_has_the_class_of_its_value() {
  let raised = |kind, value| FailureCause::thrown(kind, Some(String::from("text")), Some(value));
  let killed = || ErrorCause::from_payload(Box::new(ActorKilledError::new("text")));
  let path = ActorPath::from_string("pekko://test/user/dead").expect("the test path is valid");
  let dead = next_actor_ref(path, Arc::new(FunctionBoundary::new(|_: &ActorRef, _: Message| {})));
  let death_pact = || ErrorCause::from_payload(Box::new(DeathPactError::new(dead.clone())));
  let timeout = || ErrorCause::from_payload(Box::new(AskTimeoutError::new("text")));
  let other = || ErrorCause::from_payload(Box::new(Thrown(1)));
  for kind in [FailureKind::MessageHandling, FailureKind::NonException] {
    for (value, class) in [
      (killed(), Some("ActorKilledException")),
      (death_pact(), Some("DeathPactException")),
      (timeout(), Some("AskTimeoutException")),
      (other(), None),
    ] {
      let cause = raised(kind, value);
      assert_eq!(cause.class_name(), class);
      assert_eq!(cause.leaves_out_stack_trace(), class.is_some(), "{class:?}");
    }
  }
  for (kind, class, leaves_out) in [
    (FailureKind::Initialization, "ActorInitializationException", false),
    (FailureKind::PostRestart, "PostRestartException", false),
    (FailureKind::Killed, "ActorKilledException", true),
    (FailureKind::DeathPact, "DeathPactException", true),
  ] {
    let cause = raised(kind, timeout());
    assert_eq!((cause.class_name(), cause.leaves_out_stack_trace()), (Some(class), leaves_out));
  }
}

/// `Throwable.toString` starts with the class. The wrappers of `Actor.scala:198-199` and
/// `Actor.scala:247-251` record no type name, and the value of a failure tells its class as well.
#[test]
fn the_logged_text_starts_with_the_class_also_where_no_type_is_recorded() {
  let path = || ActorPath::from_string("pekko://test/user/child").expect("the test path is valid");
  let text = |message: &str| Some(String::from(message));
  let killed = || Some(ErrorCause::from_payload(Box::new(ActorKilledError::new("killed"))));
  let raised = |message, value| CauseLink::thrown(FailureKind::MessageHandling, message, value);
  let post_restart = |cause| CauseLink::wrapping(FailureKind::PostRestart, String::from("failed"), path(), cause);
  for (link, expected) in [
    (
      CauseLink::initialization(String::from("not started"), Some(path()), None),
      "ActorInitializationException: not started",
    ),
    (post_restart(thrown(1)), "PostRestartException: failed"),
    (raised(text("killed"), killed()), "ActorKilledException: killed"),
    (raised(None, killed()), "ActorKilledException"),
    (raised(text("only a text"), None), "only a text"),
    (raised(None, None), "Throwable"),
    (CauseLink::thrown_with_type(FailureKind::MessageHandling, None, Some("app::Boom"), None), "app::Boom"),
    (
      CauseLink::thrown_with_type(FailureKind::MessageHandling, text("bang"), Some("app::Boom"), None),
      "app::Boom: bang",
    ),
  ] {
    assert_eq!(FailureCause::from_chain(vec![link]).logged_text(), expected);
  }
}

#[test]
fn a_recorded_type_tells_the_exception_by_its_whole_path() {
  for (type_name, leaves_out) in [
    ("app::Boom", false),
    ("app::AskTimeoutError", false),
    ("app::ActorKilledError", false),
    (any::type_name::<AskTimeoutError>(), true),
    (any::type_name::<ActorKilledError>(), true),
    (any::type_name::<DeathPactError>(), true),
  ] {
    let link = CauseLink::thrown_with_type(FailureKind::MessageHandling, None, Some(type_name), None);
    let cause = FailureCause::from_chain(vec![link]);
    assert_eq!((cause.class_name(), cause.leaves_out_stack_trace()), (Some(type_name), leaves_out));
  }
}

/// An exception of an application that mixes in `NoStackTrace` (`LoggerSpec.scala:331`).
#[derive(Debug)]
struct Marked;

impl fmt::Display for Marked {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("marked")
  }
}

impl Error for Marked {}

impl NoStackTrace for Marked {}

/// `Logging.scala:1167`: the class of a `Throwable` stays what it is, whatever happens to
/// the `Throwable`.
#[test]
fn an_error_stays_a_no_stack_trace_on_every_way_to_a_cause() {
  let below = || ActorError::message("below");
  for error in [ActorError::no_stack_trace(Marked), ActorError::custom_no_stack_trace(Marked)] {
    let caused = error.clone().with_cause(below());
    let reopened = caused.as_source().and_then(ActorError::from_source).expect("a view of a failure with a cause");
    for (way, error) in [
      ("clone", error.clone()),
      ("with_cause", caused.clone()),
      ("with_cause twice", caused.clone().with_cause(ActorError::message("last"))),
      ("from_source", reopened),
      ("from_panic_payload", ActorError::from_panic_payload(Box::new(error))),
      ("from_panic_payload with a cause", ActorError::from_panic_payload(Box::new(caused))),
    ] {
      let cause = FailureCause::from_actor_error(error.clone());
      let cloned = cause.clone();
      assert!(cause.is::<Marked>() && cause.leaves_out_stack_trace(), "{way}");
      assert!(cloned.leaves_out_stack_trace(), "{way}");
      let value = ErrorCause::from_payload(Box::new(error));
      for (kind, leaves_out) in [
        (FailureKind::MessageHandling, true),
        (FailureKind::NonException, true),
        (FailureKind::Initialization, false),
        (FailureKind::PostRestart, false),
      ] {
        let cause = FailureCause::thrown(kind, None, Some(value.clone()));
        assert_eq!(cause.leaves_out_stack_trace(), leaves_out, "{way}: {kind:?}");
      }
    }
  }
}

/// Only the failure that was made with the mark has it: neither the same type without it, nor
/// the failure above or below.
#[test]
fn the_mark_belongs_to_one_failure() {
  let marked = || ActorError::no_stack_trace(Marked);
  for (error, [this, below]) in [
    (ActorError::from(Marked).with_cause(marked()), [false, true]),
    (marked().with_cause(ActorError::custom(Marked)), [true, false]),
    (ActorError::from_panic_payload(Box::new(Marked)).with_cause(marked()), [false, true]),
  ] {
    let cause = FailureCause::from_actor_error(error);
    assert!(cause.is::<Marked>());
    assert_eq!(cause.leaves_out_stack_trace(), this);
    assert_eq!(cause.cause().map(FailureCause::leaves_out_stack_trace), Some(below));
  }
}

/// An error of an application has no class of Pekko, and its type names it as before.
#[test]
fn a_marked_error_is_otherwise_the_error_that_it_was() {
  let (marked, plain) = (ActorError::no_stack_trace(Marked), ActorError::from(Marked));
  assert_eq!(marked.cause_type(), plain.cause_type());
  assert_eq!((marked.to_string(), format!("{marked:?}")), (plain.to_string(), format!("{plain:?}")));
  assert!(marked.as_error().is_some() && ActorError::custom_no_stack_trace(Marked).as_error().is_none());
  let value = Some(ErrorCause::from_actor_error(marked));
  assert_eq!(FailureCause::thrown(FailureKind::MessageHandling, None, value).class_name(), None);
}

/// An error that gives its text `left` times, and panics from then on. Its drop panics always.
#[derive(Debug)]
struct Reluctant {
  left: usize,
  asked: AtomicUsize,
}

impl Reluctant {
  const fn new(left: usize) -> Self {
    Self { left, asked: AtomicUsize::new(0) }
  }
}

impl fmt::Display for Reluctant {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    assert!(self.asked.fetch_add(1, Ordering::Relaxed) < self.left, "the text panics");
    formatter.write_str("reluctant")
  }
}

impl Error for Reluctant {}

impl Drop for Reluctant {
  fn drop(&mut self) {
    panic!("the drop panics");
  }
}

/// An event of Pekko keeps the `Throwable` itself, whatever its `getMessage` does (`Logging.scala:816-823`).
#[test]
fn an_error_that_gives_no_text_keeps_its_type_and_its_value() {
  for (left, message) in [(1, Some("reluctant")), (0, None)] {
    let cause = FailureCause::from_actor_error(ActorError::from(Reluctant::new(left)));

    assert_eq!(cause.message(), message);
    assert_eq!(cause.cause_type(), Some(any::type_name::<Reluctant>()));
    assert!(cause.is::<Reluctant>());
    assert_eq!(cause.with_ref(|error: &Reluctant| error.asked.load(Ordering::Relaxed)), Ok(Some(1)));
  }
}
