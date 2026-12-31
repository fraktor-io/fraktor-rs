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

//! Unit tests for [`FailureChain`], whose values panic when they are dropped.

use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;

use spin::Mutex;

use super::FailureChain;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::supervision::{ActorError, CauseLink, ErrorCause, FailureCause, FailureKind};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::catch_unwind;

type Dropped = Arc<Mutex<Vec<u8>>>;

#[derive(Debug)]
struct Held(u8, Dropped);

impl fmt::Display for Held {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "value {}", self.0)
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    self.1.lock().push(self.0);
    panic!("the drop of {} panics (expected)", self.0);
  }
}

/// An error with a cause that has a cause as well.
fn three_values() -> (ActorError, Dropped) {
  let dropped = Dropped::default();
  let [outer, middle, inner] = [1, 2, 3].map(|number| ActorError::custom(Held(number, Arc::clone(&dropped))));
  (outer.with_cause(middle.with_cause(inner)), dropped)
}

#[test]
fn the_chain_of_an_error_drops_each_value_by_itself() {
  let (error, dropped) = three_values();
  drop(DropOneByOne(FailureChain::new(Some(error))));
  assert_eq!(*dropped.lock(), [1, 2, 3]);
}

#[test]
fn the_chain_of_a_failure_cause_drops_each_value_by_itself() {
  let (error, dropped) = three_values();
  drop(DropOneByOne(FailureChain::new(Some(FailureCause::from(error)))));
  assert_eq!(*dropped.lock(), [1, 2, 3]);
}

#[test]
fn a_chain_that_an_unwind_drops_keeps_the_panics_inside() {
  let (error, dropped) = three_values();
  let outcome = catch_unwind(|| {
    let _chain = DropOneByOne(FailureChain::new(Some(error)));
    panic!("the owner panics (expected)");
  });
  let payload = outcome.expect_err("the panic of the owner goes on");
  assert_eq!(payload.downcast_ref::<&str>(), Some(&"the owner panics (expected)"));
  assert_eq!(*dropped.lock(), [1, 2, 3]);
}

#[test]
fn a_chain_gives_the_failure_first_and_then_its_causes() {
  let [outer, inner] = ["outer", "inner"].map(ActorError::message);
  let chain = FailureChain::new(Some(outer.with_cause(inner)));
  assert_eq!(chain.outermost().map(ToString::to_string).as_deref(), Some("outer"));
  let texts: Vec<_> = chain.into_iter().map(|failure| failure.to_string()).collect();
  assert_eq!(texts, ["outer", "inner"]);
  assert_eq!(FailureChain::<ActorError>::default().into_iter().count(), 0);
}

/// Two failed restarts and the failure before them, side by side in one chain. The error of each has
/// a cause.
fn failed_restarts() -> (FailureCause, Dropped) {
  let dropped = Dropped::default();
  let error = |number| ActorError::custom(Held(number, Arc::clone(&dropped)));
  let failed = |number| error(number).with_cause(error(number + 1));
  let path = ActorPath::from_string("pekko://chain/user/child").expect("the test path is valid");
  let restart = |number| {
    let text = String::from("exception in postRestart");
    CauseLink::wrapping(FailureKind::PostRestart, text, path.clone(), FailureCause::from(failed(number)))
  };
  let first = ErrorCause::from_actor_error(failed(5));
  let first = CauseLink::thrown(FailureKind::MessageHandling, None, Some(first));
  (FailureCause::from_chain(vec![restart(1), restart(3), first]), dropped)
}

#[test]
fn the_chain_of_failed_restarts_drops_each_value_by_itself() {
  let (failure, dropped) = failed_restarts();
  drop(DropOneByOne(FailureChain::new(Some(failure))));
  assert_eq!(*dropped.lock(), [1, 2, 3, 4, 5, 6]);
}

/// The first failure shares the chain with the restarts that failed behind it, and keeps them alive.
#[test]
fn the_chain_of_an_original_cause_drops_the_restarts_as_well() {
  let (failure, dropped) = failed_restarts();
  let first = failure.original_cause().and_then(|restart| restart.original_cause());
  drop(failure);
  assert_eq!(*dropped.lock(), [0; 0]);
  drop(DropOneByOne(FailureChain::new(first)));
  assert_eq!(*dropped.lock(), [1, 2, 3, 4, 5, 6]);
}

#[test]
fn a_chain_gives_each_failed_restart_with_nothing_below_it() {
  let failed = |text: &str| FailureCause::from(ActorError::message(text));
  let path = ActorPath::from_string("pekko://chain/user/child").expect("the test path is valid");
  let restart = CauseLink::wrapping(FailureKind::PostRestart, String::from("restart"), path, failed("hook"));
  let first = CauseLink::thrown(FailureKind::Killed, Some(String::from("first")), None);
  let chain = FailureChain::new(Some(FailureCause::from_chain(vec![restart, first])));
  let each: Vec<_> = chain.into_iter().collect();
  let seen: Vec<_> = each.iter().map(|failure| (failure.kind(), failure.message().unwrap_or_default())).collect();
  let expected =
    [(FailureKind::PostRestart, "restart"), (FailureKind::MessageHandling, "hook"), (FailureKind::Killed, "first")];
  assert_eq!(seen, expected);
  assert!(each.iter().all(|failure| failure.cause().is_none() && failure.original_cause().is_none()));
}
