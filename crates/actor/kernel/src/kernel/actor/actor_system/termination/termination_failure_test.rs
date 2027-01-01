// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the failure of the end of a system.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::ToString;
use core::error::Error;
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};

use super::TerminationFailure;
use crate::kernel::actor::supervision::ActorError;

/// A panic payload whose drop panics.
struct Frail;

impl Drop for Frail {
  fn drop(&mut self) {
    panic_any("the payload fails to drop");
  }
}

fn frail() -> TerminationFailure {
  TerminationFailure::new(ActorError::from_panic_payload(Box::new(Frail)))
}

#[test]
fn it_reads_as_what_the_log_handler_raised() {
  let failure = TerminationFailure::new(ActorError::from_panic_payload(Box::new("handler")));
  assert_eq!(failure.cause().downcast_ref::<&str>(), Some(&"handler"));
  assert_eq!(failure.to_string(), "handler");
  assert_eq!(format!("{failure:?}"), "TerminationFailure(\"handler\")");
  assert!(failure.source().is_none());
}

#[test]
fn its_source_is_the_cause_below_what_was_raised() {
  let below = ActorError::message("below");
  let failure = TerminationFailure::new(ActorError::message("handler").with_cause(below));
  assert_eq!(failure.to_string(), "handler");
  assert_eq!(failure.source().map(ToString::to_string).as_deref(), Some("below"));
}

#[test]
fn a_copy_is_equal_and_another_failure_is_not() {
  let failure = TerminationFailure::new(ActorError::message("handler"));
  assert_eq!(failure.clone(), failure);
  assert_ne!(TerminationFailure::new(ActorError::message("handler")), failure);
}

#[test]
fn a_payload_that_panics_as_it_drops_stays_inside() {
  let failure = frail();
  let copy = failure.clone();
  drop(failure);
  assert!(catch_unwind(AssertUnwindSafe(|| drop(copy))).is_ok());
}

#[test]
fn a_payload_that_panics_as_it_drops_does_not_end_the_process_while_another_panic_unwinds() {
  let raised = catch_unwind(|| {
    let _failure = frail();
    panic_any("first");
  })
  .expect_err("the body panics");
  assert_eq!(raised.downcast_ref::<&str>(), Some(&"first"));
}
