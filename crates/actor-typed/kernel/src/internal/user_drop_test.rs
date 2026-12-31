// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

extern crate std;

use alloc::{
  boxed::Box,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::cell::RefCell;
use std::panic::{catch_unwind, resume_unwind};

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_port::PanicPayload;

use super::UserDrop;
use crate::logging::{ActorLogger, LogLevel};

/// Keeps the text of each `Error`.
#[derive(Default)]
struct RecordingLogger(RefCell<Vec<String>>);

impl ActorLogger for RecordingLogger {
  fn log(&self, level: LogLevel, message: &str, cause: Option<FailureCause>, _marker: Option<&str>) {
    assert!(level == LogLevel::Error && cause.is_some(), "an `Error` with its cause");
    self.0.borrow_mut().push(message.to_string());
  }
}

/// Panics as it is dropped, with the number that it carries.
struct Frail(u32);

impl Drop for Frail {
  fn drop(&mut self) {
    resume_unwind(Box::new(self.0));
  }
}

/// A payload whose own drop panics with a payload of the same kind.
struct Endless;

impl Drop for Endless {
  fn drop(&mut self) {
    resume_unwind(Box::new(Self));
  }
}

struct FailingLogger;

impl ActorLogger for FailingLogger {
  fn log(&self, _level: LogLevel, _message: &str, _cause: Option<FailureCause>, _marker: Option<&str>) {
    resume_unwind(Box::new("the sink fails"));
  }
}

fn number(payload: &PanicPayload) -> Option<u32> {
  payload.downcast_ref().copied()
}

#[test]
fn each_released_value_hands_over_its_own_panic() {
  let mut lost = Vec::new();
  for value in [Frail(1), Frail(2)] {
    UserDrop::release(value, &mut |payload| lost.push(number(&payload)));
  }
  assert_eq!(lost, vec![Some(1), Some(2)]);
}

#[test]
fn a_payload_that_panics_as_it_is_dropped_is_discarded() {
  let discarded = catch_unwind(|| UserDrop::discard(Box::new(Endless)));
  assert!(discarded.is_ok(), "no panic leaves");
}

#[test]
fn a_panic_is_published_as_an_error() {
  let log = RecordingLogger::default();
  UserDrop::publish(&log, Box::new("the drop fails".to_string()));
  assert_eq!(*log.0.borrow(), vec!["failure during the drop of a value that the actor kept: the drop fails"]);
}

#[test]
fn a_sink_that_fails_stops_nobody() {
  let published = catch_unwind(|| UserDrop::publish(&FailingLogger, Box::new("the drop fails")));
  assert!(published.is_ok(), "no panic leaves");
}
