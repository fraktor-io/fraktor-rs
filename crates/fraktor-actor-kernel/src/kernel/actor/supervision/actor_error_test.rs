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

use alloc::{format, string::ToString, vec};
use core::{error::Error, fmt};

use crate::kernel::actor::{
  actor_path::ActorPath,
  supervision::{ActorError, CauseLink, ErrorCause, FailureCause, FailureKind},
};

use crate::kernel::sync::Arc;
impl ActorError {
  pub(crate) fn to_error_cause(&self) -> ErrorCause {
    ErrorCause::Shared(Arc::clone(&self.value))
  }
}

#[derive(Debug, PartialEq, Eq)]
struct RootError(&'static str);

impl fmt::Display for RootError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl Error for RootError {}

#[derive(Debug)]
struct OuterError {
  code: u32,
  source: RootError,
}

impl fmt::Display for OuterError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "outer failure {}", self.code)
  }
}

impl Error for OuterError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.source)
  }
}

#[derive(Debug, PartialEq, Eq)]
struct CustomNonError(u64);

impl fmt::Display for CustomNonError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "custom#{}", self.0)
  }
}

fn fallible_with_question_mark() -> Result<(), ActorError> {
  let _parsed: u32 = "not-a-number".parse()?;
  Ok(())
}

fn fallible_custom_error() -> Result<(), ActorError> {
  Err(OuterError { code: 42, source: RootError("disk full") })?;
  Ok(())
}

#[test]
fn blanket_from_supports_question_mark_and_source_chain() {
  let parse_err = fallible_with_question_mark().expect_err("parse should fail");
  assert!(parse_err.is::<core::num::ParseIntError>());
  assert!(parse_err.downcast_ref::<core::num::ParseIntError>().is_some());
  assert_eq!(parse_err.cause_type(), core::any::type_name::<core::num::ParseIntError>());
  assert!(parse_err.as_error().is_some());

  let outer = fallible_custom_error().expect_err("outer should fail");
  assert!(outer.is::<OuterError>());
  assert!(!outer.is::<RootError>());
  assert_eq!(outer.downcast_ref::<OuterError>().map(|e| e.code), Some(42));
  assert_eq!(outer.cause_type(), core::any::type_name::<OuterError>());
  assert_eq!(outer.to_string(), "outer failure 42");
  assert!(format!("{outer:?}").contains("OuterError"));

  let err_ref = outer.as_error().expect("Error impl must be projected");
  let source = err_ref.source().expect("source chain must be preserved");
  assert_eq!(source.to_string(), "disk full");

  let boxed = outer.clone().into_boxed_error();
  assert_eq!(boxed.to_string(), "outer failure 42");
  assert_eq!(boxed.source().map(ToString::to_string).as_deref(), Some("disk full"));
}

#[test]
fn message_and_custom_preserve_display_and_concrete_type() {
  let msg = ActorError::message("actor rejected input");
  assert_eq!(msg.to_string(), "actor rejected input");
  assert!(msg.as_error().is_some());

  let custom = ActorError::custom(CustomNonError(7));
  assert!(custom.is::<CustomNonError>());
  assert_eq!(custom.downcast_ref::<CustomNonError>(), Some(&CustomNonError(7)));
  assert_eq!(custom.cause_type(), core::any::type_name::<CustomNonError>());
  assert_eq!(custom.to_string(), "custom#7");
  assert!(custom.as_error().is_none());

  let boxed = custom.into_boxed_error();
  assert_eq!(boxed.to_string(), "custom#7");
  assert!(boxed.source().is_none());
}

#[test]
fn same_instance_tracks_arc_pointer_identity() {
  let first = ActorError::from(RootError("boom"));
  let cloned = first.clone();
  let distinct = ActorError::from(RootError("boom"));

  assert!(first.same_instance(&cloned));
  assert!(!first.same_instance(&distinct));
}

#[test]
fn bridges_zero_copy_into_error_cause_shared_and_failure_cause_chain() {
  let err = ActorError::from(OuterError { code: 9, source: RootError("root") });
  let via_ref = err.to_error_cause();
  let via_into = ErrorCause::from_actor_error(err.clone());

  assert!(via_ref.same_value(&via_into));
  assert!(via_ref.shared().is_some());
  assert!(via_ref.is::<OuterError>());

  let leaf = FailureCause::thrown(FailureKind::MessageHandling, Some(err.to_string()), Some(via_into));
  assert!(leaf.is::<OuterError>());
  assert_eq!(leaf.message(), Some("outer failure 9"));

  // Nested with_ref never returns CauseReadBusy because ActorError uses ErrorCause::Shared.
  let nested = leaf
    .with_ref::<OuterError, _>(|outer| {
      let inner = leaf.with_ref::<OuterError, _>(|again| again.code).expect("shared cause never busy");
      (outer.code, inner)
    })
    .expect("shared cause never busy");
  assert_eq!(nested, Some((9, Some(9))));

  let path = ActorPath::from_string("pekko://sys/user/worker").expect("the test path is valid");
  let wrapped = FailureCause::from_chain(vec![CauseLink::wrapping(
    FailureKind::Initialization,
    "init failed".to_string(),
    path,
    leaf,
  )]);
  assert_eq!(wrapped.kind(), FailureKind::Initialization);
  let inner = wrapped.cause().expect("wrapper carries original cause");
  assert!(inner.is::<OuterError>());
  assert_eq!(inner.message(), Some("outer failure 9"));
}
