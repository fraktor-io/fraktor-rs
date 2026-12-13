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

//! The exception class tested by an identified circuit breaker.

/// The class of a failed call before applying the exception allowlist.
///
/// Pekko compares the exact class name, or the immediate cause's class in
/// the special case of a completion exception (`CircuitBreaker.scala:747-752`).
#[derive(Clone, Copy)]
pub enum CircuitBreakerFailureClass<'a> {
  /// The failed value's concrete class.
  Direct(&'a str),
  /// A completion exception and its optional immediate cause's class.
  Completion(Option<&'a str>),
}

impl<'a> CircuitBreakerFailureClass<'a> {
  /// The name Pekko checks against the allowlist, if there is one.
  #[must_use]
  pub const fn allowlist_class(self) -> Option<&'a str> {
    match self {
      | Self::Direct(class) => Some(class),
      | Self::Completion(cause) => cause,
    }
  }
}
