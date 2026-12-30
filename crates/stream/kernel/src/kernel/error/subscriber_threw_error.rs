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

//! The failure of a subscriber that did not take an element.

use core::{error::Error, fmt};

use super::StreamError;

/// A subscriber failed in its `on_next`, which rule 2.13 of Reactive Streams forbids
/// (`StreamLayout.scala:358`).
#[derive(Clone, Debug)]
pub struct SubscriberThrewError {
  cause: StreamError,
}

impl SubscriberThrewError {
  /// The subscriber failed with `cause`.
  #[must_use]
  pub const fn new(cause: StreamError) -> Self {
    Self { cause }
  }

  /// Returns the failure of the subscriber.
  #[must_use]
  pub const fn cause(&self) -> &StreamError {
    &self.cause
  }
}

impl fmt::Display for SubscriberThrewError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Subscriber threw exception, this is in violation of rule 2:13")
  }
}

impl Error for SubscriberThrewError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.cause)
  }
}
