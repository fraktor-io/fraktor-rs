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

//! The refusal of a second subscriber (`ReactiveStreamsCompliance.scala:70-73`).

use core::{error::Error, fmt};

/// A publisher that serves one subscriber was subscribed to again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdditionalSubscriberError {
  rejector: &'static str,
}

impl AdditionalSubscriberError {
  /// The refusal by the publisher named `rejector`.
  #[must_use]
  pub const fn new(rejector: &'static str) -> Self {
    Self { rejector }
  }

  /// Returns the name of the publisher that refused the subscriber.
  #[must_use]
  pub const fn rejector(&self) -> &'static str {
    self.rejector
  }
}

impl fmt::Display for AdditionalSubscriberError {
  /// The text of `ReactiveStreamsCompliance.scala:32-33,72`.
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "{} only supports one subscriber (which is allowed, see reactive-streams specification, rule 1.11)",
      self.rejector
    )
  }
}

impl Error for AdditionalSubscriberError {}
