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

//! How long a [`RestartFlow`](super::RestartFlow) holds a cancellation back
//! (`RestartWithBackoffFlow.Delay`, `RestartFlow.scala:336-344`).

use core::{any::Any, time::Duration};

use crate::kernel::attributes::Attribute;

/// The time that a [`RestartFlow`](super::RestartFlow) waits, after the wrapped flow has cancelled its
/// input, for a failure of its output. The default is 50 milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancellationDelayAttribute {
  duration: Duration,
}

impl CancellationDelayAttribute {
  /// Creates the attribute with the time to wait.
  #[must_use]
  pub const fn new(duration: Duration) -> Self {
    Self { duration }
  }

  /// Returns the time to wait.
  #[must_use]
  pub const fn duration(&self) -> Duration {
    self.duration
  }
}

impl Default for CancellationDelayAttribute {
  fn default() -> Self {
    Self::new(Duration::from_millis(50))
  }
}

impl Attribute for CancellationDelayAttribute {
  fn as_any(&self) -> &dyn Any {
    self
  }
}
