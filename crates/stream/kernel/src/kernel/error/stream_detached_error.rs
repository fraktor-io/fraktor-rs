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

//! Error raised when a stream stage has already detached (`StreamDetachedException.scala`).

use alloc::{borrow::Cow, format};
use core::error;
use core::fmt;

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// Signals that the target stream stage or publisher is no longer attached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDetachedError {
  message: Cow<'static, str>,
}

impl Default for StreamDetachedError {
  /// The error that names no stage (`StreamDetachedException.scala:24`).
  fn default() -> Self {
    Self { message: Cow::Borrowed("Stream is terminated. Materialized value is detached.") }
  }
}

impl StreamDetachedError {
  /// The error of a callback whose `stage` stopped first (`streamDetachedException`, `GraphStage.scala:1677-1678`).
  pub(crate) fn of_stage(stage: &str) -> Self {
    let message = format!("Stage with GraphStageLogic {stage} stopped before async invocation was processed");
    Self { message: Cow::Owned(message) }
  }
}

impl fmt::Display for StreamDetachedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl error::Error for StreamDetachedError {}

/// The original mixes in `NoStackTrace` (`StreamDetachedException.scala:22`).
impl NoStackTrace for StreamDetachedError {}
