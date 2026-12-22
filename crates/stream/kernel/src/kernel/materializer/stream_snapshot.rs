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

//! Stream-level snapshot (`MaterializerState.scala:90-109`).

use alloc::{string::String, vec::Vec};

use super::InterpreterSnapshot;

/// Snapshot of all active interpreters belonging to a materialized stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSnapshot {
  stream_name: String,
  active_interpreters: Vec<InterpreterSnapshot>,
  new_interpreters: Vec<InterpreterSnapshot>,
}

impl StreamSnapshot {
  /// Creates a `StreamSnapshot`.
  #[must_use]
  pub fn new(
    stream_name: impl Into<String>,
    active_interpreters: Vec<InterpreterSnapshot>,
    new_interpreters: Vec<InterpreterSnapshot>,
  ) -> Self {
    Self { stream_name: stream_name.into(), active_interpreters, new_interpreters }
  }

  /// Returns the diagnostic name of this stream.
  #[must_use]
  pub fn stream_name(&self) -> &str {
    &self.stream_name
  }

  /// Returns snapshots of all currently running interpreters.
  #[must_use]
  pub fn active_interpreters(&self) -> &[InterpreterSnapshot] {
    &self.active_interpreters
  }

  /// Returns snapshots of newly registered, uninitialized interpreters.
  #[must_use]
  pub fn new_interpreters(&self) -> &[InterpreterSnapshot] {
    &self.new_interpreters
  }
}
