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

/// Snapshot of the interpreters that one stream actor runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSnapshot {
  path: String,
  active_interpreters: Vec<InterpreterSnapshot>,
  new_interpreters: Vec<InterpreterSnapshot>,
}

impl StreamSnapshot {
  /// Creates a `StreamSnapshot`.
  #[must_use]
  pub(crate) const fn new(
    path: String,
    active_interpreters: Vec<InterpreterSnapshot>,
    new_interpreters: Vec<InterpreterSnapshot>,
  ) -> Self {
    Self { path, active_interpreters, new_interpreters }
  }

  /// Returns the path of the actor that runs this stream (`StreamSnapshotImpl.self`).
  #[must_use]
  pub fn path(&self) -> &str {
    &self.path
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
