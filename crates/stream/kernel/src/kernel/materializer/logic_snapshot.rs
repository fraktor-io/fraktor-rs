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

//! Stage logic snapshot (`MaterializerState.scala:153-157`).

use alloc::string::String;

/// Snapshot of a single stage logic hosted in a running interpreter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicSnapshot {
  index: usize,
  label: String,
  stopped: bool,
}

impl LogicSnapshot {
  /// Creates a `LogicSnapshot`.
  #[must_use]
  pub(crate) fn new(index: usize, label: impl Into<String>, stopped: bool) -> Self {
    Self { index, label: label.into(), stopped }
  }

  /// Returns the logic index within its interpreter.
  #[must_use]
  pub const fn index(&self) -> usize {
    self.index
  }

  /// Returns the human-readable label for this stage logic.
  #[must_use]
  pub fn label(&self) -> &str {
    &self.label
  }

  /// Returns whether this stage logic has stopped.
  #[must_use]
  pub const fn is_stopped(&self) -> bool {
    self.stopped
  }
}
