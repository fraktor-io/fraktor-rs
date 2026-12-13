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

//! Execution shell managed by [`ActorGraphInterpreter`](super::ActorGraphInterpreter)
//! (`ActorGraphInterpreter.scala:681-943`).

use alloc::string::String;

use crate::kernel::error::StreamError;

/// Represents a single fused graph interpreter shell hosted inside an island actor.
#[derive(Debug, Clone)]
pub struct GraphInterpreterShell {
  id: u64,
  name: String,
  initialized: bool,
  completed: bool,
  aborted_with: Option<StreamError>,
  post_stop_invoked: bool,
}

impl GraphInterpreterShell {
  /// Creates a new uninitialized shell with `id` and `name`.
  #[must_use]
  pub fn new(id: u64, name: impl Into<String>) -> Self {
    Self { id, name: name.into(), initialized: false, completed: false, aborted_with: None, post_stop_invoked: false }
  }

  /// Returns the shell identifier.
  #[must_use]
  pub const fn id(&self) -> u64 {
    self.id
  }

  /// Returns the shell's diagnostic name.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns whether this shell has completed `init`.
  #[must_use]
  pub const fn is_initialized(&self) -> bool {
    self.initialized
  }

  /// Returns whether this shell has finished normally or been aborted.
  #[must_use]
  pub const fn is_completed(&self) -> bool {
    self.completed
  }

  /// Returns whether `post_stop` was invoked on this shell.
  #[must_use]
  pub const fn is_post_stop_invoked(&self) -> bool {
    self.post_stop_invoked
  }

  /// Returns the abort error if this shell was terminated abruptly.
  #[must_use]
  pub const fn aborted_with(&self) -> Option<&StreamError> {
    self.aborted_with.as_ref()
  }

  /// Initializes this shell.
  pub fn init(&mut self) {
    self.initialized = true;
  }

  /// Marks this shell as completed normally and invokes its `post_stop` cleanup.
  pub fn complete(&mut self) {
    self.completed = true;
    self.post_stop_invoked = true;
  }

  /// Aborts this shell with `error`, invoking `post_stop` even if it was still uninitialized
  /// (`ActorGraphInterpreter.scala:887-942`).
  pub fn try_abort(&mut self, error: StreamError) {
    if !self.completed {
      self.completed = true;
      self.aborted_with = Some(error);
      self.post_stop_invoked = true;
    }
  }
}
