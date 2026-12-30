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

//! A command that a full handler gives back.

use super::WorkerForCommand;

/// A command that a full handler gives back to its parent, for another try. Mirrors
/// `SelectionHandler.Retry`.
#[derive(Clone, Debug)]
pub struct Retry {
  command: WorkerForCommand,
  retries_left: u32,
}

impl Retry {
  pub(super) const fn new(command: WorkerForCommand, retries_left: u32) -> Self {
    Self { command, retries_left }
  }

  /// How many more times a full handler may give the command back.
  #[must_use]
  pub const fn retries_left(&self) -> u32 {
    self.retries_left
  }

  pub(super) const fn command(&self) -> &WorkerForCommand {
    &self.command
  }
}
