// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Observation event emitted when a routed worker handles a command.

/// Summary of one [`WorkerCommand`](super::WorkerCommand) handled by a routee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerHandled {
  worker: String,
  text: String,
  broadcast: bool,
  thread: String,
}

impl WorkerHandled {
  /// Creates a new handled-work observation.
  #[must_use]
  pub const fn new(worker: String, text: String, broadcast: bool, thread: String) -> Self {
    Self { worker, text, broadcast, thread }
  }

  /// Returns the actor path name of the routee that handled the command.
  #[must_use]
  pub fn worker(&self) -> &str {
    &self.worker
  }

  /// Returns the text payload carried by the command.
  #[must_use]
  pub fn text(&self) -> &str {
    &self.text
  }

  /// Returns `true` when the handled command was a broadcast message.
  #[must_use]
  pub const fn is_broadcast(&self) -> bool {
    self.broadcast
  }

  /// Returns the name of the thread that ran the routee, which names its dispatcher.
  #[must_use]
  pub fn thread(&self) -> &str {
    &self.thread
  }
}
