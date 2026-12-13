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

//! The terminal message of the actor-ref sinks (`ActorRefSinkStage.scala:62-80`,
//! `ActorRefBackpressureSinkStage.scala:81-111`).

/// Whether the target was already told how the stream ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TerminalSignal {
  signalled: bool,
}

impl TerminalSignal {
  /// Starts with nothing signalled.
  #[must_use]
  pub const fn new() -> Self {
    Self { signalled: false }
  }

  /// Records that the completion or failure message is sent, before the stage completes or fails.
  pub const fn signal(&mut self) {
    self.signalled = true;
  }

  /// Returns `true` once the completion or failure message was sent.
  #[must_use]
  pub const fn is_signalled(self) -> bool {
    self.signalled
  }

  /// Returns `true` when `postStop` must send the failure message for an
  /// `AbruptStageTerminationException`: nothing has been signalled yet.
  #[must_use]
  pub const fn abrupt_on_post_stop(self) -> bool {
    !self.signalled
  }
}

impl Default for TerminalSignal {
  fn default() -> Self {
    Self::new()
  }
}
