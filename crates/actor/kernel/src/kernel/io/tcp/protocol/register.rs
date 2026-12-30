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

//! The command that gives a connection its handler.

use crate::kernel::actor::actor_ref::ActorRef;

/// Gives a connection its handler, which gets what the peer sends.
///
/// Mirrors `Tcp.Register`. A connection stops when nobody registers within `register-timeout`.
#[derive(Clone, Debug)]
pub struct Register {
  handler: ActorRef,
  use_resume_writing: bool,
}

impl Register {
  /// Registers `handler`. The connection ends with it.
  #[must_use]
  pub const fn new(handler: ActorRef) -> Self {
    Self { handler, use_resume_writing: true }
  }

  /// Sets whether the connection refuses every write after a refused one until somebody sends
  /// [`ResumeWriting`](super::TcpCommand::ResumeWriting). The default is `true`.
  #[must_use]
  pub const fn with_resume_writing(mut self, enabled: bool) -> Self {
    self.use_resume_writing = enabled;
    self
  }

  /// Who gets what the peer sends.
  #[must_use]
  pub const fn handler(&self) -> &ActorRef {
    &self.handler
  }

  /// Whether a refused write suspends the writing.
  #[must_use]
  pub const fn uses_resume_writing(&self) -> bool {
    self.use_resume_writing
  }
}
