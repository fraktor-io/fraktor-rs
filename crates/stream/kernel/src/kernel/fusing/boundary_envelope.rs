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

//! Mailbox envelope carrying a [`BoundaryEvent`](super::ActorGraphInterpreterCommand::BoundaryEvent)
//! targeting a specific shell and boundary stage (`ActorGraphInterpreter.scala:61-148`).

use core::fmt;

use crate::kernel::stage::InputAction;

/// Executable cross-island boundary event targeting `(shell_id, stage_id)`.
pub(crate) struct BoundaryEnvelope {
  shell_id: u64,
  stage_id: usize,
  action: InputAction,
}

impl fmt::Debug for BoundaryEnvelope {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BoundaryEnvelope")
      .field("shell_id", &self.shell_id)
      .field("stage_id", &self.stage_id)
      .finish_non_exhaustive()
  }
}

impl BoundaryEnvelope {
  /// Creates a new boundary envelope targeting `stage_id` inside `shell_id`.
  pub(crate) fn new(shell_id: u64, stage_id: usize, action: InputAction) -> Self {
    Self { shell_id, stage_id, action }
  }

  /// Consumes the envelope and returns `(shell_id, stage_id, action)`.
  pub(crate) fn into_parts(self) -> (u64, usize, InputAction) {
    (self.shell_id, self.stage_id, self.action)
  }
}
