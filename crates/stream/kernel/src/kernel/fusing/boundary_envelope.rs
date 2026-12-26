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

use crate::kernel::stage::AsyncInput;

pub(crate) struct BoundaryEnvelope {
  shell_id: u64,
  input: AsyncInput,
}

impl fmt::Debug for BoundaryEnvelope {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BoundaryEnvelope")
      .field("shell_id", &self.shell_id)
      .field("stage_id", &self.input.stage())
      .finish_non_exhaustive()
  }
}

impl BoundaryEnvelope {
  /// Creates an envelope that carries `input` to a stage of the shell `shell_id`.
  pub(crate) const fn new(shell_id: u64, input: AsyncInput) -> Self {
    Self { shell_id, input }
  }

  /// Consumes the envelope and returns `(shell_id, input)`.
  pub(crate) fn into_parts(self) -> (u64, AsyncInput) {
    (self.shell_id, self.input)
  }
}
