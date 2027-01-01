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

//! What becomes of a stage, and of the error that it has asked the supervision decider about.

use fraktor_stream_domain::supervision::SupervisionDirective;

use crate::kernel::{buffer::release, error::StreamError};

/// The answer of [`SupervisionDecider::rule`](super::SupervisionDecider::rule). Only a stage that fails gets the error
/// back, so that no stage that goes on can hold it behind its next signal.
pub(crate) enum SupervisionRuling {
  /// The stage fails with the error (`Supervision.Stop`).
  Fail(StreamError),
  /// The error is released, and the stage goes on (`Supervision.Resume`).
  Resume,
  /// The error is released, and the stage goes on without its state (`Supervision.Restart`).
  Restart,
}

impl SupervisionRuling {
  /// Carries `directive` out on `error`.
  pub(crate) fn of(directive: SupervisionDirective, error: StreamError) -> Self {
    match directive {
      | SupervisionDirective::Stop => Self::Fail(error),
      | SupervisionDirective::Resume => {
        release(error);
        Self::Resume
      },
      | SupervisionDirective::Restart => {
        release(error);
        Self::Restart
      },
    }
  }
}
