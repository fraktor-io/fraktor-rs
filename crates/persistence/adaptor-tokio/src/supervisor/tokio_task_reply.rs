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

//! Session-tagged terminal reply delivered from a supervised Tokio persistence task.

use crate::driver::TokioDriverError;

use super::TokioPersistenceResponse;

/// Single terminal reply emitted by a supervised Tokio persistence task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokioTaskReply {
  /// Session identifier active when the task was spawned.
  pub session_id: u64,
  /// Monotonic request identifier allocated by [`super::TokioTaskSupervisor`].
  pub request_id: u64,
  /// Either the completed storage response or the terminal supervision error.
  pub outcome: Result<TokioPersistenceResponse, TokioDriverError>,
}
