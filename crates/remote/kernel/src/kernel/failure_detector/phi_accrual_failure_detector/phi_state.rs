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

//! The state that a heartbeat replaces (`PhiAccrualFailureDetector.scala:132`).

use super::HeartbeatHistory;

/// The history and the time of the last heartbeat.
pub(super) struct PhiState {
  pub(super) history: HeartbeatHistory,
  pub(super) timestamp_ms: Option<u64>,
}
