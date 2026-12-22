// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Outbound stream lifecycle of [`OutboundIdleAssociation`](super::OutboundIdleAssociation).

/// Lifecycle state of one outbound Artery stream (`Association.isStreamActive`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OutboundStreamState {
  /// The stream is materialized and accepts outbound envelopes.
  #[default]
  Active,
  /// The stream was stopped by the idle timer and restarts lazily on the next send.
  StoppedIdle,
  /// The stream was aborted after `stop-quarantined-after-idle` and restarts lazily on the next
  /// send.
  StoppedQuarantined,
  /// The association was removed after quarantine; no envelope is sent any more.
  Removed,
}
