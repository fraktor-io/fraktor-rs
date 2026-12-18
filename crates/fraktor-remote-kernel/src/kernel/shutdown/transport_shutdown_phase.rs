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

//! Lifecycle phase of [`ArteryTransportShutdown`](super::ArteryTransportShutdown).

/// Phase of coordinated Artery transport shutdown (`ArteryTransport.scala:643-705`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TransportShutdownPhase {
  /// The transport is running and has not been asked to shut down.
  #[default]
  Running,
  /// Shutdown started and associations are flushing (`FlushOnShutdown`).
  Flushing,
  /// The kill switch was pulled and the transport waits for streams or `shutdown-streams-timeout`.
  DrainingStreams,
  /// `shutdownTransport` was started exactly once and is completing.
  ShuttingDownTransport,
  /// The transport shut down; further shutdown requests complete immediately.
  Terminated,
}
