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

//! Routing action produced by [`super::InboundControlJunction`].

use alloc::vec::Vec;

use super::JunctionMessage;

/// Action emitted when an inbound envelope arrives at [`super::InboundControlJunction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InboundControlAction<M> {
  /// Forward an ordinary message downstream.
  ForwardDownstream(M),
  /// Divert a control message to attached side-channel observers without forwarding downstream.
  NotifyControl {
    /// Snapshot of observer IDs in registration order at the time of notification.
    observers: Vec<u64>,
    /// The control message payload.
    message: M,
    /// Whether upstream should be pulled again because downstream still has demand.
    pull_upstream: bool,
  },
  /// Drop a message received after the junction has stopped.
  Dropped(JunctionMessage<M>),
}
