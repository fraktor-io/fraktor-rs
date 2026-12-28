// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Commands accepted by [`ping_responder`](super::ping_responder).

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use crate::typed_receptionist::Pong;

/// Protocol of the `PingService` actor registered with the `Receptionist`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PingCommand {
  /// Sends a ping and expects a [`Pong`] reply on `reply_to`.
  Ping {
    /// Recipient of the [`Pong`] reply.
    reply_to: ActorRef<Pong>,
  },
  /// Deregisters this service instance from the `Receptionist`.
  Deregister,
}
