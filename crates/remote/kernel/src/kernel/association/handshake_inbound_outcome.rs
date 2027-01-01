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

//! Outcome of processing an inbound `HandshakeReq` or `HandshakeRsp` in [`super::AssociationRegistry`].

use alloc::vec::Vec;

use super::HandshakeCompletion;
use crate::kernel::{control::HandshakeRsp, quarantine::Quarantined};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Outcome of admitting an inbound handshake control message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandshakeInboundOutcome<M> {
  /// Accepted `HandshakeReq`: reply with `HandshakeRsp` and flush any buffered outbound messages.
  AcceptedRequest {
    /// UID registration and incarnation transition result.
    completion: HandshakeCompletion,
    /// `HandshakeRsp` carrying the local system's `UniqueAddress`.
    reply: HandshakeRsp,
    /// Outbound user messages released once the handshake completed.
    flushed: DropOneByOne<Vec<M>>,
  },
  /// Accepted `HandshakeRsp`: flush any buffered outbound messages.
  AcceptedResponse {
    /// UID registration and incarnation transition result.
    completion: HandshakeCompletion,
    /// Outbound user messages released once the handshake completed.
    flushed: DropOneByOne<Vec<M>>,
  },
  /// Dropped because `HandshakeReq.to` did not match the local canonical address or an
  /// inbound handshake carried an unaccepted protocol name.
  DeniedUnknownLocalAddress,
  /// Rejected because the peer used the local system address or collided on an owned UID.
  Rejected {
    /// UID registration decision detailing the rejection or collision.
    completion: HandshakeCompletion,
    /// `Quarantined` control message to send to the colliding peer (`ArteryTransport.scala:796-798`).
    quarantined_notice: Option<Quarantined>,
  },
}
