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

//! Result of offering an outbound user message to [`super::AssociationRegistry`].

use alloc::vec::Vec;

use crate::kernel::control::HandshakeReq;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Outbound actions produced by a single `AssociationRegistry::send` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundDispatch<M> {
  association_id: u32,
  handshake_req: Option<HandshakeReq>,
  delivered: DropOneByOne<Vec<M>>,
}

impl<M> OutboundDispatch<M> {
  /// Constructs a dispatch result for `association_id`.
  #[must_use]
  pub const fn new(association_id: u32, handshake_req: Option<HandshakeReq>, delivered: Vec<M>) -> Self {
    Self { association_id, handshake_req, delivered: DropOneByOne(delivered) }
  }

  /// Identifier of the target remote association.
  #[must_use]
  pub const fn association_id(&self) -> u32 {
    self.association_id
  }

  /// `HandshakeReq` to transmit before any user frames, when starting or restarting a lane.
  #[must_use]
  pub const fn handshake_req(&self) -> Option<&HandshakeReq> {
    self.handshake_req.as_ref()
  }

  /// User messages ready for immediate transmission.
  #[must_use]
  pub fn delivered(&self) -> &[M] {
    &self.delivered
  }
}
