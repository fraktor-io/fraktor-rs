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

//! Result of advancing virtual time in [`super::AssociationRegistry::on_tick`].

use alloc::vec::Vec;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::kernel::control::HandshakeReq;

/// Retry requests, timed-out peer addresses, and dead-lettered messages produced on a tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickOutcome<M> {
  retry_requests: Vec<HandshakeReq>,
  dead_letters: DropOneByOne<Vec<(Address, M)>>,
  timed_out: Vec<Address>,
}

impl<M> TickOutcome<M> {
  /// Constructs a tick outcome from its emitted slices.
  #[must_use]
  pub const fn new(
    retry_requests: Vec<HandshakeReq>,
    dead_letters: Vec<(Address, M)>,
    timed_out: Vec<Address>,
  ) -> Self {
    Self { retry_requests, dead_letters: DropOneByOne(dead_letters), timed_out }
  }

  /// `HandshakeReq` messages to retransmit while waiting for replies.
  #[must_use]
  pub fn retry_requests(&self) -> &[HandshakeReq] {
    &self.retry_requests
  }

  /// Buffered outbound messages drained to dead letters on handshake timeout.
  #[must_use]
  pub fn dead_letters(&self) -> &[(Address, M)] {
    &self.dead_letters
  }

  /// Remote addresses whose outbound handshake timed out on this tick.
  #[must_use]
  pub fn timed_out(&self) -> &[Address] {
    &self.timed_out
  }
}
