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

//! The compression state of one association and one UID of its peer.

use core::mem::swap;

use fraktor_remote_domain::compression_table::TableVersion;

use super::{CompressionTable, InboundCompression, OutboundCompression};

/// The inbound and outbound tables of one UID of the peer; a new incarnation of the peer starts from
/// empty tables (`HandshakeShouldDropCompressionTableSpec`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerCompression<T> {
  peer_uid: u64,
  inbound: InboundCompression<T>,
  outbound: OutboundCompression<T>,
}

impl<T: Clone + PartialEq> PeerCompression<T> {
  /// Empty tables for `peer_uid`.
  #[must_use]
  pub const fn new(peer_uid: u64) -> Self {
    Self { peer_uid, inbound: InboundCompression::new(peer_uid), outbound: OutboundCompression::new(peer_uid) }
  }

  /// The peer UID.
  #[must_use]
  pub const fn peer_uid(&self) -> u64 {
    self.peer_uid
  }

  /// The inbound tables.
  #[must_use]
  pub const fn inbound(&self) -> &InboundCompression<T> {
    &self.inbound
  }

  /// The inbound tables, mutably.
  pub const fn inbound_mut(&mut self) -> &mut InboundCompression<T> {
    &mut self.inbound
  }

  /// The outbound table.
  #[must_use]
  pub const fn outbound(&self) -> &OutboundCompression<T> {
    &self.outbound
  }

  /// The outbound table, mutably.
  pub const fn outbound_mut(&mut self) -> &mut OutboundCompression<T> {
    &mut self.outbound
  }

  /// The peer `from_uid` advertised `table` (`ArteryTransport.scala:528-578`): it is installed
  /// only when it comes from the current peer and was built for `local_uid`.
  pub fn on_advertisement(&mut self, from_uid: u64, table: CompressionTable<T>, local_uid: u64) -> bool {
    from_uid == self.peer_uid && self.outbound.begin_install(table, local_uid)
  }

  /// The peer `from_uid` acknowledged `version`. An acknowledgement of an earlier incarnation says
  /// nothing about the current tables, whose versions start over (`Codecs.scala:283-290`).
  pub fn on_advertisement_ack(&mut self, from_uid: u64, version: TableVersion) {
    if from_uid == self.peer_uid {
      self.inbound.confirm(version);
    }
  }

  /// The handshake found a new incarnation of the peer: every table of the old one is dropped.
  pub fn on_new_incarnation(&mut self, peer_uid: u64) {
    if peer_uid != self.peer_uid {
      *self = Self::new(peer_uid);
    }
  }

  pub(super) const fn swap_outbound(&mut self, other: &mut Self) {
    swap(&mut self.outbound, &mut other.outbound);
  }

  pub(super) fn clear_outbound(&mut self) {
    self.outbound = OutboundCompression::new(self.peer_uid);
  }
}
