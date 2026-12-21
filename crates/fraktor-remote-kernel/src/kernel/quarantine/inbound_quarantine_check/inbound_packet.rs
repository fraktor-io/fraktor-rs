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

//! Inbound packet metadata inspected by `InboundQuarantineCheck`
//! (`InboundQuarantineCheck.scala:43-83`).

use fraktor_remote_kernel_domain::framing::StreamId;

use super::InboundPacketKind;

/// Metadata of an inbound packet entering `InboundQuarantineCheck`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundPacket {
  origin_uid: u64,
  lane: StreamId,
  kind: InboundPacketKind,
  propagate_harmless: bool,
}

impl InboundPacket {
  /// Creates an inbound packet descriptor.
  #[must_use]
  pub const fn new(origin_uid: u64, lane: StreamId, kind: InboundPacketKind, propagate_harmless: bool) -> Self {
    Self { origin_uid, lane, kind, propagate_harmless }
  }

  /// Creates an inbound packet descriptor on the ordinary stream lane.
  #[must_use]
  pub const fn ordinary(origin_uid: u64, kind: InboundPacketKind, propagate_harmless: bool) -> Self {
    Self::new(origin_uid, StreamId::Ordinary, kind, propagate_harmless)
  }

  /// Origin UID carried by the inbound envelope.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// Artery stream lane (`Control`, `Ordinary`, or `Large`) that delivered the packet.
  #[must_use]
  pub const fn lane(&self) -> StreamId {
    self.lane
  }

  /// Packet kind used for quarantine reply suppression.
  #[must_use]
  pub const fn kind(&self) -> InboundPacketKind {
    self.kind
  }

  /// Whether `pekko.remote.artery.propagate-harmless-quarantine-events` is enabled.
  #[must_use]
  pub const fn propagate_harmless(&self) -> bool {
    self.propagate_harmless
  }
}
