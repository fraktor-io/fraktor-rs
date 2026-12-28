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

//! What the inbound compression tables need from the transport (`InboundContext`, `OutboundContext`,
//! `ArteryTransport.scala:71,246`).

use super::CompressionMessage;
use crate::kernel::control::UniqueAddress;

/// The associations as the advertisement timers of [`InboundCompressions`](super::InboundCompressions) see them.
///
/// The methods run while no lock of the tables is held. The transport owns the tables, so an implementation that
/// belongs to the transport refers to it weakly.
pub trait AdvertisementContext: Send + Sync {
  /// The local system, which the advertisements name as their sender.
  fn local(&self) -> &UniqueAddress;

  /// Whether `origin_uid` is quarantined (`associationState.isQuarantined`).
  fn is_quarantined(&self, origin_uid: u64) -> bool;

  /// Whether the ordinary outbound stream to `origin_uid` runs (`isOrdinaryMessageStreamActive`). Only then a new
  /// table is offered. One that is already on offer is resent anyway.
  fn is_ordinary_stream_active(&self, origin_uid: u64) -> bool;

  /// Sends `message` on the control stream to `origin_uid` (`OutboundContext.sendControl`).
  fn send_control(&self, origin_uid: u64, message: CompressionMessage);
}
