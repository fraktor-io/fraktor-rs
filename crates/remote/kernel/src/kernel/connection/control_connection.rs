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

//! The connection of an association's control stream (`ArteryTransport.scala:750-752`,
//! `Association.scala:333-340`).

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel_domain::framing::{FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};

use super::OutboundConnection;
use crate::kernel::{
  compression::CompressionMessage,
  envelope::{EnvelopeBufferPool, OutboundEnvelope},
  handshake::{ControlSender, HandshakeMessage, HandshakeOutlet, HandshakeReply, OutboundItem},
  instrument::RemoteInstruments,
  quarantine::Quarantined,
  system_message::SystemDeliveryMessage,
};

/// An [`OutboundConnection`] of the control stream. Of the kernel's connections only this one is
/// a [`ControlSender`], so an ordinary or large lane is refused where a reply goes out:
///
/// ```compile_fail
/// use fraktor_remote_kernel::kernel::{connection::OutboundConnection, handshake::ControlSender};
/// use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
/// fn replies_go_to(_: &mut impl ControlSender) {}
/// fn ordinary<M, T: RemoteTransportPort, S: RemoteSerializerPort<M>>(lane: &mut OutboundConnection<M, T, S>) {
///   replies_go_to(lane);
/// }
/// ```
///
/// ```
/// # use fraktor_remote_testkit as _;
/// use fraktor_remote_kernel::kernel::{connection::ControlConnection, handshake::ControlSender};
/// use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
/// fn replies_go_to(_: &mut impl ControlSender) {}
/// fn control<M, T: RemoteTransportPort, S: RemoteSerializerPort<M>>(lane: &mut ControlConnection<M, T, S>) {
///   replies_go_to(lane);
/// }
/// ```
pub struct ControlConnection<M, T, S> {
  connection: OutboundConnection<M, T, S>,
}

impl<M, T, S> ControlConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  /// The control-stream connection that opens with `magic` and stamps envelopes with
  /// `origin_uid`.
  #[must_use]
  pub fn new(transport: T, serializer: S, magic: TcpMagic, origin_uid: u64) -> Self {
    Self::with_limits(transport, serializer, magic, origin_uid, FrameLimits::DEFAULT)
  }

  /// A control-stream connection using the transport's configured frame limits.
  #[must_use]
  pub fn with_limits(transport: T, serializer: S, magic: TcpMagic, origin_uid: u64, limits: FrameLimits) -> Self {
    Self {
      connection: OutboundConnection::with_limits(transport, serializer, magic, StreamId::Control, origin_uid, limits),
    }
  }

  /// Takes the frame buffers from `buffers`, as [`OutboundConnection::with_buffer_pool`].
  #[must_use]
  pub fn with_buffer_pool(mut self, buffers: Arc<EnvelopeBufferPool>) -> Self {
    self.connection = self.connection.with_buffer_pool(buffers);
    self
  }

  /// Calls `instruments` for every message, as [`OutboundConnection::with_instruments`].
  #[must_use]
  pub fn with_instruments(mut self, instruments: RemoteInstruments<M>) -> Self {
    self.connection = self.connection.with_instruments(instruments);
    self
  }

  /// The underlying connection.
  #[must_use]
  pub const fn connection(&self) -> &OutboundConnection<M, T, S> {
    &self.connection
  }

  /// Writes a `Quarantined` control notice (`ArteryTransport.scala:591-599`) on the control lane.
  pub fn send_quarantined(&mut self, notice: &Quarantined) {
    self.connection.send_quarantined(notice);
  }

  /// Writes a system message with its sequence number, or the `Ack` or `Nack` of one, on the control
  /// lane. Returns `false` when it was dropped because it cannot be encoded within the frame limit. Pekko
  /// then fails the control stream for a system message, but not for a reply (`Codecs.scala:179-209`);
  /// restarting the stream is left to the caller.
  #[must_use]
  pub fn send_system(&mut self, envelope: &OutboundEnvelope<SystemDeliveryMessage<M>>) -> bool {
    self.connection.send_system(envelope)
  }
}

impl<M, T, S> HandshakeOutlet<OutboundEnvelope<M>> for ControlConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  fn push(&mut self, item: OutboundItem<OutboundEnvelope<M>>) {
    self.connection.push(item);
  }
}

impl<M, T, S> ControlSender for ControlConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  fn send_control(&mut self, reply: HandshakeReply) {
    self.connection.send_handshake(&HandshakeMessage::Response(reply.into_response()));
  }

  fn send_compression(&mut self, message: &CompressionMessage) {
    self.connection.send_compression(message);
  }
}
