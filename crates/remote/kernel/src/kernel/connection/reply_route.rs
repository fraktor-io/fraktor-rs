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

//! Where an inbound connection sends the replies to handshake requests (`InboundContext.sendControl`).

use crate::kernel::{
  compression::CompressionMessage,
  handshake::{ControlSender, HandshakeReply},
};

/// The control stream a reply goes out on, for an association whose lane outlet is `O`
/// (`Handshake.scala:278-285`). [`super::OwnControlLane`] writes to the association's own outlet
/// when that is the control stream; `&mut C` with `C: ControlSender` writes to a separate
/// control connection. A closure cannot stand in for it, so a reply is not dropped by accident:
///
/// ```compile_fail
/// use fraktor_remote_kernel::kernel::{connection::ReplyRoute, handshake::HandshakeReply};
/// fn routes<O>(_: impl ReplyRoute<O>) {}
/// routes::<()>(|_: &mut (), _: HandshakeReply| {});
/// ```
pub trait ReplyRoute<O> {
  /// Sends `reply` on the control stream; `outlet` is the association's lane outlet.
  fn send(&mut self, outlet: &mut O, reply: HandshakeReply);

  /// Sends the acknowledgement of a compression table on the control stream.
  fn send_compression(&mut self, outlet: &mut O, message: &CompressionMessage);
}

impl<O, C: ControlSender> ReplyRoute<O> for &mut C {
  fn send(&mut self, _outlet: &mut O, reply: HandshakeReply) {
    self.send_control(reply);
  }

  fn send_compression(&mut self, _outlet: &mut O, message: &CompressionMessage) {
    ControlSender::send_compression(*self, message);
  }
}
