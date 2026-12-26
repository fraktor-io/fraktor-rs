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

//! The reply route of an association whose lane is the control stream.

use super::ReplyRoute;
use crate::kernel::{
  compression::CompressionMessage,
  handshake::{ControlSender, HandshakeReply},
};

/// Sends replies on the association's own lane, which must be the control stream: only an outlet
/// that is a [`ControlSender`] takes them.
///
/// ```compile_fail
/// use fraktor_remote_kernel::kernel::connection::{OutboundConnection, OwnControlLane, ReplyRoute};
/// use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
/// fn routes<O>(_: impl ReplyRoute<O>) {}
/// fn ordinary<M, T: RemoteTransportPort, S: RemoteSerializerPort<M>>() {
///   routes::<OutboundConnection<M, T, S>>(OwnControlLane);
/// }
/// ```
///
/// ```
/// # use fraktor_remote_testkit as _;
/// use fraktor_remote_kernel::kernel::connection::{ControlConnection, OwnControlLane, ReplyRoute};
/// use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};
/// fn routes<O>(_: impl ReplyRoute<O>) {}
/// fn control<M, T: RemoteTransportPort, S: RemoteSerializerPort<M>>() {
///   routes::<ControlConnection<M, T, S>>(OwnControlLane);
/// }
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OwnControlLane;

impl<O: ControlSender> ReplyRoute<O> for OwnControlLane {
  fn send(&mut self, outlet: &mut O, reply: HandshakeReply) {
    outlet.send_control(reply);
  }

  fn send_compression(&mut self, outlet: &mut O, message: &CompressionMessage) {
    outlet.send_compression(message);
  }
}
