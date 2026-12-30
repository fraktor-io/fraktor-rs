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

//! The command to get a socket that only sends.

use alloc::vec::Vec;

use fraktor_actor_port::io::udp::UdpSocketOption;

/// Asks the manager for a socket that only sends.
///
/// Mirrors `Udp.SimpleSender`. The commander gets [`SimpleSenderReady`](super::UdpEvent::SimpleSenderReady)
/// from the sender, or [`CommandFailed`](super::UdpEvent::CommandFailed).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SimpleSender {
  options: Vec<UdpSocketOption>,
}

impl SimpleSender {
  /// A socket with `options`, which are applied in their order.
  #[must_use]
  pub const fn new(options: Vec<UdpSocketOption>) -> Self {
    Self { options }
  }

  /// The options of the socket.
  #[must_use]
  pub fn options(&self) -> &[UdpSocketOption] {
    &self.options
  }
}
