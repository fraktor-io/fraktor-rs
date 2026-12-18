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

//! Reply admitted at receipt time with the peer UID observed when it was queued.

use crate::kernel::system_message::SystemMessageReply;

/// Reply accepted into the delivery stage's callback queue along with the peer UID at receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AdmittedReply {
  reply: SystemMessageReply,
  peer_at_receipt: u64,
}

impl AdmittedReply {
  /// Records an admitted reply together with the peer UID checked at receipt.
  #[must_use]
  pub const fn new(reply: SystemMessageReply, peer_at_receipt: u64) -> Self {
    Self { reply, peer_at_receipt }
  }

  /// Underlying control reply.
  #[must_use]
  pub const fn reply(&self) -> SystemMessageReply {
    self.reply
  }

  /// Peer UID active when the reply passed UID admission.
  #[must_use]
  pub const fn peer_at_receipt(&self) -> u64 {
    self.peer_at_receipt
  }
}
