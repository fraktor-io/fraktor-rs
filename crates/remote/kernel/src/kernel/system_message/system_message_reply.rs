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

//! Cumulative `Ack` or `Nack` reply sent from `SystemMessageAcker` to `SystemMessageDelivery`.

use fraktor_remote_kernel_domain::system_message::{ReplyKind, SeqNo};

/// Control reply carrying the sender UID, reply kind (`Ack` or `Nack`), and cumulative sequence number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SystemMessageReply {
  kind: ReplyKind,
  uid: u64,
  seq_no: SeqNo,
}

impl SystemMessageReply {
  /// Constructs a reply with the given kind, origin UID, and sequence number.
  #[must_use]
  pub const fn new(kind: ReplyKind, uid: u64, seq_no: SeqNo) -> Self {
    Self { kind, uid, seq_no }
  }

  /// Reply kind (`Ack` or `Nack`).
  #[must_use]
  pub const fn kind(&self) -> ReplyKind {
    self.kind
  }

  /// Remote peer UID that emitted the reply.
  #[must_use]
  pub const fn uid(&self) -> u64 {
    self.uid
  }

  /// Cumulative sequence number carried in the reply.
  #[must_use]
  pub const fn seq_no(&self) -> SeqNo {
    self.seq_no
  }
}
