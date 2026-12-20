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

//! Sequenced system-message envelope retained until cumulatively acknowledged.

use fraktor_remote_kernel_domain::system_message::SeqNo;

/// Outbound system message paired with its incarnation-scoped sequence number.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SystemMessageEnvelope<T> {
  seq_no: SeqNo,
  payload: T,
}

impl<T> SystemMessageEnvelope<T> {
  /// Creates an envelope carrying `payload` at `seq_no`.
  #[must_use]
  pub const fn new(seq_no: SeqNo, payload: T) -> Self {
    Self { seq_no, payload }
  }

  /// Sequence number assigned to this system message.
  #[must_use]
  pub const fn seq_no(&self) -> SeqNo {
    self.seq_no
  }

  /// Borrowed payload carried by this envelope.
  #[must_use]
  pub const fn payload(&self) -> &T {
    &self.payload
  }

  /// Consumes the envelope and returns its payload.
  #[must_use]
  pub fn into_payload(self) -> T {
    self.payload
  }
}
