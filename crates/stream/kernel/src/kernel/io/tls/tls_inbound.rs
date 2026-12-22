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

//! Elements emitted on the plaintext output of the TLS stage (`TLSProtocol.SslTlsInbound`).

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;

/// Element emitted on the plaintext output of [`TlsStage`](super::TlsStage) (`SslTlsInbound`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TlsInbound {
  /// Plaintext decrypted from the transport side (`SessionBytes`).
  SessionBytes(ByteString),
  /// The transport side ended without the peer's `close_notify` (`SessionTruncated`).
  SessionTruncated,
}
