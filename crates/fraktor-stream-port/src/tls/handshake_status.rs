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

//! Handshake status of a TLS engine (`SSLEngineResult.HandshakeStatus`, `io_tls.qnt`).

/// What the engine needs next to progress the handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsHandshakeStatus {
  /// No handshake in progress (`NOT_HANDSHAKING`).
  NotHandshaking,
  /// The handshake just finished (`FINISHED`).
  Finished,
  /// The engine must wrap to send handshake data (`NEED_WRAP`).
  NeedWrap,
  /// The engine must unwrap received handshake data (`NEED_UNWRAP`).
  NeedUnwrap,
  /// The engine must run delegated tasks (`NEED_TASK`).
  NeedTask,
}
