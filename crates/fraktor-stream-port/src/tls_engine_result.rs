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

//! Result of one wrap or unwrap (`SSLEngineResult`, `io_tls.qnt`).

use crate::{TlsEngineStatus, TlsHandshakeStatus};

/// Bytes consumed and produced by one engine operation, with the engine's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsEngineResult {
  /// The outcome class.
  pub status: TlsEngineStatus,
  /// The handshake status after the operation.
  pub handshake_status: TlsHandshakeStatus,
  /// Source bytes consumed.
  pub bytes_consumed: usize,
  /// Destination bytes produced.
  pub bytes_produced: usize,
}
