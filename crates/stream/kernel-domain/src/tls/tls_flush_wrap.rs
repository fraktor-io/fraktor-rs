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

//! What follows a wrap of the flush of the outbound side (`doWrap`, `TlsGraphStage.scala:447-476`,
//! `io_tls_impl.qnt` `flushed` and `flushNeedsWrap`).

/// The answer of a TLS stage to one wrap of the flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsFlushWrap {
  /// Both sides are closed: the stage completes.
  Complete,
  /// Only the outbound side is closed: the stage waits for the `close_notify` of the peer.
  AwaitClose,
  /// The engine has not closed the outbound side yet: the flush goes on.
  Continue,
  /// The engine asks for another wrap without producing bytes: the stage fails.
  Stuck,
}

impl TlsFlushWrap {
  /// Judges a wrap; `closed` says whether its status was `CLOSED`, `produced` whether it gave bytes and
  /// `needs_wrap` whether its handshake status was `NEED_WRAP`.
  #[must_use]
  pub const fn judge(closed: bool, inbound_done: bool, produced: bool, needs_wrap: bool) -> Self {
    if closed {
      if inbound_done {
        Self::Complete
      } else {
        Self::AwaitClose
      }
    } else if needs_wrap && !produced {
      Self::Stuck
    } else {
      Self::Continue
    }
  }
}
