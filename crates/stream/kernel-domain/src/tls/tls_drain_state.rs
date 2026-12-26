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

//! The drain of accepted plaintext behind a cancelled plaintext output (`TlsGraphStage.scala:429-434`,
//! `io_tls_impl.qnt` `draining`).

/// What decides whether accepted plaintext is still wrapped before the outbound side closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsDrainState {
  /// The plaintext output has cancelled.
  pub output_cancelled: bool,
  /// The closing mode ignores that cancel, so the outbound side stays open anyway.
  pub cancel_ignored: bool,
  /// The first handshake has finished.
  pub session_established: bool,
  /// Accepted plaintext waits to be wrapped.
  pub plaintext_waits: bool,
}

impl TlsDrainState {
  /// Returns `true` while neither the end of the transport input nor the `close_notify` of the peer may
  /// cut off the wraps (`drainingAcceptedUserInput`).
  #[must_use]
  pub const fn drains_accepted(self) -> bool {
    self.output_cancelled && !self.cancel_ignored && self.session_established && self.plaintext_waits
  }
}
