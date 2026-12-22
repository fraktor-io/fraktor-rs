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

//! How the TLS stage reacts to the first plaintext-side termination signal (`TLSClosing`,
//! `SslTlsOptions.scala:94-159`).

/// Closing behavior of [`TlsStage`](super::TlsStage) when the plaintext side cancels or completes
/// first (`TLSClosing`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsClosing {
  /// Closes the TLS session as soon as the plaintext output cancels or the plaintext input
  /// completes (`EagerClose`).
  EagerClose,
  /// Keeps the outbound side open after the plaintext output cancels (`IgnoreCancel`).
  IgnoreCancel,
  /// Keeps the outbound side open after the plaintext input completes while the inbound side is
  /// still open (`IgnoreComplete`).
  IgnoreComplete,
  /// Ignores the first termination signal and acts only on the second one (`IgnoreBoth`).
  IgnoreBoth,
}

impl TlsClosing {
  /// Returns `true` when cancellation of the plaintext output is ignored (`ignoreCancel`).
  #[must_use]
  pub const fn ignore_cancel(self) -> bool {
    matches!(self, Self::IgnoreCancel | Self::IgnoreBoth)
  }

  /// Returns `true` when completion of the plaintext input is ignored (`ignoreComplete`).
  #[must_use]
  pub const fn ignore_complete(self) -> bool {
    matches!(self, Self::IgnoreComplete | Self::IgnoreBoth)
  }
}
