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

//! What is left of the transport input (`isEmpty` and `isDepleted`, `TransportInputSlot` in
//! `TlsGraphStage.scala`, `io_tls_impl.qnt` `held`).

/// The transport input of a TLS stage and the bytes that the stage holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsTransportInput {
  /// The transport input has completed.
  pub ended: bool,
  /// The stage holds bytes that the engine has not consumed.
  pub holds_bytes: bool,
  /// The held bytes are the start of a record whose rest is missing.
  pub incomplete: bool,
}

impl TlsTransportInput {
  /// Returns `true` when only more bytes let the engine go on: no complete record is held.
  #[must_use]
  pub const fn needs_bytes(self) -> bool {
    !self.holds_bytes || self.incomplete
  }

  /// Returns `true` when no record is left and none is to come.
  #[must_use]
  pub const fn is_depleted(self) -> bool {
    self.ended && self.needs_bytes()
  }
}
