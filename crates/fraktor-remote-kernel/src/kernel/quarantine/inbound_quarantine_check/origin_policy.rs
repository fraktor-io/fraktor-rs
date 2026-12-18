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

//! Snapshot of an association's quarantine policy for an origin UID
//! (`InboundQuarantineCheck.scala:43-76`).

/// Quarantine policy observed for one origin UID on its originating association.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuarantineOriginPolicy {
  known: bool,
  quarantined: bool,
  harmless: bool,
}

impl QuarantineOriginPolicy {
  /// Creates an origin policy snapshot.
  #[must_use]
  pub const fn new(known: bool, quarantined: bool, harmless: bool) -> Self {
    Self { known, quarantined, harmless }
  }

  /// Whether the origin UID completed a handshake on this association.
  #[must_use]
  pub const fn is_known(&self) -> bool {
    self.known
  }

  /// Whether the origin UID is marked quarantined on this association.
  #[must_use]
  pub const fn is_quarantined(&self) -> bool {
    self.quarantined
  }

  /// Whether the origin UID is quarantined as harmless (graceful shutdown).
  #[must_use]
  pub const fn is_harmless(&self) -> bool {
    self.harmless
  }
}
