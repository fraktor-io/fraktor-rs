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

//! Quarantine status of a peer UID (`ArteryTransport.scala:165-172`).

/// Whether a peer UID is quarantined, and whether the quarantine is harmless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UidQuarantineStatus {
  /// UID is not in the association's quarantined set.
  NotQuarantined,
  /// UID is quarantined with `harmless = true` (`quarantinedButHarmless`).
  HarmlessQuarantined,
  /// UID is quarantined with `harmless = false`.
  Quarantined,
}

impl UidQuarantineStatus {
  /// Whether the UID is quarantined (`isQuarantined(uid)`).
  #[must_use]
  pub const fn is_quarantined(&self) -> bool {
    !matches!(self, Self::NotQuarantined)
  }

  /// Whether the UID is harmlessly quarantined (`quarantinedButHarmless(uid)`).
  #[must_use]
  pub const fn is_harmless(&self) -> bool {
    matches!(self, Self::HarmlessQuarantined)
  }
}
