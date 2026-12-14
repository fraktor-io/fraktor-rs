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

//! Quarantine event publication state (`Association.scala:549-596`).

/// Two-phase publication state for a quarantine event after the UID marker is installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineNotice {
  /// No quarantine notification is pending or in flight.
  None,
  /// Marker has been installed for `uid`; the event has not started publishing yet.
  Pending {
    /// Quarantined peer UID.
    uid: u64,
  },
  /// Event is currently being published to listeners while ordinary sends remain gated.
  Publishing {
    /// Quarantined peer UID.
    uid: u64,
    /// Whether the quarantine was marked harmless (graceful shutdown).
    harmless: bool,
  },
}
