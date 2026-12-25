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

//! Diagnostic record emitted for each invalid event detected by [`super::ReplayFilter`]
//! (`ReplayFilter.scala:92-103, 112-116, 136-141, 181-185`).

use alloc::string::String;
use core::fmt;

/// One invalid replayed event reported by [`super::ReplayFilter`].
///
/// The kernel keeps no logging facade; hosts drain these records during recovery and log each
/// entry at warning level (`is_error == false`, `RepairByDiscardOld` / `Warn`) or error level
/// (`is_error == true`, `Fail`), matching Apache Pekko v2.0.0 `ReplayFilter.scala:181-185`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayFilterIssue {
  /// Persistence identifier of the replayed stream.
  pub persistence_id: String,
  /// Sequence number of the invalid event.
  pub sequence_nr: u64,
  /// Writer UUID of the invalid event.
  pub writer_uuid: String,
  /// `true` in [`super::ReplayFilterMode::Fail`] (error severity), `false` otherwise (warning).
  pub is_error: bool,
  /// Pekko-aligned diagnostic message naming `sequenceNr`, `writerUUID`, and `persistenceId`.
  pub message: String,
}

impl fmt::Display for ReplayFilterIssue {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}
