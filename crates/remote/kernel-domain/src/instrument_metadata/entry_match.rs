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

//! What to do with an entry and the next local instrument.

use super::InstrumentId;

/// Both sides keep their instruments sorted by identifier, so one pass over the entries and the
/// local instruments pairs them (`RemoteInstrument.scala:318-352`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryMatch {
  /// The local instrument wrote the entry on the other side; it reads the entry.
  Read,
  /// The message holds nothing for the local instrument; the entry waits for the next one.
  SkipLocal,
  /// No local instrument reads the entry; the local one waits for the next entry.
  SkipEntry,
}

impl EntryMatch {
  /// The decision for the next instrument `local` and the next entry, written by `entry`.
  #[must_use]
  pub const fn decide(local: InstrumentId, entry: InstrumentId) -> Self {
    if entry.value() == local.value() {
      Self::Read
    } else if entry.value() > local.value() {
      Self::SkipLocal
    } else {
      Self::SkipEntry
    }
  }
}
