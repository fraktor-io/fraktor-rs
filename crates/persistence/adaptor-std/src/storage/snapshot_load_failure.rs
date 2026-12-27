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

//! Report about a snapshot that a load could not read.

use std::{
  fmt::{self, Display, Formatter},
  io,
};

/// A snapshot that [`LocalSnapshotStore`](super::LocalSnapshotStore) could not read during a load.
#[derive(Debug)]
pub struct SnapshotLoadFailure<'a> {
  /// Entity whose snapshot was loaded.
  pub persistence_id: &'a str,
  /// Sequence number in the name of the file.
  pub sequence_nr: u64,
  /// Timestamp in the name of the file, in milliseconds.
  pub timestamp_millis: u64,
  /// Why the snapshot could not be read.
  pub error: &'a io::Error,
  /// Older snapshots that the load still tries. The load fails when this is `0`, unless the file was
  /// deleted meanwhile.
  pub remaining_attempts: usize,
}

impl SnapshotLoadFailure<'_> {
  /// Returns what Pekko logs about the snapshot, without the error (`LocalSnapshotStore.scala:121`).
  pub(super) fn summary(&self) -> String {
    let Self { persistence_id, sequence_nr, timestamp_millis, remaining_attempts, .. } = self;
    format!(
      "Error loading snapshot [{persistence_id}, {sequence_nr}, {timestamp_millis}], remaining attempts: \
       [{remaining_attempts}]"
    )
  }

  /// Returns an error that says the same as [`error`](Self::error), for a log event that outlives the load.
  pub(super) fn owned_error(&self) -> io::Error {
    match self.error.raw_os_error() {
      | Some(code) => io::Error::from_raw_os_error(code),
      | None => io::Error::new(self.error.kind(), self.error.to_string()),
    }
  }
}

impl Display for SnapshotLoadFailure<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    write!(f, "{}: {}", self.summary(), self.error)
  }
}
