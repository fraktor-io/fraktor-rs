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

//! The failures that the actor of a journal finds itself
//! (`AsyncWriteJournal.scala:77,262-268`).

use core::{error::Error, fmt};

/// A failure of [`AsyncWriteJournal`](super::AsyncWriteJournal) that is not one of its plugin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsyncWriteJournalError {
  /// The settings ask for replay batches without events, so the journal does not start
  /// (`AsyncWriteJournal.scala:77`).
  ZeroReplayBatchSize,
  /// The plugin returned another number of results than it got atomic writes
  /// (`AsyncWriteJournal.scala:262-268`).
  InvalidNumberOfResults {
    /// How many atomic writes the plugin got.
    expected: usize,
    /// How many results it returned.
    actual: usize,
  },
}

impl fmt::Display for AsyncWriteJournalError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ZeroReplayBatchSize => f.write_str("replay-batch-size must be greater than 0, but was [0]"),
      | Self::InvalidNumberOfResults { expected, actual } => {
        write!(f, "asyncWriteMessages returned invalid number of results. Expected [{expected}], but got [{actual}]")
      },
    }
  }
}

impl Error for AsyncWriteJournalError {}
