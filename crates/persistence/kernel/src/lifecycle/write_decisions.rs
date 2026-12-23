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

//! Reading of the answer of a journal to one write call.

use alloc::{format, vec, vec::Vec};

use fraktor_persistence_port::journal::{JournalError, WriteResult};

/// Returns one decision for each of `batches` (`AsyncWriteJournal.scala:264-277`).
///
/// An empty answer says that every batch is stored. Any other number of decisions fails the write.
pub(super) fn decisions_per_batch(decisions: Vec<Result<(), JournalError>>, batches: usize) -> WriteResult {
  if decisions.is_empty() {
    return Ok(vec![Ok(()); batches]);
  }
  if decisions.len() != batches {
    let reason = format!("expected {batches} journal write decisions, got {}", decisions.len());
    return Err(JournalError::Unavailable(reason.into()));
  }
  Ok(decisions)
}
