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

//! What came of the atomic writes of one request.

use alloc::{format, vec::Vec};

use fraktor_actor_kernel::kernel::actor::{error::IllegalStateException, supervision::ActorError};
use fraktor_persistence_port::journal::JournalError;

/// The outcome of a write that did not fail as a whole.
pub(in crate::journal) struct Stored {
  /// One entry for each atomic write: an error for one that was not serialized.
  serialized: Vec<Result<(), ActorError>>,
  /// How many atomic writes the plugin got.
  sent: usize,
  /// What the plugin decided about them. Empty when it stored all of them.
  decisions: Vec<Result<(), JournalError>>,
}

impl Stored {
  pub(super) const fn new(
    serialized: Vec<Result<(), ActorError>>,
    sent: usize,
    decisions: Vec<Result<(), JournalError>>,
  ) -> Self {
    Self { serialized, sent, decisions }
  }

  /// Returns one result for each atomic write.
  ///
  /// This comes after the circuit breaker, which counts a plugin with a wrong
  /// number of results as a success, as in Pekko
  /// (`AsyncWriteJournal.scala:255-270`).
  pub(in crate::journal) fn into_results(self) -> Result<Vec<Result<(), ActorError>>, ActorError> {
    let Self { mut serialized, sent, decisions } = self;
    if decisions.is_empty() {
      return Ok(serialized);
    }
    if decisions.len() != sent {
      let got = decisions.len();
      let message =
        format!("asyncWriteMessages returned invalid number of results. Expected [{sent}], but got [{got}]");
      return Err(IllegalStateException::new(message).into());
    }
    let sent = serialized.iter_mut().filter(|result| result.is_ok());
    for (result, decision) in sent.zip(decisions) {
      *result = decision.map_err(ActorError::from);
    }
    Ok(serialized)
  }
}
