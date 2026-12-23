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

//! Failures that an effector raises in its aggregate.

use alloc::string::String;
use core::{error::Error, fmt};

use fraktor_persistence_port::journal::JournalError;

/// Why an effector failed the aggregate that uses it.
///
/// The aggregate fails with this value as its cause, so
/// `Behaviors::supervise(..).on_failure::<EffectorError>(..)` can restart it, which recovers the
/// state from the journal again.
///
/// Mirrors `org.apache.pekko.persistence.typed.EventRejectedException` in `PersistRejected`, and
/// `org.apache.pekko.persistence.typed.internal.JournalFailureException` in `RecoveryFailed` and
/// `PersistFailed`. Pekko raises them in `Running.scala:849-866`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectorError {
  /// The journal could not replay the events.
  RecoveryFailed(JournalError),
  /// The journal failed during a write, which it may still have stored.
  PersistFailed(JournalError),
  /// The journal refused to store the events, and stored none of them.
  PersistRejected {
    /// Sequence number of the first refused event.
    sequence_nr: u64,
    /// Reason that the journal gave.
    reason: JournalError,
  },
  /// An event could not be converted to or from its journal form.
  EventConversion(String),
  /// The hidden store actor stopped without an answer.
  StoreTerminated(String),
  /// The aggregate asked to persist during recovery, during another write, or after it stopped.
  NotReady,
  /// A signal handler returned another behavior than `same`, `unhandled`, or `stopped`.
  ChangedBySignal,
  /// A supervisor inside the effector wanted to restart the aggregate because of this failure.
  RestartInside(String),
  /// The callback of a write failed with this failure after the journal had stored the events.
  CallbackFailed(String),
}

impl fmt::Display for EffectorError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::RecoveryFailed(cause) => write!(f, "event recovery failed: {cause}"),
      | Self::PersistFailed(cause) => write!(f, "persisting events failed: {cause}"),
      | Self::PersistRejected { sequence_nr, reason } => {
        write!(f, "events from sequence number {sequence_nr} were rejected: {reason}")
      },
      | Self::EventConversion(reason) => write!(f, "event conversion failed: {reason}"),
      | Self::StoreTerminated(reason) => write!(f, "event store actor terminated: {reason}"),
      | Self::NotReady => f.write_str("the effector is not ready to persist"),
      | Self::ChangedBySignal => f.write_str(
        "a signal handler returned another behavior, but only events change the state: send a command to the aggregate \
         and persist an event from its handler",
      ),
      | Self::RestartInside(cause) => write!(
        f,
        "a supervisor inside the effector cannot restart the aggregate yet, because the restart would miss stored \
         events: put it around the whole effector: {cause}"
      ),
      | Self::CallbackFailed(cause) => write!(
        f,
        "the callback of stored events failed, so no behavior has their state, and a supervisor cannot resume the \
         aggregate: {cause}"
      ),
    }
  }
}

impl Error for EffectorError {}
