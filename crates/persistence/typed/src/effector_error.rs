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

//! Failures that an effector raises for invalid configuration, protocol misuse, or conversion errors.

use alloc::string::String;
use core::{error::Error, fmt};

/// Why an effector rejected an operation or failed outside a journal write/recovery failure.
///
/// Journal recovery and write failures raise [`JournalFailureError`](crate::JournalFailureError)
/// (caught by `on_persist_failure`), and journal rejections raise
/// [`EventRejectedError`](crate::EventRejectedError) (`Running.scala:849-866`,
/// `EventSourcedBehaviorImpl.scala:253`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectorError {
  /// An event could not be converted to or from its journal form.
  EventConversion(String),
  /// A snapshot could not be converted to or from its snapshot store form.
  SnapshotConversion(String),
  /// The persistence plugin or retention configuration is invalid.
  InvalidConfiguration(String),
  /// The aggregate asked to persist or read state while recovery or another write is in flight,
  /// or after it stopped.
  NotReady,
  /// A signal handler returned another behavior than `same`, `unhandled`, or `stopped`.
  ChangedBySignal,
  /// An interceptor prevented the post-persist continuation turn from reaching the aggregate.
  CallbackNotInvoked(String),
}

impl fmt::Display for EffectorError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::EventConversion(reason) => write!(f, "event conversion failed: {reason}"),
      | Self::SnapshotConversion(reason) => write!(f, "snapshot conversion failed: {reason}"),
      | Self::InvalidConfiguration(reason) => write!(f, "invalid persistence configuration: {reason}"),
      | Self::NotReady => f.write_str("the effector is not ready to persist"),
      | Self::ChangedBySignal => f.write_str(
        "a signal handler returned another behavior, but only events change the state: send a command to the aggregate \
         and persist an event from its handler",
      ),
      | Self::CallbackNotInvoked(reason) => {
        write!(f, "the post-persist callback did not reach the aggregate: {reason}")
      },
    }
  }
}

impl Error for EffectorError {}
