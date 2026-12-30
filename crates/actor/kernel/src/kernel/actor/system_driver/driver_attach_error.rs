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

//! Refusal returned when attaching a [`SystemDriver`](super::SystemDriver) or host pump fails.

use core::error::Error;
use core::fmt;

/// Why a [`SystemDriver`](super::SystemDriver) or host pump could not attach
/// to an actor system.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DriverAttachError {
  /// Another driver is already attached to this actor system.
  AlreadyAttached,
  /// The actor system runs itself on its own threads and accepts no driver.
  RunsItself,
  /// A caller is running the work of the system right now: in a manual drive
  /// call (`run_one` or `run_until_idle`), in a step of a blocking wait such as
  /// `AskFuture::await_result` or `close`, or in `terminate_and_run`.
  ManualDriveInProgress,
  /// The actor system was not created with the setup this pump expects.
  WrongSetup(&'static str),
}

impl fmt::Display for DriverAttachError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::AlreadyAttached => formatter.write_str("a driver is already attached to this actor system"),
      | Self::RunsItself => formatter.write_str("this actor system runs on its own threads and accepts no driver"),
      | Self::ManualDriveInProgress => {
        formatter.write_str("cannot attach a driver while a caller is driving the actor system")
      },
      | Self::WrongSetup(expected) => {
        write!(formatter, "cannot attach pump: the actor system was not created with {expected}")
      },
    }
  }
}

impl Error for DriverAttachError {}
