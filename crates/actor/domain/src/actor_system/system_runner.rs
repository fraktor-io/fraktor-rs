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

//! What runs the actors of a system (#3601).

/// What runs the work of an actor system once nobody holds the system.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SystemRunner {
  /// The threads of its dispatchers run everything.
  Pool,
  /// A driver of the host is attached and runs what the dispatchers leave.
  Host,
  /// Only a caller that drives the system by hand.
  Caller,
}

impl SystemRunner {
  /// Tells what runs a system.
  ///
  /// The threads count only when no driver is attached, every dispatcher of
  /// the system has an executor (`fully_pooled`), and those executors run
  /// mailboxes on other threads than the caller's (`runs_off_thread`).
  #[must_use]
  pub const fn classify(driver_attached: bool, fully_pooled: bool, runs_off_thread: bool) -> Self {
    if driver_attached {
      Self::Host
    } else if fully_pooled && runs_off_thread {
      Self::Pool
    } else {
      Self::Caller
    }
  }
}
