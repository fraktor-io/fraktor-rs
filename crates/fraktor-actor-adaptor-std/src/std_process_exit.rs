// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Standard-library implementation of [`ProcessExit`].

use std::process;

use fraktor_actor_port::ProcessExit;

/// Exits the current process via `std::process::exit`.
///
/// Mirrors Java's `System.exit(exitCode)` used by Pekko's
/// `CoordinatedShutdown.initPhaseActorSystemTerminate`
/// (`CoordinatedShutdown.scala:238-276`).
#[derive(Clone, Copy, Debug, Default)]
pub struct StdProcessExit;

impl ProcessExit for StdProcessExit {
  fn exit(&self, exit_code: i32) {
    process::exit(exit_code);
  }
}
