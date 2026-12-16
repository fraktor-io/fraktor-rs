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

//! The port through which coordinated shutdown exits the host process.

/// Terminates the host process with a given status code.
///
/// Mirrors Java's `System.exit(exitCode)` as called by Pekko's
/// `CoordinatedShutdown.initPhaseActorSystemTerminate`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:238-276`).
///
/// Standard-library adaptors invoke `std::process::exit(exit_code)`. The method
/// returns `()` rather than `!` so that tests and `no_std` environments can
/// supply a recording or no-op implementation without terminating the host.
pub trait ProcessExit: Send + Sync {
  /// Exits the process with `exit_code`.
  fn exit(&self, exit_code: i32);
}
