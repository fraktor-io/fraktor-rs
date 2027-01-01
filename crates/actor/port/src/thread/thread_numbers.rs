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

//! The numbers of the threads of an actor system, and the log for what ends them.

use crate::PanicPayload;

/// Gives the threads of an actor system the numbers in their names, and logs
/// what ends one of them.
///
/// Plays the part of the `counter` and of the `exceptionHandler` of Pekko's
/// `MonitorableThreadFactory`, which the factory of a system shares with its
/// copies for the dispatchers (`ThreadPoolBuilder.scala:235-261`).
pub trait ThreadNumbers: Send + Sync {
  /// Returns the number after the last one given, beginning with 1.
  ///
  /// A thread takes its number before it starts. One that does not start has
  /// used its number up. The call neither blocks nor calls back, so an executor
  /// may make it while it holds a lock.
  fn next_number(&self) -> usize;

  /// Logs `payload`, a panic that has left the task of the thread `thread_name`,
  /// as the uncaught exception handler of the system does
  /// (`ActorSystem.scala:875-880`). A panic of a log handler ends here.
  ///
  /// Returns what is left of `payload` and of the panic of a log handler, if
  /// anything. Its drop may panic, or wait for a task that only this thread can run,
  /// so the thread drops it when it has no more tasks. The default logs nothing, for
  /// threads that belong to no system.
  fn uncaught(&self, _thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    Some(payload)
  }
}
