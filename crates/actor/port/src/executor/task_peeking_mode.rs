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

//! The `task-peeking-mode` of a `fork-join-executor`.

/// `fork-join-executor.task-peeking-mode` of a dispatcher configuration section
/// (`reference.conf:488-490`, `ForkJoinExecutorConfigurator.scala:163-170`).
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub enum TaskPeekingMode {
  /// Mirrors `"FIFO"` (queue-like polling of local tasks, the default).
  #[default]
  Fifo,
  /// Mirrors `"LIFO"` (stack-like popping of newest local tasks first).
  Lifo,
}
