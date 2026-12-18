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

//! Events that move an effector between phases.

/// Lifecycle event observed by an effector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectorEvent {
  /// Replay of the snapshot and events finished.
  RecoveryCompleted,
  /// A command handler asked to write events or state.
  PersistStarted,
  /// The store confirmed the in-flight write.
  PersistCompleted,
  /// The effector was asked to stop.
  StopRequested,
  /// The stopping effector terminated.
  Terminated,
}
