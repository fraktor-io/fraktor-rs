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

//! What a state-sourced aggregate waits for.

/// The behavior that a state-sourced aggregate runs (`DurableStateBehaviorImpl.scala:124-179`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateEffectorPhase {
  /// Waits for a permit of the recovery permitter (`RequestingRecoveryPermit.scala:49-89`).
  RequestingPermit,
  /// Waits for the state that the store holds (`Recovering.scala:56-211`).
  Recovering,
  /// Handles commands (`Running.scala:99-268`).
  Running,
  /// Waits for the store to answer a write (`Running.scala:288-368`).
  Persisting,
  /// Has stopped or failed.
  Stopped,
}
