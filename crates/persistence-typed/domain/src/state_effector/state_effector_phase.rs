// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
