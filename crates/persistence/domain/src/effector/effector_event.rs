// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
  /// A command handler finished without a write.
  CommandHandled,
  /// The effector was asked to stop.
  StopRequested,
  /// The stopping effector terminated.
  Terminated,
}
