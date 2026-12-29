// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Every signal that a state-sourced aggregate hands to its signal handler.

use fraktor_actor_typed_kernel::behavior::Signal;

use super::DurableStateSignal;

/// A signal for the handler of
/// [`StateSourcedEffectorConfig::with_signal_handler`](super::StateSourcedEffectorConfig::with_signal_handler).
///
/// Pekko's `DurableStateSignal` extends `Signal`, so one handler receives both kinds
/// (`DurableStateBehavior.scala:119-127`).
#[derive(Clone, Debug)]
pub enum StateEffectorSignal {
  /// A signal of the actor, such as `PostStop` or `Terminated`.
  Actor(Signal),
  /// A notification about the recovery.
  DurableState(DurableStateSignal),
}
