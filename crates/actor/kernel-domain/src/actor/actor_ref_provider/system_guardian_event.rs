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

//! Events observed by `/system` (`LocalActorRefProvider.SystemGuardian`,
//! `ActorRefProvider.scala:338-381`).

/// One message event classified for [`SystemGuardianPhase`](super::SystemGuardianPhase).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SystemGuardianEvent {
  /// A `RegisterTerminationHook` message.
  RegisterHook {
    /// Whether the sender is the system's dead-letters reference.
    from_dead_letters: bool,
    /// Whether the sender is `/system` itself.
    is_self: bool,
  },
  /// A `StopChild` message requesting `/system` to stop one of its children.
  StopChild,
  /// `Terminated(/user)` arrived from the watched user guardian.
  UserTerminated {
    /// Whether at least one registered termination hook is still live.
    has_hooks: bool,
  },
  /// `Terminated(hook)` arrived for an actor other than `/user`.
  HookTerminated {
    /// How many registered hooks remain after forgetting this actor.
    remaining_hooks_after_removal: usize,
  },
  /// `TerminationHookDone` arrived from a sender.
  HookDone {
    /// How many registered hooks remain after forgetting this sender.
    remaining_hooks_after_removal: usize,
  },
  /// Any other message addressed to `/system`.
  Other,
}
