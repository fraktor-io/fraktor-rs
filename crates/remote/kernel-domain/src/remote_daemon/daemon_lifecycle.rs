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

//! When the daemon creates children, and when its termination hook is done.

use super::{CreateRequest, CreateVerdict};

/// The `terminating` switch of the daemon (`RemoteDaemon.scala:84`), and the creations under way.
///
/// Pekko holds the switch during a whole creation, so a termination hook waits for it. Here a creation
/// is counted instead, and the hook is not done before the count is back at zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaemonLifecycle {
  is_terminating: bool,
  creations: u32,
}

impl DaemonLifecycle {
  /// The daemon at its start.
  pub const RUNNING: Self = Self { is_terminating: false, creations: 0 };

  /// Whether a termination hook has arrived.
  #[must_use]
  pub const fn is_terminating(self) -> bool {
    self.is_terminating
  }

  /// Judges `request` in the order of Pekko, and counts the creation when it is admitted
  /// (`RemoteDaemon.scala:173-193, 244-276`).
  #[must_use]
  pub const fn admit(self, request: CreateRequest) -> (Self, CreateVerdict) {
    if request.is_untrusted {
      (self, CreateVerdict::Untrusted)
    } else if !request.is_class_allowed {
      (self, CreateVerdict::ClassNotAllowed)
    } else if !request.is_remote_path {
      (self, CreateVerdict::OtherPath)
    } else if self.is_terminating {
      (self, CreateVerdict::Terminating)
    } else {
      (Self { is_terminating: false, creations: self.creations.saturating_add(1) }, CreateVerdict::Create)
    }
  }

  /// One admitted creation is over, whether it made an actor or not.
  #[must_use]
  pub const fn end_creation(self) -> Self {
    Self { is_terminating: self.is_terminating, creations: self.creations.saturating_sub(1) }
  }

  /// A termination hook arrives.
  #[must_use]
  pub const fn terminate(self) -> Self {
    Self { is_terminating: true, creations: self.creations }
  }

  /// Whether the hook is done, as `terminationHookDoneWhenNoChildren` asks (`RemoteDaemon.scala:279-281`).
  #[must_use]
  pub const fn is_hook_done(self, has_children: bool) -> bool {
    self.is_terminating && self.creations == 0 && !has_children
  }
}
