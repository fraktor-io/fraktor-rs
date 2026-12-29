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

//! Which of two definitions of one dispatcher goes ahead when a system starts:
//! the one of the application, or the one that a module brings along (#3059).

use super::{ApplicationClaim, DefaultDispatcherPolicy, DispatcherKindTag};

#[cfg(test)]
#[path = "module_dispatcher_policy_test.rs"]
mod tests;

/// The precedence of the application over a module for one dispatcher.
///
/// Pekko asks the registered configurators before the configuration, and keeps
/// the first one registered (`Dispatchers.scala:159-196, 212-213`). In the
/// configuration, each setting comes from the application, or else from the
/// `reference.conf` of the module (`ActorSystem.scala:855-860`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct ModuleDispatcherPolicy;

impl ModuleDispatcherPolicy {
  /// Returns whether the executor, the settings of the executor, and the
  /// refused interceptors of the module count for the dispatcher.
  ///
  /// Only an executor that the application registers replaces them.
  #[must_use]
  pub const fn keeps_module_executor(own: ApplicationClaim) -> bool {
    !matches!(own, ApplicationClaim::Registered(_))
  }

  /// Returns whether to try the module's calling-thread interceptor on the merged dispatcher.
  /// An application registration takes precedence, as does an interceptor already supplied here.
  #[must_use]
  pub const fn takes_module_interceptor(own: ApplicationClaim, has_interceptor: bool) -> bool {
    Self::keeps_module_executor(own) && !has_interceptor
  }

  /// Returns the kind of the dispatcher, where the module gives `module` and
  /// registers an executor when `module_pinned` is present, a pinned one when
  /// it is `Some(true)`.
  ///
  /// An executor of the module that stays decides the kind as registering it in
  /// the table of the application does.
  #[must_use]
  pub const fn merged_kind(
    is_default_id: bool,
    own: ApplicationClaim,
    module: DispatcherKindTag,
    module_pinned: Option<bool>,
  ) -> DispatcherKindTag {
    match own {
      | ApplicationClaim::Registered(kind) => kind,
      | ApplicationClaim::Unnamed => module,
      | ApplicationClaim::Named(kind) => match module_pinned {
        | Some(pinned) => DefaultDispatcherPolicy::kind_after_registration(is_default_id, Some(kind), pinned),
        | None => kind,
      },
    }
  }

  /// Returns whether nobody has named the kind of the dispatcher yet, so that a
  /// later module may still name it.
  #[must_use]
  pub const fn is_kind_open(own: ApplicationClaim, is_module_open: bool) -> bool {
    matches!(own, ApplicationClaim::Unnamed) && is_module_open
  }

  /// Returns the value of one setting: the one of the application, or else the
  /// one of the module.
  #[must_use]
  pub fn first_given<T: Copy>(own: Option<T>, module: Option<T>) -> Option<T> {
    match own {
      | Some(value) => Some(value),
      | None => module,
    }
  }
}
