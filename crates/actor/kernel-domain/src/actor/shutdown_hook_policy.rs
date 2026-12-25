// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure admission and gating predicates for coordinated shutdown hooks.

#[cfg(test)]
#[path = "shutdown_hook_policy_test.rs"]
mod tests;

/// Pure decision predicates for registering, admitting, and cleaning up
/// coordinated shutdown process hooks.
///
/// Mirrors the pure configuration gate and hook admission checks of Pekko's
/// `CoordinatedShutdown` (`CoordinatedShutdown.scala:224-231, 278-296,
/// 829-874`) and `crates/actor/bundle/specs/interface/coordinated_shutdown_system_contract.qnt`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownHookPolicy;

impl ShutdownHookPolicy {
  /// Returns whether the system's process shutdown hook should be registered.
  ///
  /// Both `pekko.jvm-shutdown-hooks` and `run-by-jvm-shutdown-hook` must be
  /// enabled (`shouldRegisterSystemHook` in `coordinated_shutdown_system.qnt`).
  #[must_use]
  pub const fn should_register_system_hook(jvm_shutdown_hooks: bool, run_by_shutdown_hook: bool) -> bool {
    jvm_shutdown_hooks && run_by_shutdown_hook
  }

  /// Returns whether a user shutdown hook registration should be admitted to
  /// the process shutdown hooks registry.
  ///
  /// Admitted only when coordinated shutdown has not started and a
  /// `ShutdownHooks` registry is present (`shouldAdmitUserHook` in
  /// `coordinated_shutdown_system.qnt`).
  #[must_use]
  pub const fn should_admit_user_hook(shutdown_started: bool, has_shutdown_hooks: bool) -> bool {
    !shutdown_started && has_shutdown_hooks
  }

  /// Returns whether the system's registered process shutdown hook should be
  /// cancelled during cleanup.
  ///
  /// Skipped while a process shutdown hook is actively running coordinated
  /// shutdown or when no system hook is held (`shouldCleanupSystemHook` in
  /// `coordinated_shutdown_system.qnt`).
  #[must_use]
  pub const fn should_cleanup_system_hook(running_jvm_hook: bool, has_system_hook: bool) -> bool {
    !running_jvm_hook && has_system_hook
  }
}
