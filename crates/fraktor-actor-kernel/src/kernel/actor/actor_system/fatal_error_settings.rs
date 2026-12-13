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

//! Configuration for fatal actor system failures.

use crate::kernel::actor::setup::Setup;

/// Decides whether a fatal actor system failure exits the process.
///
/// Mirrors `pekko.jvm-exit-on-fatal-error` (`reference.conf:90`) and the
/// uncaught exception handler in `ActorSystem.scala:875-896`. The default
/// is on: with `std`, a panic that escapes a delivery's failure catcher
/// calls the boundary's `exit_on_fatal_error` hook before it reaches the
/// caller. Off, or if the hook returns, the driver begins termination. A
/// call that reuses its permit leaves the shutdown to the outer driver
/// once the actor has returned its cell. A standard `ChannelBoundary`
/// sends ordinary actor panics to supervision through its failure catcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FatalErrorSettings {
  exit_on_fatal_error: bool,
}

impl Setup for FatalErrorSettings {}

impl Default for FatalErrorSettings {
  fn default() -> Self {
    Self::defaults()
  }
}

impl FatalErrorSettings {
  /// Returns the default setting, which enables process exit.
  pub const fn defaults() -> Self {
    Self::new(true)
  }

  /// Creates a setting that enables process exit when `exit_on_fatal_error` is true.
  pub const fn new(exit_on_fatal_error: bool) -> Self {
    Self { exit_on_fatal_error }
  }

  /// Returns whether process exit is enabled.
  pub const fn exit_on_fatal_error(&self) -> bool {
    self.exit_on_fatal_error
  }
}
