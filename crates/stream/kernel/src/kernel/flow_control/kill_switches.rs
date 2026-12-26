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

//! Factories of kill switches (`KillSwitches`, `KillSwitch.scala:34-61`).

use alloc::string::String;

use super::{SharedKillSwitch, UniqueKillSwitchBidi, UniqueKillSwitchFlow};

/// Creates kill switches.
pub struct KillSwitches;

impl KillSwitches {
  /// Returns a reusable flow blueprint that materializes a fresh
  /// [`UniqueKillSwitch`](super::UniqueKillSwitch) on every materialization
  /// (`KillSwitches.single`).
  #[must_use]
  pub const fn single<T: Send + 'static>() -> UniqueKillSwitchFlow<T> {
    UniqueKillSwitchFlow::new()
  }

  /// Returns a reusable bidirectional stage blueprint that materializes a fresh
  /// [`UniqueKillSwitch`](super::UniqueKillSwitch) on every materialization
  /// (`KillSwitches.singleBidi`, `KillSwitch.scala:53-70`).
  #[must_use]
  pub const fn single_bidi<T1: Send + 'static, T2: Send + 'static>() -> UniqueKillSwitchBidi<T1, T2> {
    UniqueKillSwitchBidi::new()
  }

  /// Creates a [`SharedKillSwitch`] named `name` (`KillSwitches.shared`).
  #[must_use]
  pub fn shared(name: impl Into<String>) -> SharedKillSwitch {
    SharedKillSwitch::new(name)
  }
}
