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

use super::{KillSwitchFlow, SharedKillSwitch, TerminationSignal, UniqueKillSwitch};
use crate::kernel::sync::Arc;

/// Creates kill switches.
pub struct KillSwitches;

impl KillSwitches {
  /// Creates a flow and the [`UniqueKillSwitch`] that ends it (`KillSwitches.single`).
  ///
  /// Pekko creates the switch when the flow is materialized; a flow stage here is materialized
  /// once, so the switch is created with it.
  #[must_use]
  pub fn single<T: Send + 'static>() -> (KillSwitchFlow<T>, UniqueKillSwitch) {
    let signal = Arc::new(TerminationSignal::new());
    (KillSwitchFlow::new(signal.clone(), String::from("breaker")), UniqueKillSwitch::new(signal))
  }

  /// Creates a [`SharedKillSwitch`] named `name` (`KillSwitches.shared`).
  #[must_use]
  pub fn shared(name: impl Into<String>) -> SharedKillSwitch {
    SharedKillSwitch::new(name)
  }
}
