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

//! Environments of the islands of a materialization that has not finished.

use alloc::vec::Vec;
use core::mem;

use crate::kernel::{
  async_time::{SharedClock, StageTimerRegistry},
  stage::MaterializationEnv,
};

/// One environment per island. With a clock each island gets timers of its own, which are cleared when
/// a factory fails or panics before the islands are ready.
pub(crate) struct PendingIslands {
  base: MaterializationEnv,
  envs: Vec<MaterializationEnv>,
  timers: Vec<Option<StageTimerRegistry>>,
}

impl PendingIslands {
  pub(crate) fn new(count: usize, base: &MaterializationEnv, clock: Option<&SharedClock>) -> Self {
    let timers: Vec<Option<StageTimerRegistry>> =
      (0..count).map(|_| clock.cloned().map(StageTimerRegistry::new)).collect();
    let envs = timers
      .iter()
      .map(|timers| timers.iter().fold(base.clone(), |env, registry| env.with_timers(registry.clone())))
      .collect();
    Self { base: base.clone(), envs, timers }
  }

  pub(crate) fn env(&self, island: usize) -> &MaterializationEnv {
    &self.envs[island]
  }

  /// The environment of a source or sink module, which has no timers.
  pub(crate) const fn module_env(&self) -> &MaterializationEnv {
    &self.base
  }

  /// Hands the timers over to the islands that are ready. An island whose stages took no timer
  /// gets none, so it keeps no registry alive while it runs.
  pub(crate) fn into_timers(mut self) -> Vec<Option<StageTimerRegistry>> {
    // The environments hold registry handles too: without them, only the stages' handles count.
    drop(mem::take(&mut self.envs));
    mem::take(&mut self.timers).into_iter().map(|timers| timers.filter(|registry| !registry.is_unused())).collect()
  }
}

impl Drop for PendingIslands {
  fn drop(&mut self) {
    for registry in self.timers.iter().flatten() {
      registry.clear_all();
    }
  }
}
