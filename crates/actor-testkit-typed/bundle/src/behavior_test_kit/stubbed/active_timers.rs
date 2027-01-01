// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The variable that holds the active timers of one stubbed actor.

use std::{
  mem,
  sync::{Arc, Mutex, PoisonError},
};

use crate::behavior_test_kit::stubbed::TimerMap;

/// The variable `activeTimers` of one actor (`EffectfulActorContext.scala:164`), which every timer
/// scheduler of the actor shares.
///
/// The lock guards the variable alone: it is held to copy the pointer of the map, or to replace it. So
/// `Eq`, `Clone` and `Drop` of keys and messages, which are code of the user and may use the same timers,
/// never run while it is held.
#[derive(Clone, Default)]
pub(crate) struct ActiveTimers {
  timers: Arc<Mutex<TimerMap>>,
}

impl ActiveTimers {
  /// Reads the variable.
  pub(crate) fn snapshot(&self) -> TimerMap {
    self.timers.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }

  /// Writes the variable, and returns the last map. The caller drops it, and what only it held.
  #[must_use = "dropping the last map may drop messages of the user"]
  pub(crate) fn replace(&self, timers: TimerMap) -> TimerMap {
    mem::replace(&mut *self.timers.lock().unwrap_or_else(PoisonError::into_inner), timers)
  }
}
