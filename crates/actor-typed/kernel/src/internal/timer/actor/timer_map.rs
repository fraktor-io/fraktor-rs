// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The immutable map of the active timers of one typed actor.

use alloc::{sync::Arc, vec::Vec};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::{internal::timer::actor::ActorTimer, timer::TimerKey};

/// The active timers under their keys, in the order they started.
///
/// Mirrors the immutable `Map[Any, Timer[T]]` of `TimerSchedulerImpl`
/// (`TimerSchedulerImpl.scala:84`). A change makes another map and leaves this one
/// as it is, so a lookup sees the same timers from its beginning to its end,
/// whatever `Eq` of a key does meanwhile. A clone shares the timers, and runs no
/// code of the user.
///
/// The last map that holds the timers may be the one that a lookup still reads, so
/// every map is a [`DropOneByOne`] for what only it holds. A timer that panics when
/// it is dropped there fails nobody, and the others are dropped all the same.
pub(crate) struct TimerMap<T> {
  timers: Arc<DropOneByOne<Vec<Arc<ActorTimer<T>>>>>,
}

impl<T> Clone for TimerMap<T> {
  fn clone(&self) -> Self {
    Self { timers: Arc::clone(&self.timers) }
  }
}

impl<T> TimerMap<T> {
  pub(crate) fn empty() -> Self {
    Self::of(Vec::new())
  }

  /// Returns the timer that `key` names.
  pub(crate) fn get(&self, key: &TimerKey) -> Option<&Arc<ActorTimer<T>>> {
    self.position(key).map(|index| &self.timers[index])
  }

  /// Returns this map with `timer` under its key, in the place of the timer that
  /// the key names here.
  pub(crate) fn updated(&self, timer: ActorTimer<T>) -> Self {
    let position = self.position(timer.key());
    let mut timers = self.timers.0.clone();
    match position {
      | Some(index) => timers[index] = Arc::new(timer),
      | None => timers.push(Arc::new(timer)),
    }
    Self::of(timers)
  }

  /// Returns this map without the timer that `key` names here.
  pub(crate) fn removed(&self, key: &TimerKey) -> Self {
    match self.position(key) {
      | Some(index) => {
        let mut timers = self.timers.0.clone();
        timers.remove(index);
        Self::of(timers)
      },
      | None => self.clone(),
    }
  }

  pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<ActorTimer<T>>> {
    self.timers.iter()
  }

  fn of(timers: Vec<Arc<ActorTimer<T>>>) -> Self {
    Self { timers: Arc::new(DropOneByOne(timers)) }
  }

  fn position(&self, key: &TimerKey) -> Option<usize> {
    self.timers.iter().position(|timer| key == timer.key())
  }
}
