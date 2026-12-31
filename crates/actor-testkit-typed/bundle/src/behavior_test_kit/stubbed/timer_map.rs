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

//! The immutable map of the active timers of one stubbed actor.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::timer::TimerKey;

use crate::behavior_test_kit::stubbed::ActiveTimer;

/// The active timers under their keys, in the order they started.
///
/// Mirrors the immutable `Map[Any, Effect.TimerScheduled[T]]` of `mkTimer`
/// (`EffectfulActorContext.scala:164`). A change makes another map and leaves this one as it is, so a
/// lookup sees the same timers from its beginning to its end, whatever `Eq` of a key does meanwhile. A
/// clone shares the timers, and runs no code of the user.
///
/// The last map that holds the timers may be the one that a lookup still reads, so every map is a
/// [`DropOneByOne`] for what only it holds. A message that panics when it is dropped there fails nobody, and
/// the others are dropped all the same.
#[derive(Clone, Default)]
pub(crate) struct TimerMap {
  entries: Arc<DropOneByOne<Vec<(TimerKey, ActiveTimer)>>>,
}

impl TimerMap {
  /// Returns the timer that `key` names.
  pub(crate) fn get(&self, key: &TimerKey) -> Option<&ActiveTimer> {
    self.position(key).map(|index| &self.entries[index].1)
  }

  /// Returns this map with `timer` under `key`. A key that is here keeps its place, and stays the key of
  /// the entry, as in a map of Scala.
  pub(crate) fn updated(&self, key: &TimerKey, timer: ActiveTimer) -> Self {
    let position = self.position(key);
    let mut entries = self.entries.0.clone();
    match position {
      | Some(index) => entries[index].1 = timer,
      | None => entries.push((key.clone(), timer)),
    }
    Self::of(entries)
  }

  /// Returns this map without the timer that `key` names here.
  pub(crate) fn removed(&self, key: &TimerKey) -> Self {
    let Some(index) = self.position(key) else { return self.clone() };
    let mut entries = self.entries.0.clone();
    entries.remove(index);
    Self::of(entries)
  }

  pub(crate) fn keys(&self) -> impl Iterator<Item = &TimerKey> {
    self.entries.iter().map(|(key, _)| key)
  }

  fn of(entries: Vec<(TimerKey, ActiveTimer)>) -> Self {
    Self { entries: Arc::new(DropOneByOne(entries)) }
  }

  fn position(&self, key: &TimerKey) -> Option<usize> {
    self.entries.iter().position(|(active, _)| key == active)
  }
}
