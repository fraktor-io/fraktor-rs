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

//! A start or a cancel of a key, which compares the key with no lock held.

use alloc::{sync::Arc, vec::Vec};

use spin::Mutex;

use crate::{
  internal::timer::actor::{ActorTimer, TimerTable},
  timer::TimerKey,
};

/// The claim of a start or of a cancel on its key, from before the first comparison until the timers
/// change.
///
/// `Eq` of a key is code of the user, and may use the same timers. Pekko compares the keys of an
/// immutable `Map`, and then looks the key up again to change the map of that moment
/// (`TimerSchedulerImpl.scala:112-116,136-137,143-153`), so a timer that `Eq` starts under the key
/// does not outlive the call. Here that inner start finds the open claim, and leaves its generation
/// with it. So each start compares its key once with each timer and each claim that was there before
/// it, and no comparison is repeated however often `Eq` starts a timer.
///
/// A claim whose `Eq` panics is closed, and changes no timer.
pub(crate) struct KeyClaim<'a, T> {
  table: &'a Mutex<TimerTable<T>>,
  key: &'a TimerKey,
  id: u64,
  /// The timers and the other claims at the time this one was opened.
  timers: Vec<(u64, TimerKey)>,
  claims: Vec<(u64, TimerKey)>,
}

impl<'a, T> KeyClaim<'a, T> {
  pub(crate) fn open(table: &'a Mutex<TimerTable<T>>, key: &'a TimerKey) -> Self {
    let (timers, claims, id) = {
      let mut table = table.lock();
      (table.keys(), table.claimed_keys(), table.open_claim(key.clone()))
    };
    Self { table, key, id, timers, claims }
  }

  /// Adds the timer of the key without a reservation. Returns its generation, and the timers that it
  /// replaces.
  pub(crate) fn start(self, msg: Arc<T>, repeat: bool) -> (u64, Vec<ActorTimer<T>>) {
    let named = self.named_timer();
    let rivals: Vec<u64> = self.claims.iter().filter(|(_, claimed)| claimed == self.key).map(|(id, _)| *id).collect();
    let (closed, mut ended, (generation, overtaken)) = {
      let mut table = self.table.lock();
      let closed = table.close_claim(self.id);
      let ended = table.take_each(named, closed.as_ref());
      (closed, ended, table.add(self.id, &rivals, self.key.clone(), msg, repeat))
    };
    drop(closed);
    ended.extend(overtaken);
    (generation, ended)
  }

  /// Takes the timer of the key out, with those that `Eq` started under it meanwhile. A key without
  /// a timer changes nothing.
  pub(crate) fn cancel(self) -> Vec<ActorTimer<T>> {
    let named = self.named_timer();
    if named.is_none() {
      return Vec::new();
    }
    let (closed, ended) = {
      let mut table = self.table.lock();
      let closed = table.close_claim(self.id);
      let ended = table.take_each(named, closed.as_ref());
      (closed, ended)
    };
    drop(closed);
    ended
  }

  fn named_timer(&self) -> Option<u64> {
    self.timers.iter().find(|(_, named)| named == self.key).map(|(generation, _)| *generation)
  }
}

impl<T> Drop for KeyClaim<'_, T> {
  fn drop(&mut self) {
    let closed = self.table.lock().close_claim(self.id);
    drop(closed);
  }
}
