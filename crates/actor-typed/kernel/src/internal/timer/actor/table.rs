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

//! The table of the active timers of one typed actor, as its lock guards it.

use alloc::{sync::Arc, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_typed_domain::timer::TimerGeneration;

use crate::{
  internal::timer::actor::{ActorTimer, OpenClaim},
  timer::TimerKey,
};

/// The active timers, and the claims on a key that are still being compared.
///
/// Everything here runs while the lock of the table is held. So nothing here compares a key, and
/// whatever leaves the table is returned, for the caller to drop behind the lock: `Eq` and `Drop` of
/// a key are code of the user, and may use the same timers.
pub(crate) struct TimerTable<T> {
  generations: TimerGeneration,
  /// In the order they started.
  timers: Vec<ActorTimer<T>>,
  claims: Vec<OpenClaim>,
  next_claim: u64,
}

impl<T> TimerTable<T> {
  pub(crate) fn new() -> Self {
    Self { generations: TimerGeneration::initial(), timers: Vec::new(), claims: Vec::new(), next_claim: 0 }
  }

  /// The generation and the key of each active timer.
  pub(crate) fn keys(&self) -> Vec<(u64, TimerKey)> {
    self.timers.iter().map(|timer| (timer.generation, timer.key.clone())).collect()
  }

  /// The number and the key of each claim that is still open.
  pub(crate) fn claimed_keys(&self) -> Vec<(u64, TimerKey)> {
    self.claims.iter().map(|claim| (claim.id, claim.key.clone())).collect()
  }

  /// Opens a claim on `key`, and returns its number.
  pub(crate) fn open_claim(&mut self, key: TimerKey) -> u64 {
    let id = self.next_claim;
    self.next_claim += 1;
    self.claims.push(OpenClaim { id, key, started: Vec::new() });
    id
  }

  /// Closes the claim `id`, if it is still open.
  pub(crate) fn close_claim(&mut self, id: u64) -> Option<OpenClaim> {
    let index = self.claims.iter().position(|claim| claim.id == id)?;
    Some(self.claims.remove(index))
  }

  /// Adds a timer that has no reservation yet, and returns its generation.
  ///
  /// `rivals` are the claims on the same key that were open when `claim` was opened. One that is
  /// still open ends this timer when it closes. The timer of one that has closed is taken out, and
  /// returned.
  pub(crate) fn add(
    &mut self,
    claim: u64,
    rivals: &[u64],
    key: TimerKey,
    msg: Arc<T>,
    repeat: bool,
  ) -> (u64, Vec<ActorTimer<T>>) {
    let (generation, next) = self.generations.allocate().expect("timer generation counter overflowed");
    self.generations = next;
    for open in self.claims.iter_mut().filter(|open| rivals.contains(&open.id)) {
      open.started.push(generation);
    }
    let ended = self.take_where(|timer| rivals.contains(&timer.claim));
    self.timers.push(ActorTimer { key, msg, repeat, generation, claim, task: None });
    (generation, ended)
  }

  /// Returns whether the timer of `generation` repeats, or `None` when it is not active.
  pub(crate) fn repeats(&self, generation: u64) -> Option<bool> {
    self.timers.iter().find(|timer| timer.generation == generation).map(|timer| timer.repeat)
  }

  /// Returns the message of the timer of `generation`.
  pub(crate) fn message(&self, generation: u64) -> Option<Arc<T>> {
    self.timers.iter().find(|timer| timer.generation == generation).map(|timer| Arc::clone(&timer.msg))
  }

  /// Gives the timer of `generation` its reservation, or `task` back when the timer has ended.
  pub(crate) fn reserve(&mut self, generation: u64, task: Arc<dyn Cancellable>) -> Option<Arc<dyn Cancellable>> {
    match self.timers.iter_mut().find(|timer| timer.generation == generation) {
      | Some(timer) => timer.task.replace(task),
      | None => Some(task),
    }
  }

  /// Takes the timer of `generation` out.
  pub(crate) fn take(&mut self, generation: u64) -> Option<ActorTimer<T>> {
    let index = self.timers.iter().position(|timer| timer.generation == generation)?;
    Some(self.timers.remove(index))
  }

  /// Takes out the timer of `named`, and those that started under the key of `closed` while that
  /// claim was open.
  pub(crate) fn take_each(&mut self, named: Option<u64>, closed: Option<&OpenClaim>) -> Vec<ActorTimer<T>> {
    let started = closed.map_or(&[][..], |claim| &claim.started);
    self.take_where(|timer| named == Some(timer.generation) || started.contains(&timer.generation))
  }

  /// Takes every timer out.
  pub(crate) fn take_all(&mut self) -> Vec<ActorTimer<T>> {
    mem::take(&mut self.timers)
  }

  fn take_where(&mut self, ends: impl Fn(&ActorTimer<T>) -> bool) -> Vec<ActorTimer<T>> {
    let (ended, kept) = mem::take(&mut self.timers).into_iter().partition(ends);
    self.timers = kept;
    ended
  }
}
