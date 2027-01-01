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

//! The replays in batches that hold an admission.

use alloc::{collections::BTreeMap, vec::Vec};
use core::{cell::RefCell, ptr};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  drop_one_by_one::DropOneByOne,
  message::Message,
  sync::{Arc, LendCell},
};

use crate::{extension::termination_drain::AcceptedCallGuard, journal::protocol::ReplayResponse};

/// The admission of one replay, and who takes part in the replay.
pub(super) struct Admission {
  pub(super) guard: Arc<AcceptedCallGuard>,
  pub(super) persistent_actor: ActorRef,
  /// The filter, or the relay without one.
  pub(super) reply_to: ActorRef,
  pub(super) relay: ActorRef,
  /// The messages that say how the replay has ended. They name no replay, but a dead letter
  /// holds the message itself, so that one is known by its place in memory.
  ends: DropOneByOne<Vec<Message>>,
}

impl Admission {
  pub(super) const fn new(
    guard: Arc<AcceptedCallGuard>,
    persistent_actor: ActorRef,
    reply_to: ActorRef,
    relay: ActorRef,
  ) -> Self {
    Self { guard, persistent_actor, reply_to, relay, ends: DropOneByOne(Vec::new()) }
  }

  pub(super) fn ends_with(&self, response: &ReplayResponse) -> bool {
    self.ends.iter().filter_map(Message::downcast_ref::<ReplayResponse>).any(|end| ptr::eq(end, response))
  }
}

/// Whoever releases an admission drops it after the cell is free again, because the last one
/// tells the termination hook.
pub(super) struct OpenReplays(LendCell<RefCell<BTreeMap<u64, Admission>>>);

impl OpenReplays {
  pub(super) const fn new() -> Self {
    Self(LendCell::new(RefCell::new(BTreeMap::new())))
  }

  pub(super) fn insert(&self, replay_id: u64, admission: Admission) {
    if let Some(admissions) = self.0.lend() {
      admissions.borrow_mut().insert(replay_id, admission);
    }
  }

  pub(super) fn share(&self, replay_id: u64) -> Option<Arc<AcceptedCallGuard>> {
    self.0.lend()?.borrow().get(&replay_id).map(|admission| Arc::clone(&admission.guard))
  }

  pub(super) fn ends_with(&self, replay_id: u64, end: &Message) {
    if let Some(admissions) = self.0.lend() {
      if let Some(admission) = admissions.borrow_mut().get_mut(&replay_id) {
        admission.ends.push(end.clone());
      }
    }
  }

  pub(super) fn release(&self, replay_id: u64) {
    let released = self.0.lend().and_then(|admissions| admissions.borrow_mut().remove(&replay_id));
    drop(released);
  }

  /// Releases every admission that `is_over` picks.
  pub(super) fn release_if(&self, is_over: impl Fn(u64, &Admission) -> bool) {
    let released: Vec<_> = self.0.lend().map_or_else(Vec::new, |admissions| {
      let mut admissions = admissions.borrow_mut();
      let over = admissions.iter().filter(|(replay_id, admission)| is_over(**replay_id, admission));
      let over: Vec<u64> = over.map(|(replay_id, _)| *replay_id).collect();
      over.into_iter().filter_map(|replay_id| admissions.remove(&replay_id)).collect()
    });
    drop(released);
  }

  /// Releases every admission for good.
  pub(super) fn stop(&self) {
    drop(self.0.take());
  }
}
