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

//! Unclaimed failed saves of one snapshot store, across its restarts.

use alloc::{collections::BTreeMap, vec::Vec};
use core::{cell::RefCell, sync::atomic::Ordering, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, dead_letter::DeadLetter, ActorContext, FunctionRef},
  event::EventClass,
  sync::{Arc, LendCell, SharedU64},
};

use super::{failed_save::FailedSave, protocol::SaveSnapshotFailure};
use crate::extension::termination_drain::AcceptedCallGuard;

type Pending = (SaveSnapshotFailure, Arc<AcceptedCallGuard>);

struct Entry {
  persistent_actor: ActorRef,
  pending: Pending,
}

static NEXT_FAILURE: SharedU64 = SharedU64::new(0);

pub(crate) struct PendingCleanupGuards {
  entries: LendCell<RefCell<BTreeMap<u64, Entry>>>,
}

impl PendingCleanupGuards {
  pub(crate) const fn new() -> Self {
    Self { entries: LendCell::new(RefCell::new(BTreeMap::new())) }
  }

  /// A failure token can overflow the same mailbox as a shutdown marker.
  /// Observe refusal outside that mailbox so a full queue cannot lose the
  /// notification. No guard travels in a dead letter or a scheduled task.
  pub(super) fn watch_refusals(pending: &Arc<Self>, context: &mut ActorContext<'_>) -> Option<FunctionRef> {
    let stream = context.event_stream()?;
    let owner = context.self_ref();
    let scheduler = context.scheduler();
    let dispatcher = context.dispatcher();
    let pending = Arc::downgrade(pending);
    let listener = context.add_function_ref(move |_, message| {
      let Some(letter) = message.downcast_ref::<DeadLetter>() else { return };
      let Some(token) = letter.message().downcast_ref::<FailedSave>() else { return };
      let Some(pending) = pending.upgrade() else { return };
      if letter.recipient() != &owner || !pending.contains(token) {
        return;
      }
      let retry = scheduler.schedule_once_message(
        Duration::from_millis(10),
        owner.clone(),
        letter.message().clone(),
        letter.sender().clone(),
        Arc::clone(&dispatcher),
      );
      if retry.is_err() {
        drop(pending.claim(token));
      }
    });
    stream.subscribe(Some(listener.as_actor_ref()), EventClass::of::<DeadLetter>());
    Some(listener)
  }

  fn contains(&self, token: &FailedSave) -> bool {
    self.entries.lend().is_some_and(|entries| entries.borrow().contains_key(&token.0))
  }

  /// The callback and stop serialize on the same cell. A late callback drops
  /// both arguments here and sends only a token that no store can claim.
  pub(super) fn register(
    &self,
    failure: SaveSnapshotFailure,
    persistent_actor: ActorRef,
    guard: Arc<AcceptedCallGuard>,
  ) -> FailedSave {
    let id = NEXT_FAILURE.fetch_add(1, Ordering::Relaxed);
    if let Some(entries) = self.entries.lend() {
      entries.borrow_mut().insert(id, Entry { persistent_actor, pending: (failure, guard) });
    }
    FailedSave(id)
  }

  pub(super) fn claim(&self, token: &FailedSave) -> Option<Pending> {
    self.entries.lend()?.borrow_mut().remove(&token.0).map(|entry| entry.pending)
  }

  /// Tells `store` again about every save that nobody has claimed. A token that is queued
  /// already comes twice then, and the second one claims nothing.
  pub(super) fn notify_again(&self, store: &ActorRef) {
    let unclaimed: Vec<_> = self.entries.lend().map_or_else(Vec::new, |entries| {
      entries.borrow().iter().map(|(id, entry)| (*id, entry.persistent_actor.clone())).collect()
    });
    for (id, persistent_actor) in unclaimed {
      store.tell(FailedSave(id), persistent_actor);
    }
  }

  /// Taking the map closes admission permanently. Release unclaimed guards
  /// outside the cell, since the last guard may notify the termination hook.
  pub(crate) fn stop(&self) {
    drop(self.entries.take());
  }
}
