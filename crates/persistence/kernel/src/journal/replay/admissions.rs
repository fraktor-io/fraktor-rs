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

//! The admissions of the replays in batches of one journal.

use alloc::collections::BTreeMap;
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::{dead_letter::DeadLetter, supervision::ActorError, ActorContext, FunctionRef},
  event::EventClass,
  sync::{Arc, LendCell},
};

use super::progress::Progress;
use crate::extension::termination_drain::AcceptedCallGuard;

type Guards = LendCell<RefCell<BTreeMap<u64, Arc<AcceptedCallGuard>>>>;

/// Holds the one admission of each replay, from the request to the end and also between two
/// batches. It never leaves the journal in a message, so nobody who keeps a dead letter can keep it.
///
/// A mailbox that is full or closed can refuse the [`Progress`] of a replay. `tell` does not say
/// so, but the message becomes a dead letter. As in Pekko nobody sends it again, and the replay
/// goes no further, so the listener gives its admission back.
pub(super) struct Admissions {
  guards: Arc<Guards>,
  listener: Option<FunctionRef>,
}

impl Admissions {
  pub(super) fn new(context: &mut ActorContext<'_>) -> Self {
    let guards: Arc<Guards> = Arc::new(LendCell::new(RefCell::new(BTreeMap::new())));
    let listener = context.event_stream().map(|stream| {
      let watched = Arc::downgrade(&guards);
      let listener = context.add_function_ref(move |_, message| {
        let Some(letter) = message.downcast_ref::<DeadLetter>() else { return };
        let Some(progress) = letter.message().downcast_ref::<Progress>() else { return };
        if let Some(guards) = watched.upgrade() {
          drop(Self::take_from(&guards, progress.replay_id()));
        }
      });
      stream.subscribe(Some(listener.as_actor_ref()), EventClass::of::<DeadLetter>());
      listener
    });
    Self { guards, listener }
  }

  pub(super) fn insert(&self, replay_id: u64, guard: Arc<AcceptedCallGuard>) {
    if let Some(guards) = self.guards.lend() {
      guards.borrow_mut().insert(replay_id, guard);
    }
  }

  /// Returns the admission for one more call. A replay whose progress was refused has none.
  pub(super) fn share(&self, replay_id: u64) -> Option<Arc<AcceptedCallGuard>> {
    self.guards.lend()?.borrow().get(&replay_id).cloned()
  }

  /// Takes the admission of a replay that has ended.
  pub(super) fn take(&self, replay_id: u64) -> Option<Arc<AcceptedCallGuard>> {
    Self::take_from(&self.guards, replay_id)
  }

  /// The caller drops the admission after the cell is free again, because the last one tells the
  /// termination hook.
  fn take_from(guards: &Guards, replay_id: u64) -> Option<Arc<AcceptedCallGuard>> {
    guards.lend()?.borrow_mut().remove(&replay_id)
  }

  /// Gives back every admission for good.
  pub(super) fn release_all(&self) {
    drop(self.guards.take());
  }

  pub(super) fn stop_listening(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(listener) = self.listener.take() {
      if let Some(stream) = context.event_stream() {
        stream.unsubscribe_all(Some(listener.as_actor_ref()));
      }
      context.remove_function_ref(&listener)?;
    }
    Ok(())
  }
}
