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

//! The actors that one actor watches, behind a lock of their own.

use alloc::collections::btree_map::Entry;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::mem;

use fraktor_actor_port::sync::LockFactory;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::{TerminatedNotice, WatchKey};
use crate::kernel::message::Message;
use crate::kernel::sync::LockCell;

/// A watched actor, with the message of its own that `watch_with` registered.
type Watched = (ActorRef, Option<Message>);

/// Pekko's `watching` and `terminatedQueued` (`dungeon/DeathWatch.scala:30-32`).
#[derive(Default)]
struct WatchTables {
  watching: BTreeMap<WatchKey, Watched>,
  /// The first termination value of each actor, with the delivery state used for
  /// accounting.
  terminated_queued: BTreeMap<WatchKey, TerminatedNotice>,
}

/// What [`Watching::register`] finds.
pub(crate) enum Registration {
  /// The actor was not watched before.
  New,
  /// The actor is watched already, with this message of its own if any. That watch stays.
  Known(Option<Message>),
}

/// The actors that one actor watches, and the notices of their ends that it has not
/// taken yet.
///
/// `TestActorRef.watch` and `unwatch` change them on the thread of a test, also while the
/// actor handles a message (`TestActorRef.scala:142, 151`). So they have a lock of their
/// own, and the node of the actor finds them while a run has the cell. Only the cell owns
/// them: otherwise two actors that watch each other would keep each other alive.
///
/// What a method takes out is dropped by its caller, outside the lock.
pub(crate) struct Watching {
  tables: LockCell<WatchTables>,
}

impl Watching {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self { tables: LockCell::new(locks.new_lock(), "Watching::tables", WatchTables::default()) }
  }

  /// Returns whether the actor watches `key`.
  pub(crate) fn contains(&self, key: &WatchKey) -> bool {
    self.tables.with(|tables| tables.watching.contains_key(key))
  }

  /// Watches `watchee`, with `message` in place of its `Terminated` if there is one. A
  /// watch that is there already stays as it is.
  pub(crate) fn register(&self, watchee: &ActorRef, message: Option<Message>) -> Registration {
    let key = watchee.watch_key();
    let mut watched = Some((watchee.clone(), message));
    self.tables.with(|tables| match tables.watching.entry(key) {
      | Entry::Vacant(slot) => {
        if let Some(watched) = watched.take() {
          slot.insert(watched);
        }
        Registration::New
      },
      | Entry::Occupied(slot) => Registration::Known(slot.get().1.clone()),
    })
  }

  /// Takes the watch of `key` out.
  pub(crate) fn remove(&self, key: &WatchKey) -> Option<Watched> {
    self.tables.with(|tables| tables.watching.remove(key))
  }

  /// Takes every watch out.
  pub(crate) fn take_all(&self) -> Vec<Watched> {
    self.tables.with(|tables| mem::take(&mut tables.watching)).into_values().collect()
  }

  /// Moves the watch of `key` to the notices that are not taken yet, in one step. So an
  /// `unwatch` on another thread finds the one or the other. Keeps the first notice, and
  /// returns the watched actor with a message of its own that is not needed.
  pub(crate) fn begin_termination(&self, key: WatchKey) -> Option<Watched> {
    self.tables.with(|tables| {
      let mut watched = tables.watching.remove(&key)?;
      tables.terminated_queued.entry(key).or_insert_with(|| TerminatedNotice::Uncounted(watched.1.take()));
      Some(watched)
    })
  }

  /// Takes the watch of `key` and its notice out in one step.
  pub(crate) fn cancel(&self, key: &WatchKey) -> (Option<Watched>, Option<TerminatedNotice>) {
    self.tables.with(|tables| (tables.watching.remove(key), tables.terminated_queued.remove(key)))
  }

  /// Keeps a notice for `key`, if there is none, without counting it as queued.
  pub(crate) fn retain_uncounted(&self, key: WatchKey) {
    self.tables.with(|tables| {
      tables.terminated_queued.entry(key).or_insert(TerminatedNotice::Uncounted(None));
    });
  }

  /// Counts the notice of `key` as queued, and returns whether it does so only now.
  /// Does nothing when an `unwatch` has taken the notice back meanwhile.
  pub(crate) fn confirm_queued(&self, key: &WatchKey) -> bool {
    self.tables.with(|tables| tables.terminated_queued.get_mut(key).is_some_and(TerminatedNotice::count))
  }

  /// Takes the first value of `key` and its delivery state.
  pub(crate) fn take_terminated(&self, key: &WatchKey) -> Option<TerminatedNotice> {
    self.tables.with(|tables| tables.terminated_queued.remove(key))
  }

  /// Takes every termination record for accounting and disposal.
  pub(crate) fn take_terminated_notices(&self) -> BTreeMap<WatchKey, TerminatedNotice> {
    self.tables.with(|tables| mem::take(&mut tables.terminated_queued))
  }
}
