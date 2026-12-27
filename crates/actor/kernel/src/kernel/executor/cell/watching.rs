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

use alloc::boxed::Box;
use alloc::collections::btree_map::Entry;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::mem;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;

use super::RemoteReferences;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::{TerminatedNotice, WatchKey};
use crate::kernel::message::Message;
use crate::kernel::sync::{LockCell, SetOnce};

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
/// The tables and their lock exist from the first watch on. An actor that never watched
/// pays for neither: Pekko has no lock here, and two empty collections cost it nothing.
///
/// What a method takes out is dropped by its caller, outside the lock.
pub(crate) struct Watching {
  tables: SetOnce<LockCell<WatchTables>>,
  /// Counts the watched actors of `tables`, inside its lock, and the watchers of the cell.
  remote: RemoteReferences,
}

impl Watching {
  pub(crate) const fn new() -> Self {
    Self { tables: SetOnce::new(), remote: RemoteReferences::new() }
  }

  /// Returns how many remote references the actor watches or is watched by.
  pub(crate) const fn remote_references(&self) -> &RemoteReferences {
    &self.remote
  }

  /// Returns the tables, which the first caller makes. Of two that come at the same time
  /// one drops its own, still empty.
  fn tables_or_new(&self, locks: &dyn LockFactory) -> &LockCell<WatchTables> {
    self.tables.get().unwrap_or_else(|| {
      let tables = Box::new(LockCell::new(locks.new_lock(), "Watching::tables", WatchTables::default()));
      self.tables.set(tables).unwrap_or_else(|_| self.tables.get().expect("a slot that refuses a value has one"))
    })
  }

  /// Returns whether the actor watches `key`.
  pub(crate) fn contains(&self, key: &WatchKey) -> bool {
    self.tables.get().is_some_and(|tables| tables.with(|tables| tables.watching.contains_key(key)))
  }

  /// Watches `watchee`, with `message` in place of its `Terminated` if there is one. A
  /// watch that is there already stays as it is.
  pub(crate) fn register(&self, locks: &dyn LockFactory, watchee: &ActorRef, message: Option<Message>) -> Registration {
    let key = watchee.watch_key();
    let mut watched = Some((watchee.clone(), message));
    self.tables_or_new(locks).with(|tables| match tables.watching.entry(key) {
      | Entry::Vacant(slot) => {
        if let Some(watched) = watched.take() {
          slot.insert(watched);
          self.remote.add(watchee);
        }
        Registration::New
      },
      | Entry::Occupied(slot) => Registration::Known(slot.get().1.clone()),
    })
  }

  /// Takes the watch of `key` out of `tables`, and counts it out.
  fn take(&self, tables: &mut WatchTables, key: &WatchKey) -> Option<Watched> {
    tables.watching.remove(key).inspect(|(watchee, _)| self.remote.remove(watchee))
  }

  /// Takes the watch of `key` out.
  pub(crate) fn remove(&self, key: &WatchKey) -> Option<Watched> {
    self.tables.get()?.with(|tables| self.take(tables, key))
  }

  /// Takes every watch out.
  pub(crate) fn take_all(&self) -> Vec<Watched> {
    let watching = self.tables.get().map(|tables| {
      tables.with(|tables| {
        tables.watching.values().for_each(|(watchee, _)| self.remote.remove(watchee));
        mem::take(&mut tables.watching)
      })
    });
    watching.unwrap_or_default().into_values().collect()
  }

  /// Returns the watched actors on the node at `address`.
  pub(crate) fn watched_at(&self, address: &Address) -> Vec<ActorRef> {
    let watched = self.tables.get().map(|tables| {
      tables.with(|tables| {
        tables.watching.values().map(|(watchee, _)| watchee).filter(|watchee| watchee.is_at(address)).cloned().collect()
      })
    });
    watched.unwrap_or_default()
  }

  /// Moves the watch of `key` to the notices that are not taken yet, in one step. So an
  /// `unwatch` on another thread finds the one or the other. Keeps the first notice, and
  /// returns the watched actor with a message of its own that is not needed.
  pub(crate) fn begin_termination(&self, key: WatchKey) -> Option<Watched> {
    self.tables.get()?.with(|tables| {
      let mut watched = self.take(tables, &key)?;
      tables.terminated_queued.entry(key).or_insert_with(|| TerminatedNotice::Uncounted(watched.1.take()));
      Some(watched)
    })
  }

  /// Takes the watch of `key` and its notice out in one step.
  pub(crate) fn cancel(&self, key: &WatchKey) -> (Option<Watched>, Option<TerminatedNotice>) {
    let taken = self
      .tables
      .get()
      .map(|tables| tables.with(|tables| (self.take(tables, key), tables.terminated_queued.remove(key))));
    taken.unwrap_or_default()
  }

  /// Keeps a notice for `key`, if there is none, without counting it as queued.
  pub(crate) fn retain_uncounted(&self, locks: &dyn LockFactory, key: WatchKey) {
    self.tables_or_new(locks).with(|tables| {
      tables.terminated_queued.entry(key).or_insert(TerminatedNotice::Uncounted(None));
    });
  }

  /// Counts the notice of `key` as queued, and returns whether it does so only now.
  /// Does nothing when an `unwatch` has taken the notice back meanwhile.
  pub(crate) fn confirm_queued(&self, key: &WatchKey) -> bool {
    self.tables.get().is_some_and(|tables| {
      tables.with(|tables| tables.terminated_queued.get_mut(key).is_some_and(TerminatedNotice::count))
    })
  }

  /// Takes the first value of `key` and its delivery state.
  pub(crate) fn take_terminated(&self, key: &WatchKey) -> Option<TerminatedNotice> {
    self.tables.get()?.with(|tables| tables.terminated_queued.remove(key))
  }

  /// Takes every termination record for accounting and disposal.
  pub(crate) fn take_terminated_notices(&self) -> BTreeMap<WatchKey, TerminatedNotice> {
    let notices = self.tables.get().map(|tables| tables.with(|tables| mem::take(&mut tables.terminated_queued)));
    notices.unwrap_or_default()
  }
}
