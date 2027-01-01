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

//! The children of the remote daemon and their supervisors (`RemoteDaemon.scala:84-116`).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec::Vec,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::{ActorRef, WeakActorRef},
  message::Message,
};
use fraktor_remote_domain::remote_daemon::SupervisorWatch;

use super::{child_record::ChildRecord, supervisor_record::SupervisorRecord};
use crate::kernel::remote_watcher::RemoteActorRefId;

/// Changed only while the daemon holds its `terminating` switch, and read at any time, as in Pekko. What a
/// change returns is dropped by the caller, outside of the lock of the table.
#[derive(Default)]
pub(super) struct DaemonTable {
  /// The reference of the daemon, once it is registered.
  pub(super) this: Option<WeakActorRef>,
  /// What has come before the daemon knew its reference, with the senders.
  pub(super) early: DropOneByOne<Vec<(Option<ActorRef>, Message)>>,
  /// The current child of each name (`children` of Pekko's `VirtualPathContainer`).
  names: BTreeMap<String, RemoteActorRefId>,
  /// Every child of a supervisor, also one whose name has gone to another child (`parent2children`).
  children: BTreeMap<RemoteActorRefId, ChildRecord>,
  supervisors: BTreeMap<RemoteActorRefId, SupervisorRecord>,
}

impl DaemonTable {
  /// Adds a new child (`RemoteDaemon.scala:267-270`, `ActorRef.scala:779-788`). Returns the child that had
  /// the name, which the caller stops, and whether the supervisor has its first child.
  pub(super) fn add_child(
    &mut self,
    id: &RemoteActorRefId,
    child: ChildRecord,
    supervisor: &ActorRef,
  ) -> (Option<ActorRef>, SupervisorWatch) {
    let old = self.names.insert(child.name.clone(), id.clone());
    let replaced = old.and_then(|old| self.children.get(&old)).map(|old| old.actor.clone());
    let watch = SupervisorWatch::on_added(self.supervisors.contains_key(&child.supervisor));
    let record = self
      .supervisors
      .entry(child.supervisor.clone())
      .or_insert_with(|| SupervisorRecord { actor: supervisor.clone(), children: BTreeSet::new() });
    record.children.insert(id.clone());
    self.children.insert(id.clone(), child);
    (replaced, watch)
  }

  /// A child has ended (`RemoteDaemon.scala:147-151`). Returns its record, unless the table has none, and
  /// the one of its supervisor when no other child is left there.
  pub(super) fn end_child(&mut self, id: &RemoteActorRefId) -> Option<(ChildRecord, Option<SupervisorRecord>)> {
    let child = self.children.remove(id)?;
    self.free_name(&child.name, id);
    let record = self.supervisors.get_mut(&child.supervisor);
    let is_known = record.is_some();
    let has_children_left = record.is_some_and(|record| {
      record.children.remove(id);
      !record.children.is_empty()
    });
    let supervisor = match SupervisorWatch::on_removed(is_known, has_children_left) {
      | SupervisorWatch::Unwatch => self.supervisors.remove(&child.supervisor),
      | SupervisorWatch::Watch | SupervisorWatch::Keep => None,
    };
    Some((child, supervisor))
  }

  /// A supervisor has ended (`RemoteDaemon.scala:154-165`). Its children leave the table at once, and the
  /// caller stops them. Returns `None` when the table has no such supervisor.
  pub(super) fn end_supervisor(&mut self, id: &RemoteActorRefId) -> Option<(SupervisorRecord, Vec<ChildRecord>)> {
    let supervisor = self.supervisors.remove(id)?;
    let mut children = Vec::new();
    for id in &supervisor.children {
      if let Some(child) = self.children.remove(id) {
        self.free_name(&child.name, id);
        children.push(child);
      }
    }
    Some((supervisor, children))
  }

  /// The current child of every name (`foreachChild`).
  pub(super) fn current_children(&self) -> Vec<ActorRef> {
    self.current().map(|child| child.actor.clone()).collect()
  }

  /// The current children whose supervisor is on `address`.
  pub(super) fn children_of(&self, address: &Address) -> Vec<ActorRef> {
    self.current().filter(|child| child.supervisor.address() == address).map(|child| child.actor.clone()).collect()
  }

  pub(super) fn has_children(&self) -> bool {
    !self.names.is_empty()
  }

  pub(super) fn child(&self, name: &str) -> Option<ActorRef> {
    self.names.get(name).and_then(|id| self.children.get(id)).map(|child| child.actor.clone())
  }

  fn current(&self) -> impl Iterator<Item = &ChildRecord> {
    self.names.values().filter_map(|id| self.children.get(id))
  }

  fn free_name(&mut self, name: &str, id: &RemoteActorRefId) {
    if self.names.get(name) == Some(id) {
      self.names.remove(name);
    }
  }
}
