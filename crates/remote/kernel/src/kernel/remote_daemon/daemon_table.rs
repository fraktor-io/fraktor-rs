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
  collections::{BTreeMap, BTreeSet, VecDeque},
  string::String,
  vec::Vec,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::{ActorRef, WeakActorRef};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::remote_daemon::{CreateRequest, CreateVerdict, DaemonLifecycle, SupervisorWatch};

use super::{child_record::ChildRecord, daemon_effect::DaemonEffect, supervisor_record::SupervisorRecord};
use crate::kernel::remote_watcher::RemoteActorRefId;

/// Changed under the lock of the daemon. What a change does to others is queued in `effects` in the same
/// section, and runs in this order without the lock, so a watch and an unwatch never change places.
pub(super) struct DaemonTable {
  /// The reference of the daemon, once it is registered.
  pub(super) this: Option<WeakActorRef>,
  lifecycle: DaemonLifecycle,
  /// The current child of each name (`children` of Pekko's `VirtualPathContainer`).
  names: BTreeMap<String, RemoteActorRefId>,
  /// Every child of a supervisor, also one whose name has gone to another child (`parent2children`).
  children: BTreeMap<RemoteActorRefId, ChildRecord>,
  supervisors: BTreeMap<RemoteActorRefId, SupervisorRecord>,
  effects: VecDeque<DaemonEffect>,
  runs_effects: bool,
}

impl DaemonTable {
  pub(super) const fn new() -> Self {
    Self {
      this: None,
      lifecycle: DaemonLifecycle::RUNNING,
      names: BTreeMap::new(),
      children: BTreeMap::new(),
      supervisors: BTreeMap::new(),
      effects: VecDeque::new(),
      runs_effects: false,
    }
  }

  /// Judges a deployment. An admitted one stays open until [`Self::add_child`] or
  /// [`Self::abandon_creation`].
  pub(super) const fn admit(&mut self, request: CreateRequest) -> CreateVerdict {
    let (next, verdict) = self.lifecycle.admit(request);
    self.lifecycle = next;
    verdict
  }

  /// An admitted deployment ends without an actor.
  pub(super) fn abandon_creation(&mut self) {
    self.lifecycle = self.lifecycle.end_creation();
    self.complete_hook_without_children();
  }

  /// An admitted deployment ends with an actor (`RemoteDaemon.scala:267-270`, `ActorRef.scala:779-788`).
  ///
  /// A child that had the name is stopped, and so is the new one when a termination hook has arrived
  /// since. Returns what the caller must drop without the lock, and whether a child was replaced.
  pub(super) fn add_child(
    &mut self,
    id: RemoteActorRefId,
    child: ChildRecord,
    supervisor: &ActorRef,
  ) -> (Option<ChildRecord>, bool) {
    self.lifecycle = self.lifecycle.end_creation();
    let old = self.names.insert(child.name.clone(), id.clone());
    if let Some(old) = old.as_ref().and_then(|old| self.children.get(old)) {
      self.effects.push_back(DaemonEffect::StopChild(old.actor.clone()));
    }
    self.effects.push_back(DaemonEffect::WatchChild(child.actor.clone()));
    let watch = SupervisorWatch::on_added(self.supervisors.contains_key(&child.supervisor));
    if watch == SupervisorWatch::Watch {
      let record = SupervisorRecord { actor: supervisor.clone(), children: BTreeSet::new() };
      self.supervisors.insert(child.supervisor.clone(), record);
      self.effects.push_back(DaemonEffect::WatchSupervisor(supervisor.clone()));
    }
    if let Some(record) = self.supervisors.get_mut(&child.supervisor) {
      record.children.insert(id.clone());
    }
    if self.lifecycle.is_terminating() {
      self.effects.push_back(DaemonEffect::StopChild(child.actor.clone()));
    }
    (self.children.insert(id, child), old.is_some())
  }

  /// A child has ended (`RemoteDaemon.scala:147-153`). Returns its record, unless the table has none.
  pub(super) fn end_child(&mut self, id: &RemoteActorRefId) -> Option<ChildRecord> {
    let child = self.children.remove(id);
    if let Some(child) = &child {
      self.free_name(&child.name, id);
      let record = self.supervisors.get_mut(&child.supervisor);
      let is_known = record.is_some();
      let has_children_left = record.is_some_and(|record| {
        record.children.remove(id);
        !record.children.is_empty()
      });
      if SupervisorWatch::on_removed(is_known, has_children_left) == SupervisorWatch::Unwatch {
        if let Some(record) = self.supervisors.remove(&child.supervisor) {
          self.effects.push_back(DaemonEffect::UnwatchSupervisor(record.actor));
        }
      }
    }
    self.complete_hook_without_children();
    child
  }

  /// A supervisor has ended (`RemoteDaemon.scala:154-165`). Its children leave the table at once, and are
  /// stopped. Returns what the caller must drop without the lock.
  pub(super) fn end_supervisor(&mut self, id: &RemoteActorRefId) -> Option<SupervisorRecord> {
    let supervisor = self.supervisors.remove(id)?;
    for id in &supervisor.children {
      if let Some(child) = self.children.remove(id) {
        self.free_name(&child.name, id);
        self.effects.push_back(DaemonEffect::StopChild(child.actor));
      }
    }
    self.complete_hook_without_children();
    Some(supervisor)
  }

  /// The termination hook (`RemoteDaemon.scala:224-228`). Only the first one counts.
  pub(super) fn terminate(&mut self) {
    if self.lifecycle.is_terminating() {
      return;
    }
    self.lifecycle = self.lifecycle.terminate();
    self.complete_hook_without_children();
    self.stop_children(|_| true);
  }

  /// Stops the children whose supervisor is on `address` (`RemoteDaemon.scala:230-234`). They leave the
  /// table when they have ended.
  pub(super) fn end_address(&mut self, address: &Address) {
    self.stop_children(|child| child.supervisor.address() == address);
  }

  pub(super) fn child(&self, name: &str) -> Option<ActorRef> {
    self.names.get(name).and_then(|id| self.children.get(id)).map(|child| child.actor.clone())
  }

  /// Takes the turn to run effects, unless there is none or another call has it.
  pub(super) fn begin_effects(&mut self) -> bool {
    let begins = !self.runs_effects && !self.effects.is_empty();
    self.runs_effects |= begins;
    begins
  }

  /// The next effect of the turn. The turn ends in the section that finds none.
  pub(super) fn next_effect(&mut self) -> Option<DaemonEffect> {
    let next = self.effects.pop_front();
    self.runs_effects = next.is_some();
    next
  }

  /// Gives up a turn that did not come to its end.
  pub(super) const fn abort_effects(&mut self) {
    self.runs_effects = false;
  }

  fn free_name(&mut self, name: &str, id: &RemoteActorRefId) {
    if self.names.get(name) == Some(id) {
      self.names.remove(name);
    }
  }

  fn stop_children(&mut self, is_stopped: impl Fn(&ChildRecord) -> bool) {
    let current: Vec<&ChildRecord> = self.names.values().filter_map(|id| self.children.get(id)).collect();
    for child in current.into_iter().filter(|child| is_stopped(child)) {
      self.effects.push_back(DaemonEffect::StopChild(child.actor.clone()));
    }
  }

  fn complete_hook_without_children(&mut self) {
    if self.lifecycle.is_hook_done(!self.names.is_empty()) {
      self.effects.push_back(DaemonEffect::CompleteHook);
    }
  }
}
