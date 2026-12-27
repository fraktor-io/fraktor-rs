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

//! How the remote daemon handles a message (`RemoteDaemon.scala:118-277`).

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::fmt::Display;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::ActorRef,
    actor_selection::{ActorSelection, ActorSelectionMessage},
    actor_system::WeakActorSystem,
    address::AddressDisplay,
    logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker},
    system_guardian::{TerminationHook, TerminationHookDone},
    ActorIdentity, Identify, Terminated,
  },
  message::Message,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::remote_daemon::{ChildMatch, CreateRequest, CreateVerdict};

use super::{
  child_record::ChildRecord, daemon_effect::DaemonEffect, daemon_error::DaemonError, daemon_table::DaemonTable,
  effect_turn::EffectTurn, open_creation::OpenCreation, selection_target::SelectionTarget, RemoteDaemonHost,
};
use crate::kernel::{
  remote_watcher::RemoteActorRefId,
  serialization::remote_deployment::{DaemonMsgCreate, RemoteDeploymentAllowList, RemoteDeploymentError},
  sync::LockCell,
};

pub(super) struct DaemonCore {
  system: WeakActorSystem,
  terminator: ActorRef,
  allow_list: RemoteDeploymentAllowList,
  is_untrusted: bool,
  host: Box<dyn RemoteDaemonHost>,
  table: LockCell<DaemonTable>,
}

impl DaemonCore {
  pub(super) fn new(
    system: WeakActorSystem,
    terminator: ActorRef,
    allow_list: RemoteDeploymentAllowList,
    is_untrusted: bool,
    host: impl RemoteDaemonHost,
  ) -> Self {
    let table = LockCell::new(SpinLockFactory.new_lock(), DaemonTable::new());
    Self { system, terminator, allow_list, is_untrusted, host: Box::new(host), table }
  }

  /// Tells the daemon its own reference. The handle is weak, as the reference holds the daemon.
  pub(super) fn register(&self, this: &ActorRef) {
    let this = this.downgrade();
    self.table.with(|table| table.this = Some(this));
  }

  pub(super) fn receive(&self, sender: Option<&ActorRef>, message: &Message) {
    let Some(this) = self.table.with(|table| table.this.clone()).and_then(|this| this.upgrade()) else { return };
    let done = if let Some(create) = message.downcast_ref::<DaemonMsgCreate>() {
      self.create(create, &this)
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notice(notice.target());
      Ok(())
    } else if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.select(selection, sender.cloned().unwrap_or_else(|| this.no_sender()), &this)
    } else if let Some(identify) = message.downcast_ref::<Identify>() {
      let answer = ActorIdentity::from_message(identify.message_id().clone(), Some(this.clone()));
      sender.map(|sender| sender.tell(answer, this.clone())).ok_or(DaemonError::MissingSender)
    } else if message.is::<TerminationHook>() {
      self.table.with(DaemonTable::terminate);
      Ok(())
    } else {
      let text = format!("Unknown message [{}] received by [{this}]", message.display_text());
      self.log_security(LogLevel::Warning, &text);
      Ok(())
    };
    if let Err(error) = done {
      let from = sender.map_or_else(|| String::from("null"), ToString::to_string);
      let text = format!("exception while processing remote command [{}] from [{from}]", message.display_text());
      if let Some(log) = self.log_adapter() {
        log.error_with_cause::<_, &str>(Arc::new(error), &text, &[]);
      }
    }
    self.run_effects();
  }

  pub(super) fn address_terminated(&self, address: &Address) {
    self.table.with(|table| table.end_address(address));
    self.run_effects();
  }

  pub(super) fn abandon_creation(&self) {
    self.table.with(DaemonTable::abandon_creation);
    self.run_effects();
  }

  fn create(&self, create: &DaemonMsgCreate, this: &ActorRef) -> Result<(), DaemonError> {
    let class_name = create.props().class_name();
    self.log(LogLevel::Debug, || {
      let root = Self::root(this);
      let address = AddressDisplay::new(root.address());
      format!(
        "Received command [DaemonMsgCreate({class_name}, {})] to RemoteSystemDaemon on [{address}]",
        create.path()
      )
    });
    let place = Self::place_of(create.path(), &Self::root(this));
    let request = CreateRequest {
      is_untrusted: self.is_untrusted,
      is_class_allowed: self.allow_list.is_allowed(create.props().canonical_name()),
      is_remote_path: place.is_some(),
    };
    match (self.table.with(|table| table.admit(request)), place) {
      | (CreateVerdict::Create, Some((name, path))) => return self.create_at(create, name, &path),
      | (CreateVerdict::Untrusted, _) => {
        self.log(LogLevel::Debug, || format!("does not accept deployments (untrusted) for [{}]", create.path()))
      },
      | (CreateVerdict::ClassNotAllowed, _) => {
        let error = RemoteDeploymentError::NotAllowed {
          class_name: class_name.to_string(),
          allowed_class_names: self.allow_list.allowed_class_names(),
        };
        let text = format!(
          "Received command to create remote Actor, but class [{class_name}] is not white-listed! Target path: [{}]",
          create.path()
        );
        if let Some(log) = self.log_adapter() {
          log.error(LogMarker::security(), error, &text);
        }
      },
      | (CreateVerdict::Terminating, _) => self.log(LogLevel::Error, || {
        let root = Self::root(this);
        let address = AddressDisplay::new(root.address());
        format!("Skipping [{class_name}] to RemoteSystemDaemon on [{address}] while terminating")
      }),
      | (CreateVerdict::OtherPath | CreateVerdict::Create, _) => {
        self.log(LogLevel::Debug, || format!("remote path does not match path from message [{}]", create.path()))
      },
    }
    Ok(())
  }

  /// The name of the child and its path on this node, when `text` is a path below `/remote`. The address
  /// that it names is ignored, as in Pekko (`RemoteDaemon.scala:244-255`).
  fn place_of(text: &str, root: &RootActorPath) -> Option<(String, ActorPath)> {
    let path = ActorPath::from_string(text)?;
    let elements = path.elements();
    let (first, rest) = elements.split_first()?;
    if first != "remote" {
      return None;
    }
    let mut place = format!("{}{}", AddressDisplay::new(root.address()), path.to_string_without_address());
    if let Some((_, uid)) = text.split_once('#') {
      place = format!("{place}#{uid}");
    }
    Some((rest.join("/"), ActorPath::from_string(&place)?))
  }

  /// Creates an admitted child (`RemoteDaemon.scala:257-270`).
  fn create_at(&self, create: &DaemonMsgCreate, name: String, path: &ActorPath) -> Result<(), DaemonError> {
    let mut creation = OpenCreation { core: self, has_actor: false };
    let actor = self.host.create_child(create, path).map_err(DaemonError::Creation)?;
    let id = RemoteActorRefId::from(&actor);
    let child = ChildRecord { name, actor, supervisor: create.supervisor().into() };
    let (same, has_replaced) = self.table.with(|table| table.add_child(id, child, create.supervisor()));
    creation.has_actor = true;
    drop(same);
    if has_replaced {
      self.log(LogLevel::Debug, || format!("replacing child at [{path}]"));
    }
    Ok(())
  }

  /// `actor` has ended. One of this node is a child, and any other one is a supervisor
  /// (`RemoteDaemon.scala:146-165`).
  fn notice(&self, actor: &ActorRef) {
    let id = RemoteActorRefId::from(actor);
    if !actor.is_local() {
      drop(self.table.with(|table| table.end_supervisor(&id)));
    } else if self.table.with(|table| table.end_child(&id)).is_none() {
      self.log(LogLevel::Warning, || format!("trying to remove non-child {}", actor.path()));
    }
  }

  fn select(&self, selection: &ActorSelectionMessage, sender: ActorRef, this: &ActorRef) -> Result<(), DaemonError> {
    let target = SelectionTarget::from(selection);
    match self.find_child(&target.names)? {
      | Some((child, 0)) => child.tell(target.message, sender),
      | Some((child, below)) => {
        let names = &target.names[target.names.len() - below..];
        ActorSelection::from_elements(child, names).tell(target.message, sender);
      },
      | None => {
        let mut path = Self::root(this).with_child("remote");
        for element in selection.elements() {
          let (name, _) = Self::split_name_and_uid(element.as_str())?;
          if name.contains('/') {
            return Err(DaemonError::IllegalElement(name.to_string()));
          }
          path = path.with_child(name);
        }
        self.system.resolve_actor_ref(&path).tell(selection.clone(), sender);
      },
    }
    Ok(())
  }

  /// The child with the longest path that `names` begin with, and how many names are left below it
  /// (`RemoteDaemon.scala:118-144`).
  fn find_child(&self, names: &[String]) -> Result<Option<(ActorRef, usize)>, DaemonError> {
    let full = names.join("/");
    let mut searched = full.as_str();
    let mut below = 0;
    loop {
      let (name, uid) = Self::split_name_and_uid(searched)?;
      if let Some(child) = self.table.with(|table| table.child(name)) {
        return Ok(match ChildMatch::of(uid, child.uid()) {
          | ChildMatch::Same => Some((child, below)),
          | ChildMatch::OtherIncarnation => None,
        });
      }
      let Some((shorter, _)) = searched.rsplit_once('/') else { return Ok(None) };
      searched = shorter;
      below += 1;
    }
  }

  /// Splits as `ActorCell.splitNameAndUid`: a name without a `#` has the uid 0.
  fn split_name_and_uid(text: &str) -> Result<(&str, i32), DaemonError> {
    let Some((name, uid)) = text.split_once('#') else { return Ok((text, 0)) };
    uid.parse().map(|uid| (name, uid)).map_err(|_| DaemonError::IllegalUid(uid.to_string()))
  }

  /// Runs the queued effects in their order. When another call is at it, that call runs them all.
  fn run_effects(&self) {
    if !self.table.with(DaemonTable::begin_effects) {
      return;
    }
    let mut turn = EffectTurn { table: &self.table, is_over: false };
    while let Some(effect) = self.table.with(DaemonTable::next_effect) {
      self.run(effect);
    }
    turn.is_over = true;
  }

  fn run(&self, effect: DaemonEffect) {
    let Some(this) = self.table.with(|table| table.this.clone()).and_then(|this| this.upgrade()) else { return };
    match effect {
      | DaemonEffect::WatchChild(child) => self.system.watch(&this, &child),
      | DaemonEffect::StopChild(child) => self.system.stop(&child),
      | DaemonEffect::WatchSupervisor(supervisor) => self.host.watch_supervisor(&supervisor, &this),
      | DaemonEffect::UnwatchSupervisor(supervisor) => self.host.unwatch_supervisor(&supervisor, &this),
      | DaemonEffect::CompleteHook => self.terminator.tell(TerminationHookDone, this),
    }
  }

  fn root(this: &ActorRef) -> RootActorPath {
    this.path().root().clone()
  }

  fn log_adapter(&self) -> Option<LogMarkerAdapter> {
    let stream = self.system.event_stream()?;
    Some(LogMarkerAdapter::new(stream, "RemoteSystemDaemon", LogClass::new(0)))
  }

  fn log<T: Display>(&self, level: LogLevel, text: impl FnOnce() -> T) {
    if let Some(log) = self.log_adapter() {
      log.log(level, "{}", &[text()]);
    }
  }

  fn log_security(&self, level: LogLevel, text: &str) {
    if let Some(log) = self.log_adapter() {
      log.log_with_marker(LogMarker::security(), level, "{}", &[text]);
    }
  }
}
