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
use core::{fmt::Display, mem};

use fraktor_actor_domain::actor::Address;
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
  sync::{switch::Switch, Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::remote_daemon::{ChildMatch, CreateRequest, CreateVerdict, HookProgress, SupervisorWatch};

use super::{
  child_record::ChildRecord, daemon_error::DaemonError, daemon_table::DaemonTable, panic_keeper::PanicKeeper,
  selection_target::SelectionTarget, RemoteDaemonHost,
};
use crate::kernel::{
  remote_watcher::RemoteActorRefId,
  serialization::remote_deployment::{DaemonMsgCreate, RemoteDeploymentAllowList, RemoteDeploymentError},
  sync::LockCell,
};

#[cfg(test)]
#[path = "daemon_core_test.rs"]
mod tests;

pub(super) struct DaemonCore {
  system: WeakActorSystem,
  terminator: ActorRef,
  allow_list: RemoteDeploymentAllowList,
  is_untrusted: bool,
  host: Box<dyn RemoteDaemonHost>,
  /// Held while a child is created or taken from the table, and while the termination hook runs
  /// (`RemoteDaemon.scala:84`). A message that needs it waits, and its holder gets it again.
  terminating: Switch,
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
    let table = LockCell::new(SpinLockFactory.new_lock(), DaemonTable::default());
    let terminating = Switch::new(false);
    Self { system, terminator, allow_list, is_untrusted, host: Box::new(host), terminating, table }
  }

  /// Tells the daemon its own reference, and handles what has come before. The handle is weak, as the
  /// reference holds the daemon.
  pub(super) fn register(&self, this: &ActorRef) {
    let mut steps = PanicKeeper::default();
    loop {
      let early = self.table.with(|table| {
        let early = mem::take(&mut table.early);
        if early.is_empty() {
          table.this = Some(this.downgrade());
        }
        early
      });
      if early.is_empty() {
        break;
      }
      for (sender, message) in early.iter() {
        steps.run(|| self.handle(sender.as_ref(), message, this));
      }
    }
    steps.resume();
  }

  /// Handles `message`, or keeps it for [`Self::register`]: the reference is there for others before the
  /// daemon has it.
  pub(super) fn receive(&self, sender: Option<&ActorRef>, message: &Message) {
    let this = self.table.with(|table| {
      if table.this.is_none() {
        table.early.push((sender.cloned(), message.clone()));
      }
      table.this.clone()
    });
    if let Some(this) = this.and_then(|this| this.upgrade()) {
      self.handle(sender, message, &this);
    }
  }

  fn handle(&self, sender: Option<&ActorRef>, message: &Message, this: &ActorRef) {
    let done = if let Some(create) = message.downcast_ref::<DaemonMsgCreate>() {
      self.create(create, this)
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notice(notice.target(), this);
      Ok(())
    } else if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.select(selection, sender.cloned().unwrap_or_else(|| this.no_sender()), this)
    } else if let Some(identify) = message.downcast_ref::<Identify>() {
      let answer = ActorIdentity::from_message(identify.message_id().clone(), Some(this.clone()));
      sender.map(|sender| sender.tell(answer, this.clone())).ok_or(DaemonError::MissingSender)
    } else if message.is::<TerminationHook>() {
      self.terminate(this);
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
  }

  /// Stops the children whose supervisor is on `address` (`RemoteDaemon.scala:230-234`). They leave the
  /// table when they have ended.
  pub(super) fn address_terminated(&self, address: &Address) {
    let mut steps = PanicKeeper::default();
    self.stop_all(&self.table.with(|table| table.children_of(address)), &mut steps);
    steps.resume();
  }

  /// The termination hook (`RemoteDaemon.scala:224-228`). Only the first one counts.
  fn terminate(&self, this: &ActorRef) {
    let mut steps = PanicKeeper::default();
    self.terminating.locked(|switch| {
      if switch.switch_on() {
        self.report_hook(true, this, &mut steps);
        self.stop_all(&self.table.with(|table| table.current_children()), &mut steps);
      }
    });
    steps.resume();
  }

  /// Tells the terminator when the hook is done (`RemoteDaemon.scala:279-281`).
  fn report_hook(&self, is_terminating: bool, this: &ActorRef, steps: &mut PanicKeeper) {
    let has_children = self.table.with(|table| table.has_children());
    if HookProgress::of(is_terminating, has_children) == HookProgress::Done {
      steps.run(|| self.terminator.tell(TerminationHookDone, this.clone()));
    }
  }

  fn stop_all(&self, children: &[ActorRef], steps: &mut PanicKeeper) {
    for child in children {
      steps.run(|| self.system.stop(child));
    }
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
    let verdict = match (CreateVerdict::of(request, false), place) {
      | (CreateVerdict::Create, Some((name, path))) => {
        let mut steps = PanicKeeper::default();
        let created = self.terminating.locked(|switch| match CreateVerdict::of(request, switch.is_on()) {
          | CreateVerdict::Create => Ok(self.create_at(create, name, &path, this, &mut steps)),
          | refusal => Err(refusal),
        });
        steps.resume();
        match created {
          | Ok(done) => return done,
          | Err(refusal) => refusal,
        }
      },
      | (verdict, _) => verdict,
    };
    self.report_refusal(verdict, create, this);
    Ok(())
  }

  fn report_refusal(&self, verdict: CreateVerdict, create: &DaemonMsgCreate, this: &ActorRef) {
    let class_name = create.props().class_name();
    match verdict {
      | CreateVerdict::Untrusted => {
        self.log(LogLevel::Debug, || format!("does not accept deployments (untrusted) for [{}]", create.path()))
      },
      | CreateVerdict::ClassNotAllowed => {
        let error = RemoteDeploymentError::NotAllowed {
          class_name: class_name.to_string(),
          allowed_class_names: self.allow_list.allowed_class_names(),
        };
        // Pekko logs the `Class` here (`RemoteDaemon.scala:186-189`), not its name as `DaemonMsgCreateSerializer` does.
        let text = format!(
          "Received command to create remote Actor, but class [class {class_name}] is not white-listed! Target path: \
           [{}]",
          create.path()
        );
        if let Some(log) = self.log_adapter() {
          log.error(LogMarker::security(), error, &text);
        }
      },
      | CreateVerdict::Terminating => self.log(LogLevel::Error, || {
        let root = Self::root(this);
        let address = AddressDisplay::new(root.address());
        format!("Skipping [{class_name}] to RemoteSystemDaemon on [{address}] while terminating")
      }),
      | CreateVerdict::OtherPath | CreateVerdict::Create => {
        self.log(LogLevel::Debug, || format!("remote path does not match path from message [{}]", create.path()))
      },
    }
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

  /// Creates an admitted child (`RemoteDaemon.scala:257-270`). To be called with the switch held.
  ///
  /// Pekko watches the child before it starts, so its end comes after the watch on the supervisor. Here
  /// the child may have ended already, and [`Self::notice`] then runs within its watch. That watch is
  /// therefore the last step.
  fn create_at(
    &self,
    create: &DaemonMsgCreate,
    name: String,
    path: &ActorPath,
    this: &ActorRef,
    steps: &mut PanicKeeper,
  ) -> Result<(), DaemonError> {
    let supervisor = create.supervisor();
    let actor = self.host.create_child(create, path).map_err(DaemonError::Creation)?;
    let id = RemoteActorRefId::from(&actor);
    let child = ChildRecord { name, actor: actor.clone(), supervisor: supervisor.into() };
    let (replaced, watch) = self.table.with(|table| table.add_child(&id, child, supervisor));
    if let Some(replaced) = replaced {
      self.log(LogLevel::Debug, || format!("replacing child at [{path}]"));
      steps.run(|| self.system.stop(&replaced));
    }
    if watch == SupervisorWatch::Watch && !steps.run(|| self.host.watch_supervisor(supervisor, this)) {
      self.lose_supervisor(&supervisor.into(), this, steps);
      return Ok(());
    }
    steps.run(|| self.system.watch(this, &actor));
    Ok(())
  }

  /// `actor` has ended. As in Pekko, one of this node is a child and any other one is a supervisor
  /// (`RemoteDaemon.scala:146-165`), so the children of a supervisor on this node outlive it.
  fn notice(&self, actor: &ActorRef, this: &ActorRef) {
    let id = RemoteActorRefId::from(actor);
    let mut steps = PanicKeeper::default();
    self.terminating.locked(|switch| {
      if actor.is_local() {
        let child = self.table.with(|table| table.end_child(&id));
        if child.is_none() {
          self.log(LogLevel::Warning, || format!("trying to remove non-child {}", actor.path()));
        }
        if let Some((_, Some(supervisor))) = &child {
          steps.run(|| self.host.unwatch_supervisor(&supervisor.actor, this));
        }
        self.report_hook(switch.is_on(), this, &mut steps);
      } else {
        self.lose_supervisor(&id, this, &mut steps);
      }
    });
    steps.resume();
  }

  /// Takes a supervisor that nobody watches any more out of the table, and stops its children
  /// (`RemoteDaemon.scala:154-165`). To be called with the switch held.
  fn lose_supervisor(&self, id: &RemoteActorRefId, this: &ActorRef, steps: &mut PanicKeeper) {
    if let Some((_supervisor, children)) = self.table.with(|table| table.end_supervisor(id)) {
      for child in &children {
        steps.run(|| self.system.stop(&child.actor));
      }
      self.report_hook(self.terminating.is_on(), this, steps);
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
