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

//! What answers at `/remote` while no actor is deployed there (`RemoteDaemon.scala:189-283`).

use alloc::string::ToString;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_ref_provider::{ActorRefProvider, LocalActorRefProvider},
    actor_selection::{ActorSelectionMessage, SelectionPathElement},
    actor_system::WeakActorSystem,
    logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker},
    system_guardian::{TerminationHook, TerminationHookDone},
    ActorIdentity, Identify,
  },
  message::Message,
};

/// A remote daemon that never has a child, because no other system can deploy an actor here yet (#453).
///
/// The shutdown of remoting goes through it as through the daemon of Pekko, which answers at once when it
/// has no children (`RemoteDaemon.scala:266-270, 281-283`).
pub(super) struct DaemonPlaceholder {
  local: LocalActorRefProvider,
  system: WeakActorSystem,
  terminator: ActorRef,
}

impl DaemonPlaceholder {
  pub(super) const NAME: &'static str = "remote";

  pub(super) const fn new(local: LocalActorRefProvider, system: WeakActorSystem, terminator: ActorRef) -> Self {
    Self { local, system, terminator }
  }

  fn path(&self) -> ActorPath {
    self.local.root_path().with_child(Self::NAME)
  }

  /// Handles one message as `RemoteSystemDaemon.!` does.
  pub(super) fn receive(&self, sender: Option<&ActorRef>, message: &Message) {
    let own = || self.local.resolve_actor_ref(&self.path());
    if message.is::<TerminationHook>() {
      self.terminator.tell(TerminationHookDone, own());
    } else if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.miss(selection, sender);
    } else if let Some(identify) = message.downcast_ref::<Identify>() {
      if let Some(sender) = sender {
        sender.tell(ActorIdentity::from_message(identify.message_id().clone(), Some(own())), own());
      }
    } else if let Some(events) = self.system.event_stream() {
      let own = own();
      LogMarkerAdapter::new(events, &self.path().to_string(), LogClass::new(0)).log_with_marker(
        LogMarker::security(),
        LogLevel::Warning,
        "Unknown message [{}] received by [{}]",
        &[message.display_text(), own.to_string()],
      );
    }
  }

  /// A selection below the daemon finds nobody (`RemoteDaemon.scala:246-261`).
  fn miss(&self, selection: &ActorSelectionMessage, sender: Option<&ActorRef>) {
    let path = selection
      .elements()
      .iter()
      .fold(self.path(), |path, element: &SelectionPathElement| path.with_child(&element.to_string()));
    let nobody = self.local.empty_ref(path);
    nobody.tell(selection.clone(), sender.cloned().unwrap_or_else(|| nobody.no_sender()));
  }
}
