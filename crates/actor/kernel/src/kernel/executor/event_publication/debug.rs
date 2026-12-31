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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The `pekko.actor.debug` settings and the debug events they turn on for [`SharedTables`].

use alloc::{
  format,
  string::{String, ToString},
};

use super::super::{
  executor_value::{SharedTables, ACTOR_LOG_CLASS},
  ActorCell,
};
use crate::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_selection::ActorSelectionMessage,
    actor_system::configuration::DebugSettings,
    address::AddressDisplay,
    death_watch::AddressTerminated,
    deploy::Deploy,
    logging::{Debug, LogClass, LogLevel, LogPublisher},
    Identify, Kill, PoisonPill, Props, Terminated,
  },
  message::Message,
};
use fraktor_actor_domain::routing::RouterDeclaration;

/// The source of the events that the provider logs
/// (`ActorRefProvider.scala:411-412`).
const PROVIDER_LOG_SOURCE: &str = "LocalActorRefProvider";

/// The template of `ActorRefProvider.scala:681-683`.
const IGNORED_ROUTER: &str =
  "Configuration says that [{}] should be a router, but code disagrees. Remove the config or \
                              add a routerConfig to its Props.";

impl SharedTables {
  /// Publishes a deserialization debug event on the dedicated
  /// `LocalActorRefProvider.Deserialization` logger when debug logging is
  /// enabled, constructing the message lazily after the filter check.
  pub(in super::super) fn publish_deserialization_debug(&self, build_message: impl FnOnce() -> String) {
    const DESER_LOGGER: &str = "org.apache.pekko.actor.LocalActorRefProvider.Deserialization";
    let Some(stream) = self.inner.with(|s| s.event_stream.clone()) else {
      return;
    };
    if !stream.logging_filter().is_debug_enabled(None, DESER_LOGGER) {
      return;
    }
    let message = build_message();
    let event =
      Debug::new(String::from(DESER_LOGGER), ACTOR_LOG_CLASS, &message).with_logger_name(String::from(DESER_LOGGER));
    stream.publish(event);
  }

  /// Warns that the actor at `path` is no router although its deployment
  /// names one, when `pekko.actor.debug.router-misconfiguration` is on
  /// (`ActorRefProvider.scala:677-685`). The log of the provider asks the level
  /// of the event stream, not the logging filter of the system (`:411-412`).
  pub(in super::super) fn warn_of_ignored_router(&self, props: &Props, deploy: Option<&Deploy>, path: &ActorPath) {
    let declaration =
      RouterDeclaration { in_code: props.has_router(), in_config: deploy.is_some_and(Deploy::has_router) };
    if !declaration.warns_of_ignored_router(self.debug_settings().router_misconfiguration()) {
      return;
    }
    let Some(stream) = self.event_stream() else {
      return;
    };
    let log = LogPublisher::new(&stream, PROVIDER_LOG_SOURCE, LogClass::new(ACTOR_LOG_CLASS));
    log.log(LogLevel::Warning, IGNORED_ROUTER, &[path]);
  }

  /// Returns the `pekko.actor.debug` settings of the system.
  pub(crate) fn debug_settings(&self) -> DebugSettings {
    self.debug
  }

  /// Returns whether actor lifecycle debug events are published.
  pub(in super::super) fn is_debug_lifecycle(&self) -> bool {
    self.debug_settings().lifecycle()
  }

  /// Publishes `received AutoReceiveMessage Envelope(<message>,<sender>)` from
  /// the actor of `cell`, which receives `message` itself, when
  /// `pekko.actor.debug.autoreceive` is on (Pekko's
  /// `ActorCell.autoReceiveMessage`). The cell's handle is cloned only when the
  /// event is published.
  ///
  /// The cell is out of its mailbox here, so the event is published inside a
  /// frame of the actor: a subscriber that resolves the actor's path while the
  /// event is delivered finds it alive, as Pekko's cell is while it logs.
  pub(in super::super) fn publish_auto_receive(&self, cell: &ActorCell, message: &Message, sender: &ActorRef) {
    let recipient = || (cell.enter_hook_frame(self.effective_context_id()), cell.self_ref());
    self.publish_auto_receive_from(recipient, message, sender);
  }

  /// Publishes the auto-received message's Debug from the actor `recipient`
  /// names, calling it only when the event is published. `recipient` also
  /// returns a scope, such as the actor's frame, held while the event is
  /// delivered.
  pub(in super::super) fn publish_auto_receive_from<G>(
    &self,
    recipient: impl FnOnce() -> (G, ActorRef),
    message: &Message,
    sender: &ActorRef,
  ) {
    if self.debug_settings().autoreceive() {
      let text = Self::auto_receive_text(message);
      let envelope = format!("received AutoReceiveMessage Envelope({text},{sender})");
      let (_scope, recipient) = recipient();
      self.publish_debug(&recipient, &envelope);
    }
  }

  /// Returns the text of a message the cell receives itself rather than the
  /// behaviour.
  fn auto_receive_text(message: &Message) -> String {
    if message.is::<PoisonPill>() {
      String::from("PoisonPill")
    } else if message.is::<Kill>() {
      String::from("Kill")
    } else if let Some(identify) = message.downcast_ref::<Identify>() {
      format!("Identify({})", identify.message_id().display_text())
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      format!("Terminated({})", terminated.target())
    } else if let Some(notice) = message.downcast_ref::<AddressTerminated>() {
      format!("AddressTerminated({})", AddressDisplay::new(notice.address()))
    } else if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      selection.to_string()
    } else {
      message.display_text()
    }
  }
}
