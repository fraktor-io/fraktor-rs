// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Hands the messages of other systems to their recipients (`MessageDispatcher.scala:33-126`).
//!
//! What becomes of a message is decided in `fraktor_remote_domain::message_dispatch`.

mod inbound_envelope;

pub use inbound_envelope::InboundEnvelope;

use alloc::{
  collections::BTreeSet,
  format,
  string::{String, ToString},
};
use core::fmt::{from_fn, Display};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_ref_provider::ActorRefProvider,
    actor_selection::{ActorSelection, ActorSelectionMessage, InvalidSelectionElementError, SelectionPathElement},
    actor_system::WeakActorSystem,
    address::AddressDisplay,
    logging::{Debug, LogClass, LogLevel, LogMarker, LogPublisher},
  },
  dispatch::SystemMessage,
  message::Message,
};
use fraktor_remote_domain::message_dispatch::{
  DispatchAction, DispatchConfig, DispatchVerdict, MessageClass, RecipientClass,
};

use crate::kernel::artery::artery_settings::ArterySettings;

const LOG_CLASS: i32 = 0;

/// Hands each message to its recipient, unless untrusted mode forbids it.
///
/// Mirrors `MessageDispatcher`. In untrusted mode these messages are dropped, each with a debug entry that
/// has the security marker:
///
/// - every message for the remote daemon;
/// - every message that is [possibly harmful](Message::is_possibly_harmful), the system messages included;
/// - every selection, unless it starts at the root guardian, selects one of `trusted-selection-paths` exactly
///   and carries a harmless message.
///
/// Whether debug logging is on is read once, when the dispatcher is made.
pub struct MessageDispatcher {
  system: WeakActorSystem,
  remote_daemon: ActorRef,
  root_guardian: ActorRef,
  trusted_selection_paths: BTreeSet<String>,
  config: DispatchConfig,
  source: String,
  log: Option<LogPublisher>,
}

impl MessageDispatcher {
  /// Creates the dispatcher of `system`, whose references `provider` makes. The provider has started, so that
  /// the remote daemon answers at `/remote`.
  #[must_use]
  pub fn new(system: WeakActorSystem, provider: &dyn ActorRefProvider, settings: &ArterySettings) -> Self {
    let root = provider.root_path();
    let address = root.root().address();
    let source = format!("MessageDispatcher({}://{})", address.protocol(), address.system());
    let log = system
      .event_stream()
      .map(|events| LogPublisher::with_filter(&events, &source, LogClass::new(LOG_CLASS), events.logging_filter()));
    let values = settings.values();
    Self {
      remote_daemon: provider.resolve_actor_ref(&root.with_child("remote")),
      root_guardian: provider.root_guardian_at(provider.default_address().unwrap_or(address)),
      trusted_selection_paths: values.trusted_selection_paths.clone(),
      config: DispatchConfig {
        untrusted_mode: values.untrusted_mode,
        log_receive: values.log_received_messages,
        debug_log_enabled: log.as_ref().is_some_and(LogPublisher::is_debug_enabled),
      },
      system,
      source,
      log,
    }
  }

  /// Delivers the message of `envelope`, or drops it (`MessageDispatcher.scala:48-124`).
  ///
  /// # Errors
  ///
  /// Returns the error of a selection with an element that is no name, where the original throws into its
  /// stream. The other system has not checked the elements.
  pub fn dispatch(&self, envelope: InboundEnvelope) -> Result<(), InvalidSelectionElementError> {
    let class = self.recipient_class(&envelope.recipient);
    let verdict = DispatchVerdict::decide(class, self.message_class(&envelope.message), self.config);
    if verdict.logs_receive {
      self.log_receive(class, &envelope);
    }
    if verdict.logs_drop {
      self.log_drop(verdict.action, &envelope);
    }
    let InboundEnvelope { recipient, message, sender, origin } = envelope;
    match verdict.action {
      | DispatchAction::TellDaemon => self.remote_daemon.tell(message, self.remote_daemon.no_sender()),
      | DispatchAction::DeliverSelection => {
        if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
          return ActorSelection::deliver_selection(&recipient, self.sender_or_dead_letters(sender), selection);
        }
      },
      | DispatchAction::SendSystemMessage => {
        if let Some(message) = message.downcast_ref::<SystemMessage>() {
          // A reference that takes no system message ignores it, as `MinimalActorRef` does.
          drop(recipient.send_system_message(message.clone()));
        }
      },
      | DispatchAction::Tell => recipient.tell(message, self.sender_or_dead_letters(sender)),
      | DispatchAction::DropUnknownRecipient => self.log(
        LogLevel::Error,
        "dropping message [{}] for unknown recipient [{}] from [{}]",
        &[
          &message_class_name(&message),
          &recipient,
          &sender.map_or_else(|| origin_text(origin.as_ref()), |sender| sender.to_string()),
        ],
      ),
      | DispatchAction::DropDaemonMessage | DispatchAction::DropSelection | DispatchAction::DropHarmful => {},
    }
    Ok(())
  }

  fn sender_or_dead_letters(&self, sender: Option<ActorRef>) -> ActorRef {
    sender.unwrap_or_else(|| self.system.dead_letters())
  }

  fn recipient_class(&self, recipient: &ActorRef) -> RecipientClass {
    if recipient.is_no_sender() {
      RecipientClass::Unknown
    } else if *recipient == self.remote_daemon {
      RecipientClass::RemoteDaemon
    } else if !recipient.is_local() {
      RecipientClass::Remote
    } else if *recipient == self.root_guardian {
      RecipientClass::LocalRootGuardian
    } else {
      RecipientClass::LocalOther
    }
  }

  fn message_class(&self, message: &Message) -> MessageClass {
    if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      MessageClass::ActorSelection {
        path_trusted: self.trusted_selection_paths.contains(&selected_path(selection)),
        inner_harmful: selection.message().is_possibly_harmful(),
      }
    } else if message.is::<SystemMessage>() {
      MessageClass::SystemMessage
    } else if message.is_possibly_harmful() {
      MessageClass::PossiblyHarmful
    } else {
      MessageClass::Ordinary
    }
  }

  fn log_receive(&self, class: RecipientClass, envelope: &InboundEnvelope) {
    // Asked for only when the entry is written: a message can have a text that must not be made.
    let message = from_fn(|formatter| formatter.write_str(&envelope.message.display_text()));
    let sender = envelope.sender.as_ref().map(ToString::to_string);
    let or_origin = || sender.clone().unwrap_or_else(|| origin_text(envelope.origin.as_ref()));
    match class {
      | RecipientClass::RemoteDaemon => {
        self.log(LogLevel::Debug, "received daemon message [{}] from [{}]", &[&message, &or_origin()])
      },
      | RecipientClass::LocalRootGuardian | RecipientClass::LocalOther => self.log(
        LogLevel::Debug,
        "received message [{}] to [{}] from [{}]",
        &[&message, &envelope.recipient, &sender.unwrap_or_default()],
      ),
      | RecipientClass::Remote | RecipientClass::Unknown => self.log(
        LogLevel::Debug,
        "received remote-destined message [{}] to [{}] from [{}]",
        &[&message, &envelope.recipient, &or_origin()],
      ),
    }
  }

  fn log(&self, level: LogLevel, template: &str, args: &[&dyn Display]) {
    if let Some(log) = &self.log {
      log.log(level, template, args);
    }
  }

  fn log_drop(&self, action: DispatchAction, envelope: &InboundEnvelope) {
    let Some(events) = self.system.event_stream() else { return };
    let marker = LogMarker::security();
    if !events.logging_filter().is_debug_enabled_with_marker(None, &self.source, &marker) {
      return;
    }
    let InboundEnvelope { recipient, message, sender, origin } = envelope;
    let name = message_class_name(message);
    let text = match (action, message.downcast_ref::<ActorSelectionMessage>()) {
      | (DispatchAction::DropDaemonMessage, _) => format!("dropping daemon message [{name}] in untrusted mode"),
      | (DispatchAction::DropSelection, Some(selection)) => format!(
        "operating in UntrustedMode, dropping inbound actor selection to [{}], allow it by adding the path to \
         'pekko.remote.trusted-selection-paths' configuration",
        selected_path(selection)
      ),
      | _ => {
        let from = sender.as_ref().map_or_else(|| origin_text(origin.as_ref()), ToString::to_string);
        format!(
          "operating in UntrustedMode, dropping inbound PossiblyHarmful message of type [{name}] to [{recipient}] \
           from [{from}]"
        )
      },
    };
    events.publish(Debug::new(self.source.clone(), LOG_CLASS, &text).with_marker(marker));
  }
}

/// `sel.elements.mkString("/", "/", "")`.
fn selected_path(selection: &ActorSelectionMessage) -> String {
  let mut path = String::from("/");
  for (index, element) in selection.elements().iter().map(SelectionPathElement::as_str).enumerate() {
    if index > 0 {
      path.push('/');
    }
    path.push_str(element);
  }
  path
}

fn origin_text(origin: Option<&Address>) -> String {
  origin.map(|address| AddressDisplay::new(address).to_string()).unwrap_or_default()
}

/// `Logging.messageClassName` (`Logging.scala:471-475`).
fn message_class_name(message: &Message) -> String {
  let class = |message: &Message| {
    message.downcast_ref::<SystemMessage>().map_or_else(|| message.unwrapped_type_name(), SystemMessage::class_name)
  };
  match message.downcast_ref::<ActorSelectionMessage>() {
    | Some(selection) => format!("ActorSelectionMessage({})", class(selection.message())),
    | None => class(message).to_string(),
  }
}
