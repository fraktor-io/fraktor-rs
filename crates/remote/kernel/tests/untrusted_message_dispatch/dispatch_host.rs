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

//! A running system with the remote provider and a dispatcher, and what both show of one message.

use std::{
  collections::BTreeSet,
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_selection::{ActorSelectionMessage, InvalidSelectionElementError, SelectionPathElement},
    logging::{Debug, Error, LogEvent, LogLevel},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  event::EventClass,
  message::Message,
};
use fraktor_remote_kernel::kernel::{
  artery::{
    artery_settings::{AdvancedSettings, AdvancedValues, ArterySettings, ArteryValues},
    message_dispatcher::{InboundEnvelope, MessageDispatcher},
  },
  remote_provider::RemoteSettings,
};

use crate::remote_actor_ref_provider::ProviderHost;

/// The only path in `trusted-selection-paths`.
pub(super) const RECEPTIONIST: &str = "/user/receptionist";
pub(super) const CHILD: &str = "/user/receptionist/child1";
/// The actor at the path of the receptionist, seen from the receptionist.
pub(super) const INNER: &str = "/user/receptionist/user/receptionist";
const OWN: &str = "fraktor://own@127.0.0.1:25520";

type Lines = Arc<Mutex<Vec<String>>>;

/// Notes what it gets and that it stopped, and starts the actors below it.
struct Noting {
  path: String,
  told: Lines,
}

impl Noting {
  fn props(path: &str, told: &Lines) -> Props {
    let (path, told) = (path.to_owned(), Arc::clone(told));
    Props::new(move || Self { path: path.clone(), told: Arc::clone(&told) })
  }

  fn note(&self, what: &str) {
    self.told.lock().expect("notes").push(format!("{what} {}", self.path));
  }
}

impl Actor for Noting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let names: &[&str] = match self.path.as_str() {
      | RECEPTIONIST => &["child1", "user"],
      | "/user/receptionist/user" => &["receptionist"],
      | _ => &[],
    };
    for name in names {
      context.actor_of(Self::props(&format!("{}/{name}", self.path), &self.told), name).expect("a free name");
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.note("told");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.note("stopped");
    Ok(())
  }
}

#[derive(Clone, Copy)]
pub(super) struct Settings {
  pub(super) untrusted: bool,
  pub(super) log_receive: bool,
  pub(super) debug_enabled: bool,
}

/// What one message brought about.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Seen {
  /// What actors, the transport, the remote daemon and the dead letters got.
  pub(super) delivered: Vec<String>,
  /// What the dispatcher logged, as `<level> [<marker>]: <text>`.
  pub(super) logged: Vec<String>,
}

pub(super) struct DispatchHost {
  host: ProviderHost,
  dispatcher: MessageDispatcher,
  told: Lines,
  logged: Lines,
}

impl DispatchHost {
  pub(super) fn start(settings: Settings) -> Self {
    let advanced = AdvancedValues { dispatcher: INTERNAL_DISPATCHER_ID.to_owned(), ..AdvancedValues::default() };
    let values = ArteryValues {
      untrusted_mode: settings.untrusted,
      trusted_selection_paths: BTreeSet::from([RECEPTIONIST.to_owned()]),
      log_received_messages: settings.log_receive,
      ..ArteryValues::default()
    };
    let artery = ArterySettings::from_values(values, AdvancedSettings::new(advanced).expect("valid settings"));
    let artery = artery.expect("valid settings");
    let remote = RemoteSettings { artery: artery.clone(), ..RemoteSettings::default() };
    let mut host = ProviderHost::start(true, remote, true).expect("the system starts");
    let told = Lines::default();
    host.system.actor_of_named(Noting::props(RECEPTIONIST, &told), "receptionist").expect("a free name");
    host.system.run_until_idle();
    let level = if settings.debug_enabled { LogLevel::Debug } else { LogLevel::Info };
    host.system.event_stream().set_log_level(level);
    let logged = log_of_dispatcher(&mut host);
    let dispatcher = MessageDispatcher::new(host.system.downgrade(), &*host.provider(), &artery);
    host.system.run_until_idle();
    drop(host.take_lines());
    Self { host, dispatcher, told, logged }
  }

  /// The reference that an inbound message for `path` of this system resolves to.
  pub(super) fn own(&self, path: &str) -> ActorRef {
    self.resolve(&format!("{OWN}{path}"))
  }

  pub(super) fn resolve(&self, path: &str) -> ActorRef {
    self.host.provider().resolve_actor_ref(&ActorPath::from_string(path).expect("a path"))
  }

  pub(super) fn set_log_level(&self, level: LogLevel) {
    self.host.system.event_stream().set_log_level(level);
  }

  pub(super) fn dispatch(&mut self, envelope: InboundEnvelope) -> Seen {
    self.try_dispatch(envelope).expect("a valid selection")
  }

  pub(super) fn try_dispatch(&mut self, envelope: InboundEnvelope) -> Result<Seen, InvalidSelectionElementError> {
    self.dispatcher.dispatch(envelope)?;
    self.host.system.run_until_idle();
    let mut delivered = mem::take(&mut *self.told.lock().expect("notes"));
    delivered.extend(self.host.transport().take_sent().into_iter().map(|line| format!("sent {line}")));
    // The errors are the ones of the dispatcher, and the infos tell of the dead letters once more.
    let is_delivery = |line: &String| !line.starts_with("error: ") && !line.starts_with("info: ");
    delivered.extend(self.host.take_lines().into_iter().filter(is_delivery));
    Ok(Seen { delivered, logged: mem::take(&mut *self.logged.lock().expect("log")) })
  }
}

fn log_of_dispatcher(host: &mut ProviderHost) -> Lines {
  let lines = Lines::default();
  let noted = Arc::clone(&lines);
  let subscriber = host.system.function_ref("dispatcher-log", move |_, message| {
    let line = |level: &str, event: &dyn LogEvent| {
      let marker = event.marker().map(|marker| marker.name().to_owned()).unwrap_or_default();
      let text = event.message().map(ToString::to_string).unwrap_or_default();
      (event.log_source() == "MessageDispatcher(fraktor://own)").then(|| format!("{level} [{marker}]: {text}"))
    };
    let line = (message.downcast_ref::<Debug>().and_then(|event| line("debug", event)))
      .or_else(|| message.downcast_ref::<Error>().and_then(|event| line("error", event)));
    noted.lock().expect("log").extend(line);
  });
  for class in [EventClass::of::<Debug>(), EventClass::of::<Error>()] {
    assert!(host.system.event_stream().subscribe(Some(subscriber.clone()), class));
  }
  lines
}

/// A message without a sender from an unknown system.
pub(super) const fn envelope(recipient: ActorRef, message: Message) -> InboundEnvelope {
  InboundEnvelope { recipient, message, sender: None, origin: None }
}

/// `message` for the actor at `path` below the anchor of the selection.
pub(super) fn selection(path: &str, message: Message) -> Message {
  let elements = path.split('/').skip(1).map(SelectionPathElement::parse).collect();
  Message::new(ActorSelectionMessage::new(message, elements, false))
}
