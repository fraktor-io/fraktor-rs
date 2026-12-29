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

//! The texts of the entries, and the messages and references that the contract leaves out.

use std::{
  any::type_name,
  fmt::{Display, Formatter, Result as FmtResult},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{logging::LogLevel, receive_timeout::ReceiveTimeout, ActorIdentity, Identify, Kill, PoisonPill},
  dispatch::SystemMessage,
  message::Message,
};
use fraktor_remote_kernel::kernel::artery::message_dispatcher::InboundEnvelope;

use super::{envelope, selection, DispatchHost, Settings, CHILD, RECEPTIONIST};

const PEER: &str = "fraktor://peer@127.0.0.1:25521/user/echo";

/// `BadMsg` of `MessageLoggingSpec.scala:33-36`: it must not be asked for its text.
struct BadMsg;

impl Display for BadMsg {
  fn fmt(&self, _: &mut Formatter<'_>) -> FmtResult {
    panic!("nobody may ask for this text")
  }
}

fn host(untrusted: bool, log_receive: bool) -> DispatchHost {
  DispatchHost::start(Settings { untrusted, log_receive, debug_enabled: true })
}

fn from_peer(host: &DispatchHost, path: &str, message: Message) -> InboundEnvelope {
  InboundEnvelope { sender: Some(host.resolve(PEER)), ..envelope(host.own(path), message) }
}

/// The only entry that `message` leaves, which went nowhere.
fn only_entry(host: &mut DispatchHost, envelope: InboundEnvelope) -> String {
  let seen = host.dispatch(envelope);
  assert_eq!((seen.delivered.as_slice(), seen.logged.len()), (&[][..], 1), "{seen:?}");
  seen.logged.into_iter().next().expect("one entry")
}

#[test]
fn received_messages_are_logged_with_recipient_and_sender() {
  let mut host = host(false, true);
  let receptionist = host.own(RECEPTIONIST);
  let envelope = from_peer(&host, RECEPTIONIST, Message::new("hello"));
  let sender = envelope.sender.clone().expect("a sender");
  let seen = host.dispatch(envelope);
  assert_eq!(seen.delivered, [format!("told {RECEPTIONIST}")]);
  assert_eq!(seen.logged, [format!("debug []: received message [hello] to [{receptionist}] from [{sender}]")]);

  let origin = Some(Address::with_host_port("fraktor", "peer", "127.0.0.1", 25521));
  let remote = host.resolve(PEER);
  let seen = host.dispatch(InboundEnvelope { origin, ..super::envelope(remote.clone(), Message::new("hello")) });
  let from = "fraktor://peer@127.0.0.1:25521";
  assert_eq!(seen.logged, [format!("debug []: received remote-destined message [hello] to [{remote}] from [{from}]")]);

  let seen = host.dispatch(super::envelope(host.own("/remote"), Message::new("hello")));
  assert_eq!(seen.logged, ["debug []: received daemon message [hello] from []"]);
}

#[test]
fn dropped_messages_are_logged_by_class() {
  let mut host = host(true, false);
  let daemon = host.own("/remote");
  assert_eq!(
    only_entry(&mut host, envelope(daemon, Message::new("hello"))),
    "debug [SECURITY]: dropping daemon message [&str] in untrusted mode"
  );
  let anchor = host.own("/");
  assert_eq!(
    only_entry(&mut host, envelope(anchor, selection(CHILD, Message::new("hello")))),
    "debug [SECURITY]: operating in UntrustedMode, dropping inbound actor selection to \
     [/user/receptionist/child1], allow it by adding the path to 'pekko.remote.trusted-selection-paths' \
     configuration"
  );
  let remote = host.resolve(PEER);
  assert_eq!(
    only_entry(&mut host, envelope(remote.clone(), Message::new("hello"))),
    format!("error []: dropping message [&str] for unknown recipient [{remote}] from []")
  );
}

/// `UntrustedSpec.scala:128-147`, for each harmful message that another system can send.
#[test]
fn harmful_messages_are_dropped() {
  let mut host = host(true, false);
  let receptionist = host.own(RECEPTIONIST);
  for (message, class) in [
    (Message::new(PoisonPill), type_name::<PoisonPill>()),
    (Message::new(Kill), type_name::<Kill>()),
    (Message::new(ReceiveTimeout::new(Duration::ZERO)), type_name::<ReceiveTimeout>()),
    (Message::new(SystemMessage::Suspend), "Suspend"),
    (Message::new(SystemMessage::Terminate), "Terminate"),
  ] {
    let envelope = from_peer(&host, RECEPTIONIST, message);
    let sender = envelope.sender.clone().expect("a sender");
    let entry = only_entry(&mut host, envelope);
    let (start, end) = entry.split_once(" message of type [").expect("the class");
    assert_eq!(start, "debug [SECURITY]: operating in UntrustedMode, dropping inbound PossiblyHarmful");
    let (logged, end) = end.split_once(']').expect("the class");
    assert!(logged.ends_with(class), "`{logged}` names {class}");
    assert_eq!(end, format!(" to [{receptionist}] from [{sender}]"));
  }
}

/// `Identify` is not possibly harmful in Pekko, so an untrusted system answers it.
#[test]
fn identify_is_answered_in_untrusted_mode() {
  let mut host = host(true, false);
  let envelope = from_peer(&host, RECEPTIONIST, Message::new(Identify::new(())));
  let seen = host.dispatch(envelope);
  assert_eq!(seen.logged, [""; 0]);
  let [answer] = seen.delivered.as_slice() else { panic!("one answer: {seen:?}") };
  let expected = format!("sent {RECEPTIONIST} -> {PEER}: {}", type_name::<ActorIdentity>());
  assert_eq!(*answer, expected);
}

/// `MessageLoggingSpec.scala:78-93`. Whether debug logging is on is read when the dispatcher is made.
#[test]
fn text_of_a_message_is_made_only_for_a_written_entry() {
  let quiet = Settings { untrusted: false, log_receive: true, debug_enabled: false };
  let mut host = DispatchHost::start(quiet);
  for level in [LogLevel::Info, LogLevel::Debug] {
    host.set_log_level(level);
    let seen = host.dispatch(envelope(host.own(RECEPTIONIST), Message::with_display(BadMsg)));
    assert_eq!(seen.delivered, [format!("told {RECEPTIONIST}")]);
    assert_eq!(seen.logged, [""; 0]);
  }
  let mut loud = DispatchHost::start(Settings { debug_enabled: true, ..quiet });
  loud.set_log_level(LogLevel::Info);
  let seen = loud.dispatch(envelope(loud.own(RECEPTIONIST), Message::with_display(BadMsg)));
  assert_eq!(seen.logged, [""; 0]);
}

/// Another system does not check the names in a selection.
#[test]
fn selection_with_an_invalid_name_is_an_error() {
  let mut host = host(false, false);
  let anchor = host.own("/");
  assert!(host.try_dispatch(envelope(anchor.clone(), selection("/user/a#b", Message::new("hello")))).is_err());
  let seen = host.dispatch(envelope(anchor, selection(RECEPTIONIST, Message::new("hello"))));
  assert_eq!(seen.delivered, [format!("told {RECEPTIONIST}")]);
}

/// The last case of `MessageDispatcher.scala:116-121`.
#[test]
fn recipient_that_no_provider_made_is_unknown() {
  let mut host = host(false, false);
  let nobody = host.own(RECEPTIONIST).no_sender();
  let entry = only_entry(&mut host, envelope(nobody, Message::new("hello")));
  assert!(entry.starts_with("error []: dropping message [&str] for unknown recipient ["), "{entry}");
}
