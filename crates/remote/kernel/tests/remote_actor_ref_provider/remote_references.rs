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

//! What a remote reference does with a message, a watch and a failure (`RemoteActorRefProvider.scala:716-830`).

use std::time::Duration;

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef},
  dispatch::SystemMessage,
  sync::Arc,
  timing::timeout::Timeout,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{envelope::OutboundEnvelope, system_message::SystemMessageEnvelope};
use fraktor_remote_kernel_domain::system_message::SeqNo;

use super::{ProviderHost, HOST, PORT, UID};
use crate::support::TestTime;

const PEER: &str = "fraktor://peer@127.0.0.1:25521/user/echo";

fn start(watches: bool) -> (ProviderHost, ActorRef) {
  let host = ProviderHost::start(true, ProviderHost::settings(watches), true).expect("the transport binds");
  let remote = host.system.resolve_actor_ref_str(PEER);
  drop(host.take_lines());
  (host, remote)
}

#[test]
fn a_message_goes_to_the_transport_with_its_sender() {
  let (host, remote) = start(false);
  remote.tell("hello".to_owned(), host.echo.clone());
  remote.tell("anonymous".to_owned(), remote.no_sender());
  assert_eq!(host.transport().take_sent(), [format!("/user/echo -> {PEER}: hello"), format!("- -> {PEER}: anonymous")]);
  assert_eq!(host.take_lines(), Vec::<String>::new());
}

#[test]
fn a_selection_sends_through_its_remote_anchor() {
  let (host, remote) = start(false);
  host.system.actor_selection_from_string(PEER).tell("hello".to_owned(), remote.no_sender());
  let sent = host.transport().take_sent();
  assert_eq!(sent.len(), 1, "{sent:?}");
  assert!(sent[0].starts_with("- -> fraktor://peer@127.0.0.1:25521/: "), "{sent:?}");
}

#[test]
fn a_message_that_the_transport_refuses_is_logged_and_becomes_a_dead_letter() {
  let (host, remote) = start(false);
  host.transport().fail_sends(true);
  remote.tell("lost".to_owned(), host.echo.clone());
  assert_eq!(
    host.take_lines(),
    ["error: swallowing exception during message send (the wire is cut)", "dead letter: lost to /deadLetters"]
  );
}

#[test]
fn a_refused_watch_tells_the_watcher_that_the_actor_is_gone() {
  let (mut host, remote) = start(true);
  let watcher = host.remote_watcher().expect("the settings turn watches on");
  host.transport().fail_sends(true);
  host.system.watch(&watcher, &remote);
  host.settle("remote-watcher");
  let lines = host.take_lines();
  assert_eq!(
    lines,
    [
      "error: swallowing exception during message send (the wire is cut)",
      "/user/echo is gone, confirmed: false, address: false"
    ]
  );
}

#[test]
fn a_refused_system_message_ends_as_its_kind_says() {
  let (mut host, remote) = start(false);
  host.transport().fail_sends(true);
  host.system.stop(&remote);
  let lines = host.take_lines();
  assert_eq!(
    lines,
    [
      "error: swallowing exception during message send (the wire is cut)",
      "dead letter: suppressed Terminate() to /deadLetters"
    ]
  );
}

/// `RemoteActorRefProvider.scala:121-152`, `ActorRef.scala:717-722`.
#[test]
fn a_dropped_watch_tells_the_watcher_that_the_actor_is_gone() {
  let (mut host, remote) = start(true);
  host.system.watch(&host.echo, &remote);
  host.settle("remote-watcher");
  assert_eq!(host.take_lines(), ["watcher: WatchRemote"]);
  let watch = SystemMessage::Watch { watchee: remote, watcher: host.echo.clone() };
  host.drop_envelope(Message::with_display(watch));
  host.settle("remote-watcher");
  assert_eq!(host.take_lines(), ["/user/echo is gone, confirmed: false, address: false"]);
}

/// `ActorRef.scala:671, 688-690, 710`.
#[test]
fn a_dropped_system_message_ends_as_its_kind_says() {
  let (host, remote) = start(true);
  let dead_letters = host.system.dead_letters();
  let unwatch = SystemMessage::Unwatch { watchee: remote.clone(), watcher: host.echo.clone() };
  let own_watch = SystemMessage::Watch { watchee: remote.clone(), watcher: dead_letters };
  let gone =
    SystemMessage::DeathWatchNotification { actor: remote, existence_confirmed: true, address_terminated: false };
  for silent in [unwatch, own_watch] {
    host.drop_envelope(Message::with_display(silent));
  }
  assert_eq!(host.take_lines(), Vec::<String>::new());
  for message in [SystemMessage::Terminate, gone, SystemMessage::Suspend] {
    host.drop_envelope(Message::with_display(message));
  }
  let lines = host.take_lines();
  assert_eq!(lines.len(), 3, "{lines:?}");
  assert_eq!(lines[0], "dead letter: suppressed Terminate() to /deadLetters");
  assert!(lines[1].starts_with("dead letter: suppressed DeathWatchNotification("), "{lines:?}");
  assert_eq!(lines[2], "dead letter: Suspend() to /user/echo");
}

#[test]
fn stop_sends_terminate_to_the_other_system() {
  let (mut host, remote) = start(false);
  host.system.stop(&remote);
  assert_eq!(host.transport().take_sent(), [format!("system -> {PEER}: Terminate")]);
}

#[test]
fn an_ask_sends_a_reply_address_of_this_system() {
  let (host, remote) = start(false);
  drop(remote.ask_with_timeout("question".to_owned(), Timeout::new(TestTime::dilated(Duration::from_secs(1)))));
  let sent = host.transport().take_sent();
  assert_eq!(sent.len(), 1, "{sent:?}");
  assert!(sent[0].starts_with("/temp/"), "{sent:?}");
}

#[test]
fn a_received_path_uses_the_address_that_the_other_system_knows() {
  let (host, _) = start(false);
  let own = format!("fraktor://own@{HOST}:{PORT}/user/echo");
  assert_eq!(host.provider().resolve_actor_ref_str(&own), host.echo);
  assert!(host.provider().resolve_actor_ref_str("no path").path().to_string_without_address().ends_with("deadLetters"));
}

#[test]
fn the_dead_letters_name_the_message_and_not_its_envelope() {
  let (host, remote) = start(false);
  let dead_letters = host.system.dead_letters();
  let inner = Message::new("inside".to_owned());
  let sequenced = Message::new(SystemMessageEnvelope::new(SeqNo::new(1), inner.clone()));
  for message in [inner, sequenced] {
    let envelope = OutboundEnvelope::new(message).with_recipient(Arc::from(PEER));
    dead_letters.tell(envelope, remote.no_sender());
  }
  assert_eq!(host.take_lines(), ["dead letter: inside to /user/echo", "dead letter: inside to /user/echo"]);
}

#[test]
fn a_selection_below_the_daemon_finds_nobody() {
  let (host, remote) = start(false);
  let daemon = host.system.resolve_actor_ref_str("fraktor://own/remote");
  assert!(!daemon.is_empty_local());
  host.system.actor_selection_from_string("fraktor://own/remote/a/b").tell("lost".to_owned(), remote.no_sender());
  assert_eq!(host.take_lines(), ["dead letter: lost to /remote/a/b"]);
  daemon.tell("what".to_owned(), remote.no_sender());
  let lines = host.take_lines();
  assert_eq!(lines.len(), 1, "{lines:?}");
  assert!(lines[0].starts_with("warning: Unknown message ["), "{lines:?}");
}

#[test]
fn the_provider_answers_with_the_addresses_and_the_uid_of_the_transport() {
  let (host, _) = start(false);
  let provider = host.provider();
  assert_eq!(provider.default_address(), &ProviderHost::own_address());
  assert_eq!(provider.address_string(), format!("fraktor://own@{HOST}:{PORT}"));
  assert_eq!(host.system.uid(), UID);
  let without_port = Address::with_optional_host_port("fraktor", "peer", Some(HOST), None);
  assert_eq!(provider.external_address_for(&without_port), None);
}

#[test]
fn a_parsed_path_is_resolved_as_its_text_is() {
  let (host, remote) = start(false);
  let path = ActorPath::from_string(PEER).expect("a path");
  assert_eq!(host.system.resolve_actor_ref(&path), remote);
}
