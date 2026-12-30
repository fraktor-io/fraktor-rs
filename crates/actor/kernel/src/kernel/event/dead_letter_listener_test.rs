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

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;
use std::sync::{Arc, Mutex};

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{ActorRef, ActorRefKind};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::AnyDeadLetter;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::DeadLetterLogLimit;
use crate::kernel::actor::dead_letter::DeadLetterSettings;
use crate::kernel::actor::logging::{Info, LogEvent, LogLevel, MdcValue};
use crate::kernel::actor::Dropped;
use crate::kernel::actor::Props;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::dead_letter_listener::dead_letter_info;
use crate::kernel::event::{DeadLetterListener, EventClass};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::tests::ChannelBoundary;

mod dead_letter_listener_mbt_test;

use crate::kernel::actor::actor_path;
use crate::kernel::actor::actor_path::RootActorPath;
use core::any;
use fraktor_actor_domain::actor::Address;
use std::sync;
fn dead_letters_handle() -> ActorRef {
  ActorRef::new(
    0,
    0,
    actor_path::ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Listener"))),
    sync::Arc::new(FunctionBoundary::ignoring()),
  )
}

fn target() -> ActorRef {
  ActorRef::new(
    1,
    0,
    actor_path::ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Listener"))),
    sync::Arc::new(FunctionBoundary::ignoring()),
  )
}

fn never_suppressed(_: &Message) -> bool {
  false
}

fn no_shutdown() -> Option<bool> {
  None
}

/// The name the port gives a system message's `kind`: the module path of
/// `SystemMessage`, as its type name shows it, and the kind.
fn system_message_kind(kind: &str) -> String {
  let system_message = any::type_name::<SystemMessage>();
  format!("{}::{kind}", system_message.strip_suffix("::SystemMessage").expect("the enum's own name"))
}

// A `DeadLetter` carrying `Create` is logged under its kind, not
// `SystemMessage`: the line names `...system_message::Create`.
#[test]
fn a_system_message_dead_letter_is_logged_under_its_kind() {
  let dead_letters = dead_letters_handle();
  let target = target();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters);
  let dead = DeadLetter::from_message(Message::new(SystemMessage::Create { failure: None }), target.clone(), target);

  let line = listener.on_event(&AnyDeadLetter::DeadLetter(&dead), Duration::ZERO, &never_suppressed, &mut no_shutdown);
  let line = line.expect("the listener logs an unlimited dead letter");
  assert!(
    line.contains(&format!("[{}]", system_message_kind("Create"))),
    "the line names the kind of the system message, not the enum: {line}"
  );
}

// A `DeadLetter` carrying `Resume` is logged under its kind too, since the
// commander decided a `Resume` for a closed mailbox is a plain dead letter
// (design section 6, decision 6).
#[test]
fn a_resume_dead_letter_is_logged_under_its_kind() {
  let dead_letters = dead_letters_handle();
  let target = target();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters);
  let dead = DeadLetter::from_message(Message::new(SystemMessage::Resume { cause: None }), target.clone(), target);

  let line = listener.on_event(&AnyDeadLetter::DeadLetter(&dead), Duration::ZERO, &never_suppressed, &mut no_shutdown);
  let line = line.expect("the listener logs an unlimited dead letter");
  assert!(
    line.contains(&format!("[{}]", system_message_kind("Resume"))),
    "the line names the kind of the system message, not the enum: {line}"
  );
}

// A `SuppressedDeadLetter` is never logged, whether it carries a suppressed
// kind (`Terminate`) or would name a kind (`ChildTerminated`). The listener
// keeps a suppressed report out of the log, as Pekko's `DeadLetterListener`
// does not subscribe to the suppressed channel.
#[test]
fn a_suppressed_system_message_is_not_logged() {
  use crate::kernel::actor::dead_letter::SuppressedDeadLetter;

  let dead_letters = dead_letters_handle();
  let target = target();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters.clone());
  let suppressed = SuppressedDeadLetter::from_message(Message::new(SystemMessage::Terminate), target, dead_letters);

  let line =
    listener.on_event(&AnyDeadLetter::Suppressed(&suppressed), Duration::ZERO, &never_suppressed, &mut no_shutdown);
  assert!(line.is_none(), "a suppressed report is not logged: {line:?}");
}

#[test]
fn default_listener_logs_the_system_message_kind_and_recipient_class() {
  let mut system = ActorSystem::new("DeadLetterLogClasses", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let logs = seen.clone();
  let probe = system.function_ref("info", move |_: Option<&ActorRef>, message: Message| {
    logs.lock().unwrap().push(message.downcast_ref::<Info>().unwrap().clone());
  });
  let stream = system.event_stream();
  assert!(stream.subscribe(Some(probe), EventClass::of::<Info>()));

  let sender = system.dead_letters();
  let root = sender.path().parent();
  let classes = [
    (ActorRefKind::DeadLetters, -1),
    (ActorRefKind::TopLevel, -2),
    (ActorRefKind::Child, -3),
    (ActorRefKind::RootGuardian, -4),
    (ActorRefKind::RouterHead, -5),
    #[cfg(feature = "test-support")]
    (ActorRefKind::TestActor, -6),
    (ActorRefKind::Unclassified, 0),
  ];
  for (index, (kind, class)) in classes.into_iter().enumerate() {
    let path = root.with_child(&format!("recipient-{index}"));
    let recipient =
      ActorRef::new(100 + index as u64, 0, path.clone(), Arc::new(FunctionBoundary::ignoring())).with_kind(kind);
    let inner = Dropped::new(SystemMessage::Create { failure: None }, "sample", Some(sender.clone()), sender.clone());
    stream.publish(DeadLetter::new(inner, sender.clone(), recipient));
    // The listener is a mailbox actor, so its publication runs when the
    // system is driven, not on the publishing stack.
    system.run_until_idle();

    let mut logs = seen.lock().unwrap();
    assert_eq!(logs.len(), 1, "{kind:?}");
    let info = logs.pop().unwrap();
    assert_eq!(info.level(), LogLevel::Info, "{kind:?}");
    assert_eq!(info.log_source(), path.to_string(), "{kind:?}");
    assert_eq!(info.log_class(), class, "{kind:?}");
    assert!(info.mdc().is_empty(), "{kind:?}");
    assert!(info.marker().is_some(), "{kind:?}");
    assert_eq!(info.marker_name(), Some("pekkoDeadLetter"), "{kind:?}");
    let create = system_message_kind("Create");
    assert_eq!(info.marker_property("pekkoMessageClass"), Some(&MdcValue::from(create.as_str())), "{kind:?}");
    assert_eq!(info.marker_property("unknown"), None, "{kind:?}");
  }
}

const DEAD_LETTER_FOOTER: &str = "This logging can be turned off or adjusted with configuration settings \
  'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.";

fn parse_actor_uid(token: &str, expected_path: &ActorPath) -> i32 {
  let prefix = format!("Actor[{expected_path}#");
  let uid_text = token
    .strip_prefix(&prefix)
    .and_then(|rest| rest.strip_suffix(']'))
    .unwrap_or_else(|| panic!("expected Actor[{expected_path}#<non-zero i32>], got {token:?}"));
  let uid: i32 = uid_text.parse().unwrap_or_else(|err| panic!("expected signed 32-bit uid in {token:?}: {err}"));
  assert_ne!(uid, 0, "real actor must have a non-zero uid in {token:?}");
  uid
}

#[test]
fn dead_letter_formats_real_actors_with_non_zero_uid_and_keeps_log_source_plain() {
  let mut system = ActorSystem::new("DeadLetterUidUnit", Arc::new(ChannelBoundary::new()));
  let sender = system.actor_of(Props::empty());
  let recipient = system.actor_of(Props::empty());
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), system.dead_letters());
  let dead = DeadLetter::new(1_i32, sender.clone(), recipient.clone());
  let event = AnyDeadLetter::DeadLetter(&dead);

  let line = listener
    .on_event(&event, Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("unlimited listener must log dead letter");

  let rest =
    line.strip_prefix("Message [i32] from ").unwrap_or_else(|| panic!("unexpected dead letter prefix: {line:?}"));
  let (sender_token, rest) = rest.split_once(" to ").unwrap_or_else(|| panic!("missing recipient separator: {line:?}"));
  let (recipient_token_1, rest) = rest
    .split_once(" was not delivered. [1] dead letters encountered. If this is not an expected behavior then ")
    .unwrap_or_else(|| panic!("missing delivery body: {line:?}"));
  let recipient_token_2 = rest
    .strip_suffix(&format!(" may have terminated unexpectedly. {DEAD_LETTER_FOOTER}"))
    .unwrap_or_else(|| panic!("unexpected dead letter suffix: {line:?}"));

  let sender_uid = parse_actor_uid(sender_token, &sender.path());
  let recipient_uid = parse_actor_uid(recipient_token_1, &recipient.path());
  assert_eq!(recipient_token_1, recipient_token_2);
  assert_ne!(sender_uid, recipient_uid);

  let info = dead_letter_info(&event, &line);
  assert_eq!(info.log_source(), recipient.path().to_string());
}

#[test]
fn dead_letter_omits_uid_when_undefined_and_omits_dead_letters_sender() {
  let system = ActorSystem::new("DeadLetterUndefinedUid", Arc::new(ChannelBoundary::new()));
  let dead_letters = system.dead_letters();
  let missing_path = ActorPath::from_string("fraktor://DeadLetterUndefinedUid/user/missing").unwrap();
  let missing = system.resolve_actor_ref(&missing_path);
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters.clone());

  let to_missing = DeadLetter::new(1_i32, dead_letters.clone(), missing);
  let line = listener
    .on_event(&AnyDeadLetter::DeadLetter(&to_missing), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("dead letter to unresolved ref must be logged");
  let expected_missing = format!(
    "Message [i32] to Actor[{missing_path}] was not delivered. [1] dead letters encountered. \
     If this is not an expected behavior then Actor[{missing_path}] may have terminated unexpectedly. \
     {DEAD_LETTER_FOOTER}"
  );
  assert_eq!(line, expected_missing);

  let to_dead_letters = DeadLetter::new(2_i32, dead_letters.clone(), dead_letters.clone());
  let line = listener
    .on_event(&AnyDeadLetter::DeadLetter(&to_dead_letters), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("dead letter to deadLetters must be logged");
  let dead_letters_path = dead_letters.path();
  let expected_dead_letters = format!(
    "Message [i32] to Actor[{dead_letters_path}] was not delivered. [2] dead letters encountered. \
     If this is not an expected behavior then Actor[{dead_letters_path}] may have terminated unexpectedly. \
     {DEAD_LETTER_FOOTER}"
  );
  assert_eq!(line, expected_dead_letters);
}

#[test]
fn dropped_and_unhandled_format_real_actors_with_uid_and_omit_foreign_dead_letters() {
  let mut system = ActorSystem::new("DeadLetterDroppedUnhandled", Arc::new(ChannelBoundary::new()));
  let foreign = ActorSystem::new("ForeignDeadLetters", Arc::new(ChannelBoundary::new()));
  let sender = system.actor_of(Props::empty());
  let recipient = system.actor_of(Props::empty());
  let foreign_dead_letters = foreign.dead_letters();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), system.dead_letters());

  let dropped = Dropped::new(1_i32, "queue full", Some(sender.clone()), recipient.clone());
  let line = listener
    .on_event(&AnyDeadLetter::Dropped(&dropped), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("dropped event must be logged");
  let rest = line.strip_prefix("Message [i32] from ").unwrap_or_else(|| panic!("unexpected dropped prefix: {line:?}"));
  let (sender_token, rest) =
    rest.split_once(" to ").unwrap_or_else(|| panic!("missing recipient separator in dropped: {line:?}"));
  let recipient_token = rest
    .strip_suffix(&format!(" was dropped. queue full. [1] dead letters encountered. {DEAD_LETTER_FOOTER}"))
    .unwrap_or_else(|| panic!("unexpected dropped suffix: {line:?}"));
  parse_actor_uid(sender_token, &sender.path());
  parse_actor_uid(recipient_token, &recipient.path());

  let unhandled = UnhandledMessage::new(2_i32, sender.clone(), recipient.clone());
  let line = listener
    .on_event(&AnyDeadLetter::Unhandled(&unhandled), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("unhandled event must be logged");
  let rest =
    line.strip_prefix("Message [i32] from ").unwrap_or_else(|| panic!("unexpected unhandled prefix: {line:?}"));
  let (sender_token, rest) =
    rest.split_once(" to ").unwrap_or_else(|| panic!("missing recipient separator in unhandled: {line:?}"));
  let recipient_token = rest
    .strip_suffix(&format!(" was unhandled. [2] dead letters encountered. {DEAD_LETTER_FOOTER}"))
    .unwrap_or_else(|| panic!("unexpected unhandled suffix: {line:?}"));
  parse_actor_uid(sender_token, &sender.path());
  parse_actor_uid(recipient_token, &recipient.path());

  let foreign_dropped =
    Dropped::new(3_i32, "no party", Some(foreign_dead_letters.clone()), foreign_dead_letters.clone());
  let line = listener
    .on_event(&AnyDeadLetter::Dropped(&foreign_dropped), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("foreign deadLetters dropped must be logged");
  assert_eq!(line, format!("Message [i32] was dropped. no party. [3] dead letters encountered. {DEAD_LETTER_FOOTER}"));

  let foreign_unhandled = UnhandledMessage::new(4_i32, foreign_dead_letters.clone(), foreign_dead_letters);
  let line = listener
    .on_event(&AnyDeadLetter::Unhandled(&foreign_unhandled), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("foreign deadLetters unhandled must be logged");
  assert_eq!(line, format!("Message [i32] was unhandled. [4] dead letters encountered. {DEAD_LETTER_FOOTER}"));
}

#[test]
fn dropped_without_sender_has_no_sender_and_names_no_origin() {
  let mut system = ActorSystem::new("DeadLetterDroppedNoSender", Arc::new(ChannelBoundary::new()));
  let sender = system.actor_of(Props::empty());
  let recipient = system.actor_of(Props::empty());
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), system.dead_letters());

  let senderless = Dropped::new(1_i32, "queue full", None, recipient.clone());
  assert!(senderless.sender().is_none());
  assert!(AnyDeadLetter::Dropped(&senderless).sender().is_none());
  let line = listener
    .on_event(&AnyDeadLetter::Dropped(&senderless), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("a dropped event without a sender must be logged");
  let rest =
    line.strip_prefix("Message [i32] to ").unwrap_or_else(|| panic!("a senderless drop names no origin: {line:?}"));
  let recipient_token = rest
    .strip_suffix(&format!(" was dropped. queue full. [1] dead letters encountered. {DEAD_LETTER_FOOTER}"))
    .unwrap_or_else(|| panic!("unexpected dropped suffix: {line:?}"));
  parse_actor_uid(recipient_token, &recipient.path());

  let with_sender = Dropped::new(2_i32, "queue full", Some(sender.clone()), recipient);
  assert_eq!(AnyDeadLetter::Dropped(&with_sender).sender(), Some(&sender));
  let line = listener
    .on_event(&AnyDeadLetter::Dropped(&with_sender), Duration::ZERO, &never_suppressed, &mut no_shutdown)
    .expect("a dropped event with a sender must be logged");
  assert!(line.starts_with("Message [i32] from "), "a real sender is named: {line:?}");
}
