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

//! The contents of the actor kernel's failures as a peer writes them (`MiscMessageSerializer.scala:159-164,
//! 419-430, 527-541`, `SystemMessageSerializer.scala:31-37, 104-112`, `AskSupport.scala:39-42`).

use fraktor_actor_kernel::kernel::{
  message::Message,
  serialization::{SerializationErrorKind, SerializerId},
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{MiscMessageSerializer, SystemMessageSerializer, ThrowableNotSerializableException},
};

use crate::Fixture;

const TIMEOUT: &str = "java.util.concurrent.TimeoutException";
const ASK_TIMEOUT: &str = "org.apache.pekko.pattern.AskTimeoutException";

/// `ContainerFormats.Payload` of the misc serializer.
fn payload(enclosed: &[u8], manifest: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(enclosed);
  writer.varint::<2>(16);
  writer.bytes::<4>(manifest.as_bytes());
  writer.finish()
}

/// The payload of Pekko's `null`.
fn null_payload() -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(&[]);
  writer.varint::<2>(0);
  writer.finish()
}

/// `ContainerFormats.Throwable`.
fn throwable(class_name: &str, cause: Option<&[u8]>) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(class_name.as_bytes());
  writer.bytes::<2>(b"err");
  if let Some(cause) = cause {
    writer.bytes::<3>(cause);
  }
  writer.finish()
}

/// `ContainerFormats.ActorInitializationException`, without the fields that are `None`.
fn initialization(actor: Option<&[u8]>, text: Option<&str>, cause: Option<&[u8]>) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  if let Some(actor) = actor {
    writer.bytes::<1>(actor);
  }
  if let Some(text) = text {
    writer.bytes::<2>(text.as_bytes());
  }
  if let Some(cause) = cause {
    writer.bytes::<3>(cause);
  }
  writer.finish()
}

/// `SystemMessage` of the type `CREATE` with a cause.
fn create(cause: &[u8]) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.varint::<1>(0);
  writer.bytes::<3>(cause);
  writer.finish()
}

/// Reads the bytes and writes what was read: nothing of a peer's failure may be lost.
fn assert_kept(fixture: &Fixture, id: SerializerId, manifest: &str, bytes: &[u8]) {
  let name =
    if id == SystemMessageSerializer::DEFAULT_ID { SystemMessageSerializer::NAME } else { MiscMessageSerializer::NAME };
  let read = fixture.serialization.deserialize(bytes, id, manifest).expect("a message that a peer writes");
  let written = fixture.serialize(name, &read);
  assert_eq!((written.manifest(), written.message()), (manifest, bytes), "{read:?}");
}

/// The failures of an actor, with and without the actor and the cause.
fn initializations(fixture: &mut Fixture) -> Vec<Vec<u8>> {
  let actor = fixture.actor();
  let text = format!("{}: test", actor.path());
  let written = fixture.serialize(MiscMessageSerializer::NAME, &Message::new(actor));
  let (cause, null) = (payload(&throwable(TIMEOUT, None), "F"), null_payload());
  vec![
    initialization(Some(written.message()), Some(&text), Some(&cause)),
    initialization(Some(written.message()), Some(&text), Some(&null)),
    initialization(None, Some("test"), Some(&cause)),
    initialization(None, Some("test"), Some(&null)),
  ]
}

#[test]
fn an_initialization_failure_keeps_its_actor_and_its_cause() {
  let mut fixture = Fixture::new();
  for bytes in initializations(&mut fixture) {
    assert_kept(&fixture, MiscMessageSerializer::DEFAULT_ID, "AIEX", &bytes);
  }
}

#[test]
fn a_create_keeps_its_failure() {
  let mut fixture = Fixture::new();
  for bytes in initializations(&mut fixture) {
    assert_kept(&fixture, SystemMessageSerializer::DEFAULT_ID, "", &create(&payload(&bytes, "AIEX")));
  }
}

#[test]
fn an_ask_timeout_keeps_its_cause() {
  let cause = payload(&throwable(TIMEOUT, None), "F");
  assert_kept(&Fixture::new(), MiscMessageSerializer::DEFAULT_ID, "F", &throwable(ASK_TIMEOUT, Some(&cause)));
}

/// `Actor.scala:177, 184, 275`: these classes have a constructor for a text and none for a cause.
#[test]
fn the_failures_with_a_text_alone_are_rebuilt() {
  let fixture = Fixture::new();
  let cause = payload(&throwable(TIMEOUT, None), "F");
  for class in ["ActorKilledException", "InvalidActorNameException", "InvalidMessageException"] {
    let class = format!("org.apache.pekko.actor.{class}");
    assert_kept(&fixture, MiscMessageSerializer::DEFAULT_ID, "F", &throwable(&class, None));

    let caused = throwable(&class, Some(&cause));
    let read = fixture.serialization.deserialize(&caused, MiscMessageSerializer::DEFAULT_ID, "F").expect("replaced");
    let replacement = read.downcast_ref::<ThrowableNotSerializableException>().expect("no constructor takes a cause");
    assert_eq!((replacement.original_message(), replacement.original_class_name()), ("err", class.as_str()));
  }
}

#[test]
fn malformed_contents_are_refused() {
  let fixture = Fixture::new();
  let refused = |id: SerializerId, manifest: &str, bytes: &[u8]| {
    fixture.serialization.deserialize(bytes, id, manifest).expect_err("the bytes are refused").kind()
  };
  let null = null_payload();
  let unknown_manifest = payload(&[], "INVALID");
  // No field, no text, no cause, an actor without a path, a cause without its required fields, a cause that
  // is cut off, and one that cannot be read.
  for bytes in [
    initialization(None, None, None),
    initialization(None, None, Some(&null)),
    initialization(None, Some("test"), None),
    initialization(Some(&[]), Some("test"), Some(&null)),
    initialization(None, Some("test"), Some(&[])),
    initialization(None, Some("test"), Some(&[0x10, 0])),
    initialization(None, Some("test"), Some(&[0x0a, 9])),
    initialization(None, Some("test"), Some(&unknown_manifest)),
  ] {
    assert_eq!(refused(MiscMessageSerializer::DEFAULT_ID, "AIEX", &bytes), SerializationErrorKind::NotSerializable);
    let create = create(&payload(&bytes, "AIEX"));
    assert_eq!(refused(SystemMessageSerializer::DEFAULT_ID, "", &create), SerializationErrorKind::NotSerializable);
  }

  // A cause that is no failure, and a failure of `Create` that is another exception (`:109`).
  let kill = payload(&[], "K");
  let bytes = initialization(None, Some("test"), Some(&kill));
  assert_eq!(refused(MiscMessageSerializer::DEFAULT_ID, "AIEX", &bytes), SerializationErrorKind::ClassCast);
  for cause in [kill, payload(&throwable(TIMEOUT, None), "F")] {
    assert_eq!(refused(SystemMessageSerializer::DEFAULT_ID, "", &create(&cause)), SerializationErrorKind::ClassCast);
  }
}
