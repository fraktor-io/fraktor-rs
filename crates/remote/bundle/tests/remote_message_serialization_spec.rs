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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/RemoteMessageSerializationSpec.scala`
//! (Pekko v2.0.0, 4 cases, #446).
//!
//! Two systems talk over TCP through the codec stages of Artery. Where Pekko listens for an
//! `AssociationErrorEvent` or a `DisassociatedEvent`, which only its classic remoting publishes, the cases check that no
//! stream of either system has ended.
//!
//! Pekko ignores a fifth case, "drop received messages over payload size" (`:77-85`): its sender already drops such a
//! message, so that the receiver never gets one.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup},
  bytes::byte_string::ByteString,
  message::Message,
  timing::timeout::Timeout,
};

mod artery_system {
  mod system;
  mod wire;

  pub(super) use system::{dilated, ArterySystem, Probe};
}

use artery_system::{dilated, ArterySystem, Probe};

/// `localSystem` and `remoteSystem`, with an actor in the remote one that sends each message back (`bigBounceOther`).
struct Pair {
  local: ArterySystem,
  remote: ArterySystem,
  bounce: ActorRef,
  test_actor: ActorRef,
  received: Probe<Message>,
}

impl Pair {
  fn start() -> Self {
    let mut local = ArterySystem::start("local", ActorSystemSetup::empty());
    let mut remote = ArterySystem::start("remote", ActorSystemSetup::empty());
    remote.answering("bigBounce", |message| message);
    let bounce = local.system.actor_selection_from_string(&remote.path_of("bigBounce"));
    let limit = dilated(Duration::from_secs(10));
    let bounce = bounce.resolve_one(Timeout::new(limit)).try_await_result(limit).expect("the remote actor");
    assert!(!bounce.is_local());
    let (test_actor, received) = local.probe("testActor");
    Self { local, remote, bounce, test_actor, received }
  }

  /// `verifySend` (`:99-133`).
  fn verify_send(&self, message: Message, after_send: impl FnOnce(&Probe<Message>)) {
    self.bounce.tell(message, self.test_actor.clone());
    after_send(&self.received);
    self.received.stays_silent(Duration::from_millis(500));
    assert_eq!((self.local.troubles(), self.remote.troubles()), (vec![], vec![]), "a connection is lost");
  }

  fn still_delivers(&self) {
    self.verify_send(Message::new("ping".to_owned()), |received| {
      assert_eq!(received.next("no answer").downcast_ref::<String>().map(String::as_str), Some("ping"));
    });
  }
}

fn byte_string_of_size(size: usize) -> ByteString {
  ByteString::from(vec![42; size])
}

/// "drop unserializable messages" (`:46-53`).
#[test]
fn drop_unserializable_messages() {
  struct Unserializable;

  let mut pair = Pair::start();
  let (errors, dropped) = (pair.local.errors(), pair.local.dropped());
  pair.verify_send(Message::new(Unserializable), |received| received.stays_silent(Duration::from_secs(1)));
  let error = errors.next("no error");
  assert!(error.starts_with("Failed to serialize message ["), "{error}");
  assert!(error.contains("No configured serialization"), "{error}");
  errors.stays_silent(Duration::ZERO);
  dropped.stays_silent(Duration::ZERO);
  pair.still_delivers();
}

/// "allow messages up to payload size" (`:55-61`).
#[test]
fn allow_messages_up_to_payload_size() {
  // The message stays below the limit with its header.
  const MAX_PROTOCOL_OVERHEAD: usize = 500;

  let mut pair = Pair::start();
  let errors = pair.local.errors();
  let big = byte_string_of_size(pair.local.maximum_frame_size - MAX_PROTOCOL_OVERHEAD);
  pair.verify_send(Message::new(big.clone()), |received| {
    assert!(received.next("no answer").downcast_ref::<ByteString>() == Some(&big), "another message came back");
  });
  errors.stays_silent(Duration::ZERO);
}

/// "drop sent messages over payload size" (`:63-74`).
#[test]
fn drop_sent_messages_over_payload_size() {
  let mut pair = Pair::start();
  let (errors, dropped) = (pair.local.errors(), pair.local.dropped());
  let limit = pair.local.maximum_frame_size;
  let oversized = byte_string_of_size(limit + 1);
  pair.verify_send(Message::new(oversized.clone()), |received| received.stays_silent(Duration::from_secs(1)));
  let error = errors.next("no error");
  assert!(error.starts_with("Failed to serialize oversized message ["), "{error}");
  assert!(error.contains("Discarding oversized payload sent to "), "{error}");
  assert!(error.contains(&format!("max allowed size {limit} bytes")), "{error}");
  errors.stays_silent(Duration::ZERO);
  let (message, sender, recipient) = dropped.next("no dropped message");
  assert!(message.downcast_ref::<ByteString>() == Some(&oversized), "another message was dropped");
  assert_eq!((sender.as_ref(), &recipient), (Some(&pair.test_actor), &pair.bounce));
  dropped.stays_silent(Duration::ZERO);
  pair.still_delivers();
}

/// "be able to serialize a local actor ref from another actor system" (`:87-95`).
#[test]
fn be_able_to_serialize_a_local_actor_ref_from_another_actor_system() {
  let mut pair = Pair::start();
  let local = pair.local.answering("echo", |message| message);
  pair.verify_send(Message::new(local.clone()), |received| {
    assert_eq!(received.next("no answer").downcast_ref::<ActorRef>(), Some(&local));
  });
}
