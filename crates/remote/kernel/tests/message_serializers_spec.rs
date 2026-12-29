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

//! The specs of the serializers that remoting adds for messages of the actor module, one module per
//! Pekko spec.

extern crate fraktor_remote_testkit;

use std::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  serialization::{Serialization, SerializationExtension, Serializers},
};
use fraktor_remote_kernel::kernel::serialization::{SerializedMessage, ThrowableNotSerializableError};
use support::{start_system, start_system_from, start_system_with};

mod support {
  mod bound_error;
  mod failure_setup;
  mod serializing_system;
  mod unbound_error;

  pub(super) use bound_error::BoundError;
  pub(super) use failure_setup::failure_setup;
  pub(super) use serializing_system::{start_system, start_system_from, start_system_with};
  pub(super) use unbound_error::UnboundError;
}

mod message_serializer {
  mod configured_bindings_test;
  mod enclosed_failure_spec;
  mod kernel_failure_spec;
  mod message_container_serializer_spec;
  mod message_serializer_spec;
  mod misc_message_scenarios;
  mod misc_message_serializer_spec;
  mod nested_payload_depth_spec;
  mod protobuf_serializer_spec;
  mod system_message_serialization_spec;
  mod throwable_support_spec;
}

mod resolve_cache {
  mod actor_ref_resolve_cache_spec;
}

struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A failure that no serializer knows.
#[derive(Debug)]
struct TestError(&'static str);

impl Display for TestError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str(self.0)
  }
}

impl Error for TestError {}

struct Fixture {
  system: ActorSystem,
  serialization: Arc<Serialization>,
}

impl Fixture {
  fn new() -> Self {
    Self::of(start_system())
  }

  fn of(system: ActorSystem) -> Self {
    let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
    Self { system, serialization }
  }

  fn actor(&mut self) -> ActorRef {
    self.system.actor_of(Props::new(|| EmptyActor))
  }

  /// Serializes with the serializer that is bound to the message, which must be `serializer`.
  fn serialize(&self, serializer: &str, message: &Message) -> SerializedMessage {
    let bound = self.serialization.find_serializer_for(message).expect("a bound serializer");
    assert_eq!(bound.class_name(), serializer);
    let manifest = Serializers::manifest_for(bound.as_ref(), message, self.serialization.types()).expect("a manifest");
    SerializedMessage::new(
      bound.to_binary(message).expect("serialized bytes"),
      bound.identifier(),
      manifest.into_owned(),
    )
  }

  fn deserialize(&self, message: &SerializedMessage) -> Message {
    self
      .serialization
      .deserialize(message.message(), message.serializer_id(), message.manifest())
      .expect("the message can be read")
  }

  fn round_trip(&self, serializer: &str, message: &Message) -> Message {
    self.deserialize(&self.serialize(serializer, message))
  }
}

impl Drop for Fixture {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

/// A failure without a serializer arrives as the text and the class name of the original.
fn assert_replaced(cause: &ThrowableNotSerializableError, text: &str) {
  assert_eq!(cause.original_message(), text);
  assert!(cause.original_class_name().ends_with("TestError"), "{}", cause.original_class_name());
}
