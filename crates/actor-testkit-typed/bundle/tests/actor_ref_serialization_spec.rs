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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/ActorRefSerializationSpec.scala`.

use std::{any::Any, borrow::Cow, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationExtension,
    Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  behavior::Behaviors,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const MISC_MESSAGE_SERIALIZER: &str = "org.apache.pekko.actor.typed.internal.MiscMessageSerializer";
const MISC_MESSAGE_SERIALIZER_ID: SerializerId = SerializerId::new(24);
const WRAPPING_MESSAGE_TYPE: &str =
  "org.apache.pekko.actor.typed.internal.ActorRefSerializationSpec$MessageWrappingActorRef";
const WRAPPING_SERIALIZER_NAME: &str =
  "org.apache.pekko.actor.typed.internal.ActorRefSerializationSpec$MessageWrappingActorRefSerializer";
const WRAPPING_SERIALIZER_ID: SerializerId = SerializerId::new(1001);

#[derive(Debug, PartialEq, Eq)]
struct MessageWrappingActorRef {
  text: String,
  reference: ActorRef<()>,
}

struct MessageWrappingActorRefSerializer {
  resolver: Arc<ActorRefResolver>,
}

impl MessageWrappingActorRefSerializer {
  fn new(resolver: Arc<ActorRefResolver>) -> Self {
    Self { resolver }
  }
}

impl Serializer for MessageWrappingActorRefSerializer {
  fn identifier(&self) -> SerializerId {
    WRAPPING_SERIALIZER_ID
  }

  fn class_name(&self) -> &str {
    WRAPPING_SERIALIZER_NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let wrapped = message.downcast_ref::<MessageWrappingActorRef>().ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Cannot serialize [{}] in [{}]", message.payload_type_name(), WRAPPING_SERIALIZER_NAME),
      )
    })?;
    let text_bytes = wrapped.text.as_bytes();
    let text_len = u32::try_from(text_bytes.len()).map_err(|_| {
      SerializationError::new(SerializationErrorKind::IllegalArgument, "wrapping message text length exceeds u32")
    })?;
    let ref_bytes = self.resolver.to_serialization_format(&wrapped.reference).into_bytes();
    let mut out = Vec::with_capacity(4 + text_bytes.len() + ref_bytes.len());
    out.extend_from_slice(&text_len.to_be_bytes());
    out.extend_from_slice(text_bytes);
    out.extend_from_slice(&ref_bytes);
    Ok(out)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    if bytes.len() < 4 {
      return Err(SerializationError::new(SerializationErrorKind::ArrayUnderflow, "truncated wrapping message header"));
    }
    let text_len = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let text_end = 4 + text_len;
    if bytes.len() < text_end {
      return Err(SerializationError::new(SerializationErrorKind::ArrayUnderflow, "truncated wrapping message text"));
    }
    let text = String::from_utf8_lossy(&bytes[4..text_end]).into_owned();
    let nested = cx.deserialize_nested(&bytes[text_end..], MISC_MESSAGE_SERIALIZER_ID, "a")?;
    let reference = nested
      .downcast_ref::<ActorRef<Box<dyn Any + Send>>>()
      .ok_or_else(|| {
        SerializationError::new(
          SerializationErrorKind::NotSerializable,
          "nested ActorRef payload did not deserialize to ActorRef",
        )
      })?
      .unsafe_upcast::<()>();
    Ok(Message::new(MessageWrappingActorRef { text, reference }))
  }
}

// ActorRefSerializationSpec: "be serialized and deserialized by MiscMessageSerializer"
#[test]
fn actor_ref_is_serialized_and_deserialized_by_misc_message_serializer() {
  let mut kit = ActorTestKit::new("ActorRefSerializationSpec");
  let serialization = kit.system().classic().extension(&SerializationExtension).expect("serialization extension");
  let obj = kit.spawn(Behaviors::empty::<()>());
  let message = Message::new(obj.unsafe_upcast::<Box<dyn Any + Send>>());

  let serializer = serialization.find_serializer_for(&message).expect("serializer for ActorRef");
  assert_eq!(serializer.class_name(), MISC_MESSAGE_SERIALIZER);
  assert_eq!(serializer.identifier(), MISC_MESSAGE_SERIALIZER_ID);
  let string_manifest = serializer.as_string_manifest().expect("MiscMessageSerializer uses string manifest");
  let manifest = string_manifest.manifest(&message);
  assert!(matches!(manifest, Cow::Borrowed("a")));
  let blob = serializer.to_binary(&message).expect("serialize ActorRef");
  let restored = serialization.deserialize(&blob, serializer.identifier(), &manifest).expect("deserialize ActorRef");
  let restored_ref = restored.downcast_ref::<ActorRef<Box<dyn Any + Send>>>().expect("deserialized ActorRef");
  assert_eq!(restored_ref, &obj);

  kit.shutdown_test_kit();
}

// ActorRefSerializationSpec:
// "be serialized and deserialized by JavaSerializer inside another java.io.Serializable message"
#[test]
fn actor_ref_is_serialized_and_deserialized_inside_wrapping_message() {
  let setup = SerializationSetup::new(|cx| {
    let ty = cx.types().register::<MessageWrappingActorRef>(WRAPPING_MESSAGE_TYPE);
    let resolver = ActorRefResolver::get(cx.system());
    let serializer: Arc<dyn Serializer> = Arc::new(MessageWrappingActorRefSerializer::new(resolver));
    vec![SerializerDetails::new("message-wrapping-actor-ref", serializer, vec![ty])]
  });
  let mut kit = ActorTestKit::with_setup("ActorRefSerializationSpecWrap", ActorSystemSetup::empty().with_setup(setup));
  let serialization = kit.system().classic().extension(&SerializationExtension).expect("serialization extension");
  let reference = kit.spawn(Behaviors::empty::<()>());
  let obj = MessageWrappingActorRef { text: String::from("some message"), reference };
  let message = Message::new(MessageWrappingActorRef { text: obj.text.clone(), reference: obj.reference.clone() });

  let serializer = serialization.find_serializer_for(&message).expect("serializer for MessageWrappingActorRef");
  assert_eq!(serializer.class_name(), WRAPPING_SERIALIZER_NAME);
  assert_eq!(serializer.identifier(), WRAPPING_SERIALIZER_ID);
  let blob = serializer.to_binary(&message).expect("serialize wrapping message");
  let restored = serialization.deserialize(&blob, serializer.identifier(), "").expect("deserialize wrapping message");
  let restored_msg = restored.downcast_ref::<MessageWrappingActorRef>().expect("deserialized MessageWrappingActorRef");
  assert_eq!(restored_msg, &obj);

  kit.shutdown_test_kit();
}
