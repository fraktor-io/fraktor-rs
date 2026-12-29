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
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/receptionist/ServiceKeySerializationSpec.scala`.

use std::{any::Any, borrow::Cow};

use fraktor_actor_kernel::kernel::{
  message::Message,
  serialization::{SerializationExtension, SerializerId},
};
use fraktor_actor_typed_kernel::receptionist::ServiceKey;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SERVICE_KEY_SERIALIZER: &str = "org.apache.pekko.actor.typed.internal.receptionist.ServiceKeySerializer";
const SERVICE_KEY_SERIALIZER_ID: SerializerId = SerializerId::new(26);

// ServiceKeySerializationSpec: "be serialized and deserialized by ServiceKeySerializer"
#[test]
fn service_key_is_serialized_and_deserialized_by_service_key_serializer() {
  let mut kit = ActorTestKit::new("ServiceKeySerializationSpec");
  let serialization = kit.system().classic().extension(&SerializationExtension).expect("serialization extension");
  let obj = ServiceKey::<i32>::new("testKey");
  let message = Message::new(obj.to_any());

  let serializer = serialization.find_serializer_for(&message).expect("serializer for ServiceKey");
  assert_eq!(serializer.class_name(), SERVICE_KEY_SERIALIZER);
  assert_eq!(serializer.identifier(), SERVICE_KEY_SERIALIZER_ID);
  let string_manifest = serializer.as_string_manifest().expect("ServiceKeySerializer uses string manifest");
  let manifest = string_manifest.manifest(&message);
  assert!(matches!(manifest, Cow::Owned(_)));
  assert_eq!(manifest, obj.identity().protocol_name());
  let blob = serializer.to_binary(&message).expect("serialize ServiceKey");
  assert_eq!(blob, b"testKey");
  let restored = serialization.deserialize(&blob, serializer.identifier(), &manifest).expect("deserialize ServiceKey");
  let restored_key = restored.downcast_ref::<ServiceKey<Box<dyn Any + Send>>>().expect("deserialized ServiceKey");
  assert_eq!(restored_key, &obj);

  kit.shutdown_test_kit();
}
