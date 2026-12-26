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

//! `pekko.serialization.protobuf.allowed-classes` decides what the serializer of a real actor system
//! reads (`ProtobufSerializer.scala:120-123,210-216`, `actor/src/main/resources/reference.conf:913-928`).

use core::convert::Infallible;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::Setup},
  serialization::SerializationExtension,
};
use fraktor_config_kernel::{Config, ConfigError};
use fraktor_remote::ProtobufTypeRegistryConfigExt;
use fraktor_remote_kernel::kernel::serialization::{
  protobuf::{ProtobufSerializer, ProtobufTypeRegistry},
  ArterySerializationSetup,
};

const LEGACY_PARENT: &str = "com.google.protobuf.GeneratedMessageV3";

struct Generated;
struct Listed;
struct Stranger;

fn read(text: &str) -> Result<ProtobufTypeRegistry, ConfigError> {
  ProtobufTypeRegistry::from_config(&Config::parse_str(text).expect("a configuration"))
}

/// Returns which of the three classes an actor system with the configuration `text` reads.
///
/// The parent of `Generated` is on the default allow list, and is not bound to the serializer.
fn readable(text: &str) -> [bool; 3] {
  let registry = read(text)
    .expect("a valid allow list")
    .with_type(
      "Generated",
      &[LEGACY_PARENT],
      |_: &Generated| Ok::<_, Infallible>(Vec::new()),
      |_| Ok::<_, Infallible>(Generated),
    )
    .with_type("Listed", &[], |_: &Listed| Ok::<_, Infallible>(Vec::new()), |_| Ok::<_, Infallible>(Listed))
    .with_type("Stranger", &[], |_: &Stranger| Ok::<_, Infallible>(Vec::new()), |_| Ok::<_, Infallible>(Stranger));
  let setup = ArterySerializationSetup::setup().and(registry);
  let system = ActorSystem::with_setup("ProtobufAllowList", Arc::new(ChannelBoundary::new()), setup);
  let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
  ["Generated", "Listed", "Stranger"].map(|manifest| {
    let outcome = serialization.deserialize(&[], ProtobufSerializer::DEFAULT_ID, manifest);
    if let Err(error) = &outcome {
      assert!(error.message().contains("allow list"), "{error}");
    }
    outcome.is_ok()
  })
}

#[test]
fn the_configured_allow_list_reaches_the_serializer() {
  let cases = [
    ("", [true, false, false]),
    // A list takes the place of the default one, so it can narrow it.
    ("pekko.serialization.protobuf.allowed-classes = []", [false, false, false]),
    ("pekko.serialization.protobuf { allowed-classes = [Listed] }", [false, true, false]),
    // The default list is extended.
    (
      "pekko.serialization.protobuf.allowed-classes = ${pekko.serialization.protobuf.whitelist-class} [Listed]",
      [true, true, false],
    ),
    // The deprecated key is the default of the other one.
    ("pekko.serialization.protobuf.whitelist-class = [Listed]", [false, true, false]),
    ("pekko.serialization.protobuf { whitelist-class = [Listed], allowed-classes = [Stranger] }", [false, false, true]),
  ];
  for (text, expected) in cases {
    assert_eq!(readable(text), expected, "{text}");
  }
}

#[test]
fn a_value_that_is_no_list_of_names_is_rejected() {
  let error = read("pekko.serialization.protobuf.allowed-classes = Listed").expect_err("no list");
  assert!(matches!(error, ConfigError::WrongType { .. }), "{error}");
}
