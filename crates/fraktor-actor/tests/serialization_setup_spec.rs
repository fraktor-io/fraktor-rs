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

// Ported from Pekko v2.0.0:
//   actor-tests/src/test/scala/org/apache/pekko/serialization/SerializationSetupSpec.scala

mod serialization_support {
  mod fixture;

  pub(super) use fixture::{serializer, start, startup_failure};
}

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  message::Message,
  serialization::{SerializationExtension, SerializationSettings, SerializationSetup, Serializer, SerializerDetails},
};
use serialization_support::{serializer, start, startup_failure};

const CONFIGURATION_DUMMY: &str = "org.apache.pekko.serialization.ConfigurationDummy";
const PROGRAMMATIC_DUMMY: &str = "org.apache.pekko.serialization.ProgrammaticDummy";
const FAKE_SERIALIZER: &str = "org.apache.pekko.serialization.FakeSerializer";

struct ProgrammaticDummy;
struct ConfigurationDummy;

fn programmatic_system() -> (ActorSystem, Arc<dyn Serializer>) {
  let original = serializer(666, FAKE_SERIALIZER);
  let programmatic = Arc::clone(&original);
  let setup = SerializationSetup::new(move |cx| {
    cx.types().register::<ConfigurationDummy>(CONFIGURATION_DUMMY);
    let ty = cx.types().register::<ProgrammaticDummy>(PROGRAMMATIC_DUMMY);
    vec![SerializerDetails::new("test", Arc::clone(&programmatic), vec![ty])]
  });
  let config = SerializationSettings::default().with_binding(CONFIGURATION_DUMMY, "test");
  let system = start("SerializationSetupSpec", ActorSystemSetup::empty().with_setup(config).with_setup(setup));
  (system, original)
}

fn assert_configured_serializer(message: Message) {
  let (system, original) = programmatic_system();
  let serialization = system.extension(&SerializationExtension).unwrap();
  let selected = serialization.find_serializer_for(&message).unwrap();
  assert!(Arc::ptr_eq(&selected, &original));
  assert!(Arc::ptr_eq(&serialization.serializer_by_identity(original.identifier()).unwrap(), &original));
}

// The serialization settings: allow for programmatic configuration of serializers
#[test]
fn looks_up_the_programmatic_binding() {
  assert_configured_serializer(Message::new(ProgrammaticDummy));
}

// The serialization settings: allow a configured binding to hook up to a programmatic serializer
#[test]
fn resolves_a_configured_binding_to_the_programmatic_alias() {
  assert_configured_serializer(Message::new(ConfigurationDummy));
}

// The serialization settings: fail during ActorSystem creation when misconfigured
#[test]
fn startup_fails_when_the_configured_factory_name_cannot_be_found() {
  let text = startup_failure(|| {
    let config = SerializationSettings::default().with_serializer("doe", "john.is.not.here");
    start("SerializationSetupSpec-FailingSystem", ActorSystemSetup::empty().with_setup(config))
  });
  assert!(text.contains("ClassNotFoundException"));
  assert!(text.contains("john.is.not.here"));
}
