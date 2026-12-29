// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A setting replaces a binding of `remote/reference.conf`, as one in `application.conf` does.

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{SerializationErrorKind, SerializationExtension, SerializationSettings},
};
use fraktor_remote_kernel::kernel::serialization::artery::Flush;

use crate::start_system_with;

fn serializer_of(message: Message, settings: SerializationSettings) -> Result<String, SerializationErrorKind> {
  let system = start_system_with(ActorSystemSetup::empty().with_setup(settings));
  let serialization = system.extension(&SerializationExtension).expect("the serialization extension");
  let found = serialization.find_serializer_for(&message);
  found.map(|serializer| String::from(serializer.class_name())).map_err(|error| error.kind())
}

#[test]
fn a_setting_for_artery_message_takes_every_control_message() {
  let settings = SerializationSettings::default().with_binding("org.apache.pekko.remote.artery.ArteryMessage", "bytes");
  let serializer = serializer_of(Message::new(Flush), settings);
  assert_eq!(serializer.as_deref(), Ok("org.apache.pekko.serialization.ByteArraySerializer"));
}

#[test]
fn the_alias_none_removes_a_binding_of_remoting() {
  let address = || Message::new(Address::new("pekko", "peer"));
  let bound = serializer_of(address(), SerializationSettings::default());
  assert_eq!(bound.as_deref(), Ok("org.apache.pekko.remote.serialization.MiscMessageSerializer"));

  let settings = SerializationSettings::default().with_binding("org.apache.pekko.actor.Address", "none");
  assert_eq!(serializer_of(address(), settings), Err(SerializationErrorKind::NotSerializable));
}
